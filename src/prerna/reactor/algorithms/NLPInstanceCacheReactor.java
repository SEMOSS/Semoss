/*******************************************************************************
 * Copyright 2015 Defense Health Agency (DHA)
 *
 * If your use of this software does not include any GPLv2 components:
 * 	Licensed under the Apache License, Version 2.0 (the "License");
 * 	you may not use this file except in compliance with the License.
 * 	You may obtain a copy of the License at
 *
 * 	  http://www.apache.org/licenses/LICENSE-2.0
 *
 * 	Unless required by applicable law or agreed to in writing, software
 * 	distributed under the License is distributed on an "AS IS" BASIS,
 * 	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * 	See the License for the specific language governing permissions and
 * 	limitations under the License.
 * ----------------------------------------------------------------------------
 * If your use of this software includes any GPLv2 components:
 * 	This program is free software; you can redistribute it and/or
 * 	modify it under the terms of the GNU General Public License
 * 	as published by the Free Software Foundation; either version 2
 * 	of the License, or (at your option) any later version.
 *
 * 	This program is distributed in the hope that it will be useful,
 * 	but WITHOUT ANY WARRANTY; without even the implied warranty of
 * 	MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * 	GNU General Public License for more details.
 *******************************************************************************/
package prerna.reactor.algorithms;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Vector;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.SemossDataType;
import prerna.ds.r.RSyntaxHelper;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.masterdatabase.utility.MasterDatabaseUtility;
import prerna.masterdatabase.utility.MetadataUtility;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.reactor.frame.r.AbstractRFrameReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.UploadInputUtility;
import prerna.util.Utility;

/**
 * Collects the distinct values of the text columns of a database and saves them
 * in {@code unique-values-table.rds} in the AnalyticsRoutineScripts folder,
 * where the natural language search looks values up. It takes one table with
 * some of its columns, or every text column of the database when no columns are
 * given. Columns that are in the file are skipped, unless
 * {@code updateExistingValues} is true. For example:
 *
 * <pre>
 * NLPInstanceCache(database=["databaseId"], table=["Title"], columns=["Title"], updateExistingValues=[false]);
 * </pre>
 */
public class NLPInstanceCacheReactor extends AbstractRFrameReactor {

	private static final Logger classLogger = LogManager.getLogger(NLPInstanceCacheReactor.class);

	private static final String UPDATE_EXISTING_VALUES = "updateExistingValues";
	protected static final String CLASS_NAME = NLPInstanceCacheReactor.class.getName();

	public NLPInstanceCacheReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.DATABASE.getKey(), ReactorKeysEnum.TABLE.getKey(),
				ReactorKeysEnum.COLUMNS.getKey(), UPDATE_EXISTING_VALUES };
	}

	@Override
	public NounMetadata execute() {
		// initialize inputs
		init();
		organizeKeys();
		String databaseId = UploadInputUtility.getEngineNameOrId(this.store,
				this.keyValue.get(ReactorKeysEnum.DATABASE.getKey()));
		databaseId = testDatabaseId(databaseId, false);
		String table = this.keyValue.get(this.keysToGet[1]);
		List<String> columnsToUpdate = getSpecificColumns(databaseId, table);
		boolean updateExistingValues = updateExistingValues();
		boolean allValues = false;
		String gc = "";

		// if no columns were entered, default to all string columns
		// currently have to reuse input in the case that user accidentally
		// inputs only non-string columns
		if (this.store.getGenRowStruct(this.keysToGet[2]) == null
				|| this.store.getGenRowStruct(this.keysToGet[2]).isEmpty()) {
			allValues = true;
		}

		// none of the columns the caller gave holds text
		if (!allValues && columnsToUpdate.isEmpty()) {
			return new NounMetadata(true, PixelDataType.BOOLEAN);
		}

		// a concept (or table) in RDBMS/R has no meaning - the data is in the
		// properties (columns)
		IDatabaseEngine database = Utility.getDatabase(databaseId);
		boolean ignoreData = MetadataUtility.ignoreConceptData(database.getDatabaseType());
		if (!allValues && !ignoreData && !columnsToUpdate.contains(table)) {
			// in an RDF/Graph database the concept has values of its own, which are saved
			// with its name as the column
			columnsToUpdate.add(table);
		}

		// check for rds file
		String baseFolder = Utility.getBaseFolder().replace("\\", "/");
		String filePath = baseFolder + "/R/AnalyticsRoutineScripts/unique-values-table.rds";
		File rdsFile = new File(filePath);
		String rdsFrame = "rdsFrame_" + Utility.getRandomString(5);
		String rdsFrameTrim = "rdsFrame_" + Utility.getRandomString(5);
		boolean rdsExists = rdsFile.exists();

		// keep the existing cols and tables lists to skip
		// through later when not updating values
		List<String> existingTableCols = new Vector<String>();

		// if the rds exists, the filter out the existing cols from colFilters if
		// desired
		if (rdsExists) {
			// creates the rds table to rbind to later
			this.rJavaTranslator.runR(rdsFrame + " <- readRDS(" + RSyntaxHelper.quote(filePath) + ");");

			// if updating existing, then remove the current values
			// otherwise, skip the duplicate columns to improve performance
			if (!updateExistingValues) {
				if (allValues) {
					// in this case, we need to store all the cols/tables that we already have
					// then we will filter these out when adding cols

					// get the unique columns and tables into arrays
					String uniqueColsTables = rdsFrameTrim + " <- unique(" + rdsFrame
							+ "[c(\"Table\", \"Column\", \"AppID\")])";
					this.rJavaTranslator.runR(uniqueColsTables);
					String existingColsScript = rdsFrameTrim + "[" + rdsFrameTrim + "$AppID == "
							+ RSyntaxHelper.quote(databaseId) + ",]$Column;";
					String existingTablesScript = rdsFrameTrim + "[" + rdsFrameTrim + "$AppID == "
							+ RSyntaxHelper.quote(databaseId) + ",]$Table;";
					String[] existingCols = this.rJavaTranslator.getStringArray(existingColsScript);
					String[] existingTables = this.rJavaTranslator.getStringArray(existingTablesScript);

					// store all the cols/tables that we already have
					for (int x = 0; x < existingCols.length; x++) {
						String existingTable = existingTables[x].toString();
						String existingCol = existingCols[x].toString();
						if (existingTableCols == null || !existingTableCols.contains(existingTable + existingCol)) {
							existingTableCols.add(existingTable + existingCol + "");
						}
					}
				} else {
					// in this case, we know the table of the columns and columnsToUpdate is not
					// null
					// so just remove those columns that match by app id, table, and column
					String existingColsScript = "unique(" + rdsFrame + "[" + rdsFrame + "$AppID == "
							+ RSyntaxHelper.quote(databaseId) + " & " + rdsFrame + "$Table == "
							+ RSyntaxHelper.quote(table) + " ,]$Column);";
					String[] existingCols = this.rJavaTranslator.getStringArray(existingColsScript);
					columnsToUpdate.removeAll(Arrays.asList(existingCols));
				}
			} else {
				String removeScript = "";
				if (allValues) {
					// in this case, we can just delete all values for this db
					removeScript = rdsFrame + " <- " + rdsFrame + "[( " + "!( " + rdsFrame + "$AppID=="
							+ RSyntaxHelper.quote(databaseId) + ")),];";
				} else {
					// in this case, we need to delete based on cols and tables provided
					// Assumption: The User used the UI and, therefore, only one table is possible
					removeScript = rdsFrame + " <- " + rdsFrame + "[( ";
					String amp = "";
					for (String col : columnsToUpdate) {
						removeScript += amp;
						amp = " & ";
						removeScript += "!(" + rdsFrame + "$AppID==" + RSyntaxHelper.quote(databaseId) + " & "
								+ rdsFrame + "$Column==" + RSyntaxHelper.quote(col) + " & " + rdsFrame + "$Table=="
								+ RSyntaxHelper.quote(table) + ")";
					}
					removeScript += " ),];";
				}
				this.rJavaTranslator.runR(removeScript);
			}
		}

		// every column the caller gave is in the file
		if (!allValues && columnsToUpdate.isEmpty()) {
			this.rJavaTranslator.executeEmptyR("rm( " + rdsFrame + " ); gc();");
			return new NounMetadata(true, PixelDataType.BOOLEAN);
		}

		String retFrame = "retFrame_" + Utility.getRandomString(5);
		this.rJavaTranslator.runR(retFrame
				+ " <- data.frame(AppID = character(), Table = character(), Column = character(), Value = character() , stringsAsFactors = FALSE);");

		String tempFrame = "tempFrame_" + Utility.getRandomString(5);
		// create empty vectors that will populate the temp dfs
		List<String> appIdVector = new ArrayList<String>();
		List<String> tableVector = new ArrayList<String>();
		List<String> colVector = new ArrayList<String>();
		List<String> valueVector = new ArrayList<String>();

		int readColumns = 0;
		int failedColumns = 0;

		// loop through each column with in the app
		if (allValues) {
			int counter = 0;
			List<Object[]> allTableCols = MasterDatabaseUtility.getAllTablesAndColumns(databaseId);
			for (Object[] tableCol : allTableCols) {
				// only care about string values
				if (tableCol[2] == null || !tableCol[2].equals(SemossDataType.STRING.toString())) {
					continue;
				}

				// get the values
				String parent = tableCol[0].toString();
				String name = tableCol[1].toString();
				Boolean pk = (boolean) tableCol[3];
				String colQs = null;
				if (pk) {
					parent = name;
					colQs = name;
				} else {
					colQs = parent + "__" + name;
				}

				// drop columns we already have if not updating values
				if (!updateExistingValues && existingTableCols.contains(parent + name)) {
					continue;
				}

				// add the columns in batches, each written before its 20th column is read
				counter++;
				if (counter % 20 == 0) {
					// add the info
					addTable(retFrame, tempFrame, appIdVector, tableVector, colVector, valueVector);

					// reset everything to start process over
					appIdVector.clear();
					tableVector.clear();
					colVector.clear();
					valueVector.clear();
					// this column is the first of the next batch
					counter = 1;
				}

				if (processSingleColumn(database, colQs, databaseId, appIdVector, tableVector, colVector,
						valueVector)) {
					readColumns++;
				} else {
					failedColumns++;
				}
			}

			// process anything left over
			if (counter > 0) {
				addTable(retFrame, tempFrame, appIdVector, tableVector, colVector, valueVector);
			}
		} else {
			for (String col : columnsToUpdate) {
				// the name of the table stands for the concept itself in an RDF/Graph database
				String colQs = !ignoreData && col.equals(table) ? table : table + "__" + col;
				if (processSingleColumn(database, colQs, databaseId, appIdVector, tableVector, colVector,
						valueVector)) {
					readColumns++;
				} else {
					failedColumns++;
				}
			}

			// add table at the end since we only do 1 table when specifying columns
			addTable(retFrame, tempFrame, appIdVector, tableVector, colVector, valueVector);
		}

		// create gc string
		gc += retFrame + "," + tempFrame;
		if (rdsExists) {
			gc += " , " + rdsFrame;
			if (allValues && !updateExistingValues) {
				gc += " , " + rdsFrameTrim;
			}
		}

		// the file stays as it is when no column could be read
		if (failedColumns > 0 && readColumns == 0) {
			this.rJavaTranslator.executeEmptyR("rm( " + gc + " ); gc();");
			throw new IllegalArgumentException("Could not read the values of any column of database " + databaseId);
		}

		// now save it to an RDS Files
		StringBuilder saveBuilder = new StringBuilder();
		if (rdsExists) {
			saveBuilder.append(retFrame + " <- rbind(" + retFrame + "," + rdsFrame + ");");
		}
		saveBuilder.append("saveRDS(" + retFrame + ", file = " + RSyntaxHelper.quote(filePath) + ");");
		this.rJavaTranslator.runR(saveBuilder.toString());

		// garbage cleanup
		this.rJavaTranslator.executeEmptyR("rm( " + gc + " ); gc();");

		// return true
		NounMetadata noun = new NounMetadata(true, PixelDataType.BOOLEAN);
		noun.addAdditionalReturn(new NounMetadata("Successfully cached instances for NLP searching",
				PixelDataType.CONST_STRING, PixelOperationType.SUCCESS));
		return noun;
	}

	/**
	 * Adds the distinct values of one column to the four lists, which are the
	 * columns of the table that is written. Every list gets one entry per value. A
	 * column without values adds nothing, and a column that cannot be read is
	 * logged and adds nothing.
	 *
	 * @param database         the database of the column
	 * @param colQs            the column, as {@code Table__Column} or only the name
	 *                         of a table
	 * @param databaseId       the id of the database
	 * @param databaseIdVector gets the id of the database
	 * @param tableVector      gets the table
	 * @param colVector        gets the column
	 * @param valueVector      gets the value, shortened when it is long
	 * @return whether the column could be read
	 */
	private boolean processSingleColumn(IDatabaseEngine database, String colQs, String databaseId,
			List<String> databaseIdVector, List<String> tableVector, List<String> colVector, List<String> valueVector) {
		// init variables for the col
		SelectQueryStruct qs = new SelectQueryStruct();

		QueryColumnSelector colSelector = new QueryColumnSelector(colQs);
		qs.addSelector(colSelector);

		// select only non-null values from database
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(colSelector, "!=", null, PixelDataType.NULL_VALUE));

		// select distinct values
		qs.setDistinct(true);

		// get the data for the db
		List<String> values = new ArrayList<>();
		try (IRawSelectWrapper iterator = WrapperManager.getInstance().getRawWrapper(database, qs)) {
			while (iterator.hasNext()) {
				// a longer value is cut to its first 50 characters
				String value = iterator.next().getValues()[0].toString();
				if (value.length() > 50) {
					value = value.substring(0, 50);
				}
				values.add(value.replace("\\", "/"));
			}
		} catch (Exception e) {
			classLogger.warn("Could not read the values of column {} in database {}", Utility.cleanLogString(colQs),
					databaseId, e);
			return false;
		}

		// for each value, create a row in our data table (i.e. add to the vector)
		for (String value : values) {
			databaseIdVector.add(databaseId);
			if (colQs.contains("__")) {
				String[] split = colQs.split("__");
				tableVector.add(split[0]);
				colVector.add(split[1]);
			} else {
				tableVector.add(colQs);
				colVector.add(colQs);
			}
			valueVector.add(value);
		}
		return true;
	}

	/**
	 * Adds the collected values to an R frame as rows, one for each entry of the
	 * lists.
	 *
	 * @param rdsFrame         the R variable of the frame to add the rows to
	 * @param tempFrame        the R variable to use for the new rows
	 * @param databaseIdVector the id of the database of each value
	 * @param tableVector      the table of each value
	 * @param colVector        the column of each value
	 * @param valueVector      the values
	 */
	private void addTable(String rdsFrame, String tempFrame, List<String> databaseIdVector, List<String> tableVector,
			List<String> colVector, List<String> valueVector) {
		// run this one separately to avoid the string getting too long
		String valueVectorName = "valueVector_" + Utility.getRandomString(5);
		String vectorScript = RSyntaxHelper.createStringRColVec(valueVector);
		String gc = valueVectorName;

		// just add the new vector name and run it
		vectorScript = valueVectorName + " <- " + vectorScript + ";";
		this.rJavaTranslator.runR(vectorScript);

		// rbind to current frame
		String addTableScript = tempFrame + " <- data.frame(AppID = "
				+ RSyntaxHelper.createStringRColVec(databaseIdVector) + " , Table = "
				+ RSyntaxHelper.createStringRColVec(tableVector) + " , Column = "
				+ RSyntaxHelper.createStringRColVec(colVector) + " , Value = " + valueVectorName
				+ ", stringsAsFactors = FALSE);" + rdsFrame + " <- rbind(" + rdsFrame + "," + tempFrame + ");";
		this.rJavaTranslator.runR(addTableScript);

		// garbage cleanup
		this.rJavaTranslator.executeEmptyR("rm( " + gc + ");");
	}

	/**
	 * Get the columns the caller asked for, leaving out the ones that do not hold
	 * strings
	 *
	 * @param databaseId the id of the database
	 * @param table      the table of the columns
	 * @return the string columns, or null when the caller gave no columns
	 * @throws IllegalArgumentException when columns are given without their table
	 */
	private List<String> getSpecificColumns(String databaseId, String table) {
		// see if defined as individual key
		GenRowStruct columnGrs = this.store.getGenRowStruct(this.keysToGet[2]);
		if (columnGrs != null) {
			if (columnGrs.size() > 0) {
				if (table == null || table.isEmpty()) {
					throw new IllegalArgumentException("Must provide the table of the columns");
				}
				List<Object> values = columnGrs.getAllValues();
				List<String> strValues = new Vector<String>();
				for (Object obj : values) {
					String objType = "";
					if (table.equals(obj.toString())) {
						objType = MasterDatabaseUtility.getBasicDataType(databaseId, obj.toString(), null);
					} else {
						objType = MasterDatabaseUtility.getBasicDataType(databaseId, obj.toString(), table);
					}

					if (objType.equals(SemossDataType.STRING.toString())) {
						strValues.add(obj.toString());
					}
				}
				return strValues;
			}
		}
		return null;
	}

	/**
	 * Determine if we should override existing values
	 *
	 * @return the value of the input, or false when it was not given
	 */
	private boolean updateExistingValues() {
		GenRowStruct grs = this.store.getGenRowStruct(this.keysToGet[3]);
		if (grs == null || grs.isEmpty()) {
			return false;
		}
		return (boolean) grs.get(0);
	}
}
