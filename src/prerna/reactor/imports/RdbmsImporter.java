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
package prerna.reactor.imports;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Vector;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.ITableDataFrame;
import prerna.algorithm.api.SemossDataType;
import prerna.ds.OwlTemporalEngineMeta;
import prerna.ds.rdbms.AbstractRdbmsFrame;
import prerna.ds.util.RdbmsQueryBuilder;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.sablecc2.om.Join;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * Loads rows into a frame that is held in a relational database, such as H2 or
 * SQLite.
 */
public class RdbmsImporter extends AbstractImporter {

	private static final Logger classLogger = LogManager.getLogger(RdbmsImporter.class);

	private AbstractRdbmsFrame dataframe;
	private AbstractSqlQueryUtil queryUtil;
	private SelectQueryStruct qs;
	private Iterator<IHeadersDataRow> it;

	/**
	 * Creates an importer that runs the query structure to get its rows.
	 *
	 * @param dataframe the frame to load the rows into
	 * @param qs        the query structure of the rows
	 */
	public RdbmsImporter(AbstractRdbmsFrame dataframe, SelectQueryStruct qs) {
		this(dataframe, qs, null);
	}

	/**
	 * Creates an importer for the rows of an iterator.
	 *
	 * @param dataframe the frame to load the rows into
	 * @param qs        the query structure of the rows
	 * @param it        the rows, or null to run the query structure for them
	 */
	public RdbmsImporter(AbstractRdbmsFrame dataframe, SelectQueryStruct qs, Iterator<IHeadersDataRow> it) {
		this.dataframe = dataframe;
		this.queryUtil = dataframe.getQueryUtil();
		this.qs = qs;
		this.it = it;
		if (this.it == null) {
			try {
				this.it = ImportUtility.generateIterator(this.qs, this.dataframe);
			} catch (Exception e) {
				classLogger.error("Failed to run the query for frame {}", dataframe.getName(), e);
				throw new SemossPixelException(
						new NounMetadata("Error occurred executing query before loading into frame",
								PixelDataType.CONST_STRING, PixelOperationType.ERROR));
			}
		}
	}

	@Override
	public void insertData() {
		ImportUtility.parseQueryStructToFlatTable(this.dataframe, this.qs, this.dataframe.getName(), this.it, false);
		processInsertData();
	}

	@Override
	public void insertData(OwlTemporalEngineMeta metaData) {
		this.dataframe.setMetaData(metaData);
		processInsertData();
	}

	/**
	 * Adds the rows to the frame, whose metadata has the columns by now. When that
	 * fails, the failure is logged and the frame still gets the columns.
	 */
	private void processInsertData() {
		Map<String, SemossDataType> rawDataTypeMap = this.dataframe.getMetaData().getHeaderToTypeMap();

		// the metadata has the names as table__column, and the frame only the column
		Map<String, SemossDataType> dataTypeMap = new HashMap<String, SemossDataType>();
		for (String rawHeader : rawDataTypeMap.keySet()) {
			dataTypeMap.put(rawHeader.split("__")[1], rawDataTypeMap.get(rawHeader));
		}

		String tableName = this.dataframe.getName();
		try {
			this.dataframe.addRowsViaIterator(this.it, tableName, dataTypeMap);
		} catch (Exception e) {
			classLogger.error("Failed to add the rows to frame {}", tableName, e);
			// the metadata lists the columns, so the table must have them too
			int size = dataTypeMap.size();
			String[] newHeaders = new String[size];
			String[] newTypes = new String[size];
			int counter = 0;
			for (String header : dataTypeMap.keySet()) {
				newHeaders[counter] = header;
				newTypes[counter] = this.dataframe.getQueryUtil().cleanType(dataTypeMap.get(header).toString());
				counter++;
			}
			try {
				this.dataframe.getBuilder().alterTableNewColumns(tableName, newHeaders, newTypes);
			} catch (Exception ex) {
				classLogger.error("Failed to add the columns to frame {}", tableName, ex);
			}
		}
	}

	/**
	 * Joins the rows with the rows of the frame. When the frame has all of their
	 * columns already, the rows update the rows of the frame with the same values
	 * in the join columns, and the others are added.
	 */
	@Override
	public ITableDataFrame mergeData(List<Join> joins) {
		String[] origHeaders = this.dataframe.getColumnHeaders();
		List<IQuerySelector> newSelectors = getSelectors();
		int numNew = newSelectors.size();
		String[] newHeaders = new String[numNew];
		for (int i = 0; i < numNew; i++) {
			newHeaders[i] = newSelectors.get(i).getAlias();
		}
		boolean performMerge = allHeadersAccounted(origHeaders, newHeaders, joins);
		if (performMerge) {
			return performMerge(joins, origHeaders, newHeaders);
		} else {
			return performJoin(joins);
		}
	}

	/**
	 * Gets the columns of the new rows. A query that is written by hand has no
	 * selectors, so its columns come from its result.
	 *
	 * @return a selector for each column
	 */
	private List<IQuerySelector> getSelectors() {
		if (this.qs instanceof HardSelectQueryStruct) {
			String[] headers = ((IRawSelectWrapper) this.it).getHeaders();
			List<IQuerySelector> selectors = new Vector<IQuerySelector>();
			for (int i = 0; i < headers.length; i++) {
				selectors.add(new QueryColumnSelector(headers[i]));
			}
			return selectors;
		} else {
			return qs.getSelectors();
		}
	}

	/**
	 * Updates the rows of the frame with the new rows, and adds the ones that the
	 * frame does not have.
	 *
	 * @param joins       the columns to match the rows on
	 * @param origHeaders the columns of the frame
	 * @param newHeaders  the columns of the new rows
	 * @return the frame
	 */
	private ITableDataFrame performMerge(List<Join> joins, String[] origHeaders, String[] newHeaders) {
		String leftTableName = this.dataframe.getName();
		Map<String, SemossDataType> leftTableTypes = this.dataframe.getMetaData().getHeaderToTypeMap();

		// the new rows go into a table of their own, which is merged into the frame
		String rightTableName = Utility.getRandomString(6);
		Map<String, SemossDataType> rightTableTypes = ImportUtility.getTypesFromQs(this.qs, this.it);
		this.dataframe.addRowsViaIterator(this.it, rightTableName, rightTableTypes);

		String mergeTable = rightTableName;

		// the merge needs every column of the frame, so a join with the frame adds the
		// ones that the new rows do not have
		if (origHeaders.length != newHeaders.length) {
			String innerJoinTable = Utility.getRandomString(6);
			Set<String> removeHeaders = new HashSet<String>();
			MAIN_LOOP: for (String rightTableHeader : rightTableTypes.keySet()) {
				for (Join join : joins) {
					if (rightTableHeader.equals(join.getRColumn())) {
						continue MAIN_LOOP;
					}
				}
				for (String leftTableHeader : leftTableTypes.keySet()) {
					String leftTableAlias = leftTableHeader;
					if (leftTableAlias.contains("__")) {
						leftTableAlias = leftTableHeader.split("__")[1];
					}
					if (leftTableAlias.equals(rightTableHeader)) {
						// both tables have the column, and the value of the new row is used
						removeHeaders.add(leftTableHeader);
					}
				}
			}
			leftTableTypes.keySet().removeAll(removeHeaders);
			String joinQuery = queryUtil.createNewTableFromJoiningTables(innerJoinTable, leftTableName, leftTableTypes,
					rightTableName, rightTableTypes, joins, new HashMap<String, String>(),
					new HashMap<String, String>(), false);
			try {
				this.dataframe.getBuilder().runQuery(joinQuery);
			} catch (Exception e) {
				classLogger.error("Failed to join the new rows with frame {}", leftTableName, e);
			}
			mergeTable = innerJoinTable;

			dropTemporaryTable(rightTableName);
		}
		// the merge needs the columns in the order of the table
		origHeaders = this.dataframe.getBuilder().getHeaders(leftTableName);
		String[] keyColumns = new String[leftTableTypes.keySet().size()];
		int counter = 0;
		for (String col : leftTableTypes.keySet()) {
			keyColumns[counter] = col.split("__")[1];
			counter++;
		}
		try {
			// the names are part of the SQL, so they can only have letters, digits, _ and $
			String safeLeftTable = leftTableName.replaceAll("[^A-Za-z0-9_$]", "");
			String safeMergeTable = mergeTable.replaceAll("[^A-Za-z0-9_$]", "");
			if (!safeLeftTable.equals(leftTableName) || !safeMergeTable.equals(mergeTable)
					|| !safeLeftTable.matches("[A-Za-z_][A-Za-z0-9_$]*")
					|| !safeMergeTable.matches("[A-Za-z_][A-Za-z0-9_$]*")) {
				throw new IllegalArgumentException("Invalid frame table name");
			}
			String[] safeKeys = new String[keyColumns.length];
			for (int i = 0; i < keyColumns.length; i++) {
				safeKeys[i] = keyColumns[i].replaceAll("[^A-Za-z0-9_$]", "");
				if (!safeKeys[i].equals(keyColumns[i]) || !safeKeys[i].matches("[A-Za-z_][A-Za-z0-9_$]*")) {
					throw new IllegalArgumentException("Invalid frame key column");
				}
			}
			String[] safeHeaders = new String[origHeaders.length];
			for (int i = 0; i < origHeaders.length; i++) {
				safeHeaders[i] = origHeaders[i].replaceAll("[^A-Za-z0-9_$]", "");
				if (!safeHeaders[i].equals(origHeaders[i]) || !safeHeaders[i].matches("[A-Za-z_][A-Za-z0-9_$]*")) {
					throw new IllegalArgumentException("Invalid frame column");
				}
			}
			this.dataframe.getBuilder().runQuery(
					RdbmsQueryBuilder.makeMergeIntoQuery(safeLeftTable, safeMergeTable, safeKeys, safeHeaders));
		} catch (Exception e) {
			classLogger.error("Failed to merge the new rows into frame {}", leftTableName, e);
		}
		dropTemporaryTable(mergeTable);

		return this.dataframe;
	}

	/**
	 * Joins the new rows with the frame, and replaces the table of the frame with
	 * the result.
	 *
	 * @param joins the columns to join on, with the type of each join
	 * @return the frame
	 */
	private AbstractRdbmsFrame performJoin(List<Join> joins) {
		Map<String, SemossDataType> leftTableTypes = this.dataframe.getMetaData().getHeaderToTypeMap();

		Map<String, SemossDataType> rightTableTypes = ImportUtility.getTypesFromQs(this.qs, this.it);

		// the tables for the two halves of an outer join
		String leftJoinReturnTableName = null;
		String rightJoinReturnTableName = null;

		// a new column with the name of a frame column gets another name, unless the
		// tables are joined on it. The columns of the frame keep their names.
		Set<String> leftTableHeaders = leftTableTypes.keySet();
		Set<String> rightTableHeaders = rightTableTypes.keySet();
		Set<String> rightTableJoinCols = getRightJoinColumns(joins);
		Map<String, String> rightTableAlias = new HashMap<String, String>();
		Map<String, String> leftTableAlias = new HashMap<String, String>();
		for (String leftTableHeader : leftTableHeaders) {
			if (leftTableHeader.contains("__")) {
				leftTableHeader = leftTableHeader.split("__")[1];
			}
			String dupRightTableHeader = setIgnoreCaseMatch(leftTableHeader, rightTableHeaders, rightTableJoinCols);
			if (dupRightTableHeader != null) {
				rightTableAlias.put(dupRightTableHeader, leftTableHeader + "_1");
			}
		}

		// the result has its own table until it replaces the table of the frame
		String returnTableName = Utility.getRandomString(6);
		String leftTableName = this.dataframe.getName();
		String rightTableName = Utility.getRandomString(6);

		try {
			this.dataframe.addRowsViaIterator(this.it, rightTableName, rightTableTypes);

			generateIndicesOnJoinColumns(leftTableName, rightTableName, joins);

			if (joins.get(0).getJoinType().equals("outer.join")) {
				// H2 has no full outer join, so a left and a right outer join give the two
				// halves and a union puts them together
				joins.get(0).setJoinType("left.outer.join");
				leftJoinReturnTableName = Utility.getRandomString(6);
				String leftOuterJoin = queryUtil.createNewTableFromJoiningTables(leftJoinReturnTableName, leftTableName,
						leftTableTypes, rightTableName, rightTableTypes, joins, leftTableAlias, rightTableAlias, false);
				this.dataframe.getBuilder().runQuery(leftOuterJoin);

				joins.get(0).setJoinType("right.outer.join");
				rightJoinReturnTableName = Utility.getRandomString(6);
				String rightOuterJoin = queryUtil.createNewTableFromJoiningTables(rightJoinReturnTableName,
						leftTableName, leftTableTypes, rightTableName, rightTableTypes, joins, leftTableAlias,
						rightTableAlias, false);
				this.dataframe.getBuilder().runQuery(rightOuterJoin);

				String unionQuery = "CREATE TABLE " + returnTableName + " AS (SELECT * FROM " + leftJoinReturnTableName
						+ " UNION " + " SELECT * FROM " + rightJoinReturnTableName + ")";
				this.dataframe.getBuilder().runQuery(unionQuery);
			} else {
				String joinQuery = queryUtil.createNewTableFromJoiningTables(returnTableName, leftTableName,
						leftTableTypes, rightTableName, rightTableTypes, joins, leftTableAlias, rightTableAlias, true);
				this.dataframe.getBuilder().runQuery(joinQuery);
			}
		} catch (Exception e) {
			classLogger.error("Failed to join the new rows with frame {}", leftTableName, e);
			throw new IllegalArgumentException(e.getMessage(), e);
		} finally {
			if (leftJoinReturnTableName != null) {
				dropTemporaryTable(leftJoinReturnTableName);
			}
			if (rightJoinReturnTableName != null) {
				dropTemporaryTable(rightJoinReturnTableName);
			}
			dropTemporaryTable(rightTableName);
		}

		// the joined table takes the place and the name of the table of the frame
		try {
			this.dataframe.getBuilder().runQuery(queryUtil.dropTable(leftTableName));
		} catch (Exception e) {
			classLogger.error("Failed to drop the table of frame {} before its replacement", leftTableName, e);
		}
		try {
			this.dataframe.getBuilder().runQuery(queryUtil.alterTableName(returnTableName, leftTableName));
		} catch (Exception e) {
			classLogger.error("Failed to rename table {} to frame {}", returnTableName, leftTableName, e);
		}

		updateMetaWithAlias(this.dataframe, this.qs, this.it, joins, rightTableAlias);
		return this.dataframe;
	}

	/**
	 * Drops a table that only held rows during a merge. A failure is logged,
	 * because the frame does not use the table.
	 *
	 * @param tableName the name of the table
	 */
	private void dropTemporaryTable(String tableName) {
		try {
			this.dataframe.getBuilder().runQuery(queryUtil.dropTable(tableName));
		} catch (Exception e) {
			classLogger.error("Failed to drop temporary table {}", tableName, e);
		}
	}

	/**
	 * Adds an index on the join columns of both tables, which makes the join
	 * faster.
	 *
	 * @param leftTable  the table of the frame
	 * @param rightTable the table of the new rows
	 * @param joins      the joins
	 */
	private void generateIndicesOnJoinColumns(String leftTable, String rightTable, List<Join> joins) {
		for (Join j : joins) {
			String leftCol = j.getLColumn();
			if (leftCol.contains("__")) {
				leftCol = leftCol.split("__")[1];
			}
			String rightCol = j.getRColumn();
			if (rightCol.contains("__")) {
				rightCol = rightCol.split("__")[1];
			}
			generateIndices(leftTable, leftCol);
			generateIndices(rightTable, rightCol);
		}
	}

	/**
	 * Adds an index on a column. A failure is logged, because the join also works
	 * without the index.
	 *
	 * @param tableName  the name of the table
	 * @param columnName the name of the column
	 */
	private void generateIndices(String tableName, String columnName) {
		try {
			this.dataframe.getBuilder().addColumnIndex(tableName, columnName);
		} catch (Exception e) {
			classLogger.error("Failed to add an index on column {} of table {}", columnName, tableName, e);
		}
	}

}
