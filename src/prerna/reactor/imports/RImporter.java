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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.ITableDataFrame;
import prerna.algorithm.api.SemossDataType;
import prerna.ds.OwlTemporalEngineMeta;
import prerna.ds.r.RDataTable;
import prerna.ds.r.RSyntaxHelper;
import prerna.engine.api.IHeadersDataRow;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.sablecc2.om.Join;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * Loads rows into a frame that is held in R.
 */
public class RImporter extends AbstractImporter {

	private static final Logger classLogger = LogManager.getLogger(RImporter.class);

	private RDataTable dataframe;
	private SelectQueryStruct qs;
	private Iterator<IHeadersDataRow> it;

	/**
	 * Creates an importer that runs the query structure to get its rows.
	 *
	 * @param dataframe the frame to load the rows into
	 * @param qs        the query structure of the rows
	 */
	public RImporter(RDataTable dataframe, SelectQueryStruct qs) {
		this(dataframe, qs, null);
	}

	/**
	 * Creates an importer for the rows of an iterator.
	 *
	 * @param dataframe the frame to load the rows into
	 * @param qs        the query structure of the rows
	 * @param it        the rows, or null to run the query structure for them
	 */
	public RImporter(RDataTable dataframe, SelectQueryStruct qs, Iterator<IHeadersDataRow> it) {
		this.dataframe = dataframe;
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
	 * Adds the rows to the frame, whose metadata has the columns by now.
	 */
	private void processInsertData() {
		this.dataframe.addRowsViaIterator(this.it);
	}

	@Override
	public ITableDataFrame mergeData(List<Join> joins) {
		Map<String, SemossDataType> leftTableTypes = this.dataframe.getMetaData().getHeaderToTypeMap();
		Map<String, SemossDataType> rightTableTypes = ImportUtility.getTypesFromQs(this.qs, this.it);

		// the tables for the two halves of an outer join that needs SQL
		String leftJoinReturnTableName = null;
		String rightJoinReturnTableName = null;

		// a new column with the name of a frame column gets another name, unless the
		// tables are joined on it. The columns of the frame keep their names.
		Set<String> leftTableHeaders = leftTableTypes.keySet();
		Set<String> rightTableHeaders = rightTableTypes.keySet();
		Set<String> rightTableJoinCols = getRightJoinColumns(joins);

		Map<String, String> rightTableAlias = new HashMap<String, String>();

		for (String leftTableHeader : leftTableHeaders) {
			if (leftTableHeader.contains("__")) {
				leftTableHeader = leftTableHeader.split("__")[1];
			}
			String dupRightTableHeader = setIgnoreCaseMatch(leftTableHeader, rightTableHeaders, rightTableJoinCols);
			if (dupRightTableHeader != null) {
				rightTableAlias.put(dupRightTableHeader, leftTableHeader + "_1");
			}
		}

		// the new rows go into a table of their own, which the frame is joined with
		String tempTableName = Utility.getRandomString(6);
		Map<String, SemossDataType> newColumnsToTypeMap = ImportUtility.getTypesFromQs(this.qs, it);

		try {
			this.dataframe.addRowsViaIterator(this.it, tempTableName, newColumnsToTypeMap);

			String returnTable = this.dataframe.getName();
			String leftTableName = returnTable;

			// all the joins must have the same type
			String joinType = null;
			String joinComparator = null;
			Boolean isComplexJoin = false;
			Set<String> joinTypeSet = new HashSet<>();
			List<Map<String, String>> joinCols = new ArrayList<>();
			for (Join joinItem : joins) {
				joinType = joinItem.getJoinType();
				joinTypeSet.add(joinType);
				joinComparator = joinItem.getComparator();
				// the merge of R only compares with equals, so other comparators need SQL
				if (!IQueryFilter.comparatorIsEquals(joinComparator)) {
					isComplexJoin = true;
				}
				// the columns come as table__column, and R only takes the column
				Map<String, String> joinColMapping = new HashMap<>();
				String jSelector = joinItem.getLColumn();
				if (jSelector.contains("__")) {
					jSelector = jSelector.split("__")[1];
				}
				String jQualifier = joinItem.getRColumn();
				if (jQualifier.contains("__")) {
					jQualifier = jQualifier.split("__")[1];
				}
				joinColMapping.put(jSelector, jQualifier);
				joinCols.add(joinColMapping);
			}

			if (joinTypeSet.size() > 1) {
				throw new SemossPixelException(
						new NounMetadata("Mixed join conditions cannot be applied on the R frame type",
								PixelDataType.CONST_STRING, PixelOperationType.ERROR));
			}

			// a merge needs the new names in the table, and SQL sets them in the query
			if (!isComplexJoin) {
				for (String oldColName : rightTableAlias.keySet()) {
					this.dataframe.executeRScript(
							RSyntaxHelper.alterColumnName(tempTableName, oldColName, rightTableAlias.get(oldColName)));
				}
			}

			updateTypesForJoin(leftTableTypes, tempTableName, newColumnsToTypeMap, joinCols);

			// the sqldf package runs SQL on the tables of R
			if (isComplexJoin) {
				StringBuilder joinQuery = new StringBuilder();
				returnTable = Utility.getRandomString(6);
				Map<String, String> leftTableAlias = new HashMap<String, String>();
				AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.POSTGRES);
				try {
					String[] packages = { "sqldf" };
					this.dataframe.getBuilder().getRJavaTranslator().checkPackages(packages);
				} catch (Exception e) {
					throw new IllegalArgumentException(
							"Must install sqldf package in order to perform complex joins in R", e);
				}
				joinQuery.append("library(\"sqldf\");");

				if (joins.get(0).getJoinType().equals("outer.join")) {
					// SQLite, which runs the query, has no full outer join, so a left join in each
					// direction gives the two halves and a union puts them together
					joins.get(0).setJoinType("left.outer.join");
					leftJoinReturnTableName = Utility.getRandomString(6);
					String leftOuterJoin = queryUtil.selectFromJoiningTables(leftTableName, leftTableTypes,
							tempTableName, newColumnsToTypeMap, joins, leftTableAlias, rightTableAlias, false);

					joinQuery(joinQuery, leftOuterJoin, leftJoinReturnTableName);

					rightJoinReturnTableName = Utility.getRandomString(6);
					String rightOuterJoin = queryUtil.selectFromJoiningTables(leftTableName, leftTableTypes,
							tempTableName, newColumnsToTypeMap, joins, leftTableAlias, rightTableAlias, true);

					joinQuery(joinQuery, rightOuterJoin, rightJoinReturnTableName);

					String unionQuery = "SELECT * FROM " + leftJoinReturnTableName + " UNION ALL " + " SELECT * FROM "
							+ rightJoinReturnTableName;
					joinQuery(joinQuery, unionQuery, leftTableName);
					this.dataframe.executeRScript(joinQuery.toString());
				} else if (joins.get(0).getJoinType().equals("right.outer.join")) {
					joins.get(0).setJoinType("left.outer.join");
					String rightjoinQuery = queryUtil.selectFromJoiningTables(leftTableName, leftTableTypes,
							tempTableName, newColumnsToTypeMap, joins, leftTableAlias, rightTableAlias, true);
					joinQuery(joinQuery, rightjoinQuery, leftTableName);
					this.dataframe.executeRScript(joinQuery.toString());
				} else {

					String leftjoinQuery = queryUtil.selectFromJoiningTables(leftTableName, leftTableTypes,
							tempTableName, newColumnsToTypeMap, joins, leftTableAlias, rightTableAlias, false);
					joinQuery(joinQuery, leftjoinQuery, leftTableName);
					this.dataframe.executeRScript(joinQuery.toString());
				}

			} else {
				String mergeString = RSyntaxHelper.getMergeSyntax(returnTable, leftTableName, tempTableName, joinType,
						joinCols);
				this.dataframe.executeRScript(mergeString);
			}
			this.dataframe.removeAllColumnIndex();

			updateMetaWithAlias(this.dataframe, this.qs, this.it, joins, rightTableAlias);
		} finally {
			if (leftJoinReturnTableName != null) {
				try {
					this.dataframe.executeRScript("rm(" + leftJoinReturnTableName + ")");
				} catch (Exception e) {
					classLogger.error("Failed to remove temporary R table {}", leftJoinReturnTableName, e);
				}
			}
			if (rightJoinReturnTableName != null) {
				try {
					this.dataframe.executeRScript("rm(" + rightJoinReturnTableName + ")");
				} catch (Exception e) {
					classLogger.error("Failed to remove temporary R table {}", rightJoinReturnTableName, e);
				}
			}

			this.dataframe.executeRScript("rm(" + tempTableName + ")");
		}

		return this.dataframe;
	}

	/**
	 * Gives the join columns of the new rows the type that they have in the frame,
	 * because R only joins columns of the same type.
	 *
	 * @param existingTableTypes  the types of the columns of the frame
	 * @param tempTable           the name of the R table with the new rows
	 * @param newColumnsToTypeMap the types of the columns of the new rows
	 * @param joins               for each join, the column of the frame with the
	 *                            column of the new rows
	 */
	private void updateTypesForJoin(Map<String, SemossDataType> existingTableTypes, String tempTable,
			Map<String, SemossDataType> newColumnsToTypeMap, List<Map<String, String>> joins) {
		StringBuilder builder = new StringBuilder();
		for (Map<String, String> j : joins) {
			String existingColName = j.keySet().iterator().next();
			SemossDataType existingType = existingTableTypes.get(existingColName);
			if (existingType == null) {
				existingType = existingTableTypes.get(this.dataframe.getName() + "__" + existingColName);
			}
			String joinColumnInTempFrame = j.get(existingColName);
			SemossDataType joinColumnInTempFrameType = newColumnsToTypeMap.get(joinColumnInTempFrame);

			if (existingType != joinColumnInTempFrameType) {
				if (existingType == SemossDataType.STRING) {
					builder.append(RSyntaxHelper.alterColumnTypeToCharacter(tempTable, joinColumnInTempFrame))
							.append(";");

				} else if (existingType == SemossDataType.INT) {
					builder.append(RSyntaxHelper.alterColumnTypeToInteger(tempTable, joinColumnInTempFrame))
							.append(";");

				} else if (existingType == SemossDataType.DOUBLE) {
					builder.append(RSyntaxHelper.alterColumnTypeToNumeric(tempTable, joinColumnInTempFrame))
							.append(";");

				} else if (existingType == SemossDataType.FACTOR) {
					builder.append(RSyntaxHelper.alterColumnTypeToFactor(tempTable, joinColumnInTempFrame)).append(";");

				} else if (existingType == SemossDataType.DATE) {
					builder.append(RSyntaxHelper.alterColumnTypeToDate(tempTable, null, joinColumnInTempFrame))
							.append(";");

				} else if (existingType == SemossDataType.TIMESTAMP) {
					builder.append(RSyntaxHelper.alterColumnTypeToDateTime(tempTable, null, joinColumnInTempFrame))
							.append(";");

				}
			}
		}

		String changeTypeScript = builder.toString();
		if (!changeTypeScript.isEmpty()) {
			this.dataframe.executeRScript(changeTypeScript);
		}
	}

	/**
	 * Adds the R commands that run a SQL query and keep its result as a data table.
	 *
	 * @param rsb             the script that gets the commands
	 * @param sqlQuery        the SQL query
	 * @param returnTableName the name of the R table for the result
	 */
	private void joinQuery(StringBuilder rsb, String sqlQuery, String returnTableName) {
		rsb.append(returnTableName).append(" <- sqldf(").append(RSyntaxHelper.quote(sqlQuery)).append(");");
		rsb.append(returnTableName).append(" <- as.data.table(").append(returnTableName).append(");");
	}
}
