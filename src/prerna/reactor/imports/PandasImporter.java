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
import prerna.ds.py.PandasFrame;
import prerna.ds.py.PandasSyntaxHelper;
import prerna.engine.api.IHeadersDataRow;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.sablecc2.om.Join;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

/**
 * Loads rows into a frame that is held in Python as a pandas data frame.
 */
public class PandasImporter extends AbstractImporter {

	private static final Logger classLogger = LogManager.getLogger(PandasImporter.class);

	private PandasFrame dataframe;
	private SelectQueryStruct qs;
	private Iterator<IHeadersDataRow> it;

	/**
	 * Creates an importer that runs the query structure to get its rows.
	 *
	 * @param dataframe the frame to load the rows into
	 * @param qs        the query structure of the rows
	 */
	public PandasImporter(PandasFrame dataframe, SelectQueryStruct qs) {
		this(dataframe, qs, null);
	}

	/**
	 * Creates an importer for the rows of an iterator.
	 *
	 * @param dataframe the frame to load the rows into
	 * @param qs        the query structure of the rows
	 * @param it        the rows, or null to run the query structure for them
	 */
	public PandasImporter(PandasFrame dataframe, SelectQueryStruct qs, Iterator<IHeadersDataRow> it) {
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
		this.dataframe.addRowsViaIterator(this.it, tempTableName, newColumnsToTypeMap);
		for (String oldColName : rightTableAlias.keySet()) {
			this.dataframe.runScript(
					PandasSyntaxHelper.alterColumnName(tempTableName, oldColName, rightTableAlias.get(oldColName)));
		}

		String returnTable = this.dataframe.getName();
		String leftTableName = returnTable;

		// all the joins must have the same type
		String joinType = null;
		Set<String> joinTypeSet = new HashSet<>();
		List<Map<String, String>> joinCols = new ArrayList<>();
		List<String> joinComparators = new ArrayList<>();
		boolean nonEqui = false;
		for (Join joinItem : joins) {
			joinType = joinItem.getJoinType();
			joinTypeSet.add(joinType);
			// the columns come as table__column, and pandas only takes the column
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

			String joinComparator = joinItem.getComparator();
			if (!IQueryFilter.comparatorIsEquals(joinComparator)) {
				nonEqui = true;
			}
			joinComparators.add(joinComparator);
		}

		if (joinTypeSet.size() > 1) {
			this.dataframe.runScript("del " + tempTableName);
			throw new SemossPixelException(
					new NounMetadata("Mixed join conditions cannot be applied on the python frame type",
							PixelDataType.CONST_STRING, PixelOperationType.ERROR));
		}
		this.dataframe.merge(returnTable, leftTableName, tempTableName, joinType, joinCols, joinComparators, nonEqui);
		// the wrapper around the frame in Python keeps the table too
		this.dataframe.runScript(this.dataframe.getWrapperName() + ".cache['data'] = " + returnTable);
		this.dataframe.runScript("del " + tempTableName);

		updateMetaWithAlias(this.dataframe, this.qs, this.it, joins, rightTableAlias);
		return this.dataframe;
	}
}
