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

import java.sql.PreparedStatement;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.DataFrameTypeEnum;
import prerna.algorithm.api.ITableDataFrame;
import prerna.algorithm.api.SemossDataType;
import prerna.ds.OwlTemporalEngineMeta;
import prerna.ds.nativeframe.NativeFrame;
import prerna.ds.py.PyUtils;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.masterdatabase.utility.MetadataUtility;
import prerna.query.querystruct.AbstractQueryStruct;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.joins.BasicRelationship;
import prerna.query.querystruct.joins.IRelation;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.transform.QSAliasToPhysicalConverter;
import prerna.reactor.frame.FrameFactory;
import prerna.reactor.frame.r.util.RJavaTranslatorFactory;
import prerna.sablecc2.om.Join;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ConnectionUtils;

/**
 * Adds a query to a native frame. The frame holds a query on a database instead
 * of rows, so an import changes that query and loads nothing.
 */
public class NativeImporter extends AbstractImporter {

	private static final Logger classLogger = LogManager.getLogger(NativeImporter.class);

	private NativeFrame dataframe;
	private SelectQueryStruct qs;
	private Iterator<IHeadersDataRow> it;

	/**
	 * Creates an importer for a query structure.
	 *
	 * @param dataframe the frame
	 * @param qs        the query structure to add to the query of the frame
	 */
	public NativeImporter(NativeFrame dataframe, SelectQueryStruct qs) {
		this.dataframe = dataframe;
		this.qs = qs;
	}

	/**
	 * Creates an importer for a query structure that ran already.
	 *
	 * @param dataframe the frame
	 * @param qs        the query structure to add to the query of the frame
	 * @param it        the rows of the query structure, or null. They are only
	 *                  loaded when data of another source is joined with the frame.
	 */
	public NativeImporter(NativeFrame dataframe, SelectQueryStruct qs, Iterator<IHeadersDataRow> it) {
		this.dataframe = dataframe;
		this.qs = qs;
		this.it = it;
	}

	/**
	 * Makes the query structure the query of the frame. SQL that is written by hand
	 * becomes a subquery, so the frame can add filters and other columns around it.
	 */
	@Override
	public void insertData() {
		SemossDataType[] executedDataTypes = null;
		String[] columnNames = null;
		IDatabaseEngine database = this.qs.retrieveQueryStructEngine();
		if (this.qs.getQsType() == AbstractQueryStruct.QUERY_STRUCT_TYPE.RAW_ENGINE_QUERY
				&& database instanceof IRDBMSEngine) {
			IRDBMSEngine rdbms = (IRDBMSEngine) database;
			String query = ((HardSelectQueryStruct) this.qs).getQuery();
			// preparing the query gives its columns without running it
			PreparedStatement ps = null;
			try {
				ps = rdbms.getPreparedStatement(query);
				ResultSetMetaData rsMeta = ps.getMetaData();
				int numCols = rsMeta.getColumnCount();
				columnNames = new String[numCols];
				executedDataTypes = new SemossDataType[numCols];
				for (int i = 0; i < numCols; i++) {
					columnNames[i] = rsMeta.getColumnName(i + 1);
					executedDataTypes[i] = SemossDataType.convertStringToDataType(rsMeta.getColumnTypeName(i + 1));
				}
			} catch (SQLException e) {
				classLogger.error("Failed to read the columns of the query for frame {}", this.dataframe.getName(), e);
				throw new IllegalArgumentException("Unable to read the columns of the query: " + e.getMessage(), e);
			} finally {
				ConnectionUtils.closeAllConnectionsIfPooling(rdbms, ps);
			}

			String customFromAlias = "customquery";
			SelectQueryStruct newQs = new SelectQueryStruct();
			newQs.setEngineId(this.qs.getEngineId());
			newQs.setEngine(this.qs.getEngine());
			newQs.setCustomFrom(query);
			newQs.setCustomFromAliasName(customFromAlias);
			for (String p : columnNames) {
				QueryColumnSelector selector = new QueryColumnSelector();
				selector.setTable(customFromAlias);
				selector.setTableAlias(customFromAlias);
				selector.setColumn(p);
				String alias = p;
				while (alias.contains("__")) {
					alias = alias.replace("__", "_");
				}
				selector.setAlias(alias);
				newQs.addSelector(selector);
			}

			newQs.setBigDataEngine(this.qs.getBigDataEngine());
			newQs.setPragmap(this.qs.getPragmap());

			this.qs = newQs;
			this.qs.setQsType(AbstractQueryStruct.QUERY_STRUCT_TYPE.ENGINE);
		} else {
			if (it instanceof IRawSelectWrapper) {
				executedDataTypes = ((IRawSelectWrapper) it).getTypes();
			}
		}
		boolean ignore = true;
		AbstractQueryStruct.QUERY_STRUCT_TYPE qsType = this.qs.getQsType();
		if (qsType == AbstractQueryStruct.QUERY_STRUCT_TYPE.ENGINE
				|| qsType == AbstractQueryStruct.QUERY_STRUCT_TYPE.RAW_ENGINE_QUERY
				|| qsType == AbstractQueryStruct.QUERY_STRUCT_TYPE.RAW_JDBC_ENGINE_QUERY) {
			ignore = MetadataUtility.ignoreConceptData(this.qs.getEngineId());
		} else if (qsType == AbstractQueryStruct.QUERY_STRUCT_TYPE.FRAME
				&& qs.getFrame().getFrameType() == DataFrameTypeEnum.NATIVE) {
			ignore = MetadataUtility.ignoreConceptData(((NativeFrame) qs.getFrame()).getEngineId());
			this.qs.setEngineId(((NativeFrame) qs.getFrame()).getEngineId());
			this.qs.setQsType(AbstractQueryStruct.QUERY_STRUCT_TYPE.ENGINE);
			this.qs = QSAliasToPhysicalConverter.getPhysicalQs(this.qs, qs.getFrame().getMetaData());
		}

		ImportUtility.parseNativeQueryStructIntoMeta(this.dataframe, this.qs, ignore, executedDataTypes);
		this.dataframe.mergeQueryStruct(this.qs);
	}

	@Override
	public void insertData(OwlTemporalEngineMeta metaData) {
		this.dataframe.setMetaData(metaData);
		this.dataframe.mergeQueryStruct(this.qs);
	}

	@Override
	public ITableDataFrame mergeData(List<Join> joins) throws Exception {
		AbstractQueryStruct.QUERY_STRUCT_TYPE qsType = this.qs.getQsType();
		String engineId = this.dataframe.getEngineId();

		if (qsType == AbstractQueryStruct.QUERY_STRUCT_TYPE.ENGINE && engineId.equals(this.qs.getEngineId())) {
			boolean ignore = MetadataUtility.ignoreConceptData(engineId);
			if (ignore) {
				appendNecessaryRels(joins);
			}
			ImportUtility.parseNativeQueryStructIntoMeta(this.dataframe, this.qs, ignore, null);
			this.dataframe.mergeQueryStruct(this.qs);
			return this.dataframe;
		} else {
			// one query cannot read from another database, so the rows of both are loaded
			return generateNewFrame(joins);
		}
	}

	/**
	 * Adds the joins to the relationships of the query structure, unless it has
	 * them already. The join column of the query structure is then left out of its
	 * selectors, because the frame has that column.
	 *
	 * @param joins the joins
	 */
	public void appendNecessaryRels(List<Join> joins) {
		Set<IRelation> relations = this.qs.getRelations();
		List<IQuerySelector> selectors = this.qs.getSelectors();

		int numJoins = joins.size();
		List<IRelation> relsToAdd = new ArrayList<>();

		J_LOOP: for (int i = 0; i < numJoins; i++) {
			Join j = joins.get(i);
			BasicRelationship jRel = new BasicRelationship(
					new String[] { j.getRColumn(), j.getJoinType(), j.getLColumn() });
			for (IRelation rel : relations) {
				if (jRel.equals(rel)) {
					continue J_LOOP;
				}
			}
			relsToAdd.add(jRel);
			Iterator<IQuerySelector> it = selectors.iterator();
			while (it.hasNext()) {
				if (it.next().getQueryStructName().equals(j.getRColumn())) {
					it.remove();
					break;
				}
			}
		}

		for (IRelation rel : relsToAdd) {
			this.qs.addRelation(rel);
		}
	}

	/**
	 * Loads the rows of this frame into a new frame with the same name, and joins
	 * the rows of the query structure with it.
	 *
	 * @param joins the columns to join on, with the type of each join
	 * @return the new frame
	 * @throws Exception if a query fails or the rows are over the size limit of a
	 *                   frame
	 */
	private ITableDataFrame generateNewFrame(List<Join> joins) throws Exception {
		// load all the rows of this frame first
		SelectQueryStruct nativeQs = this.dataframe.getQueryStruct();
		nativeQs = QSAliasToPhysicalConverter.getPhysicalQs(nativeQs, this.dataframe.getMetaData());
		IRawSelectWrapper nativeFrameIt = this.dataframe.query(nativeQs);
		ITableDataFrame newFrame = null;
		boolean merged = false;
		try {
			requireWithinLimit(FrameSizeRetrictions.sizeWithinLimit(nativeFrameIt.getNumRecords()));
			newFrame = FrameFactory.getFrame(this.in, getNewFrameType().getTypeAsString(), this.dataframe.getName());
			ImportFactory.getImporter(newFrame, nativeQs, nativeFrameIt).insertData();

			ITableDataFrame mergedFrame = mergeNewRows(newFrame, joins);
			merged = true;
			return mergedFrame;
		} finally {
			closeSource(nativeFrameIt, this.dataframe);
			// nothing uses the new frame when the merge fails
			if (!merged && newFrame != null) {
				newFrame.close();
			}
		}
	}

	/**
	 * Gets the type of the frame that the rows are loaded into: an R frame when
	 * this server has R, a pandas frame when it only has Python, and a grid frame
	 * when it has neither.
	 *
	 * @return the type
	 */
	private static DataFrameTypeEnum getNewFrameType() {
		if (RJavaTranslatorFactory.rEnabled()) {
			return DataFrameTypeEnum.R;
		}
		if (PyUtils.pyEnabled()) {
			return DataFrameTypeEnum.PYTHON;
		}
		return DataFrameTypeEnum.GRID;
	}

	/**
	 * Joins the rows of the query structure with the frame that has the rows of
	 * this one, and closes them.
	 *
	 * @param newFrame the frame with the rows of this frame
	 * @param joins    the columns to join on, with the type of each join
	 * @return the frame with the joined rows
	 * @throws Exception if the query fails or the rows are over the size limit of a
	 *                   frame
	 */
	private ITableDataFrame mergeNewRows(ITableDataFrame newFrame, List<Join> joins) throws Exception {
		Iterator<IHeadersDataRow> newRows = this.it;
		if (newRows == null) {
			try {
				newRows = ImportUtility.generateIterator(this.qs, this.dataframe);
			} catch (Exception e) {
				classLogger.error("Failed to run the query for frame {}", this.dataframe.getName(), e);
				throw new SemossPixelException(
						new NounMetadata("Error occurred executing query before loading into frame",
								PixelDataType.CONST_STRING, PixelOperationType.ERROR));
			}
		}
		try {
			if (newRows instanceof IRawSelectWrapper newQueryRows) {
				requireWithinLimit(FrameSizeRetrictions.importWithinLimit(newFrame, newQueryRows));
			}
			return ImportFactory.getImporter(newFrame, this.qs, newRows)
					.mergeData(getJoinsByAlias(joins, this.dataframe.getMetaData()));
		} finally {
			closeSource(newRows, this.dataframe);
		}
	}

	/**
	 * Refuses rows that are over the size limit of a frame.
	 *
	 * @param withinLimit whether the rows are within the limit
	 * @throws SemossPixelException if they are not
	 */
	private static void requireWithinLimit(boolean withinLimit) {
		if (!withinLimit) {
			SemossPixelException exception = new SemossPixelException(new NounMetadata(
					"Frame size is too large, please limit the data size before proceeding", PixelDataType.CONST_STRING,
					PixelOperationType.FRAME_SIZE_LIMIT_EXCEEDED, PixelOperationType.ERROR));
			exception.setContinueThreadOfExecution(false);
			throw exception;
		}
	}

}
