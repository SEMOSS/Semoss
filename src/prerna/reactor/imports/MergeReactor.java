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
import java.util.List;
import java.util.Map;
import java.util.Vector;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.ITableDataFrame;
import prerna.algorithm.api.SemossDataType;
import prerna.ds.OwlTemporalEngineMeta;
import prerna.ds.TinkerFrame;
import prerna.ds.nativeframe.NativeFrame;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.InsightFile;
import prerna.query.querystruct.AbstractQueryStruct;
import prerna.query.querystruct.CsvQueryStruct;
import prerna.query.querystruct.ExcelQueryStruct;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.LambdaQueryStruct;
import prerna.query.querystruct.SQLQueryUtils;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.transform.QSAliasToPhysicalConverter;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.Join;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.ITask;
import prerna.util.FileSystemUtil;
import prerna.util.Utility;

/**
 * Joins the rows of a query or a task with a frame. A frame that changes its
 * type in the merge takes the place of the old one under the same name.
 */
public class MergeReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(MergeReactor.class);

	public MergeReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FRAME.getKey(), ReactorKeysEnum.QUERY_STRUCT.getKey(),
				ReactorKeysEnum.JOINS.getKey() };
	}

	@Override
	public NounMetadata execute() {
		ITableDataFrame frame = getFrame();
		SelectQueryStruct qs = getQueryStruct();
		if (qs != null) {
			AbstractQueryStruct.QUERY_STRUCT_TYPE type = qs.getQsType();
			if ((type == AbstractQueryStruct.QUERY_STRUCT_TYPE.FRAME
					|| type == AbstractQueryStruct.QUERY_STRUCT_TYPE.RAW_FRAME_QUERY) && qs.getFrame() == null) {
				qs.setFrame(frame);
			}
		}
		Logger logger = getLogger(frame.getClass().getName());
		frame.setLogger(logger);

		// the joins have the alias of a frame column, and the metadata its unique name
		List<Join> joins = convertJoins(getJoins(), frame.getMetaData());

		ITask task = qs == null ? getTask() : null;
		if (qs == null && task == null) {
			throw new IllegalArgumentException("Could not find any data input to merge into the frame");
		}

		ITableDataFrame mergeFrame = null;
		try {
			if (qs == null) {
				mergeFrame = mergeFromTask(frame, task, joins);
			} else {
				if (frame instanceof NativeFrame nativeFrame) {
					mergeFrame = mergeQueries(nativeFrame, qs, joins);
				}
				if (mergeFrame == null) {
					mergeFrame = mergeFromQs(frame, qs, joins);
				}
			}
		} catch (SemossPixelException e) {
			// this has its own message for the user, such as the one for the size limit
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to merge data into frame {}", Utility.cleanLogString(frame.getName()), e);
			throw new SemossPixelException(e.getMessage(), e);
		}
		mergeFrame.clearCachedMetrics();
		mergeFrame.clearQueryCache();

		NounMetadata noun = new NounMetadata(mergeFrame, PixelDataType.FRAME, PixelOperationType.FRAME_DATA_CHANGE,
				PixelOperationType.FRAME_HEADERS_CHANGE);
		// a merge into a native frame gives a new frame, which takes the name of the
		// old one
		if (mergeFrame != frame) {
			if (frame.getName() != null) {
				this.insight.getVarStore().put(frame.getName(), noun);
			}
			if (frame == this.insight.getCurrentFrame()) {
				this.insight.setCurrentFrame(mergeFrame);
			}
		}

		return noun;
	}

	/**
	 * Joins the query of a native frame with another query on the same relational
	 * database. The database then does the join, and no rows are loaded.
	 *
	 * @param frame the native frame
	 * @param qs    the query structure, on a database or on another native frame
	 * @param joins the joins
	 * @return a native frame with the joined query, or null when the rows have to
	 *         be loaded for the join
	 */
	private static NativeFrame mergeQueries(NativeFrame frame, SelectQueryStruct qs, List<Join> joins) {
		SelectQueryStruct newQs = null;
		if (qs.getFrame() instanceof NativeFrame newFrame) {
			newQs = QSAliasToPhysicalConverter.getPhysicalQs(newFrame.getQueryStruct(), newFrame.getMetaData());
		} else if (qs.getQsType() == AbstractQueryStruct.QUERY_STRUCT_TYPE.ENGINE) {
			newQs = qs;
		} else {
			return null;
		}
		SelectQueryStruct frameQs = QSAliasToPhysicalConverter.getPhysicalQs(frame.getQueryStruct(),
				frame.getMetaData());

		IDatabaseEngine frameDatabase = frameQs.retrieveQueryStructEngine();
		IDatabaseEngine newDatabase = newQs.retrieveQueryStructEngine();
		boolean relational = frameDatabase instanceof IRDBMSEngine && newDatabase instanceof IRDBMSEngine;
		if (!relational || !frameDatabase.getEngineId().equals(newDatabase.getEngineId())) {
			if (newQs == qs) {
				return null;
			}
			throw new SemossPixelException(relational
					? "Joining tables across databases is not possible, please consider converting to a materialized frame"
					: "Joining native frames is only possible on a relational database, please consider converting to a materialized frame");
		}

		NativeFrame mergeFrame = SQLQueryUtils.joinQueryStructs(frameQs, newQs,
				AbstractImporter.getJoinsByAlias(joins, frame.getMetaData()));
		if (mergeFrame == null) {
			throw new SemossPixelException("Unable to join the query of the native frame with the new query");
		}
		mergeFrame.setOriginalName(frame.getOriginalName());
		mergeFrame.setName(frame.getName());
		return mergeFrame;
	}

	/**
	 * Runs a query structure and joins its rows with the frame.
	 *
	 * @param frame the frame
	 * @param qs    the query structure
	 * @param joins the joins
	 * @return the frame with the joined rows, which is a new one for a native frame
	 * @throws Exception if the query fails or the rows cannot be joined
	 */
	private ITableDataFrame mergeFromQs(ITableDataFrame frame, SelectQueryStruct qs, List<Join> joins)
			throws Exception {
		boolean frameIsEmpty = false;
		if (!(qs instanceof HardSelectQueryStruct)) {
			for (Join j : joins) {
				// these joins only keep the new rows that match the frame, so the values of the
				// frame go into the query as a filter. On a large database this loads far fewer
				// rows.
				String type = j.getJoinType();
				if (!IQueryFilter.comparatorIsEquals(j.getComparator())
						|| !(type.equals("inner.join") || type.equals("left.outer.join"))) {
					continue;
				}
				String newColumn = getQueryStructName(qs, j.getRColumn());
				// a filter that the query has on the column already stays as it is
				if (qs.hasFiltered(newColumn)) {
					continue;
				}
				if (frame.isEmpty()) {
					frameIsEmpty = true;
					break;
				}
				qs.addImplicitFilter(getFrameValuesFilter(frame, j.getLColumn(), newColumn));
			}
		}

		// nothing matches an empty frame, so one row is enough to get the columns. A
		// graph frame adds the new rows to its nodes for every type of join.
		if (frameIsEmpty && !(frame instanceof TinkerFrame)) {
			qs.setLimit(1);
			classLogger.info("Adjusting merge query with limit 1 because frame is empty");
		}

		IRawSelectWrapper it = ImportUtility.generateIterator(qs, frame);
		try {
			if (!FrameSizeRetrictions.importWithinLimit(frame, it)) {
				SemossPixelException exception = new SemossPixelException(
						new NounMetadata("Frame size is too large, please limit the data size before proceeding",
								PixelDataType.CONST_STRING, PixelOperationType.FRAME_SIZE_LIMIT_EXCEEDED,
								PixelOperationType.ERROR));
				exception.setContinueThreadOfExecution(false);
				throw exception;
			}

			IImporter importer = ImportFactory.getImporter(frame, qs, it);
			importer.setInsight(this.insight);
			ITableDataFrame mergeFrame = importer.mergeData(joins);

			if (qs.getQsType() == AbstractQueryStruct.QUERY_STRUCT_TYPE.CSV_FILE) {
				storeCsvFileMeta((CsvQueryStruct) qs);
			} else if (qs.getQsType() == AbstractQueryStruct.QUERY_STRUCT_TYPE.EXCEL_FILE) {
				storeExcelFileMeta((ExcelQueryStruct) qs);
			}

			return mergeFrame;
		} finally {
			AbstractImporter.closeSource(it, frame);
		}
	}

	/**
	 * Gets the name that a query structure has for a column of a join.
	 *
	 * @param qs     the query structure
	 * @param column the column, by its name in the query structure or by its alias
	 * @return the name, as table__column
	 */
	private static String getQueryStructName(SelectQueryStruct qs, String column) {
		if (qs.hasColumn(column)) {
			return column;
		}
		IQuerySelector selector = qs.findSelectorFromAlias(column.contains("__") ? column.split("__")[1] : column);
		if (selector == null) {
			throw new IllegalArgumentException(
					"There is an error with the join. Please make sure the columns are matched appropriately based on the frame you want to maintain");
		}
		return selector.getQueryStructName();
	}

	/**
	 * Makes a filter that keeps the new rows whose value is in a column of the
	 * frame.
	 *
	 * @param frame       the frame
	 * @param frameColumn the unique name of the column in the frame
	 * @param newColumn   the name of the column in the query structure
	 * @return the filter
	 */
	private static SimpleQueryFilter getFrameValuesFilter(ITableDataFrame frame, String frameColumn, String newColumn) {
		SelectQueryStruct filterQs = new SelectQueryStruct();
		filterQs.addSelector(new QueryColumnSelector(frameColumn));
		List<Object> values = new ArrayList<>();
		try (IRawSelectWrapper it = frame.query(filterQs)) {
			while (it.hasNext()) {
				values.add(it.next().getValues()[0]);
			}
		} catch (Exception e) {
			classLogger.error("Failed to query existing frame values to build the join filter on column {}",
					Utility.cleanLogString(frameColumn), e);
			throw new IllegalArgumentException("Trying to merge on a column that does not exist within the frame!", e);
		}

		PixelDataType dataType = PixelDataType.CONST_STRING;
		SemossDataType columnType = frame.getMetaData().getHeaderTypeAsEnum(frameColumn);
		if (columnType == SemossDataType.INT) {
			dataType = PixelDataType.CONST_INT;
		} else if (columnType == SemossDataType.DOUBLE) {
			dataType = PixelDataType.CONST_DECIMAL;
		}
		return SimpleQueryFilter.makeColToValFilter(newColumn, "==", values, dataType);
	}

	/**
	 * Joins the rows of a task with the frame, and closes the task.
	 *
	 * @param frame the frame
	 * @param task  the task
	 * @param joins the joins
	 * @return the frame with the joined rows, which is a new one for a native frame
	 * @throws Exception if the rows cannot be joined
	 */
	private ITableDataFrame mergeFromTask(ITableDataFrame frame, ITask task, List<Join> joins) throws Exception {
		try {
			// the importer gets the names and types of the columns from a query structure
			LambdaQueryStruct qs = new LambdaQueryStruct();
			Map<String, String> dataTypes = new HashMap<>();
			for (Map<String, Object> headerInfo : task.getHeaderInfo()) {
				String alias = (String) headerInfo.get("alias");
				qs.addSelector(new QueryColumnSelector(alias));
				dataTypes.put(alias, (String) headerInfo.get("type"));
			}
			qs.setColumnTypes(dataTypes);

			IImporter importer = ImportFactory.getImporter(frame, qs, task);
			importer.setInsight(this.insight);
			return importer.mergeData(joins);
		} finally {
			AbstractImporter.closeSource(task, frame);
		}
	}

	/**
	 * Names the frame column of each join by its unique name, such as
	 * table__column.
	 *
	 * @param joins the joins, which have the alias of the column
	 * @param meta  the metadata of the frame
	 * @return the joins with the unique name. A column that the metadata has no
	 *         alias for keeps its name.
	 */
	private List<Join> convertJoins(List<Join> joins, OwlTemporalEngineMeta meta) {
		List<Join> convertedJoins = new Vector<Join>();
		for (Join j : joins) {
			String origLCol = j.getLColumn();
			String newLCol = meta.getUniqueNameFromAlias(origLCol);
			if (newLCol == null) {
				convertedJoins.add(j);
				continue;
			}
			convertedJoins
					.add(new Join(newLCol, j.getJoinType(), j.getRColumn(), j.getComparator(), j.getJoinRelName()));
		}

		return convertedJoins;
	}

	/**
	 * Keeps an uploaded CSV file with the insight, so the insight can be saved with
	 * it. A file that another source made is deleted, because the data is read from
	 * that source again.
	 *
	 * @param qs the query structure of the file
	 */
	private void storeCsvFileMeta(CsvQueryStruct qs) {
		if (qs.getSource() == CsvQueryStruct.ORIG_SOURCE.FILE_UPLOAD) {
			storeInsightFile(qs.getFilePath());
		} else {
			FileSystemUtil.deleteFileIfExists(qs.getFilePath());
		}
	}

	/**
	 * Keeps an Excel file with the insight, so the insight can be saved with it.
	 *
	 * @param qs the query structure of the file
	 */
	private void storeExcelFileMeta(ExcelQueryStruct qs) {
		storeInsightFile(qs.getFilePath());
	}

	/**
	 * Adds a file to the ones that were loaded into the frames of the insight.
	 *
	 * @param filePath the path of the file
	 */
	private void storeInsightFile(String filePath) {
		InsightFile insightFile = new InsightFile();
		insightFile.setFilePath(filePath);
		insightFile.setFrameUpload(true);
		this.insight.addLoadInsightFile(insightFile);
	}

	/**
	 * Gets the frame to merge into, which is the current one when the pixel names
	 * none.
	 *
	 * @return the frame
	 */
	protected ITableDataFrame getFrame() {
		GenRowStruct frameGrs = this.store.getGenRowStruct(this.keysToGet[0]);
		if (frameGrs != null && !frameGrs.isEmpty()) {
			return (ITableDataFrame) frameGrs.get(0);
		}

		List<NounMetadata> frameCur = this.curRow.getNounsOfType(PixelDataType.FRAME);
		if (frameCur != null && !frameCur.isEmpty()) {
			return (ITableDataFrame) frameCur.get(0).getValue();
		}

		ITableDataFrame defaultFrame = this.insight.getCurrentFrame();
		this.store.makeGenRowStruct(ReactorKeysEnum.FRAME.getKey())
				.add(new NounMetadata(defaultFrame, PixelDataType.FRAME));
		return defaultFrame;
	}

	/**
	 * Gets the query structure of the new rows.
	 *
	 * @return the query structure, or null when there is none
	 */
	protected SelectQueryStruct getQueryStruct() {
		GenRowStruct grs = this.store.getGenRowStruct(this.keysToGet[1]);
		if (grs != null) {
			NounMetadata object = grs.getNoun(0);
			return (SelectQueryStruct) object.getValue();
		}

		grs = this.store.getGenRowStruct(PixelDataType.QUERY_STRUCT.getKey());
		if (grs != null) {
			NounMetadata object = grs.getNoun(0);
			return (SelectQueryStruct) object.getValue();
		}

		return null;
	}

	/**
	 * Gets the joins.
	 *
	 * @return the joins
	 */
	protected List<Join> getJoins() {
		List<Join> joins = new Vector<Join>();
		GenRowStruct grs = this.store.getGenRowStruct(this.keysToGet[2]);
		if (grs != null && !grs.isEmpty()) {
			joins = grs.getAllJoins();
			if (joins != null && !joins.isEmpty()) {
				return joins;
			}
		}

		List<NounMetadata> joinsCur = this.curRow.getNounsOfType(PixelDataType.JOIN);
		if (joinsCur != null && !joinsCur.isEmpty()) {
			int size = joinsCur.size();
			for (int i = 0; i < size; i++) {
				joins.add((Join) joinsCur.get(i).getValue());
			}

			return joins;
		}

		throw new IllegalArgumentException("Could not find the columns for the join");
	}

	/**
	 * Gets the task with the new rows.
	 *
	 * @return the task, or null when there is none
	 */
	private ITask getTask() {
		GenRowStruct allNouns = getNounStore().getGenRowStruct(PixelDataType.TASK.getKey());
		if (allNouns != null) {
			NounMetadata object = allNouns.getNoun(0);
			return (ITask) object.getValue();
		}

		return null;
	}

	@Override
	public String getName() {
		return "Merge";
	}

}