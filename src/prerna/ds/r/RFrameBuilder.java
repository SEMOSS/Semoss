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
package prerna.ds.r;

import java.io.Closeable;
import java.io.File;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Vector;

import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.rosuda.REngine.Rserve.RConnection;

import prerna.algorithm.api.SemossDataType;
import prerna.ds.util.flatfile.CsvFileIterator;
import prerna.ds.util.flatfile.ParquetFileIterator;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.HeadersException;
import prerna.om.IStringExportProcessor;
import prerna.poi.main.helper.excel.ExcelSheetFileIterator;
import prerna.query.interpreters.RInterpreter;
import prerna.query.querystruct.CsvQueryStruct;
import prerna.query.querystruct.ExcelQueryStruct;
import prerna.query.querystruct.ParquetQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter.FILTER_TYPE;
import prerna.reactor.frame.r.util.AbstractRJavaTranslator;
import prerna.reactor.frame.r.util.RJavaRserveTranslator;
import prerna.reactor.frame.r.util.RJavaUserRserveTranslator;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.BasicIteratorTask;
import prerna.util.FileSystemUtil;
import prerna.util.Utility;

/**
 * Runs the scripts of a frame that is held in R as a data table.
 */
public class RFrameBuilder {

	protected static final String CLASS_NAME = RFrameBuilder.class.getName();
	protected Logger logger = LogManager.getLogger(CLASS_NAME);

	/** The variable of the data table in R. */
	protected String dataTableName = "datatable";

	/**
	 * The indexes that were added, as the name of the table, {@code +++} and the
	 * name of the column.
	 */
	protected Set<String> columnIndexSet = new HashSet<String>();

	/** Runs the scripts in R. */
	protected AbstractRJavaTranslator rJavaTranslator = null;
	protected boolean isInMem = true;

	/**
	 * Creates a builder for the table {@code datatable}, and starts R when it does
	 * not run.
	 *
	 * @param rJavaTranslator runs the scripts in R
	 */
	public RFrameBuilder(AbstractRJavaTranslator rJavaTranslator) {
		this.rJavaTranslator = rJavaTranslator;
		this.rJavaTranslator.startR();
	}

	/**
	 * Creates a builder for a table, and starts R when it does not run.
	 *
	 * @param rJavaTranslator runs the scripts in R
	 * @param dataTableName   the variable of the data table in R
	 */
	public RFrameBuilder(AbstractRJavaTranslator rJavaTranslator, String dataTableName) {
		this(rJavaTranslator);
		this.dataTableName = dataTableName;
	}

	protected String getTableName() {
		return this.dataTableName;
	}

	protected void setTableName(String dataTableName) {
		this.dataTableName = dataTableName;
	}

	public void setLogger(Logger logger) {
		this.logger = logger;
	}

	/**
	 * Gets the translator, which runs the scripts in R.
	 *
	 * @return the translator
	 */
	public AbstractRJavaTranslator getRJavaTranslator() {
		return this.rJavaTranslator;
	}

	/**
	 * Runs a script in R without reading its output.
	 *
	 * @param r the script
	 */
	public void evalR(String r) {
		this.rJavaTranslator.executeEmptyR(r);
	}

	/**
	 * Creates a table in R with the rows of an iterator, and closes the iterator. R
	 * reads a CSV, Excel or Parquet file by itself, so the iterator of a file only
	 * gives its path and settings. Other rows are written to a file that R reads.
	 *
	 * @param tableName the name of the table in R
	 * @param it        the rows to load
	 * @param typesMap  the data type of each column
	 */
	public void createTableViaIterator(String tableName, Iterator<IHeadersDataRow> it,
			Map<String, SemossDataType> typesMap) {
		try {
			loadTable(tableName, it, typesMap);
		} finally {
			// R can load a file without the iterator reaching its last row, and only a
			// closed iterator lets go of the file
			if (it instanceof Closeable source) {
				IOUtils.closeQuietly(source,
						e -> logger.error("Failed to close the source of R table {}", tableName, e));
			}
		}
	}

	/**
	 * Loads the rows of an iterator into a table in R, then sets the type of each
	 * column and adds the indexes.
	 *
	 * @param tableName the name of the table in R
	 * @param it        the rows to load
	 * @param typesMap  the data type of each column
	 */
	private void loadTable(String tableName, Iterator<IHeadersDataRow> it, Map<String, SemossDataType> typesMap) {
		Map<String, String> additionalType = new HashMap<String, String>();
		String fileType = "";
		boolean loaded = false;
		if (it instanceof CsvFileIterator) {
			CsvQueryStruct csvQs = ((CsvFileIterator) it).getQs();
			// with a small limit, only those rows are written for R instead
			if (csvQs.getLimit() == -1 || csvQs.getLimit() > 10_000) {
				createTableViaCsvFile(tableName, (CsvFileIterator) it);
				additionalType = ((CsvFileIterator) it).getQs().getAdditionalTypes();
				fileType = "csv";
				loaded = true;
			}
		} else if (it instanceof ExcelSheetFileIterator) {
			ExcelQueryStruct qs = ((ExcelSheetFileIterator) it).getQs();
			String sheetName = qs.getSheetName();
			String filePath = qs.getFilePath();
			String sheetRange = qs.getSheetRange();
			this.rJavaTranslator.runR(RSyntaxHelper.loadExcelSheet(filePath, tableName, sheetName, sheetRange));
			// give the columns names that are valid in a frame
			String[] colNames = this.rJavaTranslator.getColumns(tableName);
			StringBuilder script = new StringBuilder();
			script.append(RSyntaxHelper.cleanFrameHeaders(tableName, colNames));
			script.append(getRenameSyntax(tableName, qs.getNewHeaderNames()));
			this.rJavaTranslator.runR(script.toString());
			fileType = "excel";
			loaded = true;
		} else if (it instanceof ParquetFileIterator) {
			ParquetQueryStruct qs = ((ParquetFileIterator) it).getQs();
			String filePath = qs.getFilePath();
			this.rJavaTranslator.runR(RSyntaxHelper.loadParquetFile(filePath, tableName));

			// give the columns names that are valid in a frame
			String[] colNames = this.rJavaTranslator.getColumns(tableName);
			StringBuilder script = new StringBuilder();

			long limit = qs.getLimit();
			if (limit > -1) {
				String rowLimits = String.valueOf(limit);
				script.append(tableName + "<-" + tableName + "[1:" + rowLimits + ",];");
			}
			script.append(RSyntaxHelper.cleanFrameHeaders(tableName, colNames));
			script.append(getRenameSyntax(tableName, qs.getNewHeaderNames()));
			this.rJavaTranslator.runR(script.toString());
			fileType = "parquet";
			loaded = true;
		}

		if (!loaded) {
			// write the rows to a file with tabs between the columns and let R read it
			String newFileLoc = Utility.getInsightCacheDir() + "/" + Utility.getRandomString(6) + ".tsv";
			try {
				File newFile = Utility.writeResultToFile(newFileLoc, it, typesMap, "\t", new IStringExportProcessor() {
					// fread expects a quote inside a value to be written twice
					@Override
					public String processString(String input) {
						return input.replace("\"", "\"\"");
					}
				});
				evalR(RSyntaxHelper.getFReadSyntax(tableName, newFile.getAbsolutePath(), "\\t"));
			} finally {
				// the table holds the rows, so the file is no longer needed
				FileSystemUtil.deleteFileIfExists(newFileLoc);
			}

			// give the columns names that are valid in a frame
			if (it instanceof IRawSelectWrapper) {
				String[] headers = ((IRawSelectWrapper) it).getHeaders();
				String[] cleanHeaders = HeadersException.getInstance().getCleanHeaders(headers);
				String modHeaders = RSyntaxHelper.alterColumnNames(tableName, headers, cleanHeaders);
				evalR(modHeaders);
			} else if (it instanceof BasicIteratorTask) {
				List<Map<String, Object>> taskHeaders = ((BasicIteratorTask) it).getHeaderInfo();
				int numHeaders = taskHeaders.size();
				String[] headers = new String[numHeaders];
				for (int i = 0; i < numHeaders; i++) {
					Map<String, Object> headerInfo = taskHeaders.get(i);
					String alias = (String) headerInfo.get("alias");
					headers[i] = alias;
				}
				String[] cleanHeaders = HeadersException.getInstance().getCleanHeaders(headers);
				String modHeaders = RSyntaxHelper.alterColumnNames(tableName, headers, cleanHeaders);
				evalR(modHeaders);
			}
		}

		alterColumnTypes(tableName, typesMap, additionalType, fileType);
		addColumnIndex(tableName, typesMap.keySet().toArray(new String[typesMap.size()]));
	}

	/**
	 * Gets the script that gives the columns of a file the names that the import
	 * has for them.
	 *
	 * @param tableName  the name of the table in R
	 * @param newHeaders the new name of each renamed column, with its name in the
	 *                   file
	 * @return the script
	 */
	private static String getRenameSyntax(String tableName, Map<String, String> newHeaders) {
		StringBuilder script = new StringBuilder();
		for (Map.Entry<String, String> rename : newHeaders.entrySet()) {
			script.append(RSyntaxHelper.alterColumnName(tableName, rename.getValue(), rename.getKey()));
		}
		return script.toString();
	}

	/**
	 * Loads a CSV file into a table in R, then keeps the columns and rows that the
	 * query structure of the iterator asks for.
	 *
	 * @param tableName the name of the table in R
	 * @param it        the iterator of the file, which gives its path, headers and
	 *                  query structure
	 */
	private void createTableViaCsvFile(String tableName, CsvFileIterator it) {
		CsvQueryStruct qs = it.getQs();
		String[] newCleanHeaders = it.getHelper().getAllCSVHeaders();
		{
			long start = System.currentTimeMillis();
			logger.info("Loading R table via CSV File");
			String loadFileRScript = RSyntaxHelper.getFReadSyntax(tableName, it.getFileLocation(),
					qs.getDelimiter() + "");
			evalR(loadFileRScript);

			// fread keeps the headers of the file, which can be there twice
			evalR("setnames(" + tableName + ", " + RSyntaxHelper.createStringRColVec(newCleanHeaders) + ")");
			long end = System.currentTimeMillis();
			logger.info("Loading R done in {}ms", (end - start));
		}

		if (qs.getSelectors().size() < newCleanHeaders.length) {
			long start = System.currentTimeMillis();
			logger.info("Need to filter R table based on selected headers");
			RInterpreter interp = new RInterpreter();
			interp.setDataTableName(tableName);
			interp.setQueryStruct(qs);
			Map<String, String> strTypes = qs.getColumnTypes();
			Map<String, SemossDataType> enumTypes = new HashMap<String, SemossDataType>();
			for (String key : strTypes.keySet()) {
				enumTypes.put(key, SemossDataType.convertStringToDataType(strTypes.get(key)));
			}
			interp.setColDataTypes(enumTypes);
			String query = interp.composeQuery();
			evalR(tableName + "<-" + query);
			long end = System.currentTimeMillis();
			logger.info("Done filter R table based on selected headers in {}ms", (end - start));
		}

		if (!qs.getExplicitFilters().isEmpty()) {
			long start = System.currentTimeMillis();
			logger.info("Need to filter R table based on QS");
			// the interpreter for R needs the name of the table in front of each column, so
			// the filters go into another query structure with those names
			SelectQueryStruct modifiedQs = new SelectQueryStruct();
			updateFileSelectors(modifiedQs, tableName, newCleanHeaders);

			List<IQueryFilter> gFilters = qs.getExplicitFilters().getFilters();
			for (int i = 0; i < gFilters.size(); i++) {
				IQueryFilter sFilter = gFilters.get(i);
				if (sFilter.getQueryFilterType() == IQueryFilter.QUERY_FILTER_TYPE.SIMPLE) {
					SimpleQueryFilter updatedFilter = updateFilter(tableName, (SimpleQueryFilter) sFilter);
					modifiedQs.addExplicitFilter(updatedFilter);
				}
			}
			RInterpreter interp = new RInterpreter();
			interp.setDataTableName(tableName);
			interp.setQueryStruct(modifiedQs);
			Map<String, String> strTypes = qs.getColumnTypes();
			Map<String, SemossDataType> enumTypes = new HashMap<String, SemossDataType>();
			for (String key : strTypes.keySet()) {
				enumTypes.put(key, SemossDataType.convertStringToDataType(strTypes.get(key)));
			}
			interp.setColDataTypes(enumTypes);
			String query = interp.composeQuery();
			evalR(tableName + "<-" + query);
			long end = System.currentTimeMillis();
			logger.info("Done filter R table in {}ms", (end - start));
		}
	}

	/**
	 * Adds a selector for each column of a table.
	 *
	 * @param qs        the query structure that gets the selectors
	 * @param tableName the name of the table in R
	 * @param colNames  the names of the columns
	 * @return the same query structure
	 */
	private SelectQueryStruct updateFileSelectors(SelectQueryStruct qs, String tableName, String[] colNames) {
		for (int i = 0; i < colNames.length; i++) {
			qs.addSelector(tableName, colNames[i]);
		}
		return qs;
	}

	/**
	 * Copies a filter with the name of the table in front of its columns.
	 *
	 * @param tableName the name of the table in R
	 * @param filter    the filter to copy
	 * @return the copy, or null for a filter between two values, which has no
	 *         column
	 */
	private SimpleQueryFilter updateFilter(String tableName, SimpleQueryFilter filter) {
		SimpleQueryFilter newFilter = null;
		FILTER_TYPE fType = filter.getSimpleFilterType();
		if (fType == FILTER_TYPE.COL_TO_COL) {
			String lHeader = filter.getLComparison().getValue().toString();
			NounMetadata lNoun = new NounMetadata(tableName + "__" + lHeader, PixelDataType.COLUMN);
			String rHeader = filter.getRComparison().getValue().toString();
			NounMetadata rNoun = new NounMetadata(tableName + "__" + rHeader, PixelDataType.COLUMN);
			newFilter = new SimpleQueryFilter(lNoun, filter.getComparator(), rNoun);
		} else if (fType == FILTER_TYPE.COL_TO_VALUES) {
			String lHeader = filter.getLComparison().getValue().toString();
			NounMetadata lNoun = new NounMetadata(tableName + "__" + lHeader, PixelDataType.COLUMN);
			newFilter = new SimpleQueryFilter(lNoun, filter.getComparator(), filter.getRComparison());
		} else if (fType == FILTER_TYPE.VALUES_TO_COL) {
			String rHeader = filter.getRComparison().getValue().toString();
			NounMetadata rNoun = new NounMetadata(tableName + "__" + rHeader, PixelDataType.COLUMN);
			newFilter = new SimpleQueryFilter(filter.getLComparison(), filter.getComparator(), rNoun);
		}
		return newFilter;
	}

	/**
	 * Adds a column with the number of each row in front of the other columns.
	 *
	 * @param dataTableName the name of the table in R
	 * @param rowIdName     the name of the new column
	 */
	public void genRowId(String dataTableName, String rowIdName) {
		// put the row names in a variable
		String idName = Utility.getRandomString(6);
		String rStatement = idName + "<- rownames(" + dataTableName + ");";
		evalR(rStatement);

		// add them to a copy of the table as the first column
		String newName = Utility.getRandomString(6);
		rStatement = newName + " <- cbind(" + rowIdName + "=" + idName + ", " + dataTableName + ");";
		evalR(rStatement);

		// replace the table with the copy
		rStatement = dataTableName + " <- " + newName + ";";
		evalR(rStatement);
	}

	/**
	 * Sets the type of each column. Columns of the same type are changed with one
	 * script.
	 *
	 * @param tableName         the name of the table in R
	 * @param typesMap          the data type of each column
	 * @param javaDateFormatMap the Java date format of each date and time column,
	 *                          or null for the default formats
	 * @param fileType          the type of file the table was read from, or an
	 *                          empty text
	 */
	private void alterColumnTypes(String tableName, Map<String, SemossDataType> typesMap,
			Map<String, String> javaDateFormatMap, String fileType) {
		// collect the columns of each type, so one script changes all of them
		List<String> charColumns = new Vector<String>();
		List<String> intColumns = new Vector<String>();
		List<String> doubleColumns = new Vector<String>();
		List<String> booleanColumns = new Vector<String>();

		Map<String, List<String>> datesMap = new HashMap<String, List<String>>();
		Map<String, List<String>> dateTimeMap = new HashMap<String, List<String>>();

		for (String header : typesMap.keySet()) {
			SemossDataType type = typesMap.get(header);
			if (type == SemossDataType.STRING) {
				charColumns.add(header);
			} else if (type == SemossDataType.INT) {
				intColumns.add(header);
			} else if (type == SemossDataType.DOUBLE) {
				doubleColumns.add(header);
			} else if (type == SemossDataType.BOOLEAN) {
				booleanColumns.add(header);
			} else if (type == SemossDataType.DATE) {
				String format = null;
				if (javaDateFormatMap != null) {
					format = javaDateFormatMap.get(header);
				}
				if (format == null) {
					format = "yyyy-MM-dd";
				}
				if (datesMap.containsKey(format)) {
					datesMap.get(format).add(header);
				} else {
					List<String> headerList = new Vector<String>();
					headerList.add(header);
					datesMap.put(format, headerList);
				}
			} else if (type == SemossDataType.TIMESTAMP) {
				String format = null;
				if (javaDateFormatMap != null) {
					format = javaDateFormatMap.get(header);
				}
				if (format == null) {
					format = "yyyy-MM-dd HH:mm:ss.SSS";
				}
				if (dateTimeMap.containsKey(format)) {
					dateTimeMap.get(format).add(header);
				} else {
					List<String> headerList = new Vector<String>();
					headerList.add(header);
					dateTimeMap.put(format, headerList);
				}
			}
		}

		if (!charColumns.isEmpty()) {
			evalR(RSyntaxHelper.alterColumnTypeToCharacter(tableName, charColumns));
			evalR(RSyntaxHelper.replaceNAString(tableName, charColumns));
		}
		if (!intColumns.isEmpty()) {
			evalR(RSyntaxHelper.alterColumnTypeToInteger(tableName, intColumns));
		}
		if (!doubleColumns.isEmpty()) {
			evalR(RSyntaxHelper.alterColumnTypeToNumeric(tableName, doubleColumns));
		}
		if (!booleanColumns.isEmpty()) {
			evalR(RSyntaxHelper.alterColumnTypeToBoolean(tableName, booleanColumns));
		}

		for (String format : datesMap.keySet()) {
			List<String> dateHeaders = datesMap.get(format);
			if (!dateHeaders.isEmpty()) {
				String rFormat = RSyntaxHelper.translateJavaRDateTimeFormat(format);
				this.rJavaTranslator.runR(RSyntaxHelper.alterColumnTypeToDate(tableName, rFormat, dateHeaders));
			}
		}
		// R reads the times of an Excel file as times already
		if (!fileType.equals("excel")) {
			if (isEmpty(tableName)) {
				for (String format : dateTimeMap.keySet()) {
					List<String> dateTimeHeaders = dateTimeMap.get(format);
					if (!dateTimeHeaders.isEmpty()) {
						this.rJavaTranslator
								.runR(RSyntaxHelper.alterEmptyTableColumnTypeToDateTime(tableName, dateTimeHeaders));
					}
				}
			} else {
				for (String format : dateTimeMap.keySet()) {
					List<String> dateTimeHeaders = dateTimeMap.get(format);
					if (!dateTimeHeaders.isEmpty()) {
						String rFormat = RSyntaxHelper.translateJavaRDateTimeFormat(format);
						this.rJavaTranslator
								.runR(RSyntaxHelper.alterColumnTypeToDateTime(tableName, rFormat, dateTimeHeaders));
					}
				}
			}
		}
	}

	/**
	 * Adds an index on a column of a table, unless this builder added it before. A
	 * failure is logged, because the table works without the index.
	 *
	 * @param tableName the name of the table in R
	 * @param colName   the name of the column
	 */
	protected void addColumnIndex(String tableName, String colName) {
		if (!columnIndexSet.contains(tableName + "+++" + colName)) {
			long start = System.currentTimeMillis();
			logger.info("Generating index on R Data Table on column = {}", Utility.cleanLogString(colName));
			try {
				this.rJavaTranslator.executeEmptyR("setindex(" + tableName + "," + colName + ");");
				String[] confirmedIndicesArr = this.rJavaTranslator.getStringArray("indices(" + tableName + ");");
				if (confirmedIndicesArr != null) {
					List<String> confirmedIndices = Arrays.asList(confirmedIndicesArr);
					if (confirmedIndices.contains(colName)) {
						columnIndexSet.add(tableName + "+++" + colName);
					}
					long end = System.currentTimeMillis();
					logger.debug("Time to create the index on R table {} = {} ms", tableName, (end - start));
					logger.info("Finished generating indices on R Data Table on column = {}",
							Utility.cleanLogString(colName));
				} else {
					logger.info("Encountered issue with generating indices on R Data Table on column = {}",
							Utility.cleanLogString(colName));
				}
			} catch (Exception e) {
				logger.error("Failed to create the index on column {} of R table {}", Utility.cleanLogString(colName),
						tableName, e);
			}
		}
	}

	/**
	 * Adds an index on each of the columns of a table. A failure is logged, because
	 * the table works without the indexes.
	 *
	 * @param tableName the name of the table in R
	 * @param colNames  the names of the columns
	 */
	protected void addColumnIndex(String tableName, String[] colNames) {
		HashSet<String> colNamesSet = new HashSet<>(Arrays.asList(colNames));
		colNamesSet.removeAll(columnIndexSet);

		if (colNamesSet.size() > 0) {
			long start = System.currentTimeMillis();
			String columns = Utility.cleanLogString(StringUtils.join(colNamesSet, ", "));
			logger.info("Generating index on R Data Table on columns = {}", columns);
			try {
				this.rJavaTranslator.executeEmptyR("invisible(lapply(" + RSyntaxHelper.createStringRColVec(colNamesSet)
						+ ", setindexv, x= " + tableName + "));");

				// an index that R could not add is not in this list
				List<String> confirmedIndices = null;
				String[] indices = this.rJavaTranslator.getStringArray("indices(" + tableName + ");");
				if (indices != null && indices.length > 0) {
					confirmedIndices = Arrays.asList(indices);
				} else {
					confirmedIndices = new Vector<String>();
				}

				for (String c : colNamesSet) {
					if (confirmedIndices.contains(c)) {
						columnIndexSet.add(tableName + "+++" + c);
					}
				}

				long end = System.currentTimeMillis();
				logger.debug("Time to create the indexes on R table {} = {} ms", tableName, (end - start));
				logger.info("Finished generating indices on R Data Table on columns = {}", columns);
			} catch (Exception e) {
				logger.error("Failed to create the indexes on columns {} of R table {}", columns, tableName, e);
			}
		}
	}

	public void removeAllColumnIndex() {
		this.columnIndexSet.clear();
	}

	public void dropTable() {
		evalR("rm(" + this.dataTableName + ")");
		evalR("gc()");
	}

	/*
	 * Wrappers around existing methods in rJavaTranslator
	 */

	public Object[] getDataRow(String rScript, String[] headerOrdering) {
		return this.rJavaTranslator.getDataRow(rScript, headerOrdering);
	}

	public List<Object[]> getBulkDataRow(String rScript, String[] headerOrdering) {
		return this.rJavaTranslator.getBulkDataRow(rScript, headerOrdering);
	}

	public boolean isEmpty() {
		return this.rJavaTranslator.isEmpty(this.dataTableName);
	}

	public boolean isEmpty(String frameName) {
		return this.rJavaTranslator.isEmpty(frameName);
	}

	public int getNumRows() {
		return getNumRows(this.dataTableName);
	}

	public int getNumRows(String varName) {
		return this.rJavaTranslator.getNumRows(varName);
	}

	public String[] getColumnNames() {
		return getColumnNames(this.dataTableName);
	}

	public String[] getColumnNames(String varName) {
		return this.rJavaTranslator.getColumns(varName);
	}

	public String[] getColumnTypes() {
		return getColumnTypes(this.dataTableName);
	}

	public String[] getColumnTypes(String varName) {
		return this.rJavaTranslator.getColumnTypes(varName);
	}

	protected RConnection getConnection() {
		if (this.rJavaTranslator instanceof RJavaRserveTranslator) {
			return ((RJavaRserveTranslator) this.rJavaTranslator).getConnection();
		} else if (this.rJavaTranslator instanceof RJavaUserRserveTranslator) {
			return ((RJavaUserRserveTranslator) this.rJavaTranslator).getConnection();
		}
		return null;
	}

	protected String getPort() {
		if (this.rJavaTranslator instanceof RJavaRserveTranslator) {
			return ((RJavaRserveTranslator) this.rJavaTranslator).getPort();
		}
		return null;
	}

	/**
	 * Writes a table to a file in the format of R.
	 *
	 * @param frameFileName the path of the file
	 * @param frameName     the name of the table in R
	 */
	protected void saveRda(String frameFileName, String frameName) {
		this.evalR("save(" + frameName + ", file=" + RSyntaxHelper.quotePath(frameFileName) + ")");
		if (new File(frameFileName).length() == 0) {
			throw new IllegalArgumentException("Attempting to save an empty R frame");
		}
	}

	/**
	 * Reads a table from a file in the format of R. The table gets the name it was
	 * saved with.
	 *
	 * @param frameFileName the path of the file
	 */
	protected void openRda(String frameFileName) {
		this.evalR("load(" + RSyntaxHelper.quotePath(frameFileName) + ")");
	}

	/**
	 * Writes a table to a file with the fst package of R.
	 *
	 * @param frameFileName the path of the file
	 * @param frameName     the name of the table in R
	 */
	protected void saveFst(String frameFileName, String frameName) {
		this.evalR("library(\"fst\")");
		this.evalR("write_fst(" + frameName + ", " + RSyntaxHelper.quotePath(frameFileName) + ")");
		if (new File(Utility.normalizePath(frameFileName)).length() == 0) {
			throw new IllegalArgumentException("Attempting to save an empty R frame");
		}
	}

	/**
	 * Reads a table from a file with the fst package of R.
	 *
	 * @param frameFileName the path of the file
	 * @param frameName     the name for the table in R
	 */
	protected void openFst(String frameFileName, String frameName) {
		this.evalR("library(\"fst\")");
		this.evalR(frameName + " <- as.data.table(read_fst(" + RSyntaxHelper.quotePath(frameFileName) + "))");
	}

}
