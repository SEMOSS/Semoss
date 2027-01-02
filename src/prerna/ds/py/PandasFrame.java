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
package prerna.ds.py;

import java.io.Closeable;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import javax.crypto.Cipher;

import org.apache.commons.io.IOUtils;
import org.apache.commons.text.StringEscapeUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.DataFrameTypeEnum;
import prerna.algorithm.api.SemossDataType;
import prerna.auth.User;
import prerna.cache.CachePropFileFrameObject;
import prerna.ds.OwlTemporalEngineMeta;
import prerna.ds.shared.AbstractTableDataFrame;
import prerna.ds.shared.CachedIterator;
import prerna.ds.shared.RawCachedWrapper;
import prerna.ds.util.flatfile.CsvFileIterator;
import prerna.ds.util.flatfile.ParquetFileIterator;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.HeadersException;
import prerna.om.IStringExportProcessor;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.poi.main.helper.excel.ExcelSheetFileIterator;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.interpreters.PandasInterpreter;
import prerna.query.querystruct.CsvQueryStruct;
import prerna.query.querystruct.ExcelQueryStruct;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.ParquetQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.transform.QSAliasToPhysicalConverter;
import prerna.reactor.imports.ImportUtility;
import prerna.sablecc2.om.task.BasicIteratorTask;
import prerna.util.Constants;
import prerna.util.FileSystemUtil;
import prerna.util.Utility;
import prerna.util.insight.InsightUtility;
import prerna.util.sandbox.SandboxPaths;

/**
 * A frame that is held in Python as a pandas data frame. Next to the data
 * frame, Python has a wrapper object that keeps the data and the results of its
 * queries. SQL runs on a copy of the data in an in-memory SQLite database.
 */
public class PandasFrame extends AbstractTableDataFrame {

	private static final Logger classLogger = LogManager.getLogger(PandasFrame.class);

	public static final String PANDAS_IMPORT_VAR = "pd";
	public static final String PANDAS_IMPORT_STRING = "import pandas as " + PANDAS_IMPORT_VAR;

	public static final String NUMPY_IMPORT_VAR = "np";
	public static final String NUMPY_IMPORT_STRING = "import numpy as " + NUMPY_IMPORT_VAR;

	/**
	 * Folder in a session's cache folder where the worker writes a query export.
	 */
	static final String EXPORT_FOLDER = "_export";

	/** The data type of a column by the name of its type in pandas. */
	static Map<String, SemossDataType> pyS = new HashMap<>();
	/** The Java class of a column by the name of its type in pandas. */
	static Map<String, Object> pyJ = new HashMap<>();
	/** The type in Python for a data type, or for the name of a type in pandas. */
	static Map<Object, String> spy = new HashMap<>();

	private String wrapperFrameName = null;
	private String originalWrapperFrameName = null;
	private PyTranslator pyTranslator = null;
	/** Whether the results of queries are kept. */
	public boolean cache = true;

	/**
	 * The Python variable of the SQLite connection, or null while there is none.
	 */
	public String sqliteConnectionName = null;

	static {
		pyS.put("object", SemossDataType.STRING);
		// a text column is "str" in pandas 3, and "string" when it has pd.NA for
		// missing values
		pyS.put("str", SemossDataType.STRING);
		pyS.put("string", SemossDataType.STRING);
		pyS.put("category", SemossDataType.STRING);
		pyS.put("int64", SemossDataType.INT);
		pyS.put("float64", SemossDataType.DOUBLE);
		pyS.put("datetime64", SemossDataType.DATE);
		// pandas gives the type of a time with its resolution
		pyS.put("datetime64[ns]", SemossDataType.TIMESTAMP);
		pyS.put("datetime64[us]", SemossDataType.TIMESTAMP);
		pyS.put("datetime64[ms]", SemossDataType.TIMESTAMP);
		pyS.put("datetime64[s]", SemossDataType.TIMESTAMP);
		pyS.put("bool", SemossDataType.BOOLEAN);

		pyJ.put("object", java.lang.String.class);
		pyJ.put("category", java.lang.String.class);
		pyJ.put("int64", java.lang.Integer.class);
		pyJ.put("float64", java.lang.Double.class);
		pyJ.put("datetime64", java.util.Date.class);
		pyJ.put("bool", java.lang.Boolean.class);

		spy.put(SemossDataType.STRING, "'str'");
		spy.put(SemossDataType.INT, "np.int64");
		spy.put(SemossDataType.DOUBLE, "np.float64");
		spy.put(SemossDataType.DATE, "np.datetime32");
		spy.put(SemossDataType.TIMESTAMP, "np.datetime32");

		spy.put("float64", "np.float32");
		spy.put("int64", "np.int32");
		spy.put("datetime64", "np.datetime32");
		spy.put("dtype('O')", "'str'");
		spy.put("dtype('int64')", "int32");
		spy.put("dtype('float64')", "float32");
	}

	/**
	 * Creates a frame with a generated name.
	 *
	 * @param pyTranslator runs the scripts of the frame in Python
	 */
	public PandasFrame(PyTranslator pyTranslator) {
		this(null, pyTranslator);
	}

	/**
	 * Creates a frame.
	 *
	 * @param tableName    the name of the frame, which is also its variable in
	 *                     Python, or blank to generate one
	 * @param pyTranslator runs the scripts of the frame in Python
	 */
	public PandasFrame(String tableName, PyTranslator pyTranslator) {
		this.pyTranslator = pyTranslator;

		if (tableName == null || tableName.trim().isEmpty()) {
			tableName = "PYFRAME_" + UUID.randomUUID().toString().replace("-", "_");
		}
		this.frameName = tableName;
		this.wrapperFrameName = PandasSyntaxHelper.createFrameWrapperName(tableName);
		this.originalName = this.frameName;
		this.originalWrapperFrameName = wrapperFrameName;
	}

	@Override
	public void setName(String name) {
		if (name != null && !name.isEmpty()) {
			this.frameName = name;
			this.wrapperFrameName = PandasSyntaxHelper.createFrameWrapperName(name);
		}
	}

	/**
	 * Gets the Python variable of the wrapper around the frame.
	 *
	 * @return the name of the variable
	 */
	public String getWrapperName() {
		return this.wrapperFrameName;
	}

	/**
	 * Loads the rows of an iterator into this frame, and closes the iterator. The
	 * types of the columns come from the metadata.
	 *
	 * @param it the rows to load
	 */
	public void addRowsViaIterator(Iterator<IHeadersDataRow> it) {
		Map<String, SemossDataType> rawDataTypeMap = this.metaData.getHeaderToTypeMap();

		// the metadata has the names as table__column, and the frame only the column
		Map<String, SemossDataType> dataTypeMap = new HashMap<String, SemossDataType>();
		for (String rawHeader : rawDataTypeMap.keySet()) {
			dataTypeMap.put(rawHeader.split("__")[1], rawDataTypeMap.get(rawHeader));
		}
		this.addRowsViaIterator(it, this.frameName, dataTypeMap);
	}

	/**
	 * Creates a table in Python with the rows of an iterator, and closes the
	 * iterator. Python reads a CSV, Excel or Parquet file by itself, so the
	 * iterator of a file only gives its path and settings. Other rows are written
	 * to a JSON file that Python reads.
	 *
	 * @param it          the rows to load
	 * @param tableName   the name of the table in Python
	 * @param dataTypeMap the data type of each column
	 */
	public void addRowsViaIterator(Iterator<IHeadersDataRow> it, String tableName,
			Map<String, SemossDataType> dataTypeMap) {
		try {
			loadTable(it, tableName, dataTypeMap);
		} finally {
			// Python can load a file without the iterator reaching its last row, and only a
			// closed iterator lets go of the file
			if (it instanceof Closeable source) {
				IOUtils.closeQuietly(source,
						e -> classLogger.error("Failed to close the source of Python table {}", tableName, e));
			}
		}
	}

	/**
	 * Loads the rows of an iterator into a table in Python, then sets the type of
	 * each column.
	 *
	 * @param it          the rows to load
	 * @param tableName   the name of the table in Python
	 * @param dataTypeMap the data type of each column
	 */
	private void loadTable(Iterator<IHeadersDataRow> it, String tableName, Map<String, SemossDataType> dataTypeMap) {
		boolean loaded = false;
		if (it instanceof CsvFileIterator) {
			addRowsViaCsvIterator((CsvFileIterator) it, tableName);
			loaded = true;
		} else if (it instanceof ExcelSheetFileIterator) {
			addRowsViaExcelIterator((ExcelSheetFileIterator) it, tableName);
			loaded = true;
		} else if (it instanceof ParquetFileIterator) {
			addRowsViaParquetIterator((ParquetFileIterator) it, tableName);
			loaded = true;
		}

		if (!loaded) {
			// write the rows to a JSON file and let Python read it
			String newFileLoc = Utility.getInsightCacheDir() + "/" + Utility.getRandomString(6) + ".json";

			if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.CHROOT_ENABLE))) {
				Insight in = this.pyTranslator.getGlobalStoreInsight();
				String insightFolder = in.getInsightFolder();
				new File(Utility.normalizePath(insightFolder)).mkdirs();
				if (in.getUser() != null) {
					in.getUser().getSandbox().grantFolder(insightFolder);
				}
				newFileLoc = insightFolder + "/" + Utility.getRandomString(6) + ".json";
			}

			try {
				File newFile = Utility.writeResultToJson(newFileLoc, it, dataTypeMap, new IStringExportProcessor() {
					// a quote inside a value is escaped with a backslash in JSON
					@Override
					public String processString(String input) {
						return input.replace("\"", "\\\"");
					}
				});

				String fileLocation = newFile.getAbsolutePath();
				if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.CHROOT_ENABLE))) {
					Insight in = this.pyTranslator.getGlobalStoreInsight();
					if (in != null && in.getUser() != null) {
						prerna.util.sandbox.ISandbox sandbox = in.getUser().getSandbox();
						if (sandbox.capabilities().needsSync()) {
							sandbox.grantFolder(fileLocation);
						}
						fileLocation = sandbox.resolvePath(fileLocation);
					}
				}
				String loadS = PandasSyntaxHelper.getJsonFileRead(PANDAS_IMPORT_VAR, NUMPY_IMPORT_VAR, fileLocation,
						tableName, dataTypeMap);

				String modHeaders = null;
				String[] cleanHeaders = null;
				if (it instanceof IRawSelectWrapper) {
					String[] headers = ((IRawSelectWrapper) it).getHeaders();
					cleanHeaders = HeadersException.getInstance().getCleanHeaders(headers);
					modHeaders = PandasSyntaxHelper.alterColumnNames(tableName, headers, cleanHeaders);
				} else if (it instanceof BasicIteratorTask) {
					List<Map<String, Object>> taskHeaders = ((BasicIteratorTask) it).getHeaderInfo();
					int numHeaders = taskHeaders.size();
					String[] headers = new String[numHeaders];
					for (int i = 0; i < numHeaders; i++) {
						Map<String, Object> headerInfo = taskHeaders.get(i);
						String alias = (String) headerInfo.get("alias");
						headers[i] = alias;
					}
					cleanHeaders = HeadersException.getInstance().getCleanHeaders(headers);
					modHeaders = PandasSyntaxHelper.alterColumnNames(tableName, headers, cleanHeaders);
				}

				String makeWrapper = PandasSyntaxHelper
						.makeWrapper(PandasSyntaxHelper.createFrameWrapperName(tableName), tableName);
				pyTranslator.runEmptyPy(PANDAS_IMPORT_STRING, NUMPY_IMPORT_STRING, loadS, modHeaders, makeWrapper);

				Long rowCount = pyTranslator.getLong(tableName + ".shape[0]");
				if (rowCount == 0) {
					// the file has no rows to read the columns from
					String columns = Arrays.stream(cleanHeaders).map(PyUtils::pyQuote).collect(Collectors.joining(","));
					this.pyTranslator.runScript(tableName + " = pd.DataFrame(columns = [" + columns + "])");
				}
			} finally {
				// the table holds the rows, so the file is no longer needed
				FileSystemUtil.deleteFileIfExists(newFileLoc);
			}
		}

		syncHeaders();
		// pandas picks the types from the data, so change the ones that differ
		if (!isEmpty(tableName)) {
			adjustDataTypes(tableName, dataTypeMap);
		}
	}

	/**
	 * Loads a CSV file into a table in Python, with the columns and the limit of
	 * the query structure of its iterator.
	 *
	 * @param it        the iterator of the file, which gives its path and settings
	 * @param tableName the name of the table in Python
	 */
	private void addRowsViaCsvIterator(CsvFileIterator it, String tableName) {
		CsvQueryStruct qs = it.getQs();
		String fileLocation = workerPath(new File(it.getFileLocation()));
		long limit = qs.getLimit();
		String loadS = PandasSyntaxHelper.getCsvFileRead(PANDAS_IMPORT_VAR, NUMPY_IMPORT_VAR, fileLocation, tableName,
				qs.getDelimiter() + "", "\"", "\\\\", null, qs.getColumnTypes(), limit);

		pyTranslator.runEmptyPy(PANDAS_IMPORT_STRING, NUMPY_IMPORT_STRING, loadS);

		nameColumns(tableName, it.getHeaders(), qs.getNewHeaderNames());
	}

	/**
	 * Loads a sheet of an Excel file into a table in Python, with the columns and
	 * the limit of the query structure of its iterator.
	 *
	 * @param it        the iterator of the sheet, which gives its path and settings
	 * @param tableName the name of the table in Python
	 */
	private void addRowsViaExcelIterator(ExcelSheetFileIterator it, String tableName) {
		ExcelQueryStruct qs = it.getQs();
		String sheetName = qs.getSheetName();
		String filePath = qs.getFilePath();
		String sheetRange = qs.getSheetRange();
		pyTranslator.runEmptyPy(PANDAS_IMPORT_STRING, NUMPY_IMPORT_STRING);

		String loadS = PandasSyntaxHelper.loadExcelSheet(PANDAS_IMPORT_VAR, filePath, tableName, sheetName, sheetRange);
		long limit = qs.getLimit();
		if (limit > -1) {
			String rowLimits = String.valueOf(limit);
			loadS = loadS + "[:" + rowLimits + "]";
		}

		pyTranslator.runEmptyPy(loadS);

		nameColumns(tableName, it.getHeaders(), qs.getNewHeaderNames());
	}

	/**
	 * Loads a Parquet file into a table in Python, with the columns and the limit
	 * of the query structure of its iterator.
	 *
	 * @param it        the iterator of the file, which gives its path and settings
	 * @param tableName the name of the table in Python
	 */
	private void addRowsViaParquetIterator(ParquetFileIterator it, String tableName) {
		ParquetQueryStruct qs = it.getQs();
		String fileLocation = workerPath(new File(it.getFileLocation()));
		String loadS = PandasSyntaxHelper.getParquetFileRead(PANDAS_IMPORT_VAR, NUMPY_IMPORT_VAR, fileLocation,
				tableName);
		long limit = qs.getLimit();
		if (limit > -1) {
			String rowLimits = String.valueOf(limit);
			loadS = loadS + "[:" + rowLimits + "]";
		}
		pyTranslator.runEmptyPy(PANDAS_IMPORT_STRING, NUMPY_IMPORT_STRING, loadS);

		nameColumns(tableName, it.getHeaders(), qs.getNewHeaderNames());
	}

	/**
	 * Keeps the columns of a file that the import asks for, gives them the names
	 * that the import has for them, and makes the wrapper of the table.
	 *
	 * @param tableName  the name of the table in Python
	 * @param headers    the columns to keep, with the names that the import has for
	 *                   them
	 * @param newHeaders the new name of each renamed column, with its name in the
	 *                   file, or null when there are none
	 */
	private void nameColumns(String tableName, String[] headers, Map<String, String> newHeaders) {
		// give the columns names that are valid in a frame
		String[] colNames = pyTranslator.getColumns(tableName);
		pyTranslator.runEmptyPy(PandasSyntaxHelper.cleanFrameHeaders(tableName, colNames));

		// the table still has the names of the file, so the columns are picked by those
		List<String> namesInFile = new ArrayList<>();
		for (String header : headers) {
			String nameInFile = newHeaders == null ? null : newHeaders.get(header);
			namesInFile.add(nameInFile == null ? header : nameInFile);
		}

		String selectedColumns = PandasSyntaxHelper.filterByColumn(tableName, tableName, namesInFile);
		String headerS = PandasSyntaxHelper.setColumnNames(tableName, headers);
		String makeWrapper = PandasSyntaxHelper.makeWrapper(PandasSyntaxHelper.createFrameWrapperName(tableName),
				tableName);
		pyTranslator.runEmptyPy(selectedColumns, headerS, makeWrapper);
	}

	/**
	 * Joins two tables in Python. A join on another comparator than equals pairs
	 * every row of one table with every row of the other, and then keeps the pairs
	 * that match. Its right columns get another name when the left ones have the
	 * same name, so they can be dropped afterwards.
	 *
	 * @param returnTable     the variable for the joined table
	 * @param leftTableName   the left table
	 * @param rightTableName  the right table
	 * @param joinType        the type of the join, such as {@code inner.join}
	 * @param joinCols        for each join, the left column with the right column
	 * @param joinComparators the comparator of each join
	 * @param nonEqui         whether a join has another comparator than equals
	 */
	public void merge(String returnTable, String leftTableName, String rightTableName, String joinType,
			List<Map<String, String>> joinCols, List<String> joinComparators, boolean nonEqui) {
		String mergeString = PandasSyntaxHelper.getMergeSyntax(PANDAS_IMPORT_VAR, returnTable, leftTableName,
				rightTableName, joinType, joinCols, nonEqui);

		if (!nonEqui) {
			pyTranslator.runScript(mergeString);
		} else {
			for (int i = 0; i < joinCols.size(); i++) {
				Map<String, String> joinMap = joinCols.get(i);
				for (String lColumn : joinMap.keySet()) {
					if (lColumn.equals(joinMap.get(lColumn))) {
						String newColumn = joinMap.get(lColumn) + "_CTD";
						pyTranslator.runScript(
								PandasSyntaxHelper.alterColumnName(rightTableName, joinMap.get(lColumn), newColumn));
						joinMap.replace(lColumn, newColumn);
						joinCols.set(i, joinMap);
					}
				}
			}
			String filterSyntax = PandasSyntaxHelper.getMergeFilterSyntax(returnTable, joinCols, joinComparators);
			pyTranslator.runScript(mergeString);
			pyTranslator.runScript(filterSyntax);
		}

		syncHeaders();
	}

	/**
	 * Updates the columns of the frame after they changed. The SQLite copy of the
	 * data has the old columns, so it is dropped and made again when it is needed.
	 */
	@Override
	public void syncHeaders() {
		super.syncHeaders();
		if (sqliteConnectionName != null) {
			pyTranslator.runScript("del " + sqliteConnectionName);
			sqliteConnectionName = null;
		}
	}

	/**
	 * Converts the columns whose type in pandas differs from the type they should
	 * have. A column whose values cannot be converted keeps its type.
	 *
	 * @param tableName   the name of the table in Python
	 * @param dataTypeMap the type that each column should have
	 */
	private void adjustDataTypes(String tableName, Map<String, SemossDataType> dataTypeMap) {
		String wrapperTableName = PandasSyntaxHelper.createFrameWrapperName(tableName);
		String colScript = PandasSyntaxHelper.getColumns(wrapperTableName + ".cache['data']");
		String typeScript = PandasSyntaxHelper.getTypes(wrapperTableName + ".cache['data']");

		List<String> headerList = toStrings(pyTranslator.getList(colScript));
		String[] headers = headerList.toArray(new String[headerList.size()]);
		List<String> types = toStrings(pyTranslator.getList(typeScript));

		StringBuffer allTypes = new StringBuffer();
		for (int colIndex = 0; colIndex < headers.length; colIndex++) {
			String colName = headers[colIndex];
			String colType = types.get(colIndex);

			if (colType == null) {
				colType = "STRING";
			}

			SemossDataType proposedType = dataTypeMap.get(frameName + "__" + colName);
			if (proposedType == null) {
				proposedType = dataTypeMap.get(colName);
			}
			String pyproposedType = colType;
			if (proposedType != null) {
				pyproposedType = spy.get(proposedType);
			} else {
				pyproposedType = spy.get(colType);
			}

			if (proposedType != null && pyproposedType != null && !pyproposedType.equalsIgnoreCase(colType)) {
				String column = tableName + "[" + PyUtils.pyQuote(colName) + "]";
				if (proposedType == SemossDataType.DATE || proposedType == SemossDataType.TIMESTAMP) {
					// a column with a value that is not a date stays as it is
					String dateSuffix = proposedType == SemossDataType.DATE ? ".dt.date" : "";
					String typeChanger = "try:\n    " + column + " = pd.to_datetime(" + column + ")" + dateSuffix
							+ "\nexcept (ValueError, TypeError):\n    pass";
					allTypes.append(typeChanger).append("\n");
				} else {
					String typeChanger = column + " = " + column + ".astype(" + pyproposedType + ", errors='ignore')";
					allTypes.append(typeChanger).append("\n");
				}
			}
		}

		if (allTypes.length() > 0) {
			pyTranslator.runEmptyPy(allTypes.toString());
		}
	}

	/**
	 * Checks whether pandas gives the columns in the order that a query asks for.
	 *
	 * @param headers    the columns in the order of the query
	 * @param actHeaders the columns in the order of pandas
	 * @return true if the order is the same
	 */
	public boolean sync(String[] headers, List<String> actHeaders) {
		boolean sync = true;
		for (int headerIndex = 0; headerIndex < headers.length && sync; headerIndex++) {
			sync = sync && (headers[headerIndex].equals(actHeaders.get(headerIndex)));
		}
		return sync;
	}

	/**
	 * Returns the text of each value in a list that python returned, such as column
	 * names or types, keeping nulls.
	 *
	 * @param values the values
	 * @return the text of each value
	 */
	private static List<String> toStrings(List<?> values) {
		return values.stream().map(value -> value == null ? null : value.toString()).toList();
	}

	/**
	 * Gets the columns of a table in Python.
	 *
	 * @param targetFrame the variable of the table
	 * @return the types of the columns as a {@code SemossDataType[]}, then their
	 *         names as a {@code String[]}
	 */
	public Object[] getHeaderAndTypes(String targetFrame) {
		String colScript = PandasSyntaxHelper.getColumns(targetFrame);
		String typeScript = PandasSyntaxHelper.getTypes(targetFrame);

		List<String> headerList = toStrings(pyTranslator.getList(colScript));
		String[] headers = new String[headerList.size()];
		headerList.toArray(headers);

		SemossDataType[] stypes = new SemossDataType[headerList.size()];

		List<String> types = toStrings(pyTranslator.getList(typeScript));

		for (int colIndex = 0; colIndex < headers.length; colIndex++) {
			String colType = types.get(colIndex);
			SemossDataType pysColType = pyS.get(colType);
			stypes[colIndex] = pysColType;
		}

		Object[] retObject = new Object[2];
		retObject[0] = stypes;
		retObject[1] = headers;
		return retObject;
	}

	@Override
	public IRawSelectWrapper query(SelectQueryStruct qs) {
		// the frame is one table, so it has no relations. A query that was made while
		// this was a native frame can still have some.
		qs.getRelations().clear();

		qs = QSAliasToPhysicalConverter.getPhysicalQs(qs, this.metaData);
		if (qs.getPragmap() != null && qs.getPragmap().containsKey("xCache")) {
			this.cache = ((String) qs.getPragmap().get("xCache")).equalsIgnoreCase("True");
		}

		PandasInterpreter interp = new PandasInterpreter();
		interp.setDataTableName(this.frameName, this.wrapperFrameName + ".cache['data']");
		interp.setDataTypeMap(this.metaData.getHeaderToTypeMap());
		interp.setQueryStruct(qs);
		// the values of a subquery are read from the frame and go into a filter
		interp.setPyTranslator(pyTranslator);
		interp.setPandasFrame(this);
		return processInterpreter(interp, qs);
	}

	/**
	 * Runs a script in Python and reads its result as rows. A script has no query
	 * structure, so the names and types of the columns are not known.
	 */
	@Override
	public IRawSelectWrapper query(String query) {
		Object output = pyTranslator.runScript(query);
		List<?> response = null;

		PandasInterpreter interp = new PandasInterpreter();
		String[] headers = interp.getHeaders();
		SemossDataType[] types = interp.getTypes();
		List<String> actHeaders = null;

		boolean sync = true;
		if (interp.isScalar()) {
			response = new ArrayList<>(List.of(Arrays.asList(output)));
		} else if (output instanceof HashMap<?, ?> map) {
			response = map.get("data") instanceof List<?> data ? data : null;

			actHeaders = mapColumns(interp, map.get("columns") instanceof List<?> columns ? columns : List.of());
			sync = sync(headers, actHeaders);
		} else if (output instanceof List<?> list) {
			response = list;
			actHeaders = null;
			sync = true;
		}

		PandasIterator pi = new PandasIterator(headers, response, types);
		// put the values of each row in the order of the query
		pi.setTransform(actHeaders, !sync);
		RawPandasWrapper rpw = new RawPandasWrapper();
		rpw.setPandasIterator(pi);
		return rpw;
	}

	/**
	 * Creates a table in Python with the rows that the filters of this frame keep.
	 *
	 * @return the variable of the table
	 */
	@Override
	public String createVarFrame() {
		PandasInterpreter interp = new PandasInterpreter();
		SelectQueryStruct qs = getMetaData().getFlatTableQs(true);
		qs.setExplicitFilters(this.grf.copy());
		qs = QSAliasToPhysicalConverter.getPhysicalQs(qs, this.metaData);

		interp.setDataTableName(this.frameName, this.wrapperFrameName + ".cache['data']");
		interp.setDataTypeMap(this.metaData.getHeaderToTypeMap());
		interp.setQueryStruct(qs);
		// the values of a subquery are read from the frame and go into a filter
		interp.setPyTranslator(pyTranslator);
		interp.setPandasFrame(this);

		String query = interp.composeQuery();
		query = query.substring(0, query.indexOf(".drop_duplicates"));
		String newFrame = Utility.getRandomString(6);
		String command = newFrame + " = " + query;
		pyTranslator.runScript(command);
		return newFrame;
	}

	/**
	 * Runs a query structure on the frame, or takes its result from the cache.
	 *
	 * @param interp the interpreter, which has the query structure
	 * @param qs     the query structure. One with a query that is written by hand
	 *               has SQL, which runs on the SQLite copy of the data.
	 * @return the rows
	 */
	private IRawSelectWrapper processInterpreter(PandasInterpreter interp, SelectQueryStruct qs) {
		String query = null;
		String targetFrame = Utility.getRandomString(6);

		if (qs instanceof HardSelectQueryStruct) {
			String sql = ((HardSelectQueryStruct) qs).getQuery();
			boolean pandasImported = this.pyTranslator.getBoolean("'pd' in dir()");
			if (!pandasImported) {
				this.pyTranslator.runEmptyPy(PANDAS_IMPORT_STRING);
			}
			String frameMaker = targetFrame + " = pd.read_sql(" + PyUtils.pyQuote(sql) + ", " + getSQLite() + ")";
			this.pyTranslator.runEmptyPy(frameMaker);
			query = targetFrame + ".to_dict('split')";
		} else {
			query = interp.composeQuery();
		}

		CachedIterator ci = null;
		IRawSelectWrapper retWrapper = null;

		if (!queryCache.containsKey(query) || !cache) {
			Object output = pyTranslator.runDirectPy(query);

			String format = "grid";
			if (qs.getPragmap() != null && qs.getPragmap().containsKey("format")) {
				format = (String) qs.getPragmap().get("format");
			}

			String[] headers = interp.getHeaders();
			SemossDataType[] types = interp.getTypes();

			if (format.equalsIgnoreCase("grid")) {
				List<?> response = null;
				List<String> actHeaders = null;

				boolean sync = true;
				if (interp.isScalar()) {
					response = new ArrayList<>(List.of(Arrays.asList(output)));
				} else if (output instanceof Map<?, ?> map) {
					response = map.get("data") instanceof List<?> data ? data : null;

					actHeaders = mapColumns(interp,
							map.get("columns") instanceof List<?> columns ? columns : List.of());

					if (headers != null) {
						sync = sync(headers, actHeaders);
					} else if (qs instanceof HardSelectQueryStruct) {
						Object[] typesAndHeaders = getHeaderAndTypes(targetFrame);
						types = (SemossDataType[]) typesAndHeaders[0];
						headers = (String[]) typesAndHeaders[1];
						sync = true;
					}
				} else if (output instanceof List<?> list) {
					response = list;
					actHeaders = null;
					sync = true;
				}

				PandasIterator pi = new PandasIterator(headers, response, types);
				pi.setQuery(query);
				pi.setTransform(actHeaders, !sync);
				RawPandasWrapper rpw = new RawPandasWrapper();
				rpw.setPandasIterator(pi);
				retWrapper = rpw;
			} else {
				// the other format is Parquet
				PandasParquetIterator ppi = new PandasParquetIterator(headers, output, types);
				ppi.setQuery(query);
				RawPandasParquetWrapper rpw = new RawPandasParquetWrapper();
				rpw.setPandasParquetIterator(ppi);
				retWrapper = rpw;
			}

			// Python keeps the results too, so both caches are cleared
			if (!cache) {
				clearQueryCache();
			}
		} else if (cache) {
			ci = queryCache.get(query);
			RawCachedWrapper rcw = new RawCachedWrapper();
			rcw.setIterator(ci);
			retWrapper = rcw;
		}

		return retWrapper;
	}

	/**
	 * Gives the columns of a result the names that the query has for them. The
	 * column of a function such as a sum comes as a list with the column and the
	 * function.
	 *
	 * @param interp  the interpreter, which has the names of the functions
	 * @param columns the columns of the result
	 * @return the names
	 */
	private List<String> mapColumns(PandasInterpreter interp, List<?> columns) {
		List<String> newHeaders = new ArrayList<String>();
		Map<String, String> funcMap = interp.functionMap();

		for (int colIndex = 0; colIndex < columns.size(); colIndex++) {
			Object item = columns.get(colIndex);
			if (item instanceof List<?> elem) {
				String key = elem.get(1) + "" + elem.get(0);
				if (funcMap.containsKey(key)) {
					newHeaders.add(funcMap.get(key));
				} else {
					newHeaders.add(elem.get(0) + "");
				}
			} else {
				newHeaders.add(item + "");
			}
		}
		return newHeaders;
	}

	@Override
	public IQueryInterpreter getQueryInterpreter() {
		PandasInterpreter interp = new PandasInterpreter();
		interp.setDataTableName(this.getName(), this.wrapperFrameName);
		interp.setDataTypeMap(this.metaData.getHeaderToTypeMap());
		return interp;
	}

	/**
	 * Runs a script in Python.
	 *
	 * @param script the script
	 * @return its result
	 */
	public Object runScript(String script) {
		return pyTranslator.runScript(script);
	}

	@Override
	public long size(String tableName) {
		if (isEmpty(tableName)) {
			return 0;
		}
		String command = "len(" + tableName + ")";
		Number num = pyTranslator.getLong(command);
		return num.longValue();
	}

	@Override
	public void close() {
		super.close();
		// variables that a user made from the frame in their own scripts stay
		logger.info("Removing variable {}", this.frameName);
		pyTranslator.runScript("del " + this.frameName);
		pyTranslator.runScript("del " + this.wrapperFrameName);
		if (!this.originalName.equals(this.frameName)) {
			pyTranslator.runScript("del " + this.originalName);
			pyTranslator.runScript("del " + this.originalWrapperFrameName);
		}
		if (sqliteConnectionName != null) {
			pyTranslator.runScript("del " + sqliteConnectionName);
		}

		pyTranslator.runScript("import gc", "gc.collect()");
	}

	@Override
	public CachePropFileFrameObject save(String folderDir, Cipher cipher) throws IOException {
		CachePropFileFrameObject cf = new CachePropFileFrameObject();
		String frameFilePath = folderDir + DIR_SEPARATOR + this.frameName + ".pkl";
		cf.setFrameCacheLocation(frameFilePath);

		File pickleFile = new File(frameFilePath.replace("\\", "/"));

		String[] commands = new String[] { "import pickle",
				PandasSyntaxHelper.getWritePandasToPickle("pickle", this.frameName, workerPath(pickleFile)) };
		pyTranslator.runEmptyPy(commands);
		pullFromWorker(pickleFile);

		this.saveMeta(cf, folderDir, this.frameName, cipher);
		return cf;
	}

	@Override
	public void open(CachePropFileFrameObject cf, Cipher cipher) {
		// this also sets the name of the frame
		this.openCacheMeta(cf, cipher);
		setName(this.frameName);
		String[] commands = new String[] { PANDAS_IMPORT_STRING, "import pickle", "import smssutil",
				PandasSyntaxHelper.getReadPickleToPandas(PANDAS_IMPORT_VAR,
						workerPath(new File(cf.getFrameCacheLocation())), this.frameName),
				PandasSyntaxHelper.makeWrapper(this.wrapperFrameName, this.frameName) };

		pyTranslator.runEmptyPy(commands);
	}

	@Override
	public boolean isEmpty() {
		return isEmpty(this.frameName);
	}

	/**
	 * Checks whether Python has no data for a table. A table without rows is not
	 * empty.
	 *
	 * @param tableName the name of the table in Python
	 * @return true if the table does not exist
	 */
	public boolean isEmpty(String tableName) {
		String wrapperName = PandasSyntaxHelper.createFrameWrapperName(tableName);
		String variable = PyUtils.pyQuote(wrapperName);
		String command = "( (" + variable + " in vars() or " + variable + " in globals()) and len(" + wrapperName
				+ ".cache['data'])>=0 )";

		boolean notEmpty = pyTranslator.getBoolean(command);
		return !notEmpty;
	}

	@Override
	public DataFrameTypeEnum getFrameType() {
		return DataFrameTypeEnum.PYTHON;
	}

	/**
	 * Reads the columns and types from Python again and makes new metadata from
	 * them. The sources and the additional types of the columns are kept.
	 */
	public void recreateMeta() {
		logger.info("Getting the columns for: {}", frameName);

		String[] colNames = pyTranslator.getStringArray(PandasSyntaxHelper.getColumns(frameName));
		pyTranslator.runScript(PandasSyntaxHelper.cleanFrameHeaders(frameName, colNames));
		logger.info("Getting the column types for: {}", frameName);

		String[] colTypes = pyTranslator.getStringArray(PandasSyntaxHelper.getTypes(frameName));
		HeadersException headerChecker = HeadersException.getInstance();
		colNames = headerChecker.getCleanHeaders(colNames);

		// keep what Python does not know about the columns
		Map<String, String> additionalDataTypes = this.metaData.getHeaderToAdtlTypeMap();
		Map<String, List<String>> sources = this.metaData.getHeaderToSources();
		Map<String, String[]> complexSelectors = this.metaData.getComplexSelectorsMap();
		this.metaData.close();
		this.metaData = new OwlTemporalEngineMeta();
		ImportUtility.parseTableColumnsAndTypesToFlatTable(this.metaData, colNames, colTypes, getName(),
				additionalDataTypes, sources, complexSelectors);

		this.clearCachedMetrics();
		this.clearQueryCache();
	}

	/**
	 * Puts the data of the frame in its wrapper, after the frame changed.
	 */
	public void replaceWrapperDataFromFrame() {
		pyTranslator.runScript(wrapperFrameName + ".cache['data'] = " + frameName);
	}

	/**
	 * Runs SQL on the frame, or runs other text as Python commands, one for each
	 * line.
	 *
	 * @param sql the SQL, the commands, or a question after {@code NLP:} that a
	 *            language model turns into SQL
	 * @return a map with the columns, their types and the data
	 */
	@Override
	public Object querySQL(String sql) {
		sql = StringEscapeUtils.unescapeHtml3(sql);

		if (sql.startsWith("NLP:") || sql.startsWith("nlp:")) {
			sql = getSQLFromNLP(sql);
		}

		if (sql.trim().toUpperCase().startsWith("SELECT")) {
			Map<String, Object> retMap = new HashMap<>();
			String tempFrameName = Utility.getRandomString(5);
			String connName = getSQLite();
			String makeNewFrame = tempFrameName + " = pd.read_sql(" + PyUtils.pyQuote(sql) + ", " + connName + ")";

			String addColumnTypes = tempFrameName + "_types = " + tempFrameName + ".dtypes.to_dict()";
			String dict = tempFrameName + "_dict = " + tempFrameName + ".to_dict('split')";
			String dictColumns = tempFrameName + "_dict['types'] = " + tempFrameName + "_types";

			String deleteAll = "del " + tempFrameName + ", " + tempFrameName + "_types, " + tempFrameName + "_dict";

			pyTranslator.runEmptyPy(makeNewFrame, addColumnTypes, dict, dictColumns);

			Object retObject = pyTranslator.runScript(tempFrameName + "_dict");
			pyTranslator.runEmptyPy(deleteAll);

			if (!(retObject instanceof Map<?, ?> retObjectMap)) {
				throw new IllegalStateException("Could not read the result of the SQL query");
			}
			retObjectMap.forEach((key, value) -> retMap.put(String.valueOf(key), value));

			// pandas gives the names of the types, and the caller gets Java classes
			Map<String, Object> typeMap = new HashMap<>();
			if (retMap.get("types") instanceof Map<?, ?> pyTypes) {
				pyTypes.forEach((column, value) -> typeMap.put(String.valueOf(column),
						pyJ.getOrDefault(String.valueOf(value), java.lang.String.class)));
			}

			List<?> columns = retMap.get("columns") instanceof List<?> list ? list : List.of();

			String[] colArray = new String[columns.size()];
			Object[] typesArray = new Object[columns.size()];

			for (int columnIndex = 0; columnIndex < columns.size(); columnIndex++) {
				String thisColumn = String.valueOf(columns.get(columnIndex));
				Object colType = typeMap.get(thisColumn);
				typesArray[columnIndex] = colType;
				colArray[columnIndex] = thisColumn;
			}
			retMap.put("columns", colArray);
			retMap.put("types", typesArray);
			return retMap;
		} else {
			return runCommands(sql);
		}
	}

	/**
	 * Runs each line of a text as a Python command.
	 *
	 * @param script the commands
	 * @return a map with a row for each command and its output, and the columns and
	 *         types of those rows
	 */
	private Map<String, Object> runCommands(String script) {
		List<List<Object>> data = new ArrayList<>();
		for (String command : script.split("\\R")) {
			List<Object> row = new ArrayList<>();
			row.add(command);
			row.add(pyTranslator.runScript(command));
			data.add(row);
		}

		Map<String, Object> retMap = new HashMap<>();
		retMap.put("data", data);
		retMap.put("types", new Object[] { java.lang.String.class, java.lang.String.class });
		retMap.put("columns", new String[] { "Command", "Output" });
		return retMap;
	}

	/**
	 * The path to give the Python worker for a host file, deposited in a sandbox
	 * that needs it.
	 */
	private String workerPath(File file) {
		Insight in = this.pyTranslator.getGlobalStoreInsight();
		return SandboxPaths.toWorkerPath(in == null ? null : in.getUser(), file.getAbsolutePath(), true);
	}

	/**
	 * Brings a file the Python worker wrote into the host path, for a sandbox with
	 * its own copies.
	 */
	private void pullFromWorker(File file) {
		Insight in = this.pyTranslator.getGlobalStoreInsight();
		SandboxPaths.pullFromWorker(in == null ? null : in.getUser(), file.getAbsolutePath());
	}

	/**
	 * Where the Python worker writes a query export for Java to read back. Without
	 * a sandbox that is the insight cache. With one the worker only reaches folders
	 * it was granted, not the cache root, so the export goes in a folder of the
	 * user's own session, which is granted to it. That folder is still under the
	 * cache root, which the CSV download checks for.
	 *
	 * @return the folder, created if needed
	 */
	File exportFolder() {
		String cache = Utility.getInsightCacheDir();
		if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.CHROOT_ENABLE))) {
			Insight in = this.pyTranslator.getGlobalStoreInsight();
			User user = in == null ? null : in.getUser();
			if (user != null) {
				// A request with no session (the JDBC CSV endpoint) must not fall back to
				// one folder every user shares, so it gets a folder of this insight alone.
				String sessionId = ThreadStore.getSessionId();
				String owner = sessionId != null ? InsightUtility.getFolderDirSessionId(sessionId)
						: "no-session-" + in.getInsightId();
				File folder = new File(Utility.normalizePath(cache + "/" + owner + "/" + EXPORT_FOLDER));
				folder.mkdirs();
				// asking again for a folder already granted does nothing
				user.getSandbox().grantFolder(folder.getAbsolutePath());
				return folder;
			}
		}
		return new File(cache);
	}

	/**
	 * Runs SQL on the frame and writes the rows to a CSV file, or runs other text
	 * as Python commands and writes the output of each one.
	 *
	 * @param sql the SQL, the commands, or a question after {@code NLP:} that a
	 *            language model turns into SQL
	 * @return the file, or null when the query failed
	 */
	@Override
	public Object queryCSV(String sql) {
		sql = StringEscapeUtils.unescapeHtml3(sql);

		if (sql.startsWith("NLP:") || sql.startsWith("nlp:")) {
			sql = getSQLFromNLP(sql);
		}

		if (sql.toUpperCase().startsWith("SELECT")) {
			try {
				String frameName = Utility.getRandomString(5);
				File fileName = new File(exportFolder(), frameName + ".csv");

				String fileNameStr = workerPath(fileName);

				String connName = getSQLite();
				String newFrame = "pd.read_sql(" + PyUtils.pyQuote(sql) + ", " + connName + ").to_csv("
						+ PyUtils.pyQuote(fileNameStr) + ", index=False)";

				pyTranslator.runEmptyPy(newFrame);
				pullFromWorker(fileName);
				if (fileName.exists()) {
					return fileName;
				}
			} catch (Exception ex) {
				classLogger.error("Failed to execute pandas SQL query and write insight cache CSV file", ex);
			}
		} else {
			String frameName = Utility.getRandomString(5);
			File fileName = new File(Utility.getInsightCacheDir(), frameName + ".csv");

			try (PrintWriter bw = new PrintWriter(new FileWriter(fileName))) {
				bw.write("Command, Output");
				bw.println();

				String[] commands = sql.split("\\R");
				for (int commandIndex = 0; commandIndex < commands.length; commandIndex++) {
					String thisCommand = commands[commandIndex];
					Object output = this.pyTranslator.runDirectPy(thisCommand);

					bw.write(thisCommand);
					bw.print(", ");
					bw.print(output);
					bw.println();
				}
			} catch (IOException e) {
				classLogger.error("Failed to write command output to CSV file {}", fileName, e);
			}
			return fileName;
		}

		return null;
	}

	/**
	 * Runs SQL on the frame and writes the rows to a JSON file, or runs other text
	 * as Python commands.
	 *
	 * @param sql the SQL, the commands, or a question after {@code NLP:} that a
	 *            language model turns into SQL
	 * @return the file, or null when the query wrote none. For commands it is a map
	 *         with the output of each one.
	 */
	@Override
	public Object queryJSON(String sql) {
		sql = StringEscapeUtils.unescapeHtml3(sql);

		if (sql.startsWith("NLP:") || sql.startsWith("nlp:")) {
			sql = getSQLFromNLP(sql);
		}

		if (sql.toUpperCase().startsWith("SELECT")) {
			File fileName = new File(exportFolder(), frameName + ".json");
			String fileNameStr = workerPath(fileName);

			String connName = getSQLite();
			String newFrame = "pd.read_sql(" + PyUtils.pyQuote(sql) + ", " + connName + ").to_json("
					+ PyUtils.pyQuote(fileNameStr) + ", orient='records')";
			pyTranslator.runEmptyPy(newFrame);
			pullFromWorker(fileName);
			if (fileName.exists()) {
				return fileName;
			}
		} else {
			return runCommands(sql);
		}

		return null;
	}

	/**
	 * Runs the scripts of variables again after a frame got another name. The old
	 * name is replaced wherever its text is in a script.
	 *
	 * @param formulas the scripts
	 * @param oldName  the old name of the frame
	 * @param newName  the new name of the frame
	 */
	public void recalculateVariables(String[] formulas, String oldName, String newName) {
		for (String formula : formulas) {
			String script = formula.replace(oldName, newName);
			classLogger.debug("Running command {}", script);
			pyTranslator.runScript(script);
		}
	}

	/**
	 * Gets a connection to an in-memory SQLite database that has a copy of the data
	 * of the frame. The copy is made when there is none.
	 *
	 * @return the Python variable of the connection
	 */
	public String getSQLite() {
		if (sqliteConnectionName == null) {
			sqliteConnectionName = "conn_" + frameName;
			String[] commands = new String[3];
			commands[0] = "import sqlite3";
			commands[1] = sqliteConnectionName + " = sqlite3.connect(':memory:', check_same_thread=False)";
			commands[2] = frameName + ".to_sql(" + PyUtils.pyQuote(frameName) + ", " + sqliteConnectionName
					+ ", if_exists='replace', index=False)";

			this.pyTranslator.runEmptyPy(commands);
		}
		return sqliteConnectionName;
	}

	/**
	 * Asks a language model for the SQL that answers a question about the frame.
	 *
	 * @param query the question, after a prefix that ends with a colon
	 * @return the SQL on one line
	 */
	private String getSQLFromNLP(String query) {
		query = query.substring(query.indexOf(":") + 1);

		StringBuffer finalDbString = new StringBuffer();
		logger.info("Processing frame {}", this.getName());
		finalDbString.append("#").append(this.getName()).append("(");

		String[] columns = this.getColumnHeaders();

		for (int columnIndex = 0; columnIndex < columns.length; columnIndex++) {
			if (columnIndex == 0) {
				finalDbString.append(columns[columnIndex]);
			} else {
				finalDbString.append(" , ").append(columns[columnIndex]);
			}
		}
		finalDbString.append(")\n");
		finalDbString.append("#\n").append("### A query to list ").append(query).append("\n").append("SELECT");

		logger.info("Asking for the SQL of: {}", Utility.cleanLogString(finalDbString.toString()));

		Object output = this.pyTranslator
				.runScript("smssutil.run_gpt_3(" + PyUtils.pyQuote(finalDbString.toString()) + ", 150)");
		logger.info("SQL query is {}", output);
		return output.toString().trim().replace("\n", " ");
	}

	@Override
	public void addRow(Object[] cleanCells, String[] headers) {
		// rows cannot be added one at a time
	}

	@Override
	public void removeColumn(String columnHeader) {
		// a column is dropped with the drop_col function of the wrapper in Python
	}

}
