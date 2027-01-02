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

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.crypto.Cipher;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.rosuda.REngine.Rserve.RConnection;

import prerna.algorithm.api.DataFrameTypeEnum;
import prerna.algorithm.api.SemossDataType;
import prerna.cache.CachePropFileFrameObject;
import prerna.ds.OwlTemporalEngineMeta;
import prerna.ds.shared.AbstractTableDataFrame;
import prerna.ds.shared.CachedIterator;
import prerna.ds.shared.RawCachedWrapper;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.HeadersException;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.interpreters.RInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.transform.QSAliasToPhysicalConverter;
import prerna.rdf.engine.wrappers.RawRSelectWrapper;
import prerna.reactor.frame.r.util.AbstractRJavaTranslator;
import prerna.reactor.imports.ImportUtility;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.util.Utility;

/**
 * A frame that is held in R as a data table. {@link RFrameBuilder} runs its
 * scripts.
 */
public class RDataTable extends AbstractTableDataFrame {

	private static final Logger classLogger = LogManager.getLogger(RDataTable.class);

	private RFrameBuilder builder;
	/** The Java class of a column by the name of its type in R. */
	private Map<String, Class<?>> rJMap = null;

	/**
	 * Creates a frame for the table {@code datatable}.
	 *
	 * @param rJavaTranslator runs the scripts of the frame in R
	 */
	public RDataTable(AbstractRJavaTranslator rJavaTranslator) {
		this.builder = new RFrameBuilder(rJavaTranslator);
		this.frameName = getName();
		this.originalName = this.frameName;
	}

	/**
	 * Creates a frame.
	 *
	 * @param rJavaTranslator runs the scripts of the frame in R
	 * @param rTableVarName   the name of the frame, which is also its variable in
	 *                        R, or blank for {@code datatable}
	 */
	public RDataTable(AbstractRJavaTranslator rJavaTranslator, String rTableVarName) {
		if (rTableVarName != null && !rTableVarName.isEmpty()) {
			this.builder = new RFrameBuilder(rJavaTranslator, rTableVarName);
		} else {
			this.builder = new RFrameBuilder(rJavaTranslator);
		}
		this.frameName = getName();
		this.originalName = this.frameName;
	}

	public RFrameBuilder getBuilder() {
		return this.builder;
	}

	public RConnection getConnection() {
		return this.builder.getConnection();
	}

	public String getPort() {
		return this.builder.getPort();
	}

	@Override
	public void setLogger(Logger logger) {
		this.logger = logger;
		this.builder.setLogger(logger);
	}

	/**
	 * Gets the name of the frame, which is also its variable in R.
	 *
	 * @return the name
	 */
	@Override
	public String getName() {
		if (this.builder == null) {
			return this.frameName;
		}
		return this.builder.getTableName();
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
		this.addRowsViaIterator(it, this.getName(), dataTypeMap);
	}

	/**
	 * Loads the rows of an iterator into a table in R, and closes the iterator.
	 *
	 * @param it          the rows to load
	 * @param tableName   the name of the table in R
	 * @param dataTypeMap the data type of each column
	 */
	public void addRowsViaIterator(Iterator<IHeadersDataRow> it, String tableName,
			Map<String, SemossDataType> dataTypeMap) {
		this.builder.createTableViaIterator(tableName, it, dataTypeMap);
		syncHeaders();
	}

	public Object[] getDataRow(String rScript, String[] headerOrdering) {
		return this.builder.getDataRow(rScript, headerOrdering);
	}

	public List<Object[]> getBulkDataRow(String rScript, String[] headerOrdering) {
		return this.builder.getBulkDataRow(rScript, headerOrdering);
	}

	/**
	 * Runs a script in R without reading its output. A script with a backslash
	 * between double quotes is refused, because a wrong one could crash R.
	 *
	 * @param rScript the script
	 */
	public void executeRScript(String rScript) {
		RregexValidator reg = new RregexValidator();
		reg.Validate(rScript);

		this.builder.evalR(rScript);
	}

	public String[] getColumnNames() {
		return this.builder.getColumnNames();
	}

	public String[] getColumnTypes() {
		return this.builder.getColumnTypes();
	}

	public String[] getColumnNames(String varName) {
		return this.builder.getColumnNames(varName);
	}

	public String[] getColumnTypes(String varName) {
		return this.builder.getColumnTypes(varName);
	}

	@Override
	public IRawSelectWrapper query(String query) {
		RIterator output = new RIterator(this.builder, query);
		RawRSelectWrapper it = new RawRSelectWrapper();
		it.directExecution(output);
		return it;
	}

	@Override
	public IRawSelectWrapper query(SelectQueryStruct qs) {
		// the frame is one table, so it has no relations. A query that was made while
		// this was a native frame can still have some.
		qs.getRelations().clear();

		qs = QSAliasToPhysicalConverter.getPhysicalQs(qs, this.metaData);
		RInterpreter interp = new RInterpreter();
		interp.setQueryStruct(qs);
		interp.setDataTableName(this.getName());
		interp.setColDataTypes(this.metaData.getHeaderToTypeMap());
		interp.setLogger(this.logger);
		// the values of a subquery are read from the frame and go into a filter
		interp.setRDataTable(this);

		boolean cache = true;
		if (qs.getPragmap() != null && qs.getPragmap().containsKey("xCache")) {
			cache = ((String) qs.getPragmap().get("xCache")).equalsIgnoreCase("True");
		}

		logger.info("Generating R Data Table query...");
		String query = interp.composeQuery();
		logger.info("Done generating R Data Table query");
		Map<String, SemossDataType> convertedDates = interp.getConvertedDates();

		RawRSelectWrapper it = null;
		IRawSelectWrapper retWrapper = null;
		// the main query has no limit and offset, so they are part of the key
		String looker = interp.getMainQuery();
		looker = looker + qs.getLimit() + qs.getOffset();
		if (!queryCache.containsKey(looker) || !cache) {
			logger.info("Executing query...");
			RIterator output = new RIterator(this.builder, query, qs);
			// the query also keeps its rows in a variable of its own
			output.addVarForCleanup(interp.getTempVarName());
			output.setConvertedDates(convertedDates);
			output.setQuery(looker);
			it = new RawRSelectWrapper();
			it.directExecution(output);
			logger.info("Done executing query");
			retWrapper = it;

			if (!cache) {
				clearQueryCache();
			}
		} else {
			CachedIterator ci = queryCache.get(looker);
			RawCachedWrapper rcw = new RawCachedWrapper();
			rcw.setIterator(ci);
			retWrapper = rcw;
		}
		return retWrapper;
	}

	@Override
	public IQueryInterpreter getQueryInterpreter() {
		RInterpreter interp = new RInterpreter();
		interp.setDataTableName(this.getName());
		interp.setColDataTypes(this.metaData.getHeaderToTypeMap());
		return interp;
	}

	/**
	 * Gets the columns that have an index.
	 *
	 * @return the names of the columns
	 */
	public Set<String> getColumnsWithIndexes() {
		Set<String> cols = new HashSet<String>();
		for (String s : this.builder.columnIndexSet) {
			// an index is kept as table+++column
			cols.add(s.split("\\+\\+\\+")[1]);
		}
		return cols;
	}

	public void addColumnIndex(String columnName) {
		if (columnName.contains("__")) {
			String[] split = columnName.split("__");
			this.builder.addColumnIndex(split[0], split[1]);
		} else {
			String tableName = getName();
			this.builder.addColumnIndex(tableName, columnName);
		}
	}

	public void addColumnIndex(String[] columnName) {
		String tableName = getName();
		this.builder.addColumnIndex(tableName, columnName);
	}

	public void removeAllColumnIndex() {
		this.builder.removeAllColumnIndex();
	}

	@Override
	public void removeColumn(String columnHeader) {
		String tableName = this.builder.getTableName();
		this.builder.evalR(tableName + "[," + columnHeader + ":=NULL]");
		this.metaData.dropProperty(tableName + "__" + columnHeader, tableName);
		syncHeaders();
	}

	@Override
	public boolean isEmpty() {
		return this.builder.isEmpty();
	}

	@Override
	public void setName(String tableVarName) {
		this.builder.setTableName(tableVarName);
		this.frameName = this.builder.getTableName();
	}

	@Override
	public long size(String tableName) {
		if (this.builder.isEmpty(tableName)) {
			return 0;
		}
		return this.builder.getNumRows(tableName);
	}

	public int getNumRows(String varName) {
		return this.builder.getNumRows(varName);
	}

	@Override
	public Double[] getColumnAsNumeric(String columnHeader) {
		return null;
	}

	@Override
	public CachePropFileFrameObject save(String folderDir, Cipher cipher) throws IOException {
		CachePropFileFrameObject cf = new CachePropFileFrameObject();

		String frameName = this.getName();
		cf.setFrameName(frameName);

		try {
			// this throws an exception when R does not have the package
			this.builder.rJavaTranslator.checkPackages(new String[] { "fst" });
			String frameFilePath = folderDir + DIR_SEPARATOR + frameName + ".fst";
			cf.setFrameCacheLocation(frameFilePath);
			this.builder.saveFst(frameFilePath, frameName);
		} catch (Exception e) {
			// without the fst package, the frame is saved in the format of R itself
			String frameFilePath = folderDir + DIR_SEPARATOR + frameName + ".rda";
			cf.setFrameCacheLocation(frameFilePath);
			this.builder.saveRda(frameFilePath, frameName);
		}

		this.saveMeta(cf, folderDir, frameName, cipher);
		return cf;
	}

	@Override
	public void open(CachePropFileFrameObject cf, Cipher cipher) {
		this.builder.dataTableName = cf.getFrameName();
		String filePath = cf.getFrameCacheLocation();
		if (filePath.endsWith(".fst")) {
			this.builder.openFst(cf.getFrameCacheLocation(), cf.getFrameName());
		} else if (filePath.endsWith(".rda")) {
			this.builder.openRda(cf.getFrameCacheLocation());
		} else {
			throw new SemossPixelException("Unknown R cache format");
		}
		this.openCacheMeta(cf, cipher);
	}

	@Override
	protected Boolean calculateIsUnqiueColumn(String columnName) {
		// for one column, these scripts are faster than the ones of the interpreter
		String tableName = getName();
		String[] cleanCols = new String[1];
		if (columnName.contains("__")) {
			cleanCols[0] = columnName.split("__")[1];
		} else {
			cleanCols[0] = columnName;
		}

		long start = System.currentTimeMillis();
		String rQuery = tableName + "[, " + RSyntaxHelper.createStringRColVec(cleanCols) + "]";
		int val1 = getNumRows(rQuery);
		long end = System.currentTimeMillis();
		logger.info("R duplicates query1 time = {}ms", end - start);

		start = System.currentTimeMillis();
		String distinctQuery = "unique(" + tableName + "[, " + RSyntaxHelper.createStringRColVec(cleanCols) + "])";
		int val2 = getNumRows(distinctQuery);
		end = System.currentTimeMillis();
		logger.info("R duplicates query2 time = {}ms", end - start);

		boolean isUnique = (long) val1 == (long) val2;
		return isUnique;
	}

	/**
	 * Adds the column {@code PRIM_KEY_PLACEHOLDER} with the number of each row.
	 */
	public void generateRowIdWithName() {
		this.builder.genRowId(getName(), "PRIM_KEY_PLACEHOLDER");
	}

	@Override
	public void close() {
		super.close();
		this.builder.dropTable();
		if (!this.originalName.equals(this.frameName)) {
			this.builder.setTableName(this.originalName);
			this.builder.dropTable();
		}
		closeConnection();
	}

	/**
	 * Does nothing. All R frames share one connection, so a single frame does not
	 * close it.
	 */
	public void closeConnection() {
		// the connection stays open for the other frames
	}

	/**
	 * Reads the columns and types from R again and makes new metadata from them.
	 * The sources and the additional types of the columns are kept.
	 */
	public void recreateMeta() {
		String[] colNames = this.builder.getColumnNames();
		String[] colTypes = this.builder.getColumnTypes();
		HeadersException headerChecker = HeadersException.getInstance();
		colNames = headerChecker.getCleanHeaders(colNames);
		this.builder.evalR("colnames(" + getName() + ") <- " + RSyntaxHelper.createStringRColVec(colNames));

		// keep what R does not know about the columns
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

	@Override
	public DataFrameTypeEnum getFrameType() {
		return DataFrameTypeEnum.R;
	}

	/**
	 * Runs SQL on the frame, or runs other text as R commands, one for each line.
	 *
	 * @param sql the SQL or the commands
	 * @return a map with the columns, their types and the data
	 */
	@Override
	public Object querySQL(String sql) {
		Map<String, Object> retMap = new HashMap<>();
		if (sql.trim().toUpperCase().startsWith("SELECT")) {

			String tempFrameName = Utility.getRandomString(5);
			String makeNewFrame = tempFrameName + " <- as.data.table(sqldf(" + RSyntaxHelper.quote(sql) + "));";
			String deleteAll = "rm(" + tempFrameName + ")";

			this.builder.getRJavaTranslator().executeEmptyR("library(sqldf);");
			this.builder.getRJavaTranslator().executeEmptyR(makeNewFrame);

			String[] columns = getColumnNames(tempFrameName);
			String[] types = getColumnTypes(tempFrameName);

			List<Object[]> retObject = getBulkDataRow(tempFrameName, columns);
			this.builder.getRJavaTranslator().executeEmptyR(deleteAll);
			Object[] convertedTypeArray = new Object[columns.length];
			Map<String, Class<?>> rJMap = getRJMap();
			for (int columnIndex = 0; columnIndex < columns.length; columnIndex++) {
				// a column of another type is given as text
				convertedTypeArray[columnIndex] = rJMap.getOrDefault(types[columnIndex], java.lang.String.class);
			}

			retMap.put("columns", columns);
			retMap.put("types", convertedTypeArray);
			retMap.put("dataArray", retObject);

		} else {
			String[] commands = sql.split("\\R");
			String[] columns = new String[] { "Command", "Output" };
			Object[] types = new Object[] { java.lang.String.class, java.lang.String.class };

			List<List<Object>> data = new ArrayList<List<Object>>();

			for (int commandIndex = 0; commandIndex < commands.length; commandIndex++) {
				List<Object> row = new ArrayList<Object>();
				String thisCommand = commands[commandIndex];
				Object output = this.builder.getRJavaTranslator().runRAndReturnOutput(thisCommand);

				row.add(thisCommand);
				row.add(output);
				data.add(row);
			}

			retMap.put("data", data);
			retMap.put("types", types);
			retMap.put("columns", columns);
		}

		return retMap;
	}

	/**
	 * Runs SQL on the frame and writes the rows to a CSV file, or runs other text
	 * as R commands and writes the output of each one.
	 *
	 * @param sql the SQL or the commands
	 * @return the file
	 */
	@Override
	public Object queryCSV(String sql) {
		if (sql.toUpperCase().startsWith("SELECT")) {
			return writeQuery(sql, "library(sqldf);", "write.csv");
		}
		return writeCommandOutput(sql);
	}

	/**
	 * Runs SQL on the frame and writes the rows to a file as JSON, or runs other
	 * text as R commands and writes the output of each one.
	 *
	 * @param sql the SQL or the commands
	 * @return the file
	 */
	@Override
	public Object queryJSON(String sql) {
		if (sql.toUpperCase().startsWith("SELECT")) {
			return writeQuery(sql, "library(sqldf);library(jsonlite);", "write_json");
		}
		return writeCommandOutput(sql);
	}

	/**
	 * Runs SQL on the frame and lets R write the rows to a file in the insight
	 * cache.
	 *
	 * @param sql       the SQL
	 * @param libraries the script that loads the packages
	 * @param function  the function of R that writes the file
	 * @return the file
	 */
	private File writeQuery(String sql, String libraries, String function) {
		File file = new File(Utility.getInsightCacheDir(), Utility.getRandomString(5) + ".csv");
		String script = function + "(sqldf(" + RSyntaxHelper.quote(sql) + "), "
				+ RSyntaxHelper.quotePath(file.getAbsolutePath()) + ")";

		this.builder.getRJavaTranslator().executeEmptyR(libraries);
		this.builder.getRJavaTranslator().executeEmptyR(script);
		return file;
	}

	/**
	 * Runs each line of a text as an R command and writes the commands with their
	 * output to a file in the insight cache.
	 *
	 * @param commands the commands
	 * @return the file
	 */
	private File writeCommandOutput(String commands) {
		File file = new File(Utility.getInsightCacheDir(), Utility.getRandomString(5) + ".csv");
		try (PrintWriter writer = new PrintWriter(new FileWriter(file))) {
			writer.println("Command, Output");
			for (String command : commands.split("\\R")) {
				writer.print(command);
				writer.print(", ");
				writer.println(this.builder.getRJavaTranslator().runRAndReturnOutput(command));
			}
		} catch (IOException e) {
			classLogger.error("Failed to write the output of the R commands to {}", file, e);
		}
		return file;
	}

	/**
	 * Gets the Java classes of the types in R.
	 *
	 * @return the Java class by the name of the type in R
	 */
	private Map<String, Class<?>> getRJMap() {
		if (this.rJMap == null) {
			rJMap = new HashMap<>();
			rJMap.put("integer", java.lang.Integer.class);
			rJMap.put("character", java.lang.String.class);
			rJMap.put("numeric", java.lang.Double.class);
			rJMap.put("logical", java.lang.Boolean.class);
			rJMap.put("factor", java.lang.String.class);
		}
		return rJMap;
	}

	/**
	 * Creates a table in R with the rows that the filters of this frame keep.
	 *
	 * @return the variable of the table
	 */
	@Override
	public String createVarFrame() {
		RInterpreter interp = new RInterpreter();
		SelectQueryStruct qs = getMetaData().getFlatTableQs(true);
		qs.setExplicitFilters(this.grf.copy());
		qs = QSAliasToPhysicalConverter.getPhysicalQs(qs, this.metaData);
		interp.setQueryStruct(qs);
		interp.setDataTableName(this.getName());
		interp.setColDataTypes(this.metaData.getHeaderToTypeMap());
		interp.setLogger(this.logger);
		// the values of a subquery are read from the frame and go into a filter
		interp.setRDataTable(this);

		String query = interp.composeQuery();
		String newFrame = Utility.getRandomString(6);
		String command = newFrame + " = " + query;
		builder.getRJavaTranslator().executeEmptyR(command);
		return newFrame;
	}

	@Override
	@Deprecated
	public void addRow(Object[] cleanCells, String[] headers) {
		// rows cannot be added one at a time
	}
}
