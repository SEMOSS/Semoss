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
package prerna.engine.impl.r;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Vector;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.fasterxml.jackson.databind.ObjectMapper;

import prerna.algorithm.api.SemossDataType;
import prerna.ds.r.RDataTable;
import prerna.ds.r.RIterator;
import prerna.ds.util.flatfile.CsvFileIterator;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.SmssFile;
import prerna.engine.impl.SmssUtilities;
import prerna.om.Insight;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.interpreters.RInterpreter;
import prerna.query.querystruct.CsvQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.rdf.engine.wrappers.RawRSelectWrapper;
import prerna.reactor.frame.r.util.AbstractRJavaTranslator;
import prerna.reactor.frame.r.util.RJavaTranslatorFactory;
import prerna.reactor.imports.RImporter;
import prerna.util.CSVToOwlMaker;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * A database over one CSV file. Opening the engine loads the file into an R
 * data table, and every query is an R script that reads this table.
 * <p>
 * The data changes when the file is replaced and {@link #reloadFile()} is
 * called, not with a query.
 */
public class RNativeEngine extends AbstractDatabaseEngine {

	private static final Logger classLogger = LogManager.getLogger(RNativeEngine.class.getName());

	private File file = null;
	private String fileLocation = null;
	private Map<String, String> columnToType = null;
	private Map<String, String> additionalDataType = null;
	private Map<String, String> newHeaders = null;
	/** The type of each column of the R data table, by the name of the column. */
	private Map<String, SemossDataType> columnTypes = null;

	/** The name of the R data table. */
	private String dtName;
	private Insight in;
	private AbstractRJavaTranslator rJavaTranslator;
	private RDataTable dt;

	/**
	 * Finds the data file and its table, and loads the file into an R data table.
	 * The settings can hold the types and the new names of the columns. Types that
	 * are not in the settings come from the OWL.
	 */
	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);

		this.file = SmssUtilities.getDataFile(this.smssProp);
		this.fileLocation = this.file.getAbsolutePath().replace('\\', '/');

		List<String> concepts = this.getConcepts();
		// the data is one file, so an OWL with more than two concepts is refused
		if (concepts.size() > 2) {
			throw new IllegalArgumentException("Cannot support more than 1 table in R Native Engine");
		}

		String tableUri = concepts.get(0);
		this.dtName = Utility.getInstanceName(tableUri);

		List<String> propertyUris = this.getPropertyUris4PhysicalUri(tableUri);
		String[] propertyUriArr = propertyUris.toArray(new String[propertyUris.size()]);
		// the settings hold the types as JSON, by column. Without this setting, the
		// types come from the OWL
		String typeMapStr = this.smssProp.getProperty(Constants.SMSS_DATA_TYPES);
		if (typeMapStr != null && !typeMapStr.trim().isEmpty()) {
			try {
				this.columnToType = new ObjectMapper().readValue(typeMapStr, Map.class);
			} catch (IOException e) {
				classLogger.error("Failed to parse the data types of R engine {}",
						SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			}
		} else {
			this.columnToType = this.getDataTypes(propertyUriArr);
		}

		String addTypeStr = this.smssProp.getProperty(Constants.ADDITIONAL_DATA_TYPES);
		if (addTypeStr != null && !addTypeStr.trim().isEmpty()) {
			try {
				this.additionalDataType = new ObjectMapper().readValue(addTypeStr, Map.class);
			} catch (IOException e) {
				classLogger.error("Failed to parse the additional data types of R engine {}",
						SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			}
		} else {
			this.additionalDataType = this.getAdtlDataTypes(propertyUriArr);
		}

		String newHeadersStr = this.smssProp.getProperty(Constants.NEW_HEADERS);
		if (newHeadersStr != null && !newHeadersStr.trim().isEmpty()) {
			try {
				this.newHeaders = new ObjectMapper().readValue(newHeadersStr, Map.class);
			} catch (IOException e) {
				classLogger.error("Failed to parse the new headers of R engine {}",
						SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			}
		}

		// an insight of its own gives this engine its own R environment, so its
		// variables do not mix with the ones of a user's insight
		this.in = new Insight();
		this.rJavaTranslator = RJavaTranslatorFactory.getRJavaTranslator(this.in, classLogger);

		CsvQueryStruct cqs = new CsvQueryStruct();
		cqs.setFilePath(this.fileLocation);
		cqs.setColumnTypes(this.columnToType);
		cqs.setAdditionalTypes(this.additionalDataType);
		cqs.setNewHeaderNames(this.newHeaders);
		try (CsvFileIterator iterator = new CsvFileIterator(cqs)) {
			this.dt = new RDataTable(rJavaTranslator, this.dtName);
			RImporter importer = new RImporter(dt, cqs, iterator);
			importer.insertData();
		}

		// store the data types
		this.columnTypes = this.dt.getMetaData().getHeaderToTypeMap();
	}

	/**
	 * Fills the OWL with one table that has a column for each header of a CSV file.
	 * Unlike the method without an engine id, it adds no column for a unique row
	 * id. When the path of the OWL is the text REMAKE, the name of the new OWL file
	 * is also saved in the SMSS file.
	 *
	 * @param engineId    the id of this engine, which is not used
	 * @param dataFile    the path of the CSV file
	 * @param owlFile     the path of the OWL file, or the text REMAKE
	 * @param owlFileName the name of the OWL file to save in the SMSS file
	 * @return the value that was passed in as {@code owlFile}
	 * @throws Exception if the CSV file cannot be read or its columns cannot be
	 *                   added to the OWL
	 */
	protected String generateOwlFromFlatFile(String engineId, String dataFile, String owlFile, String owlFileName)
			throws Exception {
		CSVToOwlMaker maker = new CSVToOwlMaker();
		maker.makeFlatOwl(getOWLEngineFactory().getWriteOWL(), dataFile, owlFile, getDatabaseType(), false);
		if (owlFile.equals("REMAKE")) {
			try {
				SmssFile.update(Path.of(this.smssFilePath), Constants.OWL, owlFileName);
			} catch (IOException e) {
				classLogger.error("Failed to save the OWL file name in the smss of R engine {}",
						SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			}
		}
		return owlFile;
	}

	/**
	 * Does nothing. The data of this engine is not changed with a query.
	 */
	@Override
	public void insertData(String query) {
		// there is no insert data on R not with queries
	}

	/**
	 * Returns the database type of an R engine.
	 */
	@Override
	public DATABASE_TYPE getDatabaseType() {
		return IDatabaseEngine.DATABASE_TYPE.R;
	}

	/**
	 * Creates a wrapper that reads every row and column of an R query.
	 */
	@Override
	public IRawSelectWrapper createRawSelectWrapper() {
		return new RawRSelectWrapper();
	}

	/**
	 * Creates a wrapper that reads an R query with the limit, offset and column
	 * names of its query structure.
	 */
	@Override
	public IRawSelectWrapper createRawSelectWrapper(SelectQueryStruct qs) {
		// the wrapper applies the limit and offset, which are not part of the R query
		return new RawRSelectWrapper(qs);
	}

	/**
	 * Returns null. This engine does not list the values of a type.
	 */
	@Override
	public Vector<Object> getEntityOfType(String type) {
		return null;
	}

	/**
	 * Runs an R query on the data table of this engine. The result is a
	 * {@link RIterator} over the rows.
	 */
	@Override
	public Object execQuery(String query) {
		RIterator exec = new RIterator(this.dt.getBuilder(), query);
		return exec;
	}

	/**
	 * Returns true. The data is loaded into R when the engine opens, so there is no
	 * connection to check.
	 */
	@Override
	public boolean isConnected() {
		return true;
	}

	/**
	 * Removes the data table from R and closes the OWL.
	 */
	@Override
	public void close() throws IOException {
		this.dt.close();
		super.close();
	}

	/**
	 * Does nothing. The data of this engine is not changed with a query.
	 */
	@Override
	public void removeData(String query) {
		// not implemented for R
	}

	/**
	 * Does nothing. This engine has no transactions.
	 */
	@Override
	public void commit() {
		// not implemented for R
	}

	/**
	 * Creates an interpreter that turns a query structure into an R query on the
	 * data table of this engine.
	 */
	@Override
	public IQueryInterpreter getQueryInterpreter() {
		RInterpreter retInterp = new RInterpreter();
		retInterp.setDataTableName(this.dtName);
		retInterp.setColDataTypes(this.columnTypes);
		return retInterp;
	}

	/**
	 * Loads the data file again into the same R data table, for example after the
	 * file was replaced. The OWL and the types of the columns are not read again,
	 * so the new file needs the same columns.
	 *
	 * @throws IOException if the file cannot be closed
	 */
	public void reloadFile() throws IOException {
		CsvQueryStruct cqs = new CsvQueryStruct();
		cqs.setFilePath(this.fileLocation);
		cqs.setColumnTypes(this.columnToType);
		cqs.setAdditionalTypes(this.additionalDataType);
		cqs.setNewHeaderNames(this.newHeaders);
		try (CsvFileIterator iterator = new CsvFileIterator(cqs)) {
			// the importer assigns the file to the variable of this table again, which
			// replaces all of its rows
			RImporter importer = new RImporter(this.dt, cqs, iterator);
			importer.insertData();
		}
	}

	/**
	 * Runs an R script in the environment of this engine and stores its result in a
	 * variable of another R environment. This moves rows from the engine to a frame
	 * inside R, without reading them into Java.
	 *
	 * @param otherTranslator the translator of the environment that gets the result
	 * @param assignVar       the name of the variable in that environment
	 * @param rScript         the script that makes the result
	 */
	public void directLoad(AbstractRJavaTranslator otherTranslator, String assignVar, String rScript) {
		AbstractRJavaTranslator.loadDataBetweenEnv(otherTranslator, assignVar, this.rJavaTranslator, rScript);
	}

	/**
	 * Returns false. The file is read once into R and is not kept open.
	 */
	@Override
	public boolean holdsFileLocks() {
		return false;
	}

}
