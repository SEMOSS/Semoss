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
package prerna.engine.impl;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.Vector;

import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.vocabulary.OWL;
import org.eclipse.rdf4j.model.vocabulary.RDFS;

import prerna.auth.external.ExternalDatabaseMetadataHelper;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.owl.OWLEngineFactory;
import prerna.engine.impl.rdf.RDFFileRDF4JEngine;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.interpreters.SparqlInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.CSVToOwlMaker;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.SystemDefaultEngines;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

/**
 * The base class of the database engines. It reads the settings that all
 * databases share and loads the OWL, an RDF file that describes the tables,
 * columns and relationships of the database.
 * <p>
 * Every question about that metadata is answered from the OWL here. Each
 * subclass connects to its own kind of database and runs the queries on it.
 */
public abstract class AbstractDatabaseEngine extends AbstractEngine implements IDatabaseEngine {

	/** The setting that says whether the database is made from a data file. */
	public static final String USE_FILE = "USE_FILE";
	/** The setting with the path of the data file. */
	public static final String DATA_FILE = "DATA_FILE";
	/**
	 * The name of the file with the positions of the tables in the metamodel view.
	 */
	public static final String OWL_POSITION_FILENAME = "positions.json";

	private static final Logger classLogger = LogManager.getLogger(AbstractDatabaseEngine.class);

	private static final String SEMOSS_URI = "http://semoss.org/ontologies/";
	private static final String CONTAINS_BASE_URI = SEMOSS_URI + Constants.DEFAULT_RELATION_CLASS + "/Contains";
	private static final String GET_BASE_URI_FROM_OWL = "SELECT DISTINCT ?entity WHERE { { <SEMOSS:ENGINE_METADATA> <CONTAINS:BASE_URI> ?entity } } LIMIT 1";

	/**
	 * The settings in the engine's own properties file, or null without such a
	 * file.
	 */
	protected Properties generalEngineProp = null;
	protected Properties ontoProp = null;

	/** Creates the engines that read and write the OWL. */
	private OWLEngineFactory owlEnginefactory = null;
	/** The RDF engine that holds the statements of the OWL. */
	protected RDFFileRDF4JEngine baseDataEngine;
	/** The path of the OWL file. */
	private String owlFileLocation;
	/**
	 * The start of the URI that the nodes share, read from the OWL on first use.
	 */
	private String baseUri;

	/** Every value in the OWL, as both the key and the value. */
	private Hashtable<String, String> baseDataHash;

	/**
	 * The time zone of the dates in the database, or null when it is not known.
	 */
	protected ZoneId databaseZoneId;

	/**
	 * Reads the settings that all databases share and loads the OWL. A database
	 * that is marked as basic only gets its time zone, because it has no OWL.
	 * <p>
	 * The OWL setting decides which file is loaded. A new empty file is made when
	 * there is no setting or the file does not exist. The value REMAKE builds the
	 * OWL from the data file of the database.
	 */
	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);
		// the field holds the SMSS value of KEEP_INPUT_OUTPUT, which a database does
		// not follow (see keepInputOutput)
		if (!this.keepInputOutput && keepInputOutput()) {
			classLogger.warn(
					"Database {} sets KEEP_INPUT_OUTPUT to false, which only models and vector databases "
							+ "follow. Its calls keep their SQL in the audit logs.",
					SmssUtilities.getUniqueName(this.engineName, this.engineId));
		}
		// basic would be an insights database for example
		if (this.isBasic) {
			// still try to set the db zone id...
			setDatabaseZoneId();
			// if this is a basic database, we dont care about the OWL or any other SMSS
			// values
			return;
		}

		// try to set the db zone id if defined
		setDatabaseZoneId();

		// load the rdf owl db
		String owlFile = null;
		String owlPropStr = this.smssProp.getProperty(Constants.OWL);
		if (owlPropStr == null || (owlPropStr = owlPropStr.trim()).isEmpty()) {
			// make a new empty owl
			owlFile = UploadUtilities.generateOwlFile(getCatalogType(), this.engineId, this.engineName)
					.getAbsolutePath();
			setOwlFilePath(owlFile);
		} else if (owlPropStr.equalsIgnoreCase("REMAKE")) {
			classLogger.info("Attempting to create new OWL file");
			// the process of remake will start here
			// see if the usefile is there
			File dataF = SmssUtilities.getDataFile(this.smssProp);
			if (dataF != null && dataF.exists()) {
				owlFile = UploadUtilities.generateOwlFile(getCatalogType(), this.engineId, this.engineName)
						.getAbsolutePath();
				setOwlFilePath(owlFile);
				owlFile = generateOwlFromFlatFile(dataF.getAbsolutePath(), owlFile, FilenameUtils.getName(owlFile));
			}
		} else {
			// if its not one of these special values
			// then lets grab the owlFile
			File owlF = SmssUtilities.getOwlFile(this.smssFilePath, this.smssProp);
			if (owlF == null) {
				// make a new empty owl
				owlFile = UploadUtilities.generateOwlFile(getCatalogType(), this.engineId, this.engineName)
						.getAbsolutePath();
				setOwlFilePath(owlFile);
			} else if (!owlF.exists() || !owlF.isFile()) {
				// load default OWL based on file location
				owlFile = UploadUtilities.generateEmptyRDFXMLFile(owlF.getAbsolutePath()).getAbsolutePath();
				setOwlFilePath(owlFile);
			} else {
				owlFile = owlF.getAbsolutePath();
				// it exists, just set it
				classLogger.info("Loading OWL: {}", Utility.cleanLogString(owlFile));
				setOwlFilePath(owlFile);
			}
		}

		// this section is if we are getting the metadata on load from an external
		// service
		boolean externalDatabaseMetadata = Boolean
				.parseBoolean(Utility.getDIHelperProperty(Constants.EXTERNAL_DATABASE_MANAGEMENT_ENABLED) + "");
		if (externalDatabaseMetadata && !SystemDefaultEngines.getDatabasesWithGeneratedOwl().contains(this.engineId)) {
			try {
				// store in the OWL
				// so that the local master can pick up the OWL
				if (owlPropStr == null || (owlPropStr = owlPropStr.trim()).isEmpty()) {
					SmssFile.update(Path.of(this.smssFilePath), Constants.OWL, new File(owlFile).getName());
				}
				ExternalDatabaseMetadataHelper.parseJsonToOwl(this);
			} catch (Exception e) {
				classLogger.error("Failed to load the external metadata into the OWL for engine {}",
						SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			}
		}

		// load properties object for db
		File engineProps = SmssUtilities.getEngineProperties(this.smssProp);
		if (engineProps != null) {
			this.generalEngineProp = Utility.loadProperties(engineProps.getAbsolutePath());
		}
	}

	/**
	 * Sets the time zone of the database from the settings. The time zone stays
	 * unset when the setting is missing or is not a valid zone, and the reason is
	 * logged.
	 */
	protected void setDatabaseZoneId() {
		String dbZoneIdStr = this.smssProp.getProperty(Constants.DATABASE_ZONEID);
		if (dbZoneIdStr != null && !(dbZoneIdStr = dbZoneIdStr.trim()).isEmpty()) {
			try {
				this.databaseZoneId = ZoneId.of(dbZoneIdStr);
			} catch (Exception e) {
				classLogger.error("Failed to parse the database zone id {} for engine {}",
						Utility.cleanLogString(dbZoneIdStr),
						SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			}
		} else {
			classLogger.warn("Please consider adding a default database zone id for engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId));
		}
	}

	/**
	 * Fills the OWL with one table that has a column for each header of a CSV file
	 * and a column for a unique row id. When the path of the OWL is the text
	 * REMAKE, the name of the new OWL file is also saved in the SMSS file.
	 *
	 * @param dataFile    the path of the CSV file
	 * @param owlFile     the path of the OWL file, or the text REMAKE
	 * @param owlFileName the name of the OWL file to save in the SMSS file
	 * @return the value that was passed in as {@code owlFile}
	 * @throws Exception if the CSV file cannot be read or its columns cannot be
	 *                   added to the OWL
	 */
	protected String generateOwlFromFlatFile(String dataFile, String owlFile, String owlFileName) throws Exception {
		CSVToOwlMaker maker = new CSVToOwlMaker();
		maker.makeFlatOwl(getOWLEngineFactory().getWriteOWL(), dataFile, owlFile, getDatabaseType(), true);
		if (owlFile.equals("REMAKE")) {
			try {
				SmssFile.update(Path.of(this.smssFilePath), Constants.OWL, owlFileName);
			} catch (IOException e) {
				classLogger.error("Failed to save the OWL file name {} in the SMSS file for engine {}",
						Utility.cleanLogString(owlFileName),
						SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			}
		}
		return owlFile;
	}

	/**
	 * Closes the engine that holds the OWL. A subclass with a connection to its
	 * data overrides this to close that too.
	 */
	@Override
	public void close() throws IOException {
		if (this.baseDataEngine != null) {
			classLogger.debug("Closing the owl engine");
			this.baseDataEngine.close();
		}
	}

	/**
	 * Looks for a setting in the engine's own properties file, then in the ontology
	 * properties, then in the SMSS file. Returns null when none of them has it.
	 */
	@Override
	public String getProperty(String key) {
		String retProp = null;

//		classLogger.debug("Property is " + Utility.cleanLogString(key) + "]");
		if (generalEngineProp != null && generalEngineProp.containsKey(key)) {
			retProp = generalEngineProp.getProperty(key);
		}
		if (retProp == null && ontoProp != null && ontoProp.containsKey(key)) {
			retProp = ontoProp.getProperty(key);
		}
		if (retProp == null && smssProp != null && smssProp.containsKey(key)) {
			retProp = smssProp.getProperty(key);
		}
		return retProp;
	}

	/**
	 * Returns false. A subclass that holds a connection to its data overrides this.
	 */
	@Override
	public boolean isConnected() {
		return false;
	}

	/**
	 * Adds a setting to the ones in memory. The SMSS file is not changed.
	 *
	 * @param name  the name of the setting
	 * @param value the value of the setting
	 */
	@Override
	public void addProperty(String name, String value) {
		smssProp.put(name, value);
	}

	/**
	 * Gets the RDF engine that holds the OWL.
	 *
	 * @return the engine, or null when no OWL is loaded
	 */
	@Override
	public RDFFileRDF4JEngine getBaseDataEngine() {
		return this.baseDataEngine;
	}

	/**
	 * Gets the factory of the engines that read and write the OWL. Returns null
	 * when no OWL is loaded.
	 */
	@Override
	public OWLEngineFactory getOWLEngineFactory() {
		return this.owlEnginefactory;
	}

	/**
	 * Sets the RDF engine that holds the OWL, and creates the factory that reads
	 * and writes through it. An OWL engine without an id gets one that is made from
	 * the id of this database.
	 */
	@Override
	public void setBaseDataEngine(RDFFileRDF4JEngine baseDataEngine) {
		this.baseDataEngine = baseDataEngine;
		if (this.baseDataEngine.getEngineId() == null) {
			this.baseDataEngine.setEngineId(this.engineId + "_" + Constants.OWL_ENGINE_SUFFIX);
		}
		this.owlEnginefactory = new OWLEngineFactory(this.baseDataEngine, getDatabaseType(), this.engineId,
				this.engineName);
	}

	/**
	 * Sets the values that the OWL holds.
	 *
	 * @param h every value in the OWL, as both the key and the value
	 */
	public void setBaseHash(Hashtable h) {
		classLogger.debug("{} Set the Base Data Hash ", this.engineId);
		this.baseDataHash = h;
	}

	/**
	 * Gets the values that the OWL holds.
	 *
	 * @return every value in the OWL, as both the key and the value, or null when
	 *         no OWL was loaded
	 */
	public Hashtable getBaseHash() {
		return this.baseDataHash;
	}

	/**
	 * Loads the OWL file into a new RDF engine, which then answers all questions
	 * about the metadata. The RDF engine that was in use is closed first.
	 * <p>
	 * Without a path, the default OWL file in the assets folder of the database is
	 * used. The path also becomes the OWL setting in memory. A failure to load the
	 * file is logged and not thrown.
	 */
	public void createBaseRelationEngine() {
		// if we have an existing one, close it
		if (this.baseDataEngine != null) {
			try {
				this.baseDataEngine.close();
			} catch (IOException e) {
				classLogger.error("Failed to close the existing OWL engine for engine {}",
						SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			}
		}

		// new base data engine being made
		RDFFileRDF4JEngine baseRelEngine = new RDFFileRDF4JEngine();
		// this engine has no settings of its own, so it is marked as basic and gets the
		// path of its file directly
		baseRelEngine.setBasic(true);
		baseRelEngine.setEngineId(this.engineId + "_" + Constants.OWL_ENGINE_SUFFIX);
		Hashtable<String, String> baseHash = new Hashtable<>();
		// without a path, use the default file name in the assets folder of the
		// database
		if (this.owlFileLocation == null) {
			this.owlFileLocation = EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.DATABASE,
					getEngineId(), getEngineName()) + FILE_SEPARATOR + getEngineName() + "_OWL.OWL";
		}
		baseRelEngine.setFilePath(this.owlFileLocation);
		try {
			baseRelEngine.open(new Properties());
			if (this.smssProp != null) {
				addProperty(Constants.OWL, owlFileLocation);
			}
			try {
				baseHash.putAll(baseRelEngine.createBaseFilterHash());
			} catch (Exception e) {
				classLogger.error("Failed to build the base filter hash from the OWL file {} for engine {}",
						Utility.cleanLogString(this.owlFileLocation),
						SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			}
			setBaseHash(baseHash);
			baseRelEngine.commit();
			setBaseDataEngine(baseRelEngine);
		} catch (Exception e) {
			classLogger.error("Failed to load the OWL file {} for engine {}",
					Utility.cleanLogString(this.owlFileLocation),
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		}
	}

	/**
	 * Finds the concepts that have a relationship to the given concept, from the
	 * OWL. Only direct neighbors are found, whatever the distance is. Returns null
	 * when no OWL is loaded.
	 */
	@Override
	public Vector<String> getFromNeighbors(String nodeType, int neighborHood) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getFromNeighbors(nodeType, neighborHood);
	}

	/**
	 * Finds the concepts that the given concept has a relationship to, from the
	 * OWL. Only direct neighbors are found, whatever the distance is. Returns null
	 * when no OWL is loaded.
	 */
	@Override
	public Vector<String> getToNeighbors(String nodeType, int neighborHood) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getToNeighbors(nodeType, neighborHood);
	}

	/**
	 * Finds the concepts on both sides of the relationships of the given concept,
	 * from the OWL. Only direct neighbors are found, whatever the distance is.
	 * Returns null when no OWL is loaded.
	 */
	@Override
	public Vector<String> getNeighbors(String nodeType, int neighborHood) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getNeighbors(nodeType, neighborHood);
	}

	/**
	 * Sets the path of the OWL file and loads that file.
	 */
	@Override
	public void setOwlFilePath(String owl) {
		this.owlFileLocation = owl;
		createBaseRelationEngine();
		this.owlEnginefactory = new OWLEngineFactory(this.baseDataEngine, getDatabaseType(), this.engineId,
				this.engineName);
	}

	/**
	 * Gets the path of the OWL file.
	 */
	@Override
	public String getOwlFilePath() {
		return this.owlFileLocation;
	}

	/**
	 * Gets the whole OWL as RDF/XML text. Returns null when no OWL is loaded.
	 */
	@Override
	public String getOWLDefinition() {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getOWLDefinition();
	}

	/**
	 * Creates an interpreter that turns a query structure into SPARQL, the query
	 * language of RDF data. A database with another query language overrides this.
	 */
	@Override
	public IQueryInterpreter getQueryInterpreter() {
		return new SparqlInterpreter(this);
	}

	/**
	 * Commits the RDF engine that holds the OWL.
	 */
	@Override
	public void commitOWL() {
		classLogger.debug("Committing base data engine of {}", this.engineId);
		this.baseDataEngine.commit();
	}

	/**
	 * Gets the physical URI of every concept in the OWL. A concept is a table in a
	 * relational database and a type of node in a graph.
	 *
	 * @return the URIs, or null when no OWL is loaded
	 */
	public Vector<String> getConcepts() {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getConcepts();
	}

	/**
	 * Runs a select query on the RDF engine that holds the OWL, not on the data of
	 * this database.
	 */
	@Override
	public Object execOntoSelectQuery(String query) {
		classLogger.debug("Running select query on base data engine of {}", this.engineId);
		classLogger.debug("Query is {}", Utility.cleanLogString(query));
		return this.baseDataEngine.execQuery(query);
	}

	/**
	 * Maps an action to the name of the engine method that runs it.
	 *
	 * @param actionType the action
	 * @return the name of the method, or an empty text when the action has none
	 */
	public String getMethodName(IDatabaseEngine.ACTION_TYPE actionType) {
		String retString = "";
		// an engine that supports an action has a public method with this name, which
		// doAction finds by its name
		switch (actionType) {
		case ADD_STATEMENT: {
			retString = "addStatement";
			break;
		}
		case REMOVE_STATEMENT: {
			retString = "removeStatement";
			break;
		}
		case BULK_INSERT: {
			retString = "bulkInsertPreparedStatement";
			break;
		}
		case VERTEX_UPSERT: {
			retString = "upsertVertex";
			break;
		}
		case EDGE_UPSERT: {
			retString = "upsertEdge";
			break;
		}

		default: {

		}
		}
		return retString;
	}

	/**
	 * Runs the method of this engine that belongs to the action. The method is
	 * found by its name, and takes the arguments as one array. Returns null when
	 * this engine has no such method or the method fails, and the reason is logged.
	 */
	@Override
	public Object doAction(IDatabaseEngine.ACTION_TYPE actionType, Object[] args) {
		String methodName = this.getMethodName(actionType);

		// the array goes inside another array, so the method gets it as its one
		// argument and not as a list of separate arguments
		Object[] params = { args };
		java.lang.reflect.Method method = null;
		Object ret = null;
		try {
			method = this.getClass().getMethod(methodName, args.getClass());
			ret = method.invoke(this, params);
		} catch (SecurityException | NoSuchMethodException | IllegalArgumentException | IllegalAccessException
				| InvocationTargetException e) {
			classLogger.error("Failed to run the action {} through the method {} on engine {}", actionType, methodName,
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		}
		return ret;
	}

	/**
	 * Runs a query and collects the raw value in the first column of each row. The
	 * query runs on the data of this database when {@code isDbQuery} is true, and
	 * on the OWL when it is false.
	 */
	@Override
	public Vector<String> executeInsightQuery(String sparqlQuery, boolean isDbQuery) {
		IDatabaseEngine engine = this;
		if (!isDbQuery) {
			engine = this.baseDataEngine;
		}

		return Utility.getVectorOfReturn(sparqlQuery, engine, true);
	}

	/**
	 * Gets the start of the URI that the nodes of this database share. It is read
	 * from the OWL once and then kept. An OWL that does not define one gives the
	 * default URI of a concept. Returns null when the OWL cannot be read.
	 */
	@Override
	public String getNodeBaseUri() {
		if (baseUri == null) {
			try (IRawSelectWrapper wrap = WrapperManager.getInstance().getRawWrapper(this.baseDataEngine,
					GET_BASE_URI_FROM_OWL)) {
				if (wrap.hasNext()) {
					IHeadersDataRow data = wrap.next();
					baseUri = data.getRawValues()[0] + "";
					classLogger.info("Got base uri from owl {} for engine {} : {}",
							Utility.cleanLogString(this.baseUri), getEngineId(), getEngineName());
				}
				// the OWL does not define a base URI
				if (baseUri == null) {
					baseUri = Constants.CONCEPT_URI;
					classLogger.info("couldn't get base uri from owl... defaulting to {} for engine {} : {}", baseUri,
							getEngineId(), getEngineName());
				}
			} catch (Exception e) {
				classLogger.error("Failed to read the base URI from the OWL for engine {}",
						SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			}
		}

		return baseUri;
	}

	/**
	 * Gets the data type of a column or concept from the OWL. Returns null when the
	 * OWL has no type for it or no OWL is loaded.
	 */
	@Override
	public String getDataTypes(String uri) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getDataTypes(uri);
	}

	/**
	 * Gets the data type of each URI from the OWL, by URI. Without any URI, it gets
	 * the types of everything in the OWL. Returns null when no OWL is loaded.
	 */
	@Override
	public Map<String, String> getDataTypes(String... uris) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getDataTypes(uris);
	}

	/**
	 * Gets the additional data type of a column from the OWL, such as the format of
	 * its dates. Returns null when the OWL has none for it or no OWL is loaded.
	 */
	@Override
	public String getAdtlDataTypes(String uri) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getAdtlDataTypes(uri);
	}

	/**
	 * Gets the additional data type of each URI from the OWL, by URI. Without any
	 * URI, it gets the additional types of everything in the OWL. Returns null when
	 * no OWL is loaded.
	 */
	@Override
	public Map<String, String> getAdtlDataTypes(String... uris) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getAdtlDataTypes(uris);
	}

	/**
	 * Builds a query structure that selects the concepts and properties in the OWL,
	 * and joins the concepts by their relationships. Every join is an inner join. A
	 * failure to read the OWL is logged, and what was read before it is returned.
	 *
	 * @return the query structure
	 */
	public SelectQueryStruct getDatabaseQueryStruct() {
		SelectQueryStruct qs = new SelectQueryStruct();

		// query to get all the concepts and properties for selectors
		// the pattern for the properties is optional, so a concept without any is found
		// too
		String getSelectorsInformation = "SELECT DISTINCT ?conceptualConcept ?property WHERE { "
				+ "{?concept <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> }"
				+ "{?concept <http://semoss.org/ontologies/Relation/Conceptual> ?conceptualConcept }" + "OPTIONAL {"
				+ "{?property <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <" + CONTAINS_BASE_URI + "> } "
				+ "{?concept <" + OWL.DATATYPEPROPERTY.toString() + "> ?property } "
				+ "{?property <http://semoss.org/ontologies/Relation/Conceptual> ?conceptualProperty }" + "}" // END
																												// OPTIONAL
				+ "}"; // END WHERE

		// execute the query and loop through and add it into the QS
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine,
				getSelectorsInformation)) {
			// a concept that is in this set does not get a selector of its own again
			Set<String> conceptSet = new HashSet<String>();
			while (wrapper.hasNext()) {
				IHeadersDataRow hrow = wrapper.next();
				Object[] row = hrow.getValues();
				Object[] raw = hrow.getRawValues();
				// the OWL also lists the base type of all concepts, which is not a table
				if (raw[0].toString().equals("http://semoss.org/ontologies/Concept")) {
					continue;
				}

				String concept = row[0].toString();
				if (!conceptSet.contains(concept)) {
					qs.addSelector(new QueryColumnSelector(concept));
				}

				// a property URI ends in the name of the property and then the name of its
				// concept, so the property is the second to last part. A selector joins the two
				// as CONCEPT__PROPERTY
				Object property = raw[1];
				if (property != null && !property.toString().isEmpty()) {
					qs.addSelector(new QueryColumnSelector(concept + "__" + Utility.getClassName(property.toString())));
				}
			}
			// no need to keep this anymore
			conceptSet.clear();
			conceptSet = null;
		} catch (Exception e) {
			classLogger.error("Failed to read the concepts and properties from the OWL for engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		}

		// query to get all the relationships
		String getRelationshipsInformation = "SELECT DISTINCT ?fromConceptualConcept ?toConceptualConcept WHERE { "
				+ "{?fromConcept <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept>} "
				+ "{?toConcept <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept>} "
				+ "{?rel <" + RDFS.SUBPROPERTYOF.toString() + "> <http://semoss.org/ontologies/Relation>} "
				+ "{?fromConcept ?rel ?toConcept} "
				+ "{?fromConcept <http://semoss.org/ontologies/Relation/Conceptual> ?fromConceptualConcept }"
				+ "{?toConcept <http://semoss.org/ontologies/Relation/Conceptual> ?toConceptualConcept }" + "}"; // END
																													// WHERE

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine,
				getRelationshipsInformation)) {
			while (wrapper.hasNext()) {
				IHeadersDataRow hrow = wrapper.next();
				Object[] row = hrow.getValues();
				String fromConcept = row[0].toString();
				String toConcept = row[1].toString();
				qs.addRelation(fromConcept, toConcept, "inner.join");
			}

		} catch (Exception e) {
			classLogger.error("Failed to read the relationships from the OWL for engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		}

		return qs;
	}

	/**
	 * Gets the concepts and relationships of the OWL in the form that the metamodel
	 * view draws: the concepts under the key {@code nodes} and the relationships
	 * under the key {@code edges}. Returns null when no OWL is loaded.
	 */
	@Override
	public Map<String, Object[]> getMetamodel() {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getMetamodel();
	}

	/**
	 * Gets the file that holds the positions of the tables in the metamodel view.
	 * The file is next to the OWL file, and it may not exist.
	 */
	@Override
	public File getOwlPositionFile() {
		String owlFileLocation = getOwlFilePath();
		// put in same location
		File owlF = new File(owlFileLocation);
		String baseFolder = owlF.getParent();
		String positionJson = baseFolder + FILE_SEPARATOR + AbstractDatabaseEngine.OWL_POSITION_FILENAME;
		File positionFile = new File(positionJson);
		return positionFile;
	}

	/**
	 * Gets the pixel name of every concept in the OWL, which is the name that a
	 * pixel query uses for it. Returns null when no OWL is loaded.
	 */
	@Override
	public List<String> getPixelConcepts() {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getPixelConcepts();
	}

	/**
	 * Gets the selectors of a concept in the form CONCEPT__PROPERTY from the OWL.
	 * The concept is in the list too, unless the OWL says that it has no data of
	 * its own. Returns null when no OWL is loaded.
	 */
	@Override
	public List<String> getPixelSelectors(String conceptPixelName) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getPixelSelectors(conceptPixelName);
	}

	/**
	 * Gets the selectors of the properties of a concept in the form
	 * CONCEPT__PROPERTY from the OWL. The concept is not in the list. Returns null
	 * when no OWL is loaded.
	 */
	@Override
	public List<String> getPropertyPixelSelectors(String conceptPixelName) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getPropertyPixelSelectors(conceptPixelName);
	}

	/**
	 * Gets the physical URI of every concept in the OWL. Returns null when no OWL
	 * is loaded.
	 */
	@Override
	public List<String> getPhysicalConcepts() {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getPhysicalConcepts();
	}

	/**
	 * Gets the relationships in the OWL. Each array has the URI of the first
	 * concept, the URI of the second concept and the URI of the relationship, in
	 * that order. Returns null when no OWL is loaded.
	 */
	@Override
	public List<String[]> getPhysicalRelationships() {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getPhysicalRelationships();
	}

	/**
	 * Gets the physical URIs of the properties of a concept from the OWL. Returns
	 * null when no OWL is loaded.
	 */
	@Override
	public List<String> getPropertyUris4PhysicalUri(String physicalUri) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getPropertyUris4PhysicalUri(physicalUri);
	}

	/**
	 * Finds the physical URI of a concept or property from its selector, in the
	 * form CONCEPT or CONCEPT__PROPERTY. Returns null when the OWL does not have it
	 * or no OWL is loaded.
	 */
	@Override
	public String getPhysicalUriFromPixelSelector(String pixelSelector) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getPhysicalUriFromPixelSelector(pixelSelector);
	}

	/**
	 * Finds the pixel URI of a concept or property from its physical URI. The first
	 * match is used when the OWL has several. Returns null when the OWL does not
	 * have it or no OWL is loaded.
	 */
	@Override
	@Deprecated
	public String getPixelUriFromPhysicalUri(String physicalUri) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getPixelUriFromPhysicalUri(physicalUri);
	}

	/**
	 * Finds the pixel URI of a concept from its physical URI. Returns null when the
	 * OWL does not have it or no OWL is loaded.
	 */
	@Override
	public String getConceptPixelUriFromPhysicalUri(String conceptPhysicalUri) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getConceptPixelUriFromPhysicalUri(conceptPhysicalUri);
	}

	/**
	 * Finds the pixel URI of a property from its physical URI. Several concepts can
	 * share the URI of a property, so the concept is needed to pick the right one.
	 * Returns null when the OWL does not have it or no OWL is loaded.
	 */
	@Override
	public String getPropertyPixelUriFromPhysicalUri(String conceptPhysicalUri, String propertyPhysicalUri) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getPropertyPixelUriFromPhysicalUri(conceptPhysicalUri,
				propertyPhysicalUri);
	}

	/**
	 * Finds the selector of a physical URI, which is CONCEPT for a concept and
	 * CONCEPT__PROPERTY for a property. Returns null when the OWL does not have it
	 * or no OWL is loaded.
	 */
	@Override
	public String getPixelSelectorFromPhysicalUri(String physicalUri) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getPixelSelectorFromPhysicalUri(physicalUri);
	}

	/**
	 * Gets the conceptual name of a concept or property from the OWL. Returns null
	 * when the OWL has none for it or no OWL is loaded.
	 */
	@Override
	public String getConceptualName(String physicalUri) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getConceptualName(physicalUri);
	}

	/**
	 * Gets the logical names of a concept or property from the OWL, which are the
	 * other names that it is known by. Returns null when no OWL is loaded.
	 */
	@Override
	public Set<String> getLogicalNames(String physicalUri) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getLogicalNames(physicalUri);
	}

	/**
	 * Gets the description of a concept or property from the OWL. Returns null when
	 * the OWL has none for it or no OWL is loaded.
	 */
	@Override
	public String getDescription(String physicalUri) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getDescription(physicalUri);
	}

	/**
	 * Gets the primary key column that the OWL holds for a table. It is for a pixel
	 * that names a table without a column. Returns null when the OWL has none for
	 * the table or no OWL is loaded.
	 */
	@Override
	@Deprecated
	public String getLegacyPrimKey4Table(String physicalUri) {
		if (owlEnginefactory == null) {
			return null;
		}
		return owlEnginefactory.getReadOWL().getLegacyPrimKey4Table(physicalUri);
	}

	/**
	 * Gets the user defined functions from the UDF setting, which separates them
	 * with a semicolon. Returns null when the setting is missing.
	 */
	@Override
	public String[] getUDF() {
		if (smssProp.containsKey("UDF")) {
			return smssProp.get("UDF").toString().split(";");
		}
		return null;
	}

	/**
	 * Gets the time zone of the dates in the database. Returns null when the
	 * settings have no valid one.
	 */
	@Override
	public ZoneId getDatabaseZoneId() {
		return this.databaseZoneId;
	}

	/**
	 * A database always keeps the input and output of its calls, so the engine
	 * call's row in the audit logs holds the SQL it ran and its DATABASE_WRITE
	 * event holds the SQL's hash. KEEP_INPUT_OUTPUT in a database's SMSS is not
	 * followed: it is for models and vector databases, whose calls carry prompts
	 * and document text. A vector database built on a database engine overrides
	 * this to follow it.
	 *
	 * @return true
	 */
	@Override
	public boolean keepInputOutput() {
		return true;
	}

	/**
	 * Returns the catalog type that all databases have.
	 */
	@Override
	public IEngine.CATALOG_TYPE getCatalogType() {
		return IEngine.CATALOG_TYPE.DATABASE;
	}

	/**
	 * Uses the type of the database, such as RDF4J or R, as the subtype. The
	 * settings are not read.
	 */
	@Override
	public String getCatalogSubType(Properties smssProp) {
		return getDatabaseType().toString();
	}

}
