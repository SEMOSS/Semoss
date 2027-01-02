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
package prerna.util;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.text.SimpleDateFormat;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.Strings;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.ToNumberPolicy;

import prerna.algorithm.api.SemossDataType;
import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityInsightUtils;
import prerna.auth.utils.SecurityModelMetadataUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.InsightAdministrator;
import prerna.engine.impl.SmssUtilities;
import prerna.engine.impl.owl.AbstractOWLEngine;
import prerna.engine.impl.owl.WriteOWLEngine;
import prerna.engine.impl.r.RNativeEngine;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.engine.impl.tinker.TinkerEngine;
import prerna.engine.impl.tinker.TinkerEngine.TINKER_DRIVER;
import prerna.io.connector.secrets.ISecrets;
import prerna.io.connector.secrets.SecretsFactory;
import prerna.masterdatabase.DeleteFromMasterDB;
import prerna.om.MosfetFile;
import prerna.poi.main.FormUtility;
import prerna.poi.main.helper.CSVFileHelper;
import prerna.poi.main.helper.FileHelperUtil;
import prerna.query.parsers.PropertiesTextParser;
import prerna.security.SecretRedactor;
import prerna.util.git.GitRepoUtils;
import prerna.util.git.GitUtils;
import prerna.util.gson.GsonUtility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.H2QueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SQLiteQueryUtil;

/**
 * Shared steps of creating engines and projects: checks the name, makes the
 * folders, the OWL and the smss file, registers the engine, and cleans up when
 * a step fails. Also makes the insights that a database gets by default, and
 * reads files that are uploaded into a database.
 *
 * <p>
 * An smss file is written as a {@code .temp} file first, which the caller
 * copies to the {@code .smss} file once the engine has opened. When the server
 * has a secret store, the settings of the engine are written there, and the
 * file holds little more than what identifies the engine.
 */
public final class UploadUtilities {

	private static final Logger classLogger = LogManager.getLogger(UploadUtilities.class);

	private static final String DIR_SEPARATOR = java.nio.file.FileSystems.getDefault().getSeparator();

	public static final String INSIGHT_USAGE_STATS_INSIGHT_NAME = "View insight usage stats";
	public static final String INSIGHT_USAGE_STATS_LAYOUT = "Grid";

	public static final String EXPLORE_INSIGHT_INSIGHT_NAME = "Explore an instance of a selected node type";
	public static final String EXPLORE_INSIGHT_LAYOUT = "Graph";

	public static final String GRID_DELTA_INSIGHT_NAME = "Grid Delta";
	public static final String GRID_DELTA_LAYOUT = "Grid";

	public static final String INSERT_FORM_LAYOUT = "form-builder";
	public static final String UPDATE_FORM_LAYOUT = "form-builder";

	public static final String INSIGHT_ID_KEY = "id";
	public static final String RECIPE_ID_KEY = "recipe";
	public static final String INSIGHT_NAME_KEY = "insightName";
	public static final String SCHEMA_NAME_KEY = "schemaName";

	/**
	 * The engine details key reserved for the name an engine is cataloged under,
	 * for every engine type. Import forms send the catalog name under this key, and
	 * create reactors take the name from their own reactor key, so the smss writers
	 * drop it from the details and no engine reads a setting by this name.
	 */
	public static final String CATALOG_NAME_KEY = "CATALOG_NAME";

	/**
	 * The engine details keys that a caller has no say in: the catalog name, see
	 * {@link #CATALOG_NAME_KEY}, and the id, name and class that the server gives a
	 * new engine.
	 */
	private static final Set<String> RESERVED_DETAILS = Set.of(CATALOG_NAME_KEY, Constants.ENGINE,
			Constants.ENGINE_ALIAS, Constants.ENGINE_TYPE);

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping()
			.setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();

	private UploadUtilities() {

	}

	/**
	 * Registers the smss file of an engine that is being made, so the file watcher
	 * does not open the engine as well.
	 *
	 * @param temporaryNewDatabaseId the id of the new engine
	 * @param temporarySmssFile      the path of its smss file
	 */
	public static void addEngineToDIHelperToIgnoreEngineWatchers(String temporaryNewDatabaseId,
			String temporarySmssFile) {
		DIHelper.getInstance().setEngineProperty(temporaryNewDatabaseId + "_" + Constants.STORE, temporarySmssFile);
	}

	/**
	 * Registers a new engine that is open, so it can be used right away.
	 *
	 * @param newEngineId   the id of the engine
	 * @param newEngineName the name of the engine, which is not used
	 * @param engine        the open engine
	 * @param smssFile      the smss file of the engine
	 */
	public static void addEngineToDIHelper(String newEngineId, String newEngineName, IEngine engine, File smssFile) {
		DIHelper.getInstance().setEngineProperty(newEngineId + "_" + Constants.STORE, smssFile.getAbsolutePath());
		DIHelper.getInstance().setEngineProperty(newEngineId, engine);
		InternalUtility.addEngineId(newEngineId);
	}

	/**
	 * Takes an engine out of the registry and keeps the path of its smss file, so
	 * the engine can be opened again. Used while the engine is synced with the
	 * cloud.
	 *
	 * @param engineIdToremove the id of the engine
	 */
	public static void removeEngineExcludingSMSSFromDIHelper(String engineIdToremove) {
		DIHelper.getInstance().removeEngineProperty(engineIdToremove);
		InternalUtility.removeEngineId(engineIdToremove);
	}

	/**
	 * Takes an engine out of the registry, together with the path of its smss file
	 * and the secret values recorded for it. Used when the engine is deleted or
	 * could not be made.
	 *
	 * @param engineIdToRemove the id of the engine
	 */
	public static void removeEngineFromDIHelper(String engineIdToRemove) {
		removeEngineExcludingSMSSFromDIHelper(engineIdToRemove);
		DIHelper.getInstance().removeEngineProperty(engineIdToRemove + "_" + Constants.STORE);
		SecretRedactor.forgetSecrets(engineIdToRemove);
	}

	/**
	 * Takes a project out of the registry and keeps the path of its smss file, so
	 * the project can be opened again. Used while the project is synced with the
	 * cloud.
	 *
	 * @param projectIdToRemove the id of the project
	 */
	public static void removeProjectExcludingSMSSFromDIHelper(String projectIdToRemove) {
		DIHelper.getInstance().removeProjectProperty(projectIdToRemove);
		InternalUtility.removeProjectId(projectIdToRemove);
	}

	/**
	 * Takes a project out of the registry, together with the path of its smss file
	 * and the secret values recorded for it. Used when the project is deleted or
	 * could not be made.
	 *
	 * @param projectIdToRemove the id of the project
	 */
	public static void removeProjectFromDIHelper(String projectIdToRemove) {
		SecretRedactor.forgetSecrets(projectIdToRemove);
		DIHelper.getInstance().removeProjectProperty(projectIdToRemove + "_" + Constants.STORE);
		removeProjectExcludingSMSSFromDIHelper(projectIdToRemove);
	}

	/**
	 * Removes what was made for an engine whose creation failed: closes the engine,
	 * deletes its copy in cloud storage, its rows in the security and local master
	 * databases, its files and its secrets, and takes it out of the registry. A
	 * step that fails is logged and not thrown, and the steps after it still run.
	 * The secrets are found by the type of the engine, so without the engine they
	 * stay in the secret store, which is logged too.
	 *
	 * @param user                 the user who was making the engine
	 * @param engine               the engine, or null when it was not made yet
	 * @param engineId             the id of the engine
	 * @param tempSmss             the temporary smss file, or null
	 * @param smssFile             the smss file, or null
	 * @param specificEngineFolder the folder of the engine, or null
	 */
	public static void cleanUpCreateNewError(User user, IEngine engine, String engineId, File tempSmss, File smssFile,
			File specificEngineFolder) {
		// close the engine so we can delete it
		closeFailedEngine(engine, engineId);
		// an engine that holds its files open is closed while it is pushed to cloud
		// storage, and then opened again as another object
		IEngine reopenedEngine = InternalUtility.getLoadedEngine(engineId);
		if (reopenedEngine != engine) {
			closeFailedEngine(reopenedEngine, engineId);
		}

		deleteFailedEngineRecords(user, engine, engineId);

		for (File file : new File[] { tempSmss, smssFile, specificEngineFolder }) {
			if (file != null && file.exists()) {
				try {
					FileUtils.forceDelete(file);
				} catch (Exception e) {
					classLogger.error("Failed to delete {} of engine {} whose creation failed", file, engineId, e);
				}
			}
		}

		try {
			UploadUtilities.removeEngineFromDIHelper(engineId);
		} catch (Exception e) {
			classLogger.error("Failed to take engine {} whose creation failed out of the registry", engineId, e);
		}

		// remove from secret store
		try {
			ISecrets secretStore = SecretsFactory.getSecretConnector();
			if (secretStore != null) {
				if (engine == null) {
					classLogger.warn("The type of engine {} is not known, so its secrets stay in the secret store",
							engineId);
				} else {
					String engineName = engine.getEngineName();
					if (engineName == null && specificEngineFolder != null) {
						// an engine reads its name when it opens; before that, the name is
						// only in its folder, which is called name__id
						engineName = Strings.CS.removeEnd(specificEngineFolder.getName(), "__" + engineId);
					}
					secretStore.deleteEngineSecrets(engine.getCatalogType(), engineId, engineName);
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to delete the secrets of engine {} whose creation failed", engineId, e);
		}
	}

	/**
	 * Closes an engine whose creation failed, so its files can be deleted. A
	 * failure is logged and not thrown.
	 *
	 * @param engine   the engine, or null when there is none to close
	 * @param engineId the id of the engine
	 */
	private static void closeFailedEngine(IEngine engine, String engineId) {
		if (engine == null) {
			return;
		}
		try {
			engine.close();
		} catch (Exception e) {
			classLogger.error("Failed to close engine {} whose creation failed", engineId, e);
		}
	}

	/**
	 * Deletes an engine whose creation failed from cloud storage, the security
	 * database, for a model its metadata, and for a database the local master
	 * database. A failure is logged and not thrown.
	 *
	 * @param user     the user who was making the engine
	 * @param engine   the engine, or null when it was not made yet
	 * @param engineId the id of the engine
	 */
	private static void deleteFailedEngineRecords(User user, IEngine engine, String engineId) {
		if (engine == null) {
			// nothing is recorded about an engine before it is made
			return;
		}
		boolean inSecurityDatabase = false;
		try {
			inSecurityDatabase = SecurityEngineUtils.containsEngineId(engineId);
		} catch (Exception e) {
			classLogger.error("Failed to look for engine {} whose creation failed in the security database", engineId,
					e);
		}
		if (inSecurityDatabase) {
			// an engine is only pushed once it is in the security database
			try {
				ClusterUtil.deleteEngine(engineId, engine.getCatalogType());
			} catch (Exception e) {
				classLogger.error("Failed to delete engine {} whose creation failed from cloud storage", engineId, e);
			}
			try {
				SecurityEngineUtils.deleteEngine(user, engineId);
			} catch (Exception e) {
				classLogger.error("Failed to delete engine {} whose creation failed from the security database",
						engineId, e);
			}
		}
		if (engine.getCatalogType() == IEngine.CATALOG_TYPE.DATABASE) {
			try {
				new DeleteFromMasterDB().deleteEngineRDBMS(engineId);
			} catch (Exception e) {
				classLogger.error("Failed to delete database {} whose creation failed from the local master", engineId,
						e);
			}
		} else if (engine.getCatalogType() == IEngine.CATALOG_TYPE.MODEL) {
			// a model reads its metadata when it opens, so its metadata is saved before
			// the model is in the security database
			try {
				SecurityModelMetadataUtils.deleteModelMetadata(engineId);
			} catch (Exception e) {
				classLogger.error("Failed to delete the metadata of model {} whose creation failed", engineId, e);
			}
		}
	}

	/**
	 * Adds a new database to the local master, which holds the metadata of all
	 * databases, and to the security database.
	 *
	 * @param databaseId the id of the database
	 * @param user       the user who made the database
	 * @throws Exception when the database cannot be added
	 */
	public static void updateMetadata(String databaseId, User user) throws Exception {
		InternalUtility.synchronizeEngineMetadata(databaseId);
		SecurityEngineUtils.addEngine(databaseId, false, user);
	}

	/**
	 * Checks the name and id of an engine about to be made, before anything is
	 * written: the name follows {@link Utility#validateName(String)}, the rule
	 * every new engine's name follows whatever its type, the id is a single safe
	 * folder name, and no engine folder has the same name.
	 *
	 * @param engineType the engine's type, which picks its base folder
	 * @param user       the user making the engine, which is not used
	 * @param engineName the engine's name
	 * @param engineId   the engine's id
	 * @throws IllegalArgumentException when the name or the id is not valid
	 * @throws IOException              when the engine's folder already exists
	 */
	public static void validateEngine(IEngine.CATALOG_TYPE engineType, User user, String engineName, String engineId)
			throws IOException {
		if (engineName == null || engineName.isEmpty()) {
			throw new IllegalArgumentException("Need to provide a name for the database");
		}
		if (!Utility.validateName(engineName)) {
			throw new IllegalArgumentException(
					"Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.");
		}
		// both become the engine folder and file names,
		// so check them before anything is written
		Utility.requireSafePathSegment(engineName, "engine name");
		Utility.requireSafePathSegment(engineId, "engine id");

		// need to make sure engine folder doesn't already exist
		String engineLocation = EngineUtility.getSpecificEngineBaseFolder(engineType, engineId, engineName);
		File engineFolder = new File(engineLocation);
		if (engineFolder.exists()) {
			throw new IOException("Engine folder already contains a directory with the same name. "
					+ "Please delete the existing engine folder or provide a unique database name");
		}
	}

	/**
	 * Makes the folder of an engine when it does not exist.
	 *
	 * @param engineType the type of the engine, which picks the base folder
	 * @param engineId   the id of the engine
	 * @param engineName the name of the engine
	 * @return the folder
	 */
	public static File generateSpecificEngineFolder(IEngine.CATALOG_TYPE engineType, String engineId,
			String engineName) {
		String specificEngineLocation = EngineUtility.getSpecificEngineBaseFolder(engineType, engineId, engineName);
		File specificEngineF = new File(specificEngineLocation);
		specificEngineF.mkdirs();
		return specificEngineF;
	}

	/**
	 * Makes the assets folder of an engine when it does not exist.
	 *
	 * @param engineType the type of the engine, which picks the base folder
	 * @param engineId   the id of the engine
	 * @param engineName the name of the engine
	 * @return the folder
	 */
	public static File generateSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE engineType, String engineId,
			String engineName) {
		String specificEngineLocation = EngineUtility.getSpecificEngineAssetsFolder(engineType, engineId, engineName);
		File specificEngineF = new File(specificEngineLocation);
		specificEngineF.mkdirs();
		return specificEngineF;
	}

	/**
	 * Makes an empty OWL file in the assets folder of an engine, named after the
	 * engine. An OWL file that is already there is emptied.
	 *
	 * @param engineType the type of the engine, which picks the base folder
	 * @param engineId   the id of the engine, which names the file when there is no
	 *                   name
	 * @param engineName the name of the engine, or null
	 * @return the file
	 */
	public static File generateOwlFile(IEngine.CATALOG_TYPE engineType, String engineId, String engineName) {
		String owlLocation = EngineUtility.getSpecificEngineAssetsFolder(engineType, engineId, engineName) + "/";
		if (engineName != null) {
			owlLocation += engineName;
		} else {
			owlLocation += engineId;
		}
		owlLocation += "_OWL.OWL";

		return generateEmptyRDFXMLFile(owlLocation);
	}

	/**
	 * Writes an RDF/XML file without statements, and the folder it is in when that
	 * does not exist. A file that is already there is replaced. A failure is logged
	 * and not thrown.
	 *
	 * @param owlLocation the path of the file
	 * @return the file
	 */
	public static File generateEmptyRDFXMLFile(String owlLocation) {
		File owlFile = new File(owlLocation);
		if (!owlFile.exists()) {
			try {
				// check if the parent folder is there
				if (!owlFile.getParentFile().exists()) {
					owlFile.getParentFile().mkdirs();
				}
				owlFile.createNewFile();
			} catch (IOException e) {
				classLogger.error("Failed to create empty OWL file at {}", Utility.cleanLogString(owlLocation), e);
			}
		}
		try (FileWriter writer = new FileWriter(owlFile); BufferedWriter bufferedWriter = new BufferedWriter(writer);) {
			bufferedWriter.write("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
			bufferedWriter.write("\n");
			bufferedWriter.write("<rdf:RDF");
			bufferedWriter.write("\n");
			bufferedWriter.write("\txmlns:rdfs=\"http://www.w3.org/2000/01/rdf-schema#\"");
			bufferedWriter.write("\n");
			bufferedWriter.write("\txmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\">");
			bufferedWriter.write("\n");
			bufferedWriter.write("</rdf:RDF>");
			bufferedWriter.flush();
		} catch (IOException e) {
			classLogger.error("Failed to write RDF/XML content to OWL file at {}", Utility.cleanLogString(owlLocation),
					e);
		}

		return owlFile;
	}

	/**
	 * Adds the descriptions and logical names of tables and their properties to the
	 * OWL. A table or property that is not in the OWL is logged and left out.
	 *
	 * @param owlEngine    the OWL, with the tables and properties already in it
	 * @param nodeProps    the properties of each table
	 * @param descriptions the description of each table or column by its name, or
	 *                     null for none
	 * @param logicalNames the other names of each table or column by its name, or
	 *                     null for none
	 */
	public static void insertOwlMetadataToGraphicalEngine(WriteOWLEngine owlEngine, Map<String, List<String>> nodeProps,
			Map<String, String> descriptions, Map<String, List<String>> logicalNames) {
		// NOTE ::: We require the OWL to be loaded with the concepts and properties
		// to get the proper physical URLs

		Map<String, String> conceptHash = owlEngine.getConceptHash();
		Map<String, String> propHash = owlEngine.getPropHash();
		// take the node props
		// so we know what is a concept
		// and what is a property
		for (String table : nodeProps.keySet()) {
			// this is just to grab the concept
			String tablePhysicalUri = conceptHash.get(table);
			if (tablePhysicalUri == null) {
				classLogger.warn("Table {} is not in the OWL, so its descriptions and logical names are left out",
						Utility.cleanLogString(table));
				continue;
			}

			// adding metadata to table physical uri
			if (descriptions != null && descriptions.containsKey(table)) {
				String desc = descriptions.get(table);
				owlEngine.addDescription(tablePhysicalUri, desc);
			}

			if (logicalNames != null && logicalNames.containsKey(table)) {
				owlEngine.addLogicalNames(tablePhysicalUri, logicalNames.get(table));
			}

			List<String> properties = nodeProps.get(table);
			if (!properties.isEmpty()) {
				for (int i = 0; i < properties.size(); i++) {
					String property = properties.get(i);
					String propertyPhysicaluri = propHash.get(table + "%" + property);
					if (propertyPhysicaluri == null) {
						classLogger.warn(
								"Property {} of table {} is not in the OWL, so its descriptions and logical names are left out",
								Utility.cleanLogString(property), Utility.cleanLogString(table));
						continue;
					}

					// adding metadata to property physical uri
					if (descriptions != null && descriptions.containsKey(property)) {
						String desc = descriptions.get(property);
						owlEngine.addDescription(propertyPhysicaluri, desc);
					}

					if (logicalNames != null && logicalNames.containsKey(property)) {
						owlEngine.addLogicalNames(propertyPhysicaluri, logicalNames.get(property));
					}
				}
			}
		}
	}

	/**
	 * Adds the descriptions and logical names of the columns of one table to the
	 * OWL. A column that is not in the OWL is logged and left out.
	 *
	 * @param owlEngine    the OWL, with the table and its columns already in it
	 * @param tableName    the table
	 * @param headers      the columns
	 * @param descriptions the description of each table or column by its name, or
	 *                     null for none
	 * @param logicalNames the other names of each table or column by its name, or
	 *                     null for none
	 */
	public static void insertFlatOwlMetadata(WriteOWLEngine owlEngine, String tableName, String[] headers,
			Map<String, String> descriptions, Map<String, List<String>> logicalNames) {
		// NOTE ::: We require the OWL to be loaded with the concepts and properties
		// to get the proper physical URLs

		Map<String, String> propHash = owlEngine.getPropHash();

		// we have already loaded everything into a single table
		// so we will grab all the properties for that table
		for (int i = 0; i < headers.length; i++) {
			String property = headers[i];
			String propertyPhysicaluri = propHash.get(tableName + "%" + property);
			if (propertyPhysicaluri == null) {
				classLogger.warn(
						"Property {} of table {} is not in the OWL, so its descriptions and logical names are left out",
						Utility.cleanLogString(property), Utility.cleanLogString(tableName));
				continue;
			}

			// adding metadata to property physical uri
			if (descriptions != null && descriptions.containsKey(property)) {
				String desc = descriptions.get(property);
				owlEngine.addDescription(propertyPhysicaluri, desc);
			}

			if (logicalNames != null && logicalNames.containsKey(property)) {
				owlEngine.addLogicalNames(propertyPhysicaluri, logicalNames.get(property));
			}
		}
	}

	/*
	 * Below methods pertain to the smss file
	 */

	/**
	 * Writes the temporary smss file of a relational database that is kept in a
	 * file in the engine folder, which is H2 or SQLite. It is opened as the user sa
	 * with an empty password.
	 *
	 * @param databaseId   the id of the database
	 * @param databaseName the name of the database
	 * @param owlFile      the OWL of the database
	 * @param rdbmsType    the type of the database, H2 or SQLite
	 * @param file         not used
	 * @return the file
	 * @throws IOException              when the file cannot be written
	 * @throws IllegalArgumentException when the type is not H2 or SQLite
	 */
	public static File createTemporaryFileBasedRdbmsSmss(String databaseId, String databaseName, File owlFile,
			RdbmsTypeEnum rdbmsType, String file) throws IOException {
		if (rdbmsType != RdbmsTypeEnum.H2_DB && rdbmsType != RdbmsTypeEnum.SQLITE) {
			throw new IllegalArgumentException(
					"Unsupported rdbms type " + (rdbmsType == null ? null : rdbmsType.getLabel()));
		}

		Map<String, Object> properties = new HashMap<>();
		properties.put(Constants.USERNAME, "sa");
		properties.put(Constants.PASSWORD, "");

		String connectionUrl = rdbmsType == RdbmsTypeEnum.H2_DB ? H2QueryUtil.BASE_H2_FILE_CONNECTION
				: SQLiteQueryUtil.BASE_SQLITE_FILE_CONNECTION;
		return createTemporaryExternalRdbmsSmss(databaseId, databaseName, owlFile, RDBMSNativeEngine.class.getName(),
				rdbmsType, connectionUrl, properties, Map.of());
	}

	/**
	 * Writes the temporary smss file of a graph database whose file is made in the
	 * engine folder. When there is a secret store, the settings go in there and not
	 * in the file.
	 *
	 * @param databaseId       the id of the database
	 * @param databaseName     the name of the database, which also names its file
	 * @param owlFile          the OWL of the database
	 * @param tinkerDriverType the kind of graph file, which is also its extension
	 * @return the file
	 * @throws IOException when the file cannot be written
	 */
	public static File createTemporaryTinkerSmss(String databaseId, String databaseName, File owlFile,
			TINKER_DRIVER tinkerDriverType) throws IOException {

		ISecrets secretStore = SecretsFactory.getSecretConnector();

		String dbTempSmssLoc = getEngineTempSmssLoc(IEngine.CATALOG_TYPE.DATABASE, databaseId, databaseName);

		// a .temp file left from an earlier try is replaced
		File dbTempSmss = new File(dbTempSmssLoc);
		if (dbTempSmss.exists()) {
			dbTempSmss.delete();
		}

		final String newLine = "\n";
		final String tab = "\t";

		// also write the base properties
		try (FileWriter writer = new FileWriter(dbTempSmssLoc);
				BufferedWriter bufferedWriter = new BufferedWriter(writer)) {
			writeDefaultDatabaseSettings(bufferedWriter, databaseId, databaseName, owlFile,
					TinkerEngine.class.getName(), newLine, tab);

			// tinker-specific properties
			// basefolder/db/engine/engine.driverTypeExtension
			String tinkerFilePath = "@BaseFolder@" + DIR_SEPARATOR + "db" + DIR_SEPARATOR + "@ENGINE@" + DIR_SEPARATOR
					+ databaseName + "." + tinkerDriverType;
			if (tinkerFilePath.contains("\\")) {
				tinkerFilePath = tinkerFilePath.replace("\\", "/");
			}

			if (secretStore != null) {
				Map<String, Object> properties = new HashMap<>();
				properties.put(Constants.ENGINE, databaseId);
				properties.put(Constants.ENGINE_ALIAS, databaseName);
				properties.put(Constants.ENGINE_TYPE, TinkerEngine.class.getName());
				properties.put(Constants.OWL, owlFile.getName());
				properties.put(Constants.TINKER_DRIVER, tinkerDriverType);
				properties.put(Constants.TINKER_FILE, tinkerFilePath);

				writeEngineSecrets(secretStore, IEngine.CATALOG_TYPE.DATABASE, databaseId, databaseName, properties);
			} else {
				bufferedWriter.write(newLine);
				writeSmssProperty(bufferedWriter, Constants.TINKER_DRIVER, tinkerDriverType);
				writeSmssProperty(bufferedWriter, Constants.TINKER_FILE, tinkerFilePath);
			}
			writeSmssProperty(bufferedWriter, IEngine.PIPELINE, "pipeline.json");
		} catch (IOException ex) {
			classLogger.error("Failed to write Tinker database smss file for database {}",
					Utility.cleanLogString(databaseName), ex);
			throw new IOException("Could not generate database smss file", ex);
		}

		return dbTempSmss;
	}

	/**
	 * Writes the temporary smss file of an RDF database. When there is a secret
	 * store, the settings go in there and not in the file, except for the default
	 * settings of a BigDataEngine.
	 *
	 * @param thisEngine   the engine, whose class the file names
	 * @param databaseId   the id of the database
	 * @param databaseName the name of the database, which also names its data file
	 * @param owlFile      the OWL of the database
	 * @param baseUri      the URI that the URIs of its instances start with
	 * @return the file
	 * @throws IOException when the file cannot be written, or the default settings
	 *                     of a BigDataEngine cannot be read
	 */
	public static File createTemporaryRdfSmss(IEngine thisEngine, String databaseId, String databaseName, File owlFile,
			String baseUri) throws IOException {

		ISecrets secretStore = SecretsFactory.getSecretConnector();

		String dbTempSmssLoc = getEngineTempSmssLoc(IEngine.CATALOG_TYPE.DATABASE, databaseId, databaseName);

		// a .temp file left from an earlier try is replaced
		File dbTempSmss = new File(dbTempSmssLoc);
		if (dbTempSmss.exists()) {
			dbTempSmss.delete();
		}

		final String newLine = "\n";
		final String tab = "\t";

		try (FileWriter writer = new FileWriter(dbTempSmssLoc);
				BufferedWriter bufferedWriter = new BufferedWriter(writer)) {

			String dbClassName = thisEngine.getClass().getName();
			writeDefaultDatabaseSettings(bufferedWriter, databaseId, databaseName, owlFile, dbClassName, newLine, tab);

			if (secretStore != null) {
				Map<String, Object> properties = new HashMap<>();
				properties.put(Constants.ENGINE, databaseId);
				properties.put(Constants.ENGINE_ALIAS, databaseName);
				properties.put(Constants.ENGINE_TYPE, dbClassName);
				properties.put(Constants.OWL, owlFile.getName());

				properties.put(Constants.RDF_FILE_BASE_URI, baseUri);
				if (dbClassName.endsWith("BigDataEngine")) {
					bufferedWriter.write(newLine);
					// get additional RDF default properties
					String defaultDBPropName = Constants.DATABASE_FOLDER + DIR_SEPARATOR + "Default" + DIR_SEPARATOR
							+ "Default.properties";
					String jnlName = Constants.DATABASE_FOLDER + DIR_SEPARATOR + SmssUtilities.ENGINE_REPLACEMENT
							+ DIR_SEPARATOR + databaseName + ".jnl";
					jnlName = jnlName.replace('\\', '/'); // Needed as prop file cannot contain single back slash
					String rdfDefaultProps = Utility.getBaseFolder() + DIR_SEPARATOR + defaultDBPropName;

					try (FileReader fileRead = new FileReader(rdfDefaultProps);
							BufferedReader bufferedReader = new BufferedReader(fileRead)) {
						String currentLine;
						while ((currentLine = bufferedReader.readLine()) != null) {
							if (currentLine.contains("@FileName@")) {
								currentLine = currentLine.replace("@FileName@",
										PropertiesTextParser.escapeValue(jnlName));
							}
							bufferedWriter.write(currentLine + newLine);
						}
					}
				} else {
					properties.put(Constants.RDF_FILE_NAME, databaseName + ".xml");
					properties.put(Constants.RDF_FILE_TYPE, "RDF/XML");
				}

				writeEngineSecrets(secretStore, IEngine.CATALOG_TYPE.DATABASE, databaseId, databaseName, properties);
			} else {
				bufferedWriter.write(newLine);
				writeSmssProperty(bufferedWriter, Constants.RDF_FILE_BASE_URI, baseUri);

				if (dbClassName.endsWith("BigDataEngine")) {
					// get additional RDF default properties
					String defaultDBPropName = Constants.DATABASE_FOLDER + DIR_SEPARATOR + "Default" + DIR_SEPARATOR
							+ "Default.properties";
					String jnlName = Constants.DATABASE_FOLDER + DIR_SEPARATOR + SmssUtilities.ENGINE_REPLACEMENT
							+ DIR_SEPARATOR + databaseName + ".jnl";
					jnlName = jnlName.replace('\\', '/'); // Needed as prop file cannot contain single back slash
					String rdfDefaultProps = Utility.getBaseFolder() + DIR_SEPARATOR + defaultDBPropName;

					try (FileReader fileRead = new FileReader(rdfDefaultProps);
							BufferedReader bufferedReader = new BufferedReader(fileRead)) {
						String currentLine;
						while ((currentLine = bufferedReader.readLine()) != null) {
							if (currentLine.contains("@FileName@")) {
								currentLine = currentLine.replace("@FileName@",
										PropertiesTextParser.escapeValue(jnlName));
							}
							bufferedWriter.write(currentLine + newLine);
						}
					}
				} else {
					writeSmssProperty(bufferedWriter, Constants.RDF_FILE_NAME, databaseName + ".xml");
					writeSmssProperty(bufferedWriter, Constants.RDF_FILE_TYPE, "RDF/XML");
				}
			}
			writeSmssProperty(bufferedWriter, IEngine.PIPELINE, "pipeline.json");
		} catch (IOException e) {
			classLogger.error("Failed to write RDF database smss file for database {}",
					Utility.cleanLogString(databaseName), e);
			throw new IOException("Could not generate temporary smss file for database", e);
		}

		return dbTempSmss;
	}

	/**
	 * Writes the temporary smss file of a graph database for a graph file that
	 * already exists. The folder of the graph file is written as the engine folder,
	 * so the file has to be in there. When there is a secret store, the settings go
	 * in there and not in the file.
	 *
	 * @param databaseId       the id of the database
	 * @param databaseName     the name of the database
	 * @param owlFile          the OWL of the database
	 * @param tinkerFilePath   the path of the graph file, with its folder
	 * @param typeMap          the property that holds the type of a vertex, by
	 *                         type; not written when the label is used
	 * @param nameMap          the property that holds the name of a vertex, by type
	 * @param tinkerDriverType the kind of graph file
	 * @param useLabel         whether the label of a vertex is its type
	 * @return the file
	 * @throws IOException when the file cannot be written
	 */
	public static File createTemporaryExternalTinkerSmss(String databaseId, String databaseName, File owlFile,
			String tinkerFilePath, Map<String, String> typeMap, Map<String, String> nameMap,
			TINKER_DRIVER tinkerDriverType, boolean useLabel) throws IOException {

		ISecrets secretStore = SecretsFactory.getSecretConnector();

		String dbTempSmssLoc = getEngineTempSmssLoc(IEngine.CATALOG_TYPE.DATABASE, databaseId, databaseName);

		// a .temp file left from an earlier try is replaced
		File dbTempSmss = new File(dbTempSmssLoc);
		if (dbTempSmss.exists()) {
			dbTempSmss.delete();
		}

		final String newLine = "\n";
		final String tab = "\t";

		// also write the base properties
		try (FileWriter writer = new FileWriter(dbTempSmssLoc);
				BufferedWriter bufferedWriter = new BufferedWriter(writer)) {
			writeDefaultDatabaseSettings(bufferedWriter, databaseId, databaseName, owlFile,
					TinkerEngine.class.getName(), newLine, tab);

			// tinker file location
			// we will want to parameterize this
			File f = new File(tinkerFilePath);
			String fileBasePath = f.getParent();
			tinkerFilePath = tinkerFilePath.replace(fileBasePath,
					"@BaseFolder@" + DIR_SEPARATOR + Constants.DATABASE_FOLDER + DIR_SEPARATOR + "@ENGINE@");
			if (tinkerFilePath.contains("\\")) {
				tinkerFilePath = tinkerFilePath.replace("\\", "/");
			}

			if (secretStore != null) {
				Map<String, Object> properties = new HashMap<>();
				properties.put(Constants.ENGINE, databaseId);
				properties.put(Constants.ENGINE_ALIAS, databaseName);
				properties.put(Constants.ENGINE_TYPE, TinkerEngine.class.getName());
				properties.put(Constants.OWL, owlFile.getName());

				properties.put(Constants.TINKER_FILE, tinkerFilePath);
				properties.put(Constants.TINKER_DRIVER, tinkerDriverType);
				if (useLabel) {
					properties.put(Constants.TINKER_USE_LABEL, useLabel);
				} else {
					properties.put(Constants.TYPE_MAP, GSON.toJson(typeMap));
				}
				properties.put(Constants.NAME_MAP, GSON.toJson(nameMap));

				writeEngineSecrets(secretStore, IEngine.CATALOG_TYPE.DATABASE, databaseId, databaseName, properties);
			} else {
				bufferedWriter.write(newLine);
				writeSmssProperty(bufferedWriter, Constants.TINKER_FILE, tinkerFilePath);
				// tinker driver
				writeSmssProperty(bufferedWriter, Constants.TINKER_DRIVER, tinkerDriverType);
				// type map
				// if we use the label we do not need the type map
				if (useLabel) {
					writeSmssProperty(bufferedWriter, Constants.TINKER_USE_LABEL, useLabel);
				} else {
					writeSmssProperty(bufferedWriter, Constants.TYPE_MAP, GSON.toJson(typeMap));
				}
				// name map
				writeSmssProperty(bufferedWriter, Constants.NAME_MAP, GSON.toJson(nameMap));
			}
			writeSmssProperty(bufferedWriter, IEngine.PIPELINE, "pipeline.json");
		} catch (IOException ex) {
			classLogger.error("Failed to write external Tinker database smss file for database {}",
					Utility.cleanLogString(databaseName), ex);
			throw new IOException("Could not generate database smss file", ex);
		}

		return dbTempSmss;
	}

	/**
	 * Writes the temporary smss file of a relational database that a connection
	 * leads to. When there is a secret store, the connection details go in there
	 * and not in the file.
	 *
	 * @param databaseId        the id of the database
	 * @param databaseName      the name of the database
	 * @param owlFile           the OWL of the database
	 * @param dbClassName       the class of the engine
	 * @param dbType            the type of the database
	 * @param connectionUrl     the JDBC URL
	 * @param connectionDetails the connection details by their name; reserved names
	 *                          are taken out of this map
	 * @param jdbcPropertiesMap more settings for the driver
	 * @return the file
	 * @throws IOException when the file cannot be written
	 */
	public static File createTemporaryExternalRdbmsSmss(String databaseId, String databaseName, File owlFile,
			String dbClassName, RdbmsTypeEnum dbType, String connectionUrl, Map<String, Object> connectionDetails,
			Map<String, Object> jdbcPropertiesMap) throws IOException {
		removeReservedDetails(connectionDetails);

		ISecrets secretStore = SecretsFactory.getSecretConnector();

		String dbTempSmssLoc = getEngineTempSmssLoc(IEngine.CATALOG_TYPE.DATABASE, databaseId, databaseName);

		// a .temp file left from an earlier try is replaced
		File dbTempSmss = new File(dbTempSmssLoc);
		if (dbTempSmss.exists()) {
			dbTempSmss.delete();
		}

		final String newLine = "\n";
		final String tab = "\t";

		try (FileWriter writer = new FileWriter(dbTempSmss);
				BufferedWriter bufferedWriter = new BufferedWriter(writer)) {
			writeDefaultDatabaseSettings(bufferedWriter, databaseId, databaseName, owlFile, dbClassName, newLine, tab);
			bufferedWriter.write(newLine);
			// write the rdbms type
			writeSmssProperty(bufferedWriter, Constants.RDBMS_TYPE, dbType.getLabel());

			// we write the url at the end
			String host = (String) connectionDetails.get(AbstractSqlQueryUtil.HOSTNAME);
			if (host != null && !host.isEmpty()) {
				File f = new File(host);
				if (f.exists()) {
					connectionUrl = AbstractSqlQueryUtil.parameterizeFileBasedConnectionUrl(connectionUrl,
							f.getParent());
				}
			}

			if (secretStore != null) {
				Map<String, Object> properties = new HashMap<>();
				properties.put(Constants.ENGINE, databaseId);
				properties.put(Constants.ENGINE_ALIAS, databaseName);
				properties.put(Constants.ENGINE_TYPE, dbClassName);
				properties.put(Constants.OWL, owlFile.getName());
				properties.put(Constants.RDBMS_TYPE, dbType.getLabel());
				properties.put(Constants.DRIVER, dbType.getDriver());

				for (String key : connectionDetails.keySet()) {
					properties.put(key.toUpperCase(), connectionDetails.get(key));
				}
				for (String key : jdbcPropertiesMap.keySet()) {
					if (jdbcPropertiesMap.get(key) == null || jdbcPropertiesMap.get(key).toString().isEmpty()) {
						continue;
					}
					properties.put(key, jdbcPropertiesMap.get(key));
				}

				writeEngineSecrets(secretStore, IEngine.CATALOG_TYPE.DATABASE, databaseId, databaseName, properties);
			} else {
				writeSmssProperty(bufferedWriter, Constants.DRIVER, dbType.getDriver());
				// just write everything to the smss file
				// but ignore the connection url until the end
				for (String key : connectionDetails.keySet()) {
					if (key.equals(AbstractSqlQueryUtil.CONNECTION_URL) || connectionDetails.get(key) == null
							|| (!key.equals(AbstractSqlQueryUtil.PASSWORD)
									&& connectionDetails.get(key).toString().isEmpty())) {
						continue;
					}
					writeSmssProperty(bufferedWriter, key.toUpperCase(), connectionDetails.get(key));
				}

				// connection url
				writeSmssProperty(bufferedWriter, Constants.CONNECTION_URL, connectionUrl);
				bufferedWriter.write(newLine);

				// write the additonal jdbc properties at the end of the properties file
				for (String key : jdbcPropertiesMap.keySet()) {
					if (jdbcPropertiesMap.get(key) == null || jdbcPropertiesMap.get(key).toString().isEmpty()) {
						continue;
					}
					writeSmssProperty(bufferedWriter, key, jdbcPropertiesMap.get(key));
				}
			}
			writeSmssProperty(bufferedWriter, IEngine.PIPELINE, "pipeline.json");
		} catch (IOException e) {
			classLogger.error("Failed to write external RDBMS database smss file for database {}",
					Utility.cleanLogString(databaseName), e);
			throw new IOException("Could not generate temporary smss file for database", e);
		}

		return dbTempSmss;
	}

	/**
	 * Writes the temporary smss file of a database that R reads from a file in the
	 * engine folder. When there is a secret store, the settings go in there and not
	 * in the file.
	 *
	 * @param databaseId            the id of the database
	 * @param databaseName          the name of the database
	 * @param owlFile               the OWL of the database
	 * @param fileName              the name of the data file
	 * @param newHeaders            the header to use for each header of the file,
	 *                              or null for the ones in the file
	 * @param dataTypesMap          the type of each column, or null
	 * @param additionalDataTypeMap more on the type of a column, such as the format
	 *                              of a date, or null
	 * @return the file
	 * @throws IOException when the file cannot be written
	 */
	public static File createTemporaryRSmss(String databaseId, String databaseName, File owlFile, String fileName,
			Map<String, String> newHeaders, Map<String, String> dataTypesMap, Map<String, String> additionalDataTypeMap)
			throws IOException {

		ISecrets secretStore = SecretsFactory.getSecretConnector();

		String dbTempSmssLoc = getEngineTempSmssLoc(IEngine.CATALOG_TYPE.DATABASE, databaseId, databaseName);

		// a .temp file left from an earlier try is replaced
		File dbTempSmss = new File(dbTempSmssLoc);
		if (dbTempSmss.exists()) {
			dbTempSmss.delete();
		}

		final String newLine = "\n";
		final String tab = "\t";

		try (FileWriter writer = new FileWriter(dbTempSmss);
				BufferedWriter bufferedWriter = new BufferedWriter(writer)) {
			String engineClassName = RNativeEngine.class.getName();
			writeDefaultDatabaseSettings(bufferedWriter, databaseId, databaseName, owlFile, engineClassName, newLine,
					tab);
			String dataFile = "db" + DIR_SEPARATOR + SmssUtilities.ENGINE_REPLACEMENT + DIR_SEPARATOR + fileName;

			if (secretStore != null) {
				Map<String, Object> properties = new HashMap<>();
				properties.put(Constants.ENGINE, databaseId);
				properties.put(Constants.ENGINE_ALIAS, databaseName);
				properties.put(Constants.ENGINE_TYPE, engineClassName);
				properties.put(Constants.OWL, owlFile.getName());

				properties.put(AbstractDatabaseEngine.DATA_FILE, dataFile.replace('\\', '/'));
				// stringify maps
				if (newHeaders != null && !newHeaders.isEmpty()) {
					properties.put(Constants.NEW_HEADERS, GSON.toJson(newHeaders));
				}
				if (dataTypesMap != null && !dataTypesMap.isEmpty()) {
					properties.put(Constants.SMSS_DATA_TYPES, GSON.toJson(dataTypesMap));
				}
				if (additionalDataTypeMap != null && !additionalDataTypeMap.isEmpty()) {
					properties.put(Constants.ADDITIONAL_DATA_TYPES, GSON.toJson(additionalDataTypeMap));
				}

				writeEngineSecrets(secretStore, IEngine.CATALOG_TYPE.DATABASE, databaseId, databaseName, properties);
			} else {
				bufferedWriter.write(newLine);
				writeSmssProperty(bufferedWriter, AbstractDatabaseEngine.DATA_FILE, dataFile.replace('\\', '/'));
				// stringify maps
				if (newHeaders != null && !newHeaders.isEmpty()) {
					writeSmssProperty(bufferedWriter, Constants.NEW_HEADERS, GSON.toJson(newHeaders));
				}
				if (dataTypesMap != null && !dataTypesMap.isEmpty()) {
					writeSmssProperty(bufferedWriter, Constants.SMSS_DATA_TYPES, GSON.toJson(dataTypesMap));
				}
				if (additionalDataTypeMap != null && !additionalDataTypeMap.isEmpty()) {
					writeSmssProperty(bufferedWriter, Constants.ADDITIONAL_DATA_TYPES,
							GSON.toJson(additionalDataTypeMap));
				}
			}
			writeSmssProperty(bufferedWriter, IEngine.PIPELINE, "pipeline.json");
		} catch (IOException e) {
			classLogger.error("Failed to write R native engine smss file for database {}",
					Utility.cleanLogString(databaseName), e);
			throw new IOException("Could not generate temporary smss file for database", e);
		}

		return dbTempSmss;
	}

	/**
	 * Writes the temporary smss file of a storage engine.
	 *
	 * @param engineId   the id of the engine
	 * @param engineName the name of the engine
	 * @param className  the class of the engine
	 * @param properties the settings by their name, or null for none
	 * @return the file
	 * @throws IOException when the file cannot be written
	 * @see #createTemporaryEngineSmss(IEngine.CATALOG_TYPE, String, String, String,
	 *      Map)
	 */
	public static File createTemporaryStorageSmss(String engineId, String engineName, String className,
			Map<String, Object> properties) throws IOException {
		return createTemporaryEngineSmss(IEngine.CATALOG_TYPE.STORAGE, engineId, engineName, className, properties);
	}

	/**
	 * Writes the temporary smss file of a model engine.
	 *
	 * @param engineId   the id of the engine
	 * @param engineName the name of the engine
	 * @param className  the class of the engine
	 * @param properties the settings by their name, or null for none
	 * @return the file
	 * @throws IOException when the file cannot be written
	 * @see #createTemporaryEngineSmss(IEngine.CATALOG_TYPE, String, String, String,
	 *      Map)
	 */
	public static File createTemporaryModelSmss(String engineId, String engineName, String className,
			Map<String, Object> properties) throws IOException {
		return createTemporaryEngineSmss(IEngine.CATALOG_TYPE.MODEL, engineId, engineName, className, properties);
	}

	/**
	 * Writes the temporary smss file of a vector database engine.
	 *
	 * @param engineId   the id of the engine
	 * @param engineName the name of the engine
	 * @param className  the class of the engine
	 * @param properties the settings by their name, or null for none
	 * @return the file
	 * @throws IOException when the file cannot be written
	 * @see #createTemporaryEngineSmss(IEngine.CATALOG_TYPE, String, String, String,
	 *      Map)
	 */
	public static File createTemporaryVectorDatabaseSmss(String engineId, String engineName, String className,
			Map<String, Object> properties) throws IOException {
		return createTemporaryEngineSmss(IEngine.CATALOG_TYPE.VECTOR, engineId, engineName, className, properties);
	}

	/**
	 * Writes the temporary smss file of a function engine.
	 *
	 * @param engineId   the id of the engine
	 * @param engineName the name of the engine
	 * @param className  the class of the engine
	 * @param properties the settings by their name, or null for none
	 * @return the file
	 * @throws IOException when the file cannot be written
	 * @see #createTemporaryEngineSmss(IEngine.CATALOG_TYPE, String, String, String,
	 *      Map)
	 */
	public static File createTemporaryFunctionSmss(String engineId, String engineName, String className,
			Map<String, Object> properties) throws IOException {
		return createTemporaryEngineSmss(IEngine.CATALOG_TYPE.FUNCTION, engineId, engineName, className, properties);
	}

	/**
	 * Writes the temporary smss file of a guardrail engine.
	 *
	 * @param engineId   the id of the engine
	 * @param engineName the name of the engine
	 * @param className  the class of the engine
	 * @param properties the settings by their name, or null for none
	 * @return the file
	 * @throws IOException when the file cannot be written
	 * @see #createTemporaryEngineSmss(IEngine.CATALOG_TYPE, String, String, String,
	 *      Map)
	 */
	public static File createTemporaryGuardrailSmss(String engineId, String engineName, String className,
			Map<String, Object> properties) throws IOException {
		return createTemporaryEngineSmss(IEngine.CATALOG_TYPE.GUARDRAIL, engineId, engineName, className, properties);
	}

	/**
	 * Writes the temporary smss file of a virtual environment engine.
	 *
	 * @param engineId   the id of the engine
	 * @param engineName the name of the engine
	 * @param className  the class of the engine
	 * @param properties the settings by their name, or null for none
	 * @return the file
	 * @throws IOException when the file cannot be written
	 * @see #createTemporaryEngineSmss(IEngine.CATALOG_TYPE, String, String, String,
	 *      Map)
	 */
	public static File createTemporaryVenvSmss(String engineId, String engineName, String className,
			Map<String, Object> properties) throws IOException {
		return createTemporaryEngineSmss(IEngine.CATALOG_TYPE.VENV, engineId, engineName, className, properties);
	}

	/**
	 * Writes the temporary smss file of an engine. When there is a secret store,
	 * the settings go in there and not in the file. An engine has a pipeline file
	 * and is not an MCP server unless the settings say otherwise, and these two
	 * defaults are always in the file.
	 *
	 * @param engineType the type of the engine
	 * @param engineId   the id of the engine
	 * @param engineName the name of the engine
	 * @param className  the class of the engine
	 * @param properties the settings by their name, or null for none; reserved
	 *                   names are taken out of this map
	 * @return the file
	 * @throws IOException when the file cannot be written
	 */
	public static File createTemporaryEngineSmss(IEngine.CATALOG_TYPE engineType, String engineId, String engineName,
			String className, Map<String, Object> properties) throws IOException {
		String engineTempSmssLoc = getEngineTempSmssLoc(engineType, engineId, engineName);

		ISecrets secretStore = SecretsFactory.getSecretConnector();

		// a .temp file left from an earlier try is replaced
		File engineTempSmss = new File(engineTempSmssLoc);
		if (engineTempSmss.exists()) {
			engineTempSmss.delete();
		}

		final String newLine = "\n";
		final String tab = "\t";
		boolean pipelineFromUI = false;
		boolean mcpFromUI = false;

		try (FileWriter writer = new FileWriter(engineTempSmss);
				BufferedWriter bufferedWriter = new BufferedWriter(writer)) {
			writeDefaultEngineSettings(bufferedWriter, engineId, engineName, className, newLine, tab);
			bufferedWriter.write(newLine);

			if (properties != null) {
				removeReservedDetails(properties);
				for (String key : properties.keySet()) {
					if (key != null && key.equalsIgnoreCase(IEngine.PIPELINE)) {
						pipelineFromUI = true;
					}
					if (key != null && key.equalsIgnoreCase(Constants.MCP_ENABLED)) {
						mcpFromUI = true;
					}
				}
				if (secretStore != null) {
					properties.put(Constants.ENGINE, engineId);
					properties.put(Constants.ENGINE_ALIAS, engineName);
					properties.put(Constants.ENGINE_TYPE, className);
					writeEngineSecrets(secretStore, engineType, engineId, engineName, properties);
				} else {
					for (String key : properties.keySet()) {
						writeSmssProperty(bufferedWriter, key.toUpperCase(), properties.get(key));
					}
				}
			}

			// if UI is not sending, we set as default
			if (!pipelineFromUI) {
				writeSmssProperty(bufferedWriter, IEngine.PIPELINE, "pipeline.json");
			}
			if (!mcpFromUI) {
				writeSmssProperty(bufferedWriter, Constants.MCP_ENABLED, false);
			}
		} catch (IOException e) {
			classLogger.error("Failed to write engine smss file for engine {}", Utility.cleanLogString(engineName), e);
			throw new IOException("Could not generate temporary smss file for model", e);
		}

		return engineTempSmss;
	}

	/**
	 * Remove the {@link #RESERVED_DETAILS}, in any case, from engine details before
	 * they are written to an smss file or the secret store. A later line of an smss
	 * file wins over an earlier one with the same key, so a detail by one of these
	 * names would replace the value the server wrote.
	 *
	 * @param details the engine details sent by the caller
	 */
	static void removeReservedDetails(Map<String, Object> details) {
		details.keySet().removeIf(key -> key != null && RESERVED_DETAILS.contains(key.toUpperCase(Locale.ENGLISH)));
	}

	/**
	 * Saves the settings of an engine in the secret store.
	 *
	 * @param secretStore the secret store
	 * @param engineType  the type of the engine
	 * @param engineId    the id of the engine
	 * @param engineName  the name of the engine
	 * @param properties  the settings by their name
	 * @throws IOException when the secret store did not save them
	 */
	private static void writeEngineSecrets(ISecrets secretStore, IEngine.CATALOG_TYPE engineType, String engineId,
			String engineName, Map<String, Object> properties) throws IOException {
		if (!secretStore.writeEngineSecrets(engineType, engineId, engineName, properties)) {
			throw new IOException("The secret store did not save the settings of engine " + engineId);
		}
	}

	/**
	 * Writes one setting as a line of an smss file.
	 *
	 * @param bufferedWriter the smss file
	 * @param key            the name of the setting
	 * @param value          the value, or null for an empty one
	 * @throws IOException when the line cannot be written
	 */
	private static void writeSmssProperty(BufferedWriter bufferedWriter, String key, Object value) throws IOException {
		bufferedWriter.write(PropertiesTextParser.format(key, value) + "\n");
	}

	/**
	 * Finds the path of the temporary smss file of an engine, which is beside the
	 * engine folder.
	 *
	 * @param engineType the type of the engine, which picks the base folder
	 * @param engineId   the id of the engine
	 * @param engineName the name of the engine, or null
	 * @return the path
	 * @throws IllegalArgumentException when the id or the name is not a single safe
	 *                                  path segment
	 */
	private static String getEngineTempSmssLoc(IEngine.CATALOG_TYPE engineType, String engineId, String engineName) {
		// the id and name come from callers and remote APIs, so the file has to stay
		// in the engine folder; each is checked on its own, since the unique name
		// normalizes away segments such as ..
		Utility.requireSafePathSegment(engineId, "engine id");
		if (engineName != null) {
			Utility.requireSafePathSegment(engineName, "engine name");
		}
		return Utility.childPath(EngineUtility.getLocalEngineBaseDirectory(engineType),
				SmssUtilities.getUniqueName(engineName, engineId) + ".temp", "engine name");
	}

	/**
	 * Writes what identifies an engine: its id, its name, the name to show and its
	 * class.
	 *
	 * @param bufferedWriter the smss file
	 * @param engineId       the id of the engine
	 * @param engineName     the name of the engine
	 * @param className      the class of the engine
	 * @param newLine        the line break
	 * @param tab            not used
	 * @throws IOException when a line cannot be written
	 */
	private static void writeDefaultEngineSettings(BufferedWriter bufferedWriter, String engineId, String engineName,
			String className, final String newLine, final String tab) throws IOException {
		bufferedWriter.write("#Base Properties" + newLine);
		writeSmssProperty(bufferedWriter, Constants.ENGINE, engineId);
		writeSmssProperty(bufferedWriter, Constants.ENGINE_ALIAS, engineName);
		writeSmssProperty(bufferedWriter, Constants.ENGINE_DISPLAY_NAME, engineName);
		writeSmssProperty(bufferedWriter, Constants.ENGINE_TYPE, className);
	}

	/**
	 * Writes what identifies a database: what
	 * {@link #writeDefaultEngineSettings(BufferedWriter, String, String, String, String, String)}
	 * writes, and the name of its OWL file.
	 *
	 * @param bufferedWriter the smss file
	 * @param databaseId     the id of the database
	 * @param databaseName   the name of the database
	 * @param owlFile        the OWL of the database
	 * @param className      the class of the engine
	 * @param newLine        the line break
	 * @param tab            not used
	 * @throws IOException when a line cannot be written
	 */
	private static void writeDefaultDatabaseSettings(BufferedWriter bufferedWriter, String databaseId,
			String databaseName, File owlFile, String className, final String newLine, final String tab)
			throws IOException {
		writeDefaultEngineSettings(bufferedWriter, databaseId, databaseName, className, newLine, tab);
		// write owl
		writeSmssProperty(bufferedWriter, Constants.OWL, owlFile.getName());
	}

	/*
	 * Below methods pertain to the insights database
	 */

	/**
	 * Puts the name of a database or project in front of the name of an insight.
	 *
	 * @param databaseOrProjectName the name of the database or project
	 * @param baseName              the name of the insight
	 * @return both names with a dash between them
	 */
	public static String getInsightName(String databaseOrProjectName, String baseName) {
		return databaseOrProjectName + " - " + baseName;
	}

	/**
	 * Puts the name of a database or project in front of the name of an insight, as
	 * {@link #getInsightName(String, String)} does.
	 *
	 * @param databaseOrProjectName the name of the database or project
	 * @param tableName             not used
	 * @param baseName              the name of the insight
	 * @return both names with a dash between them
	 */
	public static String getInsightName(String databaseOrProjectName, String tableName, String baseName) {
		return databaseOrProjectName + " - " + baseName;
	}

	/**
	 * Adds an insight to a project that explores one instance of a database. It is
	 * made from the file ExploreInstanceDefaultWidget.json in the base folder, and
	 * committed to the version history of the project.
	 *
	 * @param projectId     the id of the project
	 * @param projectName   the name of the project
	 * @param databaseId    the id of the database
	 * @param databaseName  the name of the database, which the insight is named
	 *                      after
	 * @param insightEngine the insights database of the project
	 * @return the id, recipe, name and schema name of the insight, by the keys of
	 *         this class
	 * @throws IllegalArgumentException when the file is missing or the insight
	 *                                  cannot be added
	 */
	public static Map<String, Object> addExploreInstanceInsight(String projectId, String projectName, String databaseId,
			String databaseName, IRDBMSEngine insightEngine) {
		InsightAdministrator admin = new InsightAdministrator(insightEngine);
		String exploreLoc = DIHelper.getInstance().getProperty(Constants.BASE_FOLDER) + DIR_SEPARATOR
				+ "ExploreInstanceDefaultWidget.json";
		File exploreF = new File(exploreLoc);
		if (exploreF.exists()) {
			String newPixel = "META | AddPanel(0); META | Panel ( 0 ) | SetPanelView ( \"param\" , \"<encode> {\"json\":";
			try {
				newPixel += new String(Files.readAllBytes(exploreF.toPath())).replaceAll("\n|\r|\t", "")
						.replaceAll("\\s\\s+", "").replace("<<ENGINE>>", databaseId);
				newPixel += "} </encode>\" ) ;";
				List<String> pixelRecipeToSave = new ArrayList<>();
				pixelRecipeToSave.add(newPixel);
				String insightName = getInsightName(databaseName, EXPLORE_INSIGHT_INSIGHT_NAME);
				boolean global = true;
				boolean cacheable = Utility.getApplicationCacheInsight();
				int cacheMinutes = Utility.getApplicationCacheInsightMinutes();
				boolean cacheEncrypt = Utility.getApplicationCacheEncrypt();
				String cacheCron = Utility.getApplicationCacheCron();
				ZonedDateTime cachedOn = null;
				String description = null;
				List<String> tags = null;
				String schemaName = SecurityInsightUtils.makeInsightSchemaNameUnique(projectId, insightName);

				String insightId = admin.addInsight(insightName, EXPLORE_INSIGHT_LAYOUT, pixelRecipeToSave, global,
						cacheable, cacheMinutes, cacheCron, cachedOn, cacheEncrypt, schemaName);
				// write recipe to file
				MosfetSyncHelper.makeMosfitFile(projectId, projectName, insightId, insightName, EXPLORE_INSIGHT_LAYOUT,
						pixelRecipeToSave, global, cacheable, cacheMinutes, cacheCron, cachedOn, cacheEncrypt,
						description, tags, schemaName);
				// add the git here
				String gitFolder = AssetUtility.getProjectVersionFolder(projectName, projectId);
				List<String> files = new ArrayList<>();
				files.add(insightId + "/" + MosfetFile.RECIPE_FILE);
				GitRepoUtils.addSpecificFiles(gitFolder, files);
				GitRepoUtils.commitAddedFiles(gitFolder,
						GitUtils.getDateMessage("Saved " + insightName + " insight on"));

				Map<String, Object> retMap = new HashMap<>();
				retMap.put(INSIGHT_ID_KEY, insightId);
				retMap.put(RECIPE_ID_KEY, pixelRecipeToSave);
				retMap.put(INSIGHT_NAME_KEY, insightName);
				retMap.put(SCHEMA_NAME_KEY, schemaName);
				return retMap;
			} catch (Exception e) {
				classLogger.error("Failed to add explore instance insight for database {}",
						Utility.cleanLogString(databaseName), e);
				throw new IllegalArgumentException(
						"Unable to add the insight that explores an instance of " + databaseName, e);
			}
		}
		throw new IllegalArgumentException("Unable to add the insight that explores an instance of " + databaseName
				+ " because this server does not have ExploreInstanceDefaultWidget.json");
	}

	/**
	 * Adds an insight to a project that shows how much its insights are used, and
	 * commits it to the version history of the project.
	 *
	 * @param projectId     the id of the project
	 * @param projectName   the name of the project
	 * @param insightEngine the insights database of the project
	 * @return the id, recipe, name and schema name of the insight, by the keys of
	 *         this class
	 * @throws IllegalArgumentException when the insight cannot be added
	 */
	public static Map<String, Object> addInsightUsageStats(String projectId, String projectName,
			IRDBMSEngine insightEngine) {
		InsightAdministrator admin = new InsightAdministrator(insightEngine);
		List<String> pixelRecipeToSave = new ArrayList<>();
		pixelRecipeToSave.add("AddPanel(panel = [ 0 ] , sheet = [ \"0\" ] );");
		pixelRecipeToSave.add("Panel ( 0 ) | AddPanelConfig ( config = [ { \"type\" : \"golden\" } ] );");
		pixelRecipeToSave.add(
				"Panel ( 0 ) | SetPanelView ( \"visualization\" , \"<encode>{\"type\":\"echarts\"}</encode>\" ) ;");
		pixelRecipeToSave.add(
				"useageFrame = InsightUsageStatistics ( project = [ \"" + projectId + "\" ] , panel = [ \"0\" ] ) ;");
		pixelRecipeToSave.add(
				"Frame(useageFrame) | QueryAll() | AutoTaskOptions(panel = [ \"0\" ] , layout = [ \"GRID\" ] ) | Collect(-1);");
		pixelRecipeToSave.add(
				"SetInsightConfig({\"panels\":{\"0\":{\"config\":{\"type\":\"golden\",\"backgroundColor\":\"\",\"opacity\":100}}},\"sheets\":{\"0\":{\"golden\":{\"content\":[{\"type\":\"row\",\"content\":[{\"type\":\"stack\",\"activeItemIndex\":0,\"width\":100,\"content\":[{\"type\":\"component\",\"componentName\":\"panel\",\"componentState\":{\"panelId\":\"0\"}}]}]}]}}},\"sheet\":\"0\"});");
		try {
			boolean global = true;
			boolean cacheable = Utility.getApplicationCacheInsight();
			int cacheMinutes = Utility.getApplicationCacheInsightMinutes();
			boolean cacheEncrypt = Utility.getApplicationCacheEncrypt();
			String cacheCron = Utility.getApplicationCacheCron();
			ZonedDateTime cachedOn = null;
			String description = null;
			List<String> tags = null;
			String schemaName = SecurityInsightUtils.makeInsightSchemaNameUnique(projectId,
					INSIGHT_USAGE_STATS_INSIGHT_NAME);

			String insightId = admin.addInsight(INSIGHT_USAGE_STATS_INSIGHT_NAME, INSIGHT_USAGE_STATS_LAYOUT,
					pixelRecipeToSave, global, cacheable, cacheMinutes, cacheCron, cachedOn, cacheEncrypt, schemaName);
			// write recipe to file
			MosfetSyncHelper.makeMosfitFile(projectId, projectName, insightId, INSIGHT_USAGE_STATS_INSIGHT_NAME,
					INSIGHT_USAGE_STATS_LAYOUT, pixelRecipeToSave, global, cacheable, cacheMinutes, cacheCron, cachedOn,
					cacheEncrypt, description, tags, schemaName);
			// add the git here
			String gitFolder = AssetUtility.getProjectVersionFolder(projectName, projectId);
			List<String> files = new ArrayList<>();
			files.add(insightId + "/" + MosfetFile.RECIPE_FILE);
			GitRepoUtils.addSpecificFiles(gitFolder, files);
			GitRepoUtils.commitAddedFiles(gitFolder,
					GitUtils.getDateMessage("Saved " + INSIGHT_USAGE_STATS_INSIGHT_NAME + " insight on"));

			Map<String, Object> retMap = new HashMap<>();
			retMap.put(INSIGHT_ID_KEY, insightId);
			retMap.put(RECIPE_ID_KEY, pixelRecipeToSave);
			retMap.put(INSIGHT_NAME_KEY, INSIGHT_USAGE_STATS_INSIGHT_NAME);
			retMap.put(SCHEMA_NAME_KEY, schemaName);
			return retMap;
		} catch (Exception e) {
			classLogger.error("Failed to add insight usage stats insight for project {}",
					Utility.cleanLogString(projectName), e);
			throw new IllegalArgumentException("Unable to add the insight usage statistics to " + projectName, e);
		}
	}

	/**
	 * Adds an insight to a project that edits the rows of a database in a grid, and
	 * commits it to the version history of the project.
	 *
	 * @param projectId     the id of the project
	 * @param projectName   the name of the project
	 * @param databaseId    the id of the database
	 * @param databaseName  the name of the database, which the insight is named
	 *                      after
	 * @param insightEngine the insights database of the project
	 * @return the id, recipe, name and schema name of the insight, by the keys of
	 *         this class
	 * @throws IllegalArgumentException when the insight cannot be added
	 */
	public static Map<String, Object> addGridDeltaInsight(String projectId, String projectName, String databaseId,
			String databaseName, IRDBMSEngine insightEngine) {
		InsightAdministrator admin = new InsightAdministrator(insightEngine);
		List<String> pixelRecipeToSave = new ArrayList<>();
		pixelRecipeToSave
				.add("META | AddPanel(0); META | Panel(0) | SetPanelView(\"grid-delta\",\"<encode>{\"database\":\""
						+ databaseId + "\"}</encode>\");");
		String insightName = getInsightName(databaseName, GRID_DELTA_INSIGHT_NAME);
		// write recipe to file
		try {
			boolean global = true;
			boolean cacheable = Utility.getApplicationCacheInsight();
			int cacheMinutes = Utility.getApplicationCacheInsightMinutes();
			boolean cacheEncrypt = Utility.getApplicationCacheEncrypt();
			String cacheCron = Utility.getApplicationCacheCron();
			ZonedDateTime cachedOn = null;
			String description = null;
			List<String> tags = null;
			String schemaName = SecurityInsightUtils.makeInsightSchemaNameUnique(projectId, insightName);

			String insightId = admin.addInsight(insightName, GRID_DELTA_LAYOUT, pixelRecipeToSave, global, cacheable,
					cacheMinutes, cacheCron, cachedOn, cacheEncrypt, schemaName);
			MosfetSyncHelper.makeMosfitFile(projectId, projectName, insightId, insightName, GRID_DELTA_LAYOUT,
					pixelRecipeToSave, global, cacheable, cacheMinutes, cacheCron, cachedOn, cacheEncrypt, description,
					tags, schemaName);
			// add the insight to git
			String gitFolder = AssetUtility.getProjectVersionFolder(projectName, projectId);
			List<String> files = new ArrayList<>();
			files.add(insightId + "/" + MosfetFile.RECIPE_FILE);
			GitRepoUtils.addSpecificFiles(gitFolder, files);
			GitRepoUtils.commitAddedFiles(gitFolder, GitUtils.getDateMessage("Saved " + insightName + " insight on"));

			Map<String, Object> retMap = new HashMap<>();
			retMap.put(INSIGHT_ID_KEY, insightId);
			retMap.put(RECIPE_ID_KEY, pixelRecipeToSave);
			retMap.put(INSIGHT_NAME_KEY, insightName);
			retMap.put(SCHEMA_NAME_KEY, schemaName);
			return retMap;
		} catch (Exception e) {
			classLogger.error("Failed to add grid delta insight for database {}", Utility.cleanLogString(databaseName),
					e);
			throw new IllegalArgumentException("Unable to add the insight that edits the rows of " + databaseName, e);
		}
	}

	/**
	 * Adds an insight to a project with a form that inserts a row into the first
	 * table of a database, and commits it to the version history of the project.
	 * The form has every column, in alphabetical order.
	 *
	 * @param projectId     the id of the project that gets the insight
	 * @param projectName   the name of the project
	 * @param databaseId    the id of the database
	 * @param databaseName  the name of the database
	 * @param insightEngine the insights database of the project
	 * @return the id, recipe, name and schema name of the insight, by the keys of
	 *         this class; null when it cannot be added, which is logged
	 * @throws java.util.NoSuchElementException when the database has no table
	 */
	public static Map<String, Object> addInsertFormInsight(String projectId, String projectName, String databaseId,
			String databaseName, IRDBMSEngine insightEngine) {
		InsightAdministrator admin = new InsightAdministrator(insightEngine);
		Map<String, Map<String, SemossDataType>> metamodel = getExistingMetamodel(
				Utility.getDatabase(databaseId).getOWLEngineFactory().getReadOWL());
		// assuming single sheet
		String sheetName = metamodel.keySet().iterator().next();
		String insightName = getInsightFormSheetName(sheetName);
		String[] headers = new TreeSet<>(metamodel.get(sheetName).keySet()).toArray(new String[] {});
		Gson gson = GsonUtility.getDefaultGson();
		String newPixel = "META | AddPanel(0); META | Panel(0) | SetPanelView(\"" + INSERT_FORM_LAYOUT
				+ "\", \"<encode>{\"json\":" + gson.toJson(createInsertForm(databaseId, metamodel, headers))
				+ "}</encode>\");";
		List<String> pixelRecipeToSave = new ArrayList<>();
		pixelRecipeToSave.add(newPixel);
		try {
			boolean global = true;
			boolean cacheable = Utility.getApplicationCacheInsight();
			int cacheMinutes = Utility.getApplicationCacheInsightMinutes();
			boolean cacheEncrypt = Utility.getApplicationCacheEncrypt();
			String cacheCron = Utility.getApplicationCacheCron();
			ZonedDateTime cachedOn = null;
			String description = null;
			List<String> tags = null;
			String schemaName = SecurityInsightUtils.makeInsightSchemaNameUnique(projectId, insightName);

			String insightId = admin.addInsight(insightName, INSERT_FORM_LAYOUT, pixelRecipeToSave, global, cacheable,
					cacheMinutes, cacheCron, cachedOn, cacheEncrypt, schemaName);
			insightEngine.commit();
			// write recipe to file
			MosfetSyncHelper.makeMosfitFile(projectId, projectName, insightId, insightName, INSERT_FORM_LAYOUT,
					pixelRecipeToSave, global, cacheable, cacheMinutes, cacheCron, cachedOn, cacheEncrypt, description,
					tags, schemaName);
			// add the insight to git
			String gitFolder = AssetUtility.getProjectVersionFolder(projectName, projectId);
			List<String> files = new ArrayList<>();
			files.add(insightId + "/" + MosfetFile.RECIPE_FILE);
			GitRepoUtils.addSpecificFiles(gitFolder, files);
			GitRepoUtils.commitAddedFiles(gitFolder, GitUtils.getDateMessage("Saved " + insightName + " insight on"));

			Map<String, Object> retMap = new HashMap<>();
			retMap.put(INSIGHT_ID_KEY, insightId);
			retMap.put(RECIPE_ID_KEY, pixelRecipeToSave);
			retMap.put(INSIGHT_NAME_KEY, insightName);
			retMap.put(SCHEMA_NAME_KEY, schemaName);
			return retMap;
		} catch (Exception e) {
			classLogger.error("Failed to add insert form insight (auto-headers) for database {}",
					Utility.cleanLogString(databaseName), e);
		}

		return null;
	}

	/**
	 * Gives the name of the insight with the insert form of a sheet.
	 *
	 * @param sheetName the sheet
	 * @return the name, with the sheet in upper case
	 */
	public static String getInsightFormSheetName(String sheetName) {
		// sheetNames are inserted as tables all caps
		return "Insert Into " + sheetName.toUpperCase() + " Form";
	}

	/**
	 * Reads the tables of an OWL and the type of each of their columns. A column
	 * without a type is read as text. When the OWL cannot be read, the failure is
	 * logged and the tables read up to there are given.
	 *
	 * @param helper the OWL
	 * @return the type of each column by its name, by table
	 */
	public static Map<String, Map<String, SemossDataType>> getExistingMetamodel(AbstractOWLEngine helper) {
		List<String> conceptsList = helper.getPhysicalConcepts();
		Map<String, Map<String, SemossDataType>> existingMetaModel = new HashMap<>();

		try {
			for (String conceptPhysicalUri : conceptsList) {
				// so grab the conceptual name
				String conceptName = helper.getPixelSelectorFromPhysicalUri(conceptPhysicalUri);
				// and grab its properties
				List<String> properties = helper.getPropertyUris4PhysicalUri(conceptPhysicalUri);

				Map<String, SemossDataType> propMap = new HashMap<>();
				for (String prop : properties) {
					// grab the conceptual name
					String propertyPixelName = helper.getPixelSelectorFromPhysicalUri(prop);
					String owlType = helper.getDataTypes(prop);
					SemossDataType type = null;
					if (owlType != null) {
						owlType = owlType.replace("TYPE:", "");
						type = SemossDataType.convertStringToDataType(owlType);
					} else {
						// something is weird that you have no type
						// lets assume you are a string
						type = SemossDataType.STRING;
					}
					// property conceptual uris are always /Column/Table
					String propertyConceptualName = propertyPixelName.split("__")[1];
					propMap.put(propertyConceptualName, type);
				}
				existingMetaModel.put(conceptName, propMap);
			}
		} catch (Exception e) {
			classLogger.error("Failed to read the tables and columns of the OWL", e);
		}
		return existingMetaModel;
	}

	/**
	 * Describes a form that inserts a row into a table: an input for each column,
	 * by its type, and the pixel that inserts the values.
	 *
	 * @param databaseId        the id of the database
	 * @param existingMetamodel the type of each column by its name, by table; only
	 *                          the first table is used
	 * @param headers           the columns of the form, in order; a column that the
	 *                          table does not have is left out
	 * @return the form, with the keys js, css, pixel, html and data
	 */
	public static Map<String, Object> createInsertForm(String databaseId,
			Map<String, Map<String, SemossDataType>> existingMetamodel, String[] headers) {
		Map<String, Object> formMap = new HashMap<>();
		formMap.put("js", new ArrayList<>());
		formMap.put("css", new ArrayList<>());
		// assuming this is a flat table so there is only one concept
		String conceptualName = existingMetamodel.keySet().iterator().next();
		Map<String, SemossDataType> propMap = existingMetamodel.get(conceptualName);
		List<String> propertyList = new ArrayList<String>();
		// order params by header order
		for (String header : headers) {
			if (propMap.containsKey(header)) {
				propertyList.add(header);
			}
		}

		// create values and into strings for query
		StringBuilder intoString = new StringBuilder();
		StringBuilder valuesString = new StringBuilder();
		for (int i = 0; i < propertyList.size(); i++) {
			String property = propertyList.get(i);
			intoString.append(conceptualName + "__" + property);
			valuesString.append("(<" + property + ">)");
			if (i < propertyList.size() - 1) {
				intoString.append(",");
				valuesString.append(",");
			}
		}
		// create insert pixel map
		Map<String, Object> pixelMap = new HashMap<>();
		Map<String, Object> insertMap = new HashMap<>();
		insertMap.put("name", "Insert");
		insertMap.put("pixel", "Database(database=[\"" + databaseId + "\"]) | Insert (into=[" + intoString
				+ "], values=[" + valuesString + "]);");
		pixelMap.put("Insert", insertMap);

		formMap.put("pixel", pixelMap);

		StringBuilder htmlSb = new StringBuilder();
		Map<String, Object> dataMap = new HashMap<>();
		for (int i = 0; i < propertyList.size(); i++) {
			String property = propertyList.get(i);
			htmlSb.append(FormUtility.getTextComponent(property));
			SemossDataType propType = propMap.get(property);
			// build html based on input component
			if (propType == SemossDataType.DATE) {
				htmlSb.append(FormUtility.getDatePickerComponent(property));
			} else if (Utility.isNumericType(propType.toString())) {
				htmlSb.append(FormUtility.getNumberPickerComponent(property));
			} else if (propType == SemossDataType.STRING) {
				htmlSb.append(FormUtility.getTypeAheadComponent(property));
			}

			// build data property map for data binding
			Map<String, Object> propertyMap = new HashMap<>();
			propertyMap.put("defaultValue", "");
			propertyMap.put("options", new ArrayList<>());
			propertyMap.put("name", property);
			propertyMap.put("dependsOn", new ArrayList<>());
			propertyMap.put("required", true);
			propertyMap.put("autoPopulate", false);
			Map<String, Object> configMap = new HashMap<>();
			configMap.put("table", conceptualName);
			Map<String, Object> appMap = new HashMap<>();
			appMap.put("value", databaseId);
			configMap.put("app", appMap);
			propertyMap.put("config", configMap);
			propertyMap.put("pixel", "");

			// adding pixel data binding for non-numeric values
			if (propType == SemossDataType.STRING) {
				String pixel = "Database( database=[\"" + databaseId + "\"] )|" + "Select(" + conceptualName + "__"
						+ property + ").as([" + property + "])| Collect(-1);";
				propertyMap.put("pixel", pixel);
			} else if (Utility.isNumericType(propType.toString())) {
				propertyMap.put("defaultValue", "0");
			}
			dataMap.put(property, propertyMap);
		}
		htmlSb.append(FormUtility.getSubmitComponent("Insert"));
		formMap.put("html", htmlSb.toString());
		formMap.put("data", dataMap);
		return formMap;
	}

	/**
	 * Describes the form that edits the rows of a table: which columns are read
	 * only, and what a value has to look like for its type.
	 *
	 * @param appId   the database of the table
	 * @param concept the table
	 * @param propMap the type of each column by its name
	 * @return the database, the table, and the settings of each column
	 */
	public static Map<String, Object> createUpdateMap(String appId, String concept,
			Map<String, SemossDataType> propMap) {
		Map<String, Object> updateMap = new HashMap<>();
		updateMap.put("database", appId);
		updateMap.put("table", concept);
		// config map
		Map<String, Object> configMap = new HashMap<>();
		for (String property : propMap.keySet()) {

			Map<String, Object> configPropMap = new HashMap<>();

			SemossDataType type = propMap.get(property);
			boolean readOnly = false;
			if (property.equals(concept)) {
				// assume this is the auto generated column
				// users should not modify this
				readOnly = true;
			}
			configPropMap.put("read-only", readOnly);
			if (type == SemossDataType.DOUBLE) {
				List<String> validationList = new ArrayList<>();
				String regex = "^\\d+(\\.\\d*)?$";
				validationList.add(regex);
				configPropMap.put("validation", validationList);
			} else if (type == SemossDataType.INT) {
				List<String> validationList = new ArrayList<>();
				String regex = "^\\d*$";
				validationList.add(regex);
				configPropMap.put("validation", validationList);
			} else if (type == SemossDataType.DATE) {
				// yyyy-mm-dd
				List<String> validationList = new ArrayList<>();
				String regex = "^\\d{4}-\\d{2}-\\d{2}$";
				validationList.add(regex);
				configPropMap.put("validation", validationList);
			}
			configMap.put(property, configPropMap);
		}
		updateMap.put("config", configMap);
		return updateMap;
	}

	/**
	 * Opens a CSV file for reading.
	 *
	 * @param filePath     the path of the file
	 * @param delimiter    the text between two values, of which the first character
	 *                     is used
	 * @param dataTypesMap the columns to read, by the type of each, or null or
	 *                     empty for every column
	 * @param newHeaders   the header to use for each header of the file, or null or
	 *                     empty for the ones in the file
	 * @return the open file, which the caller has to clear
	 */
	public static CSVFileHelper getHelper(final String filePath, final String delimiter,
			Map<String, String> dataTypesMap, Map<String, String> newHeaders) {
		CSVFileHelper csvHelper = new CSVFileHelper();
		csvHelper.setDelimiter(delimiter.charAt(0));
		csvHelper.parse(filePath);

		// if the user has cleaned any headers
		if (newHeaders != null && !newHeaders.isEmpty()) {
			csvHelper.modifyCleanedHeaders(newHeaders);
		}

		// specify the columns to use
		// default will include all
		if (dataTypesMap != null && !dataTypesMap.isEmpty()) {
			Set<String> headersToUse = new TreeSet<String>(dataTypesMap.keySet());
			csvHelper.parseColumns(headersToUse.toArray(new String[] {}));
		}
		return csvHelper;
	}

	/**
	 * Finds the type of each column of a CSV file. Without types from the caller
	 * they are predicted from the values of the file.
	 *
	 * @param helper                the open file
	 * @param dataTypesMap          the type of each column by its header, or null
	 *                              or empty to predict the types
	 * @param additionalDataTypeMap more on the type of a column, such as the format
	 *                              of a date, by its header, or null or empty for
	 *                              none; replaced when the types are predicted
	 * @return three arrays with one entry per column: the headers as String[], the
	 *         types as SemossDataType[], and the additional types as String[], with
	 *         null for a column that has none
	 */
	public static Object[] getHeadersAndTypes(CSVFileHelper helper, Map<String, String> dataTypesMap,
			Map<String, String> additionalDataTypeMap) {
		String[] headers = helper.getHeaders();
		int numHeaders = headers.length;
		// we want types
		// and we want additional types
		SemossDataType[] types = new SemossDataType[numHeaders];
		String[] additionalTypes = new String[numHeaders];

		// get the types
		if (dataTypesMap == null || dataTypesMap.isEmpty()) {
			Map[] retMap = FileHelperUtil.generateDataTypeMapsFromPrediction(headers, helper.predictTypes());
			dataTypesMap = retMap[0];
			additionalDataTypeMap = retMap[1];
		}

		for (int i = 0; i < numHeaders; i++) {
			types[i] = SemossDataType.convertStringToDataType(dataTypesMap.get(headers[i]));
		}

		// get additional type information
		if (additionalDataTypeMap != null && !additionalDataTypeMap.isEmpty()) {
			for (int i = 0; i < numHeaders; i++) {
				additionalTypes[i] = additionalDataTypeMap.get(headers[i]);
			}
		}

		return new Object[] { headers, types, additionalTypes };
	}

	/**
	 * Saves how a CSV file was read into a database as a JSON file in the assets
	 * folder of the database, named after both and the current time.
	 *
	 * @param databaseId   the id of the database
	 * @param databaseName the name of the database
	 * @param csvFilePath  the path of the CSV file
	 * @param metamodel    the metamodel to save
	 * @return true when the file was saved, false when it could not be written,
	 *         which is logged
	 */
	public static boolean createPropFile(String databaseId, String databaseName, String csvFilePath,
			Map<String, Object> metamodel) {
		String csvFileName = new File(csvFilePath).getName().replace(".csv", "");
		Date currDate = Calendar.getInstance().getTime();
		SimpleDateFormat sdf = new SimpleDateFormat("yyMMddHHmmssZ");
		String dateName = sdf.format(currDate);
		String dbFolderPath = EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.DATABASE, databaseId,
				databaseName);
		String metaModelFilePath = dbFolderPath + DIR_SEPARATOR + databaseName + "_" + csvFileName + "_" + dateName
				+ "_PROP.json";
		Gson gson = new GsonBuilder().setPrettyPrinting().create();
		String json = gson.toJson(metamodel);
		// create file
		File f = new File(Utility.normalizePath(metaModelFilePath));
		try {
			f.getParentFile().mkdirs();
			// write json to file
			FileUtils.writeStringToFile(f, json, StandardCharsets.UTF_8);
		} catch (IOException e1) {
			classLogger.error("Failed to write metamodel prop file at {}", Utility.cleanLogString(metaModelFilePath),
					e1);
			return false;
		}
		return true;
	}

	/**
	 * Gives what the catalog shows for an engine, for the reactors that make one to
	 * return.
	 *
	 * @param user     the user, who has to have access to the engine
	 * @param engineId the id of the engine
	 * @return the details of the engine by their name
	 * @throws IndexOutOfBoundsException when the user has no access to the engine
	 */
	public static Map<String, Object> getEngineReturnData(User user, String engineId) {
		List<Map<String, Object>> baseInfo = SecurityEngineUtils.getUserEngineList(user, engineId, null);
		Map<String, Object> retMap = baseInfo.get(0);
		return retMap;
	}

	/**
	 * Gives what the catalog shows for a project, for the reactors that make one to
	 * return.
	 *
	 * @param user      the user, who has to have access to the project
	 * @param projectId the id of the project
	 * @return the details of the project by their name
	 * @throws IndexOutOfBoundsException when the user has no access to the project
	 */
	public static Map<String, Object> getProjectReturnData(User user, String projectId) {
		List<Map<String, Object>> baseInfo = SecurityProjectUtils.getUserProjectList(user, projectId);
		Map<String, Object> retMap = baseInfo.get(0);
		return retMap;
	}
}
