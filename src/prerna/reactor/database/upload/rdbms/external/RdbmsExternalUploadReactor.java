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
package prerna.reactor.database.upload.rdbms.external;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import org.apache.commons.io.FileUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.vocabulary.RDFS;

import com.google.common.io.Files;

import prerna.algorithm.api.SemossDataType;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.CatalogAdminSettings.Resource;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.SmssFileSettingsGuard;
import prerna.engine.impl.owl.WriteOWLEngine;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.reactor.AbstractReactor;
import prerna.reactor.database.upload.rdbms.RDBMSEngineCreationHelper;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.EngineSyncUtility;
import prerna.util.UploadInputUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.H2FileCheck;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * Adds an external database, which is reached through JDBC, to the platform. It
 * creates a new database entry from connection details and a metamodel, or
 * updates the metamodel of an existing entry. The data stays in the external
 * database, and only its metadata is stored here. When the host is a file in
 * the insight folder, the file is moved into the folder of the new database.
 * <p>
 * The parameters are {@code conDetails}, a map with the connection details of a
 * new database, {@code database}, the name of the new database or the id of the
 * existing one, {@code metamodel}, a map with the {@code tables} and the
 * {@code relationships}, and {@code existing}, which is true to update an
 * existing database.
 * <p>
 * Returns a map with the details of the database.
 */
public class RdbmsExternalUploadReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(RdbmsExternalUploadReactor.class);

	private static final String DIR_SEPARATOR = java.nio.file.FileSystems.getDefault().getSeparator();
	private static final String CLASS_NAME = RdbmsExternalUploadReactor.class.getName();

	/**
	 * The optional JDBC settings, which are checked and stored apart from the other
	 * connection details.
	 */
	private static final String[] JDBC_CONSTANTS = { Constants.USE_CONNECTION_POOLING, Constants.POOL_MIN_SIZE,
			Constants.POOL_MAX_SIZE, Constants.CONNECTION_QUERY_TIMEOUT, Constants.FETCH_SIZE };

	// we need to define some variables that are stored at the class level
	// so that we can properly account for cleanup if errors occur
	protected transient Logger logger;
	protected transient String databaseId;
	protected transient String databaseName;
	protected transient IDatabaseEngine database;
	/** The folder of the new database. */
	protected transient File databaseFolder;
	/**
	 * The settings file of the new database while it is being created. Its name
	 * ends with .temp.
	 */
	protected transient File tempSmss;
	/**
	 * The final settings file of the new database, made once the creation
	 * succeeded.
	 */
	protected transient File smssFile;

	/**
	 * Whether the upload failed, in which case the files of a new database are
	 * deleted.
	 */
	protected transient boolean error = false;

	/**
	 * Creates the reactor and sets its parameters: the connection details, the
	 * database, the metamodel and the flag for an existing database.
	 */
	public RdbmsExternalUploadReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.CONNECTION_DETAILS.getKey(), UploadInputUtility.DATABASE,
				UploadInputUtility.METAMODEL, ReactorKeysEnum.EXISTING.getKey() };
	}

	/**
	 * Checks the rights of the user, then creates a new database or updates the
	 * metadata of an existing one. In a cluster, the result is sent to cloud
	 * storage. When the creation of a new database fails, everything that was made
	 * for it is deleted. A failure during the creation or update is thrown as a
	 * {@link SemossPixelException}.
	 */
	@Override
	public NounMetadata execute() {
		this.logger = getLogger(this.getClass().getName());
		User user = requireUser();

		// throw error is user doesn't have rights to publish new databases
		if (AbstractSecurityUtils.adminSetPublisher() && !SecurityQueryUtils.userIsPublisher(this.insight.getUser())) {
			throwUserNotPublisherError();
		}

		// When adding databases is kept for admins, a user who is not an admin is
		// refused here, for an update of an existing database as well as a new one
		if (CatalogAdminSettings.adminOnly(Resource.DATABASE, Operation.ADD) && !SecurityAdminUtils.userIsAdmin(user)) {
			throwFunctionalityOnlyExposedForAdminsError();
		}

		organizeKeys();
		// With existing set, the database key is the id of an existing JDBC
		// database; otherwise it is the name for the new database
		String databaseId = UploadInputUtility.getEngineNameOrId(this.store,
				this.keyValue.get(ReactorKeysEnum.DATABASE.getKey()));
		String userPassedExisting = this.keyValue.get(this.keysToGet[3]);
		boolean existingDatabase = Boolean.parseBoolean(userPassedExisting);
		IRDBMSEngine nativeDatabase = null;

		// The condition also trims the id, and the trimmed id is used from here on
		if (existingDatabase && databaseId != null && !(databaseId = databaseId.trim()).isEmpty()) {
			IDatabaseEngine database = Utility.getDatabase(databaseId);
			if (database instanceof IRDBMSEngine) {
				nativeDatabase = (IRDBMSEngine) database;
			} else {
				throw new IllegalArgumentException("Database must be a valid JDBC database");
			}
		}
		// if user enters existing=true and the database doesn't exist
		if (existingDatabase && nativeDatabase == null) {
			throw new IllegalArgumentException("Database " + databaseId + " does not exist");
		}

		if (existingDatabase) {
			// An update needs edit access to the database
			if (!SecurityEngineUtils.userCanEditEngine(user, databaseId)) {
				NounMetadata noun = new NounMetadata(
						"User does not have sufficient priviledges to create or update a database",
						PixelDataType.CONST_STRING, PixelOperationType.ERROR);
				SemossPixelException err = new SemossPixelException(noun);
				err.setContinueThreadOfExecution(false);
				throw err;
			}

			this.databaseId = databaseId;
			this.database = Utility.getDatabase(databaseId);
			this.databaseName = this.database.getEngineName();
			try {
				this.logger.info("Updating existing database");
				updateExistingDatabase();
				this.logger.info("Done updating existing database");
			} catch (Exception e) {
				classLogger.error("Failed to update existing database {}", Utility.cleanLogString(this.databaseId), e);
				this.error = true;
				if (e instanceof SemossPixelException) {
					throw (SemossPixelException) e;
				} else {
					NounMetadata noun = new NounMetadata(e.getMessage(), PixelDataType.CONST_STRING,
							PixelOperationType.ERROR);
					SemossPixelException err = new SemossPixelException(noun);
					err.setContinueThreadOfExecution(false);
					throw err;
				}
			}
		} else { // if database doesn't exist create new
			try {
				// what user passed in is the database name
				this.databaseName = databaseId;
				// make a new id
				this.databaseId = UUID.randomUUID().toString();
				// validate database
				this.logger.info("Start validating database");
				UploadUtilities.validateEngine(IEngine.CATALOG_TYPE.DATABASE, user, this.databaseName, this.databaseId);
				this.logger.info("Done validating database");
				// create database folder
				this.logger.info("Start generating database folder");
				this.databaseFolder = UploadUtilities.generateSpecificEngineFolder(IEngine.CATALOG_TYPE.DATABASE,
						this.databaseId, this.databaseName);
				this.logger.info("Complete");
				generateNewDatabase(user);
				// and rename .temp to .smss
				this.smssFile = new File(this.tempSmss.getAbsolutePath().replace(".temp", ".smss"));
				FileUtils.copyFile(this.tempSmss, this.smssFile);
				this.tempSmss.delete();
				this.database.setSmssFilePath(this.smssFile.getAbsolutePath());
				// Register the open database, so that it can be used right away
				UploadUtilities.addEngineToDIHelper(this.databaseId, this.databaseName, this.database, this.smssFile);
				// sync metadata
				this.logger.info("Process database metadata to allow for traversing across databases");
				UploadUtilities.updateMetadata(this.databaseId, user);

				// adding all the git here
				// make a version folder if one doesn't exist
				/*
				 * String versionFolder = AssetUtility.getAppAssetVersionFolder(databaseName,
				 * databaseId);; File file = new File(versionFolder); if (!file.exists()) {
				 * file.mkdir(); } // I will assume the directory is there now
				 * GitRepoUtils.init(versionFolder);
				 */
				this.logger.info("Complete");
			} catch (Exception e) {
				classLogger.error("Failed to create new external database {}",
						Utility.cleanLogString(this.databaseName), e);
				this.error = true;
				if (e instanceof SemossPixelException) {
					throw (SemossPixelException) e;
				} else {
					NounMetadata noun = new NounMetadata(e.getMessage(), PixelDataType.CONST_STRING,
							PixelOperationType.ERROR);
					SemossPixelException err = new SemossPixelException(noun);
					err.setContinueThreadOfExecution(false);
					throw err;
				}
			} finally {
				if (this.error) {
					// need to delete everything...
					UploadUtilities.cleanUpCreateNewError(this.database, this.databaseId, this.tempSmss, this.smssFile,
							this.databaseFolder);
				}
			}

			// Reached only when the create succeeded, since a failure rethrows
			// above after the cleanup
			SecurityEngineUtils.addEngineOwner(user, this.databaseId);
		}

		ClusterUtil.pushEngine(this.databaseId);

		Map<String, Object> retMap = UploadUtilities.getEngineReturnData(this.insight.getUser(), this.databaseId);
		return new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP, PixelOperationType.MARKET_PLACE_ADDITION);
	}

	/**
	 * Connects to the external database and writes the files of the new database
	 * entry: the temporary settings file and the OWL file with the metadata. The
	 * connection is kept in {@link #database} and the settings file in
	 * {@link #tempSmss}, so that {@link #execute()} can finish the creation or
	 * clean up after a failure.
	 *
	 * @param user the user who creates the database
	 * @throws Exception if the metamodel is missing, the connection details are not
	 *                   valid, the connection fails or the files cannot be written
	 */
	private void generateNewDatabase(User user) throws Exception {
		Logger logger = getLogger(CLASS_NAME);

		File originalFileLocation = null;
		Map<String, Object> connectionDetails = getConDetails();
		if (connectionDetails != null) {
			String host = (String) connectionDetails.get(AbstractSqlQueryUtil.HOSTNAME);
			// When the host names a file in the insight folder, the file is copied
			// into the new database folder and the host points at the copy; the
			// original is deleted once the metadata is written
			originalFileLocation = UploadInputUtility.getDatabaseFile(this.insight, host);
			if (originalFileLocation != null) {
				String newLocation = this.databaseFolder.getAbsolutePath() + DIR_SEPARATOR
						+ FilenameUtils.getName(originalFileLocation.getAbsolutePath());
				try {
					Files.copy(originalFileLocation, new File(newLocation));
				} catch (IOException e) {
					throw new IOException("Unable to relocate database to correct database folder", e);
				}
				// the user can still change the original, so the copy is the one to check
				H2FileCheck.requireUserCanOpen(user, new File(newLocation));
				connectionDetails.put(AbstractSqlQueryUtil.HOSTNAME, newLocation);
			}
		}

		// The driver comes from the RDBMS type key, or the driver name key when
		// the type is missing
		String driver = (String) connectionDetails.get(Constants.RDBMS_TYPE);
		if (driver == null) {
			driver = (String) connectionDetails.get(AbstractSqlQueryUtil.DRIVER_NAME);
		}
		RdbmsTypeEnum driverEnum = RdbmsTypeEnum.getEnumFromString(driver);
		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(driverEnum);

		String connectionUrl = null;
		try {
			connectionUrl = queryUtil.setConnectionDetailsfromMap(connectionDetails);
		} catch (RuntimeException e) {
			throw new SemossPixelException(
					new NounMetadata("Unable to generation connection url with message " + e.getMessage(),
							PixelDataType.CONST_STRING, PixelOperationType.ERROR));
		}

		int stepCounter = 1;
		logger.info("{}. Create metadata for database...", stepCounter);
		File owlFile = UploadUtilities.generateOwlFile(IEngine.CATALOG_TYPE.DATABASE, this.databaseId,
				this.databaseName);
		logger.info("{}. Complete", stepCounter);
		stepCounter++;

		// the logical metamodel for the upload
		Map<String, Object> newMetamodel = UploadInputUtility.getMetamodel(this.store);
		if (newMetamodel == null) {
			throw new IllegalArgumentException("Must define the metamodel portions we are uploading");
		}
		// Each table key is "table.primaryKey", mapped to the table's columns
		Map<String, List<String>> nodesAndProps = (Map<String, List<String>>) newMetamodel
				.get(ExternalJdbcSchemaReactor.TABLES_KEY);
		List<Map<String, Object>> relationships = (List<Map<String, Object>>) newMetamodel
				.get(ExternalJdbcSchemaReactor.RELATIONS_KEY);
		logger.info("{}. Create properties file for database...", stepCounter);
		// Every external database uses the same JDBC engine class
		String databaseClassName = RDBMSNativeEngine.class.getName();
		this.database = new RDBMSNativeEngine();

		// Take the optional JDBC settings out of the connection details, since the
		// settings file is written from both maps
		Map<String, Object> jdbcPropertiesMap = validateJDBCProperties(connectionDetails);

		this.tempSmss = UploadUtilities.createTemporaryExternalRdbmsSmss(this.databaseId, this.databaseName, owlFile,
				databaseClassName, driverEnum, connectionUrl, connectionDetails, jdbcPropertiesMap);
		// Register the temporary settings file, so that the file watcher does not load
		// the database at the same time
		UploadUtilities.addEngineToDIHelperToIgnoreEngineWatchers(this.databaseId, this.tempSmss.getAbsolutePath());
		logger.info("{}. Complete", stepCounter);
		stepCounter++;

		logger.info("{}. Create database store...", stepCounter);
		database.setEngineId(this.databaseId);
		database.setEngineName(this.databaseName);
		Properties smssProps = Utility.loadProperties(tempSmss.getAbsolutePath());
		SmssFileSettingsGuard.requireUserCanCreate(user, IEngine.CATALOG_TYPE.DATABASE, smssProps);
		database.open(smssProps);
		if (!database.isConnected()) {
			throw new IllegalArgumentException("Unable to connect to external database");
		}
		logger.info("{}. Complete", stepCounter);
		stepCounter++;

		logger.info("{}. Start generating database metadata...", stepCounter);
		try (WriteOWLEngine owlEngine = this.database.getOWLEngineFactory().getWriteOWL()) {
			// get the existing datatypes
			// table names -> column name, column type
			Set<String> cleanTables = new HashSet<String>();
			for (String t : nodesAndProps.keySet()) {
				cleanTables.add(t.split("\\.")[0]);
			}
			Map<String, Map<String, String>> existingRDBMSStructure = RDBMSEngineCreationHelper
					.getExistingRDBMSStructure(database, cleanTables);
			// parse the nodes and get the prime keys and write to OWL
			Map<String, String> nodesAndPrimKeys = parseNodesAndProps(owlEngine, nodesAndProps, existingRDBMSStructure);
			// parse the relationships and write to OWL
			parseRelationships(owlEngine, relationships, existingRDBMSStructure, nodesAndPrimKeys);
			// commit and save the owl
			owlEngine.commit();
			owlEngine.export();
			logger.info("{}. Complete", stepCounter);
			stepCounter++;

			logger.info("{}. Process database metadata to allow for traversing across databases", stepCounter);
			UploadUtilities.updateMetadata(this.databaseId, user);
			logger.info("{}. Complete", stepCounter);
			stepCounter++;

			if (originalFileLocation != null && originalFileLocation.exists()) {
				try {
					FileUtils.forceDelete(originalFileLocation);
				} catch (IOException e) {
					// ignore but log
					classLogger.warn(
							"After successful upload, unable to delete sql database file uploaded into temp location {}",
							originalFileLocation.getAbsolutePath(), e);
				}
			}
		}
	}

	/**
	 * Updates the OWL of an existing database to match the tables passed in, with
	 * each table's columns read from the database, and the relationships passed in.
	 * Only the differences are written: a table or column that is gone, or a column
	 * whose type changed, is removed with its relationships, and a new table or
	 * column, or a column whose type changed, is added. The relationships are added
	 * once. When nothing differs, the OWL is left as it is.
	 *
	 * @throws Exception if the metamodel is missing, the tables cannot be read from
	 *                   the database or the OWL cannot be written
	 */
	private void updateExistingDatabase() throws Exception {
		this.logger.info("Bringing in metamodel");

		try (WriteOWLEngine owlEngine = this.database.getOWLEngineFactory().getWriteOWL()) {
			Map<String, Map<String, SemossDataType>> existingMetamodel = UploadUtilities
					.getExistingMetamodel(owlEngine);
			Map<String, Object> newMetamodel = UploadInputUtility.getMetamodel(this.store);
			if (newMetamodel == null) {
				throw new IllegalArgumentException("Must define the metamodel portions to change");
			}

			Map<String, List<String>> nodesAndProps = (Map<String, List<String>>) newMetamodel
					.get(ExternalJdbcSchemaReactor.TABLES_KEY);
			List<Map<String, Object>> relationships = (List<Map<String, Object>>) newMetamodel
					.get(ExternalJdbcSchemaReactor.RELATIONS_KEY);

			// separate table names from primary keys
			Set<String> cleanTables = new HashSet<String>();
			Map<String, String> nodesAndPrimKeys = new HashMap<String, String>();
			for (String t : nodesAndProps.keySet()) {
				cleanTables.add(t.split("\\.")[0]);
				nodesAndPrimKeys.put(t.split("\\.")[0], t.split("\\.")[1]);
			}

			Map<String, Map<String, String>> newRDBMSStructure = RDBMSEngineCreationHelper
					.getExistingRDBMSStructure(this.database, cleanTables);

			// clean up/remove spaces and dashes in new metamodel
			newRDBMSStructure.forEach((tName, columnNames) -> {
				Map<String, String> cleanedColumns = new HashMap<>();
				columnNames.forEach((newColumnName, newDataType) -> {
					String cleanedName = RDBMSEngineCreationHelper.cleanTableName(newColumnName);
					cleanedColumns.put(cleanedName, newDataType);
				});
				newRDBMSStructure.replace(tName, cleanedColumns);
			});

			// what to remove: tables that are gone, and columns that are gone or whose
			// type changed
			List<String> removedTables = new ArrayList<>();
			Map<String, Set<String>> removedColumns = new HashMap<>();
			existingMetamodel.forEach((tableName, oldColumns) -> {
				Map<String, String> newColumns = newRDBMSStructure.get(tableName);
				if (newColumns == null) {
					removedTables.add(tableName);
					return;
				}
				oldColumns.forEach((columnName, oldType) -> {
					String newType = newColumns.get(columnName);
					if (newType == null || SemossDataType.convertStringToDataType(newType) != oldType) {
						removedColumns.computeIfAbsent(tableName, table -> new HashSet<>()).add(columnName);
					}
				});
			});

			// what to add: new tables, and columns that are new or whose type changed
			List<String> addedTables = new ArrayList<>();
			Map<String, Map<String, String>> addedColumns = new HashMap<>();
			newRDBMSStructure.forEach((tableName, newColumns) -> {
				Map<String, SemossDataType> oldColumns = existingMetamodel.get(tableName);
				if (oldColumns == null) {
					addedTables.add(tableName);
				}
				newColumns.forEach((columnName, newType) -> {
					SemossDataType oldType = oldColumns == null ? null : oldColumns.get(columnName);
					if (oldType == null || SemossDataType.convertStringToDataType(newType) != oldType) {
						addedColumns.computeIfAbsent(tableName, table -> new HashMap<>()).put(columnName, newType);
					}
				});
			});

			int removedColumnCount = removedColumns.values().stream().mapToInt(Set::size).sum();
			int addedColumnCount = addedColumns.values().stream().mapToInt(Map::size).sum();
			// The relationships count as a change only when one of them is not in
			// the OWL yet
			boolean addsRelationships = relationships != null && !newRDBMSStructure.isEmpty()
					&& hasMissingRelationships(owlEngine, relationships);
			if (removedTables.isEmpty() && removedColumnCount == 0 && addedTables.isEmpty() && addedColumnCount == 0
					&& !addsRelationships) {
				this.logger.info("The metamodel already matches the database, so the owl is unchanged");
				return;
			}

			this.logger.info("Removing {} tables and {} columns from the owl", removedTables.size(),
					removedColumnCount);
			for (String tableName : removedTables) {
				owlEngine.removeConcept(tableName);
			}
			removedColumns.forEach((tableName, columns) -> {
				for (String columnName : columns) {
					owlEngine.removeProp(tableName, columnName);
				}
			});
			if (!removedColumns.isEmpty()) {
				removeRelationships(removedColumns, owlEngine);
			}

			this.logger.info("Adding {} tables and {} columns to the owl", addedTables.size(), addedColumnCount);
			for (String tableName : addedTables) {
				owlEngine.addConcept(tableName, null, null);
			}
			addedColumns.forEach((tableName, columns) -> columns
					.forEach((columnName, dataType) -> owlEngine.addProp(tableName, columnName, dataType, null, null)));
			if (relationships != null && !newRDBMSStructure.isEmpty()) {
				this.logger.info("Adding relationships to the owl");
				parseRelationships(owlEngine, relationships, newRDBMSStructure, nodesAndPrimKeys);
			}

			this.logger.info("Committing and saving owl");
			owlEngine.commit();
			this.logger.info("Writing changes to owl");
			owlEngine.export();
			this.logger.info("Deleting current metamodel position map");
			// The saved table positions belong to the metamodel before this update, so they
			// are deleted
			File owlPositionF = this.database.getOwlPositionFile();
			if (owlPositionF.exists()) {
				owlPositionF.delete();
			}

			// also clear caching that is stored for the database
			EngineSyncUtility.clearEngineCache(databaseId);
		}
	}

	/**
	 * Checks whether any of the relationships passed in is not in the OWL yet.
	 *
	 * @param owlEngine     the write engine of the OWL
	 * @param relationships the relationships, each with its from table, to table
	 *                      and join columns
	 * @return true when at least one relationship is missing or cannot be read
	 */
	private static boolean hasMissingRelationships(WriteOWLEngine owlEngine, List<Map<String, Object>> relationships) {
		Set<String> existing = new HashSet<>();
		// The last element of a relationship is its URI, which ends with the physical
		// name
		for (String[] relation : owlEngine.getPhysicalRelationships()) {
			existing.add(Utility.getInstanceName(relation[2]));
		}
		for (Map<String, Object> relation : relationships) {
			String predicate;
			try {
				predicate = relationParts(relation)[2];
			} catch (RuntimeException e) {
				// a relationship that cannot be read counts as missing, so adding it reports
				// the problem
				return true;
			}
			// A name is cleaned before it is written to the OWL, so both forms are compared
			if (!existing.contains(predicate) && !existing.contains(Utility.cleanString(predicate, false))) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Removes the relationships that join on a removed column, reading the OWL's
	 * relationships once.
	 *
	 * @param removedColumns the removed columns, by table
	 * @param owlEngine      the write engine of the OWL
	 */
	private void removeRelationships(Map<String, Set<String>> removedColumns, WriteOWLEngine owlEngine) {
		List<String[]> fkRelationships = owlEngine.getPhysicalRelationships();

		for (String[] relations : fkRelationships) {
			String instanceName = Utility.getInstanceName(relations[2]);
			String[] tablesAndPrimaryKeys = instanceName.split("\\.");

			// The physical name is fromTable.fromJoinCol.toTable.toJoinCol, so the
			// parts are read as table and column pairs
			for (int i = 0; i + 1 < tablesAndPrimaryKeys.length; i += 2) {
				Set<String> removed = removedColumns.get(tablesAndPrimaryKeys[i]);
				String column = tablesAndPrimaryKeys[i + 1];
				if (removed != null && removed.stream().anyMatch(column::equalsIgnoreCase)) {
					// Removes the triple that joins the two tables and the triple
					// that declares the relationship a Relation
					owlEngine.removeFromBaseEngine(new Object[] { relations[0], relations[2], relations[1], true });
					owlEngine.removeFromBaseEngine(new Object[] { relations[2], RDFS.SUBPROPERTYOF.toString(),
							"http://semoss.org/ontologies/Relation", true });
					break;
				}
			}
		}
	}

	/**
	 * Adds the tables and their columns to the OWL. The primary key of a table is
	 * added before its other columns.
	 *
	 * @param owlEngine     the write engine of the OWL
	 * @param nodesAndProps the columns of each table, by {@code table.primaryKey}
	 * @param dataTypes     the data type of each column, by table name and then
	 *                      column name
	 * @return the primary key of each table, by table name
	 */
	private Map<String, String> parseNodesAndProps(WriteOWLEngine owlEngine, Map<String, List<String>> nodesAndProps,
			Map<String, Map<String, String>> dataTypes) {
		Map<String, String> nodesAndPrimKeys = new HashMap<String, String>(nodesAndProps.size());
		for (String node : nodesAndProps.keySet()) {
			String[] tableAndPrimaryKey = node.split("\\.");
			String nodeName = tableAndPrimaryKey[0];
			String primaryKey = tableAndPrimaryKey[1];
			nodesAndPrimKeys.put(nodeName, primaryKey);
			// The OWL gets the cleaned table name, while the data types are looked up by
			// the name in the database
			String cleanConceptTableName = RDBMSEngineCreationHelper.cleanTableName(nodeName);
			// add concepts
			owlEngine.addConcept(cleanConceptTableName, null, null);
			owlEngine.addProp(cleanConceptTableName, primaryKey, dataTypes.get(nodeName).get(primaryKey));
			// add concept properties
			for (String prop : nodesAndProps.get(node)) {
				if (!prop.equals(primaryKey)) {
					String cleanProp = RDBMSEngineCreationHelper.cleanTableName(prop);
					owlEngine.addProp(cleanConceptTableName, cleanProp, dataTypes.get(nodeName).get(prop));
				}
			}
		}
		return nodesAndPrimKeys;
	}

	/**
	 * Adds the relationships between the tables to the OWL.
	 *
	 * @param owlEngine        the write engine of the OWL
	 * @param relationships    the relationships, each with its from table, to table
	 *                         and join columns
	 * @param dataTypes        the data type of each column, by table name and then
	 *                         column name; this method does not read it
	 * @param nodesAndPrimKeys the primary key of each table, by table name; this
	 *                         method does not read it
	 */
	private void parseRelationships(WriteOWLEngine owlEngine, List<Map<String, Object>> relationships,
			Map<String, Map<String, String>> dataTypes, Map<String, String> nodesAndPrimKeys) {
		for (Map relation : relationships) {
			String[] parts = relationParts(relation);
			owlEngine.addRelation(parts[0], parts[1], parts[2]);
		}
	}

	/**
	 * Splits a relationship that is passed in into its from table, its to table and
	 * its physical name, which is {@code fromTable.fromJoinCol.toTable.toJoinCol}.
	 *
	 * @param relation the relationship, with its from table, its to table, and its
	 *                 name as {@code fromJoinCol.toJoinCol}
	 * @return an array with the from table, the to table and the physical name, in
	 *         this order
	 */
	private static String[] relationParts(Map<?, ?> relation) {
		String subject = RDBMSEngineCreationHelper.cleanTableName(relation.get(Constants.FROM_TABLE).toString());
		String object = RDBMSEngineCreationHelper.cleanTableName(relation.get(Constants.TO_TABLE).toString());
		// TODO: check if this needs to be cleaned
		String[] joinColumns = relation.get(Constants.REL_NAME).toString().split("\\.");
		String predicate = subject + "." + joinColumns[0] + "." + object + "." + joinColumns[1];
		return new String[] { subject, object, predicate };
	}

	/**
	 * Reads the connection details from the {@code conDetails} parameter.
	 *
	 * @return the first map in the parameter, or null when the parameter has values
	 *         but none of them is a map
	 */
	private Map<String, Object> getConDetails() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.CONNECTION_DETAILS.getKey());
		if (grs != null && !grs.isEmpty()) {
			// The parameter can hold values of other types, so only the maps are looked at
			List<Object> mapInput = grs.getValuesOfType(PixelDataType.MAP);
			if (mapInput != null && !mapInput.isEmpty()) {
				return (Map<String, Object>) mapInput.get(0);
			}
		}

		List<Object> mapInput = grs.getValuesOfType(PixelDataType.MAP);
		if (mapInput != null && !mapInput.isEmpty()) {
			return (Map<String, Object>) mapInput.get(0);
		}

		return null;
	}

	/**
	 * Takes the settings in {@link #JDBC_CONSTANTS} out of the connection details
	 * and checks them. A setting with an empty value is left out. The pooling flag
	 * has to be true or false, and every other setting has to be a whole number of
	 * zero or more. When both pool sizes are above zero, the smallest size cannot
	 * be larger than the largest size.
	 *
	 * @param connectionDetails the connection details, from which the settings are
	 *                          removed
	 * @return the settings that have a value, in the order of
	 *         {@link #JDBC_CONSTANTS}
	 * @throws IllegalArgumentException if a setting has a value that is not valid
	 */
	private Map<String, Object> validateJDBCProperties(Map<String, Object> connectionDetails) {
		// keep an ordered map for the jdbc properties
		Map<String, Object> jdbcProperties = new LinkedHashMap<String, Object>();
		// A size of -1 means that the setting is not given
		int minPool = -1;
		int maxPool = -1;
		for (String key : JDBC_CONSTANTS) {
			if (connectionDetails.containsKey(key)) {
				Object jdbcVal = connectionDetails.remove(key);
				// ignore empty string inputs
				if (jdbcVal.toString().isEmpty()) {
					continue;
				}
				jdbcProperties.put(key, jdbcVal);
				if (key.equals(Constants.USE_CONNECTION_POOLING)) {
					// boolean check
					String strBool = jdbcVal.toString();
					if (!(strBool.equalsIgnoreCase("false") || strBool.equalsIgnoreCase("true"))) {
						throw new IllegalArgumentException("Parameter " + key + " is not a valid boolean value");
					}
				} else {
					// currently all other parameter inputs are integer values
					// make sure it is a valid integer or turn it to an integer
					int integerInput = -1;
					if (jdbcVal instanceof Number) {
						integerInput = ((Number) jdbcVal).intValue();
					} else {
						try {
							integerInput = Integer.parseInt(jdbcVal + "");
						} catch (NumberFormatException e) {
							throw new IllegalArgumentException("Parameter " + key + " is not a valid number");
						}
					}

					// perform the integer check
					if (integerInput < 0) {
						throw new IllegalArgumentException(
								"Paramter " + key + " must be a numeric value greater than 0");
					}

					// assign so we can do a final check for min/max pool size
					if (key.equals(Constants.POOL_MIN_SIZE)) {
						minPool = integerInput;
					} else if (key.equals(Constants.POOL_MAX_SIZE)) {
						maxPool = integerInput;
					}
				}
			}
		}
		// after check pool min/max size
		if (minPool > 0 && maxPool > 0) {
			if (minPool > maxPool) {
				throw new IllegalArgumentException("Max pool size must be greater than min pool size");
			}
		}

		return jdbcProperties;
	}
}
