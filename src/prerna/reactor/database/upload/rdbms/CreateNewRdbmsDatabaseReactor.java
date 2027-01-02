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
package prerna.reactor.database.upload.rdbms;

import java.io.File;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import org.apache.commons.io.FileUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.common.io.Files;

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
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.UploadInputUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.DatabaseUpdateMetadata;
import prerna.util.sql.H2FileCheck;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

public abstract class CreateNewRdbmsDatabaseReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(CreateNewRdbmsDatabaseReactor.class);

	private static final String DIR_SEPARATOR = java.nio.file.FileSystems.getDefault().getSeparator();
	private static final String CLASS_NAME = CreateNewRdbmsDatabaseReactor.class.getName();

	private static final String[] JDBC_CONSTANTS = { Constants.USE_CONNECTION_POOLING, Constants.POOL_MIN_SIZE,
			Constants.POOL_MAX_SIZE, Constants.CONNECTION_QUERY_TIMEOUT, Constants.FETCH_SIZE };

	// we need to define some variables that are stored at the class level
	// so that we can properly account for cleanup if errors occur
	protected transient Logger logger;
	protected transient String databaseId;
	protected transient String databaseName;
	protected transient IDatabaseEngine database;
	protected transient File databaseFolder;
	protected transient File tempSmss;
	protected transient File smssFile;
	/**
	 * The database file in the insight folder that the new database has a copy of,
	 * or null when there is none.
	 */
	private transient File uploadedFile;

	protected transient boolean error = false;
	protected transient boolean internal = false;

	protected NounMetadata doExecute() {
		this.logger = getLogger(CLASS_NAME);
		User user = requireUser();

		// throw error is user doesn't have rights to publish new databases
		if (AbstractSecurityUtils.adminSetPublisher() && !SecurityQueryUtils.userIsPublisher(this.insight.getUser())) {
			throwUserNotPublisherError();
		}

		// When adding databases is kept for admins, a user who is not an admin is
		// refused
		if (CatalogAdminSettings.adminOnly(Resource.DATABASE, Operation.ADD) && !SecurityAdminUtils.userIsAdmin(user)) {
			throwFunctionalityOnlyExposedForAdminsError();
		}

		organizeKeys();
		this.databaseName = this.keyValue.get(UploadInputUtility.CATALOG_NAME);
		try {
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
			generateNewDatabase();
			// and rename .temp to .smss
			this.smssFile = new File(this.tempSmss.getAbsolutePath().replace(".temp", ".smss"));
			FileUtils.copyFile(this.tempSmss, this.smssFile);
			this.tempSmss.delete();
			this.database.setSmssFilePath(this.smssFile.getAbsolutePath());
			UploadUtilities.addEngineToDIHelper(this.databaseId, this.databaseName, this.database, this.smssFile);
			// sync metadata
			this.logger.info("Process database metadata to allow for traversing across databases");
			// Also adds the database to the security database as private
			UploadUtilities.updateMetadata(this.databaseId, user);
			this.logger.info("Complete");

			SecurityEngineUtils.addEngineOwner(user, this.databaseId);
			ClusterUtil.pushEngine(this.databaseId);
		} catch (Exception e) {
			classLogger.error("Failed to create database {} ({})", this.databaseName, this.databaseId, e);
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
				UploadUtilities.cleanUpCreateNewError(user, this.database, this.databaseId, this.tempSmss,
						this.smssFile, this.databaseFolder);
			}
		}

		// The database has its own copy, so the file leaves the insight
		if (this.uploadedFile != null && !FileUtils.deleteQuietly(this.uploadedFile)) {
			classLogger.warn("Could not delete the uploaded file of database {} ({})", this.databaseName,
					this.databaseId);
		}

		Map<String, Object> retMap = UploadUtilities.getEngineReturnData(this.insight.getUser(), this.databaseId);
		return new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP, PixelOperationType.MARKET_PLACE_ADDITION);
	}

	/**
	 * Creates the database: its folder and settings, a connection to it, the tables
	 * of the metamodel, and the OWL that describes them. The caller of this method
	 * cleans up what was made when a step fails.
	 *
	 * @throws Exception when the connection details do not work, or a table cannot
	 *                   be created
	 */
	private void generateNewDatabase() throws Exception {
		Map<String, Object> connectionDetails = getConDetails();
		if (connectionDetails != null) {
			String host = (String) connectionDetails.get(AbstractSqlQueryUtil.HOSTNAME);
			// When the host names a file in the insight folder, the file is copied
			// into the new database folder and the host points at the copy
			File f = UploadInputUtility.getDatabaseFile(this.insight, host);
			if (f != null) {
				String newLocation = this.databaseFolder.getAbsolutePath() + DIR_SEPARATOR
						+ FilenameUtils.getName(f.getAbsolutePath());
				try {
					Files.copy(f, new File(newLocation));
				} catch (IOException e) {
					throw new IOException("Unable to relocate database to correct database folder", e);
				}
				// the user can still change the original, so the copy is the one to check
				H2FileCheck.requireUserCanOpen(this.insight.getUser(), new File(newLocation));
				this.uploadedFile = f;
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

		// handle internal vs external connection details
		connectionDetails = editConnectionDetails(connectionDetails, driverEnum);

		String connectionUrl = null;
		try {
			connectionUrl = queryUtil.setConnectionDetailsfromMap(connectionDetails);
		} catch (RuntimeException e) {
			throw new SemossPixelException(
					new NounMetadata("Unable to generation connection url with message " + e.getMessage(),
							PixelDataType.CONST_STRING, PixelOperationType.ERROR));
		}

		int stepCounter = 1;
		this.logger.info("{}. Create metadata for database...", stepCounter);
		File owlFile = UploadUtilities.generateOwlFile(IEngine.CATALOG_TYPE.DATABASE, this.databaseId,
				this.databaseName);
		this.logger.info("{}. Complete", stepCounter);
		stepCounter++;

		// the metamodel to build
		Map<String, Map<String, String>> newMetamodel = UploadInputUtility.getMetamodelAdditions(this.store);
		if (newMetamodel == null) {
			throw new IllegalArgumentException("Must define the metamodel portions we are uploading");
		}
		this.logger.info("{}. Create properties file for database...", stepCounter);
		// Create default RDBMS database or Impala
		String databaseClassName = RDBMSNativeEngine.class.getName();
		this.database = new RDBMSNativeEngine();

		Map<String, Object> jdbcPropertiesMap = validateJDBCProperties(connectionDetails);

		this.tempSmss = UploadUtilities.createTemporaryExternalRdbmsSmss(this.databaseId, this.databaseName, owlFile,
				databaseClassName, driverEnum, connectionUrl, connectionDetails, jdbcPropertiesMap);
		UploadUtilities.addEngineToDIHelperToIgnoreEngineWatchers(this.databaseId, this.tempSmss.getAbsolutePath());
		this.logger.info("{}. Complete", stepCounter);
		stepCounter++;

		this.logger.info("{}. Create database store...", stepCounter);
		database.setEngineId(this.databaseId);
		database.setEngineName(this.databaseName);
		Properties prop = Utility.loadProperties(tempSmss.getAbsolutePath());
		SmssFileSettingsGuard.requireUserCanCreate(this.insight.getUser(), IEngine.CATALOG_TYPE.DATABASE, prop);
		database.open(prop);
		if (!database.isConnected()) {
			throw new IllegalArgumentException("Unable to connect to external database");
		}
		this.logger.info("{}. Complete", stepCounter);
		stepCounter++;

		this.logger.info("{}. Start generating database tables...", stepCounter);

		DatabaseUpdateMetadata dbUpdateMeta = AbstractSqlQueryUtil.performDatabaseAdditions((IRDBMSEngine) database,
				newMetamodel, logger);
		try (WriteOWLEngine owlEngine = dbUpdateMeta.getOwlEngine()) {
			// Any table the additions could not create or alter fails the whole
			// create, which then cleans up the new database
			String errorMessages = dbUpdateMeta.getCombinedErrors();
			if (!errorMessages.isEmpty()) {
				throw new IllegalArgumentException(errorMessages);
			}

			// now push the OWL and sync
			try {
				owlEngine.export();
			} catch (IOException e) {
				classLogger.error("Failed to export the OWL of new database {}", this.databaseId, e);
				throw new IllegalArgumentException("Error occurred savig the metadata file with the executed changes");
			}
		}

		this.logger.info("{}. Complete", stepCounter);
		stepCounter++;
	}

	protected abstract Map<String, Object> editConnectionDetails(Map<String, Object> connectionDetails,
			RdbmsTypeEnum driverEnum);

	private Map<String, Object> getConDetails() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.CONNECTION_DETAILS.getKey());
		if (grs != null && !grs.isEmpty()) {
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
	 * Validates JDBC properties and returns a LinkedHash of the properties while
	 * removing said properties from connection details.
	 * 
	 * @param connectionDetails
	 * @return jdbcProperties
	 */
	private Map<String, Object> validateJDBCProperties(Map<String, Object> connectionDetails) {
		// keep an ordered map for the jdbc properties
		Map<String, Object> jdbcProperties = new LinkedHashMap<String, Object>();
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
