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
package prerna.reactor.engine;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.reflect.TypeToken;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityModelMetadataUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.api.StorageTypeEnum;
import prerna.engine.impl.SmssUtilities;
import prerna.masterdatabase.DeleteFromMasterDB;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.security.CatalogDependencySync;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.InternalUtility;
import prerna.util.UploadInputUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;
import prerna.util.ZipUtils;
import prerna.util.gson.GsonUtility;
import prerna.util.smssjson.SmssJsonSync;

public class UploadEngineReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(UploadEngineReactor.class);

	private static final String CLASS_NAME = UploadEngineReactor.class.getName();

	public UploadEngineReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey(),
				ReactorKeysEnum.GLOBAL.getKey(), ReactorKeysEnum.ENGINE_TYPE.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		Logger logger = this.getLogger(CLASS_NAME);
		int step = 1;
		String zipFilePath = UploadInputUtility.getFilePath(this.store, this.insight);
		File zipFile = zipFilePath == null ? null : new File(Utility.normalizePath(zipFilePath));
		if (zipFile == null || !zipFile.exists() || !zipFile.isFile()) {
			String fileName = zipFile == null ? zipFilePath : zipFile.getName();
			SemossPixelException exception = new SemossPixelException(
					NounMetadata.getErrorNounMessage("Unable to find the file to upload: " + fileName));
			exception.setContinueThreadOfExecution(false);
			throw exception;
		}
		// do we want this project to be accessible to everyone
		boolean global = Boolean.parseBoolean(this.keyValue.get(ReactorKeysEnum.GLOBAL.getKey()) + "");
		// check security
		User user = requireUser();

		// throw error is user doesn't have rights to publish new apps
		if (AbstractSecurityUtils.adminSetPublisher() && !SecurityQueryUtils.userIsPublisher(user)) {
			throwUserNotPublisherError();
		}

		// creating a temp folder to unzip the engine folder and smss
		String randomIdAsDir = UUID.randomUUID().toString();
		String randomTempUnzipFolderPath = this.insight.getInsightFolder() + DIR_SEPARATOR + randomIdAsDir;
		File randomTempUnzipF = new File(randomTempUnzipFolderPath);

		// gotta keep track of the smssFile and files unzipped
		Map<String, List<String>> filesAdded = new HashMap<>();
		List<String> fileList = new ArrayList<>();
		String smssFileLoc = null;
		File smssFile = null;
		// unzip files to temp db folder
		boolean error = false;
		try {
			logger.info(step + ") Unzipping engine");
			filesAdded = ZipUtils.unzip(zipFilePath, randomTempUnzipFolderPath);
			logger.info(step + ") Done");
			step++;

			// look for smss file
			fileList = filesAdded.get("FILE");
			logger.info(step + ") Searching for smss");
			for (String filePath : fileList) {
				// The first smss outside the __MACOSX/ folder that macOS archives add
				// is taken as the engine's
				if (!filePath.startsWith("__MACOSX/") && filePath.endsWith(Constants.SEMOSS_EXTENSION)) {
					smssFileLoc = randomTempUnzipFolderPath + DIR_SEPARATOR + filePath;
					smssFile = new File(Utility.normalizePath(smssFileLoc));
					// check if the file exists
					if (!smssFile.exists()) {
						// invalid file need to delete the files unzipped
						smssFileLoc = null;
					}
					break;
				}
			}
			logger.info(step + ") Done");
			step++;

			// delete the files if we were unable to find the smss file
			if (smssFileLoc == null) {
				throw new SemossPixelException("Unable to find " + Constants.SEMOSS_EXTENSION + " file", false);
			}
		} catch (SemossPixelException e) {
			error = true;
			throw e;
		} catch (Exception e) {
			error = true;
			classLogger.error("Error occurred while unzipping the files", e);
			throw new SemossPixelException("Error occurred while unzipping the files", false);
		} finally {
			if (error) {
				cleanUpFolders(randomTempUnzipF);
			}
		}

		// need to know which type of Engine we are using
		Properties prop = Utility.loadProperties(smssFileLoc);
		logger.info(step + ") Reading smss");
		String engineId = prop.getProperty(Constants.ENGINE);
		String engineName = prop.getProperty(Constants.ENGINE_ALIAS);
		Object[] typeAndSubtypeAndCost = SecurityEngineUtils.getEngineTypeAndSubTypeAndCost(prop);
		IEngine.CATALOG_TYPE engineType = (IEngine.CATALOG_TYPE) typeAndSubtypeAndCost[0];

		String expectedEngineType = this.keyValue.get(ReactorKeysEnum.ENGINE_TYPE.getKey());
		if (expectedEngineType != null && !(expectedEngineType = expectedEngineType.trim()).isEmpty()
				&& (engineType == null || !expectedEngineType.equalsIgnoreCase(engineType.name()))) {
			cleanUpFolders(randomTempUnzipF);
			SemossPixelException exception = new SemossPixelException(
					NounMetadata.getErrorNounMessage("The file holds a " + engineType
							+ " engine, but this upload expects a " + expectedEngineType.toUpperCase() + " engine"));
			exception.setContinueThreadOfExecution(false);
			throw exception;
		}

		// check if admin only
		if (CatalogAdminSettings.adminOnly(engineType, Operation.ADD) && !SecurityAdminUtils.userIsAdmin(user)) {
			throwFunctionalityOnlyExposedForAdminsError();
		}

		// A public upload is refused, not made private, when making engines of this
		// type public is kept for admins and the user is not one
		if (global && (CatalogAdminSettings.adminOnly(engineType, Operation.SET_PUBLIC)
				&& !SecurityAdminUtils.userIsAdmin(user))) {
			SemossPixelException exception = new SemossPixelException(
					NounMetadata.getErrorNounMessage("User can upload an engine but cannot make the engine global"));
			exception.setContinueThreadOfExecution(false);
			throw exception;
		}

		// The upload keeps the engine id from its smss, so the id cannot belong to
		// an engine or a project already on the server
		// check if engine id already exists in security db
		if (SecurityEngineUtils.engineExists(engineId)) {
			cleanUpFolders(randomTempUnzipF);
			SemossPixelException exception = new SemossPixelException(
					NounMetadata.getErrorNounMessage("Engine id already exists"));
			exception.setContinueThreadOfExecution(false);
			throw exception;
		}
		try {
			AbstractSecurityUtils.requireNoProjectWithId(engineId);
		} catch (IllegalArgumentException e) {
			cleanUpFolders(randomTempUnzipF);
			SemossPixelException exception = new SemossPixelException(NounMetadata.getErrorNounMessage(e.getMessage()));
			exception.setContinueThreadOfExecution(false);
			throw exception;
		}

		// do we have any other checks we want to make based on the SMSS
		// let us do it now
		if (engineType == IEngine.CATALOG_TYPE.STORAGE) {
			String storageTypeStr = (String) typeAndSubtypeAndCost[1];
			StorageTypeEnum storageType = null;
			try {
				storageType = StorageTypeEnum.getEnumFromName(storageTypeStr);
			} catch (Exception e) {
				throw new IllegalArgumentException("Invalid storage type " + storageTypeStr);
			}
			if (storageType == StorageTypeEnum.LOCAL_FILE_SYSTEM) {
				// only admin can create a local file system storage engine
				if (!SecurityAdminUtils.userIsAdmin(user)) {
					throw new IllegalArgumentException("Only an admin can create a local file system storage engine");
				}
			}
		}

		logger.info(step + ") Done");
		step++;

		// now we have the path we want to move the unzipped folder and smss to
		String engineFolderPath = EngineUtility.getLocalEngineBaseDirectory(engineType);
		logger.info("Determined the engine type = " + engineType);

		File finalEngineSmss = null;
		File finalEngineFolder = null;
		boolean engineAddedToDIHelper = false;
		try {
			// zip file has the smss and db folder on the same level
			// need to move these files around
			File tempUnzippedEngineF = new File(Utility.normalizePath(
					randomTempUnzipF + DIR_SEPARATOR + SmssUtilities.getUniqueName(engineName, engineId)));
			finalEngineFolder = new File(Utility.normalizePath(
					engineFolderPath + DIR_SEPARATOR + SmssUtilities.getUniqueName(engineName, engineId)));
			finalEngineSmss = new File(Utility.normalizePath(engineFolderPath + DIR_SEPARATOR
					+ SmssUtilities.getUniqueName(engineName, engineId) + Constants.SEMOSS_EXTENSION));

			// need to ignore file watcher
			if (InternalUtility.addEngineId(engineId)) {
				engineAddedToDIHelper = true;
			} else {
				SemossPixelException exception = new SemossPixelException(
						NounMetadata.getErrorNounMessage("Engine id already exists"));
				exception.setContinueThreadOfExecution(false);
				throw exception;
			}
			// move engine folder
			logger.info(step + ") Moving engine folder");
			FileUtils.copyDirectory(tempUnzippedEngineF, finalEngineFolder);
			logger.info(step + ") Done");
			step++;

			// move smss file
			logger.info(step + ") Moving smss file");
			File tempUnzippedSmssF = new File(Utility.normalizePath(randomTempUnzipF + DIR_SEPARATOR
					+ SmssUtilities.getUniqueName(engineName, engineId) + Constants.SEMOSS_EXTENSION));
			FileUtils.copyFile(tempUnzippedSmssF, finalEngineSmss);
			logger.info(step + ") Done");
			step++;
		} catch (Exception e) {
			error = true;
			classLogger.error("Error copying the files over from the temp zip location to the final engine folder", e);
			throw new SemossPixelException(e.getMessage(), false);
		} finally {
			if (error) {
				// remove from DIHelper
				if (engineAddedToDIHelper) {
					UploadUtilities.removeEngineFromDIHelper(engineId);
				}
				cleanUpFolders(randomTempUnzipF, finalEngineSmss, finalEngineFolder);
			} else {
				// just delete the temp db folder
				cleanUpFolders(randomTempUnzipF);
			}
		}

		try {
			InternalUtility.setEngineSmssPath(engineId, finalEngineSmss.getAbsolutePath());
			if (IEngine.CATALOG_TYPE.DATABASE == engineType) {
				logger.info(step + ") Synchronizing database structure");
				InternalUtility.synchronizeEngineMetadata(engineId);
				logger.info(step + ") Done");
				step++;
			}
			logger.info(step + ") Synchronizing the engine metadata");
			SecurityEngineUtils.addEngine(engineId, global, user);
			logger.info(step + ") Done");
			step++;

			// ensure ENGINE_DISPLAY_NAME is present in the smss file
			// if not present, seed it from ENGINE_ALIAS so the file stays consistent
			String displayName = prop.getProperty(Constants.ENGINE_DISPLAY_NAME);
			if (displayName == null || displayName.trim().isEmpty()) {
				try {
					InternalUtility.changePropertiesFileValue(finalEngineSmss.getAbsolutePath(),
							Constants.ENGINE_DISPLAY_NAME, engineName);
				} catch (IOException e) {
					classLogger.error("Failed to add the display name to the smss of engine {}", engineId, e);
				}
			}

			// see if we have any dependencies or metadata to load
			{
				File metadataFile = new File(Utility.normalizePath(
						finalEngineFolder.getAbsolutePath() + "/" + engineName + IEngine.METADATA_FILE_SUFFIX));
				if (metadataFile.exists() && metadataFile.isFile()) {
					Map<String, Object> metadata = (Map<String, Object>) GsonUtility.readJsonFileToObject(metadataFile,
							new TypeToken<Map<String, Object>>() {
							}.getType());
					SecurityEngineUtils.updateEngineMetadata(user, engineId, metadata);
					// delete this file since values can update and file is dynamically generated on
					// export
					metadataFile.delete();
				}
			}

			if (IEngine.CATALOG_TYPE.MODEL == engineType) {
				File modelMetadataFile = new File(Utility.normalizePath(
						finalEngineFolder.getAbsolutePath() + "/" + engineName + IEngine.MODEL_METADATA_FILE_SUFFIX));
				if (modelMetadataFile.exists() && modelMetadataFile.isFile()) {
					logger.info(step + ") Applying model metadata");
					try {
						Map<String, Object> modelMetadata = (Map<String, Object>) GsonUtility
								.readJsonFileToObject(modelMetadataFile, new TypeToken<Map<String, Object>>() {
								}.getType());
						SecurityModelMetadataUtils.restoreModelMetadata(engineId, modelMetadata);
					} catch (Exception e) {
						classLogger.error(
								"Failed to apply the model metadata for engine {}. The engine is uploaded without it",
								Utility.cleanLogString(engineId), e);
					}
					modelMetadataFile.delete();
					logger.info(step + ") Done");
					step++;
				}
			}
		} catch (Exception e) {
			error = true;
			classLogger.error("Error occurred trying to synchronize the metadata for the zip file", e);
			throw new SemossPixelException("Error occurred trying to synchronize the metadata for the zip file", false);
		} finally {
			if (error) {
				// delete all the resources
				cleanUpFolders(randomTempUnzipF, finalEngineSmss, finalEngineFolder);
				// remove from DIHelper
				if (engineAddedToDIHelper) {
					UploadUtilities.removeEngineFromDIHelper(engineId);
				}
				if (IEngine.CATALOG_TYPE.DATABASE == engineType) {
					// delete from local master
					DeleteFromMasterDB lmDeleter = new DeleteFromMasterDB();
					lmDeleter.deleteEngineRDBMS(engineId);
				}
				// delete from security
				if (SecurityEngineUtils.containsEngineId(engineId)) {
					SecurityEngineUtils.deleteEngine(user, engineId);
				}
			}
		}

		// add user as engine owner
		SecurityEngineUtils.addEngineOwner(user, engineId);

		recordExportedDependencies(user, engineId, engineType, new File(Utility.normalizePath(
				finalEngineFolder.getAbsolutePath() + "/" + engineName + IEngine.DEPENDENCIES_FILE_SUFFIX)));

		try {
			CatalogDependencySync.syncEngineFromFiles(user, engineId, engineName, engineType, prop);
		} catch (Exception e) {
			classLogger.warn(
					"Uploaded engine {} but could not record its dependencies. "
							+ "Run SyncCatalogDependencies or AdminSyncCatalogDependencies to record them.",
					Utility.cleanLogString(engineId), e);
		}

		ClusterUtil.pushEngine(engineId);
		UserAuditTrailUtils.recordEngineLifecycle(user, AuditEventType.ENGINE_CREATE,
				AuditTargetType.ofEngine(engineType), engineId, engineName, Map.of("global", global));

		Map<String, Object> retMap = UploadUtilities.getEngineReturnData(this.insight.getUser(), engineId);
		NounMetadata output = new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP,
				PixelOperationType.MARKET_PLACE_ADDITION);
		// smss.json is the source of truth: an imported one wins over the catalog, and an item without one gets one
		SmssJsonSync.loaded(user, engineId).addTo(output);
		return output;
	}

	/**
	 * Records the dependencies an uploaded engine's export listed, then deletes the
	 * file, since an export writes it fresh. It runs before the engine's automatic
	 * dependencies are worked out from its files, so those replace the exported
	 * ones of their roles and the manual ones are kept. The upload has already
	 * happened, so a file that cannot be read or a write that fails is logged and
	 * does not fail it.
	 *
	 * @param user           who uploaded the engine
	 * @param engineId       the engine
	 * @param engineType     its catalog type
	 * @param dependencyFile the export's {@code <name>_dependencies.json}, or a
	 *                       file that does not exist when the archive has none
	 */
	static void recordExportedDependencies(User user, String engineId, IEngine.CATALOG_TYPE engineType,
			File dependencyFile) {
		List<Map<String, Object>> exportedDependencies = SecurityCatalogDependencyUtils
				.readDependencyFile(dependencyFile);
		if (dependencyFile.isFile() && !dependencyFile.delete()) {
			classLogger.warn("Unable to delete the dependency file of uploaded engine {}",
					Utility.cleanLogString(engineId));
		}
		if (exportedDependencies.isEmpty()) {
			return;
		}
		SecurityCatalogDependencyUtils.recordAfterSave(engineId,
				() -> SecurityCatalogDependencyUtils.replaceAllDependencies(user, engineId, engineType.name(),
						SecurityCatalogDependencyUtils.fromExported(exportedDependencies)));
	}

	/**
	 * 
	 * @param fileToDelete
	 */
	private void cleanUpFolders(File... fileToDelete) {
		for (File f : fileToDelete) {
			if (f != null && f.exists()) {
				try {
					FileUtils.forceDelete(f);
				} catch (IOException e) {
					classLogger.error("Error on clean up attempting to delete " + f.getAbsolutePath(), e);
				}
			}
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Import a new engine. The user who uploads will by default be the owner of the engine")
				.key(ReactorKeysEnum.FILE_PATH,
						"This is a required value containing the relative file path of the single zip file to be imported")
				.key(ReactorKeysEnum.SPACE,
						"This is an optional field to determine the space in which the relative file path exists (user project space, current insight space, project id space).")
				.key(ReactorKeysEnum.GLOBAL, "This is a required value to determine if the engine is public or private")
				.key(ReactorKeysEnum.ENGINE_TYPE,
						"An optional engine type, such as MODEL or GUARDRAIL. When it is given, the upload is refused unless the file holds an engine of that type. Without it, the engine is uploaded as the type its file holds.");
	}

}
