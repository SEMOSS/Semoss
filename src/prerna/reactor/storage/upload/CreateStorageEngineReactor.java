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
package prerna.reactor.storage.upload;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.CatalogAdminSettings.Resource;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.api.IStorageEngine;
import prerna.engine.api.StorageTypeEnum;
import prerna.engine.impl.SmssFileSettingsGuard;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

/**
 * Creates a storage engine from a name and the details of its storage, such as
 * the bucket and the keys. The user who creates it becomes its owner.
 */
public class CreateStorageEngineReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(CreateStorageEngineReactor.class);

	private static final String CATALOG_NAME_KEYS = ReactorKeysEnum.CATALOG_NAME.getKey() + ","
			+ ReactorKeysEnum.STORAGE.getKey();

	public CreateStorageEngineReactor() {
		this.keysToGet = new String[] { CATALOG_NAME_KEYS, ReactorKeysEnum.STORAGE_DETAILS.getKey(),
				ReactorKeysEnum.GLOBAL.getKey() };
		this.keyRequired = new int[] { 1, 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		User user = requireUser();

		// throw error is user doesn't have rights to publish new databases
		if (AbstractSecurityUtils.adminSetPublisher() && !SecurityQueryUtils.userIsPublisher(this.insight.getUser())) {
			throwUserNotPublisherError();
		}

		// When adding storage engines is kept for admins, a user who is not an
		// admin is refused
		if (CatalogAdminSettings.adminOnly(Resource.STORAGE, Operation.ADD) && !SecurityAdminUtils.userIsAdmin(user)) {
			throwFunctionalityOnlyExposedForAdminsError();
		}

		organizeKeys();

		String storageName = getStorageName();
		// if storage name is not valid throw error
		if (!Utility.validateName(storageName)) {
			// error and redirect to try again
			throw new IllegalArgumentException(
					"Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.");
		}

		Map<String, Object> storageDetails = getStorageDetails();
		boolean global = Boolean.parseBoolean(this.keyValue.get(ReactorKeysEnum.GLOBAL.getKey()) + "");
		NounMetadata warning = null;
		// When making storage public is kept for admins, a public request from a
		// user who is not an admin creates a private engine and returns a warning
		if (global) {
			if (CatalogAdminSettings.adminOnly(IEngine.CATALOG_TYPE.STORAGE, Operation.SET_PUBLIC)
					&& !SecurityAdminUtils.userIsAdmin(user)) {
				warning = NounMetadata.getWarningNounMessage(
						"Public access can only be enabled by administrators. This item will be created as private.");
				global = false;
			}
		}
		String storageTypeStr = (String) storageDetails.get(IStorageEngine.STORAGE_TYPE);
		if (storageTypeStr == null || (storageTypeStr = storageTypeStr.trim()).isEmpty()) {
			throw new IllegalArgumentException("Must define the storage type");
		}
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

		String storageId = UUID.randomUUID().toString();
		File tempSmss = null;
		File smssFile = null;
		File specificEngineFolder = null;
		IStorageEngine storage = null;
		try {
			// validate engine
			UploadUtilities.validateEngine(IEngine.CATALOG_TYPE.STORAGE, user, storageName, storageId);
			specificEngineFolder = UploadUtilities.generateSpecificEngineFolder(IEngine.CATALOG_TYPE.STORAGE, storageId,
					storageName);

			String storageClass = storageType.getStorageClass();
			storage = (IStorageEngine) Class.forName(storageClass).getDeclaredConstructor().newInstance();
			tempSmss = UploadUtilities.createTemporaryStorageSmss(storageId, storageName, storageClass, storageDetails);

			// store in DIHelper so that when we move temp smss to smss it doesn't try to
			// reload again
			UploadUtilities.addEngineToDIHelperToIgnoreEngineWatchers(storageId, tempSmss.getAbsolutePath());
			// the details can name a file of the server,
			// such as the key of a service account
			SmssFileSettingsGuard.requireUserCanCreate(user, IEngine.CATALOG_TYPE.STORAGE,
					Utility.loadProperties(tempSmss.getAbsolutePath()));
			storage.open(tempSmss.getAbsolutePath());

			smssFile = new File(tempSmss.getAbsolutePath().replace(".temp", ".smss"));
			FileUtils.copyFile(tempSmss, smssFile);
			tempSmss.delete();
			storage.setSmssFilePath(smssFile.getAbsolutePath());
			UploadUtilities.addEngineToDIHelper(storageId, storageName, storage, smssFile);
			SecurityEngineUtils.addEngine(storageId, global, user);

			SecurityEngineUtils.addEngineOwner(user, storageId);

			ClusterUtil.pushEngine(storageId);
			UserAuditTrailUtils.recordEngineLifecycle(user, AuditEventType.STORAGE_CREATE, AuditTargetType.STORAGE,
					storageId, storageName, Map.of("global", global, "storageType", storageType.getStorageName()));
		} catch (Exception e) {
			classLogger.error("Failed to create storage engine name={} id={}, cleaning up what was written",
					storageName, storageId, e);
			// Closes the engine and deletes its smss files, its engine folder, its
			// DIHelper entries and its stored secrets
			UploadUtilities.cleanUpCreateNewError(storage, storageId, tempSmss, smssFile, specificEngineFolder);
			throw new IllegalArgumentException("Failed to create storage engine. Error: " + e.getMessage(), e);
		}

		Map<String, Object> retMap = UploadUtilities.getEngineReturnData(this.insight.getUser(), storageId);
		NounMetadata retNoun = new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP,
				PixelOperationType.MARKET_PLACE_ADDITION);
		if (warning != null) {
			retNoun.addAdditionalReturn(warning);
		}
		return retNoun;
	}

	/**
	 * Reads the name of the new engine from its key, or else from the first text
	 * that is passed without a key.
	 *
	 * @return the name, without spaces around it
	 */
	private String getStorageName() {
		List<String> strValues = getListStringForAliasedKey(CATALOG_NAME_KEYS);
		if (!strValues.isEmpty()) {
			return strValues.get(0).trim();
		}

		strValues = this.curRow.getAllStrValues();
		if (strValues != null && !strValues.isEmpty()) {
			return strValues.get(0).trim();
		}

		throw new NullPointerException("Must define the name of the new storage engine");
	}

	/**
	 * Reads the details of the storage from their key, or else from the first map
	 * that is passed without a key.
	 *
	 * @return the settings of the new engine by their name
	 */
	private Map<String, Object> getStorageDetails() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.STORAGE_DETAILS.getKey());
		if (grs != null && !grs.isEmpty()) {
			List<NounMetadata> mapNouns = grs.getNounsOfType(PixelDataType.MAP);
			if (mapNouns != null && !mapNouns.isEmpty()) {
				return (Map<String, Object>) mapNouns.get(0).getValue();
			}
		}

		List<NounMetadata> mapNouns = this.curRow.getNounsOfType(PixelDataType.MAP);
		if (mapNouns != null && !mapNouns.isEmpty()) {
			return (Map<String, Object>) mapNouns.get(0).getValue();
		}

		throw new NullPointerException("Must define the properties for the new storage engine");
	}

}
