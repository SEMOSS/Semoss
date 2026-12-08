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
package prerna.reactor.venv.upload;

import java.io.File;
import java.util.Arrays;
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
import prerna.cluster.util.CopyFilesToEngineRunner;
import prerna.engine.api.IEngine;
import prerna.engine.api.IVenvEngine;
import prerna.engine.api.VenvTypeEnum;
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
import prerna.util.smssjson.SmssJsonSync;

public class CreateVenvEngineReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(CreateVenvEngineReactor.class);

	private static final String CATALOG_NAME_KEYS = ReactorKeysEnum.CATALOG_NAME.getKey() + "," + ReactorKeysEnum.VENV.getKey();

	public CreateVenvEngineReactor() {
		this.keysToGet = new String[] { CATALOG_NAME_KEYS, ReactorKeysEnum.VENV_DETAILS.getKey(),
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

		// When adding virtual environment engines is kept for admins, a user who
		// is not an admin is refused
		if (CatalogAdminSettings.adminOnly(Resource.VENV, Operation.ADD) && !SecurityAdminUtils.userIsAdmin(user)) {
			throwFunctionalityOnlyExposedForAdminsError();
		}

		organizeKeys();

		String venvName = getVenvName();
		// if venv name is not valid throw error
		if (!Utility.validateName(venvName)) {
			// error and redirect to try again
			throw new IllegalArgumentException(
					"Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.");
		}

		// String venvName = getVenvName();
		Map<String, Object> venvDetails = getVenvDetails();
		boolean global = Boolean.parseBoolean(this.keyValue.get(ReactorKeysEnum.GLOBAL.getKey()) + "");

		NounMetadata warning = null;
		// When making virtual environments public is kept for admins, a public
		// request from a user who is not an admin creates a private engine with a
		// warning
		if (global) {
			if (CatalogAdminSettings.adminOnly(IEngine.CATALOG_TYPE.VENV, Operation.SET_PUBLIC)
					&& !SecurityAdminUtils.userIsAdmin(user)) {
				warning = NounMetadata.getWarningNounMessage(
						"Public access can only be enabled by administrators. This item will be created as private.");
				global = false;
			}
		}

		String venvTypeStr = (String) venvDetails.get(IVenvEngine.VENV_TYPE);
		if (venvTypeStr == null || (venvTypeStr = venvTypeStr.trim()).isEmpty()) {
			throw new IllegalArgumentException("Must define the virtual environment type");
		}

		VenvTypeEnum venvType = null;
		try {
			venvType = VenvTypeEnum.getEnumFromName(venvTypeStr);
		} catch (Exception e) {
			throw new IllegalArgumentException("Invalid virtual environment type " + venvTypeStr);
		}

		String venvId = UUID.randomUUID().toString();
		File tempSmss = null;
		File smssFile = null;
		File specificEngineFolder = null;
		IVenvEngine venv = null;
		try {
			// validate engine
			UploadUtilities.validateEngine(IEngine.CATALOG_TYPE.VENV, user, venvName, venvId);
			specificEngineFolder = UploadUtilities.generateSpecificEngineFolder(IEngine.CATALOG_TYPE.VENV, venvId,
					venvName);

			String venvClass = venvType.getVenvClass();
			venv = (IVenvEngine) Class.forName(venvClass).newInstance();
			tempSmss = UploadUtilities.createTemporaryVenvSmss(venvId, venvName, venvClass, venvDetails);

			// store in DIHelper so that when we move temp smss to smss it doesn't try to
			// reload again
			UploadUtilities.addEngineToDIHelperToIgnoreEngineWatchers(venvId, tempSmss.getAbsolutePath());
			venv.open(tempSmss.getAbsolutePath());

			smssFile = new File(tempSmss.getAbsolutePath().replace(".temp", ".smss"));
			FileUtils.copyFile(tempSmss, smssFile);
			tempSmss.delete();
			venv.setSmssFilePath(smssFile.getAbsolutePath());
			UploadUtilities.addEngineToDIHelper(venvId, venvName, venv, smssFile);
			SecurityEngineUtils.addEngine(venvId, global, user);

			SecurityEngineUtils.addEngineOwner(user, venvId);

			ClusterUtil.pushEngine(venvId);

			// every engine keeps an smss.json, the source of truth for its catalog settings

			SmssJsonSync.loaded(user, venvId);

			// The environment is built after the engine is registered and pushed, so
			// in a cluster the files in the engine folder are copied to cloud
			// storage again, on a background thread, once the build is done
			venv.pullRequirementsFile();
			venv.createVirtualEnv();
			UserAuditTrailUtils.recordEngineLifecycle(user, AuditEventType.ENGINE_CREATE, AuditTargetType.VENV, venvId,
					venvName, Map.of("global", global, "venvType", venvType.getVenvName()));

			if (ClusterUtil.IS_CLUSTER) {
				File[] engineSubFiles = specificEngineFolder.listFiles();

				String[] subFilesAbsolutePaths = Arrays.stream(engineSubFiles).map(File::getAbsolutePath)
						.toArray(String[]::new);

				Thread copyFilesToCloudThread = new Thread(
						new CopyFilesToEngineRunner(venvId, venv.getCatalogType(), subFilesAbsolutePaths));
				copyFilesToCloudThread.start();
			}

		} catch (Exception e) {
			classLogger.error("Failed to create venv engine {} ({})", venvName, venvId, e);
			// Closes the engine and deletes its smss files, its engine folder, its
			// DIHelper entries and its stored secrets; the run then goes on to the
			// return below
			UploadUtilities.cleanUpCreateNewError(venv, venvId, tempSmss, smssFile, specificEngineFolder);
		}

		Map<String, Object> retMap = UploadUtilities.getEngineReturnData(this.insight.getUser(), venvId);
		NounMetadata retNoun = new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP,
				PixelOperationType.MARKET_PLACE_ADDITION);
		if (warning != null) {
			retNoun.addAdditionalReturn(warning);
		}
		return retNoun;
	}

	/**
	 * 
	 * @return
	 */
	private String getVenvName() {
		List<String> strValues = getListStringForAliasedKey(CATALOG_NAME_KEYS);
		if (!strValues.isEmpty()) {
			return strValues.get(0).trim();
		}

		strValues = this.curRow.getAllStrValues();
		if (strValues != null && !strValues.isEmpty()) {
			return strValues.get(0).trim();
		}

		throw new NullPointerException("Must define the name of the new virtual environment engine");
	}

	/**
	 * 
	 * @return
	 */
	private Map<String, Object> getVenvDetails() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.VENV_DETAILS.getKey());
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

		throw new NullPointerException("Must define the properties for the new virtual environment engine");
	}

}
