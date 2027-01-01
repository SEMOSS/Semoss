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
package prerna.reactor.function.upload;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.CatalogAdminSettings.Resource;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.FunctionTypeEnum;
import prerna.engine.api.IEngine;
import prerna.engine.api.IFunctionEngine;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.security.CatalogDependencyDerivation;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.EngineUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;
import prerna.util.git.GitRepoUtils;

/**
 * Creates a function engine from the name, the type and the settings the caller
 * gives, and makes the caller its owner. The files named in filePath are moved
 * from the insight into the engine, for the type LOCAL_PYTHON only. When a step
 * fails, what was made of the engine is deleted, the files stay in the insight,
 * and the error comes back as the result.
 */
public class CreateFunctionEngineReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(CreateFunctionEngineReactor.class);

	public CreateFunctionEngineReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.CATALOG_NAME.getKey() + "," + ReactorKeysEnum.FUNCTION.getKey(),
				ReactorKeysEnum.FUNCTION_DETAILS.getKey(), ReactorKeysEnum.FILE_PATH.getKey() };
		this.keyRequired = new int[] { 1, 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		User user = requireUser();

		// throw error if the user doesn't have rights to publish new engines
		if (AbstractSecurityUtils.adminSetPublisher() && !SecurityQueryUtils.userIsPublisher(this.insight.getUser())) {
			throwUserNotPublisherError();
		}

		// When adding function engines is kept for admins, a user who is not an
		// admin is refused
		if (CatalogAdminSettings.adminOnly(Resource.FUNCTION, Operation.ADD) && !SecurityAdminUtils.userIsAdmin(user)) {
			throwFunctionalityOnlyExposedForAdminsError();
		}

		organizeKeys();

		String functionName = this.keyValue.get(ReactorKeysEnum.CATALOG_NAME.getKey());
		if (functionName == null || (functionName = functionName.trim()).isEmpty()) {
			throw new NullPointerException("Must define the name of the new function engine");
		}
		// if function name is not valid, throw error
		if (!Utility.validateName(functionName)) {
			// error and redirect to try again
			throw new IllegalArgumentException(
					"Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.");
		}

		Map<String, Object> functionDetails = getMapFromKeyOrCurRow(ReactorKeysEnum.FUNCTION_DETAILS.getKey());
		if (functionDetails == null) {
			throw new NullPointerException("Must define the properties for the new function engine");
		}
		String functionTypeStr = (String) functionDetails.get(IFunctionEngine.FUNCTION_TYPE);
		if (functionTypeStr == null || (functionTypeStr = functionTypeStr.trim()).isEmpty()) {
			throw new IllegalArgumentException("Must define the function type");
		}
		FunctionTypeEnum functionType = null;
		try {
			functionType = FunctionTypeEnum.getEnumFromName(functionTypeStr);
		} catch (Exception e) {
			throw new IllegalArgumentException("Invalid function type " + functionTypeStr, e);
		}

		String functionId = UUID.randomUUID().toString();
		File tempSmss = null;
		File smssFile = null;
		File specificEngineFolder = null;
		List<File> copiedFiles = new ArrayList<>();
		IFunctionEngine function = null;
		try {
			// validate engine
			UploadUtilities.validateEngine(IEngine.CATALOG_TYPE.FUNCTION, user, functionName, functionId);
			specificEngineFolder = UploadUtilities.generateSpecificEngineFolder(IEngine.CATALOG_TYPE.FUNCTION,
					functionId, functionName);
			File specificEngineAssetsFolder = UploadUtilities
					.generateSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.FUNCTION, functionId, functionName);

			// Only a LOCAL_PYTHON function takes the uploaded files, copied from the
			// insight folder into the engine's assets folder
			if (functionType == FunctionTypeEnum.LOCAL_PYTHON) {
				copyFilesToEngineFolder(specificEngineAssetsFolder, copiedFiles);
			}

			String functionClass = functionType.getFunctionClass();
			function = (IFunctionEngine) Class.forName(functionClass).getDeclaredConstructor().newInstance();
			tempSmss = UploadUtilities.createTemporaryFunctionSmss(functionId, functionName, functionClass,
					functionDetails);

			// store in DIHelper so that when we move temp smss to smss it doesn't try to
			// reload again
			UploadUtilities.addEngineToDIHelperToIgnoreEngineWatchers(functionId, tempSmss.getAbsolutePath());
			function.open(tempSmss.getAbsolutePath());

			smssFile = new File(tempSmss.getAbsolutePath().replace(".temp", ".smss"));
			FileUtils.copyFile(tempSmss, smssFile);
			tempSmss.delete();
			function.setSmssFilePath(smssFile.getAbsolutePath());
			UploadUtilities.addEngineToDIHelper(functionId, functionName, function, smssFile);
			// The engine is added to the security database as private, then the
			// engines its details name are saved as its dependencies
			SecurityEngineUtils.addEngine(functionId, false, user);
			CatalogDependencyDerivation.syncSmss(user, functionId, IEngine.CATALOG_TYPE.FUNCTION.name(),
					functionDetails);

			SecurityEngineUtils.addEngineOwner(user, functionId);

			// Initialize git and commit initial engine files
			try {
				String versionFolder = EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.FUNCTION,
						functionId, functionName);
				GitRepoUtils.init(versionFolder);
				GitRepoUtils.addAllFiles(versionFolder, false);
				AccessToken accessToken = user.getAccessToken(user.getPrimaryLogin());
				GitRepoUtils.commitAddedFiles(versionFolder, "initial: created function engine " + functionName,
						accessToken.getUsername(), accessToken.getEmail());
			} catch (Exception e) {
				classLogger.warn("Unable to initialize git for function engine {}", functionId, e);
			}

			ClusterUtil.pushEngine(functionId);
			UserAuditTrailUtils.recordEngineLifecycle(user, AuditEventType.FUNCTION_CREATE, AuditTargetType.FUNCTION,
					functionId, functionName, Map.of("functionType", functionType.getFunctionName()));
		} catch (Exception e) {
			classLogger.error("Unable to create function engine '{}' ({})", functionName, functionId, e);
			// Closes the engine and deletes its smss files, its folder, its DIHelper
			// entries and its stored secrets; the error comes back as the result
			// instead of being thrown
			UploadUtilities.cleanUpCreateNewError(function, functionId, tempSmss, smssFile, specificEngineFolder);
			// cleanUpCreateNewError leaves the security database alone, so the
			// engine's rows there are deleted here
			if (SecurityEngineUtils.containsEngineId(functionId)) {
				SecurityEngineUtils.deleteEngine(user, functionId);
			}
			// The message of a file error names the file by its path on the server
			String message = e instanceof IOException ? "Could not create the function engine " + functionName
					: e.getMessage();
			return new NounMetadata(message, PixelDataType.CONST_STRING, PixelOperationType.ERROR);
		}

		// The engine has its own copy, so the files leave the insight
		for (File file : copiedFiles) {
			try {
				FileUtils.forceDelete(file);
			} catch (IOException e) {
				classLogger.warn("Failed to delete {} after it was copied to function engine {}",
						Utility.cleanLogString(file.getPath()), functionId, e);
			}
		}

		Map<String, Object> retMap = UploadUtilities.getEngineReturnData(this.insight.getUser(), functionId);
		return new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP, PixelOperationType.MARKET_PLACE_ADDITION);
	}

	/**
	 * Copies the files that the caller names from the insight into the assets
	 * folder of the new engine.
	 *
	 * @param assetsFolder the assets folder of the engine
	 * @param copiedFiles  the files in the insight that were copied, which this
	 *                     method adds to
	 * @throws IOException              when a file cannot be copied
	 * @throws IllegalArgumentException when a file does not exist, or two of them
	 *                                  have the same name
	 */
	private void copyFilesToEngineFolder(File assetsFolder, List<File> copiedFiles) throws IOException {
		String insightFolder = this.insight.getInsightFolder();

		// see if added as key
		GenRowStruct grs = getGenRowStruct(ReactorKeysEnum.FILE_PATH.getKey());
		if (grs != null && !grs.isEmpty()) {
			int size = grs.size();
			for (int i = 0; i < size; i++) {
				String filePath = grs.get(i).toString();
				File file = Utility.fileInFolder(insightFolder, filePath);
				if (!file.isFile()) {
					throw new IllegalArgumentException("File not found: " + filePath);
				}
				File copy = new File(assetsFolder, file.getName());
				if (copy.exists()) {
					throw new IllegalArgumentException("Two files have the name " + file.getName());
				}
				FileUtils.copyFile(file, copy);
				copiedFiles.add(file);
			}
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Create and register a function engine from the supplied function metadata. The reactor validates the
				engine type, creates its assets and SMSS configuration, assigns the caller as an owner, initializes
				version control, and synchronizes the engine to the cluster.
				""").key(ReactorKeysEnum.CATALOG_NAME,
				"The catalog name for the new function engine. The name must be unique and contain only supported engine-name characters.")
				.key(ReactorKeysEnum.FUNCTION_DETAILS, """
						The function-engine SMSS properties. The map must include FUNCTION_TYPE and the configuration
						required by that engine type, such as FUNCTION_NAME, FUNCTION_DESCRIPTION, parameters,
						credentials, connection settings, or provider-specific options.
						""").key(ReactorKeysEnum.FILE_PATH, """
						Optional path to a file in the current insight folder. For LOCAL_PYTHON engines, each supplied
						file is moved into the new engine assets folder once the engine is created.
						""");
	}
}
