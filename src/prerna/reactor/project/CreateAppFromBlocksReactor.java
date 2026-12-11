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
package prerna.reactor.project;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import prerna.auth.User;
import prerna.cluster.util.ClusterUtil;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.project.impl.ProjectPortalsHelper;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.AssetUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;
import prerna.util.git.GitRepoUtils;
import prerna.util.gson.GsonUtility;

/**
 * Creates a blocks app project from the given blocks json and commits the json
 * to the project's portals folder.
 *
 * @deprecated the blocks app is being phased out
 */
@Deprecated
public class CreateAppFromBlocksReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(CreateAppFromBlocksReactor.class);

	private static final String CLASS_NAME = CreateAppFromBlocksReactor.class.getName();

	@Deprecated
	public CreateAppFromBlocksReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.CATALOG_NAME.getKey() + "," + ReactorKeysEnum.PROJECT.getKey(),
				ReactorKeysEnum.GLOBAL.getKey(), ReactorKeysEnum.PROVIDER.getKey(), ReactorKeysEnum.URL.getKey(),
				ReactorKeysEnum.JSON.getKey() };
	}

	@Deprecated
	@Override
	public NounMetadata execute() {
		Logger logger = getLogger(CLASS_NAME);

		organizeKeys();
		int index = 1;

		String newProjectName = this.keyValue.get(ReactorKeysEnum.CATALOG_NAME.getKey());
		// if project name is not valid, throw error
		if (!Utility.validateName(newProjectName)) {
			// error and redirect to try again
			throw new IllegalArgumentException(
					"Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.");
		}

		boolean global = Boolean.parseBoolean(this.keyValue.get(this.keysToGet[index++]) + "");
		String gitProvider = this.keyValue.get(this.keysToGet[index++]);
		String gitCloneUrl = this.keyValue.get(this.keysToGet[index++]);

		Map<String, Object> json = getBlocksJSON();
		if (json == null || json.isEmpty()) {
			throw new IllegalArgumentException("Must provide the blocks JSON");
		}

		User user = this.insight.getUser();
		// Create new project
		IProject newProject = ProjectHelper.generateNewProject(newProjectName, IProject.PROJECT_TYPE.BLOCKS, global,
				gitProvider, gitCloneUrl, user, logger);

		String portalsFolder = AssetUtility.getProjectPortalsFolder(newProject.getProjectId());
		File blocksJsonFile = new File(portalsFolder + "/" + IProject.BLOCK_FILE_NAME);
		try {
			GsonUtility.writeObjectToJsonFile(blocksJsonFile,
					new GsonBuilder().setPrettyPrinting().disableHtmlEscaping().create(), json);
		} catch (IOException e) {
			classLogger.error("Failed to write the blocks json to {} for new project '{}'", blocksJsonFile,
					newProject.getProjectId(), e);
			throw new IllegalArgumentException(
					"New project was created but could not write the blocks json to the project folder. Errror = "
							+ e.getMessage());
		}

		// add file to git
		List<String> files = new ArrayList<>();
		files.add(blocksJsonFile.getAbsolutePath());
		String projectVersionFolder = AssetUtility.getProjectVersionFolder(newProject.getProjectName(),
				newProject.getProjectId());
		GitRepoUtils.addSpecificFiles(projectVersionFolder, files);
		// commit it
		GitRepoUtils.commitAddedFiles(projectVersionFolder, "Initial creation of project", user);

		if (ClusterUtil.IS_CLUSTER) {
			logger.info("Syncing project for cloud backup");
			ClusterUtil.pushProjectFolder(newProject, projectVersionFolder);
		}
		ProjectPortalsHelper.notePortalChange(user, newProject.getProjectId());

		Map<String, Object> retMap = UploadUtilities.getProjectReturnData(this.insight.getUser(),
				newProject.getProjectId());
		UserAuditTrailUtils.recordProjectLifecycle(user, AuditEventType.PROJECT_CREATE, newProject.getProjectId(),
				newProjectName, Map.of("projectType", "BLOCKS", "global", global, "creationMethod", "BLOCKS"));
		return new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP, PixelOperationType.MARKET_PLACE_ADDITION);
	}

	private Map<String, Object> getBlocksJSON() {
		GenRowStruct mapGrs = this.store.getGenRowStruct(ReactorKeysEnum.JSON.getKey());
		if (mapGrs != null && !mapGrs.isEmpty()) {
			List<NounMetadata> mapInputs = mapGrs.getNounsOfType(PixelDataType.MAP);
			if (mapInputs != null && !mapInputs.isEmpty()) {
				return (Map<String, Object>) mapInputs.get(0).getValue();
			}

			List<NounMetadata> strGrs = mapGrs.getNounsOfType(PixelDataType.CONST_STRING);
			if (strGrs != null && !strGrs.isEmpty()) {
				String mapStr = (String) strGrs.get(0).getValue();
				return new Gson().fromJson(mapStr, Map.class);
			}
		}
		List<NounMetadata> mapInputs = this.curRow.getNounsOfType(PixelDataType.MAP);
		if (mapInputs != null && !mapInputs.isEmpty()) {
			return (Map<String, Object>) mapInputs.get(0).getValue();
		}

		return null;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Creates a new BLOCKS app with the given name from a blocks JSON, commits the JSON as the app's first version, and returns the new app's details.")
				.key(ReactorKeysEnum.GLOBAL, key -> key.type(Boolean.class))
				.key(ReactorKeysEnum.CATALOG_NAME,
						"The name for this project. Note: the project ID is randomly generated and is not passed into this method")
				.key(ReactorKeysEnum.PROVIDER,
						"The GIT provider - user must be logged in with this provider for credentials")
				.key(ReactorKeysEnum.URL, "The GIT repository URL to clone for this project").key(ReactorKeysEnum.JSON,
						key -> key.type(Map.class).description("The JSON that represents the blocks for the app"));
	}

}
