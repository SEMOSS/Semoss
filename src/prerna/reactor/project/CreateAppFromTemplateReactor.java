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
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONObject;

import prerna.auth.User;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.cluster.util.DeleteProjectRunner;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.AssetUtility;
import prerna.util.FileSystemUtil;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

/**
 * Creates a new project as a copy of a template project that the user may
 * clone. The asset files and the image are copied. For a workspace, its
 * description, prompt, settings, resources, dependencies and tags are copied as
 * well, except for the tag that marks a project as managed by the platform.
 */
public class CreateAppFromTemplateReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(CreateAppFromTemplateReactor.class);

	private static final String CLASS_NAME = CreateAppFromTemplateReactor.class.getName();

	// PROJECTMETA tag marking a project as platform-managed;
	// never copied onto a clone
	private static final String SYSTEM_TAG = "SYSTEM";

	public CreateAppFromTemplateReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.CATALOG_NAME.getKey() + "," + ReactorKeysEnum.PROJECT.getKey(),
				ReactorKeysEnum.PROJECT_TEMPLATE.getKey(), ReactorKeysEnum.GLOBAL.getKey(),
				ReactorKeysEnum.PROVIDER.getKey(), ReactorKeysEnum.URL.getKey() };
	}

	@Override
	public NounMetadata execute() {
		Logger logger = getLogger(CLASS_NAME);

		organizeKeys();
		int index = 1;
		String newProjectName = this.keyValue.get(ReactorKeysEnum.CATALOG_NAME.getKey());
		String projectTemplateId = this.keyValue.get(this.keysToGet[index++]);
		boolean global = Boolean.parseBoolean(this.keyValue.get(this.keysToGet[index++]) + "");
		String gitProvider = this.keyValue.get(this.keysToGet[index++]);
		String gitCloneUrl = this.keyValue.get(this.keysToGet[index++]);
		// the same name rules as creating a project
		if (newProjectName == null || !Utility.validateName(newProjectName)) {
			throw new IllegalArgumentException(
					"Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.");
		}

		// make sure valid id for user
		if (!SecurityProjectUtils.userCanViewProject(this.insight.getUser(), projectTemplateId)) {
			// you dont have access
			throw new IllegalArgumentException(
					"The template you are attempting to use does not exist or user does not have access to the project");
		}
		// Instantiate an object using the projectTemplate
		IProject templateProject = Utility.getProject(projectTemplateId);
		if (templateProject == null) {
			throw new IllegalArgumentException("Could not find or load project = " + projectTemplateId);
		}

		// Use the template to populate the parameters needed to create the new project
		IProject.PROJECT_TYPE projectEnumType = templateProject.getProjectType();
		if (!SecurityProjectUtils.userCanCloneProject(this.insight.getUser(), projectTemplateId)) {
			throw new IllegalArgumentException("This project is not a template, so only its owners can clone it.");
		}
		if (SecurityProjectUtils.isDigitalTwin(projectTemplateId)) {
			// the clone would be an ordinary project holding every file of the twin
			throw new IllegalArgumentException("A persona cannot be cloned.");
		}

		// Create new project
		IProject newProject = ProjectHelper.generateNewProject(newProjectName, projectEnumType, global, gitProvider,
				gitCloneUrl, this.insight.getUser(), logger);

		String templateProjectVersionFolder = AssetUtility.getProjectVersionFolder(templateProject.getProjectName(),
				projectTemplateId);
		String newProjectVersionFolder = AssetUtility.getProjectVersionFolder(newProjectName,
				newProject.getProjectId());

		// now we just need to move over the files for assets
		String templateProjectAssetFolder = AssetUtility.getProjectAssetsFolder(projectTemplateId);
		String newProjectAssetFolder = AssetUtility.getProjectAssetsFolder(newProject.getProjectId());

		try {
			FileSystemUtil.copyDirectory(new File(templateProjectAssetFolder), new File(newProjectAssetFolder),
					templateProjectAssetFolder, false);

			// also see for image
			File templateImage = new File(templateProjectVersionFolder, "image.png");
			if (templateImage.exists()
					&& !Utility.isLinkOutOfFolder(Path.of(templateProjectVersionFolder), templateImage.toPath())) {
				Files.copy(templateImage.toPath(), new File(newProjectVersionFolder, "image.png").toPath(),
						StandardCopyOption.REPLACE_EXISTING);
			}

			if (ClusterUtil.IS_CLUSTER) {
				logger.info("Syncing project for cloud backup");
				ClusterUtil.pushProjectFolder(newProject, newProjectVersionFolder);
			}
		} catch (IOException e) {
			classLogger.error("Failed to copy the assets of template {} to the new project {}",
					Utility.cleanLogString(projectTemplateId), newProject.getProjectId(), e);
			deleteNewProject(newProject);
			throw new IllegalArgumentException(
					"Could not create the project, because the files of the template could not be copied", e);
		}

		if (IProject.PROJECT_TYPE.WORKSPACE == projectEnumType) {
			try {
				User user = this.insight.getUser();
				String newProjectId = newProject.getProjectId();

				Map<String, Object> sourceEntry = ModelInferenceLogsUtils.getWorkspaceEntry(projectTemplateId);
				String sourceDescription = sourceEntry != null ? (String) sourceEntry.get("description") : null;
				String sourceSystemPrompt = sourceEntry != null ? (String) sourceEntry.get("system_prompt") : null;
				JSONObject sourceConfigJson = ModelInferenceLogsUtils.getWorkspaceConfigJson(projectTemplateId);
				List<Map<String, Object>> sourceResources = ModelInferenceLogsUtils
						.getWorkspaceResourcesByType(projectTemplateId, null);

				List<Map<String, String>> clonedResources = new ArrayList<>();
				if (sourceResources != null) {
					for (Map<String, Object> r : sourceResources) {
						String resourceId = (String) r.get("resource_id");
						String resourceType = (String) r.get("resource_type");
						String resourceSubtype = (String) r.get("resource_subtype");
						Map<String, String> entry = new HashMap<>();
						entry.put("workspace_resource_id", UUID.randomUUID().toString());
						entry.put("workspace_id", newProjectId);
						entry.put("resource_id", resourceId);
						entry.put("resource_type", resourceType);
						entry.put("resource_subtype", resourceSubtype);
						clonedResources.add(entry);
					}
				}

				SecurityCatalogDependencyUtils.recordAfterSave(newProjectId,
						() -> SecurityCatalogDependencyUtils.replaceAllDependencies(user, newProjectId,
								SecurityCatalogDependencyUtils.resolveCatalogType(newProjectId),
								SecurityCatalogDependencyUtils.fromExported(
										SecurityCatalogDependencyUtils.getDependencyDetails(projectTemplateId))));
				// the workspace row, its CONFIG_JSON and its resources are saved in one write
				ModelInferenceLogsUtils.importWorkspaceEntry(newProjectId, User.getPrimaryUserIdAndTypePair(user),
						newProjectName, sourceDescription, sourceSystemPrompt, true,
						sourceConfigJson != null ? sourceConfigJson.toString() : null, clonedResources, false);

				Map<String, Object> sourceTagMeta = SecurityProjectUtils.getAggregateProjectMetadata(projectTemplateId,
						Arrays.asList("tag"), false);
				Object sourceTagValue = sourceTagMeta.get("tag");
				List<Object> sourceTags = new ArrayList<>();
				if (sourceTagValue instanceof List) {
					sourceTags.addAll((List<?>) sourceTagValue);
				} else if (sourceTagValue != null) {
					sourceTags.add(sourceTagValue);
				}
				List<Object> clonedTags = new ArrayList<>();
				for (Object tag : sourceTags) {
					if (tag != null && !SYSTEM_TAG.equalsIgnoreCase(tag.toString())) {
						clonedTags.add(tag);
					}
				}
				if (!clonedTags.isEmpty()) {
					Map<String, Object> tagUpdate = new HashMap<>();
					tagUpdate.put("tag", clonedTags);
					SecurityProjectUtils.updateProjectMetadata(user, newProjectId, tagUpdate);
				}
			} catch (Exception e) {
				classLogger.error(
						"Failed to clone workspace inference log entry from template '{}' to new project '{}'.",
						Utility.cleanLogString(projectTemplateId), newProject.getProjectId(), e);
				deleteNewProject(newProject);
				throw new IllegalArgumentException(
						"Failed to create workspace configuration for cloned agent: " + e.getMessage(), e);
			}
		}

		Map<String, Object> retMap = UploadUtilities.getProjectReturnData(this.insight.getUser(),
				newProject.getProjectId());
		UserAuditTrailUtils.recordProjectLifecycle(this.insight.getUser(), AuditEventType.PROJECT_CREATE,
				newProject.getProjectId(), newProjectName,
				Map.of("projectType", projectEnumType.name(), "global", global, "creationMethod", "TEMPLATE"));
		return new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP, PixelOperationType.MARKET_PLACE_ADDITION);
	}

	/**
	 * Deletes the new project when the template could not be copied into it: its
	 * rows in the security database, its files and its copy in cloud storage. A
	 * failure is logged and not thrown.
	 *
	 * @param newProject the project to delete
	 */
	private void deleteNewProject(IProject newProject) {
		String newProjectId = newProject.getProjectId();
		try {
			UploadUtilities.removeProjectFromDIHelper(newProjectId);
			SecurityProjectUtils.deleteProject(this.insight.getUser(), newProjectId);
			newProject.delete();
		} catch (Exception e) {
			classLogger.error("Failed to delete the new project {} after its template could not be copied",
					newProjectId, e);
		}
		if (ClusterUtil.IS_CLUSTER) {
			Thread.ofVirtual().start(new DeleteProjectRunner(newProjectId));
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Creates a new project with the given name as a copy of a template project the user can clone, copying its asset files and image and, for a workspace, its configuration, resources and tags. Returns the new project's details.")
				.key(ReactorKeysEnum.GLOBAL, key -> key.type(Boolean.class))
				.key(ReactorKeysEnum.CATALOG_NAME,
						"The name for this project. Note: the project ID is randomly generated and is not passed into this method")
				.key("projectTemplate", "The id of the existing project that is serving as the template for the copy")
				.key(ReactorKeysEnum.PROVIDER,
						"The GIT provider - user must be logged in with this provider for credentials")
				.key(ReactorKeysEnum.URL, "The GIT repository URL to clone for this project");
	}

}
