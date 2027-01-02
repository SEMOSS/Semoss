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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonObject;
import com.google.gson.reflect.TypeToken;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.impl.SmssFile;
import prerna.engine.impl.SmssFileSettingsGuard;
import prerna.engine.impl.SmssUtilities;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectExternalAgent;
import prerna.project.impl.ProjectRemoteMCP;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.AgentProjectArchiveUtils;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.UploadInputUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.ZipUtils;
import prerna.util.gson.GsonUtility;

/**
 * Adds a project from a zip file that holds its smss file and its folder, as
 * the project export makes it. The project keeps the id of its smss, which must
 * not be in use on this server, and the user who uploads it becomes its owner.
 * The metadata, dependencies and agent settings in the zip are restored as
 * well. Returns the details of the project.
 */
public class UploadProjectReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(UploadProjectReactor.class);

	private static final String CLASS_NAME = UploadProjectReactor.class.getName();

	public UploadProjectReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey(),
				ReactorKeysEnum.GLOBAL.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		Logger logger = this.getLogger(CLASS_NAME);
		int step = 1;
		String zipFilePath = UploadInputUtility.getFilePath(this.store, this.insight);
		// do we want this project to be accessible to everyone
		boolean global = Boolean.parseBoolean(this.keyValue.get(ReactorKeysEnum.GLOBAL.getKey()) + "");
		// check security
		// Need to check this, will the same methods work/enhanced to check the
		// permissions on project?
		User user = requireUser();

		// throw error is user doesn't have rights to publish new apps
		if (AbstractSecurityUtils.adminSetPublisher() && !SecurityQueryUtils.userIsPublisher(user)) {
			throwUserNotPublisherError();
		}

		// creating a temp folder to unzip project folder and smss
		String randomIdAsDir = UUID.randomUUID().toString();
		String projectFolderPath = Utility.getDIHelperProperty(Constants.BASE_FOLDER) + DIR_SEPARATOR
				+ Constants.PROJECT_FOLDER;
		String randomTempUnzipFolderPath = projectFolderPath + DIR_SEPARATOR + randomIdAsDir;
		File randomTempUnzipF = new File(randomTempUnzipFolderPath);

		// gotta keep track of the smssFile and files unzipped
		Map<String, List<String>> filesAdded = new HashMap<>();
		List<String> fileList = new ArrayList<>();
		String smssFileLoc = null;
		File smssFile = null;
		Properties projectProperties = null;
		JsonObject agentMetadata = null;
		// whether the uploaded project is an agent that runs outside the platform
		boolean externalAgent = false;
		// unzip files to temp project folder
		boolean error = false;
		try {
			logger.info("{}) Unzipping project", step);
			filesAdded = ZipUtils.unzip(zipFilePath, randomTempUnzipFolderPath);
			logger.info("{}) Done", step);
			step++;

			// look for smss file
			fileList = filesAdded.get("FILE");
			logger.info("{}) Searching for smss", step);
			for (String filePath : fileList) {
				// The first smss outside the __MACOSX/ folder that macOS archives add
				// is taken as the project's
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
			logger.info("{}) Done", step);
			step++;

			// delete the files if we were unable to find the smss file
			if (smssFileLoc == null) {
				throw new SemossPixelException("Unable to find " + Constants.SEMOSS_EXTENSION + " file", false);
			}

			projectProperties = Utility.loadProperties(smssFileLoc);
			String projectTypeString = projectProperties.getProperty(Constants.PROJECT_ENUM_TYPE);
			// A smss without a project type is an INSIGHTS project; the admin only
			// settings for the type decide who can upload it and make it public
			IProject.PROJECT_TYPE projectType = projectTypeString == null ? IProject.PROJECT_TYPE.INSIGHTS
					: IProject.PROJECT_TYPE.valueOf(projectTypeString.trim());
			if (CatalogAdminSettings.adminOnly(projectType, Operation.ADD) && !SecurityAdminUtils.userIsAdmin(user)) {
				AbstractReactor.throwFunctionalityOnlyExposedForAdminsError();
			}
			// A public upload the user cannot make is refused, not made private
			if (global && CatalogAdminSettings.adminOnly(projectType, Operation.SET_PUBLIC)
					&& !SecurityAdminUtils.userIsAdmin(user)) {
				SemossPixelException exception = new SemossPixelException(NounMetadata
						.getErrorNounMessage("User can upload a project but cannot make the project public"));
				exception.setContinueThreadOfExecution(false);
				throw exception;
			}
			// the upload is always a new project, so it has no external MCP to keep
			ProjectRemoteMCP.requireUserCanSet(user,
					ValueUtils.trimToNull(projectProperties.getProperty(IProject.MCP_ENDPOINT)), null);
			externalAgent = ProjectExternalAgent.requireUserCanUpload(user, projectProperties, null);
			try {
				// both become the project folder and file names, so check them before they are
				// used in a path
				Utility.requireSafePathSegment(projectProperties.getProperty(Constants.PROJECT), "project id");
				if (projectProperties.getProperty(Constants.PROJECT_ALIAS) != null) {
					Utility.requireSafePathSegment(projectProperties.getProperty(Constants.PROJECT_ALIAS),
							"project name");
				}
				SmssFileSettingsGuard.requireUserCanCreate(user, IEngine.CATALOG_TYPE.PROJECT, projectProperties);
			} catch (IllegalArgumentException e) {
				throw new SemossPixelException(e.getMessage(), false);
			}
			agentMetadata = AgentProjectArchiveUtils.readAgent(new File(randomTempUnzipF,
					SmssUtilities.getUniqueName(projectProperties.getProperty(Constants.PROJECT_ALIAS),
							projectProperties.getProperty(Constants.PROJECT))),
					projectProperties);
		} catch (SemossPixelException e) {
			error = true;
			throw e;
		} catch (Exception e) {
			error = true;
			classLogger.error("Could not unzip the project file {}", Utility.cleanLogString(zipFilePath), e);
			SemossPixelException exception = new SemossPixelException("Error occurred while unzipping the files",
					false);
			exception.initCause(e);
			throw exception;
		} finally {
			if (error) {
				cleanUpFolders(randomTempUnzipF);
			}
		}

		String projectId = null;
		String projectName = null;

		File finalProjectSmssF = null;
		File finalProjectFolderF = null;
		boolean projectAddedToDIHelper = false;
		// true once this upload owns the final project folder and smss; until then
		// those paths can belong to a loaded project or another upload with the same
		// id, so a failed upload leaves them alone
		boolean removeFinalFilesOnError = false;
		try {
			logger.info("{}) Reading smss", step);
			Properties prop = projectProperties;
			projectId = prop.getProperty(Constants.PROJECT);
			projectName = prop.getProperty(Constants.PROJECT_ALIAS);

			// check if project id already exists in security db
			if (SecurityProjectUtils.projectExists(projectId)) {
				cleanUpFolders(randomTempUnzipF);
				SemossPixelException exception = new SemossPixelException(
						NounMetadata.getErrorNounMessage("Project id already exists"));
				exception.setContinueThreadOfExecution(false);
				throw exception;
			}
			try {
				AbstractSecurityUtils.requireNoEngineWithId(projectId);
			} catch (IllegalArgumentException e) {
				cleanUpFolders(randomTempUnzipF);
				SemossPixelException exception = new SemossPixelException(
						NounMetadata.getErrorNounMessage(e.getMessage()));
				exception.setContinueThreadOfExecution(false);
				throw exception;
			}

			logger.info("{}) Done", step);
			step++;

			// zip file has the smss and project folder on the same level
			// need to move these files around
			String tempUnzippedProjectFolderPath = randomTempUnzipFolderPath + DIR_SEPARATOR
					+ SmssUtilities.getUniqueName(projectName, projectId);
			File tempUnzippedProjectF = new File(Utility.normalizePath(tempUnzippedProjectFolderPath));
			finalProjectFolderF = new File(Utility.normalizePath(
					projectFolderPath + DIR_SEPARATOR + SmssUtilities.getUniqueName(projectName, projectId)));
			finalProjectSmssF = new File(Utility.normalizePath(projectFolderPath + DIR_SEPARATOR
					+ SmssUtilities.getUniqueName(projectName, projectId) + Constants.SEMOSS_EXTENSION));

			// need to ignore file watcher
			if (InternalUtility.addProjectId(projectId)) {
				projectAddedToDIHelper = true;
				removeFinalFilesOnError = true;
			} else {
				SemossPixelException exception = new SemossPixelException(
						NounMetadata.getErrorNounMessage("Project id already exists"));
				exception.setContinueThreadOfExecution(false);
				throw exception;
			}

			// move project folder
			logger.info("{}) Moving project folder", step);
			FileUtils.copyDirectory(tempUnzippedProjectF, finalProjectFolderF);
			logger.info("{}) Done", step);
			step++;
			// move smss file, which is the one that every check above read
			logger.info("{}) Moving smss file", step);
			FileUtils.copyFile(smssFile, finalProjectSmssF);
			logger.info("{}) Done", step);
			step++;

			try {
				SmssFileSettingsGuard.requireUserCanOpenUpload(user, IEngine.CATALOG_TYPE.PROJECT, prop,
						finalProjectSmssF);
			} catch (IllegalArgumentException e) {
				throw new SemossPixelException(e.getMessage(), false);
			}
		} catch (SemossPixelException e) {
			error = true;
			throw e;
		} catch (Exception e) {
			error = true;
			classLogger.error("Could not copy the files of project {} from the unzipped folder to the project folder",
					Utility.cleanLogString(projectId), e);
			SemossPixelException exception = new SemossPixelException("Unable to save the files of project " + projectId
					+ ". Check that the zip file holds a folder named "
					+ SmssUtilities.getUniqueName(projectName, projectId) + " next to the smss file", false);
			exception.initCause(e);
			throw exception;
		} finally {
			if (error) {
				// remove from DIHelper
				if (projectAddedToDIHelper) {
					UploadUtilities.removeProjectFromDIHelper(projectId);
				}
				if (removeFinalFilesOnError) {
					cleanUpFolders(randomTempUnzipF, finalProjectSmssF, finalProjectFolderF);
				} else {
					cleanUpFolders(randomTempUnzipF);
				}
			} else {
				// just delete the temp project folder
				cleanUpFolders(randomTempUnzipF);
			}
		}

		try {
			InternalUtility.setProjectSmssPath(projectId, finalProjectSmssF.getAbsolutePath());

			// ensure PROJECT_DISPLAY_NAME is present in the smss file
			// if not present, seed it from PROJECT_ALIAS so the file stays consistent
			Properties smssProps = Utility.loadProperties(finalProjectSmssF.getAbsolutePath());
			String displayName = smssProps.getProperty(Constants.PROJECT_DISPLAY_NAME);
			if (displayName == null || displayName.trim().isEmpty()) {
				try {
					SmssFile.update(finalProjectSmssF.toPath(), Constants.PROJECT_DISPLAY_NAME, projectName);
				} catch (IOException e) {
					classLogger.error("Failed to write {} into the smss file for project {}",
							Constants.PROJECT_DISPLAY_NAME, Utility.cleanLogString(projectId), e);
				}
			}

			logger.info("{}) Grabbing project insights", step);
			SecurityProjectUtils.addProject(projectId, global, user);

			if (externalAgent) {
				SecurityProjectUtils.setExternalAgent(user, projectId, true);
			}

			// see if we have any dependencies or metadata to load
			{
				File metadataFile = new File(
						finalProjectFolderF.getAbsolutePath() + "/" + projectName + IEngine.METADATA_FILE_SUFFIX);
				if (metadataFile.exists() && metadataFile.isFile()) {
					Map<String, Object> metadata = (Map<String, Object>) GsonUtility.readJsonFileToObject(metadataFile,
							new TypeToken<Map<String, Object>>() {
							}.getType());
					SecurityProjectUtils.updateProjectMetadata(user, projectId, metadata);
					// delete this file since values can update and file is dynamically generated on
					// export
					metadataFile.delete();
				}

				File dependenciesFile = new File(
						finalProjectFolderF.getAbsolutePath() + "/" + projectName + IEngine.DEPENDENCIES_FILE_SUFFIX);
				// An agent archive restores its dependencies through
				// importDependencies below, so this file is read only for other uploads
				if (agentMetadata == null && dependenciesFile.exists() && dependenciesFile.isFile()) {
					List<Map<String, Object>> projectDependencies = (List<Map<String, Object>>) GsonUtility
							.readJsonFileToObject(dependenciesFile, new TypeToken<List<Map<String, Object>>>() {
							}.getType());
					if (projectDependencies != null && !projectDependencies.isEmpty()) {
						recordExportedDependencies(user, projectId, projectDependencies);
					}
					// delete this file since values can update and file is dynamically generated on
					// export
					dependenciesFile.delete();
				}
			}

			// Consume the generated archive file before the final, atomic agent import.
			if (agentMetadata != null) {
				AgentProjectArchiveUtils.importDependencies(finalProjectFolderF, projectName, projectId, user);
				Files.delete(
						new File(finalProjectFolderF, projectName + AgentProjectArchiveUtils.FILE_SUFFIX).toPath());
				AgentProjectArchiveUtils.importAgent(projectId, user, agentMetadata, false);
			}

			logger.info("{}) Done", step);
		} catch (Exception e) {
			error = true;
			classLogger.error(
					"Failed to restore metadata, insights, or agent configuration for project {} from archive {}",
					Utility.cleanLogString(projectId), Utility.cleanLogString(zipFilePath), e);
			throw new SemossPixelException(
					"Error occurred trying to synchronize the metadata and insights for the zip file", false);
		} finally {
			if (error) {
				// delete all the resources
				cleanUpFolders(randomTempUnzipF, finalProjectSmssF, finalProjectFolderF);
				// remove from DIHelper
				if (projectAddedToDIHelper) {
					UploadUtilities.removeProjectFromDIHelper(projectId);
				}
				// delete from security
				if (SecurityProjectUtils.containsProjectId(projectId)) {
					SecurityProjectUtils.deleteProject(user, projectId);
				}
			}
		}

		// add user as project owner
		SecurityProjectUtils.addProjectOwner(user, projectId);

		ClusterUtil.pushProject(projectId);
		UserAuditTrailUtils.recordProjectLifecycle(user, AuditEventType.PROJECT_UPLOAD, projectId, projectName,
				Map.of("global", global));

		Map<String, Object> retMap = UploadUtilities.getProjectReturnData(this.insight.getUser(), projectId);
		return new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP, PixelOperationType.MARKET_PLACE_ADDITION);
	}

	/**
	 * Records the dependencies an uploaded project's export listed. The upload has
	 * already happened, so a failure is logged and does not fail it.
	 *
	 * @param user                 who uploaded the project
	 * @param projectId            the project
	 * @param exportedDependencies the rows of the export's dependency file
	 */
	private static void recordExportedDependencies(User user, String projectId,
			List<Map<String, Object>> exportedDependencies) {
		SecurityCatalogDependencyUtils.recordAfterSave(projectId,
				() -> SecurityCatalogDependencyUtils.replaceAllDependencies(user, projectId,
						SecurityCatalogDependencyUtils.resolveCatalogType(projectId),
						SecurityCatalogDependencyUtils.fromExported(exportedDependencies)));
	}

	/**
	 * Deletes each file or folder that exists, logging the ones it cannot delete.
	 *
	 * @param fileToDelete the files and folders to delete
	 */
	private void cleanUpFolders(File... fileToDelete) {
		for (File f : fileToDelete) {
			if (f != null && f.exists()) {
				try {
					FileUtils.forceDelete(f);
				} catch (IOException e) {
					classLogger.error("Error on clean up attempting to delete {}", f.getAbsolutePath(), e);
				}
			}
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Import a new project. The user who uploads will by default be the owner of the project")
				.key(ReactorKeysEnum.FILE_PATH,
						"This is a required value containing the relative file path of the single zip file to be imported")
				.key(ReactorKeysEnum.SPACE,
						"This is an optional field to determine the space in which the relative file path exists (user project space, current insight space, project id space).")
				.key(ReactorKeysEnum.GLOBAL, "Whether everyone can access the project. It is private when left out");
	}

}
