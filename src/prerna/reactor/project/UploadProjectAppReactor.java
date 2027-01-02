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
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.impl.SmssFile;
import prerna.engine.impl.SmssFileSettingsGuard;
import prerna.engine.impl.SmssUtilities;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.project.impl.ProjectExternalAgent;
import prerna.project.impl.ProjectRemoteMCP;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.security.CatalogDependencyDerivation;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.AgentProjectArchiveUtils;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.InternalUtility;
import prerna.util.UploadInputUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.ZipUtils;
import prerna.util.gson.GsonUtility;
import prerna.util.sql.H2FileCheck;

public class UploadProjectAppReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(UploadProjectAppReactor.class);

	private static final String CLASS_NAME = UploadProjectAppReactor.class.getName();

	public static final String CREATE_MODE = "create";
	public static final String REPLACE_MODE = "replace";

	public static final String MODE_KEY = "mode";

	public UploadProjectAppReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey(),
				ReactorKeysEnum.GLOBAL.getKey(), MODE_KEY };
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
		// Need to check this, will the same methods work/enhanced to check the
		// permissions on project?
		User user = requireUser();

		// throw error is user doesn't have rights to publish new apps
		if (AbstractSecurityUtils.adminSetPublisher() && !SecurityQueryUtils.userIsPublisher(user)) {
			throwUserNotPublisherError();
		}

		// creating a temp folder to unzip project folder and smss
		String randomIdAsDir = UUID.randomUUID().toString();
		String randomTempUnzipFolderPath = this.insight.getInsightFolder() + DIR_SEPARATOR + randomIdAsDir;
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
			logger.info(step + ") Unzipping project");
			filesAdded = ZipUtils.unzip(zipFilePath, randomTempUnzipFolderPath);
			logger.info(step + ") Done");
			step++;

			// look for smss file
			fileList = filesAdded.get("FILE");
			logger.info(step + ") Searching for smss");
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
			logger.info(step + ") Done");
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
				SemossPixelException exception = new SemossPixelException(
						NounMetadata.getErrorNounMessage("User can upload an app but cannot make the app public"));
				exception.setContinueThreadOfExecution(false);
				throw exception;
			}
			String uploadedMcpEndpoint = ValueUtils.trimToNull(projectProperties.getProperty(IProject.MCP_ENDPOINT));
			if (uploadedMcpEndpoint != null) {
				// replacing a project can keep the external MCP it already has
				ProjectRemoteMCP.requireUserCanSet(user, uploadedMcpEndpoint,
						ownedProjectMCPEndpoint(user, projectProperties.getProperty(Constants.PROJECT)));
			}
			try {
				// both become the project folder and file names, so check them before they are
				// used in a path
				Utility.requireSafePathSegment(projectProperties.getProperty(Constants.PROJECT), "project id");
				if (projectProperties.getProperty(Constants.PROJECT_ALIAS) != null) {
					Utility.requireSafePathSegment(projectProperties.getProperty(Constants.PROJECT_ALIAS),
							"project name");
				}
				SmssFileSettingsGuard.requireUserCanCreate(user, IEngine.CATALOG_TYPE.PROJECT, projectProperties);
				externalAgent = ProjectExternalAgent.requireUserCanUpload(user, projectProperties,
						ownedProject(user, projectProperties.getProperty(Constants.PROJECT)));
				// checked again in the project folder, and here so that a refused upload does
				// not delete the app it replaces
				File insightsDatabase = SmssUtilities.getInsightsRdbmsFile(projectProperties);
				if (insightsDatabase != null) {
					File unzippedDatabase = new File(randomTempUnzipF, insightsDatabase.getName());
					if (unzippedDatabase.isFile()) {
						H2FileCheck.requireUserCanOpen(user, unzippedDatabase);
					}
				}
			} catch (IllegalArgumentException e) {
				throw new SemossPixelException(e.getMessage(), false);
			}
			agentMetadata = AgentProjectArchiveUtils.readAgent(randomTempUnzipF, projectProperties);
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

		String projectFolderPath = EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT);

		boolean replace = deleteIfExisting();
		String projectId = null;
		String projectName = null;
		File finalProjectSmssF = null;
		File finalProjectFolderF = null;
		File finalProjectVersionF = null;
		File finalProjectAssetF = null;
		List<Map<String, Object>> exportedDependencies = new ArrayList<>();
		boolean projectAddedToDIHelper = false;
		boolean replacingExistingProject = false;
		// true once this upload owns the final project folder and smss; until then
		// those paths can belong to the project the upload names or to another
		// upload of the same id, so a failed upload leaves them alone
		boolean removeFinalFilesOnError = false;
		try {
			logger.info(step + ") Reading smss");
			Properties prop = projectProperties;
			projectId = prop.getProperty(Constants.PROJECT);
			projectName = Utility.normalizePath(prop.getProperty(Constants.PROJECT_ALIAS));

			logger.info(step + ") Done");
			step++;

			finalProjectFolderF = new File(Utility.normalizePath(
					projectFolderPath + DIR_SEPARATOR + SmssUtilities.getUniqueName(projectName, projectId)));
			finalProjectSmssF = new File(Utility.normalizePath(projectFolderPath + DIR_SEPARATOR
					+ SmssUtilities.getUniqueName(projectName, projectId) + Constants.SEMOSS_EXTENSION));

			// is this an update or first time upload
			if (SecurityProjectUtils.projectExists(projectId)) {
				// this is an update
				// do we allow update?
				// if yes, do you have access to update?
				if (replace) {
					if (!SecurityProjectUtils.userIsOwner(user, projectId)) {
						cleanUpFolders(randomTempUnzipF);
						SemossPixelException exception = new SemossPixelException(NounMetadata.getErrorNounMessage(
								"User is not an owner to replace the existing project with id = " + projectId));
						exception.setContinueThreadOfExecution(false);
						throw exception;
					} else {
						SecurityProjectUtils.requireNotTwinForDeletion(projectId);
						replacingExistingProject = true;
						// make sure we pull the project from cloud
						IProject project = Utility.getProject(projectId);
						// Closed so its folder and smss can be deleted and replaced by
						// the uploaded ones
						project.close();
						removeFinalFilesOnError = true;
						// now delete the project folder - we will make a new one when we copy from temp
						// dir
						FileUtils.deleteDirectory(finalProjectFolderF);
						// now delete the project smss - we will make a new one when we copy from temp
						// dir
						FileUtils.delete(finalProjectSmssF);
					}
				} else {
					cleanUpFolders(randomTempUnzipF);
					SemossPixelException exception = new SemossPixelException(
							NounMetadata.getErrorNounMessage("Project id already exists"));
					exception.setContinueThreadOfExecution(false);
					throw exception;
				}
			} else {
				try {
					AbstractSecurityUtils.requireNoEngineWithId(projectId);
				} catch (IllegalArgumentException e) {
					cleanUpFolders(randomTempUnzipF);
					SemossPixelException exception = new SemossPixelException(
							NounMetadata.getErrorNounMessage(e.getMessage()));
					exception.setContinueThreadOfExecution(false);
					throw exception;
				}
				// first time upload
				// need to ignore file watcher
				if (!InternalUtility.addProjectId(projectId)) {
					throw new SemossPixelException("Project id already exists", false);
				}
				projectAddedToDIHelper = true;
				removeFinalFilesOnError = true;
			}

			// create the project folder
			// since this assumes we have only the assets
			// make the project name / app root / version / asset folder path
			finalProjectVersionF = new File(finalProjectFolderF.getAbsolutePath() + DIR_SEPARATOR
					+ Constants.APP_ROOT_FOLDER + DIR_SEPARATOR + Constants.VERSION_FOLDER);
			finalProjectAssetF = new File(
					finalProjectVersionF.getAbsolutePath() + DIR_SEPARATOR + Constants.ASSETS_FOLDER);
			finalProjectAssetF.mkdirs();

			// move project folder
			logger.info(step + ") Moving project folder");
			File[] allFiles = randomTempUnzipF.listFiles();
			for (File f : allFiles) {
				if (f.getName().equals("assets") && f.isDirectory()) {
					// we move the assets folder into the version folder
					FileUtils.copyDirectory(f, finalProjectAssetF);
				} else if (f.isDirectory()) {
					FileUtils.copyDirectory(f, finalProjectVersionF);
				} else if (f.isFile()) {
					// this way the metadata files are in the same location
					// if it is UploadProject or UploadProjectApp
					FileUtils.copyFileToDirectory(f, finalProjectFolderF, true);
				}
			}
			logger.info(step + ") Done");

			step++;
			// move smss file which would have been already copied into the project folder
			logger.info(step + ") Moving smss file");
			File tempUnzippedSmssF = new File(Utility.normalizePath(finalProjectFolderF + DIR_SEPARATOR
					+ SmssUtilities.getUniqueName(projectName, projectId) + Constants.SEMOSS_EXTENSION));
			// nothing opens the project before its smss file is in place
			SmssFileSettingsGuard.requireUserCanOpenUpload(user, IEngine.CATALOG_TYPE.PROJECT, prop, tempUnzippedSmssF);
			FileUtils.moveFile(tempUnzippedSmssF, finalProjectSmssF);
			logger.info(step + ") Done");
			step++;

		} catch (Exception e) {
			error = true;
			classLogger.error("Error copying the files over from the temp zip location to the final project folder", e);
			throw new SemossPixelException(e.getMessage(), false);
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
			logger.info(step + ") Grabbing project insights");
			// A replaced project keeps its security row, its public setting and its
			// owners, so only a new project is added here and given owners below
			if (!replacingExistingProject) {
				SecurityProjectUtils.addProject(projectId, global, user);
			}

			// ensure PROJECT_DISPLAY_NAME is present in the smss file
			// if not present, seed it from PROJECT_ALIAS so the file stays consistent
			Properties smssProps = Utility.loadProperties(finalProjectSmssF.getAbsolutePath());
			String displayName = smssProps.getProperty(Constants.PROJECT_DISPLAY_NAME);
			if (displayName == null || displayName.trim().isEmpty()) {
				try {
					SmssFile.update(finalProjectSmssF.toPath(), Constants.PROJECT_DISPLAY_NAME, projectName);
				} catch (IOException e) {
					classLogger.error("Failed to write {} into the smss file for project {}",
							Constants.PROJECT_DISPLAY_NAME, projectId, e);
				}
			}

			// A new external agent is marked as one; a replaced project takes or loses
			// the mark with its new smss
			if (externalAgent || replacingExistingProject) {
				SecurityProjectUtils.setExternalAgent(user, projectId, externalAgent);
			}

			// see if we have any metadata to load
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
			}

			// Consume the generated archive file before the final, atomic agent import.
			if (agentMetadata != null) {
				AgentProjectArchiveUtils.importDependencies(finalProjectFolderF, projectName, projectId, user);
				Files.delete(
						new File(finalProjectFolderF, projectName + AgentProjectArchiveUtils.FILE_SUFFIX).toPath());
				AgentProjectArchiveUtils.importAgent(projectId, user, agentMetadata, replacingExistingProject);
			}

			logger.info(step + ") Done");
		} catch (Exception e) {
			error = true;
			classLogger.error(
					"Failed to restore metadata, insights, or agent configuration for project {} from archive {}",
					projectId, zipFilePath, e);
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
			} else {
				// The export's dependency list is read, then the metadata, dependency
				// and smss files the archive put in the assets folder are deleted
				exportedDependencies = SecurityCatalogDependencyUtils.readDependencyFile(
						new File(finalProjectAssetF, projectName + IEngine.DEPENDENCIES_FILE_SUFFIX));
				File[] assetsFilesToDelete = finalProjectAssetF
						.listFiles((dir, name) -> name.endsWith(IEngine.METADATA_FILE_SUFFIX)
								|| name.endsWith(IEngine.DEPENDENCIES_FILE_SUFFIX)
								|| name.endsWith(Constants.SEMOSS_EXTENSION));
				cleanUpFolders(assetsFilesToDelete);
			}
		}

		// add user as engine owner
		if (!replacingExistingProject) {
			SecurityProjectUtils.addProjectOwner(user, projectId);
		}

		// push new project to cloud
		ClusterUtil.pushProject(projectId);

		Map<String, Object> engineIdMap = ProjectHelper.extractEngineIdsFromProjectFolder(finalProjectFolderF);
		// An agent archive restored its dependencies through importDependencies
		// above, so only other uploads record them here
		if (agentMetadata == null) {
			recordUploadedDependencies(user, projectId, exportedDependencies, engineIdMap);
		}

		UserAuditTrailUtils.recordProjectLifecycle(user,
				replace ? AuditEventType.PROJECT_REPLACE : AuditEventType.PROJECT_UPLOAD, projectId, projectName,
				Map.of("global", global, "mode", replace ? REPLACE_MODE : CREATE_MODE));

		// sending the success and failed list of engineIds to FE
		Map<String, Object> retMap = UploadUtilities.getProjectReturnData(this.insight.getUser(), projectId);
		retMap.put("engineIds", engineIdMap);
		return new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP, PixelOperationType.MARKET_PLACE_ADDITION);
	}

	/**
	 * This method is intended to be overridden by other reactors in case we want to
	 * have different default values if no mode is passed in
	 * 
	 * @return
	 */
	protected boolean deleteIfExisting() {
		String modeKey = this.keyValue.getOrDefault(MODE_KEY, CREATE_MODE).trim();
		if (REPLACE_MODE.equalsIgnoreCase(modeKey)) {
			return true;
		}
		return false;
	}

	/**
	 * Records what an uploaded app depends on: the dependencies its export listed,
	 * and the engines and projects whose ids are in its files. The upload has
	 * already happened, so a failure is logged and does not fail it.
	 *
	 * @param user                 who uploaded the app
	 * @param projectId            the app
	 * @param exportedDependencies the rows of the export's dependency file
	 * @param engineIdMap          the ids found in the app's files, under success
	 */
	private static void recordUploadedDependencies(User user, String projectId,
			List<Map<String, Object>> exportedDependencies, Map<String, Object> engineIdMap) {
		SecurityCatalogDependencyUtils.recordAfterSave(projectId, () -> {
			List<Dependency> dependencies = new ArrayList<>(
					SecurityCatalogDependencyUtils.fromExported(exportedDependencies));
			dependencies.addAll(CatalogDependencyDerivation.fromProjectFiles(engineIdMap));
			SecurityCatalogDependencyUtils.replaceAllDependencies(user, projectId,
					SecurityCatalogDependencyUtils.resolveCatalogType(projectId), dependencies);
		});
	}

	/**
	 * The external MCP endpoint of an existing project the user owns, which an
	 * upload naming the same project id replaces.
	 *
	 * @param user      the signed in user
	 * @param projectId the project id the uploaded smss names
	 * @return the endpoint, or null when the project does not exist, the user does
	 *         not own it, or it has no external MCP
	 */
	private static String ownedProjectMCPEndpoint(User user, String projectId) {
		if (projectId == null || !SecurityProjectUtils.projectExists(projectId)
				|| !SecurityProjectUtils.userIsOwner(user, projectId)) {
			return null;
		}
		IProject project = Utility.getProject(projectId);
		return project == null ? null : project.getRemoteMCPEndpoint();
	}

	/**
	 * An existing project the user owns, which an upload naming the same project id
	 * replaces.
	 *
	 * @param user      the signed in user
	 * @param projectId the project id the uploaded smss names
	 * @return the project, or null when it does not exist or the user does not own
	 *         it
	 */
	private static IProject ownedProject(User user, String projectId) {
		if (projectId == null || !SecurityProjectUtils.projectExists(projectId)
				|| !SecurityProjectUtils.userIsOwner(user, projectId)) {
			return null;
		}
		return Utility.getProject(projectId);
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
					classLogger.error("Error on clean up attempting to delete " + f.getAbsolutePath(), e);
				}
			}
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Import an app from an exported zip smss-app file").key(
				ReactorKeysEnum.FILE_PATH,
				"This is a required value containing the relative file path of the single zip file to be imported")
				.key(ReactorKeysEnum.SPACE,
						"This is an optional field to determine the space in which the relative file path exists (user project space, current insight space, project id space).")
				.key(ReactorKeysEnum.GLOBAL, "This is a required value to determine if the app is public or private")
				.key(MODE_KEY, """
						Optional paramter that is either 'create' or 'replace'.
						'create' is the default and will break if the app id already exists.
						'replace' requires ownership. Digital Twins and personas cannot be replaced.
						Default is 'create' if no value is passed in.
						""");
	}

}
