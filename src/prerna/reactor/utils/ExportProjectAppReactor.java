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
package prerna.reactor.utils;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.zip.ZipOutputStream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IEngine;
import prerna.engine.impl.SmssUtilities;
import prerna.om.InsightFile;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectRemoteMCP;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.AgentProjectArchiveUtils;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ZipUtils;

/**
 * Exports the app of a project as a zip file to download, with the files of its
 * assets folder, its smss file, its metadata and its dependencies. The user has
 * to be an owner of the project.
 */
public class ExportProjectAppReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(ExportProjectAppReactor.class);

	private static final String CLASS_NAME = ExportProjectAppReactor.class.getName();

	public ExportProjectAppReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey() };
	}

	@Override
	public NounMetadata execute() {
		Logger logger = getLogger(CLASS_NAME);
		logger.info("Checking project information and user permissions.");
		organizeKeys();
		String projectId = this.keyValue.get(this.keysToGet[0]);

		User user = this.insight.getUser();
		boolean isOwner = SecurityProjectUtils.userIsOwner(user, projectId);
		if (!isOwner) {
			throw new IllegalArgumentException(
					"Project " + projectId + " does not exist or user does not have access to export.");
		}

		logger.info("Exporting project now...");
		String baseFolder = Utility.getDIHelperProperty(Constants.BASE_FOLDER).replace("\\", "/");
		if (!baseFolder.endsWith("/")) {
			baseFolder += "/";
		}
		IProject project = Utility.getProject(projectId);
		String projectName = project.getProjectName();
		String projectNameAndId = SmssUtilities.getUniqueName(projectName, projectId);
		String baseProjectDir = baseFolder + Constants.PROJECT_FOLDER;
		String projectAssetFolder = AssetUtility.getProjectAssetsFolder(projectName, projectId);

		String zipFilePath = getExportFile(getFileName(projectNameAndId)).getPath();

		// the project stays open during the export, since none of the zipped files is
		// held by it
		try {
			logger.info("Can export this project w/o closing... ");

			// zip project folder
			logger.info("Zipping project app files...");
			try (ZipOutputStream zos = ZipUtils.zipFolder(projectAssetFolder, zipFilePath, null, null)) {
				logger.info("Done zipping project app files...");

				// zip up the project metadata
				{
					logger.info("Grabbing project metadata to write to temporary file to zip...");
					Map<String, Object> projectMeta = SecurityProjectUtils.getAggregateProjectMetadata(projectId, null,
							false);
					ZipUtils.zipObjectToFile(zos, null,
							getExportFile(projectName + IEngine.METADATA_FILE_SUFFIX).getPath(), projectMeta);
					logger.info("Done zipping project metadata...");
				}

				// zip up the project dependencies
				{
					logger.info("Grabbing project dependencies to write to temporary file to zip...");
					List<Map<String, Object>> projectDependencies = SecurityCatalogDependencyUtils
							.getDependencyDetails(projectId, false);
					ZipUtils.zipObjectToFile(zos, null,
							getExportFile(projectName + IEngine.DEPENDENCIES_FILE_SUFFIX).getPath(),
							projectDependencies);
					logger.info("Done zipping project dependencies...");
				}

				AgentProjectArchiveUtils.exportAgent(zos, project, null);

				// add smss file
				logger.info("Zipping project smss...");
				File smss = new File(baseProjectDir + "/" + projectNameAndId + ".smss");
				ProjectRemoteMCP.addSmssToZip(smss, zos);
				logger.info("Done zipping project smss files...");
				logger.info("Zipping Complete");
			}
		} catch (SemossPixelException | IllegalArgumentException e) {
			// the message is already written for the user
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to export project {} to archive {}", projectId, zipFilePath, e);
			throw new SemossPixelException("Error occurred generating zip file for project " + projectId, e);
		}

		// recorded once the archive is built, so an export that fails records only its
		// failure; an app's files never include the version history
		IProject.PROJECT_TYPE projectType = project.getProjectType();
		UserAuditTrailUtils.recordProjectExport(user, projectId, projectName,
				projectType == null ? null : projectType.name(), getPixelName(), null);

		// Generate a new key for the name of the zip file.
		String downloadKey = UUID.randomUUID().toString();
		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);
		insightFile.setDeleteOnInsightClose(true);
		insightFile.setFilePath(zipFilePath);
		this.insight.addExportFile(downloadKey, insightFile);
		return new NounMetadata(downloadKey, PixelDataType.CONST_STRING, PixelOperationType.FILE_DOWNLOAD);
	}

	/**
	 * Gives the name of the zip file.
	 *
	 * @param projectNameAndId the name and id of the project, as its folder is
	 *                         named
	 * @return the file name, ending in .zip
	 */
	protected String getFileName(String projectNameAndId) {
		return projectNameAndId + "_app.zip";
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Export an app as a single zip file").key(
				ReactorKeysEnum.PROJECT,
				"This is a required value containing the id of the app that is being exported");
	}

}
