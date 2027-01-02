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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.zip.ZipOutputStream;

import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.impl.SmssUtilities;
import prerna.om.InsightFile;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.AgentProjectArchiveUtils;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ZipUtils;
import prerna.util.git.ProjectSpace;

/**
 * Exports a project as a zip file to download, with its folder, its smss file,
 * its metadata and its dependencies. The git history is left out unless the
 * caller asks for it. On a cluster the insights database in the zip is made
 * from the insights in the security database. The user has to be an owner of
 * the project.
 */
public class ExportProjectReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(ExportProjectReactor.class);

	private static final String CLASS_NAME = ExportProjectReactor.class.getName();

	/** Whether the archive keeps the project's version history */
	private static final String KEEP_GIT_KEY = "keepGit";

	public ExportProjectReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), KEEP_GIT_KEY };
	}

	@Override
	public NounMetadata execute() {
		Logger logger = getLogger(CLASS_NAME);
		logger.info("Checking project information and user permissions.");
		organizeKeys();
		String projectId = this.keyValue.get(this.keysToGet[0]);
		boolean keepGit = Boolean.parseBoolean(this.keyValue.get(this.keysToGet[1]));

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
		String thisProjectDir = baseProjectDir + "/" + projectNameAndId;

		String outputDir = this.insight.getInsightFolder();
		String zipFilePath = getExportFile(projectNameAndId + "_project.zip").getPath();

		// the project stays open during the export
		try {
			logger.info("Can export this project w/o closing... ");

			// determine if we keep or ignore the git
			List<String> ignoreDirs = new ArrayList<>();
			// a branch folder is made again from the git data when the branch is opened
			ignoreDirs.add(projectNameAndId + "/" + ProjectSpace.BRANCHES_FOLDER);
			if (!keepGit) {
				ignoreDirs.add(
						projectNameAndId + "/" + Constants.APP_ROOT_FOLDER + "/" + Constants.VERSION_FOLDER + "/.git");
			}

			// the metadata files are zipped fresh below, so their copies on disk are left
			// out
			List<String> ignoreFiles = new ArrayList<>(
					Arrays.asList(projectNameAndId + "/" + projectName + IEngine.METADATA_FILE_SUFFIX,
							projectNameAndId + "/" + projectName + IEngine.DEPENDENCIES_FILE_SUFFIX,
							projectNameAndId + "/" + projectName + AgentProjectArchiveUtils.FILE_SUFFIX));

			File insightsFile = null;
			if (ClusterUtil.IS_CLUSTER && project.getProjectType().holdsInsights()) {
				logger.info("Creating insight database ...");
				try {
					insightsFile = SecurityProjectUtils.createInsightsDatabase(user, projectId, outputDir);
				} catch (Exception e) {
					classLogger.error("Failed to generate the insights database for project {} during export",
							projectId, e);
					throw new IllegalArgumentException(
							"Error occurred attempting to generate the insights database for this project", e);
				}
				logger.info("Done creating insight database ...");
				// ignore the current insights database
				ignoreFiles.add(projectNameAndId + "/" + FilenameUtils.getName(insightsFile.getAbsolutePath()));
			}

			logger.info("Zipping project files...");
			try (ZipOutputStream zos = ZipUtils.zipFolder(thisProjectDir, zipFilePath, ignoreDirs, ignoreFiles)) {
				logger.info("Done zipping project files...");

				if (insightsFile != null) {
					logger.info("Zipping insight database ...");
					ZipUtils.addToZipFile(insightsFile, zos, projectNameAndId);
					logger.info("Done zipping insight database...");
				}

				// zip up the project metadata
				{
					logger.info("Grabbing project metadata to write to temporary file to zip...");
					Map<String, Object> projectMeta = SecurityProjectUtils.getAggregateProjectMetadata(projectId, null,
							false);
					ZipUtils.zipObjectToFile(zos, projectNameAndId,
							getExportFile(projectName + IEngine.METADATA_FILE_SUFFIX).getPath(), projectMeta);
					logger.info("Done zipping project metadata...");
				}

				// zip up the project dependencies
				{
					logger.info("Grabbing project dependencies to write to temporary file to zip...");
					List<Map<String, Object>> projectDependencies = SecurityCatalogDependencyUtils
							.getDependencyDetails(projectId, false);
					ZipUtils.zipObjectToFile(zos, projectNameAndId,
							getExportFile(projectName + IEngine.DEPENDENCIES_FILE_SUFFIX).getPath(),
							projectDependencies);
					logger.info("Done zipping project dependencies...");
				}

				AgentProjectArchiveUtils.exportAgent(zos, project, projectNameAndId);

				// add smss file
				logger.info("Zipping project smss...");
				File smss = new File(baseProjectDir + "/" + projectNameAndId + ".smss");
				ZipUtils.addToZipFile(smss, zos);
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
		// failure
		IProject.PROJECT_TYPE projectType = project.getProjectType();
		UserAuditTrailUtils.recordProjectExport(user, projectId, projectName,
				projectType == null ? null : projectType.name(), getPixelName(), keepGit);

		// Generate a new key for the name of the zip file.
		String downloadKey = UUID.randomUUID().toString();
		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);
		insightFile.setDeleteOnInsightClose(true);
		insightFile.setFilePath(zipFilePath);
		this.insight.addExportFile(downloadKey, insightFile);
		return new NounMetadata(downloadKey, PixelDataType.CONST_STRING, PixelOperationType.FILE_DOWNLOAD);
	}
}
