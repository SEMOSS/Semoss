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
package prerna.reactor.util;

import java.io.File;
import java.io.IOException;
import java.util.zip.ZipException;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.util.git.ProjectSpace;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityCachedAccessUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.api.IEngine.CATALOG_TYPE;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.EngineUtility;
import prerna.util.Utility;
import prerna.util.ZipUtils;
import prerna.util.git.GitRepoUtils;

/**
 * Extracts a zip file into the folder the zip is in. The space is the insight,
 * the assets of the user, or a project or engine by its id. Files extracted in
 * a project are also committed to its git repository.
 */
public class UnzipFileReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(UnzipFileReactor.class);

	public UnzipFileReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey() };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();

		// specify the folder from the base
		String fileRelativePath = keyValue.get(keysToGet[0]);
		String space = this.keyValue.get(this.keysToGet[1]);
		String zipFileLocation = null;

		// these stay null when the space is not a project or an engine
		IEngine.CATALOG_TYPE engineType = null;
		IEngine engine = null;

		if (AssetUtility.USER_SPACE_KEY.equalsIgnoreCase(space)) {
			zipFileLocation = AssetUtility.getRootFolderPath(this.insight, space, true);
		} else if (!AssetUtility.isProject(space)) {
			zipFileLocation = insight.getInsightFolder();
		} else {
			try {
				engine = Utility.getEngine(space);
			} catch (IllegalArgumentException ex) {
				// no engine has this id, so it is looked up as a project next
			} catch (Exception ex) {
				classLogger.error("Failed to load engine {}", Utility.cleanLogString(space), ex);
			}
			if (engine == null) {
				engine = Utility.getProject(ProjectSpace.projectId(space));
			}

			if (engine == null) {
				throw new NullPointerException("Unknown engine or project with id " + space);
			}

			SecurityCachedAccessUtils.checkEngineEditSecurity(engine, user);

			engineType = engine.getCatalogType();
			zipFileLocation = ProjectSpace.parse(space).branch() != null ? ProjectSpace.parse(space).assetsFolder()
					: EngineUtility.getSpecificEngineAssetsFolder(engineType, space, engine.getEngineName());
		}
		File zipFile = Utility.fileInFolder(zipFileLocation, fileRelativePath);
		if (!zipFile.isFile()) {
			throw new IllegalArgumentException("Cannot find zip file '" + fileRelativePath + "'");
		}

		try {
			ZipUtils.unzip(zipFile.getPath(), zipFile.getParent());
		} catch (ZipException e) {
			// says what is wrong with the zip, such as a limit it passes
			classLogger.error("Failed to unzip {}", Utility.cleanLogString(fileRelativePath), e);
			throw new IllegalArgumentException("Unable to unzip file '" + fileRelativePath + "'. " + e.getMessage(), e);
		} catch (IOException e) {
			classLogger.error("Failed to unzip {}", Utility.cleanLogString(fileRelativePath), e);
			throw new IllegalArgumentException("Unable to unzip file '" + fileRelativePath + "'", e);
		}

		// track unzipped files in git when space is a project
		if (engine != null && engineType == CATALOG_TYPE.PROJECT) {
			try {
				String gitFolder = ProjectSpace.parse(space).versionFolder();
				GitRepoUtils.addAllFiles(gitFolder, false);
				AccessToken accessToken = user.getAccessToken(user.getPrimaryLogin());
				String author = accessToken.getUsername();
				String email = accessToken.getEmail();
				GitRepoUtils.commitAddedFiles(gitFolder, "add: unzipped " + fileRelativePath, author, email);
				ProjectSpace.parse(space).commitBack();
			} catch (Exception e) {
				classLogger.error("Error committing unzipped files to git for project {}", space, e);
			}
		}

		if (ClusterUtil.IS_CLUSTER) {
			// is it in the user space?
			if (AssetUtility.USER_SPACE_KEY.equalsIgnoreCase(space)) {
				AuthProvider provider = user.getPrimaryLogin();
				String projectId = user.getAssetProjectId(provider);
				if (projectId != null && !(projectId.isEmpty())) {
					ClusterUtil.pushUserAsset(projectId);
				}
				// is it in the insight space of a room or a saved insight?
			} else if (!AssetUtility.isProject(space)) {
				if (this.insight.getRoomId() != null) {
					ClusterUtil.pushRoomAsync(this.insight.getRoomId());
				} else if (this.insight.isSavedInsight()) {
					IProject project = Utility.getProject(this.insight.getProjectId());
					ClusterUtil.pushProjectFolder(project, zipFile.getParent());
				}
			} else {
				if (engineType == CATALOG_TYPE.PROJECT) {
					ClusterUtil.pushProjectFolder((IProject) engine, zipFile.getParent());
				} else {
					ClusterUtil.pushEngineFolder(engine, zipFile.getParent());
				}

			}
		}
		return new NounMetadata(true, PixelDataType.BOOLEAN);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Extracts a zip file into the folder it is in").key(
				ReactorKeysEnum.FILE_PATH,
				"This is a required value containing the relative file path of the single zip file to be imported")
				.key(ReactorKeysEnum.SPACE,
						"This is an optional field to determine the space in which the relative file path exists (user project space, current insight space, engine/project id space).");
	}

}
