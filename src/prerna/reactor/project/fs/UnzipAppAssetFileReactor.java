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
package prerna.reactor.project.fs;

import java.io.File;
import java.io.IOException;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipException;
import java.util.zip.ZipFile;

import org.json.JSONObject;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.collaboration.WorkTwinFiles;
import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.EngineUtility;
import prerna.util.FileSystemUtil;
import prerna.util.FileSystemUtil.SavedAsset;
import prerna.util.Utility;
import prerna.util.ZipUtils;
import prerna.util.git.GitRepoUtils;

/**
 * Unzips a zip file in a project's assets folder into the folder it is in,
 * commits the files to git, pushes them to cloud storage and returns what was
 * saved. The user must be able to edit the project.
 */
public class UnzipAppAssetFileReactor extends AbstractReactor {

	public UnzipAppAssetFileReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), ReactorKeysEnum.FILE_PATH.getKey(),
				ReactorKeysEnum.OVERRIDE.getKey() };
		this.keyRequired = new int[] { 1, 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();

		String projectId = this.keyValue.get(this.keysToGet[0]);
		if (!SecurityProjectUtils.userCanEditProject(user, projectId)) {
			throw new IllegalArgumentException(
					"Project " + projectId + " does not exist or user does not have access to edit assets.");
		}
		IProject project = Utility.getProject(projectId);
		if (project == null) {
			throw new IllegalArgumentException("Could not find or load project = " + projectId);
		}

		String fileRelativePath = Utility.normalizePath(this.keyValue.get(this.keysToGet[1]));
		if (fileRelativePath == null || fileRelativePath.isEmpty()) {
			throw new IllegalArgumentException("Must provide a valid filePath to the zip file");
		}
		while (fileRelativePath.startsWith("/") || fileRelativePath.startsWith("\\")) {
			fileRelativePath = fileRelativePath.substring(1);
		}

		String assetFolder = EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.PROJECT,
				project.getEngineId(), project.getEngineName());
		File zipFile = Utility.fileInFolder(assetFolder, fileRelativePath);
		String zipFileLocation = zipFile.getPath();
		if (!zipFile.isFile()) {
			throw new IllegalArgumentException("Cannot find zip file '" + fileRelativePath + "'");
		}

		Map<String, String> extractedNames;
		try {
			// a Digital Twin's files are capped, and what a zip holds is counted whole,
			// whatever it replaces
			try (ZipFile zip = new ZipFile(zipFile)) {
				WorkTwinFiles.requireRoom(project, zip.stream().mapToLong(ZipEntry::getSize).sum());
			}
			extractedNames = ZipUtils.unzip(zipFileLocation, zipFile.getParent(),
					getBoolean(ReactorKeysEnum.OVERRIDE.getKey(), false));
		} catch (ZipException e) {
			// says what is wrong with the zip, such as a limit it passes
			throw new IllegalArgumentException(
					"Unable to unzip file '" + fileRelativePath + "'. Detailed error = " + e.getMessage(), e);
		} catch (IOException e) {
			throw new IllegalArgumentException("Unable to unzip file '" + fileRelativePath + "'", e);
		}

		// track unzipped files in git
		String gitFolder = EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.PROJECT,
				project.getEngineId(), project.getEngineName());
		GitRepoUtils.addAllFiles(gitFolder, false);
		AccessToken accessToken = user.getAccessToken(user.getPrimaryLogin());
		String author = accessToken.getResolvedUsername();
		String email = accessToken.getEmail();
		GitRepoUtils.commitAddedFiles(gitFolder, "add: unzipped " + fileRelativePath, author, email);

		// handle synchronization to the cloud
		ClusterUtil.pushProjectFolder(project, zipFile.getParent());

		return FileSystemUtil
				.savedAssetsAsNounMetadata(FileSystemUtil.unzippedAssets(fileRelativePath, extractedNames));
	}

	@Override
	public JSONObject getMcpProperties() {
		JSONObject properties = super.getMcpProperties();
		properties.getJSONObject(ReactorKeysEnum.OVERRIDE.getKey()).put("default", false);
		return properties;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Unzips a zip file located in the projects assets folder and commits the extracted files to git")
				.key(ReactorKeysEnum.PROJECT, "The unique id for the project/app")
				.key(ReactorKeysEnum.FILE_PATH,
						"The relative file path of the zip file within the project's assets folder to extract")
				.key(ReactorKeysEnum.OVERRIDE,
						key -> key.type(Boolean.class).description(FileSystemUtil.OVERRIDE_UNZIP_DESCRIPTION))
				.outputList(SavedAsset.class, FileSystemUtil.SAVED_ASSETS_OUTPUT_DESCRIPTION);
	}

}
