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
package prerna.util.git.reactors;

import java.io.File;
import java.io.IOException;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.List;

import org.apache.commons.io.FileUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.util.git.ProjectSpace;
import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.utils.UserAssetUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.git.GitRepoUtils;

/**
 * Writes files into a space, which is the current insight, the user's own
 * assets or a project, replacing files that already exist. The files are
 * committed to the version history of the space and pushed to the cloud
 * storage. A file beside the version folder of a project or of the user's
 * assets is written and pushed, and is not part of that history. In an insight
 * that is not saved the files are only written, and a warning says so. With
 * strict script sources on, a list that holds an R or Python file is refused
 * before anything is written.
 */
public class SaveAssetReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(SaveAssetReactor.class);

	public SaveAssetReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_NAME.getKey(), ReactorKeysEnum.CONTENT.getKey(),
				ReactorKeysEnum.SPACE.getKey(), ReactorKeysEnum.COMMENT_KEY.getKey() };
		this.keyRequired = new int[] { 1, 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();

		// Retrieve all file names and contents
		List<String> fileNames = getNounAsStringList(this.keysToGet[0]);
		List<String> contents = getNounAsStringList(this.keysToGet[1]);

		if (fileNames == null || fileNames.isEmpty() || contents == null || contents.isEmpty()) {
			throw new IllegalArgumentException("Must pass in at least one file name and content to save");
		}
		if (fileNames.size() != contents.size()) {
			throw new IllegalArgumentException("Number of file names and contents must match");
		}

		String space = this.keyValue.get(this.keysToGet[2]);
		String assetFolder = AssetUtility.getRootFolderPath(this.insight, space, true);
		boolean userSpace = AssetUtility.USER_SPACE_KEY.equalsIgnoreCase(space);
		boolean projectSpace = AssetUtility.isProject(space);
		String comment = this.keyValue.get(this.keysToGet[3]);
		if (comment == null) {
			comment = "add: SaveAsset executed";
		}

		boolean strictScriptSource = Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.STRICT_SCRIPT_SOURCE));
		// refuse the whole list before anything is written
		for (int i = 0; i < fileNames.size(); i++) {
			String rawFileName = fileNames.get(i).trim();
			String fileName = Utility.normalizePath(rawFileName);
			// refuses a path that leads out of the space before any file is written
			Utility.fileInFolder(assetFolder, fileName);

			// with strict script sources on, R and Python files can be run but not saved
			if (strictScriptSource) {
				String extension = FilenameUtils.getExtension(fileName);
				if ("py".equalsIgnoreCase(extension) || "R".equalsIgnoreCase(extension)) {
					throw new IllegalArgumentException("User is not allowed to create or save R or Py scripts");
				}
			}

			// you cannot save at root level if you are in user/project space
			if ((userSpace || projectSpace) && !fileName.contains("/")) {
				return NounMetadata
						.getErrorNounMessage("You cannot create directory / files at this level for space = " + space);
			}
		}

		// write each file
		List<File> savedFiles = new ArrayList<>();
		for (int i = 0; i < fileNames.size(); i++) {
			String rawFileName = fileNames.get(i).trim();
			String fileName = Utility.normalizePath(rawFileName);
			if (fileName == null || fileName.isEmpty()) {
				continue;
			}

			String content = contents.get(i);
			File file = Utility.fileInFolder(assetFolder, fileName);
			try {
				FileUtils.writeStringToFile(file, content, Charset.forName("UTF-8"));
			} catch (IOException e) {
				classLogger.error("Failed to save file {}", Utility.cleanLogString(fileName), e);
				NounMetadata error = NounMetadata.getErrorNounMessage("Unable to save file: " + fileName);
				SemossPixelException exception = new SemossPixelException(error);
				exception.setContinueThreadOfExecution(false);
				throw exception;
			}
			savedFiles.add(file);
		}

		NounMetadata warning = null;
		// add to git / push to cloud
		// we only do this if this is a saved insight or project/user space
		if (!userSpace && !projectSpace) {
			// if we are in the insight space
			// it must be a saved insight
			if (!this.insight.isSavedInsight()) {
				warning = NounMetadata.getWarningNounMessage(
						"Unable to commit file. All files will be commited once the insight is saved.");
			}
		}

		if (warning == null) {
			// the repository is the version folder of the user's assets or of the project,
			// which for a saved insight is the project that holds it
			String userProjectId = null;
			IProject project = null;
			String repository;
			if (userSpace) {
				userProjectId = user.getAssetProjectId(user.getPrimaryLogin());
				repository = AssetUtility.getUserAssetVersionFolder(UserAssetUtils.ASSET_APP_NAME, userProjectId);
			} else {
				project = Utility
						.getProject(projectSpace ? ProjectSpace.projectId(space) : this.insight.getProjectId());
				repository = ProjectSpace.parse(space).branch() != null ? ProjectSpace.parse(space).versionFolder()
						: AssetUtility.getProjectVersionFolder(project.getProjectName(), project.getProjectId());
			}

			// add file to git
			List<String> gitRelativeFilePaths = new ArrayList<>();
			for (File file : savedFiles) {
				String path = file.getPath().replace("\\", "/");
				if (path.startsWith(repository + "/")) {
					// the git helper takes the path after the version folder
					gitRelativeFilePaths.add("/" + Constants.VERSION_FOLDER + path.substring(repository.length()));
				}
			}

			if (!gitRelativeFilePaths.isEmpty()) {
				GitRepoUtils.addSpecificFiles(repository, gitRelativeFilePaths);
				// Get the user's email
				AccessToken accessToken = user.getAccessToken(user.getPrimaryLogin());
				String email = accessToken.getEmail();
				String author = accessToken.getResolvedUsername();

				// commit it
				GitRepoUtils.commitAddedFiles(repository, comment, author, email);
				ProjectSpace.parse(space).commitBack();
			}

			// handle synchronization to the cloud
			if (userSpace) {
				if (userProjectId != null && !userProjectId.isEmpty()) {
					ClusterUtil.pushUserAsset(userProjectId);
				}
			} else {
				// a project is pushed without what lies beside
				// its repository, unless a file was saved there
				boolean allInRepository = gitRelativeFilePaths.size() == savedFiles.size();
				ClusterUtil.pushProjectFolder(project, projectSpace && allInRepository ? repository : assetFolder);
			}
		}

		NounMetadata retNoun = NounMetadata.getSuccessNounMessage("Success!");
		if (warning != null) {
			retNoun.addAdditionalReturn(warning);
		}
		return retNoun;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Save a single or multiple files in the space's file repository")
				.key(ReactorKeysEnum.FILE_NAME, "Names of the file(s) to save")
				.key(ReactorKeysEnum.CONTENT, "Contents of the file(s) to save")
				.key(ReactorKeysEnum.SPACE,
						"This is an optional field to determine the space in which the relative file path exists (user project space, current insight space, project id space).")
				.key(ReactorKeysEnum.COMMENT_KEY,
						"Comment to add while saving the files within the git repository associated with the space");
	}

}
