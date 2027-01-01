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

import java.util.ArrayList;
import java.util.List;

import prerna.util.git.ProjectSpace;
import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.utils.UserAssetUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.git.GitRepoUtils;

/**
 * Commits one file of a space, which is a saved insight, the user's own assets
 * or a project, and pushes the folder to the cloud storage. An insight that is
 * not saved has no repository, so the file is left as it is and a warning is
 * returned.
 */
public class CommitAssetReactor extends AbstractReactor {

	public CommitAssetReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.COMMENT_KEY.getKey(),
				ReactorKeysEnum.SPACE.getKey() };
		this.keyRequired = new int[] { 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();

		// Get the user's email
		AccessToken accessToken = user.getAccessToken(user.getPrimaryLogin());
		String email = accessToken.getEmail();
		String author = accessToken.getResolvedUsername();
		String filePath = Utility.normalizePath(this.keyValue.get(this.keysToGet[0]));
		String comment = this.keyValue.get(this.keysToGet[1]);
		String space = this.keyValue.get(this.keysToGet[2]);
		boolean userSpace = AssetUtility.USER_SPACE_KEY.equalsIgnoreCase(space);
		boolean projectSpace = AssetUtility.isProject(space);
		if (!userSpace && !projectSpace) {
			// if we are in the insight space
			// it must be a saved insight
			if (!this.insight.isSavedInsight()) {
				return NounMetadata.getWarningNounMessage(
						"Unable to commit file. All files will be commited once the insight is saved.");
			}
		}

		String assetFolder = AssetUtility.getRootFolderPath(this.insight, space, true);
		// refuses a path that leads out of the space
		String path = Utility.fileInFolder(assetFolder, filePath).getPath().replace("\\", "/");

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
		if (!path.startsWith(repository + "/")) {
			throw new IllegalArgumentException(
					"Cannot commit " + filePath + " because it is not in the version folder of the space");
		}

		// add file to git
		List<String> files = new ArrayList<>();
		// the git helper takes the path after the version folder
		files.add("/" + Constants.VERSION_FOLDER + path.substring(repository.length()));
		GitRepoUtils.addSpecificFiles(repository, files);

		// commit it
		GitRepoUtils.commitAddedFiles(repository, comment, author, email);
		ProjectSpace.parse(space).commitBack();
		if (userSpace) {
			if (userProjectId != null && !userProjectId.isEmpty()) {
				ClusterUtil.pushUserAsset(userProjectId);
			}
		} else {
			ClusterUtil.pushProjectFolder(project, projectSpace ? repository : assetFolder);
		}

		return NounMetadata.getSuccessNounMessage("Success!");
	}
}
