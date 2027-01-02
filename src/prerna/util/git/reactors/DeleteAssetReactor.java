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
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import prerna.util.git.ProjectSpace;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.cluster.util.ClusterUtil;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.FileSystemUtil;
import prerna.util.InternalUtility;
import prerna.util.Utility;
import prerna.util.git.GitDestroyer;
import prerna.util.git.GitRepoUtils;

/**
 * Deletes files and folders of a space, which is the current insight, the
 * user's own assets or a project. The deletion is committed to the version
 * history of the space and pushed to the cloud storage. Paths that do not exist
 * are skipped, unless none of them does.
 */
public class DeleteAssetReactor extends AbstractReactor {

	public DeleteAssetReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey(),
				ReactorKeysEnum.COMMENT_KEY.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();

		// Get the user's email
		AccessToken accessToken = user.getAccessToken(user.getPrimaryLogin());
		String email = accessToken.getEmail();
		String author = accessToken.getResolvedUsername();

		// get asset base folder
		String space = this.keyValue.get(this.keysToGet[1]);
		String baseFolderPath = AssetUtility.getRootFolderPath(this.insight, space, true);

		// get the list of file paths to delete
		List<String> filePaths = getNounAsStringList(this.keysToGet[0]);
		if (filePaths == null || filePaths.isEmpty()) {
			throw new IllegalArgumentException("Must pass in at least one file name to delete");
		}
		String comment = this.keyValue.get(this.keysToGet[2]);
		if (comment == null) {
			comment = "remove: DeleteAsset executed";
		}
		// the deleted files are collected for the git and cluster sync, and the paths
		// in the repository are worked out from them below
		List<File> deletedFiles = new ArrayList<>();
		FileSystemUtil.deleteAssetFiles(baseFolderPath, filePaths, new ArrayList<>(), deletedFiles);

		if (deletedFiles.isEmpty()) {
			throw new IllegalArgumentException("Could not find any of the files passed in to delete");
		}

		// the repository of the space, which an insight that is not saved does not have
		String gitVersionFolder = null;
		if (AssetUtility.USER_SPACE_KEY.equalsIgnoreCase(space)) {
			AuthProvider provider = user.getPrimaryLogin();
			String userProjectId = user.getAssetProjectId(provider);
			if (userProjectId != null && !userProjectId.isEmpty()) {
				IProject userProject = InternalUtility.getUserAssetProject(userProjectId);
				gitVersionFolder = AssetUtility
						.getUserAssetVersionFolder(userProject.getProjectName(), userProject.getProjectId())
						.replace("\\", "/");
			}
		} else if (ProjectSpace.parse(space).branch() != null) {
			gitVersionFolder = ProjectSpace.parse(space).versionFolder().replace("\\", "/");
		} else if (AssetUtility.isProject(space)) {
			IProject project = Utility.getProject(space);
			gitVersionFolder = AssetUtility.getProjectVersionFolder(project.getProjectName(), space).replace("\\", "/");
		} else if (this.insight.isSavedInsight()) {
			IProject project = Utility.getProject(this.insight.getProjectId());
			gitVersionFolder = AssetUtility.getProjectVersionFolder(project.getProjectName(), insight.getProjectId())
					.replace("\\", "/");
		}

		if (gitVersionFolder != null) {
			// only what was inside the repository is committed
			List<String> toDelete = new ArrayList<>();
			for (File f : deletedFiles) {
				String deletedRealPath = f.getAbsolutePath().replace("\\", "/");
				if (deletedRealPath.startsWith(gitVersionFolder + "/")) {
					// the git helper takes the path after the version folder
					toDelete.add("/" + Constants.VERSION_FOLDER + deletedRealPath.substring(gitVersionFolder.length()));
				}
			}
			if (!toDelete.isEmpty()) {
				GitDestroyer.removeSpecificFiles(gitVersionFolder, true, toDelete);
				GitRepoUtils.commitAddedFiles(gitVersionFolder, comment, author, email);
				ProjectSpace.parse(space).commitBack();
			}
		}

		// TODO: consolidate below with above
		// TODO: create new methods to directly deleteFromStorage
		// instead of an entire sync

		// push to the cloud
		if (ClusterUtil.IS_CLUSTER) {
			// is it a user asset change
			if (AssetUtility.USER_SPACE_KEY.equalsIgnoreCase(space)) {
				AuthProvider provider = user.getPrimaryLogin();
				String projectId = user.getAssetProjectId(provider);
				if (projectId != null && !projectId.isEmpty()) {
					ClusterUtil.pushUserAsset(projectId);
				}
			}
			// a project asset, where space is the projectId, or a saved insight
			else if (AssetUtility.isProject(space) || this.insight.isSavedInsight()) {
				IProject project = Utility.getProject(
						AssetUtility.isProject(space) ? ProjectSpace.projectId(space) : this.insight.getProjectId());
				// we can limit the push to the parent directories of the deleted content
				Set<String> parentPaths = new LinkedHashSet<>();
				for (File f : deletedFiles) {
					if (f.getParent() != null) {
						parentPaths.add(f.getParent());
					}
				}
				for (String parentPath : parentPaths) {
					ClusterUtil.pushProjectFolder(project, parentPath);
				}
			}
		}

		return NounMetadata.getSuccessNounMessage("Success!");
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Delete a single or multiple files in the space's file repository")
				.key(ReactorKeysEnum.SPACE,
						"This is an optional field to determine the space in which the relative file path exists (user project space, current insight space, project id space).")
				.key(ReactorKeysEnum.COMMENT_KEY,
						"Comment to add while removing the files within the git repository associated with the space");
	}

}
