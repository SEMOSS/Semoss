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

import java.util.List;
import java.util.Map;

import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Utility;
import prerna.util.git.GitRepoUtils;

/**
 * Lists the commits of one file of a space, which is a saved insight, the
 * user's own assets or a project: the date, the author, the message and the
 * start of the id of each. An insight that is not saved has no repository, so a
 * warning is returned.
 *
 * @deprecated kept for the BI client. {@code ProjectCommitDetails} lists the
 *             commits of a project.
 */
@Deprecated
public class GetAssetCommentReactor extends AbstractReactor {

	@Deprecated
	public GetAssetCommentReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey() };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Deprecated
	@Override
	public NounMetadata execute() {
		organizeKeys();

		String space = this.keyValue.get(this.keysToGet[1]);
		if (!AssetUtility.isProject(space) && !AssetUtility.USER_SPACE_KEY.equalsIgnoreCase(space)) {
			// if we are in the insight space
			// it must be a saved insight
			if (!this.insight.isSavedInsight()) {
				return NounMetadata
						.getWarningNounMessage("Unable to get comments the insight must be saved to allow commenting.");
			}
		}
		String assetFolder = AssetUtility.getRootFolderPath(this.insight, space, false);
		String filePath = this.keyValue.get(this.keysToGet[0]);
		// refuses a path that leads out of the space
		String path = Utility.fileInFolder(assetFolder, filePath).getPath().replace("\\", "/");

		// git names a file by its path in the repository
		String repository = AssetUtility.getRepositoryFolder(assetFolder, space);
		if (!path.startsWith(repository + "/")) {
			throw new IllegalArgumentException(
					"There are no comments for " + filePath + " because it is not in the version folder of the space");
		}
		List<Map<String, Object>> comments = GitRepoUtils.getCommits(repository,
				path.substring(repository.length() + 1));
		return new NounMetadata(comments, PixelDataType.CUSTOM_DATA_STRUCTURE, PixelOperationType.OPERATION);
	}

	@Deprecated
	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("List the comments of the commits that changed a file, with the date, user and version id")
				.key(ReactorKeysEnum.FILE_PATH, "Path of the file, relative to the space").key(ReactorKeysEnum.SPACE,
						"The space the file is in: the saved insight (default), the user's assets, or a project id");
	}
}
