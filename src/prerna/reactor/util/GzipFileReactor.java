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
import java.nio.file.Files;
import java.util.HashMap;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.util.git.ProjectSpace;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.cluster.util.ClusterUtil;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Utility;
import prerna.util.ZipUtils;

/**
 * Compresses one file of a space, such as the insight or a project, with gzip.
 * The gzip file goes next to the file, under the name the caller sends or else
 * the name of the file followed by {@code .gz}. A file already there is
 * replaced, except the file itself.
 */
public class GzipFileReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(GzipFileReactor.class);

	public GzipFileReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey(),
				ReactorKeysEnum.FILE_NAME.getKey() };
		this.keyRequired = new int[] { 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();

		// specify the folder from the base
		String fileRelativePath = keyValue.get(keysToGet[0]);
		String space = this.keyValue.get(this.keysToGet[1]);
		String outputFileName = this.keyValue.get(this.keysToGet[2]);
		// a new file is saved in the space, so the user has to be able to change it
		File fileToGzipF = getSpaceFile(fileRelativePath, space, true);
		if (!fileToGzipF.isFile()) {
			throw new IllegalArgumentException("Cannot find the file '" + fileRelativePath + "' to gzip");
		}

		if (outputFileName == null || (outputFileName = outputFileName.trim()).isEmpty()) {
			outputFileName = fileToGzipF.getName() + ".gz";
		}

		// the gzip file goes next to the file, so
		// its name cannot lead to another folder
		File gzipFile = Utility.fileInFolder(fileToGzipF.getParent(), Utility.baseName(outputFileName));
		try {
			if (gzipFile.exists() && Files.isSameFile(gzipFile.toPath(), fileToGzipF.toPath())) {
				throw new IllegalArgumentException(
						"The gzip file cannot have the name of the file '" + fileRelativePath + "' it is made from");
			}
			ZipUtils.compressGzipFile(fileToGzipF.getAbsolutePath(), gzipFile.getAbsolutePath());
		} catch (IOException e) {
			classLogger.error("Failed to gzip {}", Utility.cleanLogString(fileRelativePath), e);
			throw new IllegalArgumentException("Unable to gzip file '" + fileRelativePath + "'", e);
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
					ClusterUtil.pushProjectFolder(project, gzipFile.getParent());
				}
				// this is in the project space where space = project id
			} else {
				IProject project = Utility.getProject(ProjectSpace.projectId(space));
				ClusterUtil.pushProjectFolder(project, gzipFile.getParent());
			}
		}

		Map<String, Object> fileDetails = new HashMap<>();
		fileDetails.put("fileName", gzipFile.getName());
		fileDetails.put("sourceSize", Utility.getReadableFileSize(fileToGzipF.length()));
		fileDetails.put("size", Utility.getReadableFileSize(gzipFile.length()));
		return new NounMetadata(fileDetails, PixelDataType.MAP);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("This reactor is used to gzip a file")
				.key(ReactorKeysEnum.FILE_PATH,
						"This is a required value containing the relative file path of a single file to be compressed")
				.key(ReactorKeysEnum.SPACE,
						"This is an optional field to determine the space in which the relative file path exists (user project space, current insight space, project id space).")
				.key(ReactorKeysEnum.FILE_NAME,
						"This is a optional value to determine the filename of the gzip file. If not provided, the current file name will be appended with '.gz'");
	}

}
