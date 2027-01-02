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

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Paths;

import org.apache.commons.io.FileUtils;

import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.git.GitRepoUtils;
import prerna.util.git.ProjectSpace;

/**
 * Returns the content of a file of a space as text, read as UTF-8. The space is
 * the current insight, the user's own assets or a project. With a version,
 * which is a commit id, the content comes from that commit.
 *
 * @deprecated kept for the BI client. Use {@code GetAppAssets},
 *             {@code GetInsightAssets} or {@code GetUserAssets}.
 */
@Deprecated
public class GetAssetReactor extends AbstractReactor {

	@Deprecated
	public GetAssetReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.VERSION.getKey(),
				ReactorKeysEnum.SPACE.getKey() };
		this.keyRequired = new int[] { 1, 0, 0 };
	}

	@Deprecated
	@Override
	public NounMetadata execute() {
		organizeKeys();

		// grab the version
		String version = null;
		if (this.keyValue.containsKey(ReactorKeysEnum.VERSION.getKey())) {
			version = this.keyValue.get(ReactorKeysEnum.VERSION.getKey());
		}

		// specify a file
		String asset = Utility.normalizePath(this.keyValue.get(keysToGet[0]));
		AssetUtility.checkReadPath(asset);
		if (!asset.startsWith("/") && !asset.startsWith("\\")) {
			asset = "/" + asset;
		}

		String space = this.keyValue.get(this.keysToGet[2]);
		// we need to change this to asset base folder
		String assetFolder = AssetUtility.getRootFolderPath(this.insight, space, false);

		String output = null;
		if (version != null) {
			String repository = AssetUtility.getRepositoryFolder(assetFolder, space);
			String path = Utility.fileInFolder(assetFolder, asset).getPath().replace("\\", "/");
			if (path.startsWith(repository + "/")) {
				output = GitRepoUtils.getFile(version, path.substring(repository.length() + 1), repository);
			}
			if (output == null) {
				throw new IllegalArgumentException("Unable to read version " + version + " of file " + asset);
			}
		} else {
			// just read the current file
			String readFolder = assetFolder;
			try {
				if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.CHROOT_ENABLE))) {
					ProjectSpace.parse(space).giveToSandbox(this.insight.getUser());
					// the same folder as the user's sandbox shows it
					readFolder = Paths.get(this.insight.getUser().getUserSymlinkHelper().getUserChrootFolder(),
							assetFolder.startsWith("/") ? assetFolder.substring(1) : assetFolder).toString();
				}
				output = FileUtils.readFileToString(Utility.fileInFolder(readFolder, asset), Charset.forName("UTF-8"));
			} catch (IOException e) {
				throw new IllegalArgumentException("Unable to read file " + asset, e);
			}
		}
		return new NounMetadata(output, PixelDataType.CONST_STRING, PixelOperationType.OPERATION);
	}
}
