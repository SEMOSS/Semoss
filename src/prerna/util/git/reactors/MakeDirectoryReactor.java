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

import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Utility;

/**
 * Creates a folder in a space, which is the current insight, the user's own
 * assets or a project, with the folders above it that do not exist. The name
 * cannot start with a dot, and a folder that already exists is an error.
 *
 * @deprecated kept for the BI client. Use {@code NewAppAssetsDirectory},
 *             {@code NewInsightAssetsDirectory} or
 *             {@code NewUserAssetsDirectory}.
 */
@Deprecated
public class MakeDirectoryReactor extends AbstractReactor {

	@Deprecated
	public MakeDirectoryReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey() };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Deprecated
	@Override
	public NounMetadata execute() {
		organizeKeys();

		// specify the folder from the base
		String folderName = Utility.normalizePath(keyValue.get(keysToGet[0]));
		if (folderName.startsWith(".")) {
			throw new IllegalArgumentException("Cannot create hidden folders");
		}
		String space = this.keyValue.get(this.keysToGet[1]);

		if (space != null && !folderName.contains("/")) {
			return NounMetadata.getErrorNounMessage("You cannot create directory / files at this level");
		}

		// if security enables, you need proper permissions
		// this takes in the insight and does a user check that the user has access to
		// perform the operations
		String baseFolder = AssetUtility.getRootFolderPath(this.insight, space, true);
		String folderPath = (baseFolder + "/" + folderName).replace('\\', '/');
		File folder = new File(folderPath);
		if (folder.exists() && folder.isDirectory()) {
			throw new IllegalArgumentException("Folder already exists");
		}
		folder.mkdirs();

		return new NounMetadata(true, PixelDataType.BOOLEAN);
	}

}
