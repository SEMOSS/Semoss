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
import java.io.StringWriter;
import java.nio.file.Files;
import java.util.Base64;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Utility;
import prerna.util.git.GitRepoUtils;

/**
 * Returns an image of a space as an HTML img tag that holds the image itself as
 * base64 text. The space is the current insight, the user's own assets or a
 * project. With a version, which is a commit id, the image comes from that
 * commit.
 *
 * @deprecated kept for the BI client. Use {@code GetAppAssetsBase64},
 *             {@code GetInsightAssetsBase64} or {@code GetUserAssetsBase64}.
 */
@Deprecated
public class GetImageAssetReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(GetImageAssetReactor.class);

	@Deprecated
	public GetImageAssetReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.VERSION.getKey(),
				ReactorKeysEnum.SPACE.getKey() };
		this.keyRequired = new int[] { 1, 0, 0 };
	}

	@Deprecated
	@Override
	public NounMetadata execute() {
		organizeKeys();

		String space = this.keyValue.get(this.keysToGet[2]);
		String assetFolder = AssetUtility.getRootFolderPath(this.insight, space, false);

		// specify a file
		String asset = Utility.normalizePath(keyValue.get(keysToGet[0]));
		AssetUtility.checkReadPath(asset);
		File image = Utility.fileInFolder(assetFolder, asset);
		// grab the version
		String version = null;
		if (keyValue.containsKey(keysToGet[1])) {
			version = keyValue.get(keysToGet[1]);
		}

		byte[] output = null;
		if (version == null) {
			output = GitRepoUtils.getBinary(null, asset, assetFolder);
		} else {
			String repository = AssetUtility.getRepositoryFolder(assetFolder, space);
			String path = image.getPath().replace("\\", "/");
			if (path.startsWith(repository + "/")) {
				output = GitRepoUtils.getBinary(version, path.substring(repository.length() + 1), repository);
			}
		}
		if (output == null) {
			throw new IllegalArgumentException("Unable to read image " + asset);
		}
		// the tag holds the image as a data URI
		StringWriter sw = new StringWriter();
		String encodedString = Base64.getEncoder().encodeToString(output);
		String mimeType = null;
		try {
			mimeType = Files.probeContentType(image.toPath());
		} catch (IOException e) {
			classLogger.error("Failed to probe content type for image asset {}", Utility.cleanLogString(asset), e);
		}
		if (mimeType == null) {
			mimeType = "image/png";
		}

		sw.write("<img src='data:" + mimeType + ";base64," + encodedString + "'>");

		return new NounMetadata(sw.toString(), PixelDataType.CONST_STRING, PixelOperationType.OPERATION);
	}

}
