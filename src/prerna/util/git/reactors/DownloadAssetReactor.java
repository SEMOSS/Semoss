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
import java.util.List;
import java.util.UUID;
import java.util.zip.ZipOutputStream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.om.InsightFile;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ZipUtils;

public class DownloadAssetReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(DownloadAssetReactor.class);

	public DownloadAssetReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		// get base asset folder
		String filePath = this.keyValue.get(this.keysToGet[0]);
		if (filePath != null && filePath.startsWith("/")) {
			filePath = filePath.substring(1);
		}
		AssetUtility.checkReadPath(filePath);
		String space = this.keyValue.get(this.keysToGet[1]);
		String assetFolder = AssetUtility.getRootFolderPath(this.insight, space, false).replace("\\", "/");

		File downloadF = null;
		if (filePath != null) {
			downloadF = new File(assetFolder + "/" + filePath);
		} else {
			downloadF = new File(assetFolder);
		}

		if (!downloadF.exists()) {
			throw new IllegalArgumentException("Could not find file or directory with name " + filePath);
		}

		String downloadFileLocation = null;
		if (downloadF.isDirectory()) {
			// we need to make a zip
			// and make sure its unique
			// zip goes at same level as the directory
			String zipFileLocation = Utility.getUniqueFilePath(downloadF.getParent(), downloadF.getName() + ".zip");
			zipFolder(downloadF.getAbsolutePath(), zipFileLocation);
			// the new download file location is now zipFileLocation
			downloadFileLocation = zipFileLocation;

			// TODO: add logic to add this to cloud
			// TODO: add logic to add this to cloud
			// TODO: add logic to add this to cloud
			// TODO: add logic to add this to cloud
			// TODO: add logic to add this to cloud
			// TODO: add logic to add this to cloud

		} else {
			downloadFileLocation = downloadF.getAbsolutePath();
		}

		// store the insight file
		// in the insight so the FE can download it
		// only from the given insight
		String downloadKey = UUID.randomUUID().toString();
		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);
		insightFile.setFilePath(downloadFileLocation);
		insightFile.setDeleteOnInsightClose(false);
		this.insight.addExportFile(downloadKey, insightFile);
		NounMetadata retNoun = new NounMetadata(downloadKey, PixelDataType.CONST_STRING,
				PixelOperationType.FILE_DOWNLOAD);
		return retNoun;
	}

	/**
	 * Zip the directory
	 * 
	 * @param folder
	 * @param downloadPath
	 */
	private void zipFolder(String folder, String downloadPath) {
		ZipOutputStream zos = null;
		try {
			// the git data holds every branch, and viewers can download this folder
			String name = new File(folder).getName();
			zos = ZipUtils.zipFolder(folder, downloadPath,
					List.of(name + "/.git", name + "/" + Constants.VERSION_FOLDER + "/.git"), null);
		} catch (IOException e) {
			classLogger.error("Error zipping folder <{}> with download path <{}>.", folder, downloadPath, e);
			throw new IllegalArgumentException("Unable to zip and download directory");
		} finally {
			try {
				if (zos != null) {
					zos.flush();
					zos.close();
				}
			} catch (IOException e) {
				classLogger.error("Failed to flush or close zip output stream for download path <{}>.", downloadPath,
						e);
				throw new IllegalArgumentException("Could not flush or close Zip Output Stream.");
			}
		}
	}

}