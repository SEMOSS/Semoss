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
package prerna.io.connector.google.drive;

import java.io.File;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.io.connector.google.AbstractGoogleReactor;
import prerna.io.connector.google.GoogleLoginUtils;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * Downloads a Google Drive file into the insight folder.
 *
 * <p>
 * The insight folder is the root the file path is resolved against, so callers
 * name where to save the file relative to it, and nothing outside it can be
 * written.
 * </p>
 */
public class GoogleDriveDownloadReactor extends AbstractGoogleReactor {

	private static final Logger classLogger = LogManager.getLogger(GoogleDriveDownloadReactor.class);

	private static final String ID = "id";
	private static final String SUCCESS = "success";
	private static final String FILE_NAME = "fileName";

	public GoogleDriveDownloadReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ID.getKey(), ReactorKeysEnum.FILE_PATH.getKey(), FILE_NAME };
		this.keyRequired = new int[] { 1, 1, 0 };
	}

	@Override
	protected NounMetadata executeAuthenticated() {
		this.organizeKeys();
		String fileId = this.keyValue.get(this.keysToGet[0]);
		String path = this.keyValue.get(this.keysToGet[1]);
		String fileName = ValueUtils.trimToNull(this.keyValue.get(this.keysToGet[2]));
		if (fileId == null || fileId.trim().isEmpty()) {
			throw new SemossPixelException("File ID is required to download a Google Drive file.");
		}
		if (path == null || path.trim().isEmpty()) {
			throw new SemossPixelException("Destination path is required to download a Google Drive file.");
		}
		try {
			// the name is joined first, so it is held to the insight folder as well
			File target = getInsightFileToSave(fileName == null ? path : path.trim() + "/" + fileName);
			User user = this.insight.getUser();
			String accessToken = GoogleLoginUtils.getGoogleAccessToken(user);
			// the target already ends in the file name, so there is none left to add
			GoogleDriveHelper.downloadFile(accessToken, fileId, target.getAbsolutePath(), null);
			Map<String, Object> result = new HashMap<>();
			result.put(SUCCESS, true);
			result.put(ID, fileId);
			// where the file is in the insight folder, for the tools that read it next
			result.put(ReactorKeysEnum.FILE_PATH.getKey(), Path.of(this.insight.getInsightFolder()).toRealPath()
					.relativize(target.toPath()).toString().replace('\\', '/'));
			return new NounMetadata(result, PixelDataType.CUSTOM_DATA_STRUCTURE);
		} catch (SemossPixelException e) {
			classLogger.error("Error while downloading a Google Drive file", e);
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to download a Google Drive file", e);
			throw new SemossPixelException("An error occurred downloading the file. Error message: " + e.getMessage());
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Download a file from the signed in user's Google Drive into the insight folder.")
				.key(ReactorKeysEnum.ID, "Google Drive file ID for the file to download.")
				.key(ReactorKeysEnum.FILE_PATH,
						"Path to save the file at, relative to the insight folder. With a fileName, this is the folder to save it in, which is created when it is not there. A file already at that path is replaced.")
				.key(FILE_NAME, "Optional name to save the file as, in the folder that filePath names.");
	}
}
