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
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.io.connector.google.AbstractGoogleReactor;
import prerna.io.connector.google.GoogleLoginUtils;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Uploads a file from the insight folder to Google Drive.
 *
 * <p>
 * The insight folder is the root the file path is resolved against, so callers
 * name a file relative to it, and no file outside it can be uploaded.
 * </p>
 */
public class GoogleDriveUploadReactor extends AbstractGoogleReactor {

	private static final Logger classLogger = LogManager.getLogger(GoogleDriveUploadReactor.class);

	public GoogleDriveUploadReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.NAME.getKey(), ReactorKeysEnum.FILE_PATH.getKey() };
		this.keyRequired = new int[] { 1, 1 };
	}

	@Override
	protected NounMetadata executeAuthenticated() {
		this.organizeKeys();
		String name = this.keyValue.get(this.keysToGet[0]);
		String path = this.keyValue.get(this.keysToGet[1]);
		if (name == null || name.trim().isEmpty()) {
			throw new SemossPixelException("File name is required to upload to Google Drive.");
		}
		if (path == null || path.trim().isEmpty()) {
			throw new SemossPixelException("File path is required to upload to Google Drive.");
		}
		try {
			File source = getInsightFile(path);
			User user = this.insight.getUser();
			String accessToken = GoogleLoginUtils.getGoogleAccessToken(user);
			Map<String, Object> result = GoogleDriveHelper.uploadFile(accessToken, name, source.getAbsolutePath());
			return new NounMetadata(result, PixelDataType.CUSTOM_DATA_STRUCTURE);
		} catch (SemossPixelException e) {
			classLogger.error("Error while uploading a Google Drive file", e);
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to upload a Google Drive file", e);
			throw new SemossPixelException("An error occurred uploading the file. Error message: " + e.getMessage());
		}
	}

	@Override
	public Map<String, String> getMcpToolMetadata() {
		// writes to the user's Google Drive, so an agent asks before running it
		Map<String, String> meta = super.getMcpToolMetadata();
		meta.put(MCPUtility.SMSS_MCP_EXECUTION, MCPUtility.MCPExecution.ASK.getValue());
		return meta;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Upload a file from the insight folder to the signed in user's Google Drive.")
				.key(ReactorKeysEnum.NAME, "Name to assign to the uploaded file in Google Drive.")
				.key(ReactorKeysEnum.FILE_PATH, "Path of the file to upload, relative to the insight folder.");
	}

}
