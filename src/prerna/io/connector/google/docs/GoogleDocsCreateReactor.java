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
package prerna.io.connector.google.docs;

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

public class GoogleDocsCreateReactor extends AbstractGoogleReactor {

	private static final Logger classLogger = LogManager.getLogger(GoogleDocsCreateReactor.class);

	public GoogleDocsCreateReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROMPT_TITLE.getKey(), ReactorKeysEnum.CONTENT.getKey() };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Override
	protected NounMetadata executeAuthenticated() {
		this.organizeKeys();
		String title = this.keyValue.get(this.keysToGet[0]);
		String content = null;
		if (title == null || title.trim().isEmpty()) {
			throw new SemossPixelException("Document title is required.");
		}

		if (this.keyValue.get(this.keysToGet[1]) != null && !this.keyValue.get(this.keysToGet[1]).isEmpty()) {
			content = this.keyValue.get(this.keysToGet[1]);
		}

		try {
			User user = this.insight.getUser();
			String accessToken = GoogleLoginUtils.getGoogleAccessToken(user);
			Map<String, Object> result = GoogleDocsHelper.createDoc(accessToken, title, content);
			return new NounMetadata(result, PixelDataType.CUSTOM_DATA_STRUCTURE);
		} catch (IllegalArgumentException e) {
			classLogger.error("Invalid input while creating a Google Docs document", e);
			throw new SemossPixelException("Invalid input for document creation. Error message: " + e.getMessage());
		} catch (SemossPixelException e) {
			classLogger.error("Error while creating a Google Docs document", e);
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to create a Google Docs document", e);
			throw new SemossPixelException("An error occurred creating the document. Error message: " + e.getMessage());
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
		return super.getReactorDefinition().description("Create a document in Google Docs.")
				.key(ReactorKeysEnum.PROMPT_TITLE,
						"Title of the Google Docs document (" + ReactorKeysEnum.PROMPT_TITLE.getKey() + ").")
				.key(ReactorKeysEnum.CONTENT,
						"Content to add to the document (" + ReactorKeysEnum.CONTENT.getKey() + ").");
	}

}
