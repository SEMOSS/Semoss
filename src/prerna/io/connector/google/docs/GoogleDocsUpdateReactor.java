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

public class GoogleDocsUpdateReactor extends AbstractGoogleReactor {

	private static final Logger classLogger = LogManager.getLogger(GoogleDocsUpdateReactor.class);

	public GoogleDocsUpdateReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ID.getKey(), ReactorKeysEnum.CONTENT.getKey() };
		this.keyRequired = new int[] { 1, 1 };
	}

	@Override
	protected NounMetadata executeAuthenticated() {
		this.organizeKeys();
		String id = this.keyValue.get(this.keysToGet[0]);
		String content = this.keyValue.get(this.keysToGet[1]);
		if (id == null || id.trim().isEmpty()) {
			throw new SemossPixelException("Document ID is required.");
		}
		if (content == null) {
			throw new SemossPixelException("Document content is required.");
		}

		try {
			User user = this.insight.getUser();
			String accessToken = GoogleLoginUtils.getGoogleAccessToken(user);
			Map<String, Object> result = GoogleDocsHelper.updateDoc(accessToken, id, content);
			return new NounMetadata(result, PixelDataType.CUSTOM_DATA_STRUCTURE);
		} catch (SemossPixelException e) {
			classLogger.error("Error while updating a Google Docs document", e);
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to update a Google Docs document", e);
			throw new SemossPixelException("An error occurred updating the document. Error message: " + e.getMessage());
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
		return super.getReactorDefinition().description("Update an existing document in Google Docs.")
				.key(ReactorKeysEnum.ID,
						"Unique identifier of the document to update (" + ReactorKeysEnum.ID.getKey() + ").")
				.key(ReactorKeysEnum.CONTENT,
						"Updated content to write to the document (" + ReactorKeysEnum.CONTENT.getKey() + ").");
	}

}
