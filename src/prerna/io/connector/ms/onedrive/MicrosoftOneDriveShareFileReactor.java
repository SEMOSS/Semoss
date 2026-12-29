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
package prerna.io.connector.ms.onedrive;

import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * Creates a sharing link to a OneDrive file or folder.
 *
 * <p>
 * Required delegated Microsoft Graph scope:
 * </p>
 * <ul>
 * <li>{@code Files.ReadWrite} for {@code POST /me/drive/items/{id}/createLink},
 * or {@code Files.ReadWrite.All} for an item in a drive somebody else
 * owns.</li>
 * </ul>
 *
 * <p>
 * The scope defaults to {@code organization}, so a link works for people signed
 * in to the same tenant and no further. {@code anonymous} hands out a link that
 * works for anybody holding it, and the tenant's sharing policy may refuse it
 * outright, so it is only ever used when it is asked for by name.
 * </p>
 *
 * <p>
 * Whoever the link is given to sees the file as shared with them, and the
 * reactor that reads it from the other side is {@code MicrosoftOneDriveGetFile}
 * with the {@code shareUrl} key.
 * </p>
 */
public class MicrosoftOneDriveShareFileReactor extends AbstractMicrosoftOneDriveReactor {

	private static final Logger classLogger = LogManager.getLogger(MicrosoftOneDriveShareFileReactor.class);

	private static final String LINK_TYPE = "linkType";
	private static final String SCOPE = "scope";
	private static final String RECIPIENTS = "recipients";
	private static final String PASSWORD = "password";
	private static final String EXPIRATION_DATE_TIME = "expirationDateTime";

	public MicrosoftOneDriveShareFileReactor() {
		this.keysToGet = new String[] { DRIVE_ID, ITEM_ID, PATH, LINK_TYPE, SCOPE, RECIPIENTS, PASSWORD,
				EXPIRATION_DATE_TIME };
		this.keyRequired = new int[] { 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	protected NounMetadata executeAuthenticated() {
		this.organizeKeys();
		String driveId = ValueUtils.trimToNull(this.keyValue.get(DRIVE_ID));
		String itemId = ValueUtils.trimToNull(this.keyValue.get(ITEM_ID));
		String path = ValueUtils.trimToNull(this.keyValue.get(PATH));
		String linkType = ValueUtils.trimToNull(this.keyValue.get(LINK_TYPE));
		String scope = ValueUtils.trimToNull(this.keyValue.get(SCOPE));
		String password = ValueUtils.trimToNull(this.keyValue.get(PASSWORD));
		String expirationDateTime = ValueUtils.trimToNull(this.keyValue.get(EXPIRATION_DATE_TIME));
		String[] recipients = values(RECIPIENTS);

		if (itemId == null && path == null) {
			throw new SemossPixelException("An item id or a path is required to share a OneDrive item.");
		}

		try {
			User user = this.insight.getUser();
			String accessToken = MicrosoftLoginUtils.getValidAccessToken(user);
			Map<String, Object> link = MicrosoftOneDriveHelper.createSharingLink(accessToken, driveId, itemId, path,
					linkType, scope, recipients, password, expirationDateTime);
			return new NounMetadata(link, PixelDataType.CUSTOM_DATA_STRUCTURE);
		} catch (SemossPixelException e) {
			classLogger.error("Error while sharing a OneDrive item", e);
			throw e;
		} catch (IllegalArgumentException e) {
			classLogger.error("Invalid input passed to share a OneDrive item", e);
			throw new SemossPixelException(e.getMessage());
		} catch (Exception e) {
			classLogger.error("Failed to share a OneDrive item", e);
			throw new SemossPixelException("An error occurred sharing the item. Error message: " + e.getMessage());
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Create a sharing link to a OneDrive file or folder so somebody else can reach it.")
				.key(DRIVE_ID, DRIVE_ID_DESCRIPTION)
				.key(ITEM_ID,
						"Id of the item to share, as returned by the OneDrive listings. Not needed when a path is given.")
				.key(PATH,
						"Path of the item to share, relative to the drive root. Not needed when an item id is given.")
				.key(LINK_TYPE,
						key -> key.allowedValues(MicrosoftOneDriveHelper.LINK_TYPES)
								.description("Optional kind of link, one of view, edit or embed. Defaults to view."))
				.key(SCOPE, key -> key.allowedValues(MicrosoftOneDriveHelper.LINK_SCOPES).description(
						"Optional reach of the link, one of anonymous, organization or users. Defaults to organization, which keeps the link inside the tenant."))
				.key(RECIPIENTS,
						key -> key.list(String.class).description(
								"Email addresses the link is for, as a list. Required when the scope is users."))
				.key(PASSWORD, "Optional password the link asks for before it opens the item.")
				.key(EXPIRATION_DATE_TIME,
						"Optional moment the link stops working, as an ISO 8601 date and time such as 2026-12-31T23:59:59Z.");
	}

	@Override
	public Map<String, String> getMcpToolMetadata() {
		// shares the user's file with others, so an agent asks before running it
		Map<String, String> meta = super.getMcpToolMetadata();
		meta.put(MCPUtility.SMSS_MCP_EXECUTION, MCPUtility.MCPExecution.ASK.getValue());
		return meta;
	}
}
