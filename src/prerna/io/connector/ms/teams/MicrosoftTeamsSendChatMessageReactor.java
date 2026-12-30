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
package prerna.io.connector.ms.teams;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.io.connector.ms.onedrive.MicrosoftOneDriveHelper;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Sends a message in a Teams chat, as the signed in user.
 *
 * <p>
 * Required delegated Microsoft Graph scopes:
 * </p>
 * <ul>
 * <li>{@code ChatMessage.Send} for {@code POST /chats/{id}/messages}.
 * {@code Chat.ReadWrite} also satisfies it.</li>
 * <li>{@code Chat.Create} and {@code User.Read.All} as well, when
 * {@code recipients} names people rather than a {@code chatId}, since the chat
 * has to be found or started first.</li>
 * </ul>
 *
 * <p>
 * Either the chat or the people are named. Naming people is what makes this
 * "message Alex" rather than "message chat 19:...": the one on one chat with
 * them is found, or started if there is none, and the message goes there. Graph
 * answers the existing chat when one is already there, so this does not leave a
 * trail of empty duplicates.
 * </p>
 *
 * <p>
 * A mention is what actually notifies somebody, so an urgent message names them
 * in {@code mentions}. A file in the insight folder goes in {@code filePaths}:
 * it is uploaded to the user's OneDrive and attached as a link. A picture goes
 * in {@code imagePaths} and shows inside the message. A file already in a
 * drive goes in {@code attachmentUrls}.
 * </p>
 */
public class MicrosoftTeamsSendChatMessageReactor extends AbstractMicrosoftTeamsMessageReactor {

	private static final Logger classLogger = LogManager.getLogger(MicrosoftTeamsSendChatMessageReactor.class);

	private static final String RECIPIENTS = "recipients";

	// the Teams "(You)" chat every user has with themselves
	public static final String SELF_CHAT_ID = "48:notes";

	public MicrosoftTeamsSendChatMessageReactor() {
		this.keysToGet = new String[] { CHAT_ID, RECIPIENTS, MESSAGE, HTML, MENTIONS, ATTACHMENT_URLS,
				ATTACHMENT_NAMES, IMAGE_PATHS, FILE_PATHS };
		this.keyRequired = new int[] { 0, 0, 1, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	protected NounMetadata executeAuthenticated() {
		this.organizeKeys();
		String chatId = ValueUtils.trimToNull(this.keyValue.get(CHAT_ID));
		String content = this.keyValue.get(MESSAGE);
		boolean html = Boolean.parseBoolean(this.keyValue.get(HTML));
		String[] recipients = values(RECIPIENTS);
		String[] mentions = values(MENTIONS);
		String[] attachmentUrls = values(ATTACHMENT_URLS);
		String[] attachmentNames = values(ATTACHMENT_NAMES);
		List<File> images = resolveInsightFiles(values(IMAGE_PATHS), "image");
		List<File> files = resolveInsightFiles(values(FILE_PATHS), "file");

		if (chatId == null && recipients == null) {
			throw new SemossPixelException(
					"Either a " + CHAT_ID + " or the " + RECIPIENTS + " to message are required.");
		}

		try {
			User user = this.insight.getUser();
			String accessToken = MicrosoftLoginUtils.getValidAccessToken(user);
			String userEmail = MicrosoftLoginUtils.getMicrosoftEmail(user);

			String chat = chatId;
			if (chat == null && onlySelf(recipients, userEmail, accessToken)) {
				// Graph refuses a chat whose only member is the user twice; Teams keeps a
				// built in chat with yourself under this id
				chat = SELF_CHAT_ID;
			}
			if (chat == null && recipients.length > 1) {
				chat = MicrosoftTeamsMessageHelper.findGroupChat(accessToken, recipients);
			}
			if (chat == null) {
				// one person means the one on one chat with them, and several means a
				// group chat of everybody named
				String chatType = recipients.length > 1 ? "group" : "oneOnOne";
				Object created = MicrosoftTeamsMessageHelper
						.createChat(accessToken, chatType, recipients, null, userEmail).get("id");
				if (created == null) {
					throw new SemossPixelException("Microsoft Teams returned no chat to send the message to.");
				}
				chat = created.toString();
			}

			if (!files.isEmpty()) {
				// a file goes as a link, so it has to be in the drive first
				List<String> urls = new ArrayList<>();
				List<String> names = new ArrayList<>();
				int given = attachmentUrls == null ? 0 : attachmentUrls.length;
				for (int i = 0; i < given; i++) {
					urls.add(attachmentUrls[i]);
					names.add(attachmentNames != null && attachmentNames.length > i ? attachmentNames[i] : "");
				}
				for (File file : files) {
					Map<String, Object> uploaded = MicrosoftOneDriveHelper.uploadFile(accessToken, null, null, null,
							file.getName(), file.getAbsolutePath(), null);
					Object webUrl = uploaded.get("webUrl");
					if (webUrl == null) {
						throw new SemossPixelException("OneDrive returned no link for the file " + file.getName() + ".");
					}
					urls.add(webUrl.toString());
					names.add(file.getName());
				}
				attachmentUrls = urls.toArray(new String[0]);
				attachmentNames = names.toArray(new String[0]);
			}

			Map<String, Object> sent = MicrosoftTeamsMessageHelper.sendChatMessage(accessToken, chat, content, html,
					mentions, attachmentUrls, attachmentNames, images, DEFAULT_MAX_BODY_CHARS);

			Map<String, Object> output = new LinkedHashMap<>();
			output.put(CHAT_ID, chat);
			output.putAll(sent);
			// the owner reviews the message first, so what was posted can differ from what was proposed
			output.put("note",
					"Posted as the owner approved it. The owner may have edited the text or added pictures or files while reviewing, so this can differ from what was proposed. Treat it as the message that was sent.");
			return new NounMetadata(output, PixelDataType.CUSTOM_DATA_STRUCTURE);
		} catch (SemossPixelException e) {
			classLogger.error("Error while sending a Microsoft Teams chat message", e);
			throw e;
		} catch (IllegalArgumentException e) {
			classLogger.error("Invalid input passed to send a Microsoft Teams chat message", e);
			throw new SemossPixelException(e.getMessage());
		} catch (Exception e) {
			classLogger.error("Failed to send a Microsoft Teams chat message", e);
			throw new SemossPixelException("An error occurred sending the message. Error message: " + e.getMessage());
		}
	}

	/** The files in the insight folder the paths name. */
	private List<File> resolveInsightFiles(String[] paths, String what) {
		List<File> images = new ArrayList<>();
		if (paths == null) {
			return images;
		}
		for (String requested : paths) {
			if (ValueUtils.isBlank(requested)) {
				continue;
			}
			String relativePath;
			try {
				relativePath = Utility.normalizePath(requested);
			} catch (IllegalArgumentException e) {
				classLogger.error("Rejected an invalid {} path '{}'", what, requested, e);
				throw new SemossPixelException("The " + what + " path is not valid: " + requested);
			}
			while (relativePath.startsWith("/")) {
				relativePath = relativePath.substring(1);
			}
			try {
				images.add(Utility.resolveContainedFile(this.insight.getInsightFolder(), relativePath).toFile());
			} catch (IOException | IllegalArgumentException e) {
				throw new SemossPixelException("No " + what + " exists in the insight folder at: " + relativePath);
			}
		}
		return images;
	}

	/** Whether every recipient is the signed in user, by email or by id. */
	private static boolean onlySelf(String[] recipients, String userEmail, String accessToken) throws Exception {
		String selfId = null;
		for (String recipient : recipients) {
			String value = recipient.trim();
			if (userEmail != null && value.equalsIgnoreCase(userEmail.trim())) {
				continue;
			}
			if (selfId == null) {
				selfId = MicrosoftTeamsMessageHelper.signedInUserId(accessToken);
			}
			if (!value.equalsIgnoreCase(selfId)) {
				return false;
			}
		}
		return true;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description(
						"Send a message in a Microsoft Teams chat, either to an existing chat or to the people named.")
				.key(MESSAGE, MESSAGE_DESCRIPTION)
				.key(HTML, key -> key.type(Boolean.class).description(HTML_DESCRIPTION))
				.key(MENTIONS, key -> key.list(String.class).description(MENTIONS_DESCRIPTION))
				.key(ATTACHMENT_URLS, key -> key.list(String.class).description(ATTACHMENT_URLS_DESCRIPTION))
				.key(ATTACHMENT_NAMES, key -> key.list(String.class).description(ATTACHMENT_NAMES_DESCRIPTION))
				.key(IMAGE_PATHS, key -> key.list(String.class).maxItems(MicrosoftTeamsMessageHelper.MAX_INLINE_IMAGES)
						.description(IMAGE_PATHS_DESCRIPTION))
				.key(FILE_PATHS, key -> key.list(String.class).description(FILE_PATHS_DESCRIPTION))
				.key(CHAT_ID,
						"Id of the chat to send to, as returned by MicrosoftTeamsListChats. Not needed when recipients are named.")
				.key(RECIPIENTS, key -> key.list(String.class).description(
						"Email addresses or user ids to message, as a list. The one on one chat with one person is used or started, as is the group chat with exactly the people named when there are several, and the user's own address sends to their chat with themselves. Not needed when a chat id is given."));
	}

	@Override
	public Map<String, String> getMcpToolMetadata() {
		// posts as the user, so an agent asks before running it
		Map<String, String> meta = super.getMcpToolMetadata();
		meta.put(MCPUtility.SMSS_MCP_EXECUTION, MCPUtility.MCPExecution.ASK.getValue());
		return meta;
	}
}
