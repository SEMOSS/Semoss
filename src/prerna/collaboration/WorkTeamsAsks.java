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
package prerna.collaboration;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.io.connector.ConnectorScopeAccess;
import prerna.io.connector.ms.teams.MicrosoftTeamsMessageHelper;

/**
 * Recent Teams chats for the inbox scan, shaped like the mail items it reads:
 * a 1:1 or group chat where someone else wrote last, with what they wrote since
 * the owner last spoke. Channels and meeting chats are left out.
 */
final class WorkTeamsAsks {

	private static final Logger classLogger = LogManager.getLogger(WorkTeamsAsks.class);

	static final String SOURCE = "teams";
	private static final List<String> CHAT_SCOPES = List.of("Chat.Read", "Chat.ReadWrite");
	private static final Set<String> CHAT_TYPES = Set.of("oneOnOne", "group");
	private static final int MAX_CHATS = 20;
	private static final int MESSAGES_PER_CHAT = 8;
	private static final int BODY_CHARS = 400;
	private static final int MAX_TEXT = 1200;
	private static final int THREADS = 4;

	/** The chat items, or none with a short reason when Teams cannot be read. */
	record Read(List<Map<String, Object>> items, String skipped) {
	}

	private WorkTeamsAsks() {
	}

	static Read read(User user, String token, Instant since, LiveMailGate gate) {
		if (token == null) {
			return new Read(List.of(), null);
		}
		if (!ConnectorScopeAccess.requestsAnyScope(AuthProvider.MICROSOFT, CHAT_SCOPES)) {
			return new Read(List.of(), "Teams chat access is not set up on this server");
		}
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		if (Boolean.FALSE.equals(
				CollaborationSourceUtils.getSourcesEnabled(owner.getValue0(), owner.getValue1()).get(SOURCE))) {
			return new Read(List.of(), "Teams is turned off in your sources");
		}
		try {
			String selfId = MicrosoftTeamsMessageHelper.signedInUserId(token);
			List<Map<String, Object>> chats = new ArrayList<>();
			for (Map<String, Object> chat : MicrosoftTeamsMessageHelper.listChats(token, null, true, false, MAX_CHATS,
					since)) {
				// someone else wrote last, in a 1:1 or group chat
				if (CHAT_TYPES.contains(str(chat.get("chatType"))) && chat.get("lastMessage") instanceof Map<?, ?> last
						&& !selfId.equals(str(last.get("fromId"))) && !Boolean.TRUE.equals(chat.get("isHidden"))) {
					chats.add(chat);
				}
			}
			ExecutorService pool = Executors.newFixedThreadPool(THREADS);
			try {
				List<Future<Map<String, Object>>> calls = new ArrayList<>();
				for (Map<String, Object> chat : chats) {
					calls.add(pool.submit(() -> item(token, chat, selfId, since, gate)));
				}
				List<Map<String, Object>> items = new ArrayList<>();
				for (Future<Map<String, Object>> call : calls) {
					try {
						Map<String, Object> item = call.get();
						if (item != null) {
							items.add(item);
						}
					} catch (Exception e) {
						// one unreadable chat leaves the rest
						classLogger.info("Skipped a Teams chat in the inbox scan: {}", e.getMessage());
					}
				}
				return new Read(items, null);
			} finally {
				pool.shutdownNow();
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return new Read(List.of(), "Teams read was interrupted");
		} catch (Exception e) {
			classLogger.warn("Teams chats not read for the inbox scan: {}", e.getMessage());
			return new Read(List.of(), "Could not read Teams chats");
		}
	}

	// the messages others sent since the owner last wrote, oldest first, as one item
	private static Map<String, Object> item(String token, Map<String, Object> chat, String selfId, Instant since,
			LiveMailGate gate) throws Exception {
		String chatId = str(chat.get("id"));
		List<Map<String, Object>> newestFirst = MicrosoftTeamsMessageHelper.listChatMessages(token, chatId, BODY_CHARS,
				MESSAGES_PER_CHAT);
		List<Map<String, Object>> theirs = new ArrayList<>();
		for (Map<String, Object> m : newestFirst) {
			if (selfId.equals(str(m.get("fromId")))) {
				break;
			}
			Instant at = instant(m.get("createdDateTime"));
			if (at == null || at.isBefore(since)) {
				break;
			}
			if ("message".equals(str(m.get("messageType"))) && "user".equals(str(m.get("fromType")))
					&& !Boolean.TRUE.equals(m.get("isDeleted")) && !str(m.get("body")).isBlank()) {
				theirs.add(m);
			}
		}
		if (theirs.isEmpty()) {
			return null;
		}
		Map<String, Object> newest = theirs.get(0);
		Collections.reverse(theirs);
		StringBuilder text = new StringBuilder();
		for (Map<String, Object> m : theirs) {
			text.append(str(m.get("fromName"))).append(": ").append(str(m.get("body")).strip()).append('\n');
		}
		String chatName = str(chat.get("displayName"));
		String subject = chatName.isBlank() ? "Teams chat" : chatName;
		String body = text.length() > MAX_TEXT ? text.substring(text.length() - MAX_TEXT) : text.toString();
		if (gate.keepsOutKeyword(subject, body)) {
			return null;
		}
		Map<String, Object> item = new LinkedHashMap<>();
		item.put("id", newest.get("id"));
		item.put("conversationId", chatId);
		item.put("subject", subject);
		item.put("receivedDateTime", newest.get("createdDateTime"));
		item.put("bodyPreview", body.strip());
		item.put("from", Map.of("emailAddress", Map.of("name", str(newest.get("fromName")))));
		Object webUrl = chat.get("webUrl");
		if (webUrl instanceof String url && url.startsWith("https://")) {
			item.put("webLink", url);
		}
		item.put("source", SOURCE);
		return item;
	}

	private static Instant instant(Object value) {
		try {
			return value == null ? null : Instant.parse(value.toString());
		} catch (RuntimeException e) {
			return null;
		}
	}

	private static String str(Object value) {
		return value == null ? "" : value.toString();
	}
}
