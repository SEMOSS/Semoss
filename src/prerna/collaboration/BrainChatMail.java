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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import prerna.auth.User;
import prerna.om.Insight;

/** Imports an explicitly selected Outlook conversation without enabling mailbox sync. */
public final class BrainChatMail {
	private static final int MAX_MESSAGES = 1000;

	private BrainChatMail() {
	}

	public static Map<String, Object> importThread(User user, Insight insight, String messageId) throws Exception {
		return importThread(user, insight, messageId, BrainMailHeaderSource.current(), BrainMessageSource.current());
	}

	static Map<String, Object> importThread(User user, Insight insight, String messageId,
			BrainMailHeaderSource headers, BrainMessageSource messages) throws Exception {
		if (messageId == null || messageId.isBlank()) {
			throw new IllegalArgumentException("An email id is required");
		}
		var owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		Map<String, Object> selected = headers.message(user, messageId);
		if (selected == null || !messageId.equals(selected.get("id"))) {
			throw new IllegalArgumentException("The selected email could not be found");
		}
		String conversation = CollaborationDbUtils.asString(selected.get("conversationId"));
		Map<String, Map<String, Object>> all = new LinkedHashMap<>();
		all.put(messageId, selected);
		if (conversation != null && !conversation.isBlank()) {
			AtomicInteger unread = new AtomicInteger();
			List<Map<String, Object>> listed = messages.conversationMessages(user, List.of(conversation),
					MAX_MESSAGES + 1, unread);
			if (listed == null || unread.get() != 0 || listed.size() > MAX_MESSAGES) {
				throw new IllegalStateException("The complete email thread could not be read");
			}
			for (Map<String, Object> entry : listed) {
				String id = CollaborationDbUtils.asString(entry.get("id"));
				if (id == null || !conversation.equals(entry.get("conversationId"))) {
					throw new IllegalStateException("The mailbox returned an invalid conversation");
				}
				if (!all.containsKey(id)) {
					Map<String, Object> full = headers.message(user, id);
					if (full == null || !id.equals(full.get("id")) || !conversation.equals(full.get("conversationId"))) {
						throw new IllegalStateException("An email in this thread could not be read");
					}
					all.put(id, full);
				}
			}
		}
		BrainMailFolders.Tree folders = BrainMailFolders.current(user, headers, ownerId, ownerType);
		folders = BrainMailFolders.covering(user, headers, ownerId, ownerType, folders, new ArrayList<>(all.values()));
		List<Map<String, Object>> permitted = BrainMailFolders.keep(folders, new ArrayList<>(all.values()));
		if (permitted.stream().noneMatch(row -> messageId.equals(row.get("id")))) {
			throw new IllegalArgumentException("The selected email is in a folder Brain does not ingest");
		}
		Map<String, Object> me = headers.me(user);
		String address = BrainRulesGate.norm(BrainMailImport.first(me, "mail", "userPrincipalName"));
		if (address == null) {
			throw new IllegalStateException("The signed-in mailbox has no address");
		}
		List<String> aliases = headers.aliases(user);
		permitted.sort(Comparator.comparing(row -> String.valueOf(row.get("receivedDateTime"))));
		String key = CollaborationDbUtils.deterministicId(ownerId, ownerType, "email",
				BrainMailImport.messageId(selected));
		String threadId;
		synchronized (CollaborationDbUtils.ownerLock(BrainSync.INGEST_LOCK, ownerId, ownerType)) {
			List<BrainRulesGate.Rule> rules = BrainRulesGate.activeRules(ownerId, ownerType);
			List<Map<String, Object>> allowed = new ArrayList<>();
			for (Map<String, Object> header : permitted) {
				String from = BrainRulesGate.norm(BrainMailImport.address(header.get("from")));
				String person = from == null ? null : BrainRulesGate.findPerson(ownerId, ownerType, from);
				if (from == null || BrainRulesGate.neverRule(rules, from, person,
						CollaborationDbUtils.asString(header.get("parentFolderId"))) != null) {
					continue;
				}
				Map<String, Object> body = messages.fetch(user, "email",
						CollaborationDbUtils.asString(header.get("conversationId")), (String) header.get("id"));
				if (body == null) {
					throw new IllegalStateException("An email in this thread could not be read");
				}
				String currentFrom = BrainRulesGate.norm(BrainMailImport.address(body.get("from")));
				if (currentFrom != null && BrainRulesGate.neverRule(rules, currentFrom, person,
						CollaborationDbUtils.asString(header.get("parentFolderId"))) != null) {
					continue;
				}
				Map<String, Object> clean = BrainThreadMessages.clean(body, allowed.isEmpty(), rules, ownerId, ownerType);
				if (BrainRulesGate.keywordRule(rules, (String) clean.get("subject"), (String) clean.get("body")) == null) {
					allowed.add(header);
				}
			}
			if (allowed.stream().noneMatch(row -> messageId.equals(row.get("id")))) {
				throw new IllegalArgumentException("The selected email is not permitted by your ingestion rules");
			}
			BrainMailImport.Run run = new BrainMailImport.Run(ownerId, ownerType, false, true);
			run.ensureSelf(address, (String) me.get("displayName"), (String) me.get("userPrincipalName"), aliases);
			String[] imported = { null };
			CollaborationDbUtils.batch(conn -> {
				for (Map<String, Object> header : allowed) {
					run.importOne(header);
				}
				run.refreshThreads();
				imported[0] = CollaborationDbUtils.queryOne("SELECT THREAD_ID FROM BRAIN_MESSAGE WHERE OWNER_ID = ? "
						+ "AND OWNER_TYPE = ? AND MESSAGE_KEY = ?", rs -> rs.getString(1), ownerId, ownerType, key);
				if (imported[0] == null) {
					throw new IllegalArgumentException("The selected email is not permitted by your ingestion rules");
				}
				BrainThreadRuleOverrides.include(ownerId, ownerType, imported[0]);
				requireReadable(user, ownerId, ownerType, imported[0], messageId, messages);
			});
			threadId = imported[0];
		}
		BrainThreadClassifier.fileImportedThread(user, insight, threadId, messages);
		requireReadable(user, ownerId, ownerType, threadId, messageId, messages);
		return Map.of("threadId", threadId);
	}

	private static void requireReadable(User user, String ownerId, String ownerType, String threadId, String messageId,
			BrainMessageSource messages) {
		String cursor = null;
		Set<String> cursors = new HashSet<>();
		boolean selected = false;
		do {
			Map<String, Object> page = BrainThreadMessages.read(user, ownerId, ownerType, threadId, 100, messages,
					false, cursor);
			if (page.get("messages") instanceof List<?> rows) {
				for (Object item : rows) {
					if (item instanceof Map<?, ?> row && messageId.equals(row.get("id"))) {
						if (Boolean.TRUE.equals(row.get("excluded"))) {
							throw new IllegalArgumentException("The selected email is excluded by your rules");
						}
						selected = true;
					}
				}
			}
			if (((Number) page.get("unavailableCount")).intValue() > 0) {
				throw new IllegalStateException("An email in this thread could not be read");
			}
			cursor = Boolean.TRUE.equals(page.get("hasMore")) ? (String) page.get("nextCursor") : null;
			if (Boolean.TRUE.equals(page.get("hasMore")) && (cursor == null || !cursors.add(cursor))) {
				throw new IllegalStateException("The email thread history could not be continued");
			}
		} while (cursor != null);
		if (!selected) {
			throw new IllegalArgumentException("The selected email is not permitted by your ingestion rules");
		}
	}
}
