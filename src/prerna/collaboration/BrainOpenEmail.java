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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import prerna.auth.User;
import prerna.om.Insight;

/** Imports an explicitly opened Outlook conversation, then files its permitted threads. */
public final class BrainOpenEmail {

	private static final int MAX_MESSAGES = 100;

	private BrainOpenEmail() {
	}

	public static Map<String, Object> open(User user, Insight insight, String emailId) throws Exception {
		return open(user, insight, emailId, BrainMailHeaderSource.current(), BrainMessageSource.current());
	}

	static Map<String, Object> open(User user, Insight insight, String emailId, BrainMailHeaderSource headers,
			BrainMessageSource messages) throws Exception {
		if (emailId == null || emailId.isBlank()) {
			throw new IllegalArgumentException("Select an email to ingest.");
		}
		var owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		if (!BrainSync.canIngest(ownerId, ownerType)) {
			throw new IllegalStateException(
					"Email was opened but not ingested. Enable mail and wait for the onboarding import to finish.");
		}
		Map<String, Object> selected = headers.message(user, emailId);
		if (selected == null || !emailId.equals(selected.get("id"))) {
			throw new IllegalArgumentException("The selected email is no longer available.");
		}
		Map<String, Map<String, Object>> conversation = new LinkedHashMap<>();
		conversation.put(emailId, selected);
		String conversationId = CollaborationDbUtils.asString(selected.get("conversationId"));
		if (conversationId != null) {
			AtomicInteger unread = new AtomicInteger();
			List<Map<String, Object>> listed = messages.conversationMessages(user, List.of(conversationId),
					MAX_MESSAGES + 1, unread);
			if (listed == null || unread.get() > 0) {
				throw new IllegalStateException("The email thread could not be read for ingestion. Try opening it again.");
			}
			if (listed.size() > MAX_MESSAGES) {
				throw new IllegalArgumentException("This thread has over " + MAX_MESSAGES
						+ " emails. Use mail sync to ingest it.");
			}
			for (Map<String, Object> message : listed) {
				if (!conversationId.equals(message.get("conversationId"))
						|| !(message.get("id") instanceof String id)) {
					throw new IllegalStateException("The mailbox returned an invalid email thread.");
				}
				if (!conversation.containsKey(id)) {
					// Conversation listings omit internet headers and recipient metadata needed by the import.
					Map<String, Object> header = headers.message(user, id);
					if (header == null || !id.equals(header.get("id"))
							|| !conversationId.equals(header.get("conversationId"))) {
						throw new IllegalStateException(
								"An email in this thread is no longer available. Try opening it again.");
					}
					conversation.put(id, header);
				}
			}
		}
		Set<String> touched = BrainSync.importHeaders(user, ownerId, ownerType, headers,
				new ArrayList<>(conversation.values()));
		String key = CollaborationDbUtils.deterministicId(ownerId, ownerType, "email",
				BrainMailImport.messageId(selected));
		String[] row = CollaborationDbUtils.queryOne("SELECT THREAD_ID, DECISION FROM BRAIN_MESSAGE "
				+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND MESSAGE_KEY = ?",
				rs -> new String[] { rs.getString(1), rs.getString(2) }, ownerId, ownerType, key);
		if (row == null || row[0] == null || !BrainRulesGate.INGESTED.equals(row[1])) {
			throw new IllegalArgumentException("Email was opened but not ingested: "
					+ (row == null ? "its folder or source is not enabled" : "ingestion rules marked it " + row[1]) + ".");
		}
		Set<String> toClassify = new LinkedHashSet<>(touched);
		// Also retry an already imported but unfiled email against topics created since its last sync.
		if (!CollaborationDbUtils.exists("SELECT 1 FROM BRAIN_THREAD_TOPIC WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
				+ "AND THREAD_ID = ? AND SOURCE <> ?", ownerId, ownerType, row[0], "suggested")) {
			toClassify.add(row[0]);
		}
		if (!toClassify.isEmpty()) {
			Map<String, Object> classified = BrainThreadClassifier.classify(user, insight,
					new ArrayList<>(toClassify), false);
			if (!(classified.get("errors") instanceof Number errors)) {
				throw new IllegalStateException("Email was ingested, but topic classification returned no result.");
			}
			if (errors.intValue() > 0) {
				throw new IllegalStateException("Email was ingested, but topic classification failed: "
						+ classified.get("errorReason"));
			}
		}
		return Map.of("emailId", emailId, "threadId", row[0], "classified", !toClassify.isEmpty());
	}
}
