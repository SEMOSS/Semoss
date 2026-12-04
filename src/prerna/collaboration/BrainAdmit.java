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

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.User;
import prerna.io.connector.ConnectorGuards;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.io.connector.ms.MicrosoftTokenFiller;
import prerna.security.HttpHelperUtility;

/**
 * Targeted "admit on use" for live mode ({@code COLLAB_BRAIN=false}).
 *
 * <p>
 * Admits one single conversation into {@code BRAIN_THREAD}, {@code BRAIN_MESSAGE}
 * (headers only), {@code BRAIN_PERSON}, and {@code BRAIN_THREAD_PARTICIPANT} on
 * demand when the owner tracks a Work item, links a thread to a room, or saves
 * a step against a live conversation. Never instantiates {@code BrainMailImport.Run},
 * never scans the owner's Brain, and runs no classifier, topic matching, or
 * background WorkPipeline.
 * </p>
 */
public final class BrainAdmit {

	private static final Logger classLogger = LogManager.getLogger(BrainAdmit.class);

	private static final String SOURCE = "email";
	private static final String BASE = MicrosoftTokenFiller.MS_GRAPH_BASE_API + "/v1.0";
	private static final String HEADER_SELECT = "id,internetMessageId,conversationId,subject,from,toRecipients,"
			+ "ccRecipients,receivedDateTime,parentFolderId,sender,inferenceClassification,categories,flag,"
			+ "importance,hasAttachments,isDraft,bodyPreview";
	private static final int MAX_MESSAGES = 100;
	private static final int MAX_RECIPIENTS = 25;

	private BrainAdmit() {
	}

	/**
	 * Resolves either an already-admitted {@code THREAD_ID} or a raw Graph
	 * {@code conversationId} into an admitted {@code THREAD_ID}. In legacy mode
	 * ({@code COLLAB_BRAIN=true}), returns the input unchanged.
	 */
	public static String ensureThread(User user, String threadIdOrConversationId) {
		if (threadIdOrConversationId == null || threadIdOrConversationId.isBlank()) {
			return null;
		}
		String trimmed = threadIdOrConversationId.trim();
		if (CollaborationUtils.brainEnabled()) {
			return trimmed;
		}
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		if (CollaborationDbUtils.exists(
				"SELECT 1 FROM BRAIN_THREAD WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ?",
				owner.getValue0(), owner.getValue1(), trimmed)) {
			return trimmed;
		}
		return conversation(user, trimmed);
	}

	/**
	 * Admits one email conversation on demand into {@code BRAIN_THREAD},
	 * {@code BRAIN_MESSAGE} (headers only), {@code BRAIN_PERSON}, and
	 * {@code BRAIN_THREAD_PARTICIPANT}. Idempotent and uses targeted SQL lookups
	 * for only this conversation and its participants.
	 *
	 * @param user           the signed-in owner
	 * @param conversationId raw Graph {@code conversationId} (or prefixed with
	 *                       {@code conversation:} / {@code email:})
	 * @return the admitted {@code THREAD_ID}
	 */
	public static String conversation(User user, String conversationId) {
		if (user == null) {
			throw new IllegalArgumentException("User is required");
		}
		String cleanId = normalizeConversationId(conversationId);
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		String threadKey = SOURCE + ":" + cleanId;

		synchronized (CollaborationDbUtils.ownerLock("admit:" + threadKey, ownerId, ownerType)) {
			String existing = findExistingThreadId(ownerId, ownerType, threadKey);
			if (existing != null) {
				return existing;
			}

			List<Map<String, Object>> headers = fetchConversationHeaders(user, cleanId);
			if (headers.isEmpty()) {
				throw new IllegalArgumentException("Conversation not found");
			}

			LiveMailGate gate = LiveMailGate.forUser(user);
			List<Map<String, Object>> allowed = new ArrayList<>();
			for (Map<String, Object> header : headers) {
				if (BrainMailImport.address(header.get("from")) == null) {
					continue;
				}
				if (gate.allowsEmail(header)) {
					allowed.add(header);
				}
			}
			if (allowed.isEmpty()) {
				throw new IllegalArgumentException("Conversation not found or excluded by rules");
			}

			String threadId = "th-" + CollaborationDbUtils.deterministicId(ownerId, ownerType, "thread", threadKey);
			Timestamp now = CollaborationDbUtils.now();
			Timestamp lastAt = now;
			String subject = null;
			for (Map<String, Object> header : allowed) {
				if (subject == null) {
					subject = CollaborationDbUtils.asString(header.get("subject"));
				}
				Timestamp received = CollaborationDbUtils.toTimestamp(header.get("receivedDateTime"),
						"receivedDateTime");
				if (received != null && (lastAt == now || received.after(lastAt))) {
					lastAt = received;
				}
			}
			String finalSubject = BrainMailImport.cleanSubject(subject);
			Timestamp finalLastAt = lastAt;

			Set<String> selfAddresses = resolveSelfAddresses(user, ownerId, ownerType);
			Map<String, String> personCache = new HashMap<>();

			CollaborationDbUtils.inTransaction(conn -> {
				String selfId = ensureSelfPerson(conn, ownerId, ownerType, user, selfAddresses, personCache, now);
				if (!exists(conn,
						"SELECT 1 FROM BRAIN_THREAD WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ?",
						ownerId, ownerType, threadId)) {
					CollaborationDbUtils.update(conn,
							"INSERT INTO BRAIN_THREAD (OWNER_ID, OWNER_TYPE, THREAD_ID, THREAD_KEY, SOURCE, "
									+ "SUBJECT, MUTED, AUTOMATED, MESSAGE_COUNT, LAST_MESSAGE_AT, CREATED_AT) "
									+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
							ownerId, ownerType, threadId, threadKey, SOURCE, finalSubject, false, false,
							allowed.size(), finalLastAt, now);
				}

				for (Map<String, Object> header : allowed) {
					admitMessage(conn, ownerId, ownerType, threadId, header, gate, selfAddresses, selfId, personCache,
							now);
				}
				refreshThreadCounts(conn, ownerId, ownerType, threadId);
			});

			classLogger.debug("Admitted single conversation {} as thread {} ({} messages)", cleanId, threadId,
					allowed.size());
			return threadId;
		}
	}

	/**
	 * Resolves a raw {@code conversationId} to its deterministic {@code THREAD_ID}
	 * without hitting Graph or creating rows, returning {@code null} if not admitted.
	 */
	static String findAdmittedThreadId(String ownerId, String ownerType, String threadIdOrConversationId) {
		if (threadIdOrConversationId == null || threadIdOrConversationId.isBlank()) {
			return null;
		}
		String trimmed = threadIdOrConversationId.trim();
		if (CollaborationDbUtils.exists(
				"SELECT 1 FROM BRAIN_THREAD WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ?",
				ownerId, ownerType, trimmed)) {
			return trimmed;
		}
		String clean = stripPrefix(trimmed);
		return findExistingThreadId(ownerId, ownerType, SOURCE + ":" + clean);
	}

	private static String findExistingThreadId(String ownerId, String ownerType, String threadKey) {
		String id = CollaborationDbUtils.queryOne(
				"SELECT THREAD_ID FROM BRAIN_THREAD WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_KEY = ?",
				rs -> rs.getString(1), ownerId, ownerType, threadKey);
		if (id != null) {
			return id;
		}
		return CollaborationDbUtils.queryOne(
				"SELECT THREAD_ID FROM BRAIN_THREAD_ALIAS WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_KEY = ?",
				rs -> rs.getString(1), ownerId, ownerType, threadKey);
	}

	private static void admitMessage(Connection conn, String ownerId, String ownerType, String threadId,
			Map<String, Object> header, LiveMailGate gate, Set<String> selfAddresses, String selfId,
			Map<String, String> personCache, Timestamp now) throws SQLException {
		String from = BrainMailImport.address(header.get("from"));
		String messageId = BrainMailImport.messageId(header);
		if (from == null || messageId == null) {
			return;
		}
		String messageKey = CollaborationDbUtils.deterministicId(ownerId, ownerType, SOURCE, messageId);
		if (exists(conn,
				"SELECT 1 FROM BRAIN_MESSAGE WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND MESSAGE_KEY = ?",
				ownerId, ownerType, messageKey)) {
			return;
		}

		Timestamp at = CollaborationDbUtils.toTimestamp(header.get("receivedDateTime"), "receivedDateTime");
		if (at == null) {
			at = now;
		}

		Map<String, String> names = new HashMap<>();
		Map<String, Set<String>> roles = roles(header, names);
		boolean fromMe = selfAddresses.contains(from);
		boolean broadcast = roles.size() > MAX_RECIPIENTS;
		boolean toMe = toMe(roles, selfAddresses);
		String senderId = null;

		for (Map.Entry<String, Set<String>> entry : roles.entrySet()) {
			String address = entry.getKey();
			boolean isSender = address.equals(from);
			boolean self = selfAddresses.contains(address);
			if (!isSender && gate.keepsOutSenderOrFolder(address, null, SOURCE)) {
				continue;
			}
			if (broadcast && !isSender && !self && lookupPerson(conn, ownerId, ownerType, address, personCache) == null) {
				continue;
			}
			String personId = self && selfId != null ? selfId
					: ensurePerson(conn, ownerId, ownerType, address, names.get(address), personCache, now);
			if (isSender) {
				senderId = personId;
			}
			upsertParticipant(conn, ownerId, ownerType, threadId, personId, entry.getValue(), at);
		}

		boolean bulk = "other".equals(header.get("inferenceClassification"))
				|| BrainMailImport.sentByService(BrainMailImport.address(header.get("sender")), from)
				|| broadcast;

		CollaborationDbUtils.update(conn,
				"INSERT INTO BRAIN_MESSAGE (OWNER_ID, OWNER_TYPE, MESSAGE_KEY, THREAD_ID, GRAPH_ID, SENDER_PERSON_ID, "
						+ "FOLDER, RECEIVED_AT, DECISION, TO_ME, BULK, MEETING, CATEGORIES_JSON, FLAGGED, IMPORTANCE, "
						+ "ATTACHMENTS) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
				ownerId, ownerType, messageKey, threadId, CollaborationDbUtils.asString(header.get("id")), senderId,
				CollaborationDbUtils.asString(header.get("parentFolderId")), at, BrainRulesGate.INGESTED,
				fromMe ? null : toMe, bulk, BrainMailImport.meeting(header), BrainMailFolders.categories(header),
				BrainMailFolders.flagged(header), BrainMailFolders.importance(header),
				BrainMailFolders.attachments(header));
	}

	private static void refreshThreadCounts(Connection conn, String ownerId, String ownerType, String threadId)
			throws SQLException {
		Object[] agg = queryOne(conn,
				"SELECT COUNT(*) AS N, MAX(RECEIVED_AT) AS LAST FROM BRAIN_MESSAGE "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ?",
				rs -> new Object[] { rs.getInt("N"), rs.getTimestamp("LAST") }, ownerId, ownerType, threadId);
		if (agg != null) {
			CollaborationDbUtils.update(conn,
					"UPDATE BRAIN_THREAD SET MESSAGE_COUNT = ?, LAST_MESSAGE_AT = COALESCE(?, LAST_MESSAGE_AT) "
							+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ?",
					agg[0], agg[1], ownerId, ownerType, threadId);
		}
	}

	private static Set<String> resolveSelfAddresses(User user, String ownerId, String ownerType) {
		Set<String> self = new HashSet<>();
		String email = BrainRulesGate.norm(MicrosoftLoginUtils.getMicrosoftEmail(user));
		if (email != null) {
			self.add(email);
		}
		List<String> existing = CollaborationDbUtils.query(
				"SELECT a.VALUE_NORM FROM BRAIN_PERSON_ADDRESS a JOIN BRAIN_PERSON p "
						+ "ON p.OWNER_ID = a.OWNER_ID AND p.OWNER_TYPE = a.OWNER_TYPE AND p.PERSON_ID = a.PERSON_ID "
						+ "WHERE p.OWNER_ID = ? AND p.OWNER_TYPE = ? AND p.RELATIONSHIP = ?",
				rs -> rs.getString(1), ownerId, ownerType, "self");
		for (String addr : existing) {
			String norm = BrainRulesGate.norm(addr);
			if (norm != null) {
				self.add(norm);
			}
		}
		return self;
	}

	private static String ensureSelfPerson(Connection conn, String ownerId, String ownerType, User user,
			Set<String> selfAddresses, Map<String, String> personCache, Timestamp now) throws SQLException {
		String existing = queryOne(conn,
				"SELECT PERSON_ID FROM BRAIN_PERSON WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND RELATIONSHIP = ?",
				rs -> rs.getString(1), ownerId, ownerType, "self");
		if (existing != null) {
			for (String addr : selfAddresses) {
				personCache.put(addr, existing);
			}
			return existing;
		}
		String primary = selfAddresses.stream().findFirst().orElse(null);
		if (primary == null) {
			return null;
		}
		String personId = ensurePerson(conn, ownerId, ownerType, primary, null, personCache, now);
		CollaborationDbUtils.update(conn,
				"UPDATE BRAIN_PERSON SET RELATIONSHIP = ?, RELATIONSHIP_STATE = ? "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND PERSON_ID = ?",
				"self", "confirmed", ownerId, ownerType, personId);
		for (String addr : selfAddresses) {
			if (!exists(conn,
					"SELECT 1 FROM BRAIN_PERSON_ADDRESS WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND PERSON_ID = ? AND VALUE_NORM = ?",
					ownerId, ownerType, personId, addr)) {
				CollaborationDbUtils.update(conn,
						"INSERT INTO BRAIN_PERSON_ADDRESS (OWNER_ID, OWNER_TYPE, PERSON_ID, KIND, VALUE_NORM, CREATED_AT) "
								+ "VALUES (?, ?, ?, ?, ?, ?)",
						ownerId, ownerType, personId, "email", addr, now);
			}
			personCache.put(addr, personId);
		}
		return personId;
	}

	private static String lookupPerson(Connection conn, String ownerId, String ownerType, String address,
			Map<String, String> personCache) throws SQLException {
		if (personCache.containsKey(address)) {
			return personCache.get(address);
		}
		String id = queryOne(conn,
				"SELECT PERSON_ID FROM BRAIN_PERSON_ADDRESS WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND VALUE_NORM = ?",
				rs -> rs.getString(1), ownerId, ownerType, address);
		if (id == null) {
			id = queryOne(conn,
					"SELECT PERSON_ID FROM BRAIN_PERSON WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND EMAIL_NORM = ?",
					rs -> rs.getString(1), ownerId, ownerType, address);
		}
		if (id != null) {
			personCache.put(address, id);
		}
		return id;
	}

	private static String ensurePerson(Connection conn, String ownerId, String ownerType, String address, String name,
			Map<String, String> personCache, Timestamp now) throws SQLException {
		String existing = lookupPerson(conn, ownerId, ownerType, address, personCache);
		if (existing != null) {
			return existing;
		}
		String id = "p-" + CollaborationDbUtils.deterministicId(ownerId, ownerType, "person", address);
		String displayName = BrainMailImport.displayName(name == null || name.isBlank() ? address : name.trim());
		CollaborationDbUtils.update(conn,
				"INSERT INTO BRAIN_PERSON (OWNER_ID, OWNER_TYPE, PERSON_ID, EMAIL_NORM, "
						+ "DISPLAY_NAME, IS_VIP, NEVER_INGEST, STRENGTH, CREATED_AT, UPDATED_AT) "
						+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
				ownerId, ownerType, id, address, displayName, false, false, 0, now, now);
		CollaborationDbUtils.update(conn,
				"INSERT INTO BRAIN_PERSON_ADDRESS (OWNER_ID, OWNER_TYPE, PERSON_ID, KIND, VALUE_NORM, CREATED_AT) "
						+ "VALUES (?, ?, ?, ?, ?, ?)",
				ownerId, ownerType, id, "email", address, now);
		personCache.put(address, id);
		return id;
	}

	private static void upsertParticipant(Connection conn, String ownerId, String ownerType, String threadId,
			String personId, Set<String> newRoles, Timestamp at) throws SQLException {
		String existingRolesJson = queryOne(conn,
				"SELECT ROLES_JSON FROM BRAIN_THREAD_PARTICIPANT "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ? AND PERSON_ID = ?",
				rs -> CollaborationDbUtils.getString(rs, "ROLES_JSON"), ownerId, ownerType, threadId, personId);
		if (existingRolesJson == null && !exists(conn,
				"SELECT 1 FROM BRAIN_THREAD_PARTICIPANT "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ? AND PERSON_ID = ?",
				ownerId, ownerType, threadId, personId)) {
			CollaborationDbUtils.update(conn,
					"INSERT INTO BRAIN_THREAD_PARTICIPANT (OWNER_ID, OWNER_TYPE, THREAD_ID, "
							+ "PERSON_ID, ROLES_JSON, INCLUDED, HIDDEN_COUNT, FIRST_SEEN_AT, LAST_SEEN_AT) "
							+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
					ownerId, ownerType, threadId, personId, CollaborationDbUtils.toJson(new ArrayList<>(newRoles)),
					true, 0, at, at);
			return;
		}
		Set<String> merged = new LinkedHashSet<>();
		List<Object> prior = CollaborationDbUtils.parseList(existingRolesJson);
		if (prior != null) {
			prior.forEach(r -> merged.add(String.valueOf(r)));
		}
		merged.addAll(newRoles);
		CollaborationDbUtils.update(conn,
				"UPDATE BRAIN_THREAD_PARTICIPANT SET ROLES_JSON = ?, LAST_SEEN_AT = ? "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ? AND PERSON_ID = ?",
				CollaborationDbUtils.toJson(new ArrayList<>(merged)), at, ownerId, ownerType, threadId, personId);
	}

	@SuppressWarnings("unchecked")
	private static List<Map<String, Object>> fetchConversationHeaders(User user, String conversationId) {
		if (BrainMessageSource.fixturePath() != null) {
			try {
				List<Map<String, Object>> msgs = BrainMessageSource.current().conversationMessages(user,
						List.of(conversationId), MAX_MESSAGES, new AtomicInteger());
				return msgs == null ? List.of() : msgs;
			} catch (Exception e) {
				throw new IllegalStateException("Could not read conversation: " + e.getMessage(), e);
			}
		}
		String token;
		try {
			token = MicrosoftLoginUtils.getValidAccessToken(user);
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalStateException("Could not sign in to Microsoft: " + e.getMessage(), e);
		}
		String filter = "conversationId eq '" + conversationId.replace("'", "''") + "'";
		String url = BASE + "/me/messages?$filter=" + encode(filter) + "&$top=" + MAX_MESSAGES + "&$select="
				+ HEADER_SELECT;
		List<Map<String, Object>> out = new ArrayList<>();
		try {
			while (url != null && out.size() < MAX_MESSAGES) {
				Map<String, Object> page = CollaborationDbUtils.parseMap(HttpHelperUtility.getRequest(
						ConnectorGuards.requireUnder(url, MicrosoftTokenFiller.MS_GRAPH_BASE_API),
						MicrosoftLoginUtils.getBearerHeader(token), null, null, null,
						BrainGraphHeaderSource.TIMEOUT));
				if (page.get("value") instanceof List<?> values) {
					for (Object v : values) {
						if (out.size() < MAX_MESSAGES && v instanceof Map<?, ?> m) {
							out.add((Map<String, Object>) m);
						}
					}
				}
				url = page.get("@odata.nextLink") instanceof String next ? next : null;
			}
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalStateException("Could not read conversation from Microsoft 365: " + e.getMessage(), e);
		}
		return out;
	}

	private static String normalizeConversationId(String conversationId) {
		String clean = stripPrefix(conversationId);
		if (clean == null || clean.isBlank()) {
			throw new IllegalArgumentException("A conversationId is required");
		}
		return clean;
	}

	private static String stripPrefix(String id) {
		if (id == null) {
			return null;
		}
		String s = id.trim();
		if (s.startsWith("conversation:")) {
			s = s.substring("conversation:".length()).trim();
		} else if (s.startsWith("email:")) {
			s = s.substring("email:".length()).trim();
		}
		return s;
	}

	private static Map<String, Set<String>> roles(Map<String, Object> header, Map<String, String> names) {
		Map<String, Set<String>> roles = new LinkedHashMap<>();
		addRole(roles, names, header.get("from"), "from");
		for (String field : List.of("toRecipients", "ccRecipients")) {
			if (header.get(field) instanceof List<?> list) {
				for (Object r : list) {
					addRole(roles, names, r, field.startsWith("to") ? "to" : "cc");
				}
			}
		}
		return roles;
	}

	@SuppressWarnings("unchecked")
	private static void addRole(Map<String, Set<String>> roles, Map<String, String> names, Object recipient,
			String role) {
		String address = BrainMailImport.address(recipient);
		if (address == null) {
			return;
		}
		roles.computeIfAbsent(address, k -> new LinkedHashSet<>()).add(role);
		if (recipient instanceof Map<?, ?> r && r.get("emailAddress") instanceof Map<?, ?> e) {
			names.putIfAbsent(address, (String) ((Map<String, Object>) e).get("name"));
		}
	}

	private static boolean toMe(Map<String, Set<String>> roles, Set<String> selfAddresses) {
		for (Map.Entry<String, Set<String>> entry : roles.entrySet()) {
			if ((entry.getValue().contains("to") || entry.getValue().contains("cc"))
					&& selfAddresses.contains(entry.getKey())) {
				return true;
			}
		}
		return false;
	}

	private static String encode(String value) {
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}

	private static <T> T queryOne(Connection conn, String sql, CollaborationDbUtils.RowMapper<T> mapper,
			Object... params) throws SQLException {
		List<T> rows = CollaborationDbUtils.query(conn, sql, mapper, params);
		return rows.isEmpty() ? null : rows.get(0);
	}

	private static boolean exists(Connection conn, String sql, Object... params) throws SQLException {
		return !CollaborationDbUtils.query(conn, sql, rs -> Boolean.TRUE, params).isEmpty();
	}
}
