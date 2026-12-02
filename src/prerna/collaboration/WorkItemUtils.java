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

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import org.javatuples.Pair;

import prerna.auth.User;

// Work items (WORK_ITEM), their change history (WORK_ITEM_HISTORY), and the queue views.
public final class WorkItemUtils {

	public static final Set<String> ASK_TYPES = Set.of("reply", "approve", "attend", "review", "waiting_on", "errand",
			"fyi");
	public static final Set<String> STATUSES = Set.of("open", "waiting", "done", "dismissed", "snoozed");
	public static final Set<String> PRIORITIES = Set.of("P0", "P1", "P2", "P3");
	public static final Set<String> CHANNELS = Set.of("email", "teams", "calendar", "room", "task");
	// the owner's "this never needed me", kept apart from done as a correction for the classifier
	public static final String NO_RESPONSE_NEEDED = "no_response_needed";
	public static final Set<String> CLOSED_REASONS = Set.of("replied", "responded", "deleted", "by_owner", "by_agent",
			"expired", "kept_out", "automated", NO_RESPONSE_NEEDED);

	// DEDUPE_KEY prefix of an item raised by a machine notice that needs the owner (a ticket assigned to them, an
	// approval waiting on them). Its thread is automated like any machine mail, so the item is kept where
	// automated threads' items are hidden or dismissed
	public static final String NOTICE_KEY = "notice:";

	public static final String YOU = BrainProfileUtils.YOU;
	public static final String BRAIN = "brain";
	public static final String ASSISTANT = "assistant";
	public static final Set<String> ACTORS = Set.of(YOU, BRAIN, ASSISTANT);

	public static final String OPEN = "open";
	public static final String WAITING = "waiting";
	public static final String SNOOZED = "snoozed";
	public static final String DONE = "done";
	public static final String DISMISSED = "dismissed";

	public static final String SORT_PRIORITY = "priority";
	public static final String SORT_RECEIVED = "received";
	public static final String SORT_CLOSED = "closed";

	private static final String LOCK = "work";
	// history FIELD of the row written when an item is created
	private static final String CREATED = "created";

	// field -> column for everything an update can change, in history order
	private static final Map<String, String> COLUMNS = new LinkedHashMap<>();
	static {
		COLUMNS.put("status", "STATUS");
		COLUMNS.put("snoozeUntil", "SNOOZE_UNTIL");
		COLUMNS.put("closedReason", "CLOSED_REASON");
		COLUMNS.put("closedAt", "CLOSED_AT");
		COLUMNS.put("priority", "PRIORITY");
		COLUMNS.put("title", "TITLE");
		COLUMNS.put("dueAt", "DUE_AT");
		COLUMNS.put("assignee", "ASSIGNEE_PERSON_ID");
		COLUMNS.put("linkTopicId", "LINK_TOPIC_ID");
		COLUMNS.put("roomId", "ROOM_ID");
		COLUMNS.put("suggested", "SUGGESTED");
	}
	private static final Set<String> TIME_FIELDS = Set.of("snoozeUntil", "closedAt", "dueAt");
	private static final String BOOLEAN_FIELD = "suggested";
	// closedAt follows status, so callers do not set it
	public static final Set<String> EDITABLE = Set.of("status", "snoozeUntil", "closedReason", "priority", "title",
			"dueAt", "assignee", "linkTopicId", "roomId", "suggested");

	public static final Set<String> FILTER_KEYS = Set.of("statuses", "askTypes", "notAskTypes", "channel", "topicId",
			"threadId", "suggested", "assigned", "closedSince", "sort", "waitingOnOthers", "hideMuted");

	public static final Set<String> VIEWS = Set.of("needs_me", "waiting", "suggested", "done_today", "all");

	private static final String ITEM_COLUMNS = "w.ITEM_ID, w.THREAD_ID, w.SOURCE, w.ACTOR_TYPE, w.ACTOR_ID, "
			+ "w.ACTOR_NAME, w.TITLE, w.ASK_TYPE, w.ORIGIN, w.PRIORITY, w.SCORE, w.REASONS_JSON, w.DUE_AT, "
			+ "w.RECEIVED_AT, w.STATUS, w.CLOSED_REASON, w.CLOSED_AT, w.SNOOZE_UNTIL, w.ROOM_ID, "
			+ "w.ASSIGNEE_PERSON_ID, w.LINK_TOPIC_ID, w.SUGGESTED";

	private WorkItemUtils() {

	}

	// ---- read ----

	// filter keys (all optional): statuses, askTypes, notAskTypes (lists), channel,
	// topicId (thread link or
	// linked topic), threadId, suggested, assigned (true: someone else's),
	// closedSince (ISO), sort
	// (priority | received | closed). Snoozed items whose time has come reopen
	// first.
	public static Map<String, Object> listItems(User user, Map<String, Object> filter, int limit, int offset) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		wakeSnoozed(ownerId, ownerType);

		List<Object> params = new ArrayList<>();
		String where = where(ownerId, ownerType, filter == null ? Map.of() : filter, params);
		String sort = filter == null ? null : CollaborationDbUtils.asString(filter.get("sort"));
		String order;
		if (sort == null || SORT_PRIORITY.equals(sort)) {
			order = " ORDER BY COALESCE(w.PRIORITY, 'P9'), COALESCE(w.SCORE, -1) DESC, w.RECEIVED_AT DESC, w.ITEM_ID";
		} else if (SORT_RECEIVED.equals(sort)) {
			order = " ORDER BY w.RECEIVED_AT DESC, w.ITEM_ID";
		} else if (SORT_CLOSED.equals(sort)) {
			order = " ORDER BY w.CLOSED_AT DESC, w.ITEM_ID";
		} else {
			throw new IllegalArgumentException("Work item sort must be priority, received, or closed");
		}

		List<Map<String, Object>> items = CollaborationDbUtils.query(CollaborationDbUtils
				.page("SELECT " + ITEM_COLUMNS + " FROM WORK_ITEM w" + where + order, limit, offset),
				WorkItemUtils::mapItem, params.toArray());
		addTopicIds(ownerId, ownerType, items);

		Map<String, Object> page = new LinkedHashMap<>();
		page.put("items", items);
		page.put("total", CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_ITEM w" + where, params.toArray()));
		return page;
	}

	// WorkListItems: one queue view (all = every item, for a client that filters
	// itself), plus the collapsed
	// FYI count and the automated threads left out of the queue
	public static Map<String, Object> listView(User user, String view, String topicId, String channel, String sort,
			int limit, int offset) {
		String v = view == null ? "needs_me" : check(VIEWS, view, "view");
		Map<String, Object> filter = new LinkedHashMap<>();
		if (!"all".equals(v)) {
			filter.put("hideMuted", true);
		}
		switch (v) {
		case "needs_me" -> {
			filter.put("statuses", List.of(OPEN));
			filter.put("notAskTypes", List.of("fyi", "waiting_on"));
			filter.put("suggested", false);
			filter.put("assigned", false);
		}
		case "waiting" -> filter.put("waitingOnOthers", true);
		case "suggested" -> {
			filter.put("statuses", List.of(OPEN));
			filter.put("suggested", true);
		}
		case "done_today" -> {
			filter.put("statuses", List.of(DONE));
			filter.put("closedSince", startOfToday(user));
			filter.put("sort", SORT_CLOSED);
		}
		default -> {
		}
		}
		if (topicId != null) {
			filter.put("topicId", topicId);
		}
		if (channel != null) {
			filter.put("channel", channel);
		}
		if (sort != null) {
			filter.put("sort", sort);
		}
		Map<String, Object> page = listItems(user, filter, limit, offset);

		Map<String, Object> fyi = new LinkedHashMap<>();
		fyi.put("statuses", List.of(OPEN));
		fyi.put("askTypes", List.of("fyi"));
		fyi.put("hideMuted", true);
		page.put("fyiCount", countItems(user, fyi));
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		page.put("automatedSkippedCount",
				CollaborationDbUtils.count(
						"SELECT COUNT(*) FROM BRAIN_THREAD "
								+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND AUTOMATED = ?",
						owner.getValue0(), owner.getValue1(), true));
		return page;
	}

	// midnight in the owner's timezone (UTC when unset), as ISO
	private static String startOfToday(User user) {
		Object tz = BrainProfileUtils.getProfile(user).get("timezone");
		ZoneId zone = ZoneOffset.UTC;
		try {
			if (tz != null) {
				zone = ZoneId.of(String.valueOf(tz));
			}
		} catch (DateTimeException e) {
			zone = ZoneOffset.UTC;
		}
		LocalDateTime midnight = LocalDate.now(zone).atStartOfDay(zone).withZoneSameInstant(ZoneOffset.UTC)
				.toLocalDateTime();
		return CollaborationDbUtils.toIso(Timestamp.valueOf(midnight));
	}

	// same filter as listItems, count only (e.g. the collapsed FYI row)
	public static int countItems(User user, Map<String, Object> filter) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		List<Object> params = new ArrayList<>();
		String where = where(owner.getValue0(), owner.getValue1(), filter == null ? Map.of() : filter, params);
		return CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_ITEM w" + where, params.toArray());
	}

	// ---- create ----

	// ingest: one item per dedupeKey, so a retried delivery returns the first item;
	// a muted thread gets none.
	// required: threadId, channel, title, askType, receivedAt, dedupeKey. optional:
	// sourceRef, actorType,
	// actorId, actorName, priority, score, reasons, dueAt, linkTopicId,
	// classifierVersion, status (open or
	// waiting), origin (brain or assistant), suggested (brain unsure; the owner
	// confirms), reason
	public static Map<String, Object> createFromIngest(String ownerId, String ownerType, Map<String, Object> item) {
		String dedupeKey = required(item, "dedupeKey");
		String threadId = required(item, "threadId");
		String channel = check(CHANNELS, required(item, "channel"), "channel");
		String title = title(required(item, "title"));
		String askType = check(ASK_TYPES, required(item, "askType"), "askType");
		Timestamp receivedAt = CollaborationDbUtils.toTimestamp(required(item, "receivedAt"), "receivedAt");
		String status = CollaborationDbUtils.asString(item.getOrDefault("status", OPEN));
		if (!OPEN.equals(status) && !WAITING.equals(status)) {
			throw new IllegalArgumentException("A new work item is open or waiting");
		}
		String origin = CollaborationDbUtils.asString(item.getOrDefault("origin", BRAIN));
		if (!BRAIN.equals(origin) && !ASSISTANT.equals(origin)) {
			throw new IllegalArgumentException("Ingest items come from brain or assistant");
		}
		String priority = optional(PRIORITIES, item.get("priority"), "priority");
		Integer score = item.get("score") == null ? null : CollaborationDbUtils.toInt(item.get("score"), "score");
		String actorType = CollaborationDbUtils.asString(item.get("actorType"));
		String actorId = CollaborationDbUtils.asString(item.get("actorId"));
		String linkTopicId = CollaborationDbUtils.asString(item.get("linkTopicId"));

		synchronized (CollaborationDbUtils.ownerLock(LOCK, ownerId, ownerType)) {
			Map<String, Object> result = new LinkedHashMap<>();
			String existing = CollaborationDbUtils.queryOne(
					"SELECT ITEM_ID FROM WORK_ITEM WHERE OWNER_ID = ? " + "AND OWNER_TYPE = ? AND DEDUPE_KEY = ?",
					rs -> rs.getString(1), ownerId, ownerType, dedupeKey);
			if (existing != null) {
				result.put("created", false);
				result.put("item", getItem(ownerId, ownerType, existing));
				return result;
			}
			Boolean muted = CollaborationDbUtils.queryOne(
					"SELECT MUTED FROM BRAIN_THREAD WHERE OWNER_ID = ? " + "AND OWNER_TYPE = ? AND THREAD_ID = ?",
					rs -> CollaborationDbUtils.getBoolean(rs, "MUTED"), ownerId, ownerType, threadId);
			if (muted == null) {
				throw new IllegalArgumentException("Thread not found");
			}
			if (muted) {
				result.put("created", false);
				result.put("skipped", BrainRulesGate.MUTED);
				return result;
			}
			if ("person".equals(actorType)) {
				BrainPeopleUtils.requirePerson(ownerId, ownerType, actorId);
			}
			if (linkTopicId != null) {
				BrainTopicUtils.requireTopic(ownerId, ownerType, linkTopicId);
			}

			String itemId = CollaborationDbUtils.deterministicId(ownerId, ownerType, "work_item", dedupeKey);
			insert(ownerId, ownerType, itemId, threadId, channel, CollaborationDbUtils.asString(item.get("sourceRef")),
					actorType, actorId, CollaborationDbUtils.asString(item.get("actorName")), title, askType, origin,
					priority, score, reasons(item.get("reasons")),
					CollaborationDbUtils.toTimestamp(item.get("dueAt"), "dueAt"), receivedAt, status, null, linkTopicId,
					CollaborationDbUtils.asString(item.get("classifierVersion")), dedupeKey,
					ASSISTANT.equals(origin) || Boolean.TRUE.equals(item.get("suggested")), origin,
					CollaborationDbUtils.asString(item.getOrDefault("reason", "ingest")));
			result.put("created", true);
			result.put("item", getItem(ownerId, ownerType, itemId));
			return result;
		}
	}

	// WorkCreateItem: the owner's own item (priority P2), or an assistant
	// suggestion that stays suggested until
	// the owner accepts it (suggested=false)
	public static Map<String, Object> createItem(User user, String threadId, String title, String askType,
			String assignee, String dueAt, boolean byAssistant) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		if (!CollaborationUtils.brainEnabled() && threadId != null && !threadId.isBlank()) {
			threadId = BrainAdmit.ensureThread(user, threadId);
		}
		BrainThreadUtils.requireThread(ownerId, ownerType, threadId);
		BrainPeopleUtils.requirePerson(ownerId, ownerType, assignee);
		check(ASK_TYPES, askType, "askType");
		String origin = byAssistant ? ASSISTANT : YOU;
		String itemId = UUID.randomUUID().toString();
		Timestamp now = CollaborationDbUtils.now();
		synchronized (CollaborationDbUtils.ownerLock(LOCK, ownerId, ownerType)) {
			insert(ownerId, ownerType, itemId, threadId, "task", null, byAssistant ? ASSISTANT : YOU,
					byAssistant ? ASSISTANT : null, null, title(title), askType, origin, "P2", null,
					byAssistant ? List.of("Suggested by assistant") : List.of(),
					CollaborationDbUtils.toTimestamp(dueAt, "dueAt"), now, OPEN, assignee, null, null, null,
					byAssistant, origin, null);
		}
		return getItem(ownerId, ownerType, itemId);
	}

	// ---- update ----

	// WorkUpdateItem from the owner
	public static Map<String, Object> updateItem(User user, String itemId, Map<String, Object> changes, String reason) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		return updateItem(owner.getValue0(), owner.getValue1(), itemId, changes, YOU, reason);
	}

	// changes: any of EDITABLE. snoozeUntil alone means snoozed; leaving snoozed
	// clears it; done or dismissed
	// sets closedAt and closedReason (by_owner or by_agent unless given); reopening
	// clears both.
	// Returns the item with its changeId; no change writes no history.
	public static Map<String, Object> updateItem(String ownerId, String ownerType, String itemId,
			Map<String, Object> changes, String actor, String reason) {
		check(ACTORS, actor, "actor");
		if (changes == null || changes.isEmpty()) {
			throw new IllegalArgumentException("Nothing to update");
		}
		for (String key : changes.keySet()) {
			if (!EDITABLE.contains(key)) {
				throw new IllegalArgumentException("Unknown work item field: " + key);
			}
		}
		synchronized (CollaborationDbUtils.ownerLock(LOCK, ownerId, ownerType)) {
			Map<String, String> current = currentValues(ownerId, ownerType, itemId);
			Map<String, String> next = next(ownerId, ownerType, current, changes, actor);
			String changeId = apply(ownerId, ownerType, itemId, current, next, actor, reason);
			Map<String, Object> item = getItem(ownerId, ownerType, itemId);
			if (changeId != null) {
				item.put("changeId", changeId);
			}
			return item;
		}
	}

	private static String followUp(String status, String closedReason) {
		if ("replied".equals(closedReason)) {
			return "Follow-up after your reply";
		} else if (NO_RESPONSE_NEEDED.equals(closedReason)) {
			return "Follow-up; you said the last one needed no response";
		} else if (DONE.equals(status)) {
			return "Follow-up; you marked the last one done";
		}
		return "Follow-up on a closed item";
	}

	// a classifier verdict on a thread's newest message, against the Work the thread already has: open and waiting
	// items update in place (room link kept), a snoozed item keeps its snooze, a closed thread gets a new item only
	// for a new ask, and a thread with no item gets one as before. Same item fields as createFromIngest
	public static Map<String, Object> ingestOnThread(String ownerId, String ownerType, Map<String, Object> item) {
		String dedupeKey = required(item, "dedupeKey");
		String threadId = required(item, "threadId");
		String askType = check(ASK_TYPES, required(item, "askType"), "askType");
		boolean ask = !"fyi".equals(askType) && !"waiting_on".equals(askType);
		synchronized (CollaborationDbUtils.ownerLock(LOCK, ownerId, ownerType)) {
			Map<String, Object> result = new LinkedHashMap<>();
			result.put("created", false);
			// a replay of the same newest message changes nothing
			String seen = CollaborationDbUtils.queryOne("SELECT ITEM_ID FROM WORK_ITEM WHERE OWNER_ID = ? "
					+ "AND OWNER_TYPE = ? AND DEDUPE_KEY = ?", rs -> rs.getString(1), ownerId, ownerType, dedupeKey);
			if (seen != null) {
				result.put("item", getItem(ownerId, ownerType, seen));
				return result;
			}
			String[] active = CollaborationDbUtils.queryOne(CollaborationDbUtils.page(
					"SELECT ITEM_ID, STATUS, ASK_TYPE FROM WORK_ITEM WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
							+ "AND THREAD_ID = ? AND STATUS IN (?, ?, ?) ORDER BY RECEIVED_AT DESC, ITEM_ID",
					1, 0), rs -> new String[] { rs.getString(1), rs.getString(2), rs.getString(3) }, ownerId,
					ownerType, threadId, OPEN, WAITING, SNOOZED);
			if (active == null) {
				Object[] closed = CollaborationDbUtils.queryOne(CollaborationDbUtils.page(
						"SELECT STATUS, CLOSED_REASON, RECEIVED_AT FROM WORK_ITEM WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
								+ "AND THREAD_ID = ? ORDER BY RECEIVED_AT DESC, ITEM_ID",
						1, 0), rs -> new Object[] { rs.getString(1), rs.getString(2), rs.getTimestamp(3) }, ownerId,
						ownerType, threadId);
				if (closed == null) {
					return createFromIngest(ownerId, ownerType, item);
				}
				// done or dismissed: a thanks or an update is context, not new work; nor is the message the closed item
				// came from, read again under the new id Outlook gives it when it is moved
				if (!ask || Objects.equals(closed[2],
						CollaborationDbUtils.toTimestamp(item.get("receivedAt"), "receivedAt"))) {
					result.put("skipped", "closed");
					return result;
				}
				// a new ask after a closed one says so, so it doesn't read as a duplicate
				Map<String, Object> followUp = new LinkedHashMap<>(item);
				List<Object> reasons = new ArrayList<>();
				reasons.add(followUp((String) closed[0], (String) closed[1]));
				if (item.get("reasons") instanceof List<?> given) {
					reasons.addAll(given);
				}
				followUp.put("reasons", reasons);
				return createFromIngest(ownerId, ownerType, followUp);
			}
			String itemId = active[0];
			String status = active[1];
			boolean wasAsk = !"fyi".equals(active[2]) && !"waiting_on".equals(active[2]);
			result.put("item", getItem(ownerId, ownerType, itemId));
			if (SNOOZED.equals(status)) {
				result.put("skipped", SNOOZED);
				return result;
			}
			if (WAITING.equals(status) && "fyi".equals(askType)) {
				// they answered with nothing more to do
				Map<String, String> current = currentValues(ownerId, ownerType, itemId);
				apply(ownerId, ownerType, itemId, current,
						next(ownerId, ownerType, current, Map.of("status", DONE, "closedReason", "responded"), BRAIN),
						BRAIN, "they replied");
				result.put("closed", true);
				result.put("item", getItem(ownerId, ownerType, itemId));
				return result;
			}
			// an open ask is not turned into an update or a wait by a later message
			if (OPEN.equals(status) && wasAsk && !ask) {
				result.put("skipped", OPEN);
				return result;
			}
			updateInPlace(ownerId, ownerType, itemId, item, ask ? OPEN : WAITING.equals(item.get("status")) ? WAITING
					: status);
			result.put("updated", true);
			result.put("item", getItem(ownerId, ownerType, itemId));
			return result;
		}
	}

	// the item now stands for the newest message: its source, time, ask, actor and score follow the verdict; the
	// owner's own priority and a confirmed suggestion stay, and a topic is only filled in when missing
	private static void updateInPlace(String ownerId, String ownerType, String itemId, Map<String, Object> item,
			String status) {
		Map<String, Object> before = CollaborationDbUtils.queryOne("SELECT SOURCE_REF, LINK_TOPIC_ID "
				+ "FROM WORK_ITEM WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND ITEM_ID = ?", rs -> {
					Map<String, Object> row = new LinkedHashMap<>();
					row.put("sourceRef", CollaborationDbUtils.getString(rs, "SOURCE_REF"));
					row.put("linkTopicId", CollaborationDbUtils.getString(rs, "LINK_TOPIC_ID"));
					return row;
				}, ownerId, ownerType, itemId);
		String sourceRef = CollaborationDbUtils.asString(item.get("sourceRef"));
		Integer score = item.get("score") == null ? null : CollaborationDbUtils.toInt(item.get("score"), "score");
		Timestamp now = CollaborationDbUtils.now();
		CollaborationDbUtils.inTransaction(conn -> {
			CollaborationDbUtils.update(conn,
					"UPDATE WORK_ITEM SET SOURCE_REF = ?, RECEIVED_AT = ?, ASK_TYPE = ?, ACTOR_TYPE = ?, ACTOR_ID = ?, "
							+ "ACTOR_NAME = ?, SCORE = ?, REASONS_JSON = ?, CLASSIFIER_VERSION = ?, DEDUPE_KEY = ?, "
							+ "PROCESSED_AT = ?, UPDATED_AT = ? WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND ITEM_ID = ?",
					sourceRef, CollaborationDbUtils.toTimestamp(required(item, "receivedAt"), "receivedAt"),
					required(item, "askType"), CollaborationDbUtils.asString(item.get("actorType")),
					CollaborationDbUtils.asString(item.get("actorId")),
					CollaborationDbUtils.asString(item.get("actorName")), score,
					CollaborationDbUtils.toJson(reasons(item.get("reasons"))),
					CollaborationDbUtils.asString(item.get("classifierVersion")), required(item, "dedupeKey"), now, now,
					ownerId, ownerType, itemId);
			insertHistory(conn, ownerId, ownerType, itemId, UUID.randomUUID().toString(), BRAIN, now, "sourceRef",
					(String) before.get("sourceRef"), sourceRef, "new message");
		});
		Map<String, Object> changes = new LinkedHashMap<>();
		changes.put("status", status);
		if (!ownerSet(ownerId, ownerType, itemId, "priority")) {
			changes.put("priority", item.get("priority"));
		}
		// a suggestion the owner confirmed or rejected stays theirs
		if (!ownerSet(ownerId, ownerType, itemId, "suggested")) {
			changes.put("suggested", Boolean.TRUE.equals(item.get("suggested")));
		}
		if (before.get("linkTopicId") == null && item.get("linkTopicId") != null) {
			changes.put("linkTopicId", item.get("linkTopicId"));
		}
		Map<String, String> current = currentValues(ownerId, ownerType, itemId);
		apply(ownerId, ownerType, itemId, current, next(ownerId, ownerType, current, changes, BRAIN), BRAIN,
				"new message");
	}

	// the owner changed this field themselves at some point
	private static boolean ownerSet(String ownerId, String ownerType, String itemId, String field) {
		return CollaborationDbUtils.exists("SELECT 1 FROM WORK_ITEM_HISTORY WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
				+ "AND ITEM_ID = ? AND FIELD = ? AND CHANGED_BY = ?", ownerId, ownerType, itemId, field, YOU);
	}

	// ---- ingest events ----

	// the owner replied on the thread: close open reply items received at or before
	// the send
	public static List<String> closeOnReply(String ownerId, String ownerType, String threadId, String sentAt) {
		return closeWhere(ownerId, ownerType, " AND THREAD_ID = ? AND ASK_TYPE = ? AND RECEIVED_AT <= ?",
				List.of(threadId, "reply", CollaborationDbUtils.toTimestamp(sentAt, "sentAt")), DONE, "replied",
				"owner replied");
	}

	// the source message was deleted: dismiss the items it raised
	public static List<String> dismissForMessage(String ownerId, String ownerType, String sourceRef) {
		return closeWhere(ownerId, ownerType, " AND SOURCE_REF = ?", List.of(sourceRef), DISMISSED, "deleted",
				"message deleted");
	}

	// a result the owner's routine mailed them: nothing Brain raised on its thread was anyone's ask (what the owner
	// or the assistant added there stays)
	public static List<String> dismissForRoutineResult(String ownerId, String ownerType, String threadId) {
		return closeWhere(ownerId, ownerType, " AND THREAD_ID = ? AND ORIGIN = ?", List.of(threadId, BRAIN),
				DISMISSED, "automated", "a routine's own result");
	}

	// a keep-out rule now covers these senders: dismiss what they raised (only on the topic's threads when topicId
	// is set, for a topic ignore), remembering the rule
	public static List<String> dismissForRule(String ownerId, String ownerType, List<String> personIds, String topicId,
			String ruleId) {
		if (personIds.isEmpty()) {
			return List.of();
		}
		String and = " AND ACTOR_ID IN (" + String.join(", ", Collections.nCopies(personIds.size(), "?")) + ")";
		List<Object> params = new ArrayList<>(personIds);
		if (topicId != null) {
			and += " AND THREAD_ID IN (SELECT THREAD_ID FROM BRAIN_THREAD_TOPIC WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
					+ "AND TOPIC_ID = ?)";
			params.addAll(List.of(ownerId, ownerType, topicId));
		}
		List<String> ids = closeWhere(ownerId, ownerType, and, params, DISMISSED, "kept_out", "kept out by a rule");
		for (String itemId : ids) {
			CollaborationDbUtils.update("UPDATE WORK_ITEM SET CLOSED_RULE_ID = ? WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
					+ "AND ITEM_ID = ?", ruleId, ownerId, ownerType, itemId);
		}
		return ids;
	}

	// the rule was deleted: what it dismissed comes back
	public static List<String> reopenForRule(String ownerId, String ownerType, String ruleId) {
		synchronized (CollaborationDbUtils.ownerLock(LOCK, ownerId, ownerType)) {
			List<String> ids = CollaborationDbUtils.query("SELECT ITEM_ID FROM WORK_ITEM WHERE OWNER_ID = ? "
					+ "AND OWNER_TYPE = ? AND CLOSED_RULE_ID = ? AND STATUS = ? ORDER BY ITEM_ID",
					rs -> rs.getString(1), ownerId, ownerType, ruleId, DISMISSED);
			for (String itemId : ids) {
				Map<String, String> current = currentValues(ownerId, ownerType, itemId);
				apply(ownerId, ownerType, itemId, current,
						next(ownerId, ownerType, current, Map.of("status", OPEN), BRAIN), BRAIN, "keep-out rule removed");
			}
			CollaborationDbUtils.update("UPDATE WORK_ITEM SET CLOSED_RULE_ID = NULL WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
					+ "AND CLOSED_RULE_ID = ?", ownerId, ownerType, ruleId);
			return ids;
		}
	}

	// the owner said the thread is not automated: what was dismissed as automated comes back
	public static List<String> reopenAutomated(String ownerId, String ownerType, String threadId) {
		synchronized (CollaborationDbUtils.ownerLock(LOCK, ownerId, ownerType)) {
			List<String> ids = CollaborationDbUtils.query("SELECT ITEM_ID FROM WORK_ITEM WHERE OWNER_ID = ? "
					+ "AND OWNER_TYPE = ? AND THREAD_ID = ? AND STATUS = ? AND CLOSED_REASON = ? ORDER BY ITEM_ID",
					rs -> rs.getString(1), ownerId, ownerType, threadId, DISMISSED, "automated");
			for (String itemId : ids) {
				Map<String, String> current = currentValues(ownerId, ownerType, itemId);
				apply(ownerId, ownerType, itemId, current,
						next(ownerId, ownerType, current, Map.of("status", OPEN), BRAIN), BRAIN, "owner: not automated");
			}
			return ids;
		}
	}

	// the sender turned out to be automated: dismiss what their threads raised
	public static List<String> dismissAutomated(String ownerId, String ownerType, List<String> threadIds) {
		if (threadIds.isEmpty()) {
			return List.of();
		}
		List<Object> params = new ArrayList<>(threadIds);
		params.add(NOTICE_KEY + "%");
		return closeWhere(ownerId, ownerType,
				" AND THREAD_ID IN (" + String.join(", ", Collections.nCopies(threadIds.size(), "?")) + ")"
						+ " AND (DEDUPE_KEY IS NULL OR DEDUPE_KEY NOT LIKE ?)",
				params, DISMISSED, "automated", "sender is automated");
	}

	// a later notice says the ticket is closed, approved or cancelled: the item it raised is done
	public static List<String> closeNotice(String ownerId, String ownerType, String ticket) {
		return closeWhere(ownerId, ownerType, " AND DEDUPE_KEY = ?", new ArrayList<>(List.of(NOTICE_KEY + ticket)), DONE,
				"responded", "the system says it is closed");
	}

	// snoozed items whose time has come go back to open
	static void wakeSnoozed(String ownerId, String ownerType) {
		synchronized (CollaborationDbUtils.ownerLock(LOCK, ownerId, ownerType)) {
			for (String itemId : CollaborationDbUtils.query(
					"SELECT ITEM_ID FROM WORK_ITEM WHERE OWNER_ID = ? "
							+ "AND OWNER_TYPE = ? AND STATUS = ? AND SNOOZE_UNTIL <= ?",
					rs -> rs.getString(1), ownerId, ownerType, SNOOZED, CollaborationDbUtils.now())) {
				Map<String, String> current = currentValues(ownerId, ownerType, itemId);
				Map<String, String> next = new LinkedHashMap<>(current);
				next.put("status", OPEN);
				next.put("snoozeUntil", null);
				apply(ownerId, ownerType, itemId, current, next, BRAIN, "snooze ended");
			}
		}
	}

	private static List<String> closeWhere(String ownerId, String ownerType, String and, List<Object> andParams,
			String status, String closedReason, String reason) {
		List<Object> params = new ArrayList<>(List.of(ownerId, ownerType, OPEN, WAITING, SNOOZED));
		params.addAll(andParams);
		synchronized (CollaborationDbUtils.ownerLock(LOCK, ownerId, ownerType)) {
			List<String> ids = CollaborationDbUtils.query("SELECT ITEM_ID FROM WORK_ITEM WHERE OWNER_ID = ? "
					+ "AND OWNER_TYPE = ? AND STATUS IN (?, ?, ?)" + and + " ORDER BY ITEM_ID", rs -> rs.getString(1),
					params.toArray());
			for (String itemId : ids) {
				Map<String, String> current = currentValues(ownerId, ownerType, itemId);
				Map<String, Object> changes = new LinkedHashMap<>();
				changes.put("status", status);
				changes.put("closedReason", closedReason);
				apply(ownerId, ownerType, itemId, current, next(ownerId, ownerType, current, changes, BRAIN), BRAIN,
						reason);
			}
			return ids;
		}
	}

	// ---- change mechanics ----

	// the item's changeable fields as history strings: ISO times, "true"/"false",
	// ids
	private static Map<String, String> currentValues(String ownerId, String ownerType, String itemId) {
		Map<String, String> values = CollaborationDbUtils.queryOne("SELECT " + String.join(", ", COLUMNS.values())
				+ " FROM WORK_ITEM WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND ITEM_ID = ?", rs -> {
					Map<String, String> v = new LinkedHashMap<>();
					for (Map.Entry<String, String> e : COLUMNS.entrySet()) {
						if (TIME_FIELDS.contains(e.getKey())) {
							v.put(e.getKey(), CollaborationDbUtils.getTimestamp(rs, e.getValue()));
						} else if (BOOLEAN_FIELD.equals(e.getKey())) {
							v.put(e.getKey(), String
									.valueOf(Boolean.TRUE.equals(CollaborationDbUtils.getBoolean(rs, e.getValue()))));
						} else {
							v.put(e.getKey(), CollaborationDbUtils.getString(rs, e.getValue()));
						}
					}
					return v;
				}, ownerId, ownerType, itemId);
		if (values == null) {
			throw new IllegalArgumentException("Work item not found");
		}
		return values;
	}

	// validated next state for the requested changes, with the status rules applied
	private static Map<String, String> next(String ownerId, String ownerType, Map<String, String> current,
			Map<String, Object> changes, String actor) {
		Map<String, String> next = new LinkedHashMap<>(current);
		for (Map.Entry<String, Object> e : changes.entrySet()) {
			String key = e.getKey();
			String value = CollaborationDbUtils.asString(e.getValue());
			switch (key) {
			case "status" -> next.put(key, check(STATUSES, value, "status"));
			case "priority" -> next.put(key, optional(PRIORITIES, value, "priority"));
			case "closedReason" -> next.put(key, optional(CLOSED_REASONS, value, "closedReason"));
			case "title" -> next.put(key, title(value));
			case "snoozeUntil", "dueAt" ->
				next.put(key, CollaborationDbUtils.toIso(CollaborationDbUtils.toTimestamp(value, key)));
			case "assignee" -> {
				BrainPeopleUtils.requirePerson(ownerId, ownerType, value);
				next.put(key, value);
			}
			case "linkTopicId" -> {
				if (value != null) {
					BrainTopicUtils.requireTopic(ownerId, ownerType, value);
				}
				next.put(key, value);
			}
			case "suggested" -> next.put(key, String.valueOf(value != null && Boolean.parseBoolean(value.trim())));
			default -> next.put(key, value);
			}
		}

		if (changes.containsKey("snoozeUntil") && !changes.containsKey("status") && next.get("snoozeUntil") != null) {
			next.put("status", SNOOZED);
		}
		String status = next.get("status");
		if (SNOOZED.equals(status)) {
			Timestamp until = CollaborationDbUtils.toTimestamp(next.get("snoozeUntil"), "snoozeUntil");
			if (until == null || !until.after(CollaborationDbUtils.now())) {
				throw new IllegalArgumentException("Snoozing needs a snoozeUntil in the future");
			}
		} else {
			next.put("snoozeUntil", null);
		}
		boolean closing = DONE.equals(status) || DISMISSED.equals(status);
		if (NO_RESPONSE_NEEDED.equals(changes.get("closedReason")) && !DISMISSED.equals(status)) {
			throw new IllegalArgumentException("no_response_needed goes with dismissed");
		}
		boolean wasClosed = DONE.equals(current.get("status")) || DISMISSED.equals(current.get("status"));
		if (closing) {
			if (!wasClosed) {
				next.put("closedAt", CollaborationDbUtils.toIso(CollaborationDbUtils.now()));
			}
			if (!changes.containsKey("closedReason") && (!wasClosed || next.get("closedReason") == null
					|| !Objects.equals(status, current.get("status")))) {
				next.put("closedReason", YOU.equals(actor) ? "by_owner" : "by_agent");
			}
		} else {
			if (changes.get("closedReason") != null) {
				throw new IllegalArgumentException("closedReason goes with done or dismissed");
			}
			next.put("closedAt", null);
			next.put("closedReason", null);
		}
		return next;
	}

	// writes the differing fields and one history row each under a new change id;
	// null when nothing differs
	private static String apply(String ownerId, String ownerType, String itemId, Map<String, String> current,
			Map<String, String> next, String actor, String reason) {
		List<String> changed = new ArrayList<>();
		for (String field : COLUMNS.keySet()) {
			if (!Objects.equals(current.get(field), next.get(field))) {
				changed.add(field);
			}
		}
		if (changed.isEmpty()) {
			return null;
		}
		String changeId = UUID.randomUUID().toString();
		Timestamp now = CollaborationDbUtils.now();
		List<String> sets = new ArrayList<>();
		List<Object> params = new ArrayList<>();
		for (String field : changed) {
			CollaborationDbUtils.addSet(sets, params, COLUMNS.get(field), toColumnValue(field, next.get(field)));
		}
		CollaborationDbUtils.addSet(sets, params, "UPDATED_AT", now);
		params.addAll(List.of(ownerId, ownerType, itemId));
		CollaborationDbUtils.inTransaction(conn -> {
			CollaborationDbUtils.update(conn, "UPDATE WORK_ITEM SET " + String.join(", ", sets)
					+ " WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND ITEM_ID = ?", params.toArray());
			for (String field : changed) {
				insertHistory(conn, ownerId, ownerType, itemId, changeId, actor, now, field, current.get(field),
						next.get(field), reason);
			}
		});
		return changeId;
	}

	private static Object toColumnValue(String field, String value) {
		if (value == null) {
			return null;
		}
		if (TIME_FIELDS.contains(field)) {
			return CollaborationDbUtils.toTimestamp(value, field);
		}
		if (BOOLEAN_FIELD.equals(field)) {
			return Boolean.valueOf(value);
		}
		return value;
	}

	private static void insert(String ownerId, String ownerType, String itemId, String threadId, String channel,
			String sourceRef, String actorType, String actorId, String actorName, String title, String askType,
			String origin, String priority, Integer score, List<String> reasons, Timestamp dueAt, Timestamp receivedAt,
			String status, String assignee, String linkTopicId, String classifierVersion, String dedupeKey,
			boolean suggested, String actor, String reason) {
		Timestamp now = CollaborationDbUtils.now();
		CollaborationDbUtils.inTransaction(conn -> {
			CollaborationDbUtils.update(conn, "INSERT INTO WORK_ITEM (OWNER_ID, OWNER_TYPE, ITEM_ID, THREAD_ID, "
					+ "SOURCE, SOURCE_REF, ACTOR_TYPE, ACTOR_ID, ACTOR_NAME, TITLE, ASK_TYPE, ORIGIN, PRIORITY, SCORE, "
					+ "REASONS_JSON, DUE_AT, RECEIVED_AT, PROCESSED_AT, STATUS, ASSIGNEE_PERSON_ID, LINK_TOPIC_ID, "
					+ "CLASSIFIER_VERSION, DEDUPE_KEY, SUGGESTED, CREATED_AT, UPDATED_AT) "
					+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", ownerId,
					ownerType, itemId, threadId, channel, sourceRef, actorType, actorId, actorName, title, askType,
					origin, priority, score, CollaborationDbUtils.toJson(reasons), dueAt, receivedAt, now, status,
					assignee, linkTopicId, classifierVersion, dedupeKey, suggested, now, now);
			insertHistory(conn, ownerId, ownerType, itemId, UUID.randomUUID().toString(), actor, now, CREATED, null,
					status, reason);
		});
	}

	private static void insertHistory(Connection conn, String ownerId, String ownerType, String itemId, String changeId,
			String actor, Timestamp at, String field, String oldValue, String newValue, String reason)
			throws SQLException {
		CollaborationDbUtils.update(conn,
				"INSERT INTO WORK_ITEM_HISTORY (OWNER_ID, OWNER_TYPE, HISTORY_ID, ITEM_ID, "
						+ "CHANGED_BY, CHANGED_AT, FIELD, OLD_VALUE, NEW_VALUE, REASON, CHANGE_ID) "
						+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
				ownerId, ownerType, UUID.randomUUID().toString(), itemId, actor, at, field, oldValue, newValue, reason,
				changeId);
	}

	// ---- helpers ----

	static Map<String, Object> getItem(String ownerId, String ownerType, String itemId) {
		Map<String, Object> item = CollaborationDbUtils.queryOne(
				"SELECT " + ITEM_COLUMNS + " FROM WORK_ITEM w "
						+ "WHERE w.OWNER_ID = ? AND w.OWNER_TYPE = ? AND w.ITEM_ID = ?",
				WorkItemUtils::mapItem, ownerId, ownerType, itemId);
		if (item != null) {
			addTopicIds(ownerId, ownerType, List.of(item));
		}
		return item;
	}

	static void requireItem(String ownerId, String ownerType, String itemId) {
		if (!CollaborationDbUtils.exists(
				"SELECT 1 FROM WORK_ITEM WHERE OWNER_ID = ? AND OWNER_TYPE = ? " + "AND ITEM_ID = ?", ownerId,
				ownerType, itemId)) {
			throw new IllegalArgumentException("Work item not found");
		}
	}

	private static String where(String ownerId, String ownerType, Map<String, Object> filter, List<Object> params) {
		for (String key : filter.keySet()) {
			if (!FILTER_KEYS.contains(key)) {
				throw new IllegalArgumentException("Unknown work item filter: " + key);
			}
		}
		StringBuilder where = new StringBuilder(" WHERE w.OWNER_ID = ? AND w.OWNER_TYPE = ?");
		params.add(ownerId);
		params.add(ownerType);
		inList(where, params, "w.STATUS", false, filter.get("statuses"), STATUSES, "status");
		inList(where, params, "w.ASK_TYPE", false, filter.get("askTypes"), ASK_TYPES, "askType");
		inList(where, params, "w.ASK_TYPE", true, filter.get("notAskTypes"), ASK_TYPES, "askType");
		String channel = CollaborationDbUtils.asString(filter.get("channel"));
		if (channel != null) {
			where.append(" AND w.SOURCE = ?");
			params.add(check(CHANNELS, channel, "channel"));
		}
		String threadId = CollaborationDbUtils.asString(filter.get("threadId"));
		if (threadId != null) {
			where.append(" AND w.THREAD_ID = ?");
			params.add(threadId);
		}
		String topicId = CollaborationDbUtils.asString(filter.get("topicId"));
		if (topicId != null) {
			where.append(" AND (w.LINK_TOPIC_ID = ? OR EXISTS (SELECT 1 FROM BRAIN_THREAD_TOPIC l "
					+ "WHERE l.OWNER_ID = w.OWNER_ID AND l.OWNER_TYPE = w.OWNER_TYPE AND l.THREAD_ID = w.THREAD_ID "
					+ "AND l.TOPIC_ID = ?))");
			params.add(topicId);
			params.add(topicId);
		}
		Object suggested = filter.get("suggested");
		if (suggested != null) {
			boolean want = Boolean.parseBoolean(String.valueOf(suggested));
			where.append(want ? " AND w.SUGGESTED = ?" : " AND (w.SUGGESTED IS NULL OR w.SUGGESTED = ?)");
			params.add(want);
		}
		Object assigned = filter.get("assigned");
		if (assigned != null) {
			where.append(Boolean.parseBoolean(String.valueOf(assigned)) ? " AND w.ASSIGNEE_PERSON_ID IS NOT NULL"
					: " AND w.ASSIGNEE_PERSON_ID IS NULL");
		}
		if (Boolean.parseBoolean(String.valueOf(filter.get("waitingOnOthers")))) {
			where.append(
					" AND w.STATUS IN (?, ?) AND (w.STATUS = ? OR w.ASK_TYPE = ? OR w.ASSIGNEE_PERSON_ID IS NOT NULL)");
			params.addAll(List.of(OPEN, WAITING, WAITING, "waiting_on"));
		}
		if (Boolean.parseBoolean(String.valueOf(filter.get("hideMuted")))) {
			// muted, or automated (by the classifier or by sender typing after the item was
			// made); an item a machine notice raised stays, it is the reason that notice is shown at all
			where.append(" AND NOT EXISTS (SELECT 1 FROM BRAIN_THREAD mt WHERE mt.OWNER_ID = w.OWNER_ID "
					+ "AND mt.OWNER_TYPE = w.OWNER_TYPE AND mt.THREAD_ID = w.THREAD_ID AND (mt.MUTED = ? OR "
					+ "(mt.AUTOMATED = ? AND (w.DEDUPE_KEY IS NULL OR w.DEDUPE_KEY NOT LIKE ?))))");
			params.add(true);
			params.add(true);
			params.add(NOTICE_KEY + "%");
		}
		Timestamp closedSince = CollaborationDbUtils.toTimestamp(filter.get("closedSince"), "closedSince");
		if (closedSince != null) {
			where.append(" AND w.CLOSED_AT >= ?");
			params.add(closedSince);
		}
		return where.toString();
	}

	@SuppressWarnings("unchecked")
	private static void inList(StringBuilder where, List<Object> params, String column, boolean not, Object value,
			Set<String> allowed, String name) {
		if (value == null) {
			return;
		}
		List<String> values = value instanceof List<?> list ? CollaborationDbUtils.toStringList((List<Object>) list)
				: List.of(String.valueOf(value));
		if (values.isEmpty()) {
			return;
		}
		for (String v : values) {
			check(allowed, v, name);
		}
		where.append(" AND ").append(column).append(not ? " NOT IN (" : " IN (")
				.append(CollaborationDbUtils.placeholders(values.size())).append(")");
		params.addAll(values);
	}

	// the thread's topics, primary first; one query for the page
	private static void addTopicIds(String ownerId, String ownerType, List<Map<String, Object>> items) {
		if (items.isEmpty()) {
			return;
		}
		List<String> threadIds = new ArrayList<>();
		for (Map<String, Object> item : items) {
			item.put("topicIds", new ArrayList<String>());
			if (!threadIds.contains(item.get("threadId"))) {
				threadIds.add((String) item.get("threadId"));
			}
		}
		List<Object> params = new ArrayList<>(List.of(ownerId, ownerType));
		params.addAll(threadIds);
		Map<String, List<String>> byThread = new LinkedHashMap<>();
		for (Pair<String, String> link : CollaborationDbUtils.query(
				"SELECT THREAD_ID, TOPIC_ID FROM BRAIN_THREAD_TOPIC "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID IN ("
						+ CollaborationDbUtils.placeholders(threadIds.size())
						+ ") ORDER BY IS_PRIMARY DESC, CONFIDENCE DESC, " + "TOPIC_ID",
				rs -> Pair.with(rs.getString(1), rs.getString(2)), params.toArray())) {
			byThread.computeIfAbsent(link.getValue0(), k -> new ArrayList<>()).add(link.getValue1());
		}
		for (Map<String, Object> item : items) {
			item.put("topicIds", byThread.getOrDefault(item.get("threadId"), new ArrayList<>()));
		}
	}

	private static Map<String, Object> mapItem(ResultSet rs) throws SQLException {
		Map<String, Object> item = new LinkedHashMap<>();
		item.put("id", CollaborationDbUtils.getString(rs, "ITEM_ID"));
		item.put("threadId", CollaborationDbUtils.getString(rs, "THREAD_ID"));
		item.put("channel", CollaborationDbUtils.getString(rs, "SOURCE"));
		item.put("actorId", CollaborationDbUtils.getString(rs, "ACTOR_ID"));
		item.put("actorName", CollaborationDbUtils.getString(rs, "ACTOR_NAME"));
		item.put("title", CollaborationDbUtils.getString(rs, "TITLE"));
		item.put("askType", CollaborationDbUtils.getString(rs, "ASK_TYPE"));
		item.put("priority", CollaborationDbUtils.getString(rs, "PRIORITY"));
		item.put("score", CollaborationDbUtils.getInteger(rs, "SCORE"));
		item.put("reasons", CollaborationDbUtils.parseList(CollaborationDbUtils.getString(rs, "REASONS_JSON")));
		item.put("due", CollaborationDbUtils.getTimestamp(rs, "DUE_AT"));
		item.put("received", CollaborationDbUtils.getTimestamp(rs, "RECEIVED_AT"));
		item.put("status", CollaborationDbUtils.getString(rs, "STATUS"));
		if (Boolean.TRUE.equals(CollaborationDbUtils.getBoolean(rs, "SUGGESTED"))) {
			item.put("suggested", true);
		}
		item.put("origin", CollaborationDbUtils.getString(rs, "ORIGIN"));
		item.put("snoozeUntil", CollaborationDbUtils.getTimestamp(rs, "SNOOZE_UNTIL"));
		item.put("closedReason", CollaborationDbUtils.getString(rs, "CLOSED_REASON"));
		item.put("closedAt", CollaborationDbUtils.getTimestamp(rs, "CLOSED_AT"));
		item.put("assignee", CollaborationDbUtils.getString(rs, "ASSIGNEE_PERSON_ID"));
		item.put("linkTopicId", CollaborationDbUtils.getString(rs, "LINK_TOPIC_ID"));
		item.put("roomId", CollaborationDbUtils.getString(rs, "ROOM_ID"));
		return item;
	}

	@SuppressWarnings("unchecked")
	private static List<String> reasons(Object value) {
		if (value == null) {
			return List.of();
		}
		if (value instanceof List<?> list) {
			return CollaborationDbUtils.toStringList((List<Object>) list);
		}
		throw new IllegalArgumentException("reasons must be a list");
	}

	private static String title(String value) {
		if (value == null || value.isBlank()) {
			throw new IllegalArgumentException("A work item needs a title");
		}
		String title = value.trim();
		if (title.length() > 255) {
			throw new IllegalArgumentException("A work item title is at most 255 characters");
		}
		return title;
	}

	private static String required(Map<String, Object> map, String key) {
		String value = CollaborationDbUtils.asString(map.get(key));
		if (value == null || value.isBlank()) {
			throw new IllegalArgumentException("Work item needs " + key);
		}
		return value;
	}

	private static String check(Set<String> allowed, String value, String name) {
		if (value == null || !allowed.contains(value)) {
			throw new IllegalArgumentException("Unknown " + name + ": " + value);
		}
		return value;
	}

	private static String optional(Set<String> allowed, Object value, String name) {
		String text = CollaborationDbUtils.asString(value);
		return text == null ? null : check(allowed, text, name);
	}
}
