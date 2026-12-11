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

import java.nio.charset.StandardCharsets;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import prerna.auth.User;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.owl.AbstractOwlCreator;
import prerna.engine.impl.owl.AbstractOwlCreator.OwlIndex;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.util.ConnectionUtils;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;

// Loads the Collaboration database and holds the shared JDBC helpers for the *Utils classes
public class CollaborationDbUtils {

	private static final Logger classLogger = LogManager.getLogger(CollaborationDbUtils.class);

	// no HTML escaping: model input keeps quotes, <, > and = as written
	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();

	static boolean initialized = false;

	// the tables have no unique constraints, so insert-if-absent runs under one
	// lock per owner and area.
	// Covers one server only.
	private static final Map<String, Object> OWNER_LOCKS = new ConcurrentHashMap<>();

	// the connection of a batch running on this thread; query, update and
	// inTransaction join it
	private static final ThreadLocal<Connection> BATCH = new ThreadLocal<>();

	private CollaborationDbUtils() {

	}

	interface RowMapper<T> {
		T map(ResultSet rs) throws SQLException;
	}

	interface TransactionWork {
		void run(Connection conn) throws SQLException;
	}

	static IRDBMSEngine db() {
		return SystemEngineRegistry.getCollaborationDb();
	}

	// quote a column name the backing db treats as a keyword (VALUE on H2 2.x, not
	// on postgres)
	static String column(String name) {
		AbstractSqlQueryUtil queryUtil = db().getQueryUtil();
		return queryUtil.isSelectorKeyword(name) ? queryUtil.getEscapeKeyword(name) : name;
	}

	static Timestamp now() {
		return Utility.getCurrentSqlTimestampUTC();
	}

	// owner id and type for a signed-in user
	static Pair<String, String> ownerOf(User user) {
		if (user == null) {
			throw new IllegalArgumentException("A signed-in user is required");
		}
		return User.getPrimaryUserIdAndTypePair(user);
	}

	static Object ownerLock(String area, String ownerId, String ownerType) {
		return OWNER_LOCKS.computeIfAbsent(area + ":" + ownerType + ":" + ownerId, k -> new Object());
	}

	// name-UUID of owner plus logical key, so retries land on the same id
	static String deterministicId(String ownerId, String ownerType, String... keyParts) {
		StringBuilder seed = new StringBuilder(ownerId).append('|').append(ownerType);
		for (String part : keyParts) {
			seed.append('|').append(part == null ? "" : part);
		}
		return UUID.nameUUIDFromBytes(seed.toString().getBytes(StandardCharsets.UTF_8)).toString();
	}

	static <T> List<T> query(String sql, RowMapper<T> mapper, Object... params) {
		Connection batch = BATCH.get();
		if (batch != null) {
			return query(batch, sql, mapper, params);
		}
		IRDBMSEngine engine = db();
		Connection conn = null;
		PreparedStatement ps = null;
		ResultSet rs = null;
		List<T> rows = new ArrayList<>();
		try {
			// the connection itself, not getPreparedStatement, which warns on every call
			// under pooling
			conn = engine.getConnection();
			ps = conn.prepareStatement(sql);
			bind(ps, params);
			rs = ps.executeQuery();
			while (rs.next()) {
				rows.add(mapper.map(rs));
			}
		} catch (SQLException e) {
			classLogger.error("Collaboration query failed [{}]", sql, e);
			throw new IllegalStateException("Collaboration query failed", e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(engine, conn, ps, rs);
		}
		return rows;
	}

	// on a given connection, which stays open
	static <T> List<T> query(Connection conn, String sql, RowMapper<T> mapper, Object... params) {
		List<T> rows = new ArrayList<>();
		try (PreparedStatement ps = conn.prepareStatement(sql)) {
			bind(ps, params);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					rows.add(mapper.map(rs));
				}
			}
		} catch (SQLException e) {
			classLogger.error("Collaboration query failed [{}]", sql, e);
			throw new IllegalStateException("Collaboration query failed", e);
		}
		return rows;
	}

	static <T> T queryOne(String sql, RowMapper<T> mapper, Object... params) {
		List<T> rows = query(sql, mapper, params);
		return rows.isEmpty() ? null : rows.get(0);
	}

	static int count(String sql, Object... params) {
		Integer value = queryOne(sql, rs -> rs.getInt(1), params);
		return value == null ? 0 : value;
	}

	static boolean exists(String sql, Object... params) {
		return queryOne(sql, rs -> Boolean.TRUE, params) != null;
	}

	// dialect-specific LIMIT/OFFSET from the engine's query util
	static String page(String sql, int limit, int offset) {
		return db().getQueryUtil().addLimitOffsetToQuery(new StringBuilder(sql), limit, offset).toString();
	}

	// "?, ?, ?" for an IN list
	static String placeholders(int count) {
		return String.join(", ", Collections.nCopies(count, "?"));
	}

	// single insert/update/delete; rolls back on failure so a pooled connection
	// goes back clean
	static int update(String sql, Object... params) {
		Connection batch = BATCH.get();
		if (batch != null) {
			try {
				return update(batch, sql, params);
			} catch (SQLException e) {
				classLogger.error("Collaboration update failed [{}]", sql, e);
				throw new IllegalStateException("Collaboration update failed", e);
			}
		}
		IRDBMSEngine engine = db();
		PreparedStatement ps = null;
		Connection conn = null;
		try {
			conn = engine.getConnection();
			ps = conn.prepareStatement(sql);
			bind(ps, params);
			int count = ps.executeUpdate();
			if (!conn.getAutoCommit()) {
				conn.commit();
			}
			return count;
		} catch (SQLException e) {
			rollback(conn);
			classLogger.error("Collaboration update failed [{}]", sql, e);
			throw new IllegalStateException("Collaboration update failed", e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(engine, conn, ps);
		}
	}

	// several statements on one connection, one commit; needs pooling so the
	// connection is not shared
	static void inTransaction(TransactionWork work) {
		Connection batch = BATCH.get();
		if (batch != null) {
			try {
				work.run(batch);
			} catch (SQLException e) {
				classLogger.error("Collaboration transaction failed", e);
				throw new IllegalStateException("Collaboration transaction failed", e);
			}
			return;
		}
		IRDBMSEngine engine = db();
		if (!engine.isConnectionPooling()) {
			classLogger.warn("Collaboration transaction without connection pooling shares the engine connection");
		}
		Connection conn = null;
		boolean autoCommit = true;
		try {
			conn = engine.getConnection();
			autoCommit = conn.getAutoCommit();
			conn.setAutoCommit(false);
			work.run(conn);
			conn.commit();
		} catch (SQLException e) {
			rollback(conn);
			classLogger.error("Collaboration transaction failed", e);
			throw new IllegalStateException("Collaboration transaction failed", e);
		} catch (RuntimeException e) {
			// before setAutoCommit(true) below, which would commit the partial work
			rollback(conn);
			throw e;
		} finally {
			if (conn != null) {
				try {
					conn.setAutoCommit(autoCommit);
				} catch (SQLException e) {
					classLogger.error("Failed to restore auto-commit", e);
				}
			}
			if (conn != null && engine.isConnectionPooling()) {
				try {
					conn.close();
				} catch (SQLException e) {
					classLogger.error("Failed to close connection", e);
				}
			}
		}
	}

	// every query and update this thread runs inside work shares one connection and
	// one commit;
	// a failure rolls back the whole batch
	static void batch(TransactionWork work) {
		if (BATCH.get() != null) {
			try {
				work.run(BATCH.get());
			} catch (SQLException e) {
				throw new IllegalStateException("Collaboration batch failed", e);
			}
			return;
		}
		inTransaction(conn -> {
			BATCH.set(conn);
			try {
				work.run(conn);
			} finally {
				BATCH.remove();
			}
		});
	}

	// for use inside inTransaction
	static int update(Connection conn, String sql, Object... params) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement(sql)) {
			bind(ps, params);
			return ps.executeUpdate();
		}
	}

	// clob-safe string read, same as NotificationDbUtils
	static String getString(ResultSet rs, String column) throws SQLException {
		Object value = rs.getObject(column);
		if (value == null) {
			return null;
		}
		if (value instanceof Clob clob) {
			return clob.getSubString(1L, (int) clob.length());
		}
		return String.valueOf(value);
	}

	// null when the column is null, unlike rs.getBoolean
	static Boolean getBoolean(ResultSet rs, String column) throws SQLException {
		boolean value = rs.getBoolean(column);
		return rs.wasNull() ? null : value;
	}

	static Integer getInteger(ResultSet rs, String column) throws SQLException {
		int value = rs.getInt(column);
		return rs.wasNull() ? null : value;
	}

	// timestamps are stored as UTC wall time (Utility.getCurrentSqlTimestampUTC),
	// returned as ISO-8601
	static String getTimestamp(ResultSet rs, String column) throws SQLException {
		return toIso(rs.getTimestamp(column));
	}

	// ISO-8601 instant, offset time, or a plain date (midnight UTC) to UTC wall
	// time; null stays null
	static Timestamp toTimestamp(Object value, String name) {
		String text = asString(value);
		if (text == null || text.isBlank()) {
			return null;
		}
		text = text.trim();
		try {
			Instant instant;
			if (text.length() == 10) {
				instant = LocalDate.parse(text).atStartOfDay(ZoneOffset.UTC).toInstant();
			} else if (text.endsWith("Z")) {
				instant = Instant.parse(text);
			} else {
				instant = OffsetDateTime.parse(text).toInstant();
			}
			return Timestamp.valueOf(LocalDateTime.ofInstant(instant, ZoneOffset.UTC));
		} catch (DateTimeParseException e) {
			throw new IllegalArgumentException(name + " must be an ISO-8601 time: " + text);
		}
	}

	static String toIso(Timestamp value) {
		return value == null ? null : value.toLocalDateTime().atOffset(ZoneOffset.UTC).toInstant().toString();
	}

	// ---- partial-save helpers: build "COL = ?" lists from the keys a caller
	// passed ----

	static void setIfPresent(Map<String, Object> changes, String key, String column, List<String> sets,
			List<Object> params) {
		if (changes.containsKey(key)) {
			addSet(sets, params, column, asString(changes.get(key)));
		}
	}

	static void addSet(List<String> sets, List<Object> params, String column, Object value) {
		sets.add(column + " = ?");
		params.add(value);
	}

	static String asString(Object value) {
		return value == null ? null : String.valueOf(value);
	}

	// pixel numbers arrive as Integer or Double
	static int toInt(Object value, String name) {
		if (value instanceof Number number) {
			return number.intValue();
		}
		try {
			return Integer.parseInt(String.valueOf(value).trim());
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(name + " must be a number");
		}
	}

	static List<String> toStringList(List<Object> values) {
		List<String> strings = new ArrayList<>();
		for (Object value : values) {
			if (value != null) {
				strings.add(String.valueOf(value));
			}
		}
		return strings;
	}

	static String toJson(Object value) {
		return value == null ? null : GSON.toJson(value);
	}

	@SuppressWarnings("unchecked")
	static List<Object> parseList(String json) {
		return json == null ? new ArrayList<>() : GSON.fromJson(json, List.class);
	}

	@SuppressWarnings("unchecked")
	static Map<String, Object> parseMap(String json) {
		return json == null ? null : GSON.fromJson(json, Map.class);
	}

	// the first JSON object in a model reply, skipping reasoning blocks, code
	// fences, and stray text; null if none
	static Map<String, Object> firstJsonObject(String reply) {
		if (reply == null) {
			return null;
		}
		String text = reply.replaceAll("(?s)<think>.*?</think>", "");
		for (int start = text.indexOf('{'); start >= 0; start = text.indexOf('{', start + 1)) {
			int end = objectEnd(text, start);
			if (end < 0) {
				continue;
			}
			try {
				Map<String, Object> map = parseMap(text.substring(start, end + 1));
				if (map != null) {
					return map;
				}
			} catch (RuntimeException e) {
				// not JSON after all; try the next brace
			}
		}
		return null;
	}

	// index of the brace closing the object that opens at start, or -1; skips
	// braces inside strings
	private static int objectEnd(String text, int start) {
		int depth = 0;
		boolean inString = false;
		for (int i = start; i < text.length(); i++) {
			char c = text.charAt(i);
			if (inString) {
				if (c == '\\') {
					i++;
				} else if (c == '"') {
					inString = false;
				}
			} else if (c == '"') {
				inString = true;
			} else if (c == '{') {
				depth++;
			} else if (c == '}' && --depth == 0) {
				return i;
			}
		}
		return -1;
	}

	private static void bind(PreparedStatement ps, Object... params) throws SQLException {
		for (int i = 0; i < params.length; i++) {
			ps.setObject(i + 1, params[i]);
		}
	}

	private static void rollback(Connection conn) {
		if (conn == null) {
			return;
		}
		try {
			if (!conn.getAutoCommit()) {
				conn.rollback();
			}
		} catch (SQLException e) {
			classLogger.error("Collaboration rollback failed", e);
		}
	}

	public static void loadCollaborationDatabase() throws Exception {
		IRDBMSEngine collaborationDb = SystemEngineRegistry.getCollaborationDb();
		CollaborationOwlCreator owlCreator = new CollaborationOwlCreator(collaborationDb.getQueryUtil());
		if (owlCreator.needsRemake(collaborationDb)) {
			owlCreator.remakeOwl(collaborationDb);
		}
		initialize(owlCreator.getDBSchema());
		initialized = true;
		// topic notes and thread facts live in BRAIN_MEMORY now; rows left behind move
		// on the next boot
		try {
			BrainMemoryMigration.run();
		} catch (RuntimeException e) {
			classLogger.error("Moving topic notes and thread facts into Brain memory failed; retrying next boot", e);
		}
		// a work item's one chat lived in WORK_TASK.ROOM_ID; any left there move on the
		// next boot
		try {
			WorkTaskRoomMigration.run();
		} catch (RuntimeException e) {
			classLogger.error("Moving work item chats into WORK_TASK_ROOM failed; retrying next boot", e);
		}
		if (CollaborationUtils.brainEnabled()) {
			// Work Brain raised from routine results before imports kept them out; nothing
			// matches once it is done
			try {
				BrainMailImport.dismissRoutineResultWork();
			} catch (RuntimeException e) {
				classLogger.error("Dismissing Work raised from routine results failed; retrying next boot", e);
			}
			BrainMailWebhook.startRenewals();
			BrainSync.startSchedule();
		}
	}

	/**
	 * Determine if the collaboration db is present.
	 *
	 * @return
	 */
	public static boolean isInitalized() {
		return CollaborationDbUtils.initialized;
	}

	private static void initialize(List<Pair<String, List<Pair<String, String>>>> dbSchema) throws Exception {
		IRDBMSEngine collaborationDb = SystemEngineRegistry.getCollaborationDb();
		Connection conn = collaborationDb.getConnection();
		try {
			// create the tables and columns from the OWL creator schema
			AbstractOwlCreator.syncSchema(collaborationDb, conn, dbSchema);
			// A single routine of each kind per owner is required for atomic schedule saves
			// and run claims.
			var queryUtil = collaborationDb.getQueryUtil();
			for (String routineTable : List.of("WORK_INBOX_ROUTINE", "WORK_AGENDA_ROUTINE", "WORK_EXPENSE_ROUTINE",
					"WORK_EVENT_PLANNING_ROUTINE", "WORK_WIKI_ROUTINE")) {
				String routineIndex = routineTable + "_OWNER_UNIQUE";
				if (queryUtil.allowIfExistsIndexSyntax() || !queryUtil.indexExists(collaborationDb, routineIndex,
						routineTable, collaborationDb.getDatabase(), collaborationDb.getSchema())) {
					String sql = queryUtil.allowIfExistsIndexSyntax()
							? queryUtil.createIndexIfNotExists(routineIndex, routineTable,
									List.of("OWNER_ID", "OWNER_TYPE"))
							: queryUtil.createIndex(routineIndex, routineTable, List.of("OWNER_ID", "OWNER_TYPE"));
					try (Statement statement = conn.createStatement()) {
						statement.execute(sql.replaceFirst("(?i)CREATE INDEX", "CREATE UNIQUE INDEX"));
					}
				}
			}
			// Link ids are deterministic, and the database constraint closes the race between server instances.
			BrainTopicLinks.deduplicate(conn);
			String topicLinkIndex = "BRAIN_TOPIC_LINK_LINK_UNIQUE";
			if (queryUtil.allowIfExistsIndexSyntax() || !queryUtil.indexExists(collaborationDb, topicLinkIndex,
					"BRAIN_TOPIC_LINK", collaborationDb.getDatabase(), collaborationDb.getSchema())) {
				String sql = queryUtil.allowIfExistsIndexSyntax()
						? queryUtil.createIndexIfNotExists(topicLinkIndex, "BRAIN_TOPIC_LINK",
								List.of("OWNER_ID", "OWNER_TYPE", "LINK_ID"))
						: queryUtil.createIndex(topicLinkIndex, "BRAIN_TOPIC_LINK",
								List.of("OWNER_ID", "OWNER_TYPE", "LINK_ID"));
				try (Statement statement = conn.createStatement()) {
					statement.execute(sql.replaceFirst("(?i)CREATE INDEX", "CREATE UNIQUE INDEX"));
				}
			}
			// syncSchema only adds columns; a role defaults to the job title (VARCHAR 255)
			widenColumn(collaborationDb, conn, "BRAIN_TOPIC_PERSON", "ROLE_LABEL", 255);
			// a topic's short name defaults to its name (VARCHAR 255)
			widenColumn(collaborationDb, conn, "BRAIN_TOPIC", "SHORT_NAME", 255);

			AbstractOwlCreator.syncIndexes(collaborationDb, conn, List.of(
					// owner and sources
					OwlIndex.of("COLLAB_OWNER_OWNER_INDEX", "COLLAB_OWNER", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("COLLAB_OWNER_MS_USER_INDEX", "COLLAB_OWNER", "MS_USER_ID"),
					OwlIndex.of("SOURCE_CONNECTION_OWNER_INDEX", "SOURCE_CONNECTION", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("SOURCE_CONNECTION_SOURCE_INDEX", "SOURCE_CONNECTION", "OWNER_ID", "OWNER_TYPE",
							"SOURCE"),

					// custom routines, many per owner
					OwlIndex.of("WORK_CUSTOM_ROUTINE_OWNER_INDEX", "WORK_CUSTOM_ROUTINE", "OWNER_ID", "OWNER_TYPE",
							"ROUTINE_ID"),
					// shared routines: the sharer's by routine, and the ones a person was named in
					OwlIndex.of("WORK_ROUTINE_SHARE_OWNER_INDEX", "WORK_ROUTINE_SHARE", "OWNER_ID", "OWNER_TYPE",
							"ROUTINE_ID"),
					OwlIndex.of("WORK_ROUTINE_SHARE_RECIPIENT_INDEX", "WORK_ROUTINE_SHARE", "RECIPIENT_ID",
							"RECIPIENT_TYPE"),

					// brain: you
					OwlIndex.of("BRAIN_PROFILE_OWNER_INDEX", "BRAIN_PROFILE", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_SETTINGS_OWNER_INDEX", "BRAIN_SETTINGS", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_PERSONA_OWNER_INDEX", "BRAIN_PERSONA", "OWNER_ID", "OWNER_TYPE"),

					// brain: people
					OwlIndex.of("BRAIN_ACCOUNT_OWNER_INDEX", "BRAIN_ACCOUNT", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_ACCOUNT_ACCOUNT_ID_INDEX", "BRAIN_ACCOUNT", "OWNER_ID", "OWNER_TYPE",
							"ACCOUNT_ID"),
					OwlIndex.of("BRAIN_PERSON_OWNER_INDEX", "BRAIN_PERSON", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_PERSON_PERSON_ID_INDEX", "BRAIN_PERSON", "OWNER_ID", "OWNER_TYPE", "PERSON_ID"),
					OwlIndex.of("BRAIN_PERSON_EMAIL_NORM_INDEX", "BRAIN_PERSON", "OWNER_ID", "OWNER_TYPE",
							"EMAIL_NORM"),
					OwlIndex.of("BRAIN_PERSON_ADDRESS_OWNER_INDEX", "BRAIN_PERSON_ADDRESS", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_PERSON_ADDRESS_PERSON_ID_INDEX", "BRAIN_PERSON_ADDRESS", "OWNER_ID",
							"OWNER_TYPE", "PERSON_ID"),

					// brain: topics
					OwlIndex.of("BRAIN_TOPIC_OWNER_INDEX", "BRAIN_TOPIC", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_TOPIC_TOPIC_ID_INDEX", "BRAIN_TOPIC", "OWNER_ID", "OWNER_TYPE", "TOPIC_ID"),
					OwlIndex.of("BRAIN_TOPIC_REVIEW_OWNER_INDEX", "BRAIN_TOPIC_REVIEW", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_TOPIC_NOTE_OWNER_INDEX", "BRAIN_TOPIC_NOTE", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_TOPIC_NOTE_TOPIC_ID_INDEX", "BRAIN_TOPIC_NOTE", "OWNER_ID", "OWNER_TYPE",
							"TOPIC_ID"),
					OwlIndex.of("BRAIN_TOPIC_PERSON_OWNER_INDEX", "BRAIN_TOPIC_PERSON", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_TOPIC_PERSON_TOPIC_ID_INDEX", "BRAIN_TOPIC_PERSON", "OWNER_ID", "OWNER_TYPE",
							"TOPIC_ID"),
					OwlIndex.of("BRAIN_TOPIC_PERSON_PERSON_ID_INDEX", "BRAIN_TOPIC_PERSON", "OWNER_ID", "OWNER_TYPE",
							"PERSON_ID"),
					OwlIndex.of("BRAIN_TOPIC_ROOM_ROOM_ID_INDEX", "BRAIN_TOPIC_ROOM", "OWNER_ID", "OWNER_TYPE",
							"ROOM_ID"),
					OwlIndex.of("BRAIN_TOPIC_ROOM_TOPIC_ID_INDEX", "BRAIN_TOPIC_ROOM", "OWNER_ID", "OWNER_TYPE",
							"TOPIC_ID"),
					OwlIndex.of("BRAIN_TOPIC_FOLDER_TOPIC_ID_INDEX", "BRAIN_TOPIC_FOLDER", "OWNER_ID", "OWNER_TYPE",
							"TOPIC_ID"),
					OwlIndex.of("BRAIN_TOPIC_FOLDER_FOLDER_ID_INDEX", "BRAIN_TOPIC_FOLDER", "OWNER_ID", "OWNER_TYPE",
							"FOLDER_ID"),
					OwlIndex.of("BRAIN_TOPIC_FILE_TOPIC_ID_INDEX", "BRAIN_TOPIC_FILE", "OWNER_ID", "OWNER_TYPE",
							"TOPIC_ID"),
					OwlIndex.of("BRAIN_TOPIC_LINK_TOPIC_ID_INDEX", "BRAIN_TOPIC_LINK", "OWNER_ID", "OWNER_TYPE",
							"TOPIC_ID"),
					OwlIndex.of("BRAIN_TOPIC_LINK_LINK_ID_INDEX", "BRAIN_TOPIC_LINK", "OWNER_ID", "OWNER_TYPE",
							"LINK_ID"),
					OwlIndex.of("BRAIN_MAIL_FOLDER_OWNER_INDEX", "BRAIN_MAIL_FOLDER", "OWNER_ID", "OWNER_TYPE"),

					// brain: threads
					OwlIndex.of("BRAIN_THREAD_OWNER_INDEX", "BRAIN_THREAD", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_THREAD_THREAD_ID_INDEX", "BRAIN_THREAD", "OWNER_ID", "OWNER_TYPE", "THREAD_ID"),
					OwlIndex.of("BRAIN_THREAD_THREAD_KEY_INDEX", "BRAIN_THREAD", "OWNER_ID", "OWNER_TYPE",
							"THREAD_KEY"),
					OwlIndex.of("BRAIN_THREAD_TOPIC_OWNER_INDEX", "BRAIN_THREAD_TOPIC", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_THREAD_TOPIC_REJECTION_INDEX", "BRAIN_THREAD_TOPIC_REJECTION", "OWNER_ID",
							"OWNER_TYPE", "THREAD_ID", "TOPIC_ID"),
					OwlIndex.of("BRAIN_THREAD_TOPIC_THREAD_ID_INDEX", "BRAIN_THREAD_TOPIC", "OWNER_ID", "OWNER_TYPE",
							"THREAD_ID"),
					OwlIndex.of("BRAIN_THREAD_TOPIC_TOPIC_ID_INDEX", "BRAIN_THREAD_TOPIC", "OWNER_ID", "OWNER_TYPE",
							"TOPIC_ID"),
					OwlIndex.of("BRAIN_THREAD_PARTICIPANT_OWNER_INDEX", "BRAIN_THREAD_PARTICIPANT", "OWNER_ID",
							"OWNER_TYPE"),
					OwlIndex.of("BRAIN_THREAD_PARTICIPANT_THREAD_ID_INDEX", "BRAIN_THREAD_PARTICIPANT", "OWNER_ID",
							"OWNER_TYPE", "THREAD_ID"),
					OwlIndex.of("BRAIN_THREAD_PARTICIPANT_PERSON_ID_INDEX", "BRAIN_THREAD_PARTICIPANT", "OWNER_ID",
							"OWNER_TYPE", "PERSON_ID"),
					OwlIndex.of("BRAIN_THREAD_ALIAS_THREAD_ID_INDEX", "BRAIN_THREAD_ALIAS", "OWNER_ID", "OWNER_TYPE",
							"THREAD_ID"),
					OwlIndex.of("BRAIN_THREAD_ROOM_ROOM_ID_INDEX", "BRAIN_THREAD_ROOM", "OWNER_ID", "OWNER_TYPE",
							"ROOM_ID"),
					OwlIndex.of("BRAIN_THREAD_ROOM_THREAD_ID_INDEX", "BRAIN_THREAD_ROOM", "OWNER_ID", "OWNER_TYPE",
							"THREAD_ID"),
					OwlIndex.of("BRAIN_MESSAGE_OWNER_INDEX", "BRAIN_MESSAGE", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_MESSAGE_MESSAGE_KEY_INDEX", "BRAIN_MESSAGE", "OWNER_ID", "OWNER_TYPE",
							"MESSAGE_KEY"),
					OwlIndex.of("BRAIN_MESSAGE_THREAD_ID_INDEX", "BRAIN_MESSAGE", "OWNER_ID", "OWNER_TYPE",
							"THREAD_ID"),

					// brain: control
					OwlIndex.of("BRAIN_RULE_OWNER_INDEX", "BRAIN_RULE", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_RULE_RULE_ID_INDEX", "BRAIN_RULE", "OWNER_ID", "OWNER_TYPE", "RULE_ID"),
					OwlIndex.of("BRAIN_REVIEW_OWNER_INDEX", "BRAIN_REVIEW", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_REVIEW_REVIEW_ID_INDEX", "BRAIN_REVIEW", "OWNER_ID", "OWNER_TYPE", "REVIEW_ID"),
					OwlIndex.of("BRAIN_CHANGE_OWNER_INDEX", "BRAIN_CHANGE", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_CHANGE_ENTITY_INDEX", "BRAIN_CHANGE", "OWNER_ID", "OWNER_TYPE", "ENTITY_TYPE",
							"ENTITY_ID"),

					// brain: memory
					OwlIndex.of("BRAIN_MEMORY_OWNER_INDEX", "BRAIN_MEMORY", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("BRAIN_MEMORY_MEMORY_ID_INDEX", "BRAIN_MEMORY", "OWNER_ID", "OWNER_TYPE", "MEMORY_ID"),
					OwlIndex.of("BRAIN_MEMORY_LINK_MEMORY_ID_INDEX", "BRAIN_MEMORY_LINK", "OWNER_ID", "OWNER_TYPE",
							"MEMORY_ID"),
					OwlIndex.of("BRAIN_MEMORY_LINK_REF_INDEX", "BRAIN_MEMORY_LINK", "OWNER_ID", "OWNER_TYPE",
							"REF_TYPE", "REF_ID"),
					OwlIndex.of("BRAIN_MEMORY_SCAN_ROOM_INDEX", "BRAIN_MEMORY_SCAN", "OWNER_ID", "OWNER_TYPE",
							"ROOM_ID"),

					// work
					OwlIndex.of("WORK_ITEM_OWNER_INDEX", "WORK_ITEM", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("WORK_ITEM_ITEM_ID_INDEX", "WORK_ITEM", "OWNER_ID", "OWNER_TYPE", "ITEM_ID"),
					OwlIndex.of("WORK_ITEM_THREAD_ID_INDEX", "WORK_ITEM", "OWNER_ID", "OWNER_TYPE", "THREAD_ID"),
					OwlIndex.of("WORK_ITEM_DEDUPE_KEY_INDEX", "WORK_ITEM", "OWNER_ID", "OWNER_TYPE", "DEDUPE_KEY"),
					OwlIndex.of("WORK_ITEM_HISTORY_OWNER_INDEX", "WORK_ITEM_HISTORY", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("WORK_ITEM_HISTORY_ITEM_ID_INDEX", "WORK_ITEM_HISTORY", "OWNER_ID", "OWNER_TYPE",
							"ITEM_ID"),
					OwlIndex.of("WORK_OPEN_ROOM_OWNER_INDEX", "WORK_OPEN_ROOM", "OWNER_ID", "OWNER_TYPE"),
					OwlIndex.of("WORK_THREAD_STEP_THREAD_ID_INDEX", "WORK_THREAD_STEP", "OWNER_ID", "OWNER_TYPE",
							"THREAD_ID"),
					OwlIndex.of("WORK_THREAD_FACT_THREAD_ID_INDEX", "WORK_THREAD_FACT", "OWNER_ID", "OWNER_TYPE",
							"THREAD_ID"),
					OwlIndex.of("WORK_OPEN_ROOM_THREAD_ID_INDEX", "WORK_OPEN_ROOM", "OWNER_ID", "OWNER_TYPE",
							"THREAD_ID"),
					OwlIndex.of("WORK_THREAD_STEP_TASK_ID_INDEX", "WORK_THREAD_STEP", "OWNER_ID", "OWNER_TYPE",
							"TASK_ID"),

					// work items
					OwlIndex.of("WORK_TASK_TASK_ID_INDEX", "WORK_TASK", "OWNER_ID", "OWNER_TYPE", "TASK_ID"),
					OwlIndex.of("WORK_TASK_TOPIC_TASK_ID_INDEX", "WORK_TASK_TOPIC", "OWNER_ID", "OWNER_TYPE",
							"TASK_ID"),
					OwlIndex.of("WORK_TASK_TOPIC_TOPIC_ID_INDEX", "WORK_TASK_TOPIC", "OWNER_ID", "OWNER_TYPE",
							"TOPIC_ID"),
					OwlIndex.of("WORK_TASK_THREAD_TASK_ID_INDEX", "WORK_TASK_THREAD", "OWNER_ID", "OWNER_TYPE",
							"TASK_ID"),
					OwlIndex.of("WORK_TASK_THREAD_THREAD_ID_INDEX", "WORK_TASK_THREAD", "OWNER_ID", "OWNER_TYPE",
							"THREAD_ID"),
					OwlIndex.of("WORK_TASK_ROOM_TASK_ID_INDEX", "WORK_TASK_ROOM", "OWNER_ID", "OWNER_TYPE",
							"TASK_ID"),
					OwlIndex.of("WORK_TASK_ROOM_ROOM_ID_INDEX", "WORK_TASK_ROOM", "OWNER_ID", "OWNER_TYPE",
							"ROOM_ID"),
					OwlIndex.of("WORK_TASK_UPDATE_TASK_ID_INDEX", "WORK_TASK_UPDATE", "OWNER_ID", "OWNER_TYPE",
							"TASK_ID"),
					OwlIndex.of("WORK_CANDIDATE_THREAD_ID_INDEX", "WORK_CANDIDATE", "OWNER_ID", "OWNER_TYPE",
							"THREAD_ID"),
					OwlIndex.of("WORK_STEP_EVIDENCE_STEP_ID_INDEX", "WORK_STEP_EVIDENCE", "OWNER_ID", "OWNER_TYPE",
							"STEP_ID"),
					OwlIndex.of("WORK_TWIN_COPY_COPY_ID_INDEX", "WORK_TWIN_COPY", "OWNER_ID", "OWNER_TYPE",
							"COPY_ID")));

			if (!conn.getAutoCommit()) {
				conn.commit();
			}
		} finally {
			if (conn != null && collaborationDb.isConnectionPooling()) {
				conn.close();
			}
		}
	}

	// grows a VARCHAR column created narrower by an earlier schema; never shrinks
	// one
	private static void widenColumn(IRDBMSEngine db, Connection conn, String table, String column, int size)
			throws SQLException {
		Integer current = null;
		for (String[] name : new String[][] { { table, column }, { table.toLowerCase(), column.toLowerCase() } }) {
			try (ResultSet rs = conn.getMetaData().getColumns(db.getDatabase(), db.getSchema(), name[0], name[1])) {
				if (rs.next()) {
					current = rs.getInt("COLUMN_SIZE");
					break;
				}
			}
		}
		if (current == null || current >= size) {
			return;
		}
		String type = "VARCHAR(" + size + ")";
		String sql = db.getQueryUtil().getDbType() == RdbmsTypeEnum.POSTGRES
				? "ALTER TABLE " + table + " ALTER COLUMN " + column + " TYPE " + type
				: db.getQueryUtil().modColumnType(table, column, type);
		classLogger.info("Widening {}.{} from VARCHAR({}) to {}", table, column, current, type);
		try (Statement stmt = conn.createStatement()) {
			stmt.execute(sql);
		}
	}

	/**
	 * Runs an internal non-streaming model ask isolated from any active RunAgent
	 * or Pixel job stream on {@link ThreadStore} so thinking and JSON deltas
	 * never leak into a caller's chat room SSE stream.
	 */
	static String isolatedAsk(IModelEngine model, User user, String prompt, String instructions,
			Map<String, Object> params) {
		Map<String, Object> callParams = params == null ? new LinkedHashMap<>() : new LinkedHashMap<>(params);
		callParams.put("stream", Boolean.FALSE);
		Insight insight = new Insight();
		insight.setUser(user);
		String previousJobId = ThreadStore.getJobId();
		ThreadStore.setJobId(null);
		try {
			return model.ask(prompt, instructions, insight, callParams).getStringResponse();
		} finally {
			ThreadStore.setJobId(previousJobId);
		}
	}
}
