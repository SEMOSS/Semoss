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
package prerna.engine.logging;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.utils.LoginFilters;
import prerna.date.SemossDate;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.owl.AbstractOwlCreator;
import prerna.engine.impl.owl.AbstractOwlCreator.OwlIndex;
import prerna.logging.LogActivityRecord;
import prerna.logging.SecurityAuditLogsJDBCAppender;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.util.ConnectionUtils;
import prerna.util.QueryExecutionUtility;
import prerna.util.QueryExecutionUtility.JdbcStage;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.sql.AbstractSqlQueryUtil;

public class AuditLogsDbUtils {

	private static final Logger classLogger = LogManager.getLogger(AuditLogsDbUtils.class);

	/**
	 * Sentinel roomId value meaning "only logs where ROOM_ID IS NULL" (activity not
	 * tied to any room)
	 */
	public static final String NULL_ROOM_ID = "null";

	static boolean initialized = false;

	private AuditLogsDbUtils() {

	}

	public static void loadAuditLogsDatabase() throws Exception {
		IRDBMSEngine auditLogsDb = SystemEngineRegistry.getAuditLogsDb();
		initEngineAsAuditDatabase(auditLogsDb);
		initialized = true;
	}

	/**
	 * 
	 * @return
	 */
	public static boolean isInitalized() {
		return initialized;
	}

	/**
	 * Transform any RDBMS engine into an audit logs database
	 * 
	 * @param auditLogsDb
	 * @throws Exception
	 */
	public static synchronized void initEngineAsAuditDatabase(IRDBMSEngine auditLogsDb) throws Exception {
		AuditLogsDbOwlCreator owlCreator = new AuditLogsDbOwlCreator(auditLogsDb.getQueryUtil());
		if (owlCreator.needsRemake(auditLogsDb)) {
			owlCreator.remakeOwl(auditLogsDb);
		}

		QueryExecutionUtility.writeInStages(auditLogsDb,
				new JdbcStage("tables", "Creating the audit log tables, columns and indexes", conn -> {
					// create the tables and columns from the OWL creator schema
					AbstractOwlCreator.syncSchema(auditLogsDb, conn, owlCreator.getDBSchema());

					// create the indexes on the tables; the LOG_ID indexes let the appenders find
					// the rows a write stored before it failed, so a retry never stores a row twice
					AbstractOwlCreator.syncIndexes(auditLogsDb, conn,
							List.of(OwlIndex.of("AUDIT_LOGS__LOG_ID_INDEX", "AUDIT_LOGS", "LOG_ID"),
									OwlIndex.of("SERVER_LOGS__LOG_ID_INDEX", "SERVER_LOGS", "LOG_ID"),
									OwlIndex.of("AUDIT_LOGS__REQUEST_ID_INDEX", "AUDIT_LOGS", "REQUEST_ID"),
									OwlIndex.of("AUDIT_LOGS__PROJECT_TS_INDEX", "AUDIT_LOGS", "PROJECT_ID", "LOG_TIMESTAMP"),
									OwlIndex.of("AUDIT_LOGS__USER_TS_INDEX", "AUDIT_LOGS", "USER_ID", "LOG_TIMESTAMP"),
									OwlIndex.of("AUDIT_LOGS__ENGINE_TS_INDEX", "AUDIT_LOGS", "ENGINE_ID", "LOG_TIMESTAMP"),
									OwlIndex.of("AUDIT_LOGS__SESSION_ID_INDEX", "AUDIT_LOGS", "SESSION_ID"),
									OwlIndex.of("AUDIT_LOGS__ROOM_ID_INDEX", "AUDIT_LOGS", "ROOM_ID"),
									OwlIndex.of("SECURITY_AUDIT_LOGS__NODE_TS_INDEX", "SECURITY_AUDIT_LOGS", "NODE_ID",
											"LOG_TIMESTAMP"),
									OwlIndex.of("SECURITY_AUDIT_LOGS__ACTOR_TS_INDEX", "SECURITY_AUDIT_LOGS", "ACTOR_USER_ID",
											"LOG_TIMESTAMP"),
									OwlIndex.of("SECURITY_AUDIT_LOGS__EVENT_TS_INDEX", "SECURITY_AUDIT_LOGS", "EVENT_TYPE",
											"LOG_TIMESTAMP"),
									OwlIndex.of("SECURITY_AUDIT_LOGS__TARGET_INDEX", "SECURITY_AUDIT_LOGS", "TARGET_TYPE",
											"TARGET_ID"),
									OwlIndex.of("SECURITY_AUDIT_LOGS__REQUEST_ID_INDEX", "SECURITY_AUDIT_LOGS", "REQUEST_ID")));
				}));
	}

	/**
	 * Delete SECURITY_AUDIT_LOGS rows older than the retention window
	 * ({@link Utility#getSecurityAuditLogsRetentionDays()}). A value <= 0 (the
	 * default) means no retention policy is configured, so this is a no-op -
	 * callers must opt in. Does not touch AUDIT_LOGS or SERVER_LOGS, which have
	 * their own (currently unset) retention story.
	 *
	 * @return the number of rows deleted, or -1 if retention is not configured /
	 *         the audit database is not enabled
	 */
	public static int purgeExpiredSecurityAuditLogs() {
		if (!Utility.isSecurityAuditLogsEnabled()) {
			return -1;
		}
		int retentionDays = Utility.getSecurityAuditLogsRetentionDays();
		if (retentionDays <= 0) {
			return -1;
		}

		IRDBMSEngine auditLogsDb = SystemEngineRegistry.getAuditLogsDb();
		if (auditLogsDb == null) {
			classLogger.warn("Audit logs database has not been initialized yet - cannot purge security audit logs");
			return -1;
		}

		Timestamp cutoff = Timestamp.from(java.time.Instant.now().minus(retentionDays, ChronoUnit.DAYS));
		String deleteSql = "DELETE FROM SECURITY_AUDIT_LOGS WHERE LOG_TIMESTAMP < ?";

		Connection conn = null;
		java.sql.PreparedStatement stmt = null;
		try {
			conn = auditLogsDb.getConnection();
			stmt = conn.prepareStatement(deleteSql);
			stmt.setTimestamp(1, cutoff);
			int deleted = stmt.executeUpdate();
			if (!conn.getAutoCommit()) {
				conn.commit();
			}
			if (deleted > 0) {
				classLogger.info("Purged {} SECURITY_AUDIT_LOGS row(s) older than {} day(s) (before {})", deleted,
						retentionDays, cutoff);
			}
			return deleted;
		} catch (SQLException e) {
			classLogger.error("Failed to purge expired security audit logs", e);
			return -1;
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(auditLogsDb, conn, stmt, null);
		}
	}

	/**
	 * Verify the tamper-evident hash chain for one writer node's
	 * SECURITY_AUDIT_LOGS rows. Each row's ROW_HASH should equal
	 * {@code SecurityAuditLogsJDBCAppender.computeRowHash} applied to its own
	 * fields and the immediately preceding row's ROW_HASH (its PREV_HASH). A
	 * break means a row for that node was altered, deleted, or reordered since it
	 * was written.
	 *
	 * @param nodeId the writer node to verify (the appender's NODE_ID column);
	 *               each node has its own independent chain, so nodes must be
	 *               checked one at a time
	 * @return the LOG_IDs of rows whose stored ROW_HASH does not match a
	 *         recomputation, in ascending LOG_TIMESTAMP order (empty if the chain
	 *         is intact, including when there are no rows for this node)
	 */
	public static List<String> verifySecurityAuditLogChain(String nodeId) {
		IRDBMSEngine auditLogsDb = SystemEngineRegistry.getAuditLogsDb();
		if (auditLogsDb == null) {
			throw new IllegalStateException("Audit logs database has not been initialized yet");
		}

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SECURITY_AUDIT_LOGS__LOG_ID"));
		qs.addSelector(new QueryColumnSelector("SECURITY_AUDIT_LOGS__PREV_HASH"));
		qs.addSelector(new QueryColumnSelector("SECURITY_AUDIT_LOGS__ROW_HASH"));
		qs.addSelector(new QueryColumnSelector("SECURITY_AUDIT_LOGS__EVENT_TYPE"));
		qs.addSelector(new QueryColumnSelector("SECURITY_AUDIT_LOGS__IS_SUCCESS"));
		qs.addSelector(new QueryColumnSelector("SECURITY_AUDIT_LOGS__ACTOR_USER_ID"));
		qs.addSelector(new QueryColumnSelector("SECURITY_AUDIT_LOGS__TARGET_TYPE"));
		qs.addSelector(new QueryColumnSelector("SECURITY_AUDIT_LOGS__TARGET_ID"));
		qs.addSelector(new QueryColumnSelector("SECURITY_AUDIT_LOGS__LOG_TIMESTAMP"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("SECURITY_AUDIT_LOGS__NODE_ID", "==", nodeId));
		qs.addOrderBy("SECURITY_AUDIT_LOGS__LOG_TIMESTAMP", "asc");

		List<Map<String, Object>> rows = QueryExecutionUtility.flushRsToMap(auditLogsDb, qs);
		List<String> brokenLogIds = new ArrayList<>();
		for (Map<String, Object> row : rows) {
			String prevHash = getOrDefault(row.get("PREV_HASH"), "");
			String storedRowHash = getOrDefault(row.get("ROW_HASH"), "");
			// LOG_TIMESTAMP reads back as a SemossDate, not the java.sql.Timestamp it was
			// written as - the appender hashes epoch millis precisely so both
			// representations agree; see SecurityAuditLogsJDBCAppender.computeRowHash
			Object rawTimestamp = row.get("LOG_TIMESTAMP");
			String timestampMillis = (rawTimestamp instanceof SemossDate)
					? String.valueOf(Utility.getSqlTimestampUTC((SemossDate) rawTimestamp).getTime())
					: "";
			String recomputed = SecurityAuditLogsJDBCAppender.computeRowHash(prevHash,
					getOrDefault(row.get("LOG_ID"), ""), getOrDefault(row.get("EVENT_TYPE"), ""),
					String.valueOf(row.get("IS_SUCCESS")), getOrDefault(row.get("ACTOR_USER_ID"), ""),
					getOrDefault(row.get("TARGET_TYPE"), ""), getOrDefault(row.get("TARGET_ID"), ""), timestampMillis);
			if (!recomputed.equals(storedRowHash)) {
				brokenLogIds.add(getOrDefault(row.get("LOG_ID"), ""));
			}
		}
		return brokenLogIds;
	}

	/**
	 * Reads a page of audit log rows, newest first.
	 * 
	 * @param userId    scope the rows to this user's logs (empty for no scoping)
	 * @param userType  that user's login type, or null to match the id under any
	 *                  login type
	 * @param projectId
	 * @param engineId
	 * @param dateTime
	 * @param roomId
	 * @param sessionId
	 * @param offset
	 * @param limit
	 * @return
	 * @throws SQLException
	 */
	public static List<LogActivityRecord> getAuditLogsTimeLineData(String userId, String userType, String projectId,
			String engineId, SemossDate startDate, SemossDate endDate, String roomId, String sessionId, int limit,
			int offset, List<String> methodNames, List<String> engineTypes, List<String> accessReasons,
			String searchTerm) throws SQLException {
		IRDBMSEngine auditLogsDb = SystemEngineRegistry.getAuditLogsDb();
		AbstractSqlQueryUtil queryUtil = auditLogsDb.getQueryUtil();

		// step 1: fetch the page of rows. No subquery join - aggregation is deferred
		// to step 2 so it only runs over the REQUEST_IDs we actually return.
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__REQUEST_ID"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__ENGINE_NAME"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__ENGINE_TYPE"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__METHOD_NAME"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__REQUEST"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__RESPONSE"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__NUMBER_OF_TOKENS_IN_PROMPT"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__NUMBER_OF_TOKENS_IN_RESPONSE"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__IS_SUCCESS"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__USER_NAME"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__USER_ID"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__SESSION_ID"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__SPAN_ID"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__LOG_TIMESTAMP"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__REQUEST_START_TIME"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__RESPONSE_END_TIME"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__GUARDRAIL_ACTION"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__NUMBER_OF_CACHE_READ_TOKENS"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__NUMBER_OF_CACHE_CREATION_TOKENS"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__BILLED_SOURCE_TYPE"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__BILLED_SUBJECT_ID"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__BILLED_SUBJECT_TYPE"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__ACCESS_REASON"));
		qs.addSelector(new QueryColumnSelector("AUDIT_LOGS__ACCESS_DETAILS"));

		addStartDateEndDateFitler(qs, "AUDIT_LOGS__LOG_TIMESTAMP", startDate, endDate);
		addUserFilter(qs, userId, userType);
		addFilter(qs, "AUDIT_LOGS__PROJECT_ID", "==", projectId);
		addFilter(qs, "AUDIT_LOGS__ENGINE_ID", "==", engineId);
		addRoomIdFilter(qs, roomId);
		addFilter(qs, "AUDIT_LOGS__SESSION_ID", "==", sessionId);
		addMultiValueFilter(qs, "AUDIT_LOGS__METHOD_NAME", methodNames);
		addMultiValueFilter(qs, "AUDIT_LOGS__ENGINE_TYPE", engineTypes);
		addMultiValueFilter(qs, "AUDIT_LOGS__ACCESS_REASON", accessReasons);
		addGlobalSearchFilter(queryUtil, qs, searchTerm);

		qs.addOrderBy("AUDIT_LOGS__LOG_TIMESTAMP", "desc");
		// pagination
		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}

		List<Map<String, Object>> pageRows = QueryExecutionUtility.flushRsToMap(auditLogsDb, qs);
		if (pageRows.isEmpty()) {
			return Collections.emptyList();
		}

		List<LogActivityRecord> activityList = new ArrayList<>(pageRows.size());
		for (Map<String, Object> map : pageRows) {
			String requestId = getOrDefault(map.get("REQUEST_ID"), "");
			// each row carries its own operation timing - do NOT aggregate across the
			// request, otherwise every row (input guardrail, model call, output
			// guardrail) would show the same request-wide start/end/latency
			String startTime = toUtcIso(map.get("REQUEST_START_TIME"));
			String endTime = toUtcIso(map.get("RESPONSE_END_TIME"));
			long latency = latencyMillis(map.get("REQUEST_START_TIME"), map.get("RESPONSE_END_TIME"));

			String request = getOrDefault(map.get("REQUEST"), "");
			String response = getOrDefault(map.get("RESPONSE"), "");
			String engineName = getOrDefault(map.get("ENGINE_NAME"), null);
			String engineType = getOrDefault(map.get("ENGINE_TYPE"), null);
			boolean status = map.get("IS_SUCCESS") instanceof Boolean && (Boolean) map.get("IS_SUCCESS");
			int promptTokens = getIntValue(map.get("NUMBER_OF_TOKENS_IN_PROMPT"));
			int responseTokens = getIntValue(map.get("NUMBER_OF_TOKENS_IN_RESPONSE"));
			int tokens = promptTokens + responseTokens;
			String methodName = getOrDefault(map.get("METHOD_NAME"), "");
			String userNameFromRow = getOrDefault(map.get("USER_NAME"), null);
			String userIdFromRow = getOrDefault(map.get("USER_ID"), null);
			String sessionIdFromRow = getOrDefault(map.get("SESSION_ID"), null);
			String spanIdFromRow = getOrDefault(map.get("SPAN_ID"), null);
			String logTimestamp = toUtcIso(map.get("LOG_TIMESTAMP"));
			String guardrailAction = getOrDefault(map.get("GUARDRAIL_ACTION"), null);
			int cacheReadTokens = getIntValue(map.get("NUMBER_OF_CACHE_READ_TOKENS"));
			int cacheCreationTokens = getIntValue(map.get("NUMBER_OF_CACHE_CREATION_TOKENS"));
			String billedSourceType = getOrDefault(map.get("BILLED_SOURCE_TYPE"), null);
			String billedSubjectId = getOrDefault(map.get("BILLED_SUBJECT_ID"), null);
			String billedSubjectType = getOrDefault(map.get("BILLED_SUBJECT_TYPE"), null);
			String accessReason = getOrDefault(map.get("ACCESS_REASON"), null);
			String accessDetails = getOrDefault(map.get("ACCESS_DETAILS"), null);

			activityList.add(new LogActivityRecord(requestId, startTime, endTime, request, response, tokens, latency,
					status, engineName, engineType, methodName, userNameFromRow, userIdFromRow, sessionIdFromRow,
					spanIdFromRow, logTimestamp, guardrailAction, cacheReadTokens, cacheCreationTokens, promptTokens,
					responseTokens, billedSourceType, billedSubjectId, billedSubjectType, accessReason, accessDetails));

		}
		return activityList;
	}

	/**
	 * Latency in milliseconds for a single row, computed from its own raw
	 * REQUEST_START_TIME and RESPONSE_END_TIME. Returns 0 if either is missing or
	 * the end precedes the start.
	 *
	 * @param startObj the row's REQUEST_START_TIME value
	 * @param endObj   the row's RESPONSE_END_TIME value
	 * @return latency in milliseconds (>= 0)
	 */
	private static long latencyMillis(Object startObj, Object endObj) {
		if (startObj instanceof SemossDate && endObj instanceof SemossDate) {
			Timestamp start = Utility.getSqlTimestampUTC((SemossDate) startObj);
			Timestamp end = Utility.getSqlTimestampUTC((SemossDate) endObj);
			if (start != null && end != null) {
				long millis = end.getTime() - start.getTime();
				return millis > 0 ? millis : 0L;
			}
		}
		return 0L;
	}

	// Helper Methods

	/**
	 * @param qs
	 * @param startDate
	 * @param endDate
	 */
	private static void addStartDateEndDateFitler(SelectQueryStruct qs, String column, SemossDate startDate,
			SemossDate endDate) {
		if (startDate != null) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(column, ">=", startDate));
		}
		if (endDate != null) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(column, "<=", endDate));
		}
	}

	/**
	 * 
	 * @param qs
	 * @param column
	 * @param operator
	 * @param value
	 */
	/**
	 * Keeps the logs of one login: its user id, under its login type or under no
	 * login type. A blank id adds no filter.
	 *
	 * @param qs       the query struct to add the filter to
	 * @param userId   the user id
	 * @param userType the login type, or null to match the id under any login type
	 */
	private static void addUserFilter(SelectQueryStruct qs, String userId, String userType) {
		String id = ValueUtils.trimToNull(userId);
		if (id != null) {
			qs.addExplicitFilter(LoginFilters.belongsToLogin("AUDIT_LOGS__USER_ID", "AUDIT_LOGS__USER_TYPE",
					Pair.with(id, ValueUtils.trimToNull(userType))));
		}
	}

	private static void addFilter(SelectQueryStruct qs, String column, String operator, String value) {
		if (value != null && !(value = value.trim()).isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(column, operator, value));
		}
	}

	/**
	 * Filter on ROOM_ID. The sentinel {@link #NULL_ROOM_ID} ("null") means "only
	 * rows where ROOM_ID IS NULL" - i.e. activity not tied to any room. A real id
	 * filters by equality; a blank/absent value applies no room filter (all rows).
	 *
	 * @param qs     the query struct to add the filter to
	 * @param roomId the requested room scope (real id, the "null" sentinel, or
	 *               blank)
	 */
	private static void addRoomIdFilter(SelectQueryStruct qs, String roomId) {
		if (roomId == null || (roomId = roomId.trim()).isEmpty()) {
			return;
		}
		if (NULL_ROOM_ID.equalsIgnoreCase(roomId)) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("AUDIT_LOGS__ROOM_ID", "==", null));
		} else {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("AUDIT_LOGS__ROOM_ID", "==", roomId));
		}
	}

	/**
	 * 
	 * @param qs
	 * @param column
	 * @param values
	 */
	private static void addMultiValueFilter(SelectQueryStruct qs, String column, List<String> values) {
		if (values == null || values.isEmpty()) {
			return;
		}
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(column, "==", values));
	}

	/**
	 *
	 * @param qs
	 * @param value
	 */
	private static void addGlobalSearchFilter(AbstractSqlQueryUtil queryUtil, SelectQueryStruct qs, String value) {
		if (value == null || (value = value.trim()).isEmpty()) {
			return;
		}
		// Search across the human-readable VARCHAR columns. REQUEST and RESPONSE are
		// CLOB columns and are intentionally excluded - searching/filtering on CLOB
		// columns is not portable across databases and cannot use an index.
		OrQueryFilter orFilter = new OrQueryFilter();
		orFilter.addFilter(queryUtil.getSearchRegexFilter("AUDIT_LOGS__USER_NAME", value));
		orFilter.addFilter(queryUtil.getSearchRegexFilter("AUDIT_LOGS__METHOD_NAME", value));
		orFilter.addFilter(queryUtil.getSearchRegexFilter("AUDIT_LOGS__ENGINE_NAME", value));

		qs.addExplicitFilter(orFilter);
	}

	/**
	 * Format an audit log timestamp value as an ISO-8601 UTC instant string with
	 * millisecond precision (e.g. {@code 2026-06-22T17:48:07.123Z}) - unambiguous,
	 * sortable and parseable by clients, unlike a locale-formatted Timestamp.
	 *
	 * @param dateObj the raw column value (a {@link SemossDate})
	 * @return the ISO-8601 UTC string, or null if not a date
	 */
	private static String toUtcIso(Object dateObj) {
		if (dateObj instanceof SemossDate) {
			Timestamp ts = Utility.getSqlTimestampUTC((SemossDate) dateObj);
			if (ts != null) {
				return DateTimeFormatter.ISO_INSTANT.format(ts.toInstant().truncatedTo(ChronoUnit.MILLIS));
			}
		}
		return null;
	}

	/**
	 * 
	 * @param obj
	 * @param defaultValue
	 * @return
	 */
	private static String getOrDefault(Object obj, String defaultValue) {
		return (obj != null && !obj.toString().isEmpty()) ? obj.toString() : defaultValue;
	}

	/**
	 * 
	 * @param obj
	 * @return
	 */
	private static int getIntValue(Object obj) {
		return (obj instanceof Integer) ? (Integer) obj : 0;
	}

	/**
	 * Get audit log total record count
	 * 
	 * @param userId    scope the count to this user's logs (empty for no scoping)
	 * @param userType  that user's login type, or null to match the id under any
	 *                  login type
	 * @param projectId
	 * @param engineId
	 * @param dateTime
	 * @param roomId
	 * @param sessionId
	 * @return
	 */
	public static long getAuditLogsCount(String userId, String userType, String projectId, String engineId,
			SemossDate startDate, SemossDate endDate, String roomId, String sessionId, List<String> methodNames,
			List<String> engineTypes, List<String> accessReasons, String searchTerm) {
		IRDBMSEngine auditLogsDb = SystemEngineRegistry.getAuditLogsDb();
		AbstractSqlQueryUtil queryUtil = auditLogsDb.getQueryUtil();

		SelectQueryStruct qs = new SelectQueryStruct();

		// COUNT(AUDIT_LOGS__LOG_ID) selector
		QueryFunctionSelector fSelector = new QueryFunctionSelector();
		fSelector.setAlias("total_count");
		fSelector.setFunction(QueryFunctionHelper.COUNT);
		fSelector.addInnerSelector(new QueryColumnSelector("AUDIT_LOGS__LOG_ID"));
		qs.addSelector(fSelector);
		// Apply filters dynamically
		addStartDateEndDateFitler(qs, "AUDIT_LOGS__LOG_TIMESTAMP", startDate, endDate);
		addUserFilter(qs, userId, userType);
		addFilter(qs, "AUDIT_LOGS__PROJECT_ID", "==", projectId);
		addFilter(qs, "AUDIT_LOGS__ENGINE_ID", "==", engineId);
		addRoomIdFilter(qs, roomId);
		addFilter(qs, "AUDIT_LOGS__SESSION_ID", "==", sessionId);
		addMultiValueFilter(qs, "AUDIT_LOGS__METHOD_NAME", methodNames);
		addMultiValueFilter(qs, "AUDIT_LOGS__ENGINE_TYPE", engineTypes);
		addMultiValueFilter(qs, "AUDIT_LOGS__ACCESS_REASON", accessReasons);
		addGlobalSearchFilter(queryUtil, qs, searchTerm);

		return QueryExecutionUtility.flushToLong(auditLogsDb, qs);
	}

	/**
	 * Allowlist mapping a front-end filter name to the audit log column(s) whose
	 * distinct values populate that filter's dropdown. The first column is the
	 * human-readable value and is also the one matched by the type-ahead search.
	 *
	 * Acts as the injection guard for {@link #getAuditLogFilterOptionList} - the
	 * caller's filterName never reaches the query directly, only a column resolved
	 * here does. CLOB columns (e.g. REQUEST/RESPONSE) are intentionally excluded:
	 * distinct/search on a CLOB is neither portable across databases nor indexable.
	 *
	 * @param filterName the requested filter
	 * @return the physical column(s) backing that filter
	 * @throws IllegalArgumentException if the filter is not supported
	 */
	private static String[] resolveFilterOptionColumns(String filterName) {
		switch (filterName == null ? "" : filterName.trim().toLowerCase()) {
		case "methodname":
			return new String[] { "AUDIT_LOGS__METHOD_NAME" };
		case "enginetype":
			return new String[] { "AUDIT_LOGS__ENGINE_TYPE" };
		case "user":
			return new String[] { "AUDIT_LOGS__USER_NAME", "AUDIT_LOGS__USER_ID", "AUDIT_LOGS__USER_TYPE" };
		case "roomid":
			return new String[] { "AUDIT_LOGS__ROOM_ID" };
		case "accessreason":
			return new String[] { "AUDIT_LOGS__ACCESS_REASON" };
		default:
			throw new IllegalArgumentException("Unsupported filterName '" + filterName
					+ "'. Supported values: methodName, engineType, user, roomId, accessReason");
		}
	}

	/**
	 * Return the distinct values that populate a single audit log report filter
	 * dropdown. Distinct combinations of the filter's column(s) are returned
	 * directly from the audit logs database - a user (or method/engine type) with
	 * no audit log activity simply will not appear.
	 *
	 * @param userId     scope the values to this user's logs (empty for no scoping)
	 * @param userType   that user's login type, or null to match the id under any
	 *                   login type
	 * @param projectId  scope the values to this project (empty for no scoping)
	 * @param engineId   scope the values to this engine (empty for no scoping)
	 * @param engineType scope the values to this engine type (empty for no scoping)
	 * @param filterName the dropdown to populate (methodName, engineType, user)
	 * @param search     optional type-ahead term matched against the display column
	 * @param startDate  lower bound on LOG_TIMESTAMP (null for none) - must match
	 *                   the table's date range so the options reflect the visible
	 *                   rows
	 * @param endDate    upper bound on LOG_TIMESTAMP (null for none)
	 * @param limit      max rows (<= 0 for no limit)
	 * @param offset     row offset (<= 0 for none)
	 * @return distinct rows of the filter's column(s)
	 */
	public static List<String[]> getAuditLogFilterOptionList(String userId, String userType, String projectId,
			String engineId, String engineType, String filterName, String search, SemossDate startDate,
			SemossDate endDate, int limit, int offset) {
		IRDBMSEngine auditLogsDb = SystemEngineRegistry.getAuditLogsDb();

		String[] columns = resolveFilterOptionColumns(filterName);

		// SelectQueryStruct is distinct by default, so selecting the column(s) yields
		// the unique values for the dropdown without an explicit group by
		SelectQueryStruct qs = new SelectQueryStruct();
		for (String column : columns) {
			qs.addSelector(new QueryColumnSelector(column));
		}

		// type-ahead search on the display column (always the first, non-CLOB column)
		if (search != null && !search.trim().isEmpty()) {
			qs.addExplicitFilter(auditLogsDb.getQueryUtil().getSearchRegexFilter(columns[0], search.trim()));
		}

		// scope to the same date range as the table so options match the visible rows
		addStartDateEndDateFitler(qs, "AUDIT_LOGS__LOG_TIMESTAMP", startDate, endDate);
		addUserFilter(qs, userId, userType);
		addFilter(qs, "AUDIT_LOGS__PROJECT_ID", "==", projectId);
		addFilter(qs, "AUDIT_LOGS__ENGINE_ID", "==", engineId);
		addFilter(qs, "AUDIT_LOGS__ENGINE_TYPE", "==", engineType);

		if (limit > 0) {
			qs.setLimit(limit);
		}
		if (offset > 0) {
			qs.setOffSet(offset);
		}

		return QueryExecutionUtility.flushRsToListOfStrArray(auditLogsDb, qs);
	}
}
