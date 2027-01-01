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
package prerna.reactor.agent.run;

import java.lang.reflect.Type;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.javatuples.Pair;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.om.Insight;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.reactor.agent.AgentRunContext;
import prerna.reactor.agent.AgentRunner;
import prerna.util.ConnectionUtils;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * All SQL against the {@code AGENT_RUN} table: inserts, status transitions,
 * queue queries, and the user-facing reads.
 *
 * <p>
 * The table is the durable record of a run, so some of the concurrency rules
 * are expressed here as SQL rather than as Java.
 * {@link #markRunningIfSubmitted} is the conditional update that decides which
 * node gets to execute a run, and {@link #isOldestSubmittedRunForRoom} is the
 * per-room FIFO order the worker honors before claiming anything.
 *
 * <p>
 * Reads made on a user's behalf are scoped by {@code USER_ID} and
 * {@code USER_TYPE} so one user cannot read another's runs. The two queue
 * queries the worker uses are deliberately unscoped, because the worker serves
 * every user on the node and has no caller identity of its own. So are the
 * {@code ...ForAutomation} reads, made once Automation has authorized the
 * trace, and the {@code ...ForAdmin} reads behind the admin Agent Runs page,
 * made once the reactor has checked the caller is an admin, or by a user
 * closing their own room, which keeps only their own runs.
 */
public final class AgentRunStore {

	/** Reads and writes the run's JSON columns: its request and its progress. */
	private static final Gson GSON = new Gson();
	/** A stored request, read from its JSON as a map. */
	private static final Type REQUEST_MAP_TYPE = new TypeToken<Map<String, Object>>() {
	}.getType();
	/**
	 * The columns {@link #runMapFromRow} reads: the run's own columns, its room's
	 * name, and whether its room is active.
	 */
	private static final String ACTIVITY_LOG_COLUMNS = "ar.RUN_ID, ar.PARENT_RUN_ID, ar.ROOM_ID, ar.WORKSPACE_ID, ar.MODEL_ID, "
			+ "ar.HARNESS_TYPE, ar.JOB_ID, ar.STATUS, ar.INPUT, ar.INPUT_MESSAGE_ID, ar.FINAL_OUTPUT, ar.FINAL_OUTPUT_MESSAGE_ID, "
			+ "ar.ERROR_MESSAGE, ar.PROGRESS_JSON, ar.DATE_CREATED, ar.STARTED_AT, ar.COMPLETED_AT, ar.USER_ID, ar.USER_TYPE, "
			+ "ar.QUEUE_STATE, r.ROOM_NAME, r.IS_ACTIVE AS ROOM_IS_ACTIVE";
	/**
	 * The FROM clause of the run reads: each run, with its room left joined, so a
	 * run whose room has no row is still read.
	 */
	// A room id names one room, since a ROOM row is added only when no row has
	// its id, so the join needs no login type. It also matches the user id, so a
	// run never reads another person's room.
	private static final String ACTIVITY_LOG_FROM = "FROM AGENT_RUN ar "
			+ "LEFT JOIN ROOM r ON ar.ROOM_ID = r.ROOM_ID AND ar.USER_ID = r.USER_ID";

	/**
	 * QUEUE_STATE of a waiting message the working run is taking over: set by the
	 * claim, for the moment it takes to save the message into the room.
	 */
	static final String QUEUE_CLAIMED = "CLAIMED";
	/** QUEUE_STATE of a waiting message the working run read; its row is COMPLETED. */
	static final String QUEUE_READ = "READ";
	/** QUEUE_STATE of a waiting message its sender took back; its row is CANCELLED. */
	static final String QUEUE_REMOVED = "REMOVED";
	/**
	 * Leaves out the rows of messages that never ran as a run of their own: one
	 * the working run read, one its sender removed, and one being taken over. A
	 * list of runs shows none of them; a read by run id still returns them.
	 */
	private static final String IS_OWN_RUN = "ar.QUEUE_STATE IS NULL";

	/** The statuses of a run that has not finished */
	private static final List<AgentRunStatus> ACTIVE_STATUSES = List.of(AgentRunStatus.SUBMITTED,
			AgentRunStatus.RUNNING, AgentRunStatus.INPUT_REQUIRED);
	/**
	 * When a group of runs was last active: the latest time any of them ended,
	 * started or was made
	 */
	private static final String LAST_ACTIVITY_COLUMN = "MAX(COALESCE(ar.COMPLETED_AT, ar.STARTED_AT, ar.DATE_CREATED)) "
			+ "AS LAST_ACTIVITY_AT";
	/**
	 * The runs that put a room on the admin Agent Runs page: in a room, and not a
	 * subagent run
	 */
	private static final String ROOM_ROOT_RUN_CONDITION = "ar.ROOM_ID IS NOT NULL AND ar.PARENT_RUN_ID IS NULL";
	/**
	 * Joins a child run, aliased {@code child}, to the run that started it, aliased
	 * {@code parent}: the parent's run id, and the same user id and login type. Two
	 * runs with no login type match on the id.
	 */
	private static final String CHILD_OF_PARENT_JOIN = "child.PARENT_RUN_ID = parent.RUN_ID "
			+ "AND child.USER_ID = parent.USER_ID AND (child.USER_TYPE = parent.USER_TYPE "
			+ "OR (child.USER_TYPE IS NULL AND parent.USER_TYPE IS NULL))";

	/**
	 * One row per room and user for a list of rooms with agent runs: its agent, its
	 * user's login type, how many runs it holds, how many are still going or
	 * failed, whether the room is closed, and when it started and was last active.
	 * The login type is the one any of its runs stores, since a run can have none.
	 * The two counts take the active statuses, then FAILED; the room is closed when
	 * its IS_ACTIVE is the false that follows them.
	 */
	private static final String ROOM_LIST_COLUMNS = "ar.ROOM_ID, ar.USER_ID, MAX(ar.USER_TYPE) AS USER_TYPE, "
			+ "MAX(ar.WORKSPACE_ID) AS AGENT_ID, " + "MAX(r.ROOM_NAME) AS ROOM_NAME, COUNT(*) AS RUN_COUNT, "
			+ "SUM(CASE WHEN ar.STATUS IN (?, ?, ?) THEN 1 ELSE 0 END) AS ACTIVE_RUN_COUNT, "
			+ "SUM(CASE WHEN ar.STATUS = ? THEN 1 ELSE 0 END) AS FAILED_RUN_COUNT, "
			+ "MAX(CASE WHEN r.IS_ACTIVE = ? THEN 1 ELSE 0 END) AS ROOM_CLOSED, "
			+ "MIN(ar.DATE_CREATED) AS FIRST_RUN_AT, " + LAST_ACTIVITY_COLUMN;

	/**
	 * Which rooms a list of rooms with agent runs holds: the admin Agent Runs page,
	 * or an agent's Activity tab, for its user's own.
	 *
	 * @param agentId       rooms holding a run of this agent, or null for every
	 *                      agent
	 * @param userId        rooms of this user, or null for every user
	 * @param userType      the login type of {@code userId}, or null to match the
	 *                      id under any type
	 * @param search        rooms whose name or id contains this text, in any case,
	 *                      or null for every room
	 * @param statuses      rooms holding a run in one of these statuses, or empty
	 *                      for any status
	 * @param subagentRooms whether a room holding only subagent runs is listed, as
	 *                      an agent's Activity tab lists the rooms it ran in as
	 *                      another's subagent; the admin page shows those nested in
	 *                      their parent's room instead
	 */
	public record RoomFilter(String agentId, String userId, String userType, String search,
			Set<AgentRunStatus> statuses, boolean subagentRooms) {

		/**
		 * A filter that leaves out rooms holding only subagent runs.
		 *
		 * @param agentId  rooms holding a run of this agent, or null for every agent
		 * @param userId   rooms of this user, or null for every user
		 * @param userType the login type of {@code userId}, or null to match the id
		 *                 under any type
		 * @param search   rooms whose name or id contains this text, or null
		 * @param statuses rooms holding a run in one of these statuses, or empty
		 */
		public RoomFilter(String agentId, String userId, String userType, String search, Set<AgentRunStatus> statuses) {
			this(agentId, userId, userType, search, statuses, false);
		}
	}

	/** No instances: every method is static. */
	private AgentRunStore() {

	}

	/**
	 * Records a run waiting for a worker to pick it up.
	 *
	 * @param runId    durable id of the run
	 * @param request  the submission the run is created from
	 * @param userId   owner of the run
	 * @param userType login type of the owner's {@code userId}
	 */
	public static void insertSubmitted(String runId, AgentRunRequest request, String userId, String userType) {
		insert(runId, request, userId, userType, AgentRunStatus.SUBMITTED);
	}

	/**
	 * Records a subagent run that a person, not an agent, carries out. It starts in
	 * INPUT_REQUIRED, waiting for that person's answer.
	 *
	 * @param runId    durable id of the run
	 * @param request  the submission the run is created from
	 * @param userId   owner of the run
	 * @param userType login type of the owner's {@code userId}
	 */
	// Human children start waiting; no worker ever picks them up.
	static void insertInputRequired(String runId, AgentRunRequest request, String userId, String userType) {
		insert(runId, request, userId, userType, AgentRunStatus.INPUT_REQUIRED);
	}

	/**
	 * Writes a run's row in the given status, with its request, its owner and the
	 * time it was made. Its outcome columns start empty.
	 *
	 * @param runId    durable id of the run
	 * @param request  the submission the run is created from
	 * @param userId   owner of the run
	 * @param userType login type of the owner's {@code userId}
	 * @param status   the status the run starts in
	 */
	private static void insert(String runId, AgentRunRequest request, String userId, String userType,
			AgentRunStatus status) {
		// AGENT_RUN lives in the model inference logs database
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		try {
			// Every column of the row, in the order the values are bound below
			String query = "INSERT INTO AGENT_RUN (RUN_ID, PARENT_RUN_ID, ROOM_ID, WORKSPACE_ID, MODEL_ID, HARNESS_TYPE, JOB_ID, "
					+ "STATUS, INPUT, REQUEST_JSON, INPUT_MESSAGE_ID, FINAL_OUTPUT, FINAL_OUTPUT_MESSAGE_ID, ERROR_MESSAGE, "
					+ "DATE_CREATED, STARTED_AT, COMPLETED_AT, USER_ID, USER_TYPE) "
					+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
			ps = db.getPreparedStatement(query);
			int idx = 1;
			// The run's id, then its parent run, room, agent, model and harness; a blank
			// value is stored as NULL
			ps.setString(idx++, runId);
			setNullableString(ps, idx++, request.getParentRunId());
			setNullableString(ps, idx++, request.getRoomId());
			setNullableString(ps, idx++, request.getWorkspaceId());
			setNullableString(ps, idx++, request.getEngineIdFallback());
			setNullableString(ps, idx++, request.getHarnessType());
			// The job id starts as the run id
			ps.setString(idx++, runId);
			// The starting status, then the question as asked and the whole request as
			// JSON, which a worker reads back to execute the run
			ps.setString(idx++, status.name());
			setClob(db, ps, idx++, request.getInput());
			setClob(db, ps, idx++, GSON.toJson(request.toPersistedMap()));
			// No message ids, answer or error yet
			ps.setNull(idx++, Types.VARCHAR);
			ps.setNull(idx++, Types.CLOB);
			ps.setNull(idx++, Types.VARCHAR);
			ps.setNull(idx++, Types.CLOB);
			// Made at this moment, in UTC; not started or ended yet
			ps.setTimestamp(idx++, Utility.getCurrentSqlTimestampUTC());
			ps.setNull(idx++, Types.TIMESTAMP);
			ps.setNull(idx++, Types.TIMESTAMP);
			// The owner: a user id and its login type
			setNullableString(ps, idx++, userId);
			setNullableString(ps, idx++, userType);
			// Committed at once, so other connections, such as the worker's, see it
			ps.executeUpdate();
			commitIfNeeded(ps);
		} catch (Exception e) {
			// Any failure reaches the caller as one error naming the run
			throw new IllegalStateException("Failed to create AGENT_RUN row for runId=" + runId, e);
		} finally {
			// Closes the statement and gives the pooled connection back, however it ends
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, null);
		}
	}

	/**
	 * Loads one of the caller's own runs, with its request rebuilt around the
	 * caller's insight.
	 *
	 * @param runId   the run
	 * @param insight the caller's insight
	 * @return the run, or null when the caller has no run with this id
	 * @throws SecurityException when the caller is not signed in
	 */
	public static AgentRunRecord getRun(String runId, Insight insight) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The caller's id and login type; a caller who is not signed in is refused
			Pair<String, String> user = resolveInsightUser(insight);
			// Only the caller's run: another user's run reads as missing
			String query = "SELECT RUN_ID, PARENT_RUN_ID, ROOM_ID, WORKSPACE_ID, MODEL_ID, HARNESS_TYPE, STATUS, INPUT, REQUEST_JSON, "
					+ "USER_ID, USER_TYPE, JOB_ID FROM AGENT_RUN WHERE RUN_ID = ? AND "
					+ ModelInferenceLogsUtils.ownerCondition(user);
			ps = db.getPreparedStatement(query);
			ps.setString(1, runId);
			ModelInferenceLogsUtils.bindOwner(ps, 2, user);
			rs = ps.executeQuery();
			// No run with this id for this caller
			if (!rs.next()) {
				return null;
			}
			// The stored request, rebuilt with the caller's insight
			AgentRunRequest request = requestFromRow(rs, insight);
			return new AgentRunRecord(rs.getString("RUN_ID"), rs.getString("ROOM_ID"),
					parseRunStatus(rs.getString("STATUS")), request, rs.getString("USER_ID"), rs.getString("USER_TYPE"),
					rs.getString("JOB_ID"));
		} catch (Exception e) {
			// A caller who is not signed in gets that error rather than a load failure
			if (e instanceof SecurityException) {
				throw (SecurityException) e;
			}
			throw new IllegalStateException("Failed to load AGENT_RUN row for runId=" + runId, e);
		} finally {
			// Closes the result set and statement and gives the pooled connection back
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Loads an agent run without applying the owning-user predicate.
	 *
	 * <p>
	 * This method is reserved for Automation APIs that have already verified
	 * project access and the exact persisted Automation run, node, and agent-run
	 * trace. Generic agent APIs must use {@link #getRun(String, Insight)}.
	 *
	 * @param runId   agent run identifier
	 * @param insight current Automation editor insight used to reconstruct the
	 *                request
	 * @return matching run, or {@code null} when it does not exist
	 */
	public static AgentRunRecord getRunForAutomation(String runId, Insight insight) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			// The columns of an AgentRunRecord, each read under its selector's key
			SelectQueryStruct qs = new SelectQueryStruct();
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__RUN_ID", "runId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__PARENT_RUN_ID", "parentRunId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__ROOM_ID", "roomId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__WORKSPACE_ID", "workspaceId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__MODEL_ID", "modelId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__HARNESS_TYPE", "harnessType"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__STATUS", "status"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__INPUT", "input"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__REQUEST_JSON", "requestJson"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__USER_ID", "userId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__USER_TYPE", "userType"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__JOB_ID", "jobId"));
			// Matched by the run id alone, with no user condition
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("AGENT_RUN__RUN_ID", "==", runId));

			// flushRsToMap runs the query, closes what it opened, and returns row maps
			List<Map<String, Object>> rows = QueryExecutionUtility.flushRsToMap(db, qs);
			// No run with this id
			if (rows.isEmpty()) {
				return null;
			}
			Map<String, Object> row = rows.get(0);
			// The stored request, rebuilt with the Automation editor's insight
			AgentRunRequest request = requestFromMap(row, insight);
			return new AgentRunRecord(ValueUtils.toStringOrNull(row.get("runId")),
					ValueUtils.toStringOrNull(row.get("roomId")),
					parseRunStatus(ValueUtils.toStringOrNull(row.get("status"))), request,
					ValueUtils.toStringOrNull(row.get("userId")), ValueUtils.toStringOrNull(row.get("userType")),
					ValueUtils.toStringOrNull(row.get("jobId")));
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load Automation AGENT_RUN row for runId=" + runId, e);
		}
	}

	/**
	 * Loads the details of one of the caller's own runs, as the map
	 * {@link #runMapFromRow} builds.
	 *
	 * @param runId   the run
	 * @param insight the caller's insight
	 * @return the run's details, or null when the caller has no run with this id
	 * @throws SecurityException when the caller is not signed in
	 */
	public static Map<String, Object> getRunMap(String runId, Insight insight) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The caller's id and login type; a caller who is not signed in is refused
			Pair<String, String> user = resolveInsightUser(insight);
			// The run's columns and its room's name and state, for the caller's run only
			String query = "SELECT " + ACTIVITY_LOG_COLUMNS + ", ar.REQUEST_JSON " + ACTIVITY_LOG_FROM
					+ " WHERE ar.RUN_ID = ? AND " + ModelInferenceLogsUtils.ownerCondition("ar.", user);
			ps = db.getPreparedStatement(query);
			ps.setString(1, runId);
			ModelInferenceLogsUtils.bindOwner(ps, 2, user);
			rs = ps.executeQuery();
			// No run with this id for this caller
			if (!rs.next()) {
				return null;
			}
			return runMapFromRow(rs);
		} catch (Exception e) {
			// A caller who is not signed in gets that error rather than a load failure
			if (e instanceof SecurityException) {
				throw (SecurityException) e;
			}
			throw new IllegalStateException("Failed to load AGENT_RUN details for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Loads agent-run details without applying the owning-user predicate.
	 *
	 * <p>
	 * This is the detail-map equivalent of
	 * {@link #getRunForAutomation(String, Insight)} and is only valid after
	 * Automation trace authorization succeeds.
	 *
	 * @param runId agent run identifier
	 * @return matching run details, or {@code null} when it does not exist
	 */
	public static Map<String, Object> getRunMapForAutomation(String runId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		try {
			// The run's columns, each under the key runMapFromRow gives it
			SelectQueryStruct qs = new SelectQueryStruct();
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__RUN_ID", "runId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__PARENT_RUN_ID", "parentRunId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__ROOM_ID", "roomId"));
			qs.addSelector(new QueryColumnSelector("ROOM__ROOM_NAME", "roomName"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__WORKSPACE_ID", "workspaceId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__MODEL_ID", "modelId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__HARNESS_TYPE", "harnessType"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__JOB_ID", "jobId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__STATUS", "status"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__INPUT", "input"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__INPUT_MESSAGE_ID", "inputMessageId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__FINAL_OUTPUT", "finalText"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__FINAL_OUTPUT_MESSAGE_ID", "finalOutputMessageId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__ERROR_MESSAGE", "errorMessage"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__DATE_CREATED", "dateCreated"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__STARTED_AT", "startedAt"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__COMPLETED_AT", "completedAt"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__USER_ID", "userId"));
			qs.addSelector(new QueryColumnSelector("AGENT_RUN__USER_TYPE", "userType"));
			// The room's name, through a left join on the room id and the user id, as in
			// ACTIVITY_LOG_FROM; a run with no room row is still read
			qs.addRelation("AGENT_RUN__ROOM_ID", "ROOM__ROOM_ID", "left.outer.join");
			qs.addRelation("AGENT_RUN__USER_ID", "ROOM__USER_ID", "left.outer.join");
			// Matched by the run id alone, with no user condition
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("AGENT_RUN__RUN_ID", "==", runId));

			List<Map<String, Object>> rows = QueryExecutionUtility.flushRsToMap(db, qs);
			// No run with this id
			if (rows.isEmpty()) {
				return null;
			}
			Map<String, Object> run = rows.get(0);
			// Times as strings and an empty artifact list, as runMapFromRow gives them
			run.put("dateCreated", ValueUtils.toStringOrNull(run.get("dateCreated")));
			run.put("startedAt", ValueUtils.toStringOrNull(run.get("startedAt")));
			run.put("completedAt", ValueUtils.toStringOrNull(run.get("completedAt")));
			run.put("artifacts", new ArrayList<>());
			return run;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load Automation AGENT_RUN details for runId=" + runId, e);
		}
	}

	/**
	 * Return one page of runs for an agent owned by the current user, newest first.
	 *
	 * @param insight current request insight, used to scope the query to its user
	 * @param agentId agent workspace identifier used to scope the runs
	 * @param limit   maximum number of runs to return
	 * @param offset  number of matching runs to skip
	 * @return the requested page of agent runs
	 */
	public static List<Map<String, Object>> getActivityLog(Insight insight, String agentId, long limit, long offset) {
		// The agent and the page bounds are checked before any query
		if (agentId == null || agentId.trim().isEmpty()) {
			throw new IllegalArgumentException("agentId is required");
		}
		if (limit <= 0) {
			throw new IllegalArgumentException("limit must be greater than 0");
		}
		if (offset < 0) {
			throw new IllegalArgumentException("offset must be greater than or equal to 0");
		}

		// The caller's id and login type; a caller who is not signed in is refused
		Pair<String, String> user = resolveInsightUser(insight);
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The caller's runs of this agent, newest first, RUN_ID breaking ties
			StringBuilder query = new StringBuilder("SELECT " + ACTIVITY_LOG_COLUMNS + " " + ACTIVITY_LOG_FROM
					+ " WHERE ar.WORKSPACE_ID = ? AND " + IS_OWN_RUN + " AND "
					+ ModelInferenceLogsUtils.ownerCondition("ar.", user)
					+ " ORDER BY ar.DATE_CREATED DESC, ar.RUN_ID DESC");
			// The page, in the database's own SQL syntax
			db.getQueryUtil().addLimitOffsetToQuery(query, limit, offset);

			ps = db.getPreparedStatement(query.toString());
			ps.setString(1, agentId.trim());
			ModelInferenceLogsUtils.bindOwner(ps, 2, user);
			rs = ps.executeQuery();

			// One map per run
			List<Map<String, Object>> runs = new ArrayList<>();
			while (rs.next()) {
				runs.add(runMapFromRow(rs));
			}
			return runs;
		} catch (Exception e) {
			// A SecurityException passes through as it is
			if (e instanceof SecurityException) {
				throw (SecurityException) e;
			}
			throw new IllegalStateException("Failed to load AGENT_RUN activity log", e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Return every run in a room owned by the current user, newest first.
	 *
	 * @param insight current request insight, used to scope the query to its user
	 * @param roomId  room whose complete run history should be returned
	 * @return all current-user runs for the room
	 */
	public static List<Map<String, Object>> getRunsForRoom(Insight insight, String roomId) {
		// A room is required
		if (roomId == null || roomId.trim().isEmpty()) {
			throw new IllegalArgumentException("roomId is required");
		}

		// The caller's id and login type; a caller who is not signed in is refused
		Pair<String, String> user = resolveInsightUser(insight);
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The caller's runs in the room, newest first, with no page
			String query = "SELECT " + ACTIVITY_LOG_COLUMNS + " " + ACTIVITY_LOG_FROM + " WHERE ar.ROOM_ID = ? AND "
					+ IS_OWN_RUN + " AND "
					+ ModelInferenceLogsUtils.ownerCondition("ar.", user)
					+ " ORDER BY ar.DATE_CREATED DESC, ar.RUN_ID DESC";
			ps = db.getPreparedStatement(query);
			ps.setString(1, roomId.trim());
			ModelInferenceLogsUtils.bindOwner(ps, 2, user);
			rs = ps.executeQuery();

			// One map per run
			List<Map<String, Object>> runs = new ArrayList<>();
			while (rs.next()) {
				runs.add(runMapFromRow(rs));
			}
			return runs;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load AGENT_RUN rows for roomId=" + roomId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Return every direct subagent run for a parent run owned by the current user,
	 * newest first.
	 *
	 * @param insight     current request insight, used to scope the query to its
	 *                    user
	 * @param parentRunId parent run whose direct subagent runs should be returned
	 * @return all current-user runs with the supplied parent run ID
	 */
	public static List<Map<String, Object>> getSubagentRuns(Insight insight, String parentRunId) {
		// The parent run is required
		if (parentRunId == null || parentRunId.trim().isEmpty()) {
			throw new IllegalArgumentException("runId is required");
		}
		// Only the caller's own subagent runs
		return querySubagentRuns(parentRunId.trim(), resolveInsightUser(insight));
	}

	/**
	 * Return the direct subagent runs of any user's run, newest first, for the
	 * admin Agent Runs page.
	 *
	 * @param access      proof that the caller is an admin
	 * @param parentRunId parent run whose direct subagent runs should be returned
	 * @return every run with the supplied parent run ID
	 * @throws SecurityException when {@code access} is missing
	 */
	public static List<Map<String, Object>> getSubagentRunsForAdmin(AdminAccess access, String parentRunId) {
		AdminAccess.require(access);
		return getSubagentRunsOfAnyUser(parentRunId);
	}

	/**
	 * Return the direct subagent runs of any user's run, newest first, for closing
	 * a room, which keeps only the runs of the room's user.
	 *
	 * @param parentRunId parent run whose direct subagent runs should be returned
	 * @return every run with the supplied parent run ID
	 */
	static List<Map<String, Object>> getSubagentRunsOfAnyUser(String parentRunId) {
		// The parent run is required
		if (parentRunId == null || parentRunId.trim().isEmpty()) {
			throw new IllegalArgumentException("runId is required");
		}
		// A null user reads every user's subagent runs of the parent
		return querySubagentRuns(parentRunId.trim(), null);
	}

	/**
	 * Reads the direct subagent runs of a run, each marked with whether a person or
	 * an agent ran it.
	 *
	 * @param parentRunId parent run whose direct subagent runs are read
	 * @param user        the id and login type of the user whose runs are read, or
	 *                    null for every user's
	 * @return the subagent runs, newest first
	 */
	private static List<Map<String, Object>> querySubagentRuns(String parentRunId, Pair<String, String> user) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The parent's direct children, newest first; one user's when a user is given
			String query = "SELECT " + ACTIVITY_LOG_COLUMNS + ", ar.REQUEST_JSON " + ACTIVITY_LOG_FROM
					+ " WHERE ar.PARENT_RUN_ID = ?"
					+ (user == null ? "" : " AND " + ModelInferenceLogsUtils.ownerCondition("ar.", user))
					+ " ORDER BY ar.DATE_CREATED DESC, ar.RUN_ID DESC";
			ps = db.getPreparedStatement(query);
			ps.setString(1, parentRunId);
			// The user's placeholders follow, present only when a user is given
			if (user != null) {
				ModelInferenceLogsUtils.bindOwner(ps, 2, user);
			}
			rs = ps.executeQuery();

			List<Map<String, Object>> runs = new ArrayList<>();
			while (rs.next()) {
				Map<String, Object> run = runMapFromRow(rs);
				// Lets child cards tell a person's task from an agent's.
				AgentRunRequest request = requestFromJson(rs.getString("REQUEST_JSON"));
				// A request that does not parse counts as an agent's run
				boolean human = request != null && request.isHumanExecutor();
				run.put("executorType", human ? "HUMAN" : "AGENT");
				run.put("executorLabel", human ? request.getHumanExecutorLabel() : null);
				runs.add(run);
			}
			return runs;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load subagent AGENT_RUN rows for parentRunId=" + parentRunId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	// ------------------------------------------------------------------------
	// rooms and their runs: the caller's own, matched by the id and login type of
	// their primary login, and any user's, for the admin Agent Runs page, which
	// take an AdminAccess so none of them runs without the admin check
	// ------------------------------------------------------------------------

	/**
	 * Return one page of the caller's own rooms with an agent, most recently active
	 * first, for the agent's Activity tab, rooms where it ran only as another
	 * agent's subagent included.
	 *
	 * @param insight  the caller's insight
	 * @param agentId  the agent
	 * @param search   rooms whose name or id contains this text, or null
	 * @param statuses rooms holding a run in one of these statuses, or empty
	 * @param limit    maximum number of rooms to return
	 * @param offset   number of matching rooms to skip
	 * @return each room's id, run counts, whether it is closed, and first and last
	 *         activity
	 * @throws SecurityException when the caller is not signed in
	 */
	public static List<Map<String, Object>> getRoomsForAgent(Insight insight, String agentId, String search,
			Set<AgentRunStatus> statuses, long limit, long offset) {
		return queryRooms(callerRoomFilter(insight, agentId, search, statuses), limit, offset);
	}

	/**
	 * Count the rooms {@link #getRoomsForAgent} lists.
	 *
	 * @param insight  the caller's insight
	 * @param agentId  the agent
	 * @param search   rooms whose name or id contains this text, or null
	 * @param statuses rooms holding a run in one of these statuses, or empty
	 * @return how many rooms match, across every page
	 * @throws SecurityException when the caller is not signed in
	 */
	public static long countRoomsForAgent(Insight insight, String agentId, String search,
			Set<AgentRunStatus> statuses) {
		return queryRoomCount(callerRoomFilter(insight, agentId, search, statuses));
	}

	/**
	 * Return one page of any user's rooms with agent runs, most recently active
	 * first, for the admin Agent Runs page.
	 *
	 * @param access proof that the caller is an admin
	 * @param filter which rooms to list
	 * @param limit  maximum number of rooms to return
	 * @param offset number of matching rooms to skip
	 * @return each room's id, user, agent, run counts, whether it is closed, and
	 *         first and last activity
	 * @throws SecurityException when {@code access} is missing
	 */
	public static List<Map<String, Object>> getRoomsForAdmin(AdminAccess access, RoomFilter filter, long limit,
			long offset) {
		AdminAccess.require(access);
		return queryRooms(filter, limit, offset);
	}

	/**
	 * Count the rooms {@link #getRoomsForAdmin} lists.
	 *
	 * @param access proof that the caller is an admin
	 * @param filter which rooms to count
	 * @return how many rooms match, across every page
	 * @throws SecurityException when {@code access} is missing
	 */
	public static long countRoomsForAdmin(AdminAccess access, RoomFilter filter) {
		AdminAccess.require(access);
		return queryRoomCount(filter);
	}

	/**
	 * The filter for the caller's own rooms with an agent.
	 *
	 * @param insight  the caller's insight
	 * @param agentId  the agent
	 * @param search   rooms whose name or id contains this text, or null
	 * @param statuses rooms holding a run in one of these statuses, or empty
	 * @return the filter, by the id and login type of the caller's primary login
	 */
	private static RoomFilter callerRoomFilter(Insight insight, String agentId, String search,
			Set<AgentRunStatus> statuses) {
		// The caller's primary login; a caller who is not signed in is refused
		AccessToken login = resolveInsightLogin(insight);
		// Subagent rooms are listed: the Activity tab shows the rooms where the agent
		// ran as another agent's subagent
		return new RoomFilter(agentId, login.getId(), login.getProvider().getLabel(), search, statuses, true);
	}

	/**
	 * Read one page of rooms with agent runs, most recently active first. A room is
	 * listed once per user, and, unless the filter asks for subagent rooms, only
	 * when it holds a run that is not a subagent run: a subagent's own room shows
	 * nested in its parent's room.
	 *
	 * @param filter which rooms to list
	 * @param limit  maximum number of rooms to return
	 * @param offset number of matching rooms to skip
	 * @return each room's id, user, agent, run counts, whether it is closed, and
	 *         first and last activity
	 */
	private static List<Map<String, Object>> queryRooms(RoomFilter filter, long limit, long offset) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// roomsQuery adds the query's parameters to this list as it builds it
			List<Object> params = new ArrayList<>();
			// Most recently active first; the room and user ids order ties, so each page
			// boundary falls in the same place
			StringBuilder query = new StringBuilder(roomsQuery(filter, params))
					.append(" ORDER BY LAST_ACTIVITY_AT DESC, ar.ROOM_ID, ar.USER_ID");
			// The page, in the database's own SQL syntax
			db.getQueryUtil().addLimitOffsetToQuery(query, limit, offset);
			ps = db.getPreparedStatement(query.toString());
			// Bound in the order roomsQuery added them
			for (int i = 0; i < params.size(); i++) {
				ps.setObject(i + 1, params.get(i));
			}
			rs = ps.executeQuery();

			List<Map<String, Object>> rooms = new ArrayList<>();
			while (rs.next()) {
				// One map per room and user. ROOM_CLOSED is 1 when its room row is inactive
				Map<String, Object> room = new HashMap<>();
				room.put("roomId", rs.getString("ROOM_ID"));
				room.put("userId", rs.getString("USER_ID"));
				room.put("userType", rs.getString("USER_TYPE"));
				room.put("agentId", rs.getString("AGENT_ID"));
				room.put("roomName", rs.getString("ROOM_NAME"));
				room.put("runCount", rs.getLong("RUN_COUNT"));
				room.put("activeRunCount", rs.getLong("ACTIVE_RUN_COUNT"));
				room.put("failedRunCount", rs.getLong("FAILED_RUN_COUNT"));
				room.put("isClosed", rs.getInt("ROOM_CLOSED") > 0);
				room.put("firstRunAt", ValueUtils.toStringOrNull(rs.getTimestamp("FIRST_RUN_AT")));
				room.put("lastActivityAt", ValueUtils.toStringOrNull(rs.getTimestamp("LAST_ACTIVITY_AT")));
				rooms.add(room);
			}
			return rooms;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load the rooms with AGENT_RUN rows", e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Count the rooms {@link #queryRooms} reads.
	 *
	 * @param filter which rooms to count
	 * @return how many rooms match, across every page
	 */
	private static long queryRoomCount(RoomFilter filter) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The same grouped query as a subquery, so each room and user counts once
			List<Object> params = new ArrayList<>();
			ps = db.getPreparedStatement("SELECT COUNT(*) FROM (" + roomsQuery(filter, params) + ") rooms");
			// Bound in the order roomsQuery added them
			for (int i = 0; i < params.size(); i++) {
				ps.setObject(i + 1, params.get(i));
			}
			rs = ps.executeQuery();
			// The count, or 0 when no row comes back
			return rs.next() ? rs.getLong(1) : 0L;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to count the rooms with AGENT_RUN rows", e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Return every run the caller has in one of their rooms, newest first, subagent
	 * runs included: the run list the agent's Activity tab opens.
	 *
	 * @param insight the caller's insight
	 * @param roomId  the caller's room
	 * @return the caller's runs in the room
	 * @throws SecurityException when the caller is not signed in
	 */
	public static List<Map<String, Object>> getRunsForRoomByLogin(Insight insight, String roomId) {
		// The caller's primary login; a caller who is not signed in is refused
		AccessToken login = resolveInsightLogin(insight);
		// The runs stored with that login, matched as
		// ModelInferenceLogsUtils.ownerCondition matches an owner
		return getUserRunsForRoom(roomId, login.getId(), login.getProvider().getLabel());
	}

	/**
	 * Return every run any user has in a room, newest first, for the admin Agent
	 * Runs page: the run list the room's owner sees on the agent's Activity tab.
	 *
	 * @param access   proof that the caller is an admin
	 * @param roomId   room whose runs are returned
	 * @param userId   the user the room belongs to
	 * @param userType the login type of {@code userId}, or null to match the id
	 *                 under any type
	 * @return the user's runs in the room
	 * @throws SecurityException when {@code access} is missing
	 */
	public static List<Map<String, Object>> getRunsForRoomForAdmin(AdminAccess access, String roomId, String userId,
			String userType) {
		AdminAccess.require(access);
		return getUserRunsForRoom(roomId, userId, userType);
	}

	/**
	 * Return every run a user has in a room, newest first, for the reads above and
	 * for closing a room.
	 *
	 * @param roomId   room whose runs are returned
	 * @param userId   the user the room belongs to
	 * @param userType the login type of {@code userId}, or null to match the id
	 *                 under any type
	 * @return the user's runs in the room
	 */
	static List<Map<String, Object>> getUserRunsForRoom(String roomId, String userId, String userType) {
		// The room and the user are required
		if (roomId == null || roomId.trim().isEmpty()) {
			throw new IllegalArgumentException("roomId is required");
		}
		if (userId == null || userId.trim().isEmpty()) {
			throw new IllegalArgumentException("userId is required");
		}

		// A blank login type is treated as none
		Pair<String, String> owner = Pair.with(userId.trim(), ValueUtils.trimToNull(userType));
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The user's runs in the room, newest first; the owner condition takes the id,
			// then the type when there is one
			String query = "SELECT " + ACTIVITY_LOG_COLUMNS + " " + ACTIVITY_LOG_FROM + " WHERE ar.ROOM_ID = ? AND "
					+ IS_OWN_RUN + " AND "
					+ ModelInferenceLogsUtils.ownerCondition("ar.", owner)
					+ " ORDER BY ar.DATE_CREATED DESC, ar.RUN_ID DESC";
			ps = db.getPreparedStatement(query);
			ps.setString(1, roomId.trim());
			ModelInferenceLogsUtils.bindOwner(ps, 2, owner);
			rs = ps.executeQuery();

			List<Map<String, Object>> runs = new ArrayList<>();
			while (rs.next()) {
				runs.add(runMapFromRow(rs));
			}
			return runs;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load AGENT_RUN rows for roomId=" + roomId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Load any user's agent-run details, for the admin Agent Runs page.
	 *
	 * @param access proof that the caller is an admin
	 * @param runId  agent run identifier
	 * @return matching run details with the run's user, or {@code null} when it
	 *         does not exist
	 * @throws SecurityException when {@code access} is missing
	 */
	public static Map<String, Object> getRunMapForAdmin(AdminAccess access, String runId) {
		// Refused unless the caller holds the admin pass
		AdminAccess.require(access);
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// Matched by the run id alone, so any user's run is read
			String query = "SELECT " + ACTIVITY_LOG_COLUMNS + ", ar.REQUEST_JSON " + ACTIVITY_LOG_FROM
					+ " WHERE ar.RUN_ID = ?";
			ps = db.getPreparedStatement(query);
			ps.setString(1, runId);
			rs = ps.executeQuery();
			// The run's details, or null when no run has this id
			return rs.next() ? runMapFromRow(rs) : null;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load AGENT_RUN details for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Builds the grouped rooms query the room lists read and count, adding its
	 * parameters in the order its placeholders appear.
	 *
	 * @param filter which rooms to match
	 * @param params receives the query's parameters
	 * @return the query, without an order or a page
	 */
	private static String roomsQuery(RoomFilter filter, List<Object> params) {
		// Every run that is in a room, with its room joined for its name and state
		StringBuilder query = new StringBuilder("SELECT ").append(ROOM_LIST_COLUMNS).append(' ')
				.append(ACTIVITY_LOG_FROM).append(" WHERE ar.ROOM_ID IS NOT NULL AND ").append(IS_OWN_RUN);
		// The placeholders in ROOM_LIST_COLUMNS come first: the three active statuses,
		// then FAILED, then the false that marks a closed room
		for (AgentRunStatus status : ACTIVE_STATUSES) {
			params.add(status.name());
		}
		params.add(AgentRunStatus.FAILED.name());
		params.add(Boolean.FALSE);
		// One user's rooms: the id, and the login type when one is given
		if (filter.userId() != null) {
			Pair<String, String> owner = Pair.with(filter.userId(), ValueUtils.trimToNull(filter.userType()));
			query.append(" AND ").append(ModelInferenceLogsUtils.ownerCondition("ar.", owner));
			params.addAll(ModelInferenceLogsUtils.ownerValues(owner));
		}
		// Rooms whose name or id contains the search text, in any case; containsPattern
		// escapes LIKE wildcards in the text
		String search = ValueUtils.trimToNull(filter.search());
		if (search != null) {
			query.append(" AND (LOWER(r.ROOM_NAME) LIKE ? ESCAPE '!' OR LOWER(ar.ROOM_ID) LIKE ? ESCAPE '!')");
			params.add(containsPattern(search));
			params.add(containsPattern(search));
		}
		// One group per room and user, since rooms are keyed per user
		query.append(" GROUP BY ar.ROOM_ID, ar.USER_ID");
		// The conditions below look across all of a room's runs, so they go in HAVING
		// rather than WHERE
		List<String> having = new ArrayList<>();
		// The room holds at least one run that is not a subagent run
		if (!filter.subagentRooms()) {
			having.add("SUM(CASE WHEN ar.PARENT_RUN_ID IS NULL THEN 1 ELSE 0 END) > 0");
		}
		// The room holds at least one run of the agent
		if (filter.agentId() != null) {
			having.add("SUM(CASE WHEN ar.WORKSPACE_ID = ? THEN 1 ELSE 0 END) > 0");
			params.add(filter.agentId());
		}
		// The room holds at least one run in one of the statuses
		if (!filter.statuses().isEmpty()) {
			having.add("SUM(CASE WHEN ar.STATUS IN ("
					+ String.join(", ", Collections.nCopies(filter.statuses().size(), "?"))
					+ ") THEN 1 ELSE 0 END) > 0");
			for (AgentRunStatus status : filter.statuses()) {
				params.add(status.name());
			}
		}
		if (!having.isEmpty()) {
			query.append(" HAVING ").append(String.join(" AND ", having));
		}
		return query.toString();
	}

	/**
	 * The agents of the rooms the admin Agent Runs page lists, most recently active
	 * first, for its agent filter: an agent is offered once a room holds a run of
	 * it that is not a subagent run.
	 *
	 * @param access   proof that the caller is an admin
	 * @param search   agents whose id contains this text, in any case, or null for
	 *                 every agent
	 * @param agentIds more agents to match with the search, such as those whose
	 *                 name contains it
	 * @param limit    maximum number of agents to return
	 * @return each agent's id and when its rooms were last active
	 * @throws SecurityException when {@code access} is missing
	 */
	public static List<Map<String, Object>> getRoomAgentsForAdmin(AdminAccess access, String search,
			Collection<String> agentIds, long limit) {
		// Refused unless the caller holds the admin pass
		AdminAccess.require(access);
		List<Object> params = new ArrayList<>();
		// Each agent with a run in a room that is not a subagent run, and the latest
		// activity of those runs
		StringBuilder query = new StringBuilder("SELECT ar.WORKSPACE_ID AS AGENT_ID, ").append(LAST_ACTIVITY_COLUMN)
				.append(" FROM AGENT_RUN ar WHERE ").append(ROOM_ROOT_RUN_CONDITION)
				.append(" AND ar.WORKSPACE_ID IS NOT NULL");
		String text = ValueUtils.trimToNull(search);
		// The search matches the agent id in any case, or any agent passed in, such as
		// one whose name holds the text
		if (text != null) {
			List<String> matches = new ArrayList<>();
			matches.add("LOWER(ar.WORKSPACE_ID) LIKE ? ESCAPE '!'");
			params.add(containsPattern(text));
			// The agents passed in, matched by exact id
			if (!agentIds.isEmpty()) {
				matches.add(
						"ar.WORKSPACE_ID IN (" + String.join(", ", Collections.nCopies(agentIds.size(), "?")) + ")");
				params.addAll(agentIds);
			}
			query.append(" AND (").append(String.join(" OR ", matches)).append(')');
		}
		// One row per agent, most recently active first
		query.append(" GROUP BY ar.WORKSPACE_ID ORDER BY LAST_ACTIVITY_AT DESC, ar.WORKSPACE_ID");
		// The first page of agents
		return queryOptions(query, params, limit, rs -> {
			// The agent's id, and when its rooms were last active
			Map<String, Object> agent = new HashMap<>();
			agent.put("agentId", rs.getString("AGENT_ID"));
			agent.put("lastActivityAt", ValueUtils.toStringOrNull(rs.getTimestamp("LAST_ACTIVITY_AT")));
			return agent;
		});
	}

	/**
	 * The users of the rooms the admin Agent Runs page lists, most recently active
	 * first, for its user filter: a user is offered once a room of theirs holds a
	 * run that is not a subagent run. A user is an id and the login type their runs
	 * store, so runs that store none give a row of their own.
	 *
	 * @param access proof that the caller is an admin
	 * @param search users whose id contains this text, in any case, or null for
	 *               every user
	 * @param users  more users to match with the search, by id and login type, such
	 *               as those whose name contains it; runs that store no type match
	 *               the id alone
	 * @param limit  maximum number of users to return
	 * @return each user's id and login type and when their rooms were last active
	 * @throws SecurityException when {@code access} is missing
	 */
	public static List<Map<String, Object>> getRoomUsersForAdmin(AdminAccess access, String search,
			Collection<Pair<String, String>> users, long limit) {
		// Refused unless the caller holds the admin pass
		AdminAccess.require(access);
		List<Object> params = new ArrayList<>();
		// Each user with a run in a room that is not a subagent run, and the latest
		// activity of those runs
		StringBuilder query = new StringBuilder("SELECT ar.USER_ID, ar.USER_TYPE, ").append(LAST_ACTIVITY_COLUMN)
				.append(" FROM AGENT_RUN ar WHERE ").append(ROOM_ROOT_RUN_CONDITION)
				.append(" AND ar.USER_ID IS NOT NULL");
		String text = ValueUtils.trimToNull(search);
		// The search matches the user id in any case, or any user passed in, such as
		// one whose name holds the text
		if (text != null) {
			List<String> matches = new ArrayList<>();
			matches.add("LOWER(ar.USER_ID) LIKE ? ESCAPE '!'");
			params.add(containsPattern(text));
			// Each user passed in, matched by id and type
			for (Pair<String, String> user : users) {
				matches.add("(" + ModelInferenceLogsUtils.ownerCondition("ar.", user) + ")");
				params.addAll(ModelInferenceLogsUtils.ownerValues(user));
			}
			query.append(" AND (").append(String.join(" OR ", matches)).append(')');
		}
		// One row per id and login type, most recently active first
		query.append(" GROUP BY ar.USER_ID, ar.USER_TYPE ORDER BY LAST_ACTIVITY_AT DESC, ar.USER_ID");
		// The first page of users
		return queryOptions(query, params, limit, rs -> {
			// The user's id and login type, and when their rooms were last active
			Map<String, Object> user = new HashMap<>();
			user.put("userId", rs.getString("USER_ID"));
			user.put("userType", rs.getString("USER_TYPE"));
			user.put("lastActivityAt", ValueUtils.toStringOrNull(rs.getTimestamp("LAST_ACTIVITY_AT")));
			return user;
		});
	}

	/**
	 * Reads one page of filter options.
	 *
	 * @param query  the options query, without a page
	 * @param params its parameters, in the order its placeholders appear
	 * @param limit  maximum number of options to return
	 * @param mapper reads one option from its row
	 * @return the options
	 */
	private static List<Map<String, Object>> queryOptions(StringBuilder query, List<Object> params, long limit,
			QueryExecutionUtility.RowMapper<Map<String, Object>> mapper) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The first page only
			db.getQueryUtil().addLimitOffsetToQuery(query, limit, 0);
			ps = db.getPreparedStatement(query.toString());
			// Bound in the order the caller added them
			for (int i = 0; i < params.size(); i++) {
				ps.setObject(i + 1, params.get(i));
			}
			rs = ps.executeQuery();
			List<Map<String, Object>> options = new ArrayList<>();
			// Each row read by the caller's mapper
			while (rs.next()) {
				options.add(mapper.map(rs));
			}
			return options;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load the agent run filter options", e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * A LIKE pattern, escaped with {@code !}, that matches text containing the
	 * given text in any case. Use it with {@code LOWER(column) LIKE ? ESCAPE '!'}.
	 *
	 * @param text the text to find
	 * @return the pattern
	 */
	private static String containsPattern(String text) {
		// ! is escaped first, so the ! added before % and _ is not doubled
		return "%" + text.trim().toLowerCase(Locale.ROOT).replace("!", "!!").replace("%", "!%").replace("_", "!_")
				+ "%";
	}

	/** Internal durable inputs for detached-child delivery and repair. */
	static List<Map<String, Object>> getTerminalChildCompletions(String childRunId, String parentRunId,
			String parentRoomId, Pair<String, String> user, long limit) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// Each finished child run, completed, failed or cancelled, read with its
			// parent's room and request
			StringBuilder query = new StringBuilder(
					"SELECT child.RUN_ID AS CHILD_RUN_ID, child.PARENT_RUN_ID, child.STATUS, child.FINAL_OUTPUT, "
							+ "child.ERROR_MESSAGE, child.REQUEST_JSON, child.USER_ID, child.USER_TYPE, "
							+ "parent.ROOM_ID AS PARENT_ROOM_ID, " + "parent.REQUEST_JSON AS PARENT_REQUEST_JSON "
							+ "FROM AGENT_RUN child JOIN AGENT_RUN parent ON " + CHILD_OF_PARENT_JOIN
							+ " WHERE child.PARENT_RUN_ID IS NOT NULL AND child.STATUS IN (?, ?, ?)");
			// Each optional value narrows the read: a child, parent, parent room or user
			if (childRunId != null && !childRunId.isBlank()) {
				query.append(" AND child.RUN_ID = ?");
			}
			if (parentRunId != null && !parentRunId.isBlank()) {
				query.append(" AND child.PARENT_RUN_ID = ?");
			}
			if (parentRoomId != null && !parentRoomId.isBlank()) {
				query.append(" AND parent.ROOM_ID = ?");
			}
			boolean byUser = user != null && !ValueUtils.isBlank(user.getValue0());
			if (byUser) {
				query.append(" AND ").append(ModelInferenceLogsUtils.ownerCondition("child.", user));
			}
			// Most recently finished first
			query.append(" ORDER BY child.COMPLETED_AT DESC, child.RUN_ID DESC");
			// A limit of 0 or less reads every match
			if (limit > 0) {
				db.getQueryUtil().addLimitOffsetToQuery(query, limit, 0);
			}

			ps = db.getPreparedStatement(query.toString());
			// The three finished statuses, then each optional value in the order its
			// condition was added
			int idx = 1;
			ps.setString(idx++, AgentRunStatus.COMPLETED.name());
			ps.setString(idx++, AgentRunStatus.FAILED.name());
			ps.setString(idx++, AgentRunStatus.CANCELLED.name());
			if (childRunId != null && !childRunId.isBlank()) {
				ps.setString(idx++, childRunId.trim());
			}
			if (parentRunId != null && !parentRunId.isBlank()) {
				ps.setString(idx++, parentRunId.trim());
			}
			if (parentRoomId != null && !parentRoomId.isBlank()) {
				ps.setString(idx++, parentRoomId.trim());
			}
			if (byUser) {
				idx = ModelInferenceLogsUtils.bindOwner(ps, idx, user);
			}

			rs = ps.executeQuery();
			// One map per child: what ChildRunCompletionService builds a delivery from
			List<Map<String, Object>> completions = new ArrayList<>();
			while (rs.next()) {
				Map<String, Object> completion = new HashMap<>();
				completion.put("childRunId", rs.getString("CHILD_RUN_ID"));
				completion.put("parentRunId", rs.getString("PARENT_RUN_ID"));
				completion.put("parentRoomId", rs.getString("PARENT_ROOM_ID"));
				completion.put("status", rs.getString("STATUS"));
				completion.put("finalText", rs.getString("FINAL_OUTPUT"));
				completion.put("errorMessage", rs.getString("ERROR_MESSAGE"));
				completion.put("requestJson", rs.getString("REQUEST_JSON"));
				completion.put("parentRequestJson", rs.getString("PARENT_REQUEST_JSON"));
				completion.put("userId", rs.getString("USER_ID"));
				completion.put("userType", rs.getString("USER_TYPE"));
				completions.add(completion);
			}
			return completions;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load terminal child completions", e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Keeps the final text a cancelled run's thread still reached, without touching
	 * its status, error or completion time, which the cancel set.
	 *
	 * @param runId       the run
	 * @param finalOutput its final text
	 */
	static void recordFinalOutputAfterCancel(String runId, String finalOutput) {
		// No text, nothing to keep
		if (finalOutput == null) {
			return;
		}
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		try {
			// Only the text column, and only while the run is CANCELLED, so the cancel's
			// status, error and time stay. Any text the row holds is replaced
			ps = db.getPreparedStatement("UPDATE AGENT_RUN SET FINAL_OUTPUT = ? WHERE RUN_ID = ? AND STATUS = ?");
			setClob(db, ps, 1, finalOutput);
			ps.setString(2, runId);
			ps.setString(3, AgentRunStatus.CANCELLED.name());
			ps.executeUpdate();
			commitIfNeeded(ps);
		} catch (Exception e) {
			throw new IllegalStateException("Failed to record the final output of cancelled runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, null);
		}
	}

	/**
	 * The error a run's row holds, such as why it was cancelled.
	 *
	 * @param runId the run
	 * @return its error message, or null when it has none or no row
	 */
	static String getErrorMessage(String runId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// Only the error column of the run's row
			ps = db.getPreparedStatement("SELECT ERROR_MESSAGE FROM AGENT_RUN WHERE RUN_ID = ?");
			ps.setString(1, runId);
			rs = ps.executeQuery();
			return rs.next() ? rs.getString(1) : null;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load the AGENT_RUN error for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Loads a run without a caller's identity, for the platform's own work on it,
	 * such as saving a stopped run's turn from the run's thread or from the next
	 * run in its room. Never use it to answer a user's request.
	 *
	 * @param runId the run
	 * @return the run, with a request that has no insight, or null when it has no
	 *         row
	 */
	static AgentRunRecord getRunForPlatform(String runId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The columns of an AgentRunRecord, matched by the run id alone
			ps = db.getPreparedStatement("SELECT RUN_ID, PARENT_RUN_ID, ROOM_ID, WORKSPACE_ID, MODEL_ID, HARNESS_TYPE, "
					+ "STATUS, INPUT, REQUEST_JSON, USER_ID, USER_TYPE, JOB_ID FROM AGENT_RUN WHERE RUN_ID = ?");
			ps.setString(1, runId);
			rs = ps.executeQuery();
			// No row for this run
			if (!rs.next()) {
				return null;
			}
			// The request carries no insight: it is read for what the run was
			// asked, never to act as its user
			return new AgentRunRecord(rs.getString("RUN_ID"), rs.getString("ROOM_ID"),
					parseRunStatus(rs.getString("STATUS")), requestFromRow(rs, null), rs.getString("USER_ID"),
					rs.getString("USER_TYPE"), rs.getString("JOB_ID"));
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load AGENT_RUN row for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * The final text a run's row holds: a finished run's answer, or the reply a
	 * stopped run had streamed when it was stopped.
	 *
	 * @param runId the run
	 * @return its final text, or null when it has none or no row
	 */
	static String getFinalOutput(String runId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// Only the final text column of the run's row
			ps = db.getPreparedStatement("SELECT FINAL_OUTPUT FROM AGENT_RUN WHERE RUN_ID = ?");
			ps.setString(1, runId);
			rs = ps.executeQuery();
			return rs.next() ? rs.getString(1) : null;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load the AGENT_RUN final output for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Keeps the reply a cancelled run had streamed when it was stopped, so any
	 * server can save it to the room later. The first text kept stays: a later
	 * call, such as from the run's own thread after it unwinds, changes nothing.
	 * Only {@link #recordFinalOutputAfterCancel} replaces it, with the answer a run
	 * reached as it was stopped.
	 *
	 * @param runId the run
	 * @param text  the reply text the user saw
	 */
	static void recordStoppedText(String runId, String text) {
		// No text, nothing to keep
		if (text == null || text.isBlank()) {
			return;
		}
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		try {
			// Only a cancelled run, and only while it holds no text, so the first
			// text kept stays
			ps = db.getPreparedStatement(
					"UPDATE AGENT_RUN SET FINAL_OUTPUT = ? WHERE RUN_ID = ? AND STATUS = ? AND FINAL_OUTPUT IS NULL");
			setClob(db, ps, 1, text);
			ps.setString(2, runId);
			ps.setString(3, AgentRunStatus.CANCELLED.name());
			ps.executeUpdate();
			commitIfNeeded(ps);
		} catch (Exception e) {
			throw new IllegalStateException("Failed to record the stopped reply of runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, null);
		}
	}

	/**
	 * Whether a run's row says it was cancelled, which is how a run executing on
	 * one server learns it was stopped from another.
	 *
	 * @param runId the run
	 * @return true when its status is CANCELLED
	 */
	static boolean isCancelled(String runId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// Only the status column; a run with no row is not cancelled
			ps = db.getPreparedStatement("SELECT STATUS FROM AGENT_RUN WHERE RUN_ID = ?");
			ps.setString(1, runId);
			rs = ps.executeQuery();
			return rs.next() && AgentRunStatus.CANCELLED.name().equals(rs.getString(1));
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load the AGENT_RUN status for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Whether a run's row says it is over, so a server that still holds its
	 * submitter's context can let the context go.
	 *
	 * @param runId the run
	 * @return true when its status is COMPLETED, FAILED or CANCELLED; false for a
	 *         run with no row
	 */
	static boolean hasEnded(String runId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// Only the status column
			ps = db.getPreparedStatement("SELECT STATUS FROM AGENT_RUN WHERE RUN_ID = ?");
			ps.setString(1, runId);
			rs = ps.executeQuery();
			if (!rs.next()) {
				return false;
			}
			String status = rs.getString(1);
			return AgentRunStatus.COMPLETED.name().equals(status) || AgentRunStatus.FAILED.name().equals(status)
					|| AgentRunStatus.CANCELLED.name().equals(status);
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load the AGENT_RUN status for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * The run a user started in a room just before the given one, so the newer run
	 * can make sure the older one's turn is saved before it adds its own.
	 *
	 * @param roomId the room
	 * @param user   the id and login type of the user whose room it is
	 * @param runId  the newer run
	 * @return the run created just before it in the room, or null when there is
	 *         none
	 */
	static String getPreviousRunId(String roomId, Pair<String, String> user, String runId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The user's other runs in the room created no later than this one,
			// newest first; RUN_ID orders two runs created at the same instant. A
			// message another run read, or its sender removed, was never a run here
			StringBuilder query = new StringBuilder("SELECT RUN_ID FROM AGENT_RUN WHERE ROOM_ID = ? "
					+ "AND RUN_ID <> ? AND QUEUE_STATE IS NULL "
					+ "AND DATE_CREATED <= (SELECT DATE_CREATED FROM AGENT_RUN WHERE RUN_ID = ?) AND "
					+ ModelInferenceLogsUtils.ownerCondition(user) + " ORDER BY DATE_CREATED DESC, RUN_ID DESC");
			// Only the newest of them
			db.getQueryUtil().addLimitOffsetToQuery(query, 1, 0);
			ps = db.getPreparedStatement(query.toString());
			// The room, then the run id twice: to leave the run out, and to read its
			// creation time in the subquery; then the user
			ps.setString(1, roomId);
			ps.setString(2, runId);
			ps.setString(3, runId);
			ModelInferenceLogsUtils.bindOwner(ps, 4, user);
			rs = ps.executeQuery();
			return rs.next() ? rs.getString(1) : null;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load the run before runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * The runs a user started in a room after the given one. A stopped run's turn
	 * is not saved once one of them has written to the room, since it would land
	 * after the newer messages.
	 *
	 * @param roomId the room
	 * @param user   the id and login type of the user whose room it is
	 * @param runId  the older run
	 * @return the ids of the runs created after it in the room
	 */
	static Set<String> getLaterRunIds(String roomId, Pair<String, String> user, String runId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The user's other runs in the room created at the same instant or
			// after, so a run that might be later is never missed
			ps = db.getPreparedStatement("SELECT RUN_ID FROM AGENT_RUN WHERE ROOM_ID = ? "
					+ "AND RUN_ID <> ? AND DATE_CREATED >= (SELECT DATE_CREATED FROM AGENT_RUN WHERE RUN_ID = ?) AND "
					+ ModelInferenceLogsUtils.ownerCondition(user));
			// The room, then the run id twice: to leave the run out, and to read its
			// creation time in the subquery; then the user
			ps.setString(1, roomId);
			ps.setString(2, runId);
			ps.setString(3, runId);
			ModelInferenceLogsUtils.bindOwner(ps, 4, user);
			rs = ps.executeQuery();
			// Every match, in no particular order
			Set<String> runIds = new HashSet<>();
			while (rs.next()) {
				runIds.add(rs.getString(1));
			}
			return runIds;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load the runs after runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * The room of the run that started a child run, which a person's files go to
	 * when they answer a delegation.
	 *
	 * @param childRunId the child run
	 * @return the parent run's room, or null when there is none
	 */
	// Unscoped: the assignee answering a delegation is not the owner of either run.
	static String getParentRoomId(String childRunId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The child's row joined to its parent's row, for the parent's room
			ps = db.getPreparedStatement("SELECT parent.ROOM_ID FROM AGENT_RUN child JOIN AGENT_RUN parent ON "
					+ CHILD_OF_PARENT_JOIN + " WHERE child.RUN_ID = ?");
			ps.setString(1, childRunId);
			rs = ps.executeQuery();
			return rs.next() ? rs.getString(1) : null;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load parent room for runId=" + childRunId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Whether a run with this id has a row, whoever owns it.
	 *
	 * @param runId the run
	 * @return true when it has a row
	 */
	static boolean runExists(String runId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// Any row with this id, whatever its user or status
			String query = "SELECT 1 FROM AGENT_RUN WHERE RUN_ID = ?";
			ps = db.getPreparedStatement(query);
			ps.setString(1, runId);
			rs = ps.executeQuery();
			return rs.next();
		} catch (Exception e) {
			throw new IllegalStateException("Failed to inspect AGENT_RUN existence for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Reads the runs waiting for a worker, oldest first, for the queue loop's scan.
	 * It reads every user's runs: the worker serves every user on the node.
	 *
	 * @param limit   most runs to return, or 0 or less for every one
	 * @param insight the insight each request is rebuilt with, or null
	 * @return the waiting runs, oldest first
	 */
	public static List<AgentRunRecord> getSubmittedRuns(int limit, Insight insight) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// Every user's SUBMITTED runs, oldest first, RUN_ID breaking ties
			String query = "SELECT RUN_ID, PARENT_RUN_ID, ROOM_ID, WORKSPACE_ID, MODEL_ID, HARNESS_TYPE, STATUS, INPUT, REQUEST_JSON, "
					+ "USER_ID, USER_TYPE, JOB_ID FROM AGENT_RUN WHERE STATUS = ? ORDER BY DATE_CREATED ASC, RUN_ID ASC";
			ps = db.getPreparedStatement(query);
			ps.setString(1, AgentRunStatus.SUBMITTED.name());
			rs = ps.executeQuery();
			List<AgentRunRecord> records = new ArrayList<>();
			// The query has no page: reading stops at the limit, and a limit of 0 or less
			// reads every row
			while (rs.next() && (limit <= 0 || records.size() < limit)) {
				AgentRunRequest request = requestFromRow(rs, insight);
				records.add(new AgentRunRecord(rs.getString("RUN_ID"), rs.getString("ROOM_ID"),
						parseRunStatus(rs.getString("STATUS")), request, rs.getString("USER_ID"),
						rs.getString("USER_TYPE"), rs.getString("JOB_ID")));
			}
			return records;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to inspect submitted AGENT_RUN rows", e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Whether a run is the oldest run waiting in its room. The worker starts only
	 * that run, so a room's runs start in the order they were submitted.
	 *
	 * @param runId  the run
	 * @param roomId its room
	 * @return true when no run in the room has waited longer
	 */
	public static boolean isOldestSubmittedRunForRoom(String runId, String roomId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The room's waiting runs, oldest first, RUN_ID breaking ties. One the
			// working run is taking over is left out, so a claim cut off by a crash
			// never holds the room
			String query = "SELECT RUN_ID FROM AGENT_RUN WHERE ROOM_ID = ? AND STATUS = ? AND QUEUE_STATE IS NULL "
					+ "ORDER BY DATE_CREATED ASC, RUN_ID ASC";
			ps = db.getPreparedStatement(query);
			setNullableString(ps, 1, roomId);
			ps.setString(2, AgentRunStatus.SUBMITTED.name());
			rs = ps.executeQuery();
			// No run waits in the room
			if (!rs.next()) {
				return false;
			}
			// Only the first row, the oldest, decides
			return runId.equals(rs.getString(1));
		} catch (Exception e) {
			throw new IllegalStateException("Failed to inspect AGENT_RUN queue for roomId=" + roomId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * One message waiting in a room: a run still SUBMITTED that never started.
	 *
	 * @param runId       its run
	 * @param request     what was sent, rebuilt with no insight
	 * @param dateCreated when it was sent
	 * @param claimedAt   when the working run claimed it to read; null while it
	 *                    waits unclaimed
	 */
	record WaitingRun(String runId, AgentRunRequest request, Timestamp dateCreated, Timestamp claimedAt) {
	}

	/**
	 * Reads the messages a user has waiting in a room, oldest first: their runs
	 * still SUBMITTED that never started, one the working run is taking over
	 * included. A run resumed after a pause is SUBMITTED too, but it started
	 * before, so it is not one of them. The room index serves the read.
	 *
	 * @param roomId the room
	 * @param user   the id and login type of the user whose messages they are
	 * @return the waiting messages, oldest first
	 */
	static List<WaitingRun> getWaitingRuns(String roomId, Pair<String, String> user) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// Never started, or claimed: a claim records its time in STARTED_AT
			String query = "SELECT RUN_ID, PARENT_RUN_ID, ROOM_ID, WORKSPACE_ID, MODEL_ID, HARNESS_TYPE, INPUT, REQUEST_JSON, "
					+ "DATE_CREATED, STARTED_AT, QUEUE_STATE FROM AGENT_RUN WHERE ROOM_ID = ? AND STATUS = ? "
					+ "AND (STARTED_AT IS NULL OR QUEUE_STATE = ?) AND " + ModelInferenceLogsUtils.ownerCondition(user)
					+ " ORDER BY DATE_CREATED ASC, RUN_ID ASC";
			ps = db.getPreparedStatement(query);
			ps.setString(1, roomId);
			ps.setString(2, AgentRunStatus.SUBMITTED.name());
			ps.setString(3, QUEUE_CLAIMED);
			ModelInferenceLogsUtils.bindOwner(ps, 4, user);
			rs = ps.executeQuery();
			List<WaitingRun> waiting = new ArrayList<>();
			while (rs.next()) {
				// The claim time only on a claimed row
				boolean claimed = QUEUE_CLAIMED.equals(rs.getString("QUEUE_STATE"));
				waiting.add(new WaitingRun(rs.getString("RUN_ID"), requestFromRow(rs, null),
						rs.getTimestamp("DATE_CREATED"), claimed ? rs.getTimestamp("STARTED_AT") : null));
			}
			return waiting;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to read the messages waiting in roomId=" + roomId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Claims a waiting message for the working run to read. The update matches only
	 * a row that still waits unclaimed, so of this claim, the queue starting the
	 * message as its own run, and its sender removing it, one wins.
	 *
	 * @param runId the waiting message's run
	 * @return whether this call claimed it
	 */
	static boolean claimWaitingRun(String runId) {
		// The claim time goes in STARTED_AT, which is empty on a run that never started
		return updateWaitingRun("UPDATE AGENT_RUN SET QUEUE_STATE = ?, STARTED_AT = ? WHERE RUN_ID = ? AND STATUS = ? "
				+ "AND QUEUE_STATE IS NULL AND STARTED_AT IS NULL", runId, QUEUE_CLAIMED,
				Utility.getCurrentSqlTimestampUTC(), runId, AgentRunStatus.SUBMITTED.name());
	}

	/**
	 * Records that the working run read a message it claimed: the row ends
	 * COMPLETED and READ, with the id of the room message that carries it.
	 *
	 * @param runId     the claimed message's run
	 * @param messageId the room message its words were saved in
	 * @return whether the row changed; false when it was not claimed
	 */
	static boolean markWaitingRunRead(String runId, String messageId) {
		return updateWaitingRun("UPDATE AGENT_RUN SET STATUS = ?, QUEUE_STATE = ?, INPUT_MESSAGE_ID = ?, COMPLETED_AT = ? "
				+ "WHERE RUN_ID = ? AND STATUS = ? AND QUEUE_STATE = ?", runId, AgentRunStatus.COMPLETED.name(),
				QUEUE_READ, messageId, Utility.getCurrentSqlTimestampUTC(), runId, AgentRunStatus.SUBMITTED.name(),
				QUEUE_CLAIMED);
	}

	/**
	 * Puts a claimed message back in line, in the place it had, when its words
	 * could not be saved into the room.
	 *
	 * @param runId the claimed message's run
	 * @return whether the row changed; false when it was not claimed
	 */
	static boolean releaseWaitingRun(String runId) {
		return updateWaitingRun("UPDATE AGENT_RUN SET QUEUE_STATE = NULL, STARTED_AT = NULL WHERE RUN_ID = ? "
				+ "AND STATUS = ? AND QUEUE_STATE = ?", runId, runId, AgentRunStatus.SUBMITTED.name(), QUEUE_CLAIMED);
	}

	/**
	 * Removes a message that still waits: its row ends CANCELLED and REMOVED. A
	 * claim older than {@code claimsBefore} was cut off, by a crash, before the
	 * message was saved, so that message can be removed as well.
	 *
	 * @param runId        the waiting message's run
	 * @param claimsBefore the time before which a claim counts as cut off
	 * @return whether this call removed it; false when it started, was read or was
	 *         removed already
	 */
	static boolean removeWaitingRun(String runId, Timestamp claimsBefore) {
		return updateWaitingRun("UPDATE AGENT_RUN SET STATUS = ?, QUEUE_STATE = ?, COMPLETED_AT = ? WHERE RUN_ID = ? "
				+ "AND STATUS = ? AND ((QUEUE_STATE IS NULL AND STARTED_AT IS NULL) "
				+ "OR (QUEUE_STATE = ? AND STARTED_AT < ?))", runId, AgentRunStatus.CANCELLED.name(), QUEUE_REMOVED,
				Utility.getCurrentSqlTimestampUTC(), runId, AgentRunStatus.SUBMITTED.name(), QUEUE_CLAIMED,
				claimsBefore);
	}

	/**
	 * Runs one conditional update of a waiting message's row.
	 *
	 * @param query  the update
	 * @param runId  the run, for the error
	 * @param values the values bound in order: text, or a time
	 * @return whether a row changed
	 */
	private static boolean updateWaitingRun(String query, String runId, Object... values) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		try {
			ps = db.getPreparedStatement(query);
			for (int i = 0; i < values.length; i++) {
				if (values[i] instanceof Timestamp time) {
					ps.setTimestamp(i + 1, time);
				} else {
					setNullableString(ps, i + 1, (String) values[i]);
				}
			}
			// One row changed means this call made the move
			int updated = ps.executeUpdate();
			commitIfNeeded(ps);
			return updated > 0;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to update the waiting AGENT_RUN runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, null);
		}
	}

	/**
	 * Whether a run made before the given one is paused for its person in the same
	 * room. A run started then would cut the paused run's pending step out of the
	 * room, so the queue starts nothing behind it. A task handed to another person
	 * has no room on its row and never matches.
	 *
	 * @param runId  the run about to start
	 * @param roomId its room
	 * @return true when an older run in the room is INPUT_REQUIRED
	 */
	static boolean hasOlderPausedRun(String runId, String roomId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// Made no later than this run, so a resumed run is never held by a newer one
			StringBuilder query = new StringBuilder("SELECT RUN_ID FROM AGENT_RUN WHERE ROOM_ID = ? AND STATUS = ? "
					+ "AND RUN_ID <> ? AND DATE_CREATED <= (SELECT DATE_CREATED FROM AGENT_RUN WHERE RUN_ID = ?)");
			db.getQueryUtil().addLimitOffsetToQuery(query, 1, 0);
			ps = db.getPreparedStatement(query.toString());
			ps.setString(1, roomId);
			ps.setString(2, AgentRunStatus.INPUT_REQUIRED.name());
			ps.setString(3, runId);
			ps.setString(4, runId);
			rs = ps.executeQuery();
			return rs.next();
		} catch (Exception e) {
			throw new IllegalStateException("Failed to look for a paused run in roomId=" + roomId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * A row's QUEUE_STATE: empty for a run, or what became of a message that never
	 * ran as its own run.
	 *
	 * @param runId the run
	 * @return {@link #QUEUE_CLAIMED}, {@link #QUEUE_READ}, {@link #QUEUE_REMOVED},
	 *         or null for a run and for no row
	 */
	static String getQueueState(String runId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			ps = db.getPreparedStatement("SELECT QUEUE_STATE FROM AGENT_RUN WHERE RUN_ID = ?");
			ps.setString(1, runId);
			rs = ps.executeQuery();
			return rs.next() ? rs.getString(1) : null;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to load the AGENT_RUN queue state for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * The caller's run that is working in a room: RUNNING, paused for input, or
	 * resumed and about to continue. A room runs one at a time, so there is at most
	 * one.
	 *
	 * @param roomId  the room
	 * @param insight the caller's insight
	 * @return the run's details, or null when none of the caller's runs works there
	 * @throws SecurityException when the caller is not signed in
	 */
	static Map<String, Object> getWorkingRunMap(String roomId, Insight insight) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			Pair<String, String> user = resolveInsightUser(insight);
			// A SUBMITTED run with a start time was resumed after a pause; one being
			// taken over has a start time too, but is no run of its own
			StringBuilder query = new StringBuilder("SELECT " + ACTIVITY_LOG_COLUMNS + " " + ACTIVITY_LOG_FROM
					+ " WHERE ar.ROOM_ID = ? AND " + IS_OWN_RUN
					+ " AND (ar.STATUS IN (?, ?) OR (ar.STATUS = ? AND ar.STARTED_AT IS NOT NULL)) AND "
					+ ModelInferenceLogsUtils.ownerCondition("ar.", user) + " ORDER BY ar.DATE_CREATED ASC, ar.RUN_ID ASC");
			db.getQueryUtil().addLimitOffsetToQuery(query, 1, 0);
			ps = db.getPreparedStatement(query.toString());
			ps.setString(1, roomId);
			ps.setString(2, AgentRunStatus.RUNNING.name());
			ps.setString(3, AgentRunStatus.INPUT_REQUIRED.name());
			ps.setString(4, AgentRunStatus.SUBMITTED.name());
			ModelInferenceLogsUtils.bindOwner(ps, 5, user);
			rs = ps.executeQuery();
			return rs.next() ? runMapFromRow(rs) : null;
		} catch (Exception e) {
			if (e instanceof SecurityException) {
				throw (SecurityException) e;
			}
			throw new IllegalStateException("Failed to read the working run of roomId=" + roomId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Whether one of the caller's subagents that has not finished works in a room's
	 * folder instead of its own. It can go on there after the run that started it
	 * has ended.
	 *
	 * @param roomId  the room whose folder is shared
	 * @param insight the caller's insight
	 * @return whether a subagent run is using the folder or is about to
	 * @throws SecurityException when the caller is not signed in
	 */
	static boolean isSubagentUsingFolderOf(String roomId, Insight insight) {
		Pair<String, String> user = resolveInsightUser(insight);
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			// The options of each room where one of the caller's runs is not finished; a
			// person has few at a time, so the option is looked for in them here
			ps = db.getPreparedStatement("SELECT r.OPTIONS FROM AGENT_RUN ar "
					+ "JOIN ROOM r ON ar.ROOM_ID = r.ROOM_ID AND ar.USER_ID = r.USER_ID WHERE ar.ROOM_ID <> ? AND "
					+ IS_OWN_RUN + " AND ar.STATUS IN (?, ?, ?) AND "
					+ ModelInferenceLogsUtils.ownerCondition("ar.", user));
			int index = 1;
			ps.setString(index++, roomId);
			for (AgentRunStatus status : ACTIVE_STATUSES) {
				ps.setString(index++, status.name());
			}
			ModelInferenceLogsUtils.bindOwner(ps, index, user);
			rs = ps.executeQuery();
			while (rs.next()) {
				String json = rs.getString("OPTIONS");
				Map<String, Object> options = json == null ? null : GSON.fromJson(json, REQUEST_MAP_TYPE);
				// The room a spawn recorded as the owner of the folder the subagent shares,
				// also when a subagent of a subagent shares it
				if (options != null && roomId.equals(ValueUtils
						.trimToNull(options.get(AgentRunner.ROOM_OPTION_WORKING_DIR_SOURCE_ROOM)))) {
					return true;
				}
			}
			return false;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to check for subagents working in the folder of roomId=" + roomId,
					e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * When a user's runs in a room last ended, so a message still waiting long
	 * after can be told from one about to start.
	 *
	 * @param roomId the room
	 * @param user   the id and login type of the user whose room it is
	 * @return the latest completion time of their runs there, or null when none
	 *         has ended
	 */
	static Timestamp getLastCompletedAt(String roomId, Pair<String, String> user) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		ResultSet rs = null;
		try {
			ps = db.getPreparedStatement("SELECT MAX(COMPLETED_AT) FROM AGENT_RUN WHERE ROOM_ID = ? AND "
					+ ModelInferenceLogsUtils.ownerCondition(user));
			ps.setString(1, roomId);
			ModelInferenceLogsUtils.bindOwner(ps, 2, user);
			rs = ps.executeQuery();
			return rs.next() ? rs.getTimestamp(1) : null;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to read the last run end of roomId=" + roomId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, rs);
		}
	}

	/**
	 * Marks a run RUNNING and records when it started, unless it is cancelled.
	 *
	 * @param runId the run
	 * @param jobId the job that runs it
	 */
	public static void markRunning(String runId, String jobId) {
		// Records the start time and leaves the completion time empty
		updateStatus(runId, AgentRunStatus.RUNNING, jobId, null, null, true, false);
	}

	/**
	 * Claims a waiting run: moves it from SUBMITTED to RUNNING and records when it
	 * started. The update matches only a SUBMITTED row, so when two servers try to
	 * claim the same run, one of them wins.
	 *
	 * @param runId the run
	 * @param jobId the job that runs it
	 * @return whether this call claimed the run; false when it is not SUBMITTED,
	 *         such as when another server claimed it first or it was cancelled
	 */
	public static boolean markRunningIfSubmitted(String runId, String jobId) {
		// Only from SUBMITTED, recording the start time, and only a row the working
		// run has not claimed to read: of a start and a claim, one wins
		return updateStatusIfCurrent(runId, AgentRunStatus.SUBMITTED, AgentRunStatus.RUNNING, jobId, null, null, true,
				false, true);
	}

	/**
	 * Records the id of the room message that holds the run's question.
	 *
	 * @param runId     the run
	 * @param messageId the message's id, or null
	 */
	public static void markInputMessage(String runId, String messageId) {
		updateMessageId(runId, "INPUT_MESSAGE_ID", messageId);
	}

	/**
	 * Records the id of the room message that holds the run's final reply.
	 *
	 * @param runId     the run
	 * @param messageId the message's id, or null
	 */
	public static void markFinalOutputMessage(String runId, String messageId) {
		updateMessageId(runId, "FINAL_OUTPUT_MESSAGE_ID", messageId);
	}

	/**
	 * Marks a run completed with its final output.
	 *
	 * @param runId       the run
	 * @param jobId       the job that ran it
	 * @param finalOutput its final text
	 * @return whether the run is now completed; false when it was cancelled first,
	 *         and stays cancelled
	 */
	public static boolean markCompleted(String runId, String jobId, String finalOutput) {
		// Records the completion time; a cancelled run is left as it is
		return updateStatus(runId, AgentRunStatus.COMPLETED, jobId, finalOutput, null, false, true);
	}

	/**
	 * Marks a run failed that still produced final output, such as one that ran out
	 * of turns.
	 *
	 * @param runId        the run
	 * @param jobId        the job that ran it
	 * @param finalOutput  its final text
	 * @param errorMessage why it did not complete
	 * @return whether the run is now failed; false when it was cancelled first, and
	 *         stays cancelled
	 */
	public static boolean markIncomplete(String runId, String jobId, String finalOutput, String errorMessage) {
		// Records the completion time; a cancelled run is left as it is
		return updateStatus(runId, AgentRunStatus.FAILED, jobId, finalOutput, errorMessage, false, true);
	}

	/**
	 * Marks a run failed.
	 *
	 * @param runId        the run
	 * @param jobId        the job that ran it
	 * @param errorMessage why it failed
	 * @return whether the run is now failed; false when it was cancelled first, and
	 *         stays cancelled
	 */
	public static boolean markFailed(String runId, String jobId, String errorMessage) {
		// Records the completion time; a cancelled run is left as it is
		return updateStatus(runId, AgentRunStatus.FAILED, jobId, null, errorMessage, false, true);
	}

	/**
	 * Fails a run that has not started, such as one whose background user could not
	 * be authorized.
	 *
	 * @param runId        the run
	 * @param jobId        the job recorded for it
	 * @param errorMessage why it failed
	 * @return whether this call failed it; false when it is not SUBMITTED
	 */
	public static boolean markFailedIfSubmitted(String runId, String jobId, String errorMessage) {
		// Only from SUBMITTED, recording the completion time
		return updateStatusIfCurrent(runId, AgentRunStatus.SUBMITTED, AgentRunStatus.FAILED, jobId, null, errorMessage,
				false, true);
	}

	/**
	 * Transition a run from RUNNING to INPUT_REQUIRED. Called by the worker when
	 * the harness pauses on {@code SMSS_MCP_EXECUTION=ask} tools.
	 */
	public static void markInputRequired(String runId, String jobId) {
		// Only a RUNNING run pauses, so a run cancelled meanwhile stays cancelled
		updateStatusIfCurrent(runId, AgentRunStatus.RUNNING, AgentRunStatus.INPUT_REQUIRED, jobId, null, null, false,
				false);
	}

	/**
	 * Transition a run from INPUT_REQUIRED back to SUBMITTED so the worker picks it
	 * up and resumes. Called by {@code AgentToolDecisionHandler} after the user's
	 * decision has been written to the room.
	 */
	public static boolean markResumed(String runId, String jobId) {
		// Only from INPUT_REQUIRED, so a repeated resume, or one for a cancelled run,
		// changes nothing
		return updateStatusIfCurrent(runId, AgentRunStatus.INPUT_REQUIRED, AgentRunStatus.SUBMITTED, jobId, null, null,
				false, false);
	}

	/**
	 * Completes a person's task with their answer, while it still waits for one.
	 *
	 * @param runId       the task's run
	 * @param finalOutput the person's answer
	 * @return whether this call completed it; false when it was not waiting for
	 *         input
	 */
	static boolean markCompletedIfInputRequired(String runId, String finalOutput) {
		// Only from INPUT_REQUIRED, recording the completion time; the run id is
		// recorded as the job id, as it is when the row is made
		return updateStatusIfCurrent(runId, AgentRunStatus.INPUT_REQUIRED, AgentRunStatus.COMPLETED, runId, finalOutput,
				null, false, true);
	}

	/**
	 * Fails a person's task they declined, while it still waits for their answer.
	 *
	 * @param runId        the task's run
	 * @param errorMessage the decline, with its reason when given
	 * @return whether this call failed it; false when it was not waiting for input
	 */
	static boolean markFailedIfInputRequired(String runId, String errorMessage) {
		// Only from INPUT_REQUIRED, recording the completion time; the run id is
		// recorded as the job id, as it is when the row is made
		return updateStatusIfCurrent(runId, AgentRunStatus.INPUT_REQUIRED, AgentRunStatus.FAILED, runId, null,
				errorMessage, false, true);
	}

	/**
	 * Cancels a run that has not finished, recording why and when. A stop, a
	 * cascade, a room closed under a waiting run, and the run's own thread when it
	 * sees it was stopped all call it.
	 *
	 * @param runId        the run
	 * @param jobId        the job recorded for it
	 * @param errorMessage why it was cancelled
	 * @return whether this call cancelled the run; false when it had already
	 *         finished, was already cancelled, or has no row
	 */
	public static boolean markCancelledIfNotTerminal(String runId, String jobId, String errorMessage) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		try {
			// Only while the run is SUBMITTED, RUNNING or INPUT_REQUIRED: a finished run
			// keeps its outcome, and a second cancel matches no row, so the first cancel's
			// reason and time stay
			// A message the working run is taking over is left to that run, which reads
			// it or puts it back in line
			String query = "UPDATE AGENT_RUN SET STATUS = ?, JOB_ID = ?, ERROR_MESSAGE = ?, COMPLETED_AT = ? "
					+ "WHERE RUN_ID = ? AND STATUS IN (?, ?, ?) AND QUEUE_STATE IS NULL";
			ps = db.getPreparedStatement(query);
			int idx = 1;
			ps.setString(idx++, AgentRunStatus.CANCELLED.name());
			setNullableString(ps, idx++, jobId);
			setClob(db, ps, idx++, errorMessage);
			ps.setTimestamp(idx++, Utility.getCurrentSqlTimestampUTC());
			ps.setString(idx++, runId);
			ps.setString(idx++, AgentRunStatus.SUBMITTED.name());
			ps.setString(idx++, AgentRunStatus.RUNNING.name());
			ps.setString(idx++, AgentRunStatus.INPUT_REQUIRED.name());
			// One row changed means this call cancelled the run
			int updated = ps.executeUpdate();
			commitIfNeeded(ps);
			return updated > 0;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to cancel AGENT_RUN runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, null);
		}
	}

	/**
	 * Sets a run's status, unless it was cancelled: a cancel is final, so a run
	 * that fails or ends after it was stopped, or after its room closed under it,
	 * keeps the reason and time it was cancelled with.
	 *
	 * @return whether the row changed; false when the run is cancelled or has no
	 *         row
	 */
	private static boolean updateStatus(String runId, AgentRunStatus status, String jobId, String finalOutput,
			String errorMessage, boolean setStartedAt, boolean setCompletedAt) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		try {
			// Always the status and job; then the text, error and times the caller asks
			// for. A null text or error leaves its column as it is
			StringBuilder query = new StringBuilder("UPDATE AGENT_RUN SET STATUS = ?, JOB_ID = ?");
			if (finalOutput != null) {
				query.append(", FINAL_OUTPUT = ?");
			}
			if (errorMessage != null) {
				query.append(", ERROR_MESSAGE = ?");
			}
			if (setStartedAt) {
				query.append(", STARTED_AT = ?");
			}
			if (setCompletedAt) {
				query.append(", COMPLETED_AT = ?");
			}
			// Any status but CANCELLED, a row with no status included: a cancel is final,
			// so a late outcome from the run's thread cannot overwrite it
			query.append(" WHERE RUN_ID = ? AND (STATUS IS NULL OR STATUS <> ?)");

			// Bound in the order the columns were added
			ps = db.getPreparedStatement(query.toString());
			int idx = 1;
			ps.setString(idx++, status.name());
			setNullableString(ps, idx++, jobId);
			if (finalOutput != null) {
				setClob(db, ps, idx++, finalOutput);
			}
			if (errorMessage != null) {
				setClob(db, ps, idx++, errorMessage);
			}
			if (setStartedAt) {
				ps.setTimestamp(idx++, Utility.getCurrentSqlTimestampUTC());
			}
			if (setCompletedAt) {
				ps.setTimestamp(idx++, Utility.getCurrentSqlTimestampUTC());
			}
			// The WHERE values: the run, then the status it must not hold
			ps.setString(idx++, runId);
			ps.setString(idx++, AgentRunStatus.CANCELLED.name());
			// Zero rows change when the run is cancelled or has no row
			int changed = ps.executeUpdate();
			commitIfNeeded(ps);
			return changed > 0;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to update AGENT_RUN status for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, null);
		}
	}

	/**
	 * Moves a run to the next status only while it holds the current one. The
	 * status condition makes the move a compare-and-set: of two callers making the
	 * same move, one changes the row and the other changes nothing.
	 *
	 * @param runId          the run
	 * @param currentStatus  the status the run must hold
	 * @param nextStatus     the status it moves to
	 * @param jobId          the job recorded for it
	 * @param finalOutput    its final text, or null to leave the column as it is
	 * @param errorMessage   its error, or null to leave the column as it is
	 * @param setStartedAt   whether to record the start time
	 * @param setCompletedAt whether to record the completion time
	 * @return whether the row changed; false when the run holds another status or
	 *         has no row
	 */
	private static boolean updateStatusIfCurrent(String runId, AgentRunStatus currentStatus, AgentRunStatus nextStatus,
			String jobId, String finalOutput, String errorMessage, boolean setStartedAt, boolean setCompletedAt) {
		return updateStatusIfCurrent(runId, currentStatus, nextStatus, jobId, finalOutput, errorMessage, setStartedAt,
				setCompletedAt, false);
	}

	/**
	 * The same compare-and-set, optionally only for a row whose QUEUE_STATE is
	 * empty.
	 *
	 * @param unclaimedOnly whether the row must also have no QUEUE_STATE
	 */
	private static boolean updateStatusIfCurrent(String runId, AgentRunStatus currentStatus, AgentRunStatus nextStatus,
			String jobId, String finalOutput, String errorMessage, boolean setStartedAt, boolean setCompletedAt,
			boolean unclaimedOnly) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		try {
			// Always the status and job; then the text, error and times the caller asks
			// for. A null text or error leaves its column as it is
			StringBuilder query = new StringBuilder("UPDATE AGENT_RUN SET STATUS = ?, JOB_ID = ?");
			if (finalOutput != null) {
				query.append(", FINAL_OUTPUT = ?");
			}
			if (errorMessage != null) {
				query.append(", ERROR_MESSAGE = ?");
			}
			if (setStartedAt) {
				query.append(", STARTED_AT = ?");
			}
			if (setCompletedAt) {
				query.append(", COMPLETED_AT = ?");
			}
			// Only while the run holds currentStatus, so a run another caller moved, or
			// cancelled, is left alone
			query.append(" WHERE RUN_ID = ? AND STATUS = ?");
			if (unclaimedOnly) {
				query.append(" AND QUEUE_STATE IS NULL");
			}

			// Bound in the order the columns were added
			ps = db.getPreparedStatement(query.toString());
			int idx = 1;
			ps.setString(idx++, nextStatus.name());
			setNullableString(ps, idx++, jobId);
			if (finalOutput != null) {
				setClob(db, ps, idx++, finalOutput);
			}
			if (errorMessage != null) {
				setClob(db, ps, idx++, errorMessage);
			}
			if (setStartedAt) {
				ps.setTimestamp(idx++, Utility.getCurrentSqlTimestampUTC());
			}
			if (setCompletedAt) {
				ps.setTimestamp(idx++, Utility.getCurrentSqlTimestampUTC());
			}
			// The WHERE values: the run, then the status it must hold
			ps.setString(idx++, runId);
			ps.setString(idx++, currentStatus.name());
			// One row changed means this call made the move
			int updated = ps.executeUpdate();
			commitIfNeeded(ps);
			return updated > 0;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to update AGENT_RUN status for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, null);
		}
	}

	/**
	 * Store progress independently of the request and final outcome, including
	 * failed runs.
	 */
	public static void updateProgress(String runId, Map<String, Object> progress) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		try {
			// Only the progress column, whatever the run's status
			ps = db.getPreparedStatement("UPDATE AGENT_RUN SET PROGRESS_JSON = ? WHERE RUN_ID = ?");
			setClob(db, ps, 1, GSON.toJson(progress));
			ps.setString(2, runId);
			ps.executeUpdate();
			commitIfNeeded(ps);
		} catch (Exception e) {
			throw new IllegalStateException("Failed to persist progress for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, null);
		}
	}

	/**
	 * Records a message id in one of the run's two message-id columns.
	 *
	 * @param runId      the run
	 * @param columnName INPUT_MESSAGE_ID or FINAL_OUTPUT_MESSAGE_ID
	 * @param messageId  the room message's id; null or blank stores NULL
	 */
	private static void updateMessageId(String runId, String columnName, String messageId) {
		IRDBMSEngine db = SystemEngineRegistry.getModelInferenceLogsDb();
		PreparedStatement ps = null;
		try {
			// The column name goes into the SQL text, so only the two known names pass
			String safeColumnName = safeMessageIdColumn(columnName);
			// Written whatever the run's status
			String query = "UPDATE AGENT_RUN SET " + safeColumnName + " = ? WHERE RUN_ID = ?";
			ps = db.getPreparedStatement(query);
			setNullableString(ps, 1, messageId);
			ps.setString(2, runId);
			ps.executeUpdate();
			commitIfNeeded(ps);
		} catch (Exception e) {
			throw new IllegalStateException("Failed to update AGENT_RUN " + columnName + " for runId=" + runId, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(db, null, ps, null);
		}
	}

	/**
	 * Checks a column name against the two message-id columns, so only those names
	 * reach the SQL text.
	 *
	 * @param columnName the column asked for
	 * @return the matching column name
	 * @throws IllegalArgumentException for any other name
	 */
	private static String safeMessageIdColumn(String columnName) {
		// Each name returns a literal, so the SQL never holds the caller's string
		if ("INPUT_MESSAGE_ID".equals(columnName)) {
			return "INPUT_MESSAGE_ID";
		}
		if ("FINAL_OUTPUT_MESSAGE_ID".equals(columnName)) {
			return "FINAL_OUTPUT_MESSAGE_ID";
		}
		throw new IllegalArgumentException("Unsupported AGENT_RUN message-id column: " + columnName);
	}

	/**
	 * Rebuilds a run's request from its row: from REQUEST_JSON when the row holds
	 * it, otherwise from the row's own columns with the default turn and reflection
	 * limits.
	 *
	 * @param rs      the row
	 * @param insight the insight the request carries, or null
	 * @return the request
	 * @throws Exception when a column cannot be read
	 */
	private static AgentRunRequest requestFromRow(ResultSet rs, Insight insight) throws Exception {
		String requestJson = rs.getString("REQUEST_JSON");
		// The row holds the request as submitted, as JSON
		if (requestJson != null && !requestJson.trim().isEmpty()) {
			Map<String, Object> persisted = GSON.fromJson(requestJson, REQUEST_MAP_TYPE);
			AgentRunRequest request = AgentRunRequest.fromPersistedMap(persisted, insight);
			if (request != null) {
				// The row's PARENT_RUN_ID fills in a parent the stored request lacks
				String parentRunId = rs.getString("PARENT_RUN_ID");
				return request.getParentRunId() == null && parentRunId != null ? request.withParentRunId(parentRunId)
						: request;
			}
		}
		// No stored request: the row's own columns, with the default turn and
		// reflection limits and no parameters or media
		return new AgentRunRequest(rs.getString("ROOM_ID"), rs.getString("INPUT"), rs.getString("MODEL_ID"),
				rs.getString("HARNESS_TYPE"), rs.getString("WORKSPACE_ID"), AgentRunContext.DEFAULT_MAX_TURNS,
				AgentRunContext.DEFAULT_MAX_REFLECTIONS, null, null, null, null, insight)
				.withParentRunId(rs.getString("PARENT_RUN_ID"));
	}

	/**
	 * Rebuilds a run's request from a row read as a map, the same way
	 * {@link #requestFromRow} reads a result set row.
	 *
	 * @param row     the row, keyed by the selector aliases
	 * @param insight the insight the request carries, or null
	 * @return the request
	 */
	private static AgentRunRequest requestFromMap(Map<String, Object> row, Insight insight) {
		String requestJson = ValueUtils.toStringOrNull(row.get("requestJson"));
		// The row holds the request as submitted, as JSON
		if (requestJson != null) {
			Map<String, Object> persisted = GSON.fromJson(requestJson, REQUEST_MAP_TYPE);
			AgentRunRequest request = AgentRunRequest.fromPersistedMap(persisted, insight);
			if (request != null) {
				// The row's parent run id fills in a parent the stored request lacks
				String parentRunId = ValueUtils.toStringOrNull(row.get("parentRunId"));
				return request.getParentRunId() == null && parentRunId != null ? request.withParentRunId(parentRunId)
						: request;
			}
		}
		// No stored request: the row's own columns, with the default turn and
		// reflection limits and no parameters or media
		return new AgentRunRequest(ValueUtils.toStringOrNull(row.get("roomId")),
				ValueUtils.toStringOrNull(row.get("input")), ValueUtils.toStringOrNull(row.get("modelId")),
				ValueUtils.toStringOrNull(row.get("harnessType")), ValueUtils.toStringOrNull(row.get("workspaceId")),
				AgentRunContext.DEFAULT_MAX_TURNS, AgentRunContext.DEFAULT_MAX_REFLECTIONS, null, null, null, null,
				insight).withParentRunId(ValueUtils.toStringOrNull(row.get("parentRunId")));
	}

	/**
	 * Reads a run's stored request with no insight, for whether a person or an
	 * agent carried the run out.
	 *
	 * @param json the stored request
	 * @return the request, or null when there is none or it does not parse
	 */
	private static AgentRunRequest requestFromJson(String json) {
		try {
			// A null column reads as no request
			return json == null ? null : AgentRunRequest.fromPersistedMap(GSON.fromJson(json, REQUEST_MAP_TYPE), null);
		} catch (RuntimeException e) {
			// A request that does not parse reads as none rather than failing the list
			return null;
		}
	}

	/** Reads a status column; null when it is blank. */
	private static AgentRunStatus parseRunStatus(String value) {
		if (value == null || value.trim().isEmpty()) {
			return null;
		}
		return AgentRunStatus.valueOf(value.trim());
	}

	/**
	 * The caller's primary login, whose id and login type their runs store.
	 *
	 * @param insight the caller's insight
	 * @return the login
	 * @throws SecurityException when the caller is not signed in
	 */
	private static AccessToken resolveInsightLogin(Insight insight) {
		// The primary login, whose id and type the caller's runs store; a missing user,
		// id or provider is refused
		User user = insight == null ? null : insight.getUser();
		AccessToken login = user == null ? null : user.getPrimaryLoginToken();
		if (login == null || login.getId() == null || login.getId().isBlank() || login.getProvider() == null) {
			throw new SecurityException("AGENT_RUN access requires an authenticated user");
		}
		return login;
	}

	/**
	 * The caller's id and login type, from the primary login of the insight's user.
	 *
	 * @param insight the caller's insight
	 * @return the user id and login type
	 * @throws SecurityException when the caller is not signed in
	 */
	private static Pair<String, String> resolveInsightUser(Insight insight) {
		AccessToken login = resolveInsightLogin(insight);
		return Pair.with(login.getId(), login.getProvider().getLabel());
	}

	/** Binds a string, or SQL NULL when it is null or blank. */
	private static void setNullableString(PreparedStatement ps, int idx, String value) throws Exception {
		if (value == null || value.trim().isEmpty()) {
			ps.setNull(idx, Types.VARCHAR);
		} else {
			ps.setString(idx, value);
		}
	}

	/** Binds a CLOB the way the database takes one, or SQL NULL for null. */
	private static void setClob(IRDBMSEngine db, PreparedStatement ps, int idx, String value) throws Exception {
		if (value == null) {
			ps.setNull(idx, Types.CLOB);
		} else {
			// Each database binds a CLOB its own way, through its query util
			db.getQueryUtil().handleInsertionOfClob(ps, value, idx, GSON);
		}
	}

	/** Commits the statement's write unless its connection auto-commits. */
	private static void commitIfNeeded(PreparedStatement ps) throws Exception {
		// A connection that does not auto-commit holds the write until it is committed
		if (!ps.getConnection().getAutoCommit()) {
			ps.getConnection().commit();
		}
	}

	/**
	 * Reads one run's row, selected with {@link #ACTIVITY_LOG_COLUMNS}, into the
	 * map the run views and APIs return.
	 *
	 * @param rs the row
	 * @return the run's details
	 * @throws SQLException when a column cannot be read
	 */
	private static Map<String, Object> runMapFromRow(ResultSet rs) throws SQLException {
		Map<String, Object> map = new HashMap<>();
		// The run's ids and its room
		map.put("runId", rs.getString("RUN_ID"));
		map.put("parentRunId", rs.getString("PARENT_RUN_ID"));
		map.put("roomId", rs.getString("ROOM_ID"));
		map.put("roomName", rs.getString("ROOM_NAME"));
		// closed once its row is marked inactive; a room with no row, or no value, is
		// open
		boolean roomActive = rs.getBoolean("ROOM_IS_ACTIVE");
		map.put("isRoomClosed", !roomActive && !rs.wasNull());
		// The agent, model, harness and job, then status, question, answer and error
		map.put("workspaceId", rs.getString("WORKSPACE_ID"));
		map.put("modelId", rs.getString("MODEL_ID"));
		map.put("harnessType", rs.getString("HARNESS_TYPE"));
		map.put("jobId", rs.getString("JOB_ID"));
		map.put("status", rs.getString("STATUS"));
		map.put("input", rs.getString("INPUT"));
		map.put("inputMessageId", rs.getString("INPUT_MESSAGE_ID"));
		map.put("finalText", rs.getString("FINAL_OUTPUT"));
		map.put("finalOutputMessageId", rs.getString("FINAL_OUTPUT_MESSAGE_ID"));
		map.put("errorMessage", rs.getString("ERROR_MESSAGE"));
		// Only on a message that never ran as its own run: READ or REMOVED
		String queueState = rs.getString("QUEUE_STATE");
		if (queueState != null) {
			map.put("queueState", queueState);
		}
		// The progress last stored on the row
		String progressJson = rs.getString("PROGRESS_JSON");
		if (progressJson != null && !progressJson.isBlank()) {
			map.put("progress", GSON.fromJson(progressJson, Map.class));
		}
		// A run executing on this server has its live progress in memory, which
		// replaces the stored copy
		Map<String, Object> liveProgress = prerna.reactor.agent.runtime.AgentRunProgress
				.activeSnapshot(rs.getString("RUN_ID"));
		if (liveProgress != null) {
			map.put("progress", liveProgress);
		}
		// Times as strings, and the run's user
		map.put("dateCreated", ValueUtils.toStringOrNull(rs.getTimestamp("DATE_CREATED")));
		map.put("startedAt", ValueUtils.toStringOrNull(rs.getTimestamp("STARTED_AT")));
		map.put("completedAt", ValueUtils.toStringOrNull(rs.getTimestamp("COMPLETED_AT")));
		map.put("userId", rs.getString("USER_ID"));
		map.put("userType", rs.getString("USER_TYPE"));
		// No artifacts unless the delivery details below list an available one
		map.put("artifacts", new ArrayList<>());
		addDeliveryMetadata(map);
		// The outcome summary, read from the map built above
		map.put("taskOutcome", AgentTaskOutcome.fromRun(map));
		return map;
	}

	/**
	 * Project code-owned delivery evidence independently of the run's execution
	 * status.
	 */
	static void addDeliveryMetadata(Map<String, Object> run) {
		// Only a run whose progress holds a workflow map has delivery details
		if (!(run.get("progress") instanceof Map<?, ?> progress)
				|| !(progress.get("workflow") instanceof Map<?, ?> workflow)) {
			return;
		}
		// The review outcome, copied
		if (workflow.get("reviewOutcome") instanceof Map<?, ?> review) {
			run.put("reviewOutcome", new HashMap<>(review));
		}
		// A warning that is not blank becomes the run's warning list
		if (workflow.get("warning") instanceof String warning && !warning.isBlank()) {
			run.put("warnings", List.of(warning));
		}
		// An artifact the workflow marks available becomes the run's artifact list
		if (workflow.get("artifact") instanceof Map<?, ?> artifact && "available".equals(artifact.get("status"))) {
			run.put("artifacts", List.of(new HashMap<>(artifact)));
		}
	}
}
