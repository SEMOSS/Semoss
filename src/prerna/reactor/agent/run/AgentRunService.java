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

import java.sql.Timestamp;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import com.github.f4b6a3.uuid.alt.GUID;
import com.google.gson.Gson;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.auth.utils.SecurityUserUtils;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomMessageStore;
import prerna.engine.impl.model.RoomUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.message.AbstractMessage;
import prerna.engine.impl.model.message.AgentRunMessageContext;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.reactor.agent.AgentRunner;
import prerna.reactor.agent.AgentUserContent;
import prerna.reactor.agent.ClaudeCodeAgentHarness;
import prerna.reactor.agent.a2a.ExternalAgents;
import prerna.reactor.agent.runtime.SemossAgentHarness;
import prerna.reactor.agent.stream.AgentRunStreamService;
import prerna.reactor.agent.stream.AgentStreamItems;
import prerna.reactor.agent.stream.ClaudeCodeRunActivityAdapter;
import prerna.reactor.agent.subagent.AgentSubAgentRegistry;
import prerna.reactor.agent.subagent.SubAgentMeta;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * The entry point for agent runs. Reactors, REST resources, and subagent
 * spawning all go through this singleton rather than touching the store or the
 * queue loop directly.
 *
 * <p>
 * Submitting is asynchronous: {@link #run} and {@link #runWithId} persist an
 * {@code AGENT_RUN} row, wake the queue loop, and return an
 * {@link AgentRunHandle} immediately, so the caller's HTTP request is never
 * held open for the length of an agent run. Callers that do want to block ask
 * for it explicitly with {@link #waitForRun}, which polls until the run settles
 * or the timeout expires.
 *
 * <p>
 * {@link #stop} and {@link #cancelRun} both end a run. They differ in who is
 * asking: {@code stop} serves a user request and validates the run exists
 * first, while {@code cancelRun} serves the platform cancelling on its own
 * behalf, such as a parent run cascading a cancel to its subagents. Either way
 * the durable status is what stops a run executing on another node.
 */
public final class AgentRunService {

	/** The logger for this class. */
	private static final Logger logger = LogManager.getLogger(AgentRunService.class);
	/** Parses the JSON text in the tool fields of pending actions. */
	private static final Gson GSON = new Gson();

	/**
	 * The setting that holds how long {@link #waitForRun} waits by default, in ms.
	 */
	private static final String WAIT_TIMEOUT_MS = "AGENT_RUN_WAIT_TIMEOUT_MS";
	/**
	 * How long {@link #waitForRun} waits when neither the caller nor the setting
	 * gives a time: one hour.
	 */
	private static final long DEFAULT_WAIT_TIMEOUT_MS = 3600000L;
	/** Why a run in a closed room is refused, or cancelled before it starts */
	static final String ROOM_CLOSED_MESSAGE = "Room is closed";
	/** Why the runs of a room an admin closes are cancelled. */
	private static final String ADMIN_CLOSED_MESSAGE = "Agent run cancelled: an admin closed the room";
	/** Why the runs of a room its user closes are cancelled. */
	private static final String OWNER_CLOSED_MESSAGE = "Agent run cancelled: its user closed the room";
	/** How many reads closing a room makes at most while following its runs */
	private static final int MAX_ROOM_TREE_READS = 1000;
	/**
	 * How long a user's stop waits for the room while the run's thread unwinds, so
	 * the stop's answer usually names the saved question and reply. A run stuck in
	 * a provider call keeps the room longer; its own thread saves the turn later.
	 */
	private static final long STOP_SAVE_WAIT_MS = 2000L;
	/**
	 * How long a waiting message can stay where it should have moved on before it
	 * reads as stalled: first in line with nothing working in the room, or claimed
	 * by a run that never saved it. Its server restarted, or the run that claimed
	 * it died.
	 */
	private static final long STALLED_AFTER_SECONDS = 60L;
	/** The one instance, which {@link #get} returns. */
	private static final AgentRunService INSTANCE = new AgentRunService();

	/**
	 * Starts the submitted runs on this server and delivers child runs' results.
	 */
	private final AgentRunQueueLoop queueLoop;

	/**
	 * What closing a user's room covers.
	 *
	 * @param rooms each room it closes, the room itself first, with the id and
	 *              login type of the user it belongs to
	 * @param runs  the runs in those rooms and every run below them, the last found
	 *              first, so a child is cancelled before the run waiting on it
	 */
	record RoomTree(Map<String, Pair<String, String>> rooms, List<Map<String, Object>> runs) {
	}

	/**
	 * What closing a user's room did.
	 *
	 * @param agentId         the agent the room's runs belong to
	 * @param closedRoomIds   the rooms closed: the room and its subagents' rooms
	 * @param cancelledRunIds the runs it cancelled; runs that had finished are left
	 *                        as they were
	 */
	public record RoomClosure(String agentId, List<String> closedRoomIds, List<String> cancelledRunIds) {
	}

	/** The one instance every caller shares. */
	public static AgentRunService get() {
		return INSTANCE;
	}

	/** Creates the queue loop, whose thread starts on the first signal. */
	private AgentRunService() {
		this.queueLoop = new AgentRunQueueLoop();
	}

	/**
	 * Submits a run under the calling thread's job id, or under a fresh id when the
	 * thread has none or a run already has it, and returns its handle at once.
	 *
	 * @param request what to run, with the insight of the user it runs for
	 * @return the run's handle, SUBMITTED
	 */
	public AgentRunHandle run(AgentRunRequest request) {
		String runId = resolveRunId(request.getInsight());
		return runWithId(runId, request);
	}

	/**
	 * Submits a run under an id the caller chose, such as a subagent's, and returns
	 * its handle at once.
	 *
	 * @param runId   the id for the run, which no run may have yet
	 * @param request what to run, with the insight of the user it runs for
	 * @return the run's handle, SUBMITTED
	 * @throws IllegalArgumentException when the id is blank or already used
	 */
	public AgentRunHandle runWithId(String runId, AgentRunRequest request) {
		// A run id is required
		if (runId == null || runId.trim().isEmpty()) {
			throw new IllegalArgumentException("runId is required");
		}
		String resolvedRunId = runId.trim();
		// One row per run: an id already used is refused
		if (AgentRunStore.runExists(resolvedRunId)) {
			throw new IllegalArgumentException("AGENT_RUN already exists for runId=" + resolvedRunId);
		}
		// The caller keeps its user: the run's handle does not own it
		return submitNewRun(resolvedRunId, request, false);
	}

	/**
	 * Records a run as SUBMITTED, opens its live stream, keeps the submitter's
	 * context for the run's thread and wakes the queue loop, which starts the run
	 * once its room is free.
	 *
	 * @param runId    the run's id
	 * @param request  what to run
	 * @param ownsUser whether the run's handle owns the request's user, and calls
	 *                 its removeUserMemory when the run ends
	 * @return the run's handle, SUBMITTED
	 * @throws IllegalStateException when the room is closed
	 */
	private AgentRunHandle submitNewRun(String runId, AgentRunRequest request, boolean ownsUser) {
		// A question sent as rich HTML is checked and sanitized before it is stored;
		// plain text is left as it is
		request = request.withNormalizedUserContent();
		// The run belongs to the primary login of the insight's user
		String userId = resolveUserId(request.getInsight());
		String userType = resolveUserType(request.getInsight());
		// A guardrail, the room's user or an admin closed it; no agent runs in it
		// again.
		if (ModelInferenceLogsUtils.isRoomInActive(Pair.with(userId, userType), request.getRoomId())) {
			throw new IllegalStateException(ROOM_CLOSED_MESSAGE);
		}
		// Callers name the same harness for every agent, so an external agent's own is
		// set here, before the run is recorded
		request = withAgentHarness(request, Pair.with(userId, userType));
		// The AGENT_RUN row, SUBMITTED, with the user's id and login type
		AgentRunStore.insertSubmitted(runId, request, userId, userType);
		// A harness that publishes stream items gets the run's live stream on this
		// server, which pollers drain
		if (supportsCanonicalStreaming(request.getHarnessType())) {
			AgentRunStreamService.get().register(runId);
		}
		// The submitter's user and context, kept for the run's own thread
		queueLoop.rememberInsight(runId, request.getInsight(), ownsUser);
		// Wakes the queue loop, which claims the room and starts the run
		queueLoop.signal();
		// The caller gets the handle without waiting for the run
		return new AgentRunHandle(runId, request.getRoomId(), AgentRunStatus.SUBMITTED);
	}

	/**
	 * Submit deterministic server-owned work through the normal RunAgent queue
	 * path.
	 */
	boolean runBackgroundWithIdIfAbsent(String runId, AgentRunRequest request) {
		// A background run needs an id and an insight that carries its user
		if (runId == null || runId.isBlank() || request == null || request.getInsight() == null) {
			throw new IllegalArgumentException("Background agent submission requires runId and an execution Insight");
		}
		String resolvedRunId = runId.trim();
		// Whether this call recorded the run; only then does its handle own the user
		boolean submitted = false;
		try {
			// Submitted only when no run has the id; a retry of the same work finds the row
			if (!AgentRunStore.runExists(resolvedRunId)) {
				submitNewRun(resolvedRunId, request, true);
				submitted = true;
			}
		} catch (RuntimeException e) {
			// The room lease normally serializes this path. If a retry raced the first
			// insert, the deterministic run already represents the requested work.
			if (!AgentRunStore.runExists(resolvedRunId)) {
				throw e;
			}
		} finally {
			// A submitted run's handle owns the background user; otherwise release it here.
			if (!submitted) {
				request.getInsight().getUser().removeUserMemory();
			}
		}
		// The run was recorded before: the queue loop is still woken to scan for it
		if (!submitted) {
			queueLoop.signal();
		}
		return submitted;
	}

	/**
	 * Creates the minimal authenticated context required by logged-out background
	 * work.
	 */
	static Insight createBackgroundExecutionInsight(String userId, AgentRunRequest request) {
		// A run with no stored owner is refused
		if (request == null || userId == null || userId.isBlank()) {
			throw new SecurityException("Agent run is missing its durable owner identity");
		}
		// The owner's login type and the agent come from the run's stored request
		return createBackgroundExecutionInsight(userId, request.getOwnerAuthType(), request.getWorkspaceId());
	}

	/**
	 * Builds an insight for a user who is not signed in, from a stored id and login
	 * type, once the account is found to exist and not be locked.
	 *
	 * @param userId      the user's id
	 * @param authType    the login type, as a provider's label or name
	 * @param workspaceId the agent, set as the insight's project, or null
	 * @return the insight, carrying the user
	 * @throws SecurityException when the id or the type is missing or invalid, or
	 *                           the account is missing or locked
	 */
	static Insight createBackgroundExecutionInsight(String userId, String authType, String workspaceId) {
		// The id and the login type are both required: an id alone is not a user
		if (userId == null || userId.isBlank()) {
			throw new SecurityException("Agent run is missing its durable owner identity");
		}
		if (authType == null || authType.isBlank()) {
			throw new SecurityException("Agent run is missing its durable owner authentication type");
		}
		// An unknown type maps to GENERIC, so the type must match the label or the name
		// of the provider found
		AuthProvider provider = AuthProvider.getProviderFromString(authType);
		if (!provider.getLabel().equalsIgnoreCase(authType) && !provider.name().equalsIgnoreCase(authType)) {
			throw new SecurityException("Agent run owner authentication type is invalid");
		}
		// The account still exists under that login type
		if (!SecurityQueryUtils.isUserType(userId, provider)) {
			throw new SecurityException("Agent run owner no longer exists");
		}
		// A locked account runs nothing; LOCKED is the first column read
		Object[] accountState = SecurityQueryUtils.getUserLockAndLastLoginAndLastPassReset(userId, provider);
		if (accountState.length > 0 && Boolean.TRUE.equals(accountState[0])) {
			throw new SecurityException("Agent run owner is locked");
		}

		// A login token for the account, with the metadata stored for it
		AccessToken token = new AccessToken();
		token.setProvider(provider);
		token.setId(userId);
		SecurityUserUtils.loadUserMetadata(token);
		// A user with that one login as its primary login
		User user = new User();
		user.setAccessToken(token);
		user.setPrimaryLogin(provider);

		// The insight carries the user, and the agent as its project when one is given
		Insight insight = new Insight();
		insight.setUser(user);
		if (workspaceId != null && !workspaceId.isBlank()) {
			insight.setProjectId(workspaceId);
			insight.setContextProjectId(workspaceId);
		}
		return insight;
	}

	/**
	 * Queue one terminal child's single-message delivery behind its parent room
	 * turn.
	 */
	public void queueChildCompletion(String childRunId) {
		queueLoop.enqueueChildCompletion(childRunId);
	}

	/**
	 * Rebuild lightweight delivery work from durable child rows when a room is
	 * loaded.
	 */
	public void queueChildCompletionsForRoom(String parentRoomId, Insight insight) {
		try {
			// The child rows read are the signed in user's; with no user the method returns
			// without waking the loop
			Pair<String, String> user = resolveUser(insight);
			if (user == null) {
				return;
			}
			// Each child that ended but whose result is missing from the parent's room, or
			// whose follow-up run is missing, goes back on the delivery queue
			for (String childRunId : ChildRunCompletionService.findUndeliveredChildIdsForRoom(parentRoomId, user)) {
				queueLoop.enqueueChildCompletion(childRunId);
			}
		} catch (Exception e) {
			// A failure is only logged, so the caller's read goes on
			logger.warn("Unable to queue child completions for roomId={}: {}", parentRoomId, e.getMessage(), e);
		}
		// Starts the loop, and with it the one-time recovery scan, on the first room
		// open.
		queueLoop.signal();
	}

	/**
	 * Wake up the queue loop and remember the insight for a resumed run. Called by
	 * {@code AgentToolDecisionHandler}, which runs on the user's HTTP request
	 * thread and has a valid Insight. This ensures the queue loop can resume the
	 * run on this node without needing cross-node insight reconstruction.
	 */
	public void signalWorkerForResume(String runId, prerna.om.Insight insight) {
		// The approving user's insight is kept for the resumed run's thread
		if (runId != null && !runId.trim().isEmpty() && insight != null) {
			queueLoop.rememberInsight(runId, insight);
			// A resumed SEMOSS run streams again: its stream is opened on this server when
			// none is held here
			try {
				AgentRunRecord record = AgentRunStore.getRun(runId, insight);
				if (record != null && record.request() != null && isSemossHarness(record.request().getHarnessType())) {
					AgentRunStreamService.get().register(runId);
				}
			} catch (Exception e) {
				// stream re-registration is best-effort
			}
		}
		// Wakes the queue loop, which starts the run once it is SUBMITTED again
		queueLoop.signal();
	}

	/**
	 * Resumes a trace-authorized Automation run with its persisted owner room while
	 * retaining the approving editor's insight for model and tool authorization.
	 *
	 * <p>
	 * Generic agent APIs must use {@link #signalWorkerForResume(String, Insight)}.
	 *
	 * @param runId     agent run identifier
	 * @param insight   approving Automation editor insight
	 * @param ownerRoom room loaded under the durable agent-run owner
	 */
	public void signalWorkerForAutomationResume(String runId, Insight insight, Room ownerRoom) {
		// The run, the editor's insight and the owner's room are all required
		if (runId == null || runId.isBlank() || insight == null || ownerRoom == null) {
			throw new IllegalArgumentException("Automation resume requires runId, insight, and owner room.");
		}
		// The editor's insight runs the models and tools, and the owner's room is the
		// one the run continues in
		queueLoop.rememberAutomationResume(runId, insight, ownerRoom);
		// A resumed SEMOSS run streams again: its stream is opened on this server when
		// none is held here
		try {
			AgentRunRecord record = AgentRunStore.getRunForAutomation(runId, insight);
			if (record != null && record.request() != null && isSemossHarness(record.request().getHarnessType())) {
				AgentRunStreamService.get().register(runId);
			}
		} catch (Exception e) {
			// Stream re-registration is best-effort.
		}
		// Wakes the queue loop, which starts the run once it is SUBMITTED again
		queueLoop.signal();
	}

	/**
	 * Returns one of the caller's runs, with the approvals it waits on.
	 *
	 * @param runId   agent run identifier
	 * @param insight the caller's insight
	 * @return agent run details
	 * @throws IllegalArgumentException when the id is blank, or the caller has no
	 *                                  run with it
	 */
	public Map<String, Object> getRun(String runId, Insight insight) {
		// A run id is required
		if (runId == null || runId.trim().isEmpty()) {
			throw new IllegalArgumentException("runId is required");
		}
		// Read only when it is the caller's run; another user's run reads as missing
		Map<String, Object> run = AgentRunStore.getRunMap(runId, insight);
		if (run == null) {
			throw new IllegalArgumentException("No AGENT_RUN found for runId=" + runId);
		}
		// A run waiting for input lists the approvals it waits on
		populatePendingActions(run, runId);
		return run;
	}

	/**
	 * Returns one of the caller's runs, with its room messages when asked.
	 *
	 * @param runId           agent run identifier
	 * @param insight         the caller's insight
	 * @param includeMessages whether to include the run's room messages
	 * @return agent run details
	 */
	public Map<String, Object> getRun(String runId, Insight insight, boolean includeMessages) {
		Map<String, Object> run = getRun(runId, insight);
		// Without messages, the run as read
		if (!includeMessages) {
			return run;
		}

		// The messages come from the caller's copy of the run's room
		return attachMessages(run, runId, resolveUser(insight));
	}

	/**
	 * Returns an agent run through Automation's trace-authorized access path.
	 *
	 * <p>
	 * The Automation reactor must verify project access and the exact persisted
	 * Automation run, node, and agent-run relationship before calling this method.
	 *
	 * @param runId           agent run identifier
	 * @param insight         current Automation editor insight
	 * @param includeMessages whether room messages should be included
	 * @return agent run details
	 */
	public Map<String, Object> getRunForAutomation(String runId, Insight insight, boolean includeMessages) {
		// A run id is required
		if (runId == null || runId.isBlank()) {
			throw new IllegalArgumentException("runId is required");
		}
		// Read for any owner: the Automation reactor checked the trace first
		Map<String, Object> run = AgentRunStore.getRunMapForAutomation(runId);
		if (run == null) {
			throw new IllegalArgumentException("No AGENT_RUN found for runId=" + runId);
		}
		// A run waiting for input lists the approvals it waits on
		populatePendingActions(run, runId);
		// Messages are read from the owner's room, as the owner sees them
		if (includeMessages) {
			attachMessages(run, runId, runOwner(run));
		}
		// The owner's id and login type are left out of what the editor gets
		run.remove("userId");
		run.remove("userType");
		return run;
	}

	/**
	 * Returns any user's agent run, for the admin Agent Runs page. Its messages are
	 * read from its user's room, as the run's owner sees them.
	 *
	 * @param access          proof that the caller is an admin
	 * @param runId           agent run identifier
	 * @param includeMessages whether room messages should be included
	 * @return agent run details, with the user who ran it
	 * @throws SecurityException when {@code access} is missing
	 */
	public Map<String, Object> getRunForAdmin(AdminAccess access, String runId, boolean includeMessages) {
		// Refused without the admin proof
		AdminAccess.require(access);
		// A run id is required
		if (runId == null || runId.isBlank()) {
			throw new IllegalArgumentException("runId is required");
		}
		String trimmed = runId.trim();
		// Any user's run, with the user who ran it
		Map<String, Object> run = AgentRunStore.getRunMapForAdmin(access, trimmed);
		if (run == null) {
			throw new IllegalArgumentException("No AGENT_RUN found for runId=" + trimmed);
		}
		// A run waiting for input lists the approvals it waits on
		populatePendingActions(run, trimmed);
		// Messages are read from the room of the run's user
		if (includeMessages) {
			attachMessages(run, trimmed, runOwner(run));
		}
		return run;
	}

	/**
	 * Closes any user's room as an admin, for the admin Agent Runs page, so that no
	 * agent runs in it again: every run in it and its subagents' rooms that has not
	 * finished is cancelled as a stop would, even while it executes, then the rooms
	 * are closed, then any run that started meanwhile is cancelled too. The user no
	 * longer sees the rooms in their conversations. The close is recorded in the
	 * audit trail as {@code AGENT_ROOM_CLOSE}, with the admin as its actor.
	 *
	 * @param admin    the user closing the room, who must be an admin
	 * @param roomId   the room to close
	 * @param userId   the user the room belongs to
	 * @param userType the login type of {@code userId}, or null to match the id
	 *                 under any type
	 * @return the rooms closed and the runs cancelled
	 * @throws SecurityException when {@code admin} is not an admin; nothing is read
	 *                           or closed
	 */
	public RoomClosure closeRoomForAdmin(User admin, String roomId, String userId, String userType) {
		// Refused unless the user is an admin, before anything is read
		AdminAccess.of(admin);
		// Cancels the runs of the room and its subagents' rooms, and closes the rooms
		RoomClosure closure = closeRoomTree(roomId, userId, userType, ADMIN_CLOSED_MESSAGE);
		// The audit trail records the close, with the admin as its actor
		UserAuditTrailUtils.recordAgentRoomClose(admin, closure.agentId(), roomId, userId, userType,
				closure.closedRoomIds(), closure.cancelledRunIds());
		return closure;
	}

	/**
	 * Closes one of the caller's own rooms so that no agent runs in it again, as an
	 * admin closing it would. The rooms and runs are the caller's own, by the id
	 * and login type of their primary login, so no one else's are touched.
	 *
	 * @param roomId  the caller's room to close
	 * @param insight the caller's insight
	 * @return the rooms closed and the runs cancelled
	 * @throws SecurityException when the caller is not signed in
	 */
	public RoomClosure closeRoom(String roomId, Insight insight) {
		// The caller's primary login names the rooms and runs that are theirs
		String userId = resolveUserId(insight);
		if (userId == null || userId.isBlank()) {
			throw new SecurityException("Closing a room requires an authenticated user");
		}
		// Closed as an admin closing it would, with the owner's reason stored
		return closeRoomTree(roomId, userId, resolveUserType(insight), OWNER_CLOSED_MESSAGE);
	}

	/**
	 * Cancels every run of a user's room and its subagents' rooms that has not
	 * finished, closes the rooms, then cancels any run that started meanwhile. The
	 * runs are cancelled first because a run whose room closes under it fails on
	 * its next model call instead.
	 *
	 * @param roomId   the room to close
	 * @param userId   the user the room belongs to
	 * @param userType the login type of {@code userId}, or null to match the id
	 *                 under any type
	 * @param message  why the runs were cancelled, stored as their error
	 * @return the rooms closed and the runs cancelled
	 */
	private RoomClosure closeRoomTree(String roomId, String userId, String userType, String message) {
		// The room, the rooms its runs reach, and every run below them
		RoomTree tree = roomTree(roomId, userId, userType);
		// The user has no runs in the room, so there is nothing to close
		if (tree.runs().isEmpty()) {
			throw new IllegalArgumentException("No agent runs found in roomId=" + roomId + " for this user");
		}
		// Unfinished runs are cancelled before the rooms close
		List<String> cancelledRunIds = cancelUnfinished(tree, message);
		List<String> closedRoomIds = new ArrayList<>();
		// Each room is marked inactive for its user. A room read as inactive afterwards
		// has its Redis copy of the messages dropped and counts as closed
		for (Map.Entry<String, Pair<String, String>> room : tree.rooms().entrySet()) {
			if (!ModelInferenceLogsUtils.doSetRoomToInactive(room.getValue(), room.getKey())) {
				logger.warn("Unable to close roomId={}; its runs are still cancelled", room.getKey());
			} else if (ModelInferenceLogsUtils.isRoomInActive(room.getValue(), room.getKey())) {
				// a subagent's room with no messages yet has no row to close
				RoomMessageStore.evictRedisProjection(room.getKey());
				closedRoomIds.add(room.getKey());
			}
		}
		// A run that started while the rooms closed is cancelled too
		cancelledRunIds.addAll(cancelUnfinished(roomTree(roomId, userId, userType), message));
		logger.info("Closed roomId={} ({}): {} rooms closed, {} runs cancelled", roomId, message, closedRoomIds.size(),
				cancelledRunIds.size());
		return new RoomClosure(agentIdOf(roomId.trim(), tree.runs()), closedRoomIds, cancelledRunIds);
	}

	/**
	 * Cancels the runs of a room tree that have not finished.
	 *
	 * @param tree    the rooms and runs
	 * @param message why the runs were cancelled, stored as their error
	 * @return the runs this call cancelled
	 */
	private List<String> cancelUnfinished(RoomTree tree, String message) {
		List<String> cancelled = new ArrayList<>();
		for (Map<String, Object> run : tree.runs()) {
			String runId = ValueUtils.trimToNull(run.get("runId"));
			// Closing a room does not wait on each run's room: a run whose room is
			// busy saves its own turn as its thread unwinds
			if (runId != null && isUnfinished(run)
					&& cancelAndRelease(runId, ValueUtils.trimToNull(run.get("parentRunId")), message, 0L)) {
				cancelled.add(runId);
			}
		}
		return cancelled;
	}

	/**
	 * Collects what closing a user's room covers: the runs in the room, every run
	 * below them wherever it runs, and the runs in each room they reach, such as a
	 * continuation a subagent's result started in its own room.
	 *
	 * @param roomId   the room to close
	 * @param userId   the user the room belongs to
	 * @param userType the login type of {@code userId}, or null to match the id
	 *                 under any type
	 * @return the rooms and runs it covers; no runs when the user has none in the
	 *         room
	 */
	static RoomTree roomTree(String roomId, String userId, String userType) {
		// The owner's id and login type; a null type matches the id alone
		String owner = userId.trim();
		String type = ValueUtils.trimToNull(userType);
		// Each room found, mapped to its owner, starting with the room itself
		Map<String, Pair<String, String>> rooms = new LinkedHashMap<>();
		rooms.put(roomId.trim(), Pair.with(owner, type));
		// Two work lists: the rooms whose runs are still to be read, and the runs whose
		// subagent runs are still to be read
		Deque<String> roomsToRead = new ArrayDeque<>(List.of(roomId.trim()));
		Deque<String> runsToFollow = new ArrayDeque<>();
		// The runs found, in the order found, and their ids, so none is taken twice
		List<Map<String, Object>> found = new ArrayList<>();
		Set<String> seen = new HashSet<>();
		// Each read is one query, and the count caps the walk
		int reads = 0;
		// One read per pass, while work is left and the cap is not reached
		while ((!roomsToRead.isEmpty() || !runsToFollow.isEmpty()) && reads < MAX_ROOM_TREE_READS) {
			reads++;
			// The next room's runs of the owner; once no room is left to read, the subagent
			// runs of the next run, of any user
			List<Map<String, Object>> reached = roomsToRead.isEmpty()
					? AgentRunStore.getSubagentRunsOfAnyUser(runsToFollow.poll())
					: AgentRunStore.getUserRunsForRoom(roomsToRead.poll(), owner, type);
			// A run with no id, another user's run, or one already found is skipped
			for (Map<String, Object> run : reached) {
				String runId = ValueUtils.trimToNull(run.get("runId"));
				if (runId == null || !isOwnersRun(run, owner, type) || !seen.add(runId)) {
					continue;
				}
				// The run is kept, and its subagent runs are read later
				found.add(run);
				runsToFollow.add(runId);
				// Its room is read too when not known yet, such as a subagent's room
				String runRoomId = ValueUtils.trimToNull(run.get("roomId"));
				if (runRoomId != null && rooms.putIfAbsent(runRoomId, Pair.with(owner, type)) == null) {
					roomsToRead.add(runRoomId);
				}
			}
		}
		// The cap ends the walk; the runs found so far are still returned
		if (reads >= MAX_ROOM_TREE_READS) {
			logger.warn("Closing roomId={} stopped following its runs after {} reads", roomId, reads);
		}
		// The last found first, so a child run comes before the run that spawned it
		List<Map<String, Object>> lastFoundFirst = new ArrayList<>(found);
		Collections.reverse(lastFoundFirst);
		return new RoomTree(rooms, lastFoundFirst);
	}

	/**
	 * Whether a run is the room owner's: a subagent runs as the user who started
	 * its parent, so any other user's run is never theirs to close. A run that
	 * stores no login type matches the id alone.
	 */
	private static boolean isOwnersRun(Map<String, Object> run, String owner, String type) {
		String runType = ValueUtils.trimToNull(run.get("userType"));
		return owner.equals(ValueUtils.trimToNull(run.get("userId")))
				&& (type == null || runType == null || type.equals(runType));
	}

	/**
	 * Whether a run read as a map has not finished: submitted, running or waiting
	 * for input
	 */
	private static boolean isUnfinished(Map<String, Object> run) {
		String status = ValueUtils.trimToNull(run.get("status"));
		return AgentRunStatus.SUBMITTED.name().equals(status) || AgentRunStatus.RUNNING.name().equals(status)
				|| AgentRunStatus.INPUT_REQUIRED.name().equals(status);
	}

	/**
	 * The agent of a room's runs, chosen as the admin room list chooses it: the
	 * greatest agent id of the runs in the room.
	 */
	private static String agentIdOf(String roomId, List<Map<String, Object>> runs) {
		String agentId = null;
		// Only runs in the room itself count. A run's agent is its workspace id, and
		// the greatest one wins
		for (Map<String, Object> run : runs) {
			String runAgentId = ValueUtils.trimToNull(run.get("workspaceId"));
			if (runAgentId != null && roomId.equals(ValueUtils.trimToNull(run.get("roomId")))
					&& (agentId == null || runAgentId.compareTo(agentId) > 0)) {
				agentId = runAgentId;
			}
		}
		return agentId;
	}

	/**
	 * Waits for one of the caller's runs to end or pause for input, reading it once
	 * a second, and returns it with its messages.
	 *
	 * @param runId     agent run identifier
	 * @param insight   the caller's insight
	 * @param timeoutMs how long to wait; 0 or less uses the
	 *                  AGENT_RUN_WAIT_TIMEOUT_MS setting, one hour by default
	 * @return agent run details with its messages, and waitTimedOut, true when the
	 *         wait ended before the run did
	 * @throws InterruptedException when the waiting thread is interrupted
	 */
	public Map<String, Object> waitForRun(String runId, Insight insight, long timeoutMs) throws InterruptedException {
		// A run id is required
		if (runId == null || runId.trim().isEmpty()) {
			throw new IllegalArgumentException("runId is required");
		}
		// The caller's timeout, else the setting, else one hour
		long effectiveTimeoutMs = timeoutMs > 0 ? timeoutMs : getLongProperty(WAIT_TIMEOUT_MS, DEFAULT_WAIT_TIMEOUT_MS);
		long deadline = System.currentTimeMillis() + effectiveTimeoutMs;
		// Each pass reads the run as the caller: another user's run throws as missing
		while (true) {
			Map<String, Object> run = getRun(runId, insight);
			// isTerminalStatus also returns true for INPUT_REQUIRED, the synchronous
			// wait boundary: the run pauses for user input but is not itself terminal.
			if (isTerminalStatus(String.valueOf(run.get("status")))) {
				Map<String, Object> result = getRun(runId, insight, true);
				result.put("waitTimedOut", false);
				return result;
			}
			// Past the deadline, the run is returned as it is, unfinished
			long remaining = deadline - System.currentTimeMillis();
			if (remaining <= 0) {
				Map<String, Object> result = getRun(runId, insight, true);
				result.put("waitTimedOut", true);
				return result;
			}
			// Reads again in a second, or at the deadline when that comes first
			Thread.sleep(Math.min(1000L, remaining));
		}
	}

	/**
	 * Stops one of the caller's runs and returns it as stopped.
	 *
	 * @param runId   agent run identifier
	 * @param insight the caller's insight
	 * @return agent run details
	 * @throws IllegalArgumentException when the id is blank, or the caller has no
	 *                                  run with it
	 */
	public Map<String, Object> stop(String runId, Insight insight) {
		// A run id is required
		if (runId == null || runId.trim().isEmpty()) {
			throw new IllegalArgumentException("runId is required");
		}
		// The caller's own run; another user's run reads as missing
		AgentRunRecord record = AgentRunStore.getRun(runId, insight);
		if (record == null) {
			throw new IllegalArgumentException("No AGENT_RUN found for runId=" + runId);
		}
		// Waits a little for the room, so the snapshot below usually names the
		// saved question and reply
		cancelAndRelease(runId, record.request() == null ? null : record.request().getParentRunId(),
				"Agent run cancelled", STOP_SAVE_WAIT_MS);
		// Read after the save, so it carries the turn's message ids when saved
		return getRun(runId, insight);
	}

	/**
	 * Cancels a run on behalf of someone stopping it, frees what it holds on this
	 * node, and saves its turn to its room when the room is free.
	 *
	 * @param runId       the run to cancel
	 * @param parentRunId the run that spawned it, or null for a root run
	 * @param message     why the run was cancelled, stored as its error
	 * @param saveWaitMs  how long to wait for the room to save the run's turn
	 * @return {@code true} when this call moved the run to CANCELLED, {@code false}
	 *         when it had already settled
	 */
	private boolean cancelAndRelease(String runId, String parentRunId, String message, long saveWaitMs) {
		// Frees the room even when the run's thread cannot be interrupted out of a
		// blocking call. A run queued here or executing on another node has nothing to
		// free locally; marking it cancelled below is what stops it.
		queueLoop.cancel(runId);
		// Cancels the run's subagents spawned on this server, and interrupts the CLI
		// harness sidecar bound to the run's job, when there is one
		prerna.reactor.agent.AgentCancelHook.onStop(runId);
		// The run's row turns CANCELLED, unless the run already ended
		if (!AgentRunStore.markCancelledIfNotTerminal(runId, runId, message)) {
			return false;
		}
		// Ends the run's stream, keeping the reply text streaming now as what the
		// user saw
		notifyStreamCancelled(runId, message);
		// Approvals the stopped run was waiting on, or the person's open request.
		AgentRunActionStore.cancelPendingForRun(runId);
		// The question and the partial reply go to the room when it is free
		// within the wait; otherwise the run's own thread saves them
		saveStoppedTurn(runId, saveWaitMs);
		// A child cancelled while idle has no executor to report it.
		if (parentRunId != null) {
			queueChildCompletion(runId);
		}
		return true;
	}

	/**
	 * Saves a cancelled run's question and the reply it had streamed to its room,
	 * when the room frees up within {@code waitMs}. The run's own thread, or the
	 * next run in the room, saves the turn when this cannot, so a failure here is
	 * only logged.
	 */
	private static void saveStoppedTurn(String runId, long waitMs) {
		try {
			AgentRunConversation.trySaveStoppedTurn(runId, waitMs);
		} catch (RuntimeException e) {
			logger.warn("AgentRunService: could not save the turn of stopped runId={} yet: {}", runId, e.getMessage(),
					e);
		}
	}

	/**
	 * Stops a run through Automation's trace-authorized access path.
	 *
	 * <p>
	 * The Automation reactor must verify project edit access and the exact
	 * persisted trace before invoking this owner-independent operation.
	 *
	 * @param runId   agent run identifier
	 * @param insight current Automation editor insight
	 * @return terminal agent run details
	 */
	public Map<String, Object> stopForAutomation(String runId, Insight insight) {
		// A run id is required
		if (runId == null || runId.isBlank()) {
			throw new IllegalArgumentException("runId is required");
		}
		// Read for any owner: the Automation reactor checked the trace first
		AgentRunRecord record = AgentRunStore.getRunForAutomation(runId, insight);
		if (record == null) {
			throw new IllegalArgumentException("No AGENT_RUN found for runId=" + runId);
		}
		// Frees the room on this server and interrupts the run's thread, when the run
		// executes here
		queueLoop.cancel(runId);
		// Cancels the run's subagents spawned on this server, and interrupts the CLI
		// harness sidecar bound to the run's job, when there is one
		prerna.reactor.agent.AgentCancelHook.onStop(runId);
		String message = "Agent run cancelled by an Automation project editor";
		// The row turns CANCELLED unless the run already ended; only then are its
		// stream ended and its approvals cancelled
		if (AgentRunStore.markCancelledIfNotTerminal(runId, runId, message)) {
			notifyStreamCancelled(runId, message);
			AgentRunActionStore.cancelPendingForRun(runId);
			// Saves the turn only when the room is free now; otherwise the run's
			// own thread saves it
			saveStoppedTurn(runId, 0L);
		}
		// The run as the editor sees it, without messages
		return getRunForAutomation(runId, insight, false);
	}

	/**
	 * Whether one of the caller's runs is working in a room: running, paused for
	 * input, or resumed and about to continue.
	 *
	 * @param roomId  the room
	 * @param insight the caller's insight
	 * @return whether a run works there now
	 */
	public boolean isRunWorking(String roomId, Insight insight) {
		return AgentRunStore.getWorkingRunMap(roomId, insight) != null;
	}

	/**
	 * Whether one of the caller's subagents still works in a room's folder, which
	 * it can share with the run that started it and go on using after that run has
	 * ended.
	 *
	 * @param roomId  the room whose folder is shared
	 * @param insight the caller's insight
	 * @return whether a subagent is using the folder or is about to
	 */
	public boolean isSubagentUsingFolderOf(String roomId, Insight insight) {
		return AgentRunStore.isSubagentUsingFolderOf(roomId, insight);
	}

	/**
	 * Returns the caller's run working in a room, and the messages they sent while
	 * a run worked there that still wait, oldest first. A room that is not the
	 * caller's has neither.
	 *
	 * @param roomId  the room
	 * @param insight the caller's insight
	 * @return {@code activeRun}: the working run's runId, status and steerable, or
	 *         null; and {@code waiting}: each message's runId, delivery, input,
	 *         hasAttachments, dateCreated and state, WAITING or STALLED
	 * @throws IllegalArgumentException when the room id is blank
	 */
	public Map<String, Object> getQueue(String roomId, Insight insight) {
		// A room id is required
		if (roomId == null || roomId.trim().isEmpty()) {
			throw new IllegalArgumentException("roomId is required");
		}
		String room = roomId.trim();
		// The caller's run that holds the room's turn: running, paused, or resumed
		Map<String, Object> working = AgentRunStore.getWorkingRunMap(room, insight);
		Map<String, Object> activeRun = null;
		if (working != null) {
			activeRun = new HashMap<>();
			activeRun.put("runId", working.get("runId"));
			activeRun.put("status", working.get("status"));
			// Only the SEMOSS harness reads a message between its steps, and not in a run
			// whose progress says it takes none
			boolean takesNone = working.get("progress") instanceof Map<?, ?> progress
					&& Boolean.FALSE.equals(progress.get("steerable"));
			activeRun.put("steerable", isSemossHarness((String) working.get("harnessType")) && !takesNone);
		}
		// The caller's messages that never started, oldest first
		List<AgentRunStore.WaitingRun> rows = AgentRunStore.getWaitingRuns(room, resolveUser(insight));
		Timestamp stalledBefore = Timestamp
				.valueOf(Utility.getCurrentSqlTimestampUTC().toLocalDateTime().minusSeconds(STALLED_AFTER_SECONDS));
		// With nothing working, the first in line starts within a second or so. When it
		// has not for a while, the server that took it in no longer holds it, and
		// nothing behind it starts either
		boolean lineStalled = false;
		if (working == null && !rows.isEmpty()) {
			Timestamp since = rows.getFirst().dateCreated();
			Timestamp lastEnd = AgentRunStore.getLastCompletedAt(room, resolveUser(insight));
			if (since == null || (lastEnd != null && lastEnd.after(since))) {
				since = lastEnd;
			}
			lineStalled = since != null && since.before(stalledBefore);
		}
		List<Map<String, Object>> waiting = new ArrayList<>();
		for (AgentRunStore.WaitingRun row : rows) {
			AgentRunRequest request = row.request();
			// Only what the person sent while a run worked: a run the platform queued,
			// such as the follow-up to a child's result, is not theirs to remove
			if (request == null || request.getDelivery() == null) {
				continue;
			}
			Map<String, Object> message = new HashMap<>();
			message.put("runId", row.runId());
			message.put("delivery", request.getDelivery());
			// The words the person typed, as a run's question shows them
			message.put("input", AgentRunner.userText(request.getAgentParamMap(), request.getInput()));
			if (AgentUserContent.isRich(request.getAgentParamMap())) {
				message.put(AgentUserContent.FORMAT_KEY, request.getAgentParamMap().get(AgentUserContent.FORMAT_KEY));
			}
			message.put("hasAttachments", request.hasMedia());
			message.put("dateCreated", ValueUtils.toStringOrNull(row.dateCreated()));
			// A claim is a run reading the message now; one that stays was cut off
			boolean stalled = row.claimedAt() == null ? lineStalled : row.claimedAt().before(stalledBefore);
			message.put("state", stalled ? "STALLED" : "WAITING");
			waiting.add(message);
		}
		Map<String, Object> queue = new HashMap<>();
		queue.put("roomId", room);
		queue.put("activeRun", activeRun);
		queue.put("waiting", waiting);
		return queue;
	}

	/**
	 * Removes one of the caller's messages that still waits, so it never runs. The
	 * removal is one conditional update: when the message started as a run, or the
	 * working run read it, first, nothing is removed and the answer says so.
	 *
	 * @param runId   the waiting message's run
	 * @param insight the caller's insight
	 * @return runId, removed, and the row's status and queueState after the call
	 * @throws IllegalArgumentException when the id is blank, or the caller has no
	 *                                  run with it
	 */
	public Map<String, Object> removeQueued(String runId, Insight insight) {
		// A run id is required
		if (runId == null || runId.trim().isEmpty()) {
			throw new IllegalArgumentException("runId is required");
		}
		String id = runId.trim();
		// The caller's own message; another user's reads as missing
		AgentRunRecord record = AgentRunStore.getRun(id, insight);
		if (record == null) {
			throw new IllegalArgumentException("No AGENT_RUN found for runId=" + id);
		}
		// Only a message sent while a run worked, which is what the queue lists. A
		// claim older than the limit was cut off before the message was saved
		boolean removed = record.request() != null && record.request().getDelivery() != null
				&& AgentRunStore.removeWaitingRun(id, Timestamp.valueOf(
						Utility.getCurrentSqlTimestampUTC().toLocalDateTime().minusSeconds(STALLED_AFTER_SECONDS)));
		if (removed) {
			// Its stream ends here when this server took the message in. The queue loop of
			// the server that holds the sender's context lets it go on its next pass
			AgentRunStreamService.get().markTerminal(id);
		}
		Map<String, Object> result = new HashMap<>();
		result.put("runId", id);
		result.put("removed", removed);
		// What became of it, so a caller that lost the race can say why
		Map<String, Object> run = AgentRunStore.getRunMap(id, insight);
		if (run != null) {
			result.put("status", run.get("status"));
			if (run.containsKey("queueState")) {
				result.put("queueState", run.get("queueState"));
			}
		}
		return result;
	}

	/**
	 * Cancels a run without the caller-facing checks {@link #stop} performs. Used
	 * for cascades, where the run is being cancelled on the platform's behalf
	 * rather than a user's.
	 *
	 * @return {@code true} when this call moved the run to CANCELLED, {@code false}
	 *         when it had already settled
	 */
	public boolean cancelRun(String runId, String reason) {
		// A blank run id cancels nothing
		if (runId == null || runId.trim().isEmpty()) {
			return false;
		}
		// The reason given, or a default one, is stored as the run's error
		String message = reason == null || reason.trim().isEmpty() ? "Agent run cancelled" : reason.trim();
		// Frees the room on this server and interrupts the run's thread, when the run
		// executes here
		queueLoop.cancel(runId);
		// The row turns CANCELLED unless the run already ended
		boolean cancelled = AgentRunStore.markCancelledIfNotTerminal(runId, runId, message);
		// Ends the run's stream and cancels the approvals it waited on
		if (cancelled) {
			notifyStreamCancelled(runId, message);
			AgentRunActionStore.cancelPendingForRun(runId);
			// Saves the turn only when the room is free now; otherwise the run's
			// own thread saves it
			saveStoppedTurn(runId, 0L);
		}
		return cancelled;
	}

	/**
	 * Snapshot of one run shaped for the agent streaming poll contract.
	 */
	public Map<String, Object> getRunSnapshot(String runId, Insight insight) {
		// A run id is required
		if (runId == null || runId.trim().isEmpty()) {
			throw new IllegalArgumentException("runId is required");
		}
		// The caller's own run; another user's run reads as missing
		Map<String, Object> run = AgentRunStore.getRunMap(runId, insight);
		if (run == null) {
			throw new IllegalArgumentException("No AGENT_RUN found for runId=" + runId);
		}
		// The fields every poll carries
		Map<String, Object> snapshot = new HashMap<>();
		snapshot.put("runId", run.get("runId"));
		snapshot.put("roomId", run.get("roomId"));
		snapshot.put("status", run.get("status"));
		snapshot.put("inputMessageId", run.get("inputMessageId"));
		snapshot.put("finalOutputMessageId", run.get("finalOutputMessageId"));
		snapshot.put("finalText", run.get("finalText"));
		snapshot.put("errorMessage", run.get("errorMessage"));
		// The run's progress, when the run map has it
		if (run.containsKey("progress")) {
			snapshot.put("progress", run.get("progress"));
		}
		// Only on a message that never ran as a run of its own: READ when the working
		// run read it, REMOVED when its sender removed it
		if (run.containsKey("queueState")) {
			snapshot.put("queueState", run.get("queueState"));
		}
		// The other fields a poll carries, when the run map has them
		for (String key : List.of("artifacts", "reviewOutcome", "warnings", "taskOutcome")) {
			if (run.containsKey(key)) {
				snapshot.put(key, run.get(key));
			}
		}
		// A run waiting for input lists the approvals it waits on; others list none
		List<Map<String, Object>> pendingActions = new ArrayList<>();
		if (AgentRunStatus.INPUT_REQUIRED.name().equals(String.valueOf(run.get("status")))) {
			try {
				pendingActions = normalizePendingActions(AgentRunActionStore.getPendingActions(runId));
			} catch (Exception e) {
				// best-effort - snapshot still carries the run status
			}
		}
		snapshot.put("pendingActions", pendingActions);
		return snapshot;
	}

	/**
	 * The request with the harness its agent needs: the external agents' one when
	 * the agent it names, or else the one its room is bound to, runs outside the
	 * platform.
	 *
	 * @param request what to run
	 * @param user    the run's user, who owns the room
	 * @return the request, changed only for an external agent
	 * @throws IllegalArgumentException when an external agent is run as a subagent
	 */
	private static AgentRunRequest withAgentHarness(AgentRunRequest request, Pair<String, String> user) {
		String workspaceId = ValueUtils.trimToNull(request.getWorkspaceId());
		if (workspaceId == null) {
			workspaceId = ValueUtils.trimToNull(request.getParamMap().get(AgentRunner.PARAM_WORKSPACE_ID));
		}
		if (workspaceId == null) {
			List<Map<String, Object>> options = ModelInferenceLogsUtils.getRoomOptions(request.getRoomId(), user);
			workspaceId = options == null || options.isEmpty() ? null
					: AgentRunner.extractWorkspaceIdFromOptionField(roomWorkspace(options.get(0)));
		}
		String harnessType = ExternalAgents.harnessFor(workspaceId, request.getHarnessType());
		if (!ExternalAgents.isExternalHarness(harnessType)) {
			return request;
		}
		if (request.getParentRunId() != null) {
			throw new IllegalArgumentException("An external agent cannot be used as a subagent yet");
		}
		return request.withHarnessType(harnessType);
	}

	/** The workspace field of a room's options, from the row that holds them, or null. */
	private static Object roomWorkspace(Map<String, Object> row) {
		return row.get("OPTIONS") instanceof Map<?, ?> options ? options.get("workspace") : null;
	}

	/**
	 * Whether a harness keeps its conversation in the room's messages, so the turn
	 * of a run that was stopped or failed is saved there too.
	 */
	static boolean keepsTurnsInRoom(String harnessType) {
		return isSemossHarness(harnessType) || ExternalAgents.isExternalHarness(harnessType);
	}

	/** Whether a harness type names the SEMOSS harness, as a blank type does. */
	static boolean isSemossHarness(String harnessType) {
		return harnessType == null || harnessType.trim().isEmpty()
				|| SemossAgentHarness.NAME.equalsIgnoreCase(harnessType.trim());
	}

	/**
	 * Whether a run of the harness publishes items to its live stream: the SEMOSS
	 * harness does, and so do the CLI harness whose activity is mapped to the same
	 * items and the harness for external agents.
	 */
	private static boolean supportsCanonicalStreaming(String harnessType) {
		return isSemossHarness(harnessType) || ExternalAgents.isExternalHarness(harnessType)
				|| ClaudeCodeAgentHarness.NAME.equalsIgnoreCase(ValueUtils.trimToNull(harnessType));
	}

	/**
	 * Ends a cancelled run's live stream and, when this server spawned the run as a
	 * subagent, shows the cancel on its parent's stream.
	 *
	 * @param runId   the cancelled run
	 * @param message why it was cancelled
	 */
	private static void notifyStreamCancelled(String runId, String message) {
		AgentRunStreamService streams = AgentRunStreamService.get();
		// Ends the stream and keeps the reply text streaming at this point
		streams.markTerminal(runId);
		// The spawn record of a subagent spawned on this server, if any
		SubAgentMeta meta = AgentSubAgentRegistry.getManager().lookup(runId);
		// A subagent's parent sees it cancelled, with the reason
		if (meta != null && meta.getParentJobId() != null && !meta.getParentJobId().isBlank()) {
			Map<String, Object> item = AgentStreamItems.subagentItem(runId, meta.getAlias(), meta.getChildRoomId(),
					meta.getWorkspaceId(), AgentRunStatus.CANCELLED.name());
			item.put("error", AgentStreamItems.truncate(message, AgentStreamItems.MAX_RESULT_PREVIEW_CHARS));
			streams.publishSubagentCompleted(meta.getParentJobId(), item);
		}
	}

	/**
	 * Parses the JSON text of each pending action's tool arguments, tool metadata
	 * and edited arguments into maps.
	 */
	private static List<Map<String, Object>> normalizePendingActions(List<Map<String, Object>> actions) {
		// No actions gives an empty list
		if (actions == null) {
			return new ArrayList<>();
		}
		for (Map<String, Object> action : actions) {
			normalizeJsonField(action, "toolArgs");
			normalizeJsonField(action, "toolMeta");
			normalizeJsonField(action, "editedArgs");
		}
		return actions;
	}

	/**
	 * Puts the approvals a run waits on in its run map, under pendingActions: empty
	 * unless the run is INPUT_REQUIRED.
	 */
	private static void populatePendingActions(Map<String, Object> run, String runId) {
		// Empty by default, which stays for a run not waiting for input
		run.put("pendingActions", new ArrayList<>());
		if (!AgentRunStatus.INPUT_REQUIRED.name().equals(String.valueOf(run.get("status")))) {
			return;
		}
		// The pending actions, with their JSON fields parsed
		try {
			run.put("pendingActions", normalizePendingActions(AgentRunActionStore.getPendingActions(runId)));
		} catch (Exception e) {
			// Pending-action enrichment is best-effort.
		}
	}

	/**
	 * Adds the room messages a run wrote to its run map, under messages, read from
	 * the given user's copy of the run's room.
	 *
	 * @param run   the run map
	 * @param runId the run
	 * @param user  the id and login type of the user whose copy of the room is
	 *              read, or null
	 * @return the same run map
	 */
	private static Map<String, Object> attachMessages(Map<String, Object> run, String runId,
			Pair<String, String> user) {
		String roomId = ValueUtils.trimToNull(run.get("roomId"));
		// The run's room as the user holds it; none without a room id or a user
		Room room = roomId != null && user != null ? ModelInferenceLogsUtils.getRoomById(roomId, user) : null;
		// The messages tagged with the run, in the shape the UIs read
		List<Map<String, Object>> messages = room == null ? new ArrayList<>() : collectRunMessages(room, runId);
		// One CLI harness keeps its activity in a transcript, which is merged in
		// between the run's question and its final reply
		if (ClaudeCodeAgentHarness.NAME.equalsIgnoreCase(ValueUtils.trimToNull(run.get("harnessType")))) {
			messages = ClaudeCodeRunActivityAdapter.projectMessages(run, messages);
		}
		run.put("messages", messages);
		return run;
	}

	/**
	 * Replaces a JSON text field of an action with the map it holds, or with null
	 * when the text is blank, malformed or not a JSON object.
	 */
	private static void normalizeJsonField(Map<String, Object> action, String key) {
		Object value = action.get(key);
		// A field that is not text, such as null, stays as it is
		if (!(value instanceof String)) {
			return;
		}
		String json = ((String) value).trim();
		// Blank text becomes null
		if (json.isEmpty()) {
			action.put(key, null);
			return;
		}
		// A JSON object becomes a map; any other JSON value becomes null
		try {
			Object parsed = GSON.fromJson(json, Object.class);
			action.put(key, parsed instanceof Map ? parsed : null);
		} catch (Exception e) {
			// Malformed JSON becomes null and is logged
			action.put(key, null);
			logger.warn("AgentRunService: malformed {} JSON on actionId={}", key, action.get("actionId"));
		}
	}

	/**
	 * Reads a setting as a positive whole number, or the default when it is
	 * missing, not a number, or not positive.
	 */
	private static long getLongProperty(String key, long defaultValue) {
		String value = Utility.getDIHelperProperty(key);
		// A missing setting uses the default
		if (value == null || value.trim().isEmpty()) {
			return defaultValue;
		}
		// Only a positive number replaces the default
		try {
			long parsed = Long.parseLong(value.trim());
			return parsed > 0 ? parsed : defaultValue;
		} catch (NumberFormatException e) {
			return defaultValue;
		}
	}

	/** The primary login id of the insight's user, or null when there is none. */
	private static String resolveUserId(Insight insight) {
		if (insight == null) {
			return null;
		}
		User user = insight.getUser();
		if (user == null || user.getPrimaryLoginToken() == null) {
			return null;
		}
		return user.getPrimaryLoginToken().getId();
	}

	/**
	 * Reads the id and login type of the insight user's primary login.
	 *
	 * @param insight the caller's insight
	 * @return the id and login type, or null when there is no primary login
	 */
	private static Pair<String, String> resolveUser(Insight insight) {
		String userId = resolveUserId(insight);
		return userId == null ? null : Pair.with(userId, resolveUserType(insight));
	}

	/**
	 * Reads the owner of a run read as a map, from its userId and userType.
	 *
	 * @param run the run map
	 * @return the owner's id and login type, or null when the run has no owner
	 */
	private static Pair<String, String> runOwner(Map<String, Object> run) {
		String userId = ValueUtils.trimToNull(run.get("userId"));
		return userId == null ? null : Pair.with(userId, ValueUtils.trimToNull(run.get("userType")));
	}

	/**
	 * Reads the login type of the id {@link #resolveUserId} returns, from the same
	 * primary login token.
	 *
	 * @param insight the caller's insight
	 * @return the primary login's type, or null when there is no primary login
	 */
	private static String resolveUserType(Insight insight) {
		if (insight == null || insight.getUser() == null) {
			return null;
		}
		AccessToken token = insight.getUser().getPrimaryLoginToken();
		return token == null || token.getProvider() == null ? null : token.getProvider().getLabel();
	}

	/** The messages of a room tagged with a run, in the shape the UIs read. */
	private static List<Map<String, Object>> collectRunMessages(Room room, String runId) {
		List<AbstractMessage> runMessages = new ArrayList<>();
		// Only the messages tagged with the run's id are kept
		for (AbstractMessage message : room.getMessages()) {
			if (message == null) {
				continue;
			}
			AgentRunMessageContext agentRun = message.getAgentRun();
			if (agentRun != null && runId.equals(agentRun.getRunId())) {
				runMessages.add(message);
			}
		}
		// Converted to the shape the UIs read, with each tool call's project details
		return RoomUtils.getMessagesForClient(room, runMessages);
	}

	/**
	 * The id for a run: the calling thread's job id when no run has it yet,
	 * otherwise a fresh time-ordered id.
	 */
	private String resolveRunId(Insight insight) {
		// The thread's job id names the run, unless a run already has it
		String threadJobId = ThreadStore.getJobId();
		if (threadJobId != null && !threadJobId.trim().isEmpty()) {
			String candidate = threadJobId.trim();
			if (!AgentRunStore.runExists(candidate)) {
				return candidate;
			}
		}
		// Otherwise a fresh version 7 UUID, which is time-ordered
		return GUID.v7().toUUID().toString();
	}

	/** Whether {@link #waitForRun} stops: the run ended, or it paused for input. */
	private static boolean isTerminalStatus(String status) {
		return AgentRunStatus.COMPLETED.name().equals(status) || AgentRunStatus.FAILED.name().equals(status)
				|| AgentRunStatus.CANCELLED.name().equals(status)
				|| AgentRunStatus.INPUT_REQUIRED.name().equals(status);
	}

}
