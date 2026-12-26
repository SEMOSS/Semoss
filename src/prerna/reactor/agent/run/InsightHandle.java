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

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.logging.log4j.ThreadContext;

import prerna.auth.User;
import prerna.logging.SemossLogUtils;
import prerna.om.Insight;
import prerna.om.InsightStore;
import prerna.om.ThreadStore;
import prerna.security.SessionIds;

/**
 * A snapshot of the request context an agent run was submitted from, taken so
 * the run can be executed later on a background thread.
 *
 * <p>
 * An agent run outlives the HTTP request that asked for it. By the time
 * {@link AgentRunExecutor} starts, the submitting thread is gone along with its
 * {@link ThreadStore} and log4j context, so identity has to be captured up
 * front and replayed. {@link #capture} takes the snapshot on the request thread
 * and {@link #seedThreadStore} replays it on the run's thread.
 *
 * <p>
 * The {@link Insight} here is a copy, not the caller's, and it is registered in
 * the {@link InsightStore} for the duration of the run. {@link #release} takes
 * it back out, and skipping that leaks an entry per run.
 *
 * @param insight         copy of the submitter's insight, carrying user and
 *                        project
 * @param insightId       id the copy is registered under
 * @param sessionId       submitting session
 * @param routeId         submitting route
 * @param localHostname   node that received the submission
 * @param localProtocol   protocol the submission arrived on
 * @param localPort       port the submission arrived on
 * @param log4jContextMap thread context replayed around the run so its logs
 *                        carry the submitter's request, session, and user
 */
record InsightHandle(Insight insight, String insightId, String sessionId, String routeId, String localHostname,
		String localProtocol, Integer localPort, Map<String, String> log4jContextMap, boolean ownsUser,
		AtomicBoolean released) {

	/**
	 * Snapshots the caller's context. Must be called on the submitting thread,
	 * since it reads the ambient {@link ThreadStore} and log4j context.
	 */
	static InsightHandle capture(String runId, Insight source) {
		return capture(runId, source, false);
	}

	/** Captures a server-created execution Insight whose User this handle owns. */
	static InsightHandle capture(String runId, Insight source, boolean ownsUser) {
		// A fresh insight with the submitter's user, base URL and project; the caller's
		// insight stays its own
		Insight clone = new Insight();
		User user = source.getUser();
		// The insight's user, or the user signed in on this thread when it has none
		if (user == null) {
			user = ThreadStore.getUser();
		}
		clone.setUser(user);
		clone.setBaseURL(source.getBaseURL());
		clone.setProjectId(source.getProjectId());
		clone.setContextProjectId(source.getContextProjectId());
		clone.setContextProjectBranch(source.getContextProjectBranch());
		// Registered in the InsightStore under its own id, which the run's thread
		// names; release() takes it out
		String insightId = InsightStore.getInstance().put(clone);
		// This thread's logging context, with the run's ids added
		Map<String, String> log4jContextMap = captureLog4jContext(runId, user);
		// The request's session, route and server, read from this thread
		String sessionId = ThreadStore.getSessionId();
		return new InsightHandle(clone, insightId, sessionId, ThreadStore.getRouteId(), ThreadStore.getLocalHostname(),
				ThreadStore.getLocalProtocol(), ThreadStore.getLocalPort(), log4jContextMap, ownsUser,
				new AtomicBoolean());
	}

	/** Replays the snapshot onto the calling thread, which is the run's thread. */
	void seedThreadStore(String runId) {
		// The run id is the thread's job id
		ThreadStore.setJobId(runId);
		// The registered insight copy and its user, which the harness and its tools
		// read
		ThreadStore.setInsightId(insightId);
		if (insight != null) {
			ThreadStore.setUser(insight.getUser());
		}
		// The submitting request's session, route and server
		ThreadStore.setSessionId(sessionId);
		ThreadStore.setRouteId(routeId);
		ThreadStore.setLocalHostname(localHostname);
		ThreadStore.setLocalProtocol(localProtocol);
		ThreadStore.setLocalPort(localPort);
	}

	/** Unregisters the insight copy. Safe to call more than once. */
	void release() {
		// Only the first call does the work
		if (!released.compareAndSet(false, true)) {
			return;
		}
		// The insight copy leaves the InsightStore
		if (insightId != null) {
			InsightStore.getInstance().remove(insightId);
		}
		// A user the server built for this run gives back the memory counted for it
		// when it was built
		if (ownsUser && insight != null && insight.getUser() != null) {
			insight.getUser().removeUserMemory();
		}
	}

	/**
	 * The calling thread's logging context, with the run id as the request id, the
	 * hashed session id, and the user's id, name and login type added where the
	 * context has none.
	 */
	private static Map<String, String> captureLog4jContext(String runId, User user) {
		// The thread's own entries come first; the ones below fill only missing or
		// blank keys
		Map<String, String> context = new HashMap<>(ThreadContext.getImmutableContext());
		putIfBlank(context, SemossLogUtils.REQUEST_ID, runId);
		putIfBlank(context, SemossLogUtils.SESSION_ID, SessionIds.hash(ThreadStore.getSessionId()));

		// The user's primary login gives the id, the name and the login type
		if (user != null && user.getPrimaryLoginToken() != null) {
			var token = user.getPrimaryLoginToken();
			putIfBlank(context, SemossLogUtils.USER_ID, token.getId());
			// The name is the first one given: display name, name, username, email
			String userName = token.getResolvedDisplayName();
			if (userName == null || userName.trim().isEmpty()) {
				userName = token.getName();
			}
			if (userName == null || userName.trim().isEmpty()) {
				userName = token.getUsername();
			}
			if (userName == null || userName.trim().isEmpty()) {
				userName = token.getEmail();
			}
			putIfBlank(context, SemossLogUtils.USER_NAME, userName);
			if (token.getProvider() != null) {
				putIfBlank(context, SemossLogUtils.USER_TYPE, token.getProvider().getLabel());
			}
		}
		return context;
	}

	/**
	 * Puts {@code value} under {@code key} when the value has text and the context
	 * has none there yet.
	 */
	private static void putIfBlank(Map<String, String> context, String key, String value) {
		if (value == null || value.trim().isEmpty()) {
			return;
		}
		String existing = context.get(key);
		if (existing == null || existing.trim().isEmpty()) {
			context.put(key, value);
		}
	}
}
