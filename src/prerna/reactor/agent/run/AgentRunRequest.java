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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import prerna.om.Insight;
import prerna.reactor.agent.AgentRunContext;
import prerna.reactor.agent.AgentRunner;
import prerna.reactor.agent.AgentUserContent;
import prerna.util.ValueUtils;

/**
 * Everything needed to execute one agent run: the room, the user's input, the
 * model and harness to use, the turn and reflection budgets, media inputs, and
 * the caller's {@link Insight}.
 *
 * <p>
 * Immutable. {@link #withParentRunId} returns a copy, which is how a subagent
 * run records the parent that spawned it.
 *
 * <p>
 * {@link #toPersistedMap()} and {@link #fromPersistedMap} are the
 * {@code REQUEST_JSON} column contract. The persisted form drops the
 * {@code Insight}, since identity cannot be serialized, so a rehydrated request
 * is handed the executing node's insight instead.
 */
public final class AgentRunRequest {

	/** The room the run answers in. */
	private final String roomId;
	/** The run that spawned this one, or null for a root run. */
	private final String parentRunId;
	/** The login type of the run's owner, stored beside its user id. */
	private final String ownerAuthType;
	/** The child run whose result this follow-up run continues from, or null. */
	private final String continuationChildRunId;
	// Number of automatic continuations that led to this run; root user runs are 0.
	/** The continuation count, which caps a chain of follow-up runs. */
	private final int continuationDepth;
	// Display name of the person answering a HUMAN child; null for agent runs.
	/** The name of the person who answers the run; null when a model answers it. */
	private final String humanExecutorLabel;
	/**
	 * How a child run's result reaches its parent: WAIT, POST or POST_AND_CONTINUE.
	 */
	private final SubAgentRunCompletionMode completionMode;
	/** The question or instruction the run answers. */
	private final String input;
	/** The model to use when the room names none, or null. */
	private final String engineIdFallback;
	/** The harness to run with, or null for the default one. */
	private final String harnessType;
	/** The workspace given for the run, or null to use the room's. */
	private final String workspaceId;
	/** The most tool-call rounds the semoss harness takes. */
	private final int maxTurns;
	/** How many self-critique rounds the run may take. */
	private final int maxReflections;
	/** The model and run parameters, a copy the request owns. */
	private final Map<String, Object> paramMap;
	/**
	 * The agent parameters, such as the user's own words, a copy the request owns.
	 */
	private final Map<String, Object> agentParamMap;
	/** The media file names in the room's folder, with blanks dropped. */
	private final List<String> mediaInputPaths;
	/** The media URLs for the first message, with blanks dropped. */
	private final List<String> mediaUrls;
	/**
	 * The insight the run executes with; a request read from its row carries the
	 * insight given then, or null.
	 */
	private final Insight insight;
	/** Whether the run continues its own paused turn instead of starting one. */
	private final boolean resumeMode;
	/**
	 * How a message sent while another run works in the room is delivered:
	 * {@link #DELIVERY_STEER}, {@link #DELIVERY_AFTER}, or null for a run that was
	 * not sent that way.
	 */
	private final String delivery;

	/**
	 * Delivery of a message the working run may read once its tools have finished;
	 * left unread, it runs as the next turn.
	 */
	public static final String DELIVERY_STEER = "steer";
	/** Delivery of a message that waits and runs as the next turn. */
	public static final String DELIVERY_AFTER = "after";

	/**
	 * Creates the request for a root run: no parent, completion mode WAIT and not a
	 * resume.
	 */
	public AgentRunRequest(String roomId, String input, String engineIdFallback, String harnessType, String workspaceId,
			int maxTurns, int maxReflections, Map<String, Object> paramMap, Map<String, Object> agentParamMap,
			List<String> mediaInputPaths, List<String> mediaUrls, Insight insight) {
		this(roomId, input, engineIdFallback, harnessType, workspaceId, maxTurns, maxReflections, paramMap,
				agentParamMap, mediaInputPaths, mediaUrls, insight, false, null, SubAgentRunCompletionMode.WAIT, null,
				null, 0, null, null);
	}

	/**
	 * Creates the request for a root run, saying whether it resumes a paused run.
	 */
	public AgentRunRequest(String roomId, String input, String engineIdFallback, String harnessType, String workspaceId,
			int maxTurns, int maxReflections, Map<String, Object> paramMap, Map<String, Object> agentParamMap,
			List<String> mediaInputPaths, List<String> mediaUrls, Insight insight, boolean resumeMode) {
		this(roomId, input, engineIdFallback, harnessType, workspaceId, maxTurns, maxReflections, paramMap,
				agentParamMap, mediaInputPaths, mediaUrls, insight, resumeMode, null, SubAgentRunCompletionMode.WAIT,
				null, null, 0, null, null);
	}

	/**
	 * Creates a request from every value; the other constructors and the copy
	 * methods all call it.
	 */
	private AgentRunRequest(String roomId, String input, String engineIdFallback, String harnessType,
			String workspaceId, int maxTurns, int maxReflections, Map<String, Object> paramMap,
			Map<String, Object> agentParamMap, List<String> mediaInputPaths, List<String> mediaUrls, Insight insight,
			boolean resumeMode, String parentRunId, SubAgentRunCompletionMode completionMode, String ownerAuthType,
			String continuationChildRunId, int continuationDepth, String humanExecutorLabel, String delivery) {
		this.roomId = roomId;
		// Ids are trimmed, and blank ones are null. With no login type given, the
		// owner's is that of the insight user's first login
		this.parentRunId = trimmedStringValue(parentRunId);
		this.ownerAuthType = ownerAuthType == null ? resolveOwnerAuthType(insight) : trimmedStringValue(ownerAuthType);
		this.continuationChildRunId = trimmedStringValue(continuationChildRunId);
		// The depth is at least 0, a person's name is trimmed, and the completion mode
		// defaults to WAIT
		this.continuationDepth = Math.max(0, continuationDepth);
		this.humanExecutorLabel = humanExecutorLabel == null ? null : humanExecutorLabel.trim();
		this.completionMode = completionMode == null ? SubAgentRunCompletionMode.WAIT : completionMode;
		this.input = input;
		this.engineIdFallback = engineIdFallback;
		this.harnessType = harnessType;
		this.workspaceId = workspaceId;
		this.maxTurns = maxTurns;
		this.maxReflections = maxReflections;
		// The maps and lists are copies, so later changes by the caller do not reach
		// the request; blank media entries are dropped
		this.paramMap = paramMap != null ? new HashMap<>(paramMap) : new HashMap<>();
		this.agentParamMap = agentParamMap != null ? new HashMap<>(agentParamMap) : new HashMap<>();
		this.mediaInputPaths = immutableStringList(mediaInputPaths);
		this.mediaUrls = immutableStringList(mediaUrls);
		// A given workspace also goes in paramMap as workspace_id, where AgentRunner
		// reads it
		if (workspaceId != null && !workspaceId.trim().isEmpty()) {
			this.paramMap.put(AgentRunner.PARAM_WORKSPACE_ID, workspaceId);
		}
		this.insight = insight;
		this.resumeMode = resumeMode;
		this.delivery = delivery;
	}

	/** Creates the request for a root run with no media. */
	public AgentRunRequest(String roomId, String input, String engineIdFallback, String harnessType, String workspaceId,
			int maxTurns, int maxReflections, Map<String, Object> paramMap, Map<String, Object> agentParamMap,
			Insight insight) {
		this(roomId, input, engineIdFallback, harnessType, workspaceId, maxTurns, maxReflections, paramMap,
				agentParamMap, null, null, insight);
	}

	/** The room the run answers in. */
	public String getRoomId() {
		return roomId;
	}

	/** The run that spawned this one, or null for a root run. */
	public String getParentRunId() {
		return parentRunId;
	}

	/** How the run's result reaches its parent. */
	public SubAgentRunCompletionMode getCompletionMode() {
		return completionMode;
	}

	/** The login type of the run's owner. */
	public String getOwnerAuthType() {
		return ownerAuthType;
	}

	/** The child run this follow-up run continues from, or null. */
	public String getContinuationChildRunId() {
		return continuationChildRunId;
	}

	/** How many continuations led to this run. */
	public int getContinuationDepth() {
		return continuationDepth;
	}

	/**
	 * Returns an immutable copy associated with the durable run that spawned it.
	 * Root runs use the original request and therefore retain a {@code null}
	 * parent.
	 */
	public AgentRunRequest withParentRunId(String parentRunId) {
		return new AgentRunRequest(roomId, input, engineIdFallback, harnessType, workspaceId, maxTurns, maxReflections,
				paramMap, agentParamMap, mediaInputPaths, mediaUrls, insight, resumeMode, parentRunId, completionMode,
				ownerAuthType, continuationChildRunId, continuationDepth, humanExecutorLabel, delivery);
	}

	/**
	 * Returns an immutable copy with the requested child-completion behavior.
	 */
	public AgentRunRequest withCompletionMode(SubAgentRunCompletionMode completionMode) {
		return new AgentRunRequest(roomId, input, engineIdFallback, harnessType, workspaceId, maxTurns, maxReflections,
				paramMap, agentParamMap, mediaInputPaths, mediaUrls, insight, resumeMode, parentRunId, completionMode,
				ownerAuthType, continuationChildRunId, continuationDepth, humanExecutorLabel, delivery);
	}

	/**
	 * Returns a copy that runs with another harness.
	 *
	 * @param harnessType the harness's name, or null for the default
	 * @return the copy
	 */
	public AgentRunRequest withHarnessType(String harnessType) {
		return new AgentRunRequest(roomId, input, engineIdFallback, harnessType, workspaceId, maxTurns, maxReflections,
				paramMap, agentParamMap, mediaInputPaths, mediaUrls, insight, resumeMode, parentRunId, completionMode,
				ownerAuthType, continuationChildRunId, continuationDepth, humanExecutorLabel, delivery);
	}

	/**
	 * Returns a copy sent while another run works in its room.
	 *
	 * @param delivery {@link #DELIVERY_STEER} or {@link #DELIVERY_AFTER}; null for
	 *                 none
	 * @return the copy
	 */
	public AgentRunRequest withDelivery(String delivery) {
		return new AgentRunRequest(roomId, input, engineIdFallback, harnessType, workspaceId, maxTurns, maxReflections,
				paramMap, agentParamMap, mediaInputPaths, mediaUrls, insight, resumeMode, parentRunId, completionMode,
				ownerAuthType, continuationChildRunId, continuationDepth, humanExecutorLabel, delivery);
	}

	/**
	 * How the message is delivered when a run already works in its room:
	 * {@link #DELIVERY_STEER}, {@link #DELIVERY_AFTER}, or null.
	 */
	public String getDelivery() {
		return delivery;
	}

	/** Whether the request carries media: files in the room's folder, or URLs. */
	public boolean hasMedia() {
		return !mediaInputPaths.isEmpty() || !mediaUrls.isEmpty();
	}

	/** Normalize explicit rich input before persisting the durable request. */
	AgentRunRequest withNormalizedUserContent() {
		// Plain text is left as it is
		if (!AgentUserContent.isRich(agentParamMap)) {
			return this;
		}
		// Rich HTML is checked and sanitized, in the command and in the agent
		// parameters
		AgentUserContent.Normalized content = AgentUserContent.normalize(input, agentParamMap);
		return new AgentRunRequest(roomId, content.command(), engineIdFallback, harnessType, workspaceId, maxTurns,
				maxReflections, paramMap, content.params(), mediaInputPaths, mediaUrls, insight, resumeMode, parentRunId,
				completionMode, ownerAuthType, continuationChildRunId, continuationDepth, humanExecutorLabel, delivery);
	}

	/** Builds a fresh same-room run that follows one detached child result. */
	AgentRunRequest forContinuation(String parentRoomId, String childRunId, String continuationInput,
			Insight continuationInsight) {
		// the user's text belonged to the original request, not the continuation
		Map<String, Object> continuationAgentParams = new HashMap<>(agentParamMap);
		continuationAgentParams.remove(AgentRunner.AGENT_PARAM_USER_TEXT);
		continuationAgentParams.remove(AgentUserContent.CONTENT_KEY);
		continuationAgentParams.remove(AgentUserContent.FORMAT_KEY);
		// The follow-up runs in the parent's room as a root run with no media,
		// completion mode WAIT and the same owner, one continuation deeper. It is
		// the platform's own run, so it carries no delivery
		return new AgentRunRequest(parentRoomId, continuationInput, engineIdFallback, harnessType, workspaceId,
				maxTurns, maxReflections, paramMap, continuationAgentParams, null, null, continuationInsight, false, null,
				SubAgentRunCompletionMode.WAIT, ownerAuthType, childRunId, continuationDepth + 1, null, null);
	}

	/**
	 * Returns a copy marking this run as a child answered by a person rather than a
	 * model.
	 */
	AgentRunRequest withHumanExecutor(String executorLabel) {
		// A null name is stored as blank, so the run still counts as a person's
		return new AgentRunRequest(roomId, input, engineIdFallback, harnessType, workspaceId, maxTurns, maxReflections,
				paramMap, agentParamMap, mediaInputPaths, mediaUrls, insight, resumeMode, parentRunId, completionMode,
				ownerAuthType, continuationChildRunId, continuationDepth, executorLabel == null ? "" : executorLabel,
				delivery);
	}

	/** Whether a person, not a model, answers the run. */
	public boolean isHumanExecutor() {
		return humanExecutorLabel != null;
	}

	/** The name of the person who answers the run, or null. */
	public String getHumanExecutorLabel() {
		return humanExecutorLabel;
	}

	/** The question or instruction the run answers. */
	public String getInput() {
		return input;
	}

	/** The model to use when the room names none, or null. */
	public String getEngineIdFallback() {
		return engineIdFallback;
	}

	/** The harness to run with, or null for the default one. */
	public String getHarnessType() {
		return harnessType;
	}

	/** The workspace given for the run, or null. */
	public String getWorkspaceId() {
		return workspaceId;
	}

	/** The most tool-call rounds the semoss harness takes. */
	public int getMaxTurns() {
		return maxTurns;
	}

	/** How many self-critique rounds the run may take. */
	public int getMaxReflections() {
		return maxReflections;
	}

	/** A copy of the model and run parameters. */
	public Map<String, Object> getParamMap() {
		return new HashMap<>(paramMap);
	}

	/** A copy of the agent parameters. */
	public Map<String, Object> getAgentParamMap() {
		return new HashMap<>(agentParamMap);
	}

	/** The media file names in the room's folder; the list cannot be changed. */
	public List<String> getMediaInputPaths() {
		return mediaInputPaths;
	}

	/** The media URLs; the list cannot be changed. */
	public List<String> getMediaUrls() {
		return mediaUrls;
	}

	/** The insight the run executes with, or null. */
	public Insight getInsight() {
		return insight;
	}

	/** Whether the run continues its own paused turn. */
	public boolean isResumeMode() {
		return resumeMode;
	}

	/**
	 * The request as the REQUEST_JSON column stores it: every value but the
	 * insight.
	 */
	public Map<String, Object> toPersistedMap() {
		// Every value but the insight. The executor is stored as AGENT or HUMAN, beside
		// the person's name
		Map<String, Object> map = new HashMap<>();
		map.put("roomId", roomId);
		map.put("parentRunId", parentRunId);
		map.put("ownerAuthType", ownerAuthType);
		map.put("continuationChildRunId", continuationChildRunId);
		map.put("continuationDepth", continuationDepth);
		map.put("executorType", humanExecutorLabel == null ? "AGENT" : "HUMAN");
		map.put("executorLabel", humanExecutorLabel);
		map.put("completionMode", completionMode.name());
		map.put("input", input);
		map.put("engineIdFallback", engineIdFallback);
		map.put("harnessType", harnessType);
		map.put("workspaceId", workspaceId);
		map.put("maxTurns", maxTurns);
		map.put("maxReflections", maxReflections);
		map.put("paramMap", getParamMap());
		map.put("agentParamMap", getAgentParamMap());
		map.put("mediaInputPaths", getMediaInputPaths());
		map.put("mediaUrls", getMediaUrls());
		map.put("resumeMode", resumeMode);
		map.put("delivery", delivery);
		return map;
	}

	/**
	 * Rebuilds a request from its stored REQUEST_JSON map, with the insight given,
	 * which may be null; a null map gives null.
	 */
	@SuppressWarnings("unchecked")
	public static AgentRunRequest fromPersistedMap(Map<String, Object> map, Insight insight) {
		// No stored request
		if (map == null) {
			return null;
		}
		// Missing numbers take their defaults, and an executor stored as HUMAN brings
		// back the person's name
		return new AgentRunRequest(ValueUtils.toNonBlankString(map.get("roomId")),
				ValueUtils.toNonBlankString(map.get("input")), ValueUtils.toNonBlankString(map.get("engineIdFallback")),
				ValueUtils.toNonBlankString(map.get("harnessType")),
				ValueUtils.toNonBlankString(map.get("workspaceId")),
				intValue(map.get("maxTurns"), AgentRunContext.DEFAULT_MAX_TURNS),
				intValue(map.get("maxReflections"), AgentRunContext.DEFAULT_MAX_REFLECTIONS),
				map.get("paramMap") instanceof Map ? (Map<String, Object>) map.get("paramMap") : null,
				map.get("agentParamMap") instanceof Map ? (Map<String, Object>) map.get("agentParamMap") : null,
				listValue(map.get("mediaInputPaths")), listValue(map.get("mediaUrls")), insight,
				booleanValue(map.get("resumeMode")), ValueUtils.toNonBlankString(map.get("parentRunId")),
				SubAgentRunCompletionMode.fromPersistedValue(map.get("completionMode")),
				ValueUtils.toNonBlankString(map.get("ownerAuthType")),
				ValueUtils.toNonBlankString(map.get("continuationChildRunId")),
				intValue(map.get("continuationDepth"), 0),
				"HUMAN".equals(map.get("executorType")) ? String.valueOf(map.getOrDefault("executorLabel", "")) : null,
				deliveryValue(map.get("delivery")));
	}

	/**
	 * A delivery as stored or sent: {@link #DELIVERY_STEER} or
	 * {@link #DELIVERY_AFTER} in any case, or null for anything else.
	 *
	 * @param value the stored or sent value
	 * @return the delivery, or null
	 */
	public static String deliveryValue(Object value) {
		String text = ValueUtils.toNonBlankString(value);
		if (text == null) {
			return null;
		}
		text = text.trim().toLowerCase(java.util.Locale.ROOT);
		return DELIVERY_STEER.equals(text) || DELIVERY_AFTER.equals(text) ? text : null;
	}

	/**
	 * The login type of the first login of the insight's user, or null when there
	 * is none.
	 */
	private static String resolveOwnerAuthType(Insight insight) {
		// No user, or no login
		if (insight == null || insight.getUser() == null || insight.getUser().getLogins() == null
				|| insight.getUser().getLogins().isEmpty()) {
			return null;
		}
		// AgentRunStore uses Insight.getUserId(), which is derived from the first
		// login. Persist the matching provider so the durable pair stays exact.
		return insight.getUser().getLogins().getFirst().getLabel();
	}

	/** An unmodifiable copy of the list without null or blank entries. */
	private static List<String> immutableStringList(List<String> values) {
		// Nothing to copy: the shared empty list
		if (values == null || values.isEmpty()) {
			return Collections.emptyList();
		}
		List<String> copy = new ArrayList<>();
		// Only entries with text are kept
		for (String value : values) {
			if (value != null && !value.trim().isEmpty()) {
				copy.add(value);
			}
		}
		return copy.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(copy);
	}

	/**
	 * The stored list's entries as text, without nulls or blanks; empty when the
	 * value is not a list.
	 */
	private static List<String> listValue(Object value) {
		// Anything but a list reads as empty
		if (!(value instanceof List<?>)) {
			return Collections.emptyList();
		}
		List<String> result = new ArrayList<>();
		// Each entry as text, kept when it is not null or blank
		for (Object item : (List<?>) value) {
			if (item != null) {
				String str = String.valueOf(item);
				if (!str.trim().isEmpty()) {
					result.add(str);
				}
			}
		}
		return result;
	}

	/** The value as trimmed text, or null when it is null or blank. */
	private static String trimmedStringValue(Object value) {
		String str = ValueUtils.toNonBlankString(value);
		return str == null ? null : str.trim();
	}

	/**
	 * The stored value as an int, or the default when it is missing or not a
	 * number.
	 */
	private static int intValue(Object value, int defaultValue) {
		// A number, such as a double read back from JSON, is cut to an int
		if (value instanceof Number) {
			return ((Number) value).intValue();
		}
		// Text is parsed; text that is not a whole number takes the default
		if (value != null) {
			try {
				return Integer.parseInt(String.valueOf(value));
			} catch (NumberFormatException ignored) {
				return defaultValue;
			}
		}
		return defaultValue;
	}

	/** Whether the stored value is true, as a boolean or as the text true. */
	private static boolean booleanValue(Object value) {
		if (value == null) {
			return false;
		}
		return Boolean.TRUE.equals(value) || "true".equalsIgnoreCase(String.valueOf(value));
	}
}
