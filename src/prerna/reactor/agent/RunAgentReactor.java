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
package prerna.reactor.agent;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IModelEngine;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.exceptions.AgentMaxTurnsException;
import prerna.reactor.agent.run.AgentRunHandle;
import prerna.reactor.agent.run.AgentRunRequest;
import prerna.reactor.agent.run.AgentRunService;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Starts a durable generic agent run and waits by default unless wait=false is
 * passed.
 */
public class RunAgentReactor extends AbstractReactor {

	/** The logger for this class. */
	private static final Logger logger = LogManager.getLogger(RunAgentReactor.class);

	/** The key naming the harness; the default harness when not given. */
	private static final String HARNESS_TYPE_KEY = "harnessType";
	/** The key for the workspace the run uses in place of the room's own. */
	private static final String WORKSPACE_ID_KEY = "workspaceId";
	/** The key for the run's space: INSIGHT, USER or an editable project id. */
	private static final String SPACE_KEY = ReactorKeysEnum.SPACE.getKey();
	/** The key for the most tool-call rounds the semoss harness takes. */
	private static final String MAX_TURNS_KEY = "maxTurns";
	/** The key for how many self-critique rounds the run may take. */
	private static final String MAX_REFLECTIONS_KEY = "maxReflections";
	/** The key that says whether to wait for the run to end or pause. */
	private static final String WAIT_KEY = "wait";
	/** The key for how long the wait lasts, in milliseconds. */
	private static final String WAIT_TIMEOUT_MS_KEY = "waitTimeoutMs";
	/**
	 * The key for how a message sent while a run works in the room is delivered:
	 * steer or after.
	 */
	private static final String DELIVERY_KEY = "delivery";

	/**
	 * "media" is the canonical key; "image" predates it and stays as an alias.
	 * Matches LLMReactor/LLM2Reactor so callers can use one name everywhere.
	 */
	private static final String MEDIA_KEY = ReactorKeysEnum.MEDIA.getKey() + "," + ReactorKeysEnum.IMAGE.getKey();

	/** Lists the keys the reactor reads; roomId and command are required. */
	public RunAgentReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ROOM_ID.getKey(), ReactorKeysEnum.COMMAND.getKey(),
				ReactorKeysEnum.ENGINE.getKey(), HARNESS_TYPE_KEY, WORKSPACE_ID_KEY, SPACE_KEY, MAX_TURNS_KEY,
				MAX_REFLECTIONS_KEY, WAIT_KEY, WAIT_TIMEOUT_MS_KEY, ReactorKeysEnum.PARAM_VALUES_MAP.getKey(),
				ReactorKeysEnum.AGENT_PARAMS.getKey(), MEDIA_KEY, ReactorKeysEnum.URL.getKey(), DELIVERY_KEY };
		this.keyRequired = new int[] { 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	/**
	 * Submits an agent run for a room and, unless wait is false, waits until it
	 * ends, pauses for input or the wait times out. The answer is the run's handle,
	 * or after a wait the run as it stands, with its messages.
	 */
	@Override
	public NounMetadata execute() {
		// Each key's first value, by name or else by position, as text. A missing
		// roomId or command throws here
		organizeKeys();

		// The room, the question, and the optional model, harness and space
		String roomId = this.keyValue.get(ReactorKeysEnum.ROOM_ID.getKey());
		String input = this.keyValue.get(ReactorKeysEnum.COMMAND.getKey());
		String engineIdFallback = this.keyValue.get(ReactorKeysEnum.ENGINE.getKey());
		String harnessType = this.keyValue.get(HARNESS_TYPE_KEY);
		String requestedSpace = ValueUtils.trimToNull(this.keyValue.get(SPACE_KEY));

		// workspaceId overrides room.options.workspace.workspace_id for this run.
		String explicitWorkspaceId = ValueUtils.trimToNull(this.keyValue.get(WORKSPACE_ID_KEY));

		// The turn budget is at least 1 and the reflection budget at least 0; a missing
		// or invalid value takes the default
		int maxTurns = parseIntAtLeast(this.keyValue.get(MAX_TURNS_KEY), AgentRunContext.DEFAULT_MAX_TURNS, 1);
		int maxReflections = parseIntAtLeast(this.keyValue.get(MAX_REFLECTIONS_KEY),
				AgentRunContext.DEFAULT_MAX_REFLECTIONS, 0);
		// Waits by default; a wait timeout of 0, or none, uses the server's setting
		boolean wait = ValueUtils.parseBoolean(this.keyValue.get(WAIT_KEY), true);
		long waitTimeoutMs = Objects
				.requireNonNullElse(ValueUtils.toPositiveLongOrNull(this.keyValue.get(WAIT_TIMEOUT_MS_KEY)), 0L);
		// How the message is delivered while a run works in the room; a value that is
		// neither steer nor after is refused, so a typo never queues silently
		String givenDelivery = ValueUtils.trimToNull(this.keyValue.get(DELIVERY_KEY));
		String delivery = AgentRunRequest.deliveryValue(givenDelivery);
		if (givenDelivery != null && delivery == null) {
			throw new IllegalArgumentException("RunAgent delivery must be steer or after");
		}
		// The model parameters and the agent parameters, an empty map when not given
		Map<String, Object> paramMap = getMap("paramMap");
		Map<String, Object> agentParams = getMap("agentParams");
		// A URL-encoded plain question is decoded. A rich HTML question is checked and
		// sanitized, in the command and in the agent parameters
		input = AgentUserContent.decodeCommand(input, agentParams);
		AgentUserContent.Normalized userContent = AgentUserContent.normalize(input, agentParams);
		input = userContent.command();
		agentParams = userContent.params();
		// The space comes only as its own key, never inside paramValues and never with
		// paramValues.project; it is passed on in paramMap
		if (paramMap.containsKey(AgentRunner.PARAM_SPACE)) {
			throw new IllegalArgumentException(
					"RunAgent space must be provided as a top-level argument, not paramValues.space");
		}
		if (requestedSpace != null && paramMap.containsKey(AgentRunner.PARAM_PROJECT)) {
			throw new IllegalArgumentException(
					"RunAgent space and paramValues.project are mutually exclusive; use paramValues.project only when space is omitted");
		}
		if (requestedSpace != null) {
			paramMap.put(AgentRunner.PARAM_SPACE, requestedSpace);
		}
		// Media file names or data URIs, under media or image, and media URLs
		List<String> inputMedia = getListStringForAliasedKey(MEDIA_KEY);
		List<String> inputMediaURLs = getListString(ReactorKeysEnum.URL.getKey());

		// A room and a question are required
		if (ValueUtils.isBlank(roomId)) {
			throw new IllegalArgumentException("roomId is required for RunAgent");
		}
		if (ValueUtils.isBlank(input)) {
			throw new IllegalArgumentException("command (input) is required for RunAgent");
		}

		// The run's settings, with how many media files and URLs it has
		logger.info(
				"RunAgentReactor: roomId={} engineFallback={} harnessType={} workspaceId={} space={} maxTurns={} maxReflections={} wait={} waitTimeoutMs={} media={} urls={}",
				roomId, engineIdFallback, harnessType, explicitWorkspaceId, requestedSpace, maxTurns, maxReflections,
				wait, waitTimeoutMs, sizeOf(inputMedia), sizeOf(inputMediaURLs));

		try {
			// Resolve every explicit harness name before submission. This keeps a typo
			// from creating a durable run that later executes under the default harness.
			IAgentHarness harness = AgentHarnessRegistry.getOrDefault(harnessType);
			// Media is refused for a harness that does not take it
			validateMediaSupported(harness, inputMedia, inputMediaURLs);
			// Media uploaded to the insight's folder is copied to the room's folder before
			// the run is submitted; the request carries the copied names
			List<String> copiedMedia = stageMediaInputs(roomId, AgentRunner.userText(agentParams, input),
					engineIdFallback, inputMedia);
			// The request carries the caller's insight: the run executes as its user
			AgentRunRequest request = new AgentRunRequest(roomId, input, engineIdFallback, harnessType,
					explicitWorkspaceId, maxTurns, maxReflections, paramMap, agentParams, copiedMedia, inputMediaURLs,
					this.insight);
			// A message sent while a run works carries how it is delivered. It waits in
			// the room's queue as any run does; the working run may read a steer
			if (delivery != null) {
				request = request.withDelivery(delivery);
			}
			// Writes the AGENT_RUN row as SUBMITTED, remembers the caller's context and
			// wakes the queue loop, which starts the run on its own thread once the room is
			// free
			AgentRunHandle handle = AgentRunService.get().run(request);
			// Without a wait, the answer is the handle: the run id, the room and SUBMITTED
			Map<String, Object> output = handle.toMap();
			// With a wait, the answer is the run when it ends, pauses for input or the wait
			// times out, with its messages
			if (wait) {
				output = AgentRunService.get().waitForRun(handle.runId(), this.insight, waitTimeoutMs);
			}
			// async submit handle; terminal output (when wait=true) comes from waitForRun
			// above
			logger.info("RunAgentReactor: runId={} status={}", handle.runId(), handle.status());

			return new NounMetadata(output, PixelDataType.MAP, PixelOperationType.OPERATION);

		} catch (AgentMaxTurnsException e) {
			// A run out of turns keeps its own message, without the prefix below
			throw new IllegalStateException(e.getMessage(), e);
		} catch (Exception e) {
			// Any other failure, such as an unknown harness, a closed room or an
			// interrupted wait, is logged and thrown with its message
			logger.error("RunAgentReactor: error running agent loop", e);
			throw new IllegalStateException("Agent execution failed: " + e.getMessage(), e);
		}
	}

	/** Describes the reactor and its keys for its MCP tool, help text and SDKs. */
	@Override
	public ReactorDefinition getReactorDefinition() {
		// Starts from keysToGet and keyRequired, then adds the description and each
		// key's text and type
		return super.getReactorDefinition().description(
				"Start a durable generic agent loop using a pluggable harness. By default RunAgent waits for terminal state; pass wait=false for async submission. space selects INSIGHT/USER or an editable project id; maxTurns applies to the SEMOSS harness tool loop; maxReflections controls optional self-critique rounds.")
				.key(ReactorKeysEnum.COMMAND,
						"The prompt for the agent to work on. A URL-encoded value is decoded first.")
				.key(HARNESS_TYPE_KEY,
						"The name of the agent harness to run with; semoss when not given. An unknown name is rejected.")
				.key(MAX_REFLECTIONS_KEY, key -> key.type(Integer.class).description(
						"How many optional self-critique rounds the run may take, 0 or more; 0 when not given."))
				.key(MAX_TURNS_KEY, key -> key.type(Integer.class).description(
						"The most tool-call rounds the semoss harness takes, at least 1; 30 when not given or not valid."))
				.key(WAIT_KEY, key -> key.type(Boolean.class).description(
						"When true, the default, waits until the run finishes or pauses for input and returns its final state with its messages; when false, returns the run's handle right away."))
				.key(WAIT_TIMEOUT_MS_KEY, key -> key.type(Integer.class).description(
						"How long to wait, in milliseconds, when wait is true; once it passes, the run is returned as it stands with waitTimedOut set to true. 0 or not given uses the server's configured timeout."))
				.key(ReactorKeysEnum.MEDIA, key -> key.type(List.class).description(
						"Array of media file names already uploaded to the insight folder (any file type the model accepts - "
								+ "image, pdf, document, spreadsheet, audio, video), or base64 image/PDF data URIs. "
								+ "'image' is accepted as a legacy alias for this key."))
				.key(ReactorKeysEnum.URL, key -> key.type(List.class).description(
						"Array of image file URLs whose contents will be fetched when building the initial agent message."))
				.key(ReactorKeysEnum.PARAM_VALUES_MAP, key -> key.type(Map.class))
				.key(ReactorKeysEnum.AGENT_PARAMS, key -> key.type(Map.class))
				.key(DELIVERY_KEY,
						"For a message sent while a run already works in the room: steer lets that run read the message once the tools it is running have finished, and it runs as the next turn when left unread; after waits and runs as the next turn. A steer with media is not read mid-run. Either value lists the message in GetQueuedAgentRuns until it is read, starts or is removed. Not given, the run queues as before.");
	}

	// Helpers

	/**
	 * Copies the media into the room's folder and returns the names the run reads
	 * there. With a model id, a room that does not exist yet is created; without
	 * one, the room must exist. No media returns the list as given.
	 */
	private List<String> stageMediaInputs(String roomId, String input, String engineIdFallback,
			List<String> inputMedia) {
		// No media, nothing to copy
		if (inputMedia == null || inputMedia.isEmpty()) {
			return inputMedia;
		}

		// The model named for the run, which must load
		IModelEngine modelEngine = null;
		String runtimeModelId = ValueUtils.trimToNull(engineIdFallback);
		if (runtimeModelId != null) {
			modelEngine = Utility.getModel(runtimeModelId);
			if (modelEngine == null) {
				throw new IllegalArgumentException(
						"Could not load model engine '" + runtimeModelId + "' for room '" + roomId + "'");
			}
		}

		// A named model creates the room when it does not exist yet; without one the
		// room is loaded, and a missing room throws
		Room room = modelEngine != null ? RoomUtils.createRoomIfNotExists(roomId, insight, modelEngine, input)
				: RoomUtils.getOrLoadRoom(roomId, insight);
		// Each file is copied, and each data URI decoded, into the room's folder
		return RoomUtils.copyFilesToRoomFolder(inputMedia, room, insight);
	}

	/** Refuses media and media URLs for a harness that does not take media. */
	private void validateMediaSupported(IAgentHarness harness, List<String> inputMedia, List<String> inputMediaURLs) {
		// No media of either kind, nothing to check
		if (sizeOf(inputMedia) == 0 && sizeOf(inputMediaURLs) == 0) {
			return;
		}
		// The harness says whether it takes media
		if (!harness.supportsMediaInput()) {
			throw new IllegalArgumentException(
					"RunAgent media input is not supported for harnessType='" + harness.getName() + "'");
		}
	}

	/**
	 * Reads the paramValues map, or the agentParams map when the identifier is
	 * agentParams. The map comes under its key, as the first map in a list under
	 * its key, or as the first map given by position; with none, the answer is an
	 * empty map.
	 */
	@Override
	@SuppressWarnings("unchecked")
	protected Map<String, Object> getMap(String identifier) {
		// The key the identifier names: agentParams, or else paramValues
		String key = ReactorKeysEnum.PARAM_VALUES_MAP.getKey();
		if ("agentParams".equals(identifier)) {
			key = ReactorKeysEnum.AGENT_PARAMS.getKey();
		}
		;
		// The first map given under the key
		GenRowStruct mapGrs = this.store.getGenRowStruct(key);
		if (mapGrs != null && !mapGrs.isEmpty()) {
			List<NounMetadata> mapInputs = mapGrs.getNounsOfType(PixelDataType.MAP);
			if (mapInputs != null && !mapInputs.isEmpty()) {
				return (Map<String, Object>) mapInputs.get(0).getValue();
			}
		}
		// Support the list-wrapped form: agentParams=[{...}]. The `[ ]` brackets make a
		// VECTOR noun (see VectorReactor); unwrap it and return the first map inside.
		if (mapGrs != null && !mapGrs.isEmpty()) {
			for (NounMetadata vecNoun : mapGrs.getNounsOfType(PixelDataType.VECTOR)) {
				Object vecVal = vecNoun.getValue();
				if (vecVal instanceof List) {
					for (Object el : (List<?>) vecVal) {
						Object inner = (el instanceof NounMetadata) ? ((NounMetadata) el).getValue() : el;
						if (inner instanceof Map) {
							return (Map<String, Object>) inner;
						}
					}
				}
			}
		}
		// Otherwise the first map given by position, whichever map is asked for
		List<NounMetadata> mapInputs = this.curRow.getNounsOfType(PixelDataType.MAP);
		if (mapInputs != null && !mapInputs.isEmpty()) {
			return (Map<String, Object>) mapInputs.get(0).getValue();
		}
		// No map given
		return new HashMap<>();
	}

	/**
	 * Parse {@code value} as a whole number, falling back to {@code defaultValue}
	 * when it is null, blank, not a whole number, or below {@code minInclusive}. A
	 * number written as a decimal with nothing after the point, such as
	 * {@code 10.0} from JSON, is the whole number it is.
	 */
	private static int parseIntAtLeast(String value, int defaultValue, int minInclusive) {
		try {
			// A null or blank value, or one below the minimum, takes the default; text that
			// is not a whole number throws and takes it too
			Integer parsed = ValueUtils.parseWholeNumber(value);
			return parsed != null && parsed >= minInclusive ? parsed : defaultValue;
		} catch (NumberFormatException ignored) {
			return defaultValue;
		}
	}

	/** The list's size, or 0 for null. */
	private static int sizeOf(List<?> values) {
		return values == null ? 0 : values.size();
	}
}
