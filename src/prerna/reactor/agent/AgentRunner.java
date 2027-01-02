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

import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONObject;

import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityModelMetadataUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.collaboration.CollaborationRunMode;
import prerna.collaboration.CollaborationSkills;
import prerna.collaboration.CollaborationUtils;
import prerna.engine.api.IEngine;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.ModelCapabilityEnum;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.pipeline.AgentRunOperation;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.project.api.IProject;
import prerna.reactor.agent.config.AgentConfig;
import prerna.reactor.agent.config.AgentConfigLoader;
import prerna.reactor.agent.run.AgentRoomNamer;
import prerna.reactor.agent.sandbox.EnforcementMode;
import prerna.reactor.agent.sandbox.SandboxPolicy;
import prerna.reactor.agent.sandbox.SandboxPolicyBuilder;
import prerna.reactor.agent.skill.SkillProjects;
import prerna.reactor.agent.skill.SkillStager;
import prerna.reactor.agent.stream.AgentRunStreamService;
import prerna.reactor.agent.stream.AgentStreamItems;
import prerna.reactor.agent.subagent.AgentSubAgentRegistry;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.sandbox.ISandbox;

/**
 * High-level entry point for resolving context and executing an agent harness.
 */
public final class AgentRunner {

	/** The logger for this class. */
	private static final Logger classLogger = LogManager.getLogger(AgentRunner.class);

	/**
	 * Key under which the resolved working directory is injected into
	 * {@code paramMap}.
	 */
	public static final String FILE_PATH_PARAM_KEY = "file_path";

	/**
	 * paramMap key for an explicit workspace id (agent identity) that overrides
	 * whatever {@code room.options.workspace.workspace_id} carries. Stripped from
	 * paramMap by {@link #extractExplicitWorkspaceId(Map)} before the model engine
	 * call.
	 */
	public static final String PARAM_WORKSPACE_ID = "workspace_id";
	/** The camelCase form of {@link #PARAM_WORKSPACE_ID}, read when it is unset. */
	private static final String PARAM_WORKSPACE_ID_CAMEL = "workspaceId";

	/**
	 * paramMap key: target SEMOSS project (workspace) the agent should operate
	 * inside. Resolves to that project's {@code assets/} folder. Mutually preferred
	 * over the default (current room's folder).
	 */
	public static final String PARAM_PROJECT = "project";

	/**
	 * paramMap key for the SEMOSS asset space in which the agent edits files.
	 * {@code null}, empty, and {@code INSIGHT} select the room/insight folder;
	 * {@code USER} selects the authenticated user's asset project; any other value
	 * is treated as a project id.
	 */
	public static final String PARAM_SPACE = "space";

	/**
	 * paramMap key: relative subfolder inside the resolved root directory (room or
	 * project). Must be relative (no leading {@code /}, {@code \}, or {@code ~})
	 * and must not contain {@code ..} segments. The resolved path is
	 * canonical-checked to stay under that root.
	 */
	public static final String PARAM_SUBDIR = "subdir";

	/**
	 * paramMap key: legacy absolute working-dir path. <b>Deprecated.</b> Callers
	 * should use {@link #PARAM_PROJECT} + {@link #PARAM_SUBDIR}. Logged + ignored.
	 */
	public static final String PARAM_FILE_PATH_LEGACY = "filePath";

	/**
	 * Server-owned working directory for a child that shares its parent's files.
	 */
	public static final String ROOM_OPTION_WORKING_DIR = "working_dir";

	/** Room whose folder authorizes {@link #ROOM_OPTION_WORKING_DIR}. */
	public static final String ROOM_OPTION_WORKING_DIR_SOURCE_ROOM = "working_dir_source_room_id";

	/** Options-map keys checked (in order) when room.getModelId() is not set. */
	private static final String[] MODEL_ID_OPTION_KEYS = { "engine", "model", "modelId", "engineId" };

	// paramMap keys that let the caller extend the default sandbox policy.
	/** List of absolute paths to add as read-only to the sandbox policy. */
	public static final String PARAM_SANDBOX_READS = "sandbox_reads";
	/** List of absolute paths to add as read-write to the sandbox policy. */
	public static final String PARAM_SANDBOX_WRITES = "sandbox_writes";
	/** Override enforcement mode per-run: {@code ENFORCE} | {@code DISABLED}. */
	public static final String PARAM_SANDBOX_ENFORCE = "sandbox_enforce";

	/**
	 * agentParams key for the words the user typed when input wraps them in caller
	 * context.
	 */
	public static final String AGENT_PARAM_USER_TEXT = "userText";

	/** The user's own words from agentParams, else the full input. */
	public static String userText(Map<String, Object> agentParams, String input) {
		// Rich input: the user's words are the HTML in userText, as given
		if (agentParams != null && AgentUserContent.HTML_V1.equals(agentParams.get(AgentUserContent.FORMAT_KEY))
				&& agentParams.get(AGENT_PARAM_USER_TEXT) instanceof String richText) {
			return richText;
		}
		// Plain input: userText trimmed when the caller set it, else the input
		String userText = agentParams == null ? null : ValueUtils.trimToNull(agentParams.get(AGENT_PARAM_USER_TEXT));
		return userText != null ? userText : input;
	}

	/** Not instantiated: every method is static. */
	private AgentRunner() {

	}

	/**
	 * Run the agent loop.
	 *
	 * @param roomId           Required. ROOM table ID that provides model, history,
	 *                         and tools.
	 * @param input            Required. Initial user message.
	 * @param engineIdFallback Optional. Engine/model ID to use if the room has no
	 *                         MODEL_ID set.
	 * @param harnessType      Optional. Registry key for the harness; defaults to
	 *                         {@code "semoss"}.
	 * @param maxTurns         Optional. Maximum SEMOSS harness tool-call rounds.
	 * @param maxReflections   Optional. Maximum SEMOSS harness self-critique
	 *                         rounds.
	 * @param paramMap         Optional. Extra model parameters (temperature,
	 *                         max_tokens, etc.).
	 * @param mediaInputPaths  Optional room-local media filenames for the initial
	 *                         user message.
	 * @param mediaUrls        Optional direct media URLs for the initial user
	 *                         message.
	 * @param runId            Optional durable AGENT_RUN id used to tag room
	 *                         messages.
	 * @param insight          Required. Current insight context (user, project,
	 *                         etc.).
	 * @return Rich result containing final text, iteration count, and tool-call
	 *         trace.
	 * @throws Exception on unrecoverable errors during execution.
	 */
	public static AgentHarnessResult run(String roomId, String input, String engineIdFallback, String harnessType,
			int maxTurns, int maxReflections, Map<String, Object> paramMap, Map<String, Object> agentParamMap,
			List<String> mediaInputPaths, List<String> mediaUrls, String runId, Insight insight) throws Exception {
		// A fresh turn: the harness starts with a model call
		return run(roomId, input, engineIdFallback, harnessType, maxTurns, maxReflections, paramMap, agentParamMap,
				mediaInputPaths, mediaUrls, runId, insight, false);
	}

	/**
	 * Overload that accepts a {@code resumeMode} flag. When {@code true}, the
	 * harness skips the initial model ask and continues from the room's latest
	 * message - used when resuming a run that was paused on
	 * {@code SMSS_MCP_EXECUTION=ask} tools.
	 */
	public static AgentHarnessResult run(String roomId, String input, String engineIdFallback, String harnessType,
			int maxTurns, int maxReflections, Map<String, Object> paramMap, Map<String, Object> agentParamMap,
			List<String> mediaInputPaths, List<String> mediaUrls, String runId, Insight insight, boolean resumeMode)
			throws Exception {
		// The room is loaded or created by the run, not handed in
		return run(roomId, input, engineIdFallback, harnessType, maxTurns, maxReflections, paramMap, agentParamMap,
				mediaInputPaths, mediaUrls, runId, insight, resumeMode, null);
	}

	/**
	 * Resumes an Automation-authorized run using the room loaded under the durable
	 * run owner while retaining the approving editor's insight for authorization.
	 *
	 * @param ownerRoom room loaded for the durable agent-run owner
	 * @return completed or paused harness result
	 * @throws Exception when the harness cannot resume
	 */
	public static AgentHarnessResult resumeAutomationRun(String roomId, String input, String engineIdFallback,
			String harnessType, int maxTurns, int maxReflections, Map<String, Object> paramMap,
			Map<String, Object> agentParamMap, List<String> mediaInputPaths, List<String> mediaUrls, String runId,
			Insight insight, Room ownerRoom) throws Exception {
		// A resume, in the room loaded for the run's owner
		return run(roomId, input, engineIdFallback, harnessType, maxTurns, maxReflections, paramMap, agentParamMap,
				mediaInputPaths, mediaUrls, runId, insight, true, ownerRoom);
	}

	/**
	 * Runs one agent run for every entry point. It checks the question, loads the
	 * room or leaves a missing one for later, begins the run of the agent the
	 * caller or the room names, resolves and checks the model, creates a missing
	 * room, resolves the working folder and the agent config, builds the
	 * {@link AgentRunContext}, and executes the harness between the run hooks.
	 *
	 * @param resumeMode    whether the harness continues from the room's latest
	 *                      message instead of asking the model first
	 * @param preloadedRoom the room an Automation resume loaded for the run's
	 *                      owner, or null to load or create the room here
	 * @return the harness's result
	 * @throws Exception when the run cannot start or the harness fails
	 */
	private static AgentHarnessResult run(String roomId, String input, String engineIdFallback, String harnessType,
			int maxTurns, int maxReflections, Map<String, Object> paramMap, Map<String, Object> agentParamMap,
			List<String> mediaInputPaths, List<String> mediaUrls, String runId, Insight insight, boolean resumeMode,
			Room preloadedRoom) throws Exception {

		// The room and the question are required
		if (roomId == null || roomId.trim().isEmpty()) {
			throw new IllegalArgumentException("roomId is required");
		}
		if (input == null || input.trim().isEmpty()) {
			throw new IllegalArgumentException("input is required");
		}
		// Rich input is checked and its HTML cleaned; plain input passes as is
		AgentUserContent.Normalized userContent = AgentUserContent.normalize(input, agentParamMap);
		input = userContent.command();
		agentParamMap = userContent.params();
		// One-agent-per-room is enforced by AgentRunRegistry, which every caller goes
		// through: AgentRunQueueLoop claims the room before dispatching here and
		// releases it when the run settles or is cancelled. Claiming again here would
		// be a second lock on the same invariant, and the two could disagree.
		// Copies of the maps, so this run can change them without touching the
		// caller's
		Map<String, Object> params = paramMap != null ? new HashMap<>(paramMap) : new HashMap<>();
		Map<String, Object> agentParams = agentParamMap != null ? new HashMap<>(agentParamMap) : new HashMap<>();
		// The agent the caller names, taken out of the model params
		String explicitWorkspaceId = extractExplicitWorkspaceId(params);
		// The model the caller names for this run, if any
		String runtimeModelId = engineIdFallback != null ? engineIdFallback.trim() : null;
		boolean hasRuntimeModel = runtimeModelId != null && !runtimeModelId.isEmpty();

		// A room an Automation resume loaded must be this run's room
		if (preloadedRoom != null && !roomId.equals(preloadedRoom.getId())) {
			throw new IllegalArgumentException("Preloaded Automation room does not match roomId=" + roomId);
		}
		// names the room and shows as the user's message; the model still gets input
		String userText = userText(agentParamMap, input);
		// Existing rooms carry the workspace and sub-agent chain needed to authorize
		// the agent. Create new rooms only after workspace and model access pass.
		// A run that names its model leaves a missing room null here; any other
		// run loads the room, which must exist
		Room room = preloadedRoom != null ? preloadedRoom
				: (hasRuntimeModel && !ModelInferenceLogsUtils.doCheckRoomExists(roomId) ? null
						: RoomUtils.getOrLoadRoom(roomId, insight));
		if (room != null) {
			// The room works under this run's insight
			room.setInsight(insight);
			// before anything reads the room's mode: the owner following up in a
			// routine's room makes it their chat
			CollaborationUtils.handOverRoutineRoom(room, runId);
		}

		// The agent the room is bound to, from its workspace option
		String roomWorkspaceId = room == null ? null
				: extractWorkspaceIdFromOptionField(room.getOptionsMap().get("workspace"));
		// With neither, the agent the room falls back to, if any
		if (room != null && explicitWorkspaceId == null && roomWorkspaceId == null) {
			explicitWorkspaceId = agentIdOf(room);
		}
		// The caller's agent wins over the room's
		String effectiveWorkspaceId = explicitWorkspaceId != null ? explicitWorkspaceId : roomWorkspaceId;
		// The agent's run begins on this thread, so calls can use the
		// permissions the agent was given; null when no agent's run begins
		AgentRunOperation agentRun = AgentUseAccess.beginAgentRun(insight == null ? null : insight.getUser(), room,
				effectiveWorkspaceId);
		// An agent is named but its run did not begin, as when the person may not
		// use it: the run stops before a model is picked
		if (effectiveWorkspaceId != null && agentRun == null) {
			classLogger.warn(
					"AgentRunner: runId={} roomId={} workspaceId={} workspace access denied before model selection",
					runId, roomId, effectiveWorkspaceId);
			throw new IllegalArgumentException("You do not have access to workspace " + effectiveWorkspaceId);
		}
		try {

			// The model: the caller's, then the room's column or options, then the
			// agent's configured default
			String modelId = resolveModelId(room, runtimeModelId, effectiveWorkspaceId);
			// No model anywhere stops the run
			if (modelId == null || modelId.trim().isEmpty()) {
				throw new IllegalArgumentException("No model engine found for room '" + roomId + "'. "
						+ "Set MODEL_ID on the room, pass engine= to the reactor, or set model_id on the "
						+ "workspace/agent config (CONFIG_JSON).");
			}
			classLogger.debug("AgentRunner: room={} resolved modelId={}", roomId, modelId);
			// The person or the agent may use the model, and it generates text
			validateSelectedModel(insight, modelId);

			// The model engine every model call of the run uses
			IModelEngine modelEngine = Utility.getModel(modelId);
			if (modelEngine == null) {
				throw new IllegalArgumentException(
						"Could not load model engine '" + modelId + "' for room '" + roomId + "'");
			}
			// A missing room is created only here, once the agent and the model have
			// passed; the user's words give it its first name
			if (room == null) {
				room = RoomUtils.createRoomIfNotExists(roomId, insight, modelEngine, userText);
				room.setInsight(insight);
			}
			// The room object carries the model this run resolved
			room.setModelId(modelId);

			// The insight's room id and folder become the room's
			insight.setRoomForInsight(room);

			// The folder the agent works in, which the person may use: one the room's
			// options name, the room's own, the person's assets or a project's
			AgentRunTarget target = resolveWorkingTarget(room, insight, params, effectiveWorkspaceId);
			String filePath = target.getWorkingDirectory();
			// The working folder also goes into the params as file_path
			if (filePath != null && !filePath.trim().isEmpty()) {
				params.put(FILE_PATH_PARAM_KEY, filePath);
			}
			// Older configuration reads "project"; bridge an explicit project space.
			if (target.isProject() && ValueUtils.trimToNull(params.get(PARAM_SPACE)) != null) {
				params.put(PARAM_PROJECT, target.getProjectId());
			}

			// Sandbox paths and mode the caller sent, or null for the default
			SandboxPolicy sandboxPolicy = buildSandboxPolicyFromParams(params);

			// Resolve the shared agent config once for all harnesses.
			AgentConfig agentConfig = AgentConfigLoader.load(room, filePath, modelId, params, agentParams, maxTurns,
					maxReflections, explicitWorkspaceId);

			// The agent's skills are copied into the working folder. A skill left out
			// shows on the stream as a failed step; a failed staging is only logged
			try {
				if (CollaborationUtils.isAssistantRoom(room)) {
					// a skill the owner turned off, deleted or undid is gone from their open chats too
					User owner = insight.getUser();
					SkillStager.unstageOthers(filePath, agentConfig.getSkills(),
							id -> !SkillProjects.isSkillProject(id) || CollaborationSkills.isMine(owner, id));
				}
				// A skill the person took off the room also leaves the room's own folder
				reportSkillsNotLoaded(runId,
						RoomSkillFolder.stageForRun(room, target, agentConfig.getSkills(), insight, resumeMode));
			} catch (Exception e) {
				classLogger.warn("AgentRunner: skill staging failed for room='{}': {}", roomId, e.getMessage(), e);
			}

			// Grant the already-authorized working target (project, user, or room folder)
			// to the user's sandbox so sandboxed tools like BashCommand can execute inside it.
			grantTargetToSandbox(insight, target);

			// The run's context, which the harness reads: room, model, insight,
			// question, media, folder, sandbox and agent config
			AgentRunContext ctx = AgentRunContext.builder().room(room).modelEngine(modelEngine).insight(insight)
					.userIdAndType(room.getUserIdAndType()).input(input).userText(userText).runId(runId)
					.sandboxPolicy(sandboxPolicy).mediaInputPaths(mediaInputPaths).mediaUrls(mediaUrls)
					.spawnDepth(resolveSpawnDepth()).resumeMode(resumeMode).agentTarget(target).agentConfig(agentConfig)
					.build();

			// The harness the caller names, or SemossAgentHarness when none is named;
			// an unknown name is refused
			IAgentHarness harness = AgentHarnessRegistry.getOrDefault(harnessType);
			classLogger.info("AgentRunner: using harness '{}' for room={}", harness.getName(), roomId);
			// Media input goes only to a harness that takes it
			if (hasMediaInput(ctx) && !harness.supportsMediaInput()) {
				throw new IllegalArgumentException(
						"RunAgent media input is not supported for harnessType='" + harness.getName() + "'");
			}
			// A root run that is not a resume asks for a room name on a thread of its
			// own; the namer keeps a name the person set
			if (!resumeMode && ctx.getSpawnDepth() == 0) {
				AgentRoomNamer.nameRoomAsync(roomId, userText, modelId, room.getUserIdAndType(), insight,
						agentRun == null ? null : agentRun.getAgentId());
			}

			// Apply a temporary workspace overlay so room-based lookups match AgentConfig.
			List<IAgentRunHook> hooks = ctx.getAgentConfig().getRunHooks();
			WorkspaceOverlay wsOverlay = applyWorkspaceOverlay(room, explicitWorkspaceId);
			// Null until the harness returns, so the closing hooks see null when it
			// throws
			AgentHarnessResult result = null;
			try {
				// Lifecycle: onRoomCreation - observation-only, exceptions swallowed
				for (IAgentRunHook h : hooks) {
					try {
						h.onRoomCreation(ctx);
					} catch (Exception hookEx) {
						classLogger.warn("AgentRunner: onRoomCreation hook {} threw - logging and continuing",
								h.getClass().getSimpleName(), hookEx);
					}
				}
				// Lifecycle: beforeRun - veto point, exceptions abort the run
				for (IAgentRunHook h : hooks) {
					h.beforeRun(ctx);
				}
				// Lifecycle: afterAgentInit - observation-only, exceptions swallowed
				for (IAgentRunHook h : hooks) {
					try {
						h.afterAgentInit(ctx);
					} catch (Exception hookEx) {
						classLogger.warn("AgentRunner: afterAgentInit hook {} threw - logging and continuing",
								h.getClass().getSimpleName(), hookEx);
					}
				}
				// The harness loop runs on this thread until the run answers, pauses for
				// an approval, or throws
				result = harness.execute(ctx);
			} finally {
				// The closing hooks run however the harness ended, also when a beforeRun
				// hook stopped the run
				AgentHarnessResult finalResult = result;
				// Lifecycle: afterRun - observation-only, exceptions swallowed
				for (IAgentRunHook h : hooks) {
					try {
						h.afterRun(ctx, finalResult);
					} catch (Exception hookEx) {
						classLogger.warn("AgentRunner: afterRun hook {} threw - logging and continuing",
								h.getClass().getSimpleName(), hookEx);
					}
				}
				// Lifecycle: beforeAgentDeInit - last chance before overlay is restored
				for (IAgentRunHook h : hooks) {
					try {
						h.beforeAgentDeInit(ctx, finalResult);
					} catch (Exception hookEx) {
						classLogger.warn("AgentRunner: beforeAgentDeInit hook {} threw - logging and continuing",
								h.getClass().getSimpleName(), hookEx);
					}
				}
				// The room's workspace option goes back to what it was before the run
				restoreWorkspaceOverlay(room, wsOverlay);
				// On a cluster, the project or user assets the run worked in, and the
				// room folder, are pushed for the other servers
				if (ClusterUtil.IS_CLUSTER) {
					try {
						target.pushToCluster();
					} catch (Exception e) {
						classLogger.warn("AgentRunner: post-agent target push failed for target={}", target, e);
					}
					pushRoomAfterRun(roomId);
				}
			}

			return result;
		} finally {
			// The agent's permissions end with the run on this thread
			if (agentRun != null) {
				agentRun.close();
			}
		}
	}

	/**
	 * Pushes the room folder to cloud storage once a run ends, however it ended, so
	 * the transcript and files of a run that was stopped or failed reach the other
	 * servers too. A stopped run's thread is still interrupted, and socket I/O on
	 * an interrupted virtual thread fails, so that push runs on a thread of its
	 * own.
	 *
	 * @param roomId the room the run ran in
	 */
	private static void pushRoomAfterRun(String roomId) {
		// A stopped run's thread is interrupted, so the push runs on a thread of
		// its own
		if (Thread.currentThread().isInterrupted()) {
			ClusterUtil.pushRoomAsync(roomId);
			return;
		}
		// Otherwise the push runs here and is waited for; a failure is only
		// logged
		try {
			ClusterUtil.pushRoom(roomId);
		} catch (Exception e) {
			classLogger.warn("AgentRunner: post-agent room push to cloud failed for room='{}'", roomId, e);
		}
	}

	/**
	 * Shows each attached skill the run could not load as a failed step of the run,
	 * started and then failed with the reason as its error, so the person sees it
	 * rather than a skill silently missing.
	 *
	 * @param runId   the run
	 * @param skipped the skills staging left out
	 */
	private static void reportSkillsNotLoaded(String runId, List<SkillStager.SkillNotLoaded> skipped) {
		// No run to show them on, or no list
		if (runId == null || skipped == null) {
			return;
		}
		// Each skill left out is one step on the run's stream
		for (SkillStager.SkillNotLoaded skill : skipped) {
			Map<String, Object> arguments = new LinkedHashMap<>();
			arguments.put("skill_id", skill.skillId());
			String itemId = "skill-not-loaded-" + skill.skillId();
			// The step starts as running
			AgentRunStreamService.get().publishToolStarted(runId, AgentStreamItems.toolItem(itemId, "load_skill",
					"Skill Not Loaded", arguments, null, AgentStreamItems.TOOL_RUNNING));
			// and ends as failed, with the reason as its error
			Map<String, Object> item = AgentStreamItems.toolItem(itemId, "load_skill", "Skill Not Loaded", arguments,
					null, AgentStreamItems.TOOL_FAILED);
			item.put("error", skill.reason());
			AgentRunStreamService.get().publishToolCompleted(runId, item);
		}
	}

	/**
	 * Requires a model the run can use: the person can view it, or the running
	 * agent was given it, and it is a model that generates text.
	 *
	 * @param insight the run's insight, whose user is the person
	 * @param modelId the model
	 * @throws IllegalArgumentException when neither the person nor the agent can
	 *                                  use the model, when it is not a model, or
	 *                                  when it does not generate text
	 */
	private static void validateSelectedModel(Insight insight, String modelId) {
		// The person can view the model, or the running agent was given it
		if (insight == null || insight.getUser() == null || modelId == null
				|| !(SecurityEngineUtils.userCanViewEngine(insight.getUser(), modelId)
						|| AgentRunOperation.runningAgentCanUse(modelId, false))) {
			throw new IllegalArgumentException("You do not have access to model " + modelId);
		}
		// The engine is a model
		if (SecurityEngineUtils.getEngineType(modelId) != IEngine.CATALOG_TYPE.MODEL) {
			throw new IllegalArgumentException("Engine " + modelId + " is not a model");
		}

		// A model whose metadata names a capability must generate text; one
		// with none set passes
		Map<String, Object> metadata = SecurityModelMetadataUtils.getModelMetadata(modelId);
		Object capabilityValue = metadata == null ? null : metadata.get("capability");
		String capability = capabilityValue == null ? null : String.valueOf(capabilityValue).trim();
		if (capability != null && !capability.isEmpty()
				&& !ModelCapabilityEnum.TEXT_GENERATION.name().equalsIgnoreCase(capability)) {
			throw new IllegalArgumentException(
					"Model " + modelId + " does not generate text, so an agent cannot " + "run on it");
		}
	}

	/**
	 * Runs the agent loop for a question with no media input.
	 *
	 * @return the harness's result
	 * @throws Exception when the run cannot start or the harness fails
	 */
	public static AgentHarnessResult run(String roomId, String input, String engineIdFallback, String harnessType,
			int maxTurns, int maxReflections, Map<String, Object> paramMap, Map<String, Object> agentParamMap,
			String runId, Insight insight) throws Exception {
		// No media files and no media URLs
		return run(roomId, input, engineIdFallback, harnessType, maxTurns, maxReflections, paramMap, agentParamMap,
				null, null, runId, insight);
	}

	// workspace_id overlay helpers

	/**
	 * Captured state needed to restore {@code room.options.workspace} to its
	 * pre-overlay shape. Returned from {@link #applyWorkspaceOverlay} and consumed
	 * by {@link #restoreWorkspaceOverlay}. Immutable.
	 */
	private static final class WorkspaceOverlay {
		/** The room whose options the overlay changed. */
		private final Room room;
		/** Whether the room's options had a workspace entry before the overlay. */
		private final boolean hadField;
		/** The workspace entry before the overlay, put back on restore. */
		private final Object originalWorkspace;

		/** Captures the room and its workspace entry from before the overlay. */
		WorkspaceOverlay(Room room, boolean hadField, Object originalWorkspace) {
			this.room = room;
			this.hadField = hadField;
			this.originalWorkspace = originalWorkspace;
		}
	}

	/**
	 * Applies an in-memory workspace override for one run when needed.
	 */
	private static WorkspaceOverlay applyWorkspaceOverlay(Room room, String explicitWorkspaceId) {
		// The caller named no agent: the room's own workspace entry stays
		if (explicitWorkspaceId == null || explicitWorkspaceId.trim().isEmpty()) {
			return null;
		}
		// The room's workspace entry before the overlay, kept for the restore
		Map<String, Object> opts = room.getOptionsMap();
		boolean hadField = opts.containsKey("workspace");
		Object originalWorkspace = opts.get("workspace");

		// No-op when the room already points at this workspace_id.
		String currentId = extractWorkspaceIdFromOptionField(originalWorkspace);
		if (explicitWorkspaceId.equals(currentId)) {
			return null;
		}

		// The overlay names the caller's agent, in the shape the room keeps
		Map<String, Object> newWorkspace = new HashMap<>();
		newWorkspace.put("workspace_id", explicitWorkspaceId);
		// Best-effort name lookup keeps the options shape familiar to callers.
		try {
			Map<String, Object> ws = ModelInferenceLogsUtils.getWorkspaceEntry(explicitWorkspaceId);
			if (ws != null && ws.get("name") != null) {
				newWorkspace.put("name", String.valueOf(ws.get("name")));
			}
		} catch (Exception ignore) {
			// best-effort; absence of name doesn't affect resolution
		}
		// The room object names the caller's agent until the overlay is restored
		opts.put("workspace", newWorkspace);
		room.setOptionsMap(opts);

		classLogger.info("AgentRunner: workspace overlay applied (explicit='{}' for run; original={})",
				explicitWorkspaceId, currentId == null ? "<unset>" : currentId);
		return new WorkspaceOverlay(room, hadField, originalWorkspace);
	}

	/**
	 * Restore the room's {@code options.workspace} field to the value captured
	 * before the overlay was applied. No-op when {@code overlay} is null.
	 */
	private static void restoreWorkspaceOverlay(Room room, WorkspaceOverlay overlay) {
		// No overlay was applied
		if (overlay == null) {
			return;
		}
		// The room's workspace entry goes back, or is removed when it had none
		Map<String, Object> opts = overlay.room.getOptionsMap();
		if (overlay.hadField) {
			opts.put("workspace", overlay.originalWorkspace);
		} else {
			opts.remove("workspace");
		}
		overlay.room.setOptionsMap(opts);
		classLogger.debug("AgentRunner: workspace overlay restored");
	}

	/**
	 * The agent a run in a room uses when its caller names none: the room's own,
	 * or, in a Collaboration chat or routine without one, the Collaboration Agent.
	 *
	 * @param room the room
	 * @return the agent's workspace id, or null when the run has no agent
	 */
	static String agentIdOf(Room room) {
		String workspaceId = extractWorkspaceIdFromOptionField(room.getOptionsMap().get("workspace"));
		if (workspaceId == null && CollaborationRunMode.of(room) != null) {
			return Constants.AGENT_COLLABORATION;
		}
		return workspaceId;
	}

	/**
	 * Extract the {@code workspace_id} from an {@code options.workspace} field
	 * which may be (a) absent, (b) a primitive id string, or (c) a
	 * {@code {workspace_id, name}} map.
	 */
	private static String extractWorkspaceIdFromOptionField(Object workspaceField) {
		if (workspaceField == null) {
			return null;
		}
		// A bare id
		if (workspaceField instanceof String) {
			String s = ((String) workspaceField).trim();
			return s.isEmpty() ? null : s;
		}
		// A map with the id under workspace_id
		if (workspaceField instanceof Map<?, ?> workspace) {
			Object id = workspace.get("workspace_id");
			if (id == null) {
				return null;
			}
			String s = String.valueOf(id).trim();
			return s.isEmpty() ? null : s;
		}
		// Any other shape names no agent
		return null;
	}

	/**
	 * Extract and strip workspace override keys from {@code params}. Returns
	 * {@code null} when absent or blank.
	 */
	private static String extractExplicitWorkspaceId(Map<String, Object> params) {
		// Both spellings are taken out so neither reaches the model; the
		// snake_case one wins when both are set
		Object raw = params.remove(PARAM_WORKSPACE_ID);
		Object camelRaw = params.remove(PARAM_WORKSPACE_ID_CAMEL);
		if (raw == null) {
			raw = camelRaw;
		}
		if (raw == null) {
			return null;
		}
		// A blank value names no agent
		String s = String.valueOf(raw).trim();
		return s.isEmpty() ? null : s;
	}

	/**
	 * Resolve this run's position in the subagent tree from the current async job
	 * id.
	 *
	 * <p>
	 * The current policy is root-only spawning: a normal {@code RunAgent} call has
	 * no {@link prerna.reactor.agent.subagent.SubAgentMeta} entry and resolves to
	 * depth 0, while spawned child jobs resolve to the depth recorded by
	 * {@link AgentSubAgentRegistry#spawn}. The harness uses this value to decide
	 * whether to expose spawn tools.
	 */
	private static int resolveSpawnDepth() {
		// The job id on this thread; a queued run's thread holds its run id
		String jobId = ThreadStore.getJobId();
		// No job on this thread: a root run
		if (jobId == null || jobId.isBlank()) {
			return AgentRunContext.ROOT_SPAWN_DEPTH;
		}
		// A spawned run's depth as its spawn recorded it; any other run is 0
		return AgentSubAgentRegistry.getManager().getDepthForJob(jobId);
	}

	/** Whether the run's question carries media files or media URLs. */
	private static boolean hasMediaInput(AgentRunContext ctx) {
		return ctx != null && (!ctx.getMediaInputPaths().isEmpty() || !ctx.getMediaUrls().isEmpty());
	}

	/**
	 * Resolves the working directory from room state plus {@code space}, legacy
	 * {@code project}, and {@code subdir} params. The returned target also carries
	 * the authorized persistence metadata for hooks and cluster synchronization.
	 *
	 * <p>
	 * {@code filePath} is deprecated and ignored. {@code space} stays in the param
	 * map for harness context; a resolved project target is also normalized into
	 * {@code project} for existing configuration consumers.
	 *
	 * @param effectiveWorkspaceId resolved workspace id (explicit override or
	 *                             {@code room.options.workspace.workspace_id});
	 *                             {@code null} when the room has no workspace
	 *                             binding. Used only for the
	 *                             {@code CONFIG_JSON.subdir} fallback.
	 *
	 * @throws IllegalArgumentException for unresolvable project, illegal subdir, or
	 *                                  containment failure
	 */
	static AgentRunTarget resolveWorkingTarget(Room room, Insight insight, Map<String, Object> params,
			String effectiveWorkspaceId) {
		// Legacy filePath - strip + warn, never honor.
		Object legacyFilePath = params.remove(PARAM_FILE_PATH_LEGACY);
		if (legacyFilePath != null && !String.valueOf(legacyFilePath).trim().isEmpty()) {
			classLogger.warn("AgentRunner: '{}' is deprecated and ignored - use '{}' + '{}' instead. value='{}'",
					PARAM_FILE_PATH_LEGACY, PARAM_PROJECT, PARAM_SUBDIR, legacyFilePath);
		}

		// Room-level override is the legacy fallback for inherited subagent runs.
		// An explicit space always selects and authorizes its own target.
		Object roomLevelOverride = room.getOptionsMap() == null ? null
				: room.getOptionsMap().get(ROOM_OPTION_WORKING_DIR);
		if (ValueUtils.trimToNull(params.get(PARAM_SPACE)) == null && roomLevelOverride != null) {
			String raw = String.valueOf(roomLevelOverride).trim();
			if (!raw.isEmpty()) {
				// The path is made canonical, so links and .. are resolved before the
				// checks
				String canonical;
				try {
					canonical = new File(raw).getCanonicalPath();
				} catch (IOException ioe) {
					throw new IllegalArgumentException("AgentRunner: room.options." + ROOM_OPTION_WORKING_DIR
							+ " could not be canonicalized: " + raw);
				}
				// It must sit under the platform's base folder
				String baseCanonical;
				try {
					baseCanonical = new File(Utility.getBaseFolder()).getCanonicalPath();
				} catch (IOException ioe) {
					throw new IllegalStateException("AgentRunner: could not canonicalize SEMOSS base folder", ioe);
				}
				if (!canonical.equals(baseCanonical) && !canonical.startsWith(baseCanonical + File.separator)) {
					throw new IllegalArgumentException("AgentRunner: room.options." + ROOM_OPTION_WORKING_DIR
							+ " must be under SEMOSS base folder. value='" + raw + "' resolvedTo='" + canonical
							+ "' baseFolder='" + baseCanonical + "'");
				}
				classLogger.info("AgentRunner: working dir overridden by room.options.{}='{}' (room={})",
						ROOM_OPTION_WORKING_DIR, canonical, room.getId());
				// Subdir is intentionally ignored when an absolute override is supplied -
				// the room option already names the final path.
				params.remove(PARAM_SUBDIR);
				// The directory must also be inside this room's folder or the source
				// room's
				return resolveRoomWorkingDirectory(room, insight, canonical);
			}
		}

		// Resolve the authorized filesystem and persistence target once.
		AgentRunTarget target = resolveAssetTarget(room, insight, params);
		String rootDirectory = target.getRootDirectory();
		// How the target is named in errors and logs
		String targetLabel = target.isInsight() ? "room=" + room.getId()
				: target.isUser() ? "space=USER project=" + target.getProjectId()
						: "space=project:" + target.getProjectId();

		// 2. Subdir: paramMap override first, then CONFIG_JSON.subdir for the
		// workspace.
		Object subdirObj = params.remove(PARAM_SUBDIR);
		String subdir = subdirObj == null ? null : String.valueOf(subdirObj).trim();
		if (subdir == null || subdir.isEmpty()) {
			subdir = resolveSubdirFromConfigJson(effectiveWorkspaceId);
			if (subdir != null) {
				classLogger.info("AgentRunner: subdir='{}' resolved from CONFIG_JSON for workspaceId='{}'", subdir,
						effectiveWorkspaceId);
			}
		}
		// No subdir: the agent works in the target's root
		if (subdir == null || subdir.isEmpty()) {
			return target;
		}
		// The subdir is joined under the root and must stay inside it
		return target.withWorkingDirectory(joinSubdir(rootDirectory, subdir, targetLabel));
	}

	/**
	 * Grants the authorized working target to the user's sandbox so sandboxed tool
	 * execution (such as {@code BashCommand} under nono/OpenShell) can resolve and
	 * execute inside newly created or unvisited project, user, and room folders.
	 */
	static void grantTargetToSandbox(Insight insight, AgentRunTarget target) {
		if (insight == null || insight.getUser() == null || target == null) {
			return;
		}
		ISandbox sandbox = insight.getUser().getSandbox();
		if (sandbox == null) {
			return;
		}
		try {
			if (target.isProject() && target.getProjectId() != null && !target.getProjectId().isBlank()) {
				sandbox.grantProject(insight.getUser(), target.getProjectId());
			} else if (target.getRootDirectory() != null && !target.getRootDirectory().isBlank()) {
				sandbox.grantFolder(target.getRootDirectory());
			}
		} catch (Exception e) {
			classLogger.warn("AgentRunner: failed to grant working target '{}' to user sandbox: {}", target,
					e.getMessage(), e);
		}
	}

	// A shared room path is valid only when it belongs to this room or to the
	// source room recorded by the server when the child was spawned.
	/**
	 * The target for a working directory the room's options name. It is rooted at
	 * this room's folder when the directory is inside it, otherwise at the folder
	 * of the source room the spawn recorded, which must be the person's.
	 *
	 * @param room             the run's room
	 * @param insight          the run's insight, whose user is the person
	 * @param workingDirectory the canonical directory the room option names
	 * @return the target, working in that directory
	 * @throws IllegalArgumentException when the directory is outside both rooms'
	 *                                  folders, no source room is recorded, or it
	 *                                  does not load for the person
	 */
	private static AgentRunTarget resolveRoomWorkingDirectory(Room room, Insight insight, String workingDirectory) {
		// This room's folder, made canonical
		String roomFolderCanonical;
		try {
			roomFolderCanonical = new File(room.getRoomFolderPath()).getCanonicalPath();
		} catch (IOException ioe) {
			throw new IllegalStateException("AgentRunner: could not canonicalize room folder", ioe);
		}
		// Inside this room's folder: the target is rooted there
		if (workingDirectory.equals(roomFolderCanonical)
				|| workingDirectory.startsWith(roomFolderCanonical + File.separator)) {
			return createInheritedRoomTarget(roomFolderCanonical, workingDirectory);
		}

		// Outside it, the room must name the source room its spawn recorded
		String sourceRoomId = ValueUtils.trimToNull(
				room.getOptionsMap() == null ? null : room.getOptionsMap().get(ROOM_OPTION_WORKING_DIR_SOURCE_ROOM));
		if (sourceRoomId == null) {
			throw new IllegalArgumentException("AgentRunner: room.options." + ROOM_OPTION_WORKING_DIR
					+ " points outside the room folder without an authorized source room");
		}

		// The source room loads only when it is the person's
		Room sourceRoom = RoomUtils.getOrLoadRoom(sourceRoomId, insight);
		String sourceRoomFolder;
		try {
			sourceRoomFolder = new File(sourceRoom.getRoomFolderPath()).getCanonicalPath();
		} catch (IOException ioe) {
			throw new IllegalArgumentException("AgentRunner: could not canonicalize source room folder", ioe);
		}
		// The directory must be inside the source room's folder
		if (!workingDirectory.equals(sourceRoomFolder)
				&& !workingDirectory.startsWith(sourceRoomFolder + File.separator)) {
			throw new IllegalArgumentException("AgentRunner: room.options." + ROOM_OPTION_WORKING_DIR
					+ " is outside its authorized source room: " + workingDirectory);
		}
		return createInheritedRoomTarget(sourceRoomFolder, workingDirectory);
	}

	/** A room-folder target working in a directory under that folder. */
	private static AgentRunTarget createInheritedRoomTarget(String rootDirectory, String workingDirectory) {
		// The directory is created when missing; a failed mkdirs still passes
		// when the directory exists by then
		File workingDir = new File(workingDirectory);
		if (!workingDir.exists() && !workingDir.mkdirs() && !workingDir.isDirectory()) {
			throw new IllegalArgumentException(
					"AgentRunner: could not create working directory='" + workingDirectory + "'");
		}
		// Rooted at the room folder, working in the directory
		return AgentRunTarget.insight(rootDirectory).withWorkingDirectory(workingDirectory);
	}

	/**
	 * The target for the run's asset space: the room's folder for no space or
	 * {@code INSIGHT}, the person's asset project for {@code USER}, or the assets
	 * folder of a project the person can edit for a project id. The {@code project}
	 * param names the space when {@code space} is not given.
	 *
	 * @param room    the run's room
	 * @param insight the run's insight, whose user is the person
	 * @param params  the run's params, read for {@code space} and {@code project}
	 * @return the target, working in its root folder
	 * @throws IllegalArgumentException when both params are set, or the person
	 *                                  cannot use the space
	 */
	private static AgentRunTarget resolveAssetTarget(Room room, Insight insight, Map<String, Object> params) {
		// The space param and the project param name the same thing, so only one
		// may be set
		String space = ValueUtils.trimToNull(params.get(PARAM_SPACE));
		String legacyProject = ValueUtils.trimToNull(params.get(PARAM_PROJECT));
		if (space != null && legacyProject != null) {
			throw new IllegalArgumentException(
					"RunAgent parameters 'space' and 'paramValues.project' are mutually exclusive");
		}

		// The project param names the space when no space is given
		if (space == null && legacyProject != null) {
			space = legacyProject;
		}

		// No space, or INSIGHT: the room's own folder, created when missing
		if (space == null || AssetUtility.INSIGHT_SPACE_KEY.equalsIgnoreCase(space)) {
			String rootDirectory = room.getRoomFolderPath();
			File roomFolder = new File(rootDirectory);
			if (!roomFolder.exists() && !roomFolder.mkdirs() && !roomFolder.isDirectory()) {
				throw new IllegalArgumentException("AgentRunner: could not create room folder='" + rootDirectory + "'");
			}
			classLogger.info("AgentRunner: root directory defaulted to room folder='{}' (room={})", rootDirectory,
					room.getId());
			return AgentRunTarget.insight(rootDirectory);
		}

		// USER: the person's own asset project, which needs a signed in person
		if (AssetUtility.USER_SPACE_KEY.equalsIgnoreCase(space)) {
			if (insight == null || insight.getUser() == null || insight.getUser().getPrimaryLogin() == null) {
				throw new IllegalArgumentException("Must be logged in to access user assets");
			}
			IProject project = insight.getUser().getAssetProject();
			if (project == null) {
				throw new IllegalArgumentException("Unable to find user asset app");
			}
			// Its asset folder is the root; its version folder is the one the git
			// commit hook commits in
			String rootDirectory = AssetUtility.getUserAssetFolder(project.getProjectName(), project.getProjectId());
			String gitFolder = AssetUtility.getUserAssetVersionFolder(project.getProjectName(), project.getProjectId());
			classLogger.info("AgentRunner: user asset target resolved to project='{}' folder='{}'",
					project.getProjectId(), rootDirectory);
			return AgentRunTarget.user(project, rootDirectory, gitFolder);
		}

		// Any other value is a project id the person must be able to edit
		if (insight == null || insight.getUser() == null
				|| !SecurityProjectUtils.userCanEditProject(insight.getUser(), space)) {
			throw new IllegalArgumentException("User does not have permission to edit project '" + space + "'");
		}
		// The project loads, and its assets folder is the root
		IProject project = Utility.getProject(space);
		if (project == null) {
			throw new IllegalArgumentException("AgentRunner: project not found for id='" + space + "'");
		}
		String rootDirectory = AssetUtility.getProjectAssetsFolder(project.getProjectName(), project.getProjectId());
		String gitFolder = EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.PROJECT,
				project.getProjectId(), project.getProjectName());
		classLogger.info("AgentRunner: project target resolved to project='{}' folder='{}'", project.getProjectId(),
				rootDirectory);
		return AgentRunTarget.project(project, rootDirectory, gitFolder);
	}

	/**
	 * Pull {@code CONFIG_JSON.subdir} for the given workspace, or {@code null} when
	 * the workspace has no row / no CONFIG_JSON / no {@code subdir} key. Errors are
	 * logged warn and treated as null so a CONFIG_JSON outage never blocks a run.
	 */
	private static String resolveSubdirFromConfigJson(String workspaceId) {
		// No agent: no configured subdir
		if (workspaceId == null || workspaceId.trim().isEmpty()) {
			return null;
		}
		try {
			// The agent's CONFIG_JSON subdir, trimmed; blank counts as none
			org.json.JSONObject cfg = ModelInferenceLogsUtils.getWorkspaceConfigJson(workspaceId);
			if (cfg == null) {
				return null;
			}
			String v = cfg.optString("subdir", null);
			if (v == null) {
				return null;
			}
			v = v.trim();
			return v.isEmpty() ? null : v;
		} catch (Exception e) {
			// A failed read is logged and the run goes on without a subdir
			classLogger.warn("AgentRunner: CONFIG_JSON.subdir read failed for workspaceId='{}': {}", workspaceId,
					e.getMessage());
			return null;
		}
	}

	/**
	 * Join {@code subdir} under {@code rootDirectory}, validating that the result
	 * stays inside that root after canonicalisation. Rejects absolute paths and
	 * {@code ..} escape.
	 */
	private static String joinSubdir(String rootDirectory, String subdir, String targetLabel) {
		// Only a relative path is taken
		if (subdir.startsWith("/") || subdir.startsWith("\\") || subdir.startsWith("~")) {
			throw new IllegalArgumentException("subdir must be relative (no leading '/', '\\', or '~'); got '" + subdir
					+ "' under " + targetLabel);
		}
		// No .. anywhere in it, even inside a name
		if (subdir.contains("..")) {
			throw new IllegalArgumentException(
					"subdir must not contain '..' segments; got '" + subdir + "' under " + targetLabel);
		}
		// Both paths are made canonical, so links are resolved before the check
		File rootDirectoryFile = new File(rootDirectory);
		File joined = new File(rootDirectoryFile, subdir);
		String rootCanonical;
		String joinedCanonical;
		try {
			rootCanonical = rootDirectoryFile.getCanonicalPath();
			joinedCanonical = joined.getCanonicalPath();
		} catch (IOException e) {
			throw new IllegalArgumentException(
					"Could not canonicalize working dir for " + targetLabel + " + '" + subdir + "': " + e.getMessage(),
					e);
		}
		// Allow equality (subdir resolves to the root itself) or strict-subdir
		// relationship.
		if (!joinedCanonical.equals(rootCanonical) && !joinedCanonical.startsWith(rootCanonical + File.separator)) {
			throw new IllegalArgumentException("subdir '" + subdir + "' escapes target root (" + targetLabel + "): "
					+ joinedCanonical + " is outside " + rootCanonical);
		}
		classLogger.info("AgentRunner: subdir='{}' joined to target root -> '{}'", subdir, joinedCanonical);
		return joinedCanonical;
	}

	/**
	 * Build a {@link SandboxPolicy} from pixel-level overrides in {@code paramMap}
	 * when any of {@link #PARAM_SANDBOX_READS}, {@link #PARAM_SANDBOX_WRITES}, or
	 * {@link #PARAM_SANDBOX_ENFORCE} is present. Consumed keys are removed so they
	 * don't bleed into model engine params.
	 *
	 * <p>
	 * Returns {@code null} when no overrides are supplied; harnesses will then
	 * build a DIHelper-backed default via
	 * {@code AgentSandboxConfig.defaultPolicy(...)}.
	 */
	private static SandboxPolicy buildSandboxPolicyFromParams(Map<String, Object> params) {
		// The sandbox keys are taken out so they never reach the model
		Object readsObj = params.remove(PARAM_SANDBOX_READS);
		Object writesObj = params.remove(PARAM_SANDBOX_WRITES);
		Object enforceObj = params.remove(PARAM_SANDBOX_ENFORCE);

		// None set: the harness builds its default policy
		if (readsObj == null && writesObj == null && enforceObj == null) {
			return null;
		}

		SandboxPolicyBuilder b = SandboxPolicy.builder();
		// Paths the agent may read
		if (readsObj instanceof List<?> reads) {
			for (Object p : reads) {
				if (p != null) {
					b.withRead(String.valueOf(p));
				}
			}
		}
		// Paths the agent may read and write
		if (writesObj instanceof List<?> writes) {
			for (Object p : writes) {
				if (p != null) {
					b.withReadWrite(String.valueOf(p));
				}
			}
		}
		// The enforcement mode; an unknown value keeps the default
		if (enforceObj instanceof String) {
			try {
				b.withEnforcement(EnforcementMode.valueOf(((String) enforceObj).trim().toUpperCase()));
			} catch (IllegalArgumentException e) {
				classLogger.warn("Invalid sandbox_enforce value '{}' - keeping default", enforceObj);
			}
		}
		return b.build();
	}

	/**
	 * Resolves the model/engine ID using a four-tier priority:
	 *
	 * <ol>
	 * <li>Runtime override - {@code engine=} passed explicitly to
	 * {@code RunAgent()}.
	 * <li>Room {@code MODEL_ID} column - the room's bound engine.
	 * <li>Room {@code options} map - legacy keys ({@code engine}, {@code model},
	 * etc.) used by older rooms that stored the model id in options rather than the
	 * column.
	 * <li>Workspace/agent config - {@code WORKSPACE.CONFIG_JSON.model_id}, the
	 * per-agent default that lets callers run an agent without binding a model to
	 * the room or passing {@code engine=}.
	 * </ol>
	 *
	 * @param workspaceId effective workspace id for this run (may be null); used to
	 *                    look up the CONFIG_JSON default in tier 4.
	 */
	private static String resolveModelId(Room room, String runtimeOverride, String workspaceId) {
		// Tier 1: explicit runtime engine= param wins.
		if (runtimeOverride != null && !runtimeOverride.trim().isEmpty()) {
			classLogger.info("AgentRunner: using runtime engine override={}", runtimeOverride);
			return runtimeOverride.trim();
		}

		// Tier 2: room's bound MODEL_ID column.
		String modelId = room.getModelId();
		if (modelId != null && !modelId.trim().isEmpty()) {
			return modelId.trim();
		}

		// Tier 3: legacy options map (older rooms stored it under "engine" / "model" /
		// etc.)
		Map<String, Object> opts = room.getOptionsMap();
		if (opts != null) {
			for (String key : MODEL_ID_OPTION_KEYS) {
				Object val = opts.get(key);
				if (val instanceof String && !((String) val).trim().isEmpty()) {
					classLogger.info("AgentRunner: resolved modelId from options['{}']={}", key, val);
					return ((String) val).trim();
				}
			}
		}

		// Tier 4: workspace/agent CONFIG_JSON default model. Best-effort - a missing
		// workspace, empty column, or parse failure just falls through to null.
		if (workspaceId != null && !workspaceId.trim().isEmpty()) {
			try {
				JSONObject cfg = ModelInferenceLogsUtils.getWorkspaceConfigJson(workspaceId.trim());
				if (cfg != null) {
					String cfgModelId = cfg.optString("model_id", null);
					if (cfgModelId != null && !cfgModelId.trim().isEmpty()) {
						classLogger.info("AgentRunner: resolved modelId from CONFIG_JSON.model_id={} (workspace={})",
								cfgModelId, workspaceId);
						return cfgModelId.trim();
					}
				}
			} catch (Exception e) {
				classLogger.warn("AgentRunner: CONFIG_JSON model_id lookup failed for workspace '{}': {}", workspaceId,
						e.getMessage());
			}
		}

		// No tier names a model
		return null;
	}
}
