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

import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityModelMetadataUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.collaboration.CollaborationRunMode;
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
import prerna.reactor.agent.skill.SkillStager;
import prerna.reactor.agent.stream.AgentRunStreamService;
import prerna.reactor.agent.stream.AgentStreamItems;
import prerna.reactor.agent.subagent.AgentSubAgentRegistry;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * High-level entry point for resolving context and executing an agent harness.
 */
public final class AgentRunner {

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
		if (agentParams != null && AgentUserContent.HTML_V1.equals(agentParams.get(AgentUserContent.FORMAT_KEY))
				&& agentParams.get(AGENT_PARAM_USER_TEXT) instanceof String richText) {
			return richText;
		}
		String userText = agentParams == null ? null : ValueUtils.trimToNull(agentParams.get(AGENT_PARAM_USER_TEXT));
		return userText != null ? userText : input;
	}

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
		return run(roomId, input, engineIdFallback, harnessType, maxTurns, maxReflections, paramMap, agentParamMap,
				mediaInputPaths, mediaUrls, runId, insight, true, ownerRoom);
	}

	private static AgentHarnessResult run(String roomId, String input, String engineIdFallback, String harnessType,
			int maxTurns, int maxReflections, Map<String, Object> paramMap, Map<String, Object> agentParamMap,
			List<String> mediaInputPaths, List<String> mediaUrls, String runId, Insight insight, boolean resumeMode,
			Room preloadedRoom) throws Exception {

		if (roomId == null || roomId.trim().isEmpty()) {
			throw new IllegalArgumentException("roomId is required");
		}
		if (input == null || input.trim().isEmpty()) {
			throw new IllegalArgumentException("input is required");
		}
		AgentUserContent.Normalized userContent = AgentUserContent.normalize(input, agentParamMap);
		input = userContent.command();
		agentParamMap = userContent.params();
		// One-agent-per-room is enforced by AgentRunRegistry, which every caller goes
		// through: AgentRunQueueLoop claims the room before dispatching here and
		// releases it when the run settles or is cancelled. Claiming again here would
		// be a second lock on the same invariant, and the two could disagree.
		Map<String, Object> params = paramMap != null ? new HashMap<>(paramMap) : new HashMap<>();
		Map<String, Object> agentParams = agentParamMap != null ? new HashMap<>(agentParamMap) : new HashMap<>();
		String explicitWorkspaceId = extractExplicitWorkspaceId(params);
		String runtimeModelId = engineIdFallback != null ? engineIdFallback.trim() : null;
		boolean hasRuntimeModel = runtimeModelId != null && !runtimeModelId.isEmpty();

		if (preloadedRoom != null && !roomId.equals(preloadedRoom.getId())) {
			throw new IllegalArgumentException("Preloaded Automation room does not match roomId=" + roomId);
		}
		// names the room and shows as the user's message; the model still gets input
		String userText = userText(agentParamMap, input);
		// Existing rooms carry the workspace and sub-agent chain needed to authorize
		// the agent. Create new rooms only after workspace and model access pass.
		Room room = preloadedRoom != null ? preloadedRoom
				: (hasRuntimeModel && !ModelInferenceLogsUtils.doCheckRoomExists(roomId) ? null
						: RoomUtils.getOrLoadRoom(roomId, insight));
		if (room != null) {
			room.setInsight(insight);
			// before anything reads the room's mode: the owner following up in a
			// routine's room makes it their chat
			CollaborationUtils.handOverRoutineRoom(room, runId);
		}

		String roomWorkspaceId = room == null ? null
				: extractWorkspaceIdFromOptionField(room.getOptionsMap().get("workspace"));
		// a Collaboration chat or routine with no agent of its own runs the
		// Collaboration Agent
		if (room != null && explicitWorkspaceId == null && roomWorkspaceId == null
				&& CollaborationRunMode.of(room) != null) {
			explicitWorkspaceId = Constants.AGENT_COLLABORATION;
		}
		String effectiveWorkspaceId = explicitWorkspaceId != null ? explicitWorkspaceId : roomWorkspaceId;
		AgentRunOperation agentRun = AgentUseAccess.beginAgentRun(insight == null ? null : insight.getUser(), room,
				effectiveWorkspaceId);
		if (effectiveWorkspaceId != null && agentRun == null) {
			classLogger.warn(
					"AgentRunner: runId={} roomId={} workspaceId={} workspace access denied before model selection",
					runId, roomId, effectiveWorkspaceId);
			throw new IllegalArgumentException("You do not have access to workspace " + effectiveWorkspaceId);
		}
		try {

			String modelId = resolveModelId(room, runtimeModelId, effectiveWorkspaceId);
			if (modelId == null || modelId.trim().isEmpty()) {
				throw new IllegalArgumentException("No model engine found for room '" + roomId + "'. "
						+ "Set MODEL_ID on the room, pass engine= to the reactor, or set model_id on the "
						+ "workspace/agent config (CONFIG_JSON).");
			}
			classLogger.debug("AgentRunner: room={} resolved modelId={}", roomId, modelId);
			validateSelectedModel(insight, modelId);

			IModelEngine modelEngine = Utility.getModel(modelId);
			if (modelEngine == null) {
				throw new IllegalArgumentException(
						"Could not load model engine '" + modelId + "' for room '" + roomId + "'");
			}
			if (room == null) {
				room = RoomUtils.createRoomIfNotExists(roomId, insight, modelEngine, userText);
				room.setInsight(insight);
			}
			room.setModelId(modelId);

			insight.setRoomForInsight(room);

			AgentRunTarget originalTarget = resolveWorkingTarget(room, insight, params, effectiveWorkspaceId);
			String priorInsightFolder = insight.getInsightFolder();
			try (prerna.reactor.apptest.AppChanges.Session change = prerna.reactor.apptest.AppChanges
					.begin(originalTarget, insight.getUser(), harnessType)) {
				try {
					AgentRunTarget target = change == null ? originalTarget : change.target();
					if (change != null) {
						input += change.instructions();
					}
					String filePath = target.getWorkingDirectory();
					if (filePath != null && !filePath.trim().isEmpty()) {
						params.put(FILE_PATH_PARAM_KEY, filePath);
					}
					// Older configuration reads "project"; bridge an explicit project space.
					if (target.isProject() && ValueUtils.trimToNull(params.get(PARAM_SPACE)) != null) {
						params.put(PARAM_PROJECT, target.getProjectId());
					}

					SandboxPolicy sandboxPolicy = buildSandboxPolicyFromParams(params);

					// Resolve the shared agent config once for all harnesses.
					AgentConfig agentConfig = AgentConfigLoader.load(room, filePath, modelId, params, agentParams, maxTurns,
							maxReflections, explicitWorkspaceId);

					try {
						reportSkillsNotLoaded(runId, SkillStager.stage(filePath, agentConfig.getSkills(), insight.getUser()));
					} catch (Exception e) {
						classLogger.warn("AgentRunner: skill staging failed for room='{}': {}", roomId, e.getMessage(), e);
					}

					AgentRunContext ctx = AgentRunContext.builder().room(room).modelEngine(modelEngine).insight(insight)
							.userId(room.getUserId()).input(input).userText(userText).runId(runId).sandboxPolicy(sandboxPolicy)
							.mediaInputPaths(mediaInputPaths).mediaUrls(mediaUrls).spawnDepth(resolveSpawnDepth())
							.resumeMode(resumeMode).agentTarget(target).agentConfig(agentConfig).build();

					IAgentHarness harness = AgentHarnessRegistry.getOrDefault(harnessType);
					classLogger.info("AgentRunner: using harness '{}' for room={}", harness.getName(), roomId);
					if (hasMediaInput(ctx) && !harness.supportsMediaInput()) {
						throw new IllegalArgumentException(
								"RunAgent media input is not supported for harnessType='" + harness.getName() + "'");
					}
					if (!resumeMode && ctx.getSpawnDepth() == 0) {
						AgentRoomNamer.nameRoomAsync(roomId, userText, modelId, room.getUserId(), insight,
								agentRun == null ? null : agentRun.getAgentId());
					}

					// Apply a temporary workspace overlay so room-based lookups match AgentConfig.
					List<IAgentRunHook> hooks = ctx.getAgentConfig().getRunHooks();
					WorkspaceOverlay wsOverlay = applyWorkspaceOverlay(room, explicitWorkspaceId);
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
						result = harness.execute(ctx);
					} finally {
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
						restoreWorkspaceOverlay(room, wsOverlay);
						if (ClusterUtil.IS_CLUSTER) {
							try {
								target.pushToCluster();
							} catch (Exception e) {
								classLogger.warn("AgentRunner: post-agent target push failed for target={}", target, e);
							}
							pushRoomAfterRun(roomId);
						}
					}

					if (change != null) {
						String outcome = change.finish(result);
						String parent = result == null ? null : result.getFinalOutputMessageId();
						var completion = room.appendHarnessResponse(outcome, parent, modelEngine, insight);
						result = new AgentHarnessResult((result == null ? "" : result.getFinalText() + "\n\n") + outcome,
								result == null ? 0 : result.getIterations(),
								result == null ? List.of() : result.getToolCallRecords(),
								result == null ? 0 : result.getReflectionsUsed(),
								result == null ? null : result.getInputMessageId(), completion.getMessageId(),
								result == null ? null : result.getCompletionError());
					}
					return result;
				} finally {
					if (change != null) {
						insight.setInsightFolder(priorInsightFolder);
					}
				}
			}
		} finally {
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
		if (Thread.currentThread().isInterrupted()) {
			ClusterUtil.pushRoomAsync(roomId);
			return;
		}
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
		if (runId == null || skipped == null) {
			return;
		}
		for (SkillStager.SkillNotLoaded skill : skipped) {
			Map<String, Object> arguments = new LinkedHashMap<>();
			arguments.put("skill_id", skill.skillId());
			String itemId = "skill-not-loaded-" + skill.skillId();
			AgentRunStreamService.get().publishToolStarted(runId, AgentStreamItems.toolItem(itemId, "load_skill",
					"Skill Not Loaded", arguments, null, AgentStreamItems.TOOL_RUNNING));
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
		if (insight == null || insight.getUser() == null || modelId == null
				|| !(SecurityEngineUtils.userCanViewEngine(insight.getUser(), modelId)
						|| AgentRunOperation.runningAgentCanUse(modelId, false))) {
			throw new IllegalArgumentException("You do not have access to model " + modelId);
		}
		if (SecurityEngineUtils.getEngineType(modelId) != IEngine.CATALOG_TYPE.MODEL) {
			throw new IllegalArgumentException("Engine " + modelId + " is not a model");
		}

		Map<String, Object> metadata = SecurityModelMetadataUtils.getModelMetadata(modelId);
		Object capabilityValue = metadata == null ? null : metadata.get("capability");
		String capability = capabilityValue == null ? null : String.valueOf(capabilityValue).trim();
		if (capability != null && !capability.isEmpty()
				&& !ModelCapabilityEnum.TEXT_GENERATION.name().equalsIgnoreCase(capability)) {
			throw new IllegalArgumentException(
					"Model " + modelId + " does not generate text, so an agent cannot " + "run on it");
		}
	}

	public static AgentHarnessResult run(String roomId, String input, String engineIdFallback, String harnessType,
			int maxTurns, int maxReflections, Map<String, Object> paramMap, Map<String, Object> agentParamMap,
			String runId, Insight insight) throws Exception {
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
		private final Room room;
		private final boolean hadField;
		private final Object originalWorkspace;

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
		if (explicitWorkspaceId == null || explicitWorkspaceId.trim().isEmpty()) {
			return null;
		}
		Map<String, Object> opts = room.getOptionsMap();
		boolean hadField = opts.containsKey("workspace");
		Object originalWorkspace = opts.get("workspace");

		// No-op when the room already points at this workspace_id.
		String currentId = extractWorkspaceIdFromOptionField(originalWorkspace);
		if (explicitWorkspaceId.equals(currentId)) {
			return null;
		}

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
		if (overlay == null) {
			return;
		}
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
	 * Extract the {@code workspace_id} from an {@code options.workspace} field
	 * which may be (a) absent, (b) a primitive id string, or (c) a
	 * {@code {workspace_id, name}} map.
	 */
	private static String extractWorkspaceIdFromOptionField(Object workspaceField) {
		if (workspaceField == null) {
			return null;
		}
		if (workspaceField instanceof String) {
			String s = ((String) workspaceField).trim();
			return s.isEmpty() ? null : s;
		}
		if (workspaceField instanceof Map<?, ?> workspace) {
			Object id = workspace.get("workspace_id");
			if (id == null) {
				return null;
			}
			String s = String.valueOf(id).trim();
			return s.isEmpty() ? null : s;
		}
		return null;
	}

	/**
	 * Extract and strip workspace override keys from {@code params}. Returns
	 * {@code null} when absent or blank.
	 */
	private static String extractExplicitWorkspaceId(Map<String, Object> params) {
		Object raw = params.remove(PARAM_WORKSPACE_ID);
		Object camelRaw = params.remove(PARAM_WORKSPACE_ID_CAMEL);
		if (raw == null) {
			raw = camelRaw;
		}
		if (raw == null) {
			return null;
		}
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
		String jobId = ThreadStore.getJobId();
		if (jobId == null || jobId.isBlank()) {
			return AgentRunContext.ROOT_SPAWN_DEPTH;
		}
		return AgentSubAgentRegistry.getManager().getDepthForJob(jobId);
	}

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
				String canonical;
				try {
					canonical = new File(raw).getCanonicalPath();
				} catch (IOException ioe) {
					throw new IllegalArgumentException("AgentRunner: room.options." + ROOM_OPTION_WORKING_DIR
							+ " could not be canonicalized: " + raw);
				}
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
				return resolveRoomWorkingDirectory(room, insight, canonical);
			}
		}

		// Resolve the authorized filesystem and persistence target once.
		AgentRunTarget target = resolveAssetTarget(room, insight, params);
		String rootDirectory = target.getRootDirectory();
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
		if (subdir == null || subdir.isEmpty()) {
			return target;
		}
		return target.withWorkingDirectory(joinSubdir(rootDirectory, subdir, targetLabel));
	}

	// A shared room path is valid only when it belongs to this room or to the
	// source room recorded by the server when the child was spawned.
	private static AgentRunTarget resolveRoomWorkingDirectory(Room room, Insight insight, String workingDirectory) {
		String roomFolderCanonical;
		try {
			roomFolderCanonical = new File(room.getRoomFolderPath()).getCanonicalPath();
		} catch (IOException ioe) {
			throw new IllegalStateException("AgentRunner: could not canonicalize room folder", ioe);
		}
		if (workingDirectory.equals(roomFolderCanonical)
				|| workingDirectory.startsWith(roomFolderCanonical + File.separator)) {
			return createInheritedRoomTarget(roomFolderCanonical, workingDirectory);
		}

		String sourceRoomId = ValueUtils.trimToNull(
				room.getOptionsMap() == null ? null : room.getOptionsMap().get(ROOM_OPTION_WORKING_DIR_SOURCE_ROOM));
		if (sourceRoomId == null) {
			throw new IllegalArgumentException("AgentRunner: room.options." + ROOM_OPTION_WORKING_DIR
					+ " points outside the room folder without an authorized source room");
		}

		Room sourceRoom = RoomUtils.getOrLoadRoom(sourceRoomId, insight);
		String sourceRoomFolder;
		try {
			sourceRoomFolder = new File(sourceRoom.getRoomFolderPath()).getCanonicalPath();
		} catch (IOException ioe) {
			throw new IllegalArgumentException("AgentRunner: could not canonicalize source room folder", ioe);
		}
		if (!workingDirectory.equals(sourceRoomFolder)
				&& !workingDirectory.startsWith(sourceRoomFolder + File.separator)) {
			throw new IllegalArgumentException("AgentRunner: room.options." + ROOM_OPTION_WORKING_DIR
					+ " is outside its authorized source room: " + workingDirectory);
		}
		return createInheritedRoomTarget(sourceRoomFolder, workingDirectory);
	}

	private static AgentRunTarget createInheritedRoomTarget(String rootDirectory, String workingDirectory) {
		File workingDir = new File(workingDirectory);
		if (!workingDir.exists() && !workingDir.mkdirs() && !workingDir.isDirectory()) {
			throw new IllegalArgumentException(
					"AgentRunner: could not create working directory='" + workingDirectory + "'");
		}
		return AgentRunTarget.insight(rootDirectory).withWorkingDirectory(workingDirectory);
	}

	private static AgentRunTarget resolveAssetTarget(Room room, Insight insight, Map<String, Object> params) {
		String space = ValueUtils.trimToNull(params.get(PARAM_SPACE));
		String legacyProject = ValueUtils.trimToNull(params.get(PARAM_PROJECT));
		if (space != null && legacyProject != null) {
			throw new IllegalArgumentException(
					"RunAgent parameters 'space' and 'paramValues.project' are mutually exclusive");
		}

		if (space == null && legacyProject != null) {
			space = legacyProject;
		}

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

		if (AssetUtility.USER_SPACE_KEY.equalsIgnoreCase(space)) {
			if (insight == null || insight.getUser() == null || insight.getUser().getPrimaryLogin() == null) {
				throw new IllegalArgumentException("Must be logged in to access user assets");
			}
			IProject project = insight.getUser().getAssetProject();
			if (project == null) {
				throw new IllegalArgumentException("Unable to find user asset app");
			}
			String rootDirectory = AssetUtility.getUserAssetFolder(project.getProjectName(), project.getProjectId());
			String gitFolder = AssetUtility.getUserAssetVersionFolder(project.getProjectName(), project.getProjectId());
			classLogger.info("AgentRunner: user asset target resolved to project='{}' folder='{}'",
					project.getProjectId(), rootDirectory);
			return AgentRunTarget.user(project, rootDirectory, gitFolder);
		}

		if (insight == null || insight.getUser() == null
				|| !SecurityProjectUtils.userCanEditProject(insight.getUser(), space)) {
			throw new IllegalArgumentException("User does not have permission to edit project '" + space + "'");
		}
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
		if (workspaceId == null || workspaceId.trim().isEmpty()) {
			return null;
		}
		try {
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
		if (subdir.startsWith("/") || subdir.startsWith("\\") || subdir.startsWith("~")) {
			throw new IllegalArgumentException("subdir must be relative (no leading '/', '\\', or '~'); got '" + subdir
					+ "' under " + targetLabel);
		}
		if (subdir.contains("..")) {
			throw new IllegalArgumentException(
					"subdir must not contain '..' segments; got '" + subdir + "' under " + targetLabel);
		}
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
		Object readsObj = params.remove(PARAM_SANDBOX_READS);
		Object writesObj = params.remove(PARAM_SANDBOX_WRITES);
		Object enforceObj = params.remove(PARAM_SANDBOX_ENFORCE);

		if (readsObj == null && writesObj == null && enforceObj == null) {
			return null;
		}

		SandboxPolicyBuilder b = SandboxPolicy.builder();
		if (readsObj instanceof List<?> reads) {
			for (Object p : reads) {
				if (p != null) {
					b.withRead(String.valueOf(p));
				}
			}
		}
		if (writesObj instanceof List<?> writes) {
			for (Object p : writes) {
				if (p != null) {
					b.withReadWrite(String.valueOf(p));
				}
			}
		}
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

		return null;
	}
}
