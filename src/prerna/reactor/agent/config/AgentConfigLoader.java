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
package prerna.reactor.agent.config;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONArray;
import org.json.JSONObject;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.collaboration.BrainProfileUtils;
import prerna.collaboration.CollaborationDriveFiles;
import prerna.collaboration.CollaborationMemoryRunHook;
import prerna.collaboration.CollaborationNotesSetupAgent;
import prerna.collaboration.CollaborationRunMode;
import prerna.collaboration.CollaborationSkills;
import prerna.collaboration.CollaborationUtils;
import prerna.collaboration.WorkMainTwin;
import prerna.collaboration.WorkTwinPersona;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomSystemPrompt;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.inferencetracking.reactors.workspaces.AbstractWorkspaceReactor;
import prerna.project.api.IProject;
import prerna.reactor.agent.AgentRunner;
import prerna.reactor.agent.AgentUseAccess;
import prerna.reactor.agent.AppBuilderHarnessConfiguration;
import prerna.reactor.agent.IAgentHook;
import prerna.reactor.agent.IAgentRunHook;
import prerna.reactor.agent.IToolHook;
import prerna.reactor.agent.hooks.AgentHookRegistry;
import prerna.reactor.agent.runtime.AgentsMdLoader;
import prerna.reactor.agent.skill.SkillProjects;
import prerna.reactor.agent.skill.SkillStager;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.SystemDefaultEngines;
import prerna.util.Utility;

/**
 * Builds the resolved {@link AgentConfig} for one run.
 *
 * <p>
 * This is the single place where workspace, room, config-json, prompt, MCP,
 * skill, budget, hook, and subagent resolution are composed.
 */
public final class AgentConfigLoader {

	private static final Logger logger = LogManager.getLogger(AgentConfigLoader.class);

	/**
	 * paramMap key for the optional wall-clock run-time limit in seconds (0 = no
	 * limit).
	 */
	public static final String PARAM_MAX_SECONDS = "max_seconds";

	private AgentConfigLoader() {
	}

	/**
	 * Resolve and freeze the {@link AgentConfig} for this run.
	 *
	 * @param room                loaded room (required)
	 * @param workingDir          optional working directory; also used to walk for
	 *                            {@code AGENTS.md}
	 * @param modelId             resolved model engine id (or {@code null})
	 * @param paramMap            extra model parameters; also scanned for budget
	 *                            overrides like {@code max_seconds}. May be
	 *                            {@code null}.
	 * @param maxTurns            turn cap for this run (must be {@code > 0})
	 * @param maxReflections      reflection cap for this run (must be {@code >= 0})
	 * @param explicitWorkspaceId optional override - wins over
	 *                            {@code room.options.workspace.workspace_id}.
	 *                            {@code null} = fall back to room option.
	 * @return non-null {@link AgentConfig}
	 */
	public static AgentConfig load(Room room, String workingDir, String modelId, Map<String, Object> paramMap,
			Map<String, Object> agentParams, int maxTurns, int maxReflections, String explicitWorkspaceId) {

		if (room == null) {
			throw new IllegalArgumentException("room is required");
		}

		AgentConfig.Builder b = AgentConfig.builder();

		// Resolve the workspace id: explicit param first, then room options.
		String workspaceId = explicitWorkspaceId != null ? explicitWorkspaceId : extractWorkspaceId(room);
		if (explicitWorkspaceId != null) {
			logger.info("AgentConfigLoader: workspace_id override applied (explicit='{}' wins over room.options)",
					explicitWorkspaceId);
		}

		// Workspace lookup is best-effort because ad-hoc rooms may have no workspace.
		Map<String, Object> workspaceRow = null;
		if (workspaceId != null) {
			b.workspaceId(workspaceId);
			try {
				workspaceRow = ModelInferenceLogsUtils.getWorkspaceEntry(workspaceId);
				if (workspaceRow != null) {
					Object nameVal = workspaceRow.get("name");
					Object descVal = workspaceRow.get("description");
					if (nameVal != null) {
						b.name(String.valueOf(nameVal));
					}
					if (descVal != null) {
						b.description(String.valueOf(descVal));
					}
				}
			} catch (Exception e) {
				logger.warn("AgentConfigLoader: workspace metadata lookup failed for id={}: {}", workspaceId,
						e.getMessage());
			}
		}

		if (workspaceId != null && workspaceRow != null) {
			User user = room.getInsight() != null ? room.getInsight().getUser() : null;
			if (user != null && !AgentUseAccess.mayUseAgent(user, room, workspaceId)) {
				throw new IllegalArgumentException(
						"Workspace " + workspaceId + " does not exist or user does not have access to the workspace");
			}
			Object isActive = workspaceRow.get("is_active");
			if (Boolean.FALSE.equals(isActive)) {
				throw new IllegalArgumentException("Workspace is disabled by the owner");
			}
		}

		// Per-workspace config blob; null means fall back to legacy sources.
		JSONObject cfgJson = loadWorkspaceConfigJson(workspaceId);

		// Room instructions append or replace according to overrideSystemPrompt.
		b.authoredPrompt(resolveAuthoredPrompt(room, workspaceId, workspaceRow, cfgJson));

		// Workdir AGENTS.md / CLAUDE.md exact-dir lookup only (no walk-up). Loader
		// tolerates null workingDir. A Collaboration room's folder holds files
		// downloaded from mail, Teams and OneDrive, so an outsider names them: one
		// called AGENTS.md there is never instructions.
		b.workdirAgentsMd(CollaborationUtils.isCollaborationRoom(room) ? null : AgentsMdLoader.discover(workingDir));

		// Selected-engines block: read fresh from the project dependency store
		// every run so workbench selections are always current and prompt-visible.
		b.selectedEnginesPrompt(resolveSelectedEnginesPrompt(paramMap));

		// 5. Model
		b.modelId(StringUtils.trimToNull(modelId));
		b.modelParams(paramMap);
		b.agentParams(agentParams);
		b.includeCurrentTime(resolveIncludeCurrentTime(room, cfgJson));
		b.useDefaultAgentTools(cfgJson == null || cfgJson.optBoolean("use_default_agent_tools", true));
		b.disabledDefaultTools(resolveDisabledDefaultTools(room, cfgJson));
		JSONObject toolPolicy = cfgJson == null ? null : cfgJson.optJSONObject("tool_policy");
		b.resultTool(toolPolicy == null ? null : StringUtils.trimToNull(toolPolicy.optString("result_tool", null)));
		b.readOnlyPaths(resolveReadOnlyPaths(toolPolicy));
		Map<String, Map<String, Object>> toolDefaults = new HashMap<>();
		JSONObject defaults = toolPolicy == null ? null : toolPolicy.optJSONObject("parameter_defaults");
		if (defaults != null) {
			for (String tool : defaults.keySet()) {
				toolDefaults.put(tool, defaults.getJSONObject(tool).toMap());
			}
		}
		b.toolParameterDefaults(toolDefaults);
		JSONObject runBudgets = cfgJson == null ? null : cfgJson.optJSONObject("budgets");
		b.finishingTurns(runBudgets == null ? 0 : Math.max(0, runBudgets.optInt("finishing_turns", 0)));
		JSONObject pptxWorkflow = cfgJson == null ? null : cfgJson.optJSONObject("pptx_workflow");
		b.pptxWorkflow(pptxWorkflow == null ? Map.of() : pptxWorkflow.toMap());

		// 6. Working directory
		b.workingDir(StringUtils.trimToNull(workingDir));
		User runUser = room.getInsight() != null ? room.getInsight().getUser() : null;
		b.agentFilesDir(resolveAgentFilesDir(workspaceId, workspaceRow, runUser));
		// A Digital Twin's rules follow it into every run. A run without a user has no
		// agent files and nobody's tools, so the mark is not read for it.
		boolean digitalTwin = workspaceId != null && workspaceRow != null && runUser != null
				&& SecurityProjectUtils.isDigitalTwin(workspaceId);
		if (digitalTwin) {
			b.digitalTwin(true);
			String twinOwner = SecurityProjectUtils.getProjectCreatorName(workspaceId);
			b.digitalTwinOwner(twinOwner);
			// its owner's own chat: the twin is told who it is talking to and may add to
			// its files
			b.digitalTwinOwnChat(SecurityProjectUtils.isProjectCreator(runUser, workspaceId));
			// how its owner sounds and decides, unless they have no persona or switched it
			// off for this twin
			b.digitalTwinPersona(WorkTwinPersona.promptBlock(workspaceId, twinOwner));
		}
		// Only the owner's own Digital Twin gets its identity and chat defaults.
		boolean mainTwin = runUser != null && CollaborationUtils.isMainTwinChat(room, workspaceId);
		if (mainTwin) {
			b.mainTwinPrompt(WorkMainTwin.promptBlock(runUser));
		}

		// CONFIG_JSON budgets override per field; remaining values come from caller
		// args.
		b.budgets(resolveBudgets(cfgJson, paramMap, maxTurns, maxReflections));
		b.spawnPolicy(resolveSpawnPolicy(cfgJson));

		b.mcps(resolveMcps(workspaceId, room, cfgJson, mainTwin ? runUser : null));

		// Skills follow the same layered merge and are staged later by AgentRunner.
		b.skills(resolveSkills(workspaceId, room, cfgJson, runUser, digitalTwin));

		// Hooks and subagents currently come from CONFIG_JSON only. resolveHooks
		// classifies each entry by interface so a hook can land on the run-hook list,
		// tool-hook list, or both.
		ResolvedHooks rh = resolveHooks(cfgJson);
		b.runHooks(withBuiltInRunHooks(room, rh.runHooks, digitalTwin));
		b.toolHooks(rh.toolHooks);
		b.subagents(resolveSubagents(cfgJson));

		AgentConfig cfg = b.build();
		logger.info(
				"AgentConfigLoader: resolved room={} workspaceId={} name={} modelId={} workingDir={} mcps={} skills={} runHooks={} toolHooks={} subagents={} budgets(turns={},refl={},secs={}) authoredChars={} workdirAgentsMdChars={} selectedEnginesChars={} cfgJson={}",
				room.getId(), cfg.getWorkspaceId(), cfg.getName(), cfg.getModelId(), cfg.getWorkingDir(),
				cfg.getMcps().size(), cfg.getSkills().size(), cfg.getRunHooks().size(), cfg.getToolHooks().size(),
				cfg.getSubagents().size(), cfg.getBudgets().getMaxTurns(), cfg.getBudgets().getMaxReflections(),
				cfg.getBudgets().getMaxSeconds(), lengthOrZero(cfg.getAuthoredPrompt()),
				lengthOrZero(cfg.getWorkdirAgentsMd()), lengthOrZero(cfg.getSelectedEnginesPrompt()),
				cfgJson == null ? "absent" : "present");
		return cfg;
	}

	/**
	 * Best-effort load of {@code WORKSPACE.CONFIG_JSON}. Returns {@code null} when
	 * the workspace has no row, the column is empty/unparseable, or the lookup
	 * fails - caller resolvers must tolerate null and fall back to legacy paths.
	 */
	private static JSONObject loadWorkspaceConfigJson(String workspaceId) {
		if (workspaceId == null) {
			return null;
		}
		try {
			return ModelInferenceLogsUtils.getWorkspaceConfigJson(workspaceId);
		} catch (Exception e) {
			logger.warn("AgentConfigLoader: CONFIG_JSON load failed for workspaceId={}: {}", workspaceId,
					e.getMessage());
			return null;
		}
	}

	/**
	 * The folder a run reads the agent's own files from: the public assets folder
	 * of the agent's project. Only that folder, because it is what a user with view
	 * access to the agent may read; the rest of the project holds its
	 * configuration. Null when the run has no stored agent or no user, or the agent
	 * has no such folder.
	 */
	private static String resolveAgentFilesDir(String workspaceId, Map<String, Object> workspaceRow, User user) {
		// load() has already refused a user who cannot view this agent
		if (workspaceId == null || workspaceRow == null || user == null) {
			return null;
		}
		try {
			IProject project = Utility.getProject(workspaceId);
			if (project == null) {
				return null;
			}
			File folder = new File(
					AssetUtility.getProjectAssetsFolder(project.getProjectName(), project.getProjectId()),
					Constants.PUBLIC_ASSETS_FOLDER);
			if (!folder.isDirectory()) {
				return null;
			}
			logger.info("AgentConfigLoader: agent files for workspaceId={} are read from {}", workspaceId, folder);
			return folder.getAbsolutePath();
		} catch (Exception e) {
			logger.warn("AgentConfigLoader: agent files lookup failed for workspaceId={}: {}", workspaceId,
					e.getMessage());
			return null;
		}
	}

	static java.util.Set<String> resolveReadOnlyPaths(JSONObject policy) {
		java.util.Set<String> paths = new java.util.LinkedHashSet<>();
		JSONArray values = policy == null ? null : policy.optJSONArray("read_only_paths");
		if (values == null) {
			return paths;
		}
		for (Object value : values) {
			if (!(value instanceof String text) || text.isBlank()) {
				throw new IllegalArgumentException("read_only_paths must contain relative paths");
			}
			java.nio.file.Path path = java.nio.file.Path.of(text.replace('\\', '/')).normalize();
			if (path.isAbsolute() || path.startsWith("..") || path.toString().isBlank()) {
				throw new IllegalArgumentException("read_only_paths must stay within the working directory");
			}
			paths.add(path.toString());
		}
		return paths;
	}

	/**
	 * Room override, then workspace configuration, then the Collaboration room
	 * default.
	 */
	static boolean resolveIncludeCurrentTime(Room room, JSONObject cfgJson) {
		Map<String, Object> options = room == null ? null : room.getOptionsMap();
		Object runtime = options == null ? null : options.get("runtimeContext");
		if (runtime instanceof Map<?, ?> values && values.containsKey("includeCurrentTime")) {
			return currentTimeFlag(values.get("includeCurrentTime"), "runtimeContext.includeCurrentTime");
		}
		JSONObject configured = cfgJson == null ? null : cfgJson.optJSONObject("runtime_context");
		if (configured != null && configured.has("include_current_time")) {
			return currentTimeFlag(configured.opt("include_current_time"), "runtime_context.include_current_time");
		}
		return CollaborationUtils.isCollaborationRoom(room);
	}

	private static boolean currentTimeFlag(Object value, String key) {
		if (value instanceof Boolean enabled) {
			return enabled;
		}
		throw new IllegalArgumentException(key + " must be a boolean");
	}

	/**
	 * Combines room defaults with
	 * {@code CONFIG_JSON.tool_policy.default_tools.disabled}.
	 */
	private static Set<String> resolveDisabledDefaultTools(Room room, JSONObject cfgJson) {
		LinkedHashSet<String> names = new LinkedHashSet<>();
		if (CollaborationUtils.isCollaborationRoom(room)) {
			// Ordinary document reading uses the shared extraction helper. Managed
			// presentation workflows perform their own review without this tool.
			names.add("InspectPptx");
			// the owner's tasks live in Work items; a chat todo list only competes with
			// them
			names.add("TodoWrite");
			names.add("TodoRead");
			// CollaborationAgentTools supplies its own chat-scoped ShowUI and RenderUI
			// tools that automatically drop out in routines and delegated runs
			names.add("ShowUI");
			names.add("RenderUI");
		}
		JSONObject toolPolicy = cfgJson != null ? cfgJson.optJSONObject("tool_policy") : null;
		JSONObject defaultTools = toolPolicy != null ? toolPolicy.optJSONObject("default_tools") : null;
		JSONArray disabled = defaultTools != null ? defaultTools.optJSONArray("disabled") : null;
		if (disabled != null) {
			for (int i = 0; i < disabled.length(); i++) {
				Object value = disabled.opt(i);
				if (value instanceof String) {
					names.add((String) value);
				}
			}
		}
		return names.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(names);
	}

	/**
	 * Builds the MCP project-ref list from workspace resources, CONFIG_JSON,
	 * room options and private Digital Twin defaults, deduped by UUID portion.
	 */
	private static List<Map<String, String>> resolveMcps(String workspaceId, Room room, JSONObject cfgJson,
			User mainTwinOwner) {
		List<Map<String, String>> out = new ArrayList<>();
		Set<String> seenUuids = new LinkedHashSet<>(SystemDefaultEngines.getDisabledMCPs());

		// Legacy WORKSPACE_RESOURCE rows.
		if (workspaceId != null) {
			try {
				List<Map<String, Object>> rows = ModelInferenceLogsUtils.getWorkspaceResourcesIgnoringType(workspaceId,
						List.of(AbstractWorkspaceReactor.PROMPT_RESOURCE_TYPE,
								AbstractWorkspaceReactor.SKILL_RESOURCE_TYPE));
				for (Map<String, Object> row : rows) {
					Object idObj = row.get("resource_id");
					if (idObj == null) {
						continue;
					}
					String id = String.valueOf(idObj).trim();
					if (id.isEmpty()) {
						continue;
					}
					String uuidKey = extractUuidPortion(id);
					if (!seenUuids.add(uuidKey)) {
						continue;
					}
					Map<String, String> entry = new HashMap<>();
					entry.put("id", id);
					entry.put("name", id);
					out.add(entry);
				}
			} catch (Exception e) {
				logger.warn("AgentConfigLoader: workspace_resource lookup failed for workspaceId={}: {}", workspaceId,
						e.getMessage());
			}
		}

		// CONFIG_JSON.mcps[] additions.
		if (cfgJson != null && cfgJson.has("mcps")) {
			JSONArray arr = cfgJson.optJSONArray("mcps");
			if (arr != null) {
				for (int i = 0; i < arr.length(); i++) {
					JSONObject mcp = arr.optJSONObject(i);
					if (mcp == null) {
						continue;
					}
					String id = StringUtils.trimToNull(mcp.optString("id", null));
					if (id == null) {
						continue;
					}
					String uuidKey = extractUuidPortion(id);
					if (!seenUuids.add(uuidKey)) {
						continue;
					}
					String name = StringUtils.trimToNull(mcp.optString("name", null));
					Map<String, String> entry = new HashMap<>();
					entry.put("id", id);
					entry.put("name", name != null ? name : id);
					out.add(entry);
				}
			}
		}

		// room.options.mcp[] additions.
		List<Map<String, String>> roomMcps = extractRoomMcps(room);
		for (Map<String, String> entry : roomMcps) {
			String id = entry.get("id");
			if (id == null || id.isEmpty()) {
				continue;
			}
			String uuidKey = extractUuidPortion(id);
			if (!seenUuids.add(uuidKey)) {
				continue;
			}
			out.add(entry);
		}

		if (mainTwinOwner != null) {
			for (String id : SystemDefaultEngines.getMainTwinMCPs()) {
				if (seenUuids.add(id)) {
					out.add(Map.of("id", id, "name", id));
				}
			}
			for (Map<String, String> app : CollaborationUtils.mainTwinMcpApps(mainTwinOwner)) {
				String id = app.get("id");
				if (seenUuids.add(extractUuidPortion(id))) {
					out.add(Map.of("id", id, "name", app.get("name")));
				}
			}
		}

		return out;
	}

	/**
	 * The skills a run of an agent in this room would load now, for a caller that
	 * needs nothing else of the run's config.
	 *
	 * @param room        the room, holding its latest options
	 * @param workspaceId the agent the run would use, or null for none
	 * @param user        the person the run would be for, or null
	 * @return the skill refs, the agent's own first, as
	 *         {@link AgentConfig#getSkills} returns them
	 */
	public static List<Map<String, String>> loadSkills(Room room, String workspaceId, User user) {
		boolean digitalTwin = workspaceId != null && user != null && SecurityProjectUtils.isDigitalTwin(workspaceId);
		return resolveSkills(workspaceId, room, loadWorkspaceConfigJson(workspaceId), user, digitalTwin);
	}

	/**
	 * The ids of the skills attached to a room, without its agent's own.
	 *
	 * @param room the room
	 * @return the ids, in the order they were attached
	 */
	public static Set<String> attachedSkillIds(Room room) {
		Set<String> skillIds = new LinkedHashSet<>();
		extractRoomSkills(room).forEach(ref -> skillIds.add(ref.get("skill_id")));
		return skillIds;
	}

	/**
	 * Builds the skill-ref list from workspace resources, CONFIG_JSON, room
	 * options, and collaboration defaults, deduped by {@code skill_id}. Explicit
	 * references retain their pinned version when also present in the defaults.
	 */
	private static List<Map<String, String>> resolveSkills(String workspaceId, Room room, JSONObject cfgJson, User user,
			boolean digitalTwin) {
		List<Map<String, String>> out = new ArrayList<>();
		Set<String> seen = new LinkedHashSet<>();

		// Use the SQL-based helper because the SelectQueryStruct path filters
		// incorrectly here.
		if (workspaceId != null) {
			try {
				List<Map<String, String>> rows = ModelInferenceLogsUtils.getWorkspaceResources(workspaceId,
						AbstractWorkspaceReactor.SKILL_RESOURCE_TYPE, null);
				if (rows != null) {
					for (Map<String, String> row : rows) {
						String skillId = StringUtils.trimToNull(row.get("resource_id"));
						if (skillId == null) {
							continue;
						}
						if (!seen.add(skillId)) {
							continue;
						}
						String pinned = StringUtils.trimToNull(row.get("resource_subtype"));
						out.add(skillRef(skillId, pinned));
					}
				}
			} catch (Exception e) {
				logger.warn("AgentConfigLoader: workspace_resource SKILL lookup failed for workspaceId={}: {}",
						workspaceId, e.getMessage());
			}
		}

		// CONFIG_JSON.skills[] additions.
		if (cfgJson != null && cfgJson.has("skills")) {
			JSONArray arr = cfgJson.optJSONArray("skills");
			if (arr != null) {
				for (int i = 0; i < arr.length(); i++) {
					JSONObject s = arr.optJSONObject(i);
					if (s == null) {
						continue;
					}
					String skillId = StringUtils.trimToNull(s.optString("skill_id", null));
					if (skillId == null) {
						continue;
					}
					if (!seen.add(skillId)) {
						continue;
					}
					String pinned = StringUtils.trimToNull(s.optString("pinned_version", null));
					out.add(skillRef(skillId, pinned));
				}
			}
		}

		// room.options.skills[] additions. Room options are client-written, so each
		// one must be a skill the user can view.
		for (Map<String, String> entry : extractRoomSkills(room)) {
			String skillId = entry.get("skill_id");
			if (skillId == null || skillId.isEmpty()) {
				continue;
			}
			if (user != null && (!SkillProjects.isSkillProject(skillId)
					|| !SecurityProjectUtils.userCanViewProject(user, skillId))) {
				logger.warn("AgentConfigLoader: dropping room skill {} the user cannot use, room={}", skillId,
						room.getId());
				continue;
			}
			if (!seen.add(skillId)) {
				continue;
			}
			out.add(entry);
		}

		// the owner's own Collaboration skills they turned on for their assistant, in
		// chats and routines;
		// a Digital Twin is someone else's agent, a guest in the chat, and borrows none
		// of them
		if (user != null && !digitalTwin && CollaborationRunMode.of(room) != null) {
			for (String skillId : CollaborationSkills.keepMine(user, BrainProfileUtils.assistantSkills(user))) {
				if (seen.add(skillId)) {
					out.add(skillRef(skillId, null));
				}
			}
		}

		// Resolve on every run, including agentless rooms, follow-ups, and resumes.
		// Preserve explicit workspace/room references before adding unpinned defaults.
		if (CollaborationUtils.isCollaborationRoom(room)) {
			for (String skillId : SystemDefaultEngines.getCollaborationSkills()) {
				if (seen.add(skillId)) {
					out.add(skillRef(skillId, null));
				}
			}
			logger.info("AgentConfigLoader: collaboration skills room={} defaults={} effective={}", room.getId(),
					SystemDefaultEngines.getCollaborationSkills(),
					out.stream().map(ref -> ref.get("skill_id")).toList());
		} else if (SystemDefaultEngines.isSystemProject(prerna.util.Constants.SKILL_A2UI)
				&& seen.add(prerna.util.Constants.SKILL_A2UI)) {
			out.add(skillRef(prerna.util.Constants.SKILL_A2UI, null));
		}

		return out;
	}

	/**
	 * Parse {@code room.options.skills[]} into a list of skill refs, each marked as
	 * attached by the room so its staged copy can go when the room detaches it.
	 */
	private static List<Map<String, String>> extractRoomSkills(Room room) {
		List<Map<String, String>> result = new ArrayList<>();
		String opts = room.getOptions();
		if (opts == null || opts.trim().isEmpty()) {
			return result;
		}
		try {
			JsonObject obj = JsonParser.parseString(opts).getAsJsonObject();
			JsonElement el = obj.get("skills");
			if (el == null || !el.isJsonArray()) {
				return result;
			}
			JsonArray arr = el.getAsJsonArray();
			for (JsonElement e : arr) {
				if (!e.isJsonObject()) {
					continue;
				}
				JsonObject m = e.getAsJsonObject();
				JsonElement idEl = m.get("skill_id");
				if (idEl == null || !idEl.isJsonPrimitive()) {
					continue;
				}
				String skillId = StringUtils.trimToNull(idEl.getAsString());
				if (skillId == null) {
					continue;
				}
				String pinned = null;
				JsonElement pinEl = m.get("pinned_version");
				if (pinEl != null && pinEl.isJsonPrimitive()) {
					pinned = StringUtils.trimToNull(pinEl.getAsString());
				}
				Map<String, String> ref = skillRef(skillId, pinned);
				ref.put(SkillStager.ATTACHED_BY, SkillStager.ATTACHED_BY_ROOM);
				result.add(ref);
			}
		} catch (Exception ignore) {
			// best-effort parse; bad options blob -> no room skills
		}
		return result;
	}

	private static Map<String, String> skillRef(String skillId, String pinnedVersion) {
		Map<String, String> entry = new HashMap<>();
		entry.put("skill_id", skillId);
		if (pinnedVersion != null && !pinnedVersion.isEmpty()) {
			entry.put("pinned_version", pinnedVersion);
		}
		return entry;
	}

	/** Parse {@code room.options.mcp[]} into a list of {@code {id, name}} maps. */
	private static List<Map<String, String>> extractRoomMcps(Room room) {
		List<Map<String, String>> result = new ArrayList<>();
		String opts = room.getOptions();
		if (opts == null || opts.trim().isEmpty()) {
			return result;
		}
		try {
			JsonObject obj = JsonParser.parseString(opts).getAsJsonObject();
			JsonElement mcpElem = obj.get("mcp");
			if (mcpElem == null || !mcpElem.isJsonArray()) {
				return result;
			}
			JsonArray arr = mcpElem.getAsJsonArray();
			for (JsonElement e : arr) {
				if (!e.isJsonObject()) {
					continue;
				}
				JsonObject m = e.getAsJsonObject();
				JsonElement idEl = m.get("id");
				if (idEl == null || !idEl.isJsonPrimitive()) {
					continue;
				}
				String id = StringUtils.trimToNull(idEl.getAsString());
				if (id == null) {
					continue;
				}
				String name = id;
				JsonElement nameEl = m.get("name");
				if (nameEl != null && nameEl.isJsonPrimitive()) {
					String n = StringUtils.trimToNull(nameEl.getAsString());
					if (n != null) {
						name = n;
					}
				}
				Map<String, String> entry = new HashMap<>();
				entry.put("id", id);
				entry.put("name", name);
				result.add(entry);
			}
		} catch (Exception ignore) {
			// best-effort parse; bad options blob -> no room mcps
		}
		return result;
	}

	/**
	 * For dedup: extract the UUID portion of an MCP id. Accepts both raw UUIDs
	 * ({@code "2bd5857e-..."}) and prefixed forms
	 * ({@code "FDA Application Explorer__2bd5857e-..."}). Returns the substring
	 * after the last {@code "__"} occurrence, or the input as-is when no delimiter
	 * is present.
	 */
	private static String extractUuidPortion(String id) {
		if (id == null) {
			return "";
		}
		int idx = id.lastIndexOf("__");
		return (idx >= 0 && idx + 2 < id.length()) ? id.substring(idx + 2) : id;
	}

	/**
	 * Resolves the authored prompt for this run.
	 *
	 * <p>
	 * Agent instructions come from {@code CONFIG_JSON.system_prompt}, falling back
	 * to the legacy workspace column. Room instructions append when
	 * {@code overrideSystemPrompt=false}, otherwise they replace the agent prompt.
	 * Workspace-backed reads still enforce ACL and active-state checks.
	 */
	private static String resolveAuthoredPrompt(Room room, String workspaceId, Map<String, Object> workspaceRow,
			JSONObject cfgJson) {
		return RoomSystemPrompt.resolve(room.getOptions(),
				() -> resolveWorkspacePrompt(workspaceId, workspaceRow, cfgJson));
	}

	/**
	 * Load the configured agent prompt, with the legacy workspace column as
	 * fallback.
	 */
	private static String resolveWorkspacePrompt(String workspaceId, Map<String, Object> workspaceRow,
			JSONObject cfgJson) {
		if (workspaceId == null || workspaceRow == null) {
			return null;
		}
		// (b) CONFIG_JSON.system_prompt - new source, preferred
		if (cfgJson != null && cfgJson.has("system_prompt")) {
			String fromJson = StringUtils.trimToNull(cfgJson.optString("system_prompt", null));
			if (fromJson != null) {
				return fromJson;
			}
		}
		// (c) legacy column fallback
		return StringUtils.trimToNull((String) workspaceRow.get("system_prompt"));
	}

	/**
	 * Resolves the "Selected Engines" prompt block for the run's target project
	 * ({@code paramMap["project"]}, kept in the paramMap by
	 * {@link prerna.reactor.agent.AgentRunner}). {@code null} when the run has no
	 * project param or resolution fails - the block must never break run setup.
	 */
	private static String resolveSelectedEnginesPrompt(Map<String, Object> paramMap) {
		if (paramMap == null) {
			return null;
		}
		Object projectObj = paramMap.get(AgentRunner.PARAM_PROJECT);
		if (projectObj == null) {
			return null;
		}
		String projectId = StringUtils.trimToNull(String.valueOf(projectObj));
		if (projectId == null) {
			return null;
		}
		try {
			return AppBuilderHarnessConfiguration.buildSelectedEnginesPrompt(projectId);
		} catch (Exception e) {
			logger.warn("AgentConfigLoader: selected-engines prompt resolution failed for project={}: {}", projectId,
					e.getMessage());
			return null;
		}
	}

	/**
	 * Extract {@code workspace_id} from {@code room.options.workspace}, mirroring
	 * {@link Room#getRoomOrWorkspaceSystemPrompt()}'s parsing.
	 */
	private static String extractWorkspaceId(Room room) {
		String opts = room.getOptions();
		if (opts == null || opts.trim().isEmpty()) {
			return null;
		}
		JsonObject obj;
		try {
			obj = JsonParser.parseString(opts).getAsJsonObject();
		} catch (Exception ignore) {
			return null;
		}
		JsonElement wsElem = obj.get("workspace");
		if (wsElem == null) {
			return null;
		}
		if (wsElem.isJsonPrimitive()) {
			return StringUtils.trimToNull(wsElem.getAsString());
		}
		if (wsElem.isJsonObject()) {
			JsonElement idElem = wsElem.getAsJsonObject().get("workspace_id");
			if (idElem != null && idElem.isJsonPrimitive()) {
				return StringUtils.trimToNull(idElem.getAsString());
			}
		}
		return null;
	}

	private static int resolveRequestedMaxSeconds(Map<String, Object> paramMap) {
		if (paramMap == null) {
			return 0;
		}
		Object val = paramMap.get(PARAM_MAX_SECONDS);
		if (val == null) {
			return 0;
		}
		if (val instanceof Number) {
			return ((Number) val).intValue();
		}
		if (val instanceof String) {
			try {
				return Integer.parseInt(((String) val).trim());
			} catch (NumberFormatException ignored) {
				// fall through
			}
		}
		return 0;
	}

	/**
	 * Resolve the wall-clock budget that the harness must enforce.
	 *
	 * <p>
	 * A nonpositive workspace value means the workspace does not impose a cap. A
	 * caller value of zero means the caller requested no limit, so a positive
	 * workspace cap becomes the effective limit. When both values are positive, the
	 * smaller value wins. Negative caller values are intentionally preserved so
	 * {@link AgentConfig.Budgets} can reject them.
	 */
	private static int resolveEffectiveMaxSeconds(int requestedSeconds, int workspaceCapSeconds) {
		if (workspaceCapSeconds <= 0) {
			return requestedSeconds;
		}
		if (requestedSeconds == 0) {
			return workspaceCapSeconds;
		}
		return Math.min(requestedSeconds, workspaceCapSeconds);
	}

	/**
	 * Build the run budgets.
	 *
	 * <p>
	 * {@code CONFIG_JSON.budgets} sets hard caps per field. The runtime values
	 * (caller args and {@code paramMap}) are honored as-is when no cap is
	 * configured, but are clamped to the cap when one is present — callers can
	 * always request less, never more.
	 *
	 * <p>
	 * Recognized {@code CONFIG_JSON.budgets} keys: {@code max_turns},
	 * {@code max_reflections}, {@code max_seconds}.
	 */
	private static AgentConfig.Budgets resolveBudgets(JSONObject cfgJson, Map<String, Object> paramMap,
			int callerMaxTurns, int callerMaxReflections) {
		int maxTurns = callerMaxTurns;
		int maxReflections = callerMaxReflections;
		int requestedMaxSeconds = resolveRequestedMaxSeconds(paramMap);
		int effectiveMaxSeconds = requestedMaxSeconds;

		if (cfgJson != null && cfgJson.has("budgets")) {
			JSONObject bj = cfgJson.optJSONObject("budgets");
			if (bj != null) {
				int capTurns = bj.optInt("max_turns", -1);
				int capRefl = bj.optInt("max_reflections", -1);
				int workspaceCapSeconds = bj.optInt("max_seconds", -1);
				// Clamp runtime values to the configured caps — runtime can go lower, never
				// higher.
				if (capTurns > 0) {
					maxTurns = Math.min(maxTurns, capTurns);
				}
				if (capRefl >= 0) {
					maxReflections = Math.min(maxReflections, capRefl);
				}
				effectiveMaxSeconds = resolveEffectiveMaxSeconds(requestedMaxSeconds, workspaceCapSeconds);
			}
		}
		return AgentConfig.Budgets.of(maxTurns, maxReflections, effectiveMaxSeconds);
	}

	/**
	 * CONFIG_JSON.spawn_policy keys: max_subagent_depth, max_subagents_per_run,
	 * max_spawns_per_turn.
	 */
	private static AgentConfig.SubAgentSpawnPolicy resolveSpawnPolicy(JSONObject cfgJson) {
		int maxDepth = AgentConfig.SubAgentSpawnPolicy.DEFAULT_MAX_SUBAGENT_DEPTH;
		int maxPerRun = AgentConfig.SubAgentSpawnPolicy.DEFAULT_MAX_SUBAGENTS_PER_RUN;
		int maxPerTurn = AgentConfig.SubAgentSpawnPolicy.DEFAULT_MAX_SPAWNS_PER_TURN;

		if (cfgJson != null && cfgJson.has("spawn_policy")) {
			JSONObject pj = cfgJson.optJSONObject("spawn_policy");
			if (pj != null) {
				int d = pj.optInt("max_subagent_depth", -1);
				int r = pj.optInt("max_subagents_per_run", -1);
				int t = pj.optInt("max_spawns_per_turn", -1);
				if (d >= 0) {
					maxDepth = d;
				}
				if (r >= 0) {
					maxPerRun = r;
				}
				if (t >= 0) {
					maxPerTurn = t;
				}
			}
		}
		return AgentConfig.SubAgentSpawnPolicy.of(maxDepth, maxPerRun, maxPerTurn);
	}

	// Pair of resolved hook lists, returned in one pass over CONFIG_JSON.hooks[].
	private static final class ResolvedHooks {
		final List<IAgentRunHook> runHooks;
		final List<IToolHook> toolHooks;

		ResolvedHooks(List<IAgentRunHook> m, List<IToolHook> t) {
			this.runHooks = m;
			this.toolHooks = t;
		}

		static ResolvedHooks empty() {
			return new ResolvedHooks(Collections.emptyList(), Collections.emptyList());
		}
	}

	/**
	 * An owner's chat also saves the OneDrive copies a finished run changed back
	 * over their originals, and reviews its finished runs for memories to suggest,
	 * whatever its agent configures; a routine's runs get neither. Nor does a chat
	 * with a Digital Twin: what someone else's agent did there is not written back
	 * to the asker's OneDrive, learned as their memory or filed under their topics.
	 */
	private static List<IAgentRunHook> withBuiltInRunHooks(Room room, List<IAgentRunHook> configured,
			boolean digitalTwin) {
		if (!digitalTwin && CollaborationNotesSetupAgent.isSetupRoom(room)) {
			// the one-time notes setup run only needs its notes committed afterwards
			List<IAgentRunHook> setup = new ArrayList<>(configured);
			setup.add(new CollaborationNotesSetupAgent.AfterRun());
			return setup;
		}
		if (digitalTwin || !CollaborationRunMode.isChat(room)) {
			return configured;
		}
		List<IAgentRunHook> hooks = new ArrayList<>(configured);
		// first, so what it tells the owner is in the chat before the review reads it
		hooks.add(new CollaborationDriveFiles.AfterRun());
		hooks.add(new CollaborationMemoryRunHook());
		return hooks;
	}

	/**
	 * Resolve the configured hook list from {@code CONFIG_JSON.hooks[]}. Each
	 * entry's {@code kind} is mapped to a concrete {@link IAgentHook} via
	 * {@link #resolveHook}; the result is then classified by interface -
	 * implementations of {@link IAgentRunHook} land in the run-hook list,
	 * implementations of {@link IToolHook} land in the tool-hook list. A single
	 * hook may implement both and land in both lists. Unknown kinds are logged and
	 * skipped.
	 */
	private static ResolvedHooks resolveHooks(JSONObject cfgJson) {
		if (cfgJson == null || !cfgJson.has("hooks")) {
			return ResolvedHooks.empty();
		}
		JSONArray arr = cfgJson.optJSONArray("hooks");
		if (arr == null || arr.length() == 0) {
			return ResolvedHooks.empty();
		}
		List<IAgentRunHook> runHooks = new ArrayList<>(arr.length());
		List<IToolHook> toolHooks = new ArrayList<>(arr.length());
		for (int i = 0; i < arr.length(); i++) {
			JSONObject spec = arr.optJSONObject(i);
			if (spec == null) {
				continue;
			}
			IAgentHook h = resolveHook(spec);
			if (h == null) {
				continue;
			}
			boolean classified = false;
			if (h instanceof IAgentRunHook) {
				runHooks.add((IAgentRunHook) h);
				classified = true;
			}
			if (h instanceof IToolHook) {
				toolHooks.add((IToolHook) h);
				classified = true;
			}
			if (!classified) {
				logger.warn(
						"AgentConfigLoader: hook kind '{}' resolved to class {} which implements neither IAgentRunHook nor IToolHook - skipping",
						spec.optString("kind", null), h.getClass().getName());
			}
		}
		return new ResolvedHooks(Collections.unmodifiableList(runHooks), Collections.unmodifiableList(toolHooks));
	}

	/**
	 * Resolve named subagent slots from {@code CONFIG_JSON.subagents[]}. Persisted
	 * entries contain only a target {@code workspaceId}; the current agent name and
	 * description are loaded from the target workspace for every run. Tool aliases
	 * are generated from those names, so renamed or re-described agents do not
	 * leave stale parent configuration.
	 *
	 * <p>
	 * The semoss harness synthesizes one MCP tool per returned spec; CLI harnesses
	 * ignore the list.
	 *
	 * @return unmodifiable list, never {@code null}
	 */
	public static List<SubAgentSpec> resolveSubagents(JSONObject cfgJson) {
		if (cfgJson == null || !cfgJson.has("subagents")) {
			return Collections.emptyList();
		}
		JSONArray arr = cfgJson.optJSONArray("subagents");
		if (arr == null || arr.length() == 0) {
			return Collections.emptyList();
		}
		List<SubAgentSpec> out = new ArrayList<>(arr.length());
		Set<String> seenWorkspaceIds = new LinkedHashSet<>();
		Set<String> seenAliases = new LinkedHashSet<>();
		for (int i = 0; i < arr.length(); i++) {
			JSONObject spec = arr.optJSONObject(i);
			if (spec == null) {
				continue;
			}
			String workspaceId = StringUtils.trimToNull(spec.optString("workspaceId", null));
			if (workspaceId == null) {
				logger.warn("AgentConfigLoader: subagent entry missing workspaceId - skipping (index={})", i);
				continue;
			}
			if (!seenWorkspaceIds.add(workspaceId)) {
				logger.warn(
						"AgentConfigLoader: duplicate subagent workspaceId '{}' - keeping first, skipping later entry",
						workspaceId);
				continue;
			}

			Map<String, Object> targetWorkspace = ModelInferenceLogsUtils.getWorkspaceEntry(workspaceId);
			if (targetWorkspace == null || !Boolean.TRUE.equals(targetWorkspace.get("is_active"))) {
				logger.warn("AgentConfigLoader: subagent workspace '{}' is missing or inactive - skipping",
						workspaceId);
				continue;
			}
			String agentName = targetWorkspace.get("name") == null ? null
					: StringUtils.trimToNull(String.valueOf(targetWorkspace.get("name")));
			if (agentName == null) {
				logger.warn("AgentConfigLoader: subagent workspace '{}' has no name - skipping", workspaceId);
				continue;
			}
			String description = targetWorkspace.get("description") == null ? null
					: StringUtils.trimToNull(String.valueOf(targetWorkspace.get("description")));
			try {
				String alias = SubAgentSpec.generateAlias(agentName, workspaceId, seenAliases);
				out.add(new SubAgentSpec(alias, workspaceId, description));
			} catch (IllegalArgumentException e) {
				logger.warn("AgentConfigLoader: invalid subagent workspaceId='{}': {}", workspaceId, e.getMessage());
			}
		}
		return Collections.unmodifiableList(out);
	}

	/**
	 * Map one {@code {"kind": ..., "params": {...}}} spec to a concrete
	 * {@link IAgentHook} instance via {@link AgentHookRegistry}. The {@code params}
	 * sub-object is loader-internal today - each hook reads what it needs from
	 * {@link prerna.reactor.agent.AgentRunContext} at run time.
	 *
	 * <p>
	 * Adding a new hook: implement {@code IAgentRunHook}, {@code IToolHook}, or
	 * both, and register it via
	 * {@link AgentHookRegistry#register(String, java.util.function.Supplier)}
	 * (built-ins live in the registry's static init block). The registry is the
	 * same source of truth {@code AbstractWorkspaceReactor.validateHooks} (used by
	 * {@code EditWorkspace}) validates against on write.
	 *
	 * @return new hook instance, or {@code null} for an unknown kind (logged warn)
	 */
	private static IAgentHook resolveHook(JSONObject spec) {
		String kind = spec.optString("kind", null);
		if (kind == null || kind.isEmpty()) {
			logger.warn("AgentConfigLoader: hook spec missing 'kind' - skipping");
			return null;
		}
		IAgentHook hook = AgentHookRegistry.resolve(kind);
		if (hook == null) {
			logger.warn("AgentConfigLoader: unknown hook kind '{}' - skipping", kind);
			return null;
		}

		try {
			hook.configure(spec);
		} catch (Exception e) {
			logger.warn("AgentConfigLoader: hook kind '{}' configure() threw — skipping. cause: {}", kind,
					e.getMessage(), e);
			return null;
		}
		return hook;
	}

	private static int lengthOrZero(String s) {
		return s == null ? 0 : s.length();
	}
}
