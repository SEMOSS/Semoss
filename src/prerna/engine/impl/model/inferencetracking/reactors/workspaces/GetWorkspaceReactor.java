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
package prerna.engine.impl.model.inferencetracking.reactors.workspaces;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONObject;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.collaboration.WorkTwinFiles;
import prerna.engine.api.IEngine.CATALOG_TYPE;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.prompt.PromptUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.hooks.AgentHookRegistry;
import prerna.reactor.agent.runtime.PlatformAgentTools;
import prerna.reactor.agent.skill.SkillProjects;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

public class GetWorkspaceReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(GetWorkspaceReactor.class);

	private static final String CLASS_NAME = GetWorkspaceReactor.class.getName();
	private static final String INCLUDE_TWIN_FILE_ACCESS = "includeDigitalTwinFileAccess";

	// To get workspaces without resources, call MyProjects w/ type as workspace
	public GetWorkspaceReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.WORKSPACE_ID.getKey(), INCLUDE_TWIN_FILE_ACCESS };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		Logger logger = getLogger(CLASS_NAME);

		organizeKeys();

		User user = this.insight.getUser();

		String workspaceId = this.keyValue.get(ReactorKeysEnum.WORKSPACE_ID.getKey());

		Map<String, Object> current = ModelInferenceLogsUtils.getWorkspaceEntry(workspaceId);
		if (current == null) {
			throw new IllegalArgumentException("Workspace not found");
		}

		// convert legacy workspaces into projects
		if (!AbstractSecurityUtils.containsProjectId(workspaceId)) {
			String workspaceName = (String) current.get("name");
			if (!Utility.validateName(workspaceName)) {
				workspaceName = cleanWorkspaceName(workspaceName);
			}

			ProjectHelper.createWorkspaceProject(workspaceId, workspaceName, IProject.PROJECT_TYPE.WORKSPACE, false,
					null, null, user, logger);
		}

		String permission = null;
		long userCount = 1;

		Object currentlyIsActive = current.get("is_active");
		Boolean currentlyActive = (Boolean) currentlyIsActive;

		if (!currentlyActive || !SecurityProjectUtils.userCanViewProject(user, workspaceId)) {
			throw new IllegalArgumentException("User unauthorized to perform this operation");
		}

		if (Boolean.parseBoolean(this.keyValue.get(INCLUDE_TWIN_FILE_ACCESS))) {
			String access = "read";
			try {
				if (WorkTwinFiles.canManage(user, workspaceId)) {
					access = "manage";
				}
			} catch (RuntimeException e) {
				classLogger.warn("Unable to resolve Digital Twin file access for workspace '{}'", workspaceId, e);
			}
			current.put("digital_twin_file_access", access);
		}

		current.put("display_name", SecurityProjectUtils.getProjectDisplayNameForId(workspaceId));

		// a persona's archetype tag, null when it has none
		try {
			if (SecurityProjectUtils.isDigitalTwin(workspaceId)) {
				current.put(SecurityProjectUtils.PERSONA_ARCHETYPE_METAKEY,
						SecurityProjectUtils.getPersonaArchetype(workspaceId));
			}
		} catch (RuntimeException e) {
			classLogger.warn("Unable to read the archetype of workspace '{}'", workspaceId, e);
		}

		try {
			AccessPermissionEnum level = SecurityProjectUtils.getCurrentUserProjectLevel(user, workspaceId);
			permission = level == null ? null : level.getPermission();
			userCount = SecurityProjectUtils.getProjectUsersCount(user, workspaceId, null, null);
		} catch (IllegalAccessException e) {
			classLogger.error("Failed to fetch workspace permission/collaborator info for workspace '{}'.", workspaceId,
					e);
		}

		List<Map<String, Object>> resources = ModelInferenceLogsUtils.getWorkspaceResourcesByType(workspaceId, null);

		List<Map<String, String>> mcps = new ArrayList<>();
		List<Map<String, String>> prompts = new ArrayList<>();
		List<Map<String, String>> skills = new ArrayList<>();
		for (Map<String, Object> r : resources) {
			String resourceId = (String) r.get("resource_id");
			String rType = (String) r.get("resource_type");

			// Handle prompt resources separately because prompt is not catalog type
			if (AbstractWorkspaceReactor.PROMPT_RESOURCE_TYPE.equalsIgnoreCase(rType)) {
				Map<String, String> promptMap = new HashMap<>();
				promptMap.put("id", resourceId);
				promptMap.put("type", rType);
				if (SystemEngineRegistry.isPromptDbLoaded()) {
					Map<String, Object> promptDetail = PromptUtils.getPrompt(resourceId, user);
					String promptTitle = promptDetail != null && !promptDetail.isEmpty()
							? (String) promptDetail.get("title")
							: null;
					promptMap.put("name", promptTitle);
				}
				prompts.add(promptMap);
			} else if (AbstractWorkspaceReactor.SKILL_RESOURCE_TYPE.equalsIgnoreCase(rType)) {
				SkillProjects.SkillInfo info = SkillProjects.resolve(resourceId);
				Map<String, String> skillMap = new HashMap<>();
				skillMap.put("id", resourceId);
				skillMap.put("type", rType);
				skillMap.put("name", info.displayName);
				skillMap.put("slug", info.slug);
				if (info.description != null) {
					skillMap.put("description", info.description);
				}
				skills.add(skillMap);
			} else {
				CATALOG_TYPE resourceType = CATALOG_TYPE.valueOf(rType.toUpperCase());
				Map<String, String> mcpMap = new HashMap<>();
				mcpMap.put("id", resourceId);
				// "name" is the canonical catalog name (e.g. "platform" for every
				// platform__<id> project); "display_name" is what UIs should render
				// and falls back to the canonical name when none is set
				Map<String, Object> meta;
				if (resourceType == CATALOG_TYPE.PROJECT) {
					mcpMap.put("name", SecurityProjectUtils.getProjectAliasForId(resourceId));
					mcpMap.put("display_name", SecurityProjectUtils.getProjectDisplayNameForId(resourceId));
					meta = SecurityProjectUtils.getAggregateProjectMetadata(resourceId,
							Arrays.asList(Constants.DESCRIPTION), true);
				} else {
					mcpMap.put("name", SecurityEngineUtils.getEngineAliasForId(resourceId));
					mcpMap.put("display_name", SecurityEngineUtils.getEngineDisplayNameForId(resourceId));
					meta = SecurityEngineUtils.getAggregateEngineMetadata(resourceId,
							Arrays.asList(Constants.DESCRIPTION), true);
				}
				Object description = meta.get(Constants.DESCRIPTION);
				if (description instanceof String && !((String) description).isEmpty()) {
					mcpMap.put("description", (String) description);
				}
				mcpMap.put("type", rType);
				mcps.add(mcpMap);
			}
		}

		// Names are resolved per resource above, so ordering happens here rather
		// than in the resources query
		mcps.sort(byLowercasedName("display_name"));
		skills.sort(byLowercasedName("display_name"));

		current.put("mcp", mcps);
		current.put("prompts", prompts);
		current.put("skills", skills);
		current.put("permission", permission);
		current.put("number_collaborators", userCount);

		// Full per-agent config blob (hooks, budgets, subagents, model_id, etc.) that
		// the normalized fields above don't surface. Best-effort; omitted on absence so
		// callers can still rely on the normalized mcp/skills/system_prompt fields.
		try {
			JSONObject cfg = ModelInferenceLogsUtils.getWorkspaceConfigJson(workspaceId);
			if (cfg != null) {
				current.put("config_json", cfg.toMap());
			}
		} catch (Exception e) {
			classLogger.warn("Failed to load CONFIG_JSON for workspace '{}': {}", workspaceId, e.getMessage());
		}
		try {
			current.put("default_tools", PlatformAgentTools.getDefaultToolDefinitions());
		} catch (Exception e) {
			classLogger.warn("Failed to resolve default tools for workspace '{}': {}", workspaceId, e.getMessage());
			current.put("default_tools", new ArrayList<>());
		}

		// Server-computed capability list (not stored data, so kept out of config_json)
		// driving the FE's "add hook" dropdown for CONFIG_JSON.hooks[].
		current.put("known_hook_kinds", new ArrayList<>(AgentHookRegistry.knownKinds()));

		return new NounMetadata(current, PixelDataType.MAP);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Get an accessible agent workspace and its configuration")
				.key(INCLUDE_TWIN_FILE_ACCESS, key -> key.type(Boolean.class).description(
						"Include digital_twin_file_access for the caller. A persona's creator with edit access can manage "
								+ "its file copies in chat. Other callers receive read access."))
				.output(Map.class, "The workspace, its agent configuration, and any requested capabilities. A persona "
						+ "also has persona_archetype, its archetype id or null");
	}

	/**
	 * 
	 * @param workspaceName
	 * @return
	 */
	public String cleanWorkspaceName(String workspaceName) {
		if (workspaceName == null || workspaceName.isEmpty()) {
			return "Unnamed Workspace";
		}
		String cleaned = workspaceName.replaceAll("[^a-zA-Z0-9 _-]", "");
		// Remove leading non-letters
		cleaned = cleaned.replaceAll("^[^a-zA-Z]*", "");
		if (cleaned.isEmpty()) {
			return "Unnamed Workspace";
		}
		return cleaned;
	}

	/**
	 * Orders resource maps by the lowercased value of {@code nameKey}, falling back
	 * to the canonical "name" and then the id so the order is stable.
	 * 
	 * @param nameKey
	 * @return
	 */
	private static Comparator<Map<String, String>> byLowercasedName(String nameKey) {
		return Comparator.comparing((Map<String, String> m) -> {
			String n = m.get(nameKey);
			if (n == null || n.isEmpty()) {
				n = m.get("name");
			}
			return n == null ? "" : n.toLowerCase();
		}).thenComparing(m -> m.get("id") == null ? "" : m.get("id"));
	}

}
