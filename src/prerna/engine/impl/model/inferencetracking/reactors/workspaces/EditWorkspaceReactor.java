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
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.SystemDefaultEngines;

public class EditWorkspaceReactor extends AbstractWorkspaceReactor {

	private static final Logger classLogger = LogManager.getLogger(EditWorkspaceReactor.class);

	/** Max length for the agent's scripted opening message. */
	private static final int MAX_GREETING_LENGTH = 2000;

	public EditWorkspaceReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.WORKSPACE_ID.getKey(), NAME, DESCRIPTION, SYSTEM_PROMPT,
				IS_ACTIVE, ReactorKeysEnum.MCP.getKey(), PROMPTS, SKILLS, MODEL_ID, MAX_TURNS, MAX_SUBAGENT_DEPTH,
				MAX_REFLECTIONS, MAX_SECONDS, MAX_SUBAGENTS_PER_RUN, MAX_SPAWNS_PER_TURN, SUBAGENTS, HOOKS,
				USE_DEFAULT_AGENT_TOOLS, DISABLED_DEFAULT_TOOLS, GREETING, GREETING_ENABLED };
		this.keyRequired = new int[] { 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	/**
	 * Presence-detects {@code reactorKey} (via {@link #getGenRowStruct(String)});
	 * if present, stages it into {@code updates} under {@code jsonKey}. A
	 * present-but-blank value stages a {@code null}, which
	 * {@link AbstractWorkspaceReactor#configJsonWithCoreFields} reads as "clear
	 * this field" (falls back to the run-time default/cap) rather than a validation
	 * failure - mirrors the blank-clears-{@code modelId} convention above.
	 *
	 * @throws IllegalArgumentException if a non-blank value isn't a parseable
	 *                                  integer &gt;= minValue
	 */
	private void stageIntUpdate(Map<String, Integer> updates, String reactorKey, String jsonKey, int minValue) {
		if (getGenRowStruct(reactorKey) == null) {
			return;
		}
		String raw = this.keyValue.get(reactorKey);
		if (raw == null || raw.trim().isEmpty()) {
			updates.put(jsonKey, null);
			return;
		}
		int parsed;
		try {
			parsed = Integer.parseInt(raw.trim());
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(reactorKey + " must be an integer");
		}
		if (parsed < minValue) {
			throw new IllegalArgumentException(reactorKey + " must be >= " + minValue);
		}
		updates.put(jsonKey, parsed);
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		User user = this.insight.getUser();

		String workspaceId = this.keyValue.get(ReactorKeysEnum.WORKSPACE_ID.getKey());
		String workspaceName = this.keyValue.get(NAME);
		String workspaceDescription = this.keyValue.get(DESCRIPTION);
		String workspaceSystemPrompt = this.keyValue.get(SYSTEM_PROMPT);

		if (SystemDefaultEngines.getSystemAgents().contains(workspaceId)) {
			throw new IllegalArgumentException(
					"Workspace " + workspaceId + " is a built-in system agent and cannot be edited");
		}

		Map<String, Object> current = ModelInferenceLogsUtils.getWorkspaceEntry(workspaceId);
		if (current == null) {
			throw new IllegalArgumentException("Workspace not found");
		}

		boolean currentlyActive = Boolean.TRUE.equals(current.get("is_active"));

		if (!SecurityProjectUtils.userCanEditProject(user, workspaceId)) {
			throw new IllegalArgumentException(
					"Workspace " + workspaceId + " does not exist or user does not have access to the workspace");
		}

		// Persona profile forms can echo the current state. Only WorkSetPersonaActive
		// may change it, since activation has to check the creator's limit.
		boolean persona = SecurityProjectUtils.isDigitalTwin(workspaceId);
		boolean isActive = persona && getGenRowStruct(IS_ACTIVE) == null ? currentlyActive
				: !"false".equalsIgnoreCase(this.keyValue.get(IS_ACTIVE));
		if (currentlyActive != isActive) {
			if (persona) {
				throw new IllegalArgumentException("Use WorkSetPersonaActive to activate or deactivate a persona");
			}
			if (!SecurityProjectUtils.userIsOwner(user, workspaceId)) {
				throw new IllegalArgumentException(
						"User must be an owner to set the workspace to " + (isActive ? "active" : "inactive"));
			}
		}

		Set<String> curDepList = SecurityCatalogDependencyUtils.getDependencies(workspaceId).stream()
				.map(map -> (String) map.get("catalog_id")).collect(Collectors.toSet());
		Set<String> curSkillList = ModelInferenceLogsUtils.getWorkspaceResources(workspaceId, SKILL_RESOURCE_TYPE, null)
				.stream().map(map -> map.get("resource_id")).collect(Collectors.toSet());

		Set<String> engines = new HashSet<>();
		Set<String> projectDependencies = new HashSet<>();
		List<Map<String, String>> workspaceResources = new ArrayList<>();
		Set<String> skillIds = new LinkedHashSet<>();
		Map<String, Integer> budgetUpdates = new HashMap<>();
		Map<String, Integer> spawnPolicyUpdates = new HashMap<>();
		boolean subagentsProvided = getGenRowStruct(SUBAGENTS) != null;
		List<Map<String, Object>> subagentUpdates = null;
		boolean hooksProvided = getGenRowStruct(HOOKS) != null;
		List<Map<String, Object>> hookUpdates = null;
		try {
			validateWorkspaceInputs(user, workspaceId, curDepList, curSkillList, engines, projectDependencies,
					workspaceResources, skillIds);
			stageIntUpdate(budgetUpdates, MAX_TURNS, "max_turns", 1);
			stageIntUpdate(budgetUpdates, MAX_REFLECTIONS, "max_reflections", 0);
			stageIntUpdate(budgetUpdates, MAX_SECONDS, "max_seconds", 0);
			stageIntUpdate(spawnPolicyUpdates, MAX_SUBAGENT_DEPTH, "max_subagent_depth", 0);
			stageIntUpdate(spawnPolicyUpdates, MAX_SUBAGENTS_PER_RUN, "max_subagents_per_run", 0);
			stageIntUpdate(spawnPolicyUpdates, MAX_SPAWNS_PER_TURN, "max_spawns_per_turn", 0);
			if (subagentsProvided) {
				subagentUpdates = validateAndNormalizeSubagents(user, workspaceId, getSubagentMapList());
			}
			if (hooksProvided) {
				hookUpdates = getHookMapList();
				validateHooks(hookUpdates);
			}
		} catch (IllegalArgumentException e) {
			return getError(e.getMessage());
		}

		// Default/fallback model engine for the agent. Presence-detected so omitting
		// the key leaves any existing CONFIG_JSON.model_id untouched; passing it blank
		// clears it (falling back to room MODEL_ID / options at run time).
		boolean modelIdProvided = getGenRowStruct(MODEL_ID) != null;
		String workspaceModelId = modelIdProvided ? this.keyValue.get(MODEL_ID) : null;
		boolean useDefaultToolsProvided = getGenRowStruct(USE_DEFAULT_AGENT_TOOLS) != null;
		Boolean useDefaultTools = null;
		if (useDefaultToolsProvided) {
			String raw = this.keyValue.get(USE_DEFAULT_AGENT_TOOLS);
			if (!"true".equalsIgnoreCase(raw) && !"false".equalsIgnoreCase(raw)) {
				return getError(USE_DEFAULT_AGENT_TOOLS + " must be true or false");
			}
			useDefaultTools = Boolean.valueOf(raw);
		}
		boolean disabledDefaultToolsProvided = getGenRowStruct(DISABLED_DEFAULT_TOOLS) != null;
		List<String> disabledDefaultTools = disabledDefaultToolsProvided
				? new ArrayList<>(new LinkedHashSet<>(getListString(DISABLED_DEFAULT_TOOLS)))
				: null;

		// Presence-detected: omitting the key leaves CONFIG_JSON.greeting
		// untouched, passing it blank clears it.
		boolean greetingProvided = getGenRowStruct(GREETING) != null;
		String greeting = greetingProvided ? this.keyValue.get(GREETING) : null;
		// Trimmed, to match what actually gets stored.
		if (greetingProvided && greeting != null && greeting.trim().length() > MAX_GREETING_LENGTH) {
			return getError(GREETING + " must be " + MAX_GREETING_LENGTH + " characters or fewer");
		}
		boolean greetingEnabledProvided = getGenRowStruct(GREETING_ENABLED) != null;
		Boolean greetingEnabled = null;
		if (greetingEnabledProvided) {
			String raw = this.keyValue.get(GREETING_ENABLED);
			if (!"true".equalsIgnoreCase(raw) && !"false".equalsIgnoreCase(raw)) {
				return getError(GREETING_ENABLED + " must be true or false");
			}
			greetingEnabled = Boolean.valueOf(raw);
		}

		// the workspace row, its resources and CONFIG_JSON (system prompt, MCP and
		// skill refs, plus the other fields of this edit, keeping any field the edit
		// does not name) are saved in one write
		try {
			ModelInferenceLogsUtils.updateWorkspaceEntry(workspaceId, workspaceName, workspaceDescription,
					workspaceSystemPrompt, persona ? null : isActive, workspaceResources,
					configJsonWithCoreFields(workspaceSystemPrompt, engines, projectDependencies, skillIds,
							modelIdProvided, workspaceModelId, budgetUpdates, spawnPolicyUpdates, subagentsProvided,
							subagentUpdates, hooksProvided, hookUpdates, useDefaultToolsProvided, useDefaultTools,
							disabledDefaultToolsProvided, disabledDefaultTools, greetingProvided, greeting,
							greetingEnabledProvided, greetingEnabled));
		} catch (Exception e) {
			classLogger.error("Failed to update workspace '{}' (ID: {}).", workspaceName, workspaceId, e);
			return getError("Error during workspace update: " + e.getMessage());
		}

		recordWorkspaceDependencies(user, workspaceId);
		UserAuditTrailUtils.recordWorkspaceLifecycle(user, AuditEventType.WORKSPACE_UPDATE, workspaceId, workspaceName,
				Map.of("isActive", isActive, "resourceCount", workspaceResources.size(), "dependencyCount",
						engines.size() + projectDependencies.size() + skillIds.size()));
		return new NounMetadata(true, PixelDataType.BOOLEAN);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Update a workspace's configuration and resources")
				.key(IS_ACTIVE, key -> key.type(Boolean.class).description(
						"Whether the workspace is active. To change a persona's state, use WorkSetPersonaActive."))
				.output(Boolean.class, "Whether the workspace was saved");
	}

}
