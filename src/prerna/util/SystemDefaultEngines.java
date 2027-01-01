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
package prerna.util;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

public class SystemDefaultEngines {

	// The system database lists come from the registry's field, not its static
	// getter: they are built once, and a static mock of the registry would build
	// them empty
	private static final List<String> IGNORE_DATABASE_OWL = Collections
			.unmodifiableList(new ArrayList<>(SystemEngineRegistry.SYSTEM_ENGINE_IDS));

	private static final List<String> DATABASE_GENERATED_OWL = Collections
			.unmodifiableList(new ArrayList<>(SystemEngineRegistry.SYSTEM_ENGINE_IDS));

	private static final List<String> DATABASE_IGNORE_LOCALMASTER = Collections
			.unmodifiableList(new ArrayList<>(SystemEngineRegistry.SYSTEM_ENGINE_IDS));

	private static final List<String> DATABASE_IGNORE_SECURITY = Collections
			.unmodifiableList(new ArrayList<>(SystemEngineRegistry.SYSTEM_ENGINE_IDS));

	private static final List<String> SYSTEM_APPS = List.of(Constants.APP_REACT_TEMPLATE);

	private static final List<String> APP_BUILDER_SKILLS = List.of(Constants.SKILL_AGENT_RUN,
			Constants.SKILL_APP_BOOTSTRAP, Constants.SKILL_APP_DATA, Constants.SKILL_BUILD_AND_PUBLISH,
			Constants.SKILL_DATABASE, Constants.SKILL_EXPORTS, Constants.SKILL_FILE_UPLOADS,
			Constants.SKILL_FRONTEND_DESIGN, Constants.SKILL_FUNCTIONS, Constants.SKILL_MCP, Constants.SKILL_MODEL,
			Constants.SKILL_PAGINATION, Constants.SKILL_PERMISSIONS, Constants.SKILL_PYTHON, Constants.SKILL_ROOM,
			Constants.SKILL_STORAGE, Constants.SKILL_USER, Constants.SKILL_VECTOR);

	private static final List<String> SYSTEM_SKILLS = List.of(Constants.SKILL_A2UI, Constants.SKILL_AGENT_RUN,
			Constants.SKILL_APP_BOOTSTRAP,
			Constants.SKILL_APP_DATA, Constants.SKILL_BUILD_AND_PUBLISH, Constants.SKILL_COLLABORATION,
			Constants.SKILL_DATABASE, Constants.SKILL_DOCX, Constants.SKILL_EXPORTS, Constants.SKILL_FILE_UPLOADS,
			Constants.SKILL_FRONTEND_DESIGN, Constants.SKILL_FUNCTIONS, Constants.SKILL_MCP, Constants.SKILL_MODEL,
			Constants.SKILL_PAGINATION, Constants.SKILL_PERMISSIONS, Constants.SKILL_PPTX, Constants.SKILL_PYTHON,
			Constants.SKILL_ROOM, Constants.SKILL_STORAGE, Constants.SKILL_USER, Constants.SKILL_VECTOR,
			Constants.SKILL_WORKFLOW_AUTOMATION, Constants.SKILL_XLSX);

	private static final List<String> COLLABORATION_SKILLS = List.of(Constants.SKILL_A2UI,
			Constants.SKILL_COLLABORATION, Constants.SKILL_DOCX, Constants.SKILL_PPTX, Constants.SKILL_PYTHON,
			Constants.SKILL_XLSX);

	private static final List<String> COLLABORATION_MCPS = List.of(Constants.MCP_PIXABAY);

	/**
	 * Platform MCPs cataloged at boot by {@code ProjectWatcher.init()}. Every entry
	 * must have a matching {@code project/platform__<id>} folder.
	 */
	private static final List<String> SYSTEM_MCPS = List.of(Constants.MCP_APP_FILESYSTEM,
			Constants.MCP_BROWSER_AUTOMATION, Constants.MCP_DATABASE_MAKER, Constants.MCP_NODE_BUILDER,
			Constants.MCP_PIXABAY, Constants.MCP_REACTOR_HELP, Constants.MCP_ROOM_FILESYSTEM);

	/**
	 * Subset of {@link #SYSTEM_MCPS} seeded onto system agent workspaces. This is
	 * deliberately narrower than the cataloged list: UI-driven MCPs (whose tools
	 * open a sidebar app and wait on a user) are not useful to a headless agent, so
	 * they are cataloged and invokable without being attached to every system
	 * agent.
	 */
	private static final List<String> APP_BUILDER_MCPS = List.of(Constants.MCP_DATABASE_MAKER,
			Constants.MCP_NODE_BUILDER, Constants.MCP_REACTOR_HELP);

	private static final List<String> SYSTEM_AGENTS = List.of(Constants.AGENT_APP_BUILDER,
			Constants.AGENT_COLLABORATION, Constants.AGENT_DATABASE_EXPLORER, Constants.AGENT_NOTEBOOK_ANALYST,
			Constants.AGENT_OFFICE, Constants.AGENT_PPTX, Constants.AGENT_PPTX_REVIEWER,
			Constants.AGENT_WORKFLOW_AUTOMATION_BUILDER);

	public static List<String> getIgnoreDatabaseOwlList() {
		return IGNORE_DATABASE_OWL;
	}

	public static List<String> getDatabasesWithGeneratedOwl() {
		return DATABASE_GENERATED_OWL;
	}

	public static List<String> getDatabaseIgnoreLocalMaster() {
		return DATABASE_IGNORE_LOCALMASTER;
	}

	public static List<String> getDatabaseIgnoreSecurity() {
		return DATABASE_IGNORE_SECURITY;
	}

	public static List<String> getSystemApps() {
		return SYSTEM_APPS;
	}

	public static List<String> getSystemSkills() {
		return SYSTEM_SKILLS;
	}

	/** Skills available in every collaboration room, independently of its agent. */
	public static List<String> getCollaborationSkills() {
		return COLLABORATION_SKILLS;
	}

	/**
	 * Platform MCPs whose tools every collaboration room gets, independently of its
	 * agent.
	 */
	public static List<String> getCollaborationMCPs() {
		return COLLABORATION_MCPS;
	}

	/**
	 * Extra MCPs for the owner's private Digital Twin. Never seed these on the
	 * Collaboration Agent itself, since unattended routines also run that agent.
	 */
	public static List<String> getMainTwinMCPs() {
		return Utility.isWebSearchEnabled() ? List.of(Constants.MCP_WEB_SEARCH) : List.of();
	}

	/** Skip these projects even if a room or workspace saved them before the deployment disabled them. */
	public static List<String> getDisabledMCPs() {
		return Utility.isWebSearchEnabled() ? List.of() : List.of(Constants.MCP_WEB_SEARCH);
	}

	/**
	 * Platform MCPs to catalog at boot. Web search joins them only when RDF_Map
	 * sets {@code WEB_SEARCH_ENABLED}, since it needs a SearXNG service not every
	 * instance runs.
	 */
	public static List<String> getSystemMCPs() {
		if (!Utility.isWebSearchEnabled()) {
			return SYSTEM_MCPS;
		}
		List<String> mcps = new ArrayList<>(SYSTEM_MCPS);
		mcps.add(Constants.MCP_WEB_SEARCH);
		return Collections.unmodifiableList(mcps);
	}

	/**
	 * Returns the platform MCP projects seeded onto one system agent.
	 *
	 * @param agentId system agent identifier
	 * @return immutable MCP project identifiers for the agent
	 */
	public static List<String> getSystemAgentMCPs(String agentId) {
		if (Constants.AGENT_APP_BUILDER.equals(agentId)) {
			return APP_BUILDER_MCPS;
		}
		if (Constants.AGENT_DATABASE_EXPLORER.equals(agentId) || Constants.AGENT_NOTEBOOK_ANALYST.equals(agentId)) {
			return List.of(Constants.MCP_REACTOR_HELP);
		}
		if (Constants.AGENT_COLLABORATION.equals(agentId)) {
			return COLLABORATION_MCPS;
		}
		if (Constants.AGENT_PPTX.equals(agentId)) {
			return List.of(Constants.MCP_PIXABAY);
		}
		return List.of();
	}

	/**
	 * Returns the platform skills seeded onto one system agent.
	 *
	 * @param agentId system agent identifier
	 * @return immutable skill project identifiers for the agent
	 */
	public static List<String> getSystemAgentSkills(String agentId) {
		if (Constants.AGENT_APP_BUILDER.equals(agentId)) {
			return APP_BUILDER_SKILLS;
		}
		if (Constants.AGENT_DATABASE_EXPLORER.equals(agentId)) {
			return List.of(Constants.SKILL_DATABASE, Constants.SKILL_PYTHON, Constants.SKILL_PAGINATION,
					Constants.SKILL_EXPORTS);
		}
		if (Constants.AGENT_NOTEBOOK_ANALYST.equals(agentId)) {
			return List.of(Constants.SKILL_PYTHON, Constants.SKILL_DATABASE, Constants.SKILL_FILE_UPLOADS,
					Constants.SKILL_STORAGE, Constants.SKILL_EXPORTS);
		}
		if (Constants.AGENT_OFFICE.equals(agentId)) {
			return List.of(Constants.SKILL_DOCX, Constants.SKILL_PPTX, Constants.SKILL_XLSX);
		}
		if (Constants.AGENT_WORKFLOW_AUTOMATION_BUILDER.equals(agentId)) {
			return List.of(Constants.SKILL_WORKFLOW_AUTOMATION);
		}
		if (Constants.AGENT_COLLABORATION.equals(agentId)) {
			return COLLABORATION_SKILLS;
		}
		if (Constants.AGENT_PPTX.equals(agentId)) {
			return List.of(Constants.SKILL_PPTX);
		}
		return List.of();
	}

	public static List<String> getSystemAgents() {
		return SYSTEM_AGENTS;
	}

	/**
	 * Identifies projects seeded and managed by the instance. Use the registered
	 * IDs rather than editable tags, display names, or a missing creator field.
	 */
	public static boolean isSystemProject(String projectId) {
		return projectId != null && (SYSTEM_APPS.contains(projectId) || SYSTEM_SKILLS.contains(projectId)
				|| SYSTEM_MCPS.contains(projectId) || SYSTEM_AGENTS.contains(projectId));
	}

	/**
	 * Check if a string starts with any value within a collection
	 *
	 * @param strValue
	 * @param collection
	 * @return
	 */
	public static boolean valueStartsWith(String strValue, Collection<String> collection) {
		for (String c : collection) {
			if (strValue.startsWith(c)) {
				return true;
			}
		}
		return false;
	}
}
