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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.auth.access.EngineGrantee;
import prerna.auth.utils.SecurityCachedAccessUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.pipeline.AgentRunOperation;
import prerna.project.api.IProject;

/**
 * Who may use an agent, and so have its runs use the permissions engines and
 * projects gave it: a person who can view the agent, or, for a sub-agent, one
 * who may use an agent above it that was given it. A sub-agent's room records
 * the agents it was started under ({@link #ROOM_OPTION_AGENT_CHAIN}), the first
 * agent first, when it is spawned; the check reads only that list and the
 * grants, so it never loads or changes another room. Only a project of type
 * WORKSPACE is an agent.
 */
public final class AgentUseAccess {

	/**
	 * The room option that lists the agents a sub-agent's room was started under,
	 * the first agent first and the agent that spawned it last
	 */
	public static final String ROOM_OPTION_AGENT_CHAIN = "subagent_agent_chain";
	/** How many agents a sub-agent's room records above it */
	private static final int MAX_CHAIN = 8;

	private AgentUseAccess() {
	}

	/**
	 * Whether a person may use an agent in a room: they can view it, or the room is
	 * a sub-agent's and, walking up the agents it was started under, each agent was
	 * given the one below it until one the person can view.
	 *
	 * @param user    the person
	 * @param room    the room the agent runs in, or null
	 * @param agentId the agent
	 * @return whether the person may use the agent
	 */
	public static boolean mayUseAgent(User user, Room room, String agentId) {
		if (user == null || agentId == null) {
			return false;
		}
		// The person can view the agent, so they can use it in any room
		if (SecurityProjectUtils.userCanViewProject(user, agentId)) {
			return true;
		}
		// The person cannot view the agent, so the only way left
		// is through the agents that led to it. agentChainOf
		// reads the ones the sub-agent's room was started under
		List<String> chain = agentChainOf(room);
		String used = agentId;
		// Walk up from the agent that spawned this one. With agents A, B and C, where A
		// spawned B and B spawned C, using C needs C to give B a permission; that is
		// enough when the person can view B, and otherwise B must give A one and the
		// person must be able to view A
		for (int i = chain.size() - 1; i >= 0; i--) {
			String using = chain.get(i);
			// getDelegatedPermission reads the permission the agent below gives the agent
			// above it. Without one the chain is broken here
			if (!isAgent(using) || SecurityCachedAccessUtils.getDelegatedPermission(EngineGrantee.ofProject(using),
					used, true) == null) {
				return false;
			}
			// The chain reached an agent the person can view
			if (SecurityProjectUtils.userCanViewProject(user, using)) {
				return true;
			}
			used = using;
		}
		// No agent of the chain is one the person can view
		return false;
	}

	/**
	 * The agents a sub-agent's room records above it, as it was spawned.
	 *
	 * @param room the room, or null
	 * @return the agents, the first agent first; empty for a room that is not a
	 *         sub-agent's, or whose list is longer than allowed or has a blank id
	 */
	public static List<String> agentChainOf(Room room) {
		Map<String, Object> options = room == null ? null : room.getOptionsMap();
		Object value = options == null ? null : options.get(ROOM_OPTION_AGENT_CHAIN);
		// Not a sub-agent's room, or a list longer than any the platform writes
		if (!(value instanceof List<?> ids) || ids.size() > MAX_CHAIN) {
			return List.of();
		}
		List<String> chain = new ArrayList<>();
		for (Object id : ids) {
			String text = id == null ? "" : String.valueOf(id).trim();
			// A blank id leaves a gap in the chain, so none of it is used
			if (text.isEmpty()) {
				return List.of();
			}
			chain.add(text);
		}
		return chain;
	}

	/**
	 * The agents a new sub-agent's room records: those its parent room records,
	 * then the agent whose run spawns it when the sub-agent is another agent. A
	 * sub-agent that runs the same agent, as an unnamed spawn does, records what
	 * its parent room records.
	 *
	 * @param parentRoom    the room of the run that spawns the sub-agent
	 * @param parentAgentId the agent whose run spawns it, or null when the run has
	 *                      no agent
	 * @param childAgentId  the agent the sub-agent runs, or null when it runs the
	 *                      parent's agent
	 * @return the agents, the first agent first; empty when there are none, or when
	 *         there would be more than allowed
	 */
	public static List<String> subAgentChain(Room parentRoom, String parentAgentId, String childAgentId) {
		List<String> chain = new ArrayList<>(agentChainOf(parentRoom));
		// The spawning agent joins the chain only
		// when the sub-agent is a different agent
		if (parentAgentId != null && !parentAgentId.isBlank() && childAgentId != null
				&& !childAgentId.trim().equals(parentAgentId.trim())) {
			chain.add(parentAgentId.trim());
		}
		// Past the longest chain allowed the room records none, so the sub-agent is
		// used only by people who can view it
		return chain.size() > MAX_CHAIN ? List.of() : chain;
	}

	/**
	 * Begins the use of the permissions an agent was given, on this thread, for an
	 * agent the person may use ({@link #mayUseAgent}). No agent, a project that is
	 * not an agent, or an agent the person may not use, gives nothing, so the work
	 * runs on the person's own access only.
	 *
	 * @param user    the person
	 * @param room    the room the agent runs in, or null
	 * @param agentId the agent, or null
	 * @return the agent run to close when the work ends, or null for none
	 */
	public static AgentRunOperation beginAgentRun(User user, Room room, String agentId) {
		// Only a real agent the person may use gives its
		// permissions to the run. Otherwise there is no run to
		// close and every call needs the person's own access
		if (agentId == null || agentId.isBlank() || user == null || !isAgent(agentId)
				|| !mayUseAgent(user, room, agentId)) {
			return null;
		}
		return AgentRunOperation.begin(agentId);
	}

	/**
	 * Whether a project is an agent: a project of type WORKSPACE.
	 *
	 * @param projectId the project
	 * @return whether it is an agent
	 */
	public static boolean isAgent(String projectId) {
		return projectId != null
				&& IProject.PROJECT_TYPE.WORKSPACE.name().equals(SecurityProjectUtils.getProjectTypeForId(projectId));
	}

}
