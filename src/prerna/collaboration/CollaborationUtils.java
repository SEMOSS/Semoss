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
package prerna.collaboration;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONObject;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.message.AbstractMessage;
import prerna.engine.impl.model.message.AgentRunMessageContext;
import prerna.playground.PlaygroundUtils;
import prerna.reactor.agent.subagent.AgentSubAgentRegistry;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Collaboration rooms are playground-style rooms under their own system project
 * id.
 */
public final class CollaborationUtils {

	private static final Logger classLogger = LogManager.getLogger(CollaborationUtils.class);

	public static final String COLLABORATION_PROJECT_ID = "SYSTEM__COLLABORATION";
	public static final String MODE_COLLABORATION = "collaboration";
	// Set on an assignee's room; links it to the request it answers.
	public static final String ROOM_OPTION_DELEGATION_ACTION_ID = "delegation_action_id";
	// Set on the room a scheduled routine's
	// agent step runs in; nobody is watching it.
	public static final String ROOM_OPTION_ROUTINE = "collaboration_routine";
	// Where that routine's answer goes (email, teams, none); its prompt says so.
	public static final String ROOM_OPTION_ROUTINE_DELIVERY = "collaboration_routine_delivery";
	// Set on that room once its owner follows
	// up there; it is their chat from then on.
	public static final String ROOM_OPTION_ROUTINE_HANDED_OVER = "collaboration_routine_handed_over";
	// Set on the chat opened from a routine's result; the id of that routine.
	public static final String ROOM_OPTION_ROUTINE_CHAT = "collaboration_routine_chat";
	// Set on the room of the one-time run that writes the owner's starter notes.
	public static final String ROOM_OPTION_NOTES_SETUP = "collaboration_notes_setup";
	// Only the server sets these; client option writes cannot add, change, or drop
	// them.
	public static final List<String> SERVER_OWNED_ROOM_OPTIONS = List.of(ROOM_OPTION_DELEGATION_ACTION_ID,
			ROOM_OPTION_ROUTINE, ROOM_OPTION_ROUTINE_DELIVERY, ROOM_OPTION_ROUTINE_HANDED_OVER,
			ROOM_OPTION_ROUTINE_CHAT, ROOM_OPTION_NOTES_SETUP);
	// Set by Work on a thread's assistant room (threadId, contextRevision,
	// modelId) until rooms opened from a thread switched to ROOM_OPTION_SOURCE.
	public static final String ROOM_OPTION_WORK_THREAD = "workThread";
	// Set on a room opened from a thread (threadId, title, channel, file,
	// messages).
	public static final String ROOM_OPTION_SOURCE = "source";

	private CollaborationUtils() {
	}

	/**
	 * Whether Brain pre-ingestion, Topics, and background auto-built Work are
	 * enabled. Off unless COLLAB_BRAIN is "true" in RDF_Map.prop.
	 */
	public static boolean brainEnabled() {
		String set = Utility.getDIHelperProperty(Constants.COLLAB_BRAIN);
		return set != null && "true".equalsIgnoreCase(set.trim());
	}

	/**
	 * System project id for a playground room mode; null or blank is a normal
	 * playground room.
	 */
	public static String projectIdForMode(String mode) {
		if (mode == null || mode.isBlank()) {
			return PlaygroundUtils.PLAYGROUND_PROJECT_ID;
		}
		if (!MODE_COLLABORATION.equals(mode.trim().toLowerCase())) {
			throw new IllegalArgumentException("Unknown room mode '" + mode + "'. Supported: " + MODE_COLLABORATION);
		}
		return COLLABORATION_PROJECT_ID;
	}

	// a routine's run room sits outside the
	// project, so it stays out of the chat list
	public static boolean isCollaborationRoom(Room room) {
		return room != null && (COLLABORATION_PROJECT_ID.equals(room.getProjectId()) || isRoutineRoom(room));
	}

	/**
	 * A room a routine's agent step ran in; it stays a Collaboration room after the
	 * run.
	 */
	public static boolean isRoutineRoom(Room room) {
		if (room == null) {
			return false;
		}
		Map<String, Object> options = room.getOptionsMap();
		return options != null && Boolean.TRUE.equals(options.get(ROOM_OPTION_ROUTINE));
	}

	/**
	 * A routine's run room nobody is watching: it gets the collaboration read
	 * tools, and its ask tools are refused rather than paused, since nobody is
	 * there to approve them. Its owner following up there ends that.
	 */
	public static boolean isUnattendedRoom(Room room) {
		return isRoutineRoom(room) && !Boolean.TRUE.equals(room.getOptionsMap().get(ROOM_OPTION_ROUTINE_HANDED_OVER));
	}

	/**
	 * Hands a routine's run room to its owner when a run other than the routine's
	 * own starts there: the owner is following up, so that run and every later one
	 * runs as their chat. The routine's run keeps its id when it resumes, and its
	 * first message carries that id, so it stays unattended.
	 *
	 * @param runId the run starting in the room
	 */
	public static void handOverRoutineRoom(Room room, String runId) {
		if (runId == null || !isUnattendedRoom(room)) {
			return;
		}
		for (AbstractMessage message : room.getMessages()) {
			AgentRunMessageContext run = message.getAgentRun();
			if (run == null || run.getRunId() == null) {
				continue;
			}
			if (!run.getRunId().equals(runId)) {
				Map<String, Object> options = new LinkedHashMap<>(room.getOptionsMap());
				options.put(ROOM_OPTION_ROUTINE_HANDED_OVER, true);
				// a failed write only costs the next run the same check
				ModelInferenceLogsUtils.setRoomOptions(room.getId(), room.getUserIdAndType(), options);
				room.setOptionsMap(options);
			}
			return;
		}
	}

	// a routine room's delivery; email when it was not set
	public static String routineDelivery(Room room) {
		Map<String, Object> options = room == null ? null : room.getOptionsMap();
		Object delivery = options == null ? null : options.get(ROOM_OPTION_ROUTINE_DELIVERY);
		return delivery instanceof String value && !value.isBlank() ? value : "email";
	}

	/**
	 * The owner's own assistant chat: a collaboration room started from the home
	 * page or opened from a thread, or a routine's run room they followed up in. An
	 * assignee's delegation room and an unattended routine room are not one.
	 */
	public static boolean isAssistantRoom(Room room) {
		if (!isCollaborationRoom(room) || isUnattendedRoom(room)) {
			return false;
		}
		Map<String, Object> options = room.getOptionsMap();
		Object delegation = options == null ? null : options.get(ROOM_OPTION_DELEGATION_ACTION_ID);
		return delegation == null || String.valueOf(delegation).isBlank();
	}

	/**
	 * A chat without an explicit workspace runs the Collaboration Agent. A
	 * subagent can inherit both the agent and the room options, even when
	 * resumed after a restart, so check its parent marker as well.
	 */
	public static boolean isMainTwinChat(Room room, String workspaceId) {
		return (workspaceId == null || workspaceId.isBlank() || Constants.AGENT_COLLABORATION.equals(workspaceId))
				&& CollaborationRunMode.isChat(room)
				&& room.getOptionsMap().get(AgentSubAgentRegistry.ROOM_OPTION_PARENT_ROOM_ID) == null;
	}

	/**
	 * App MCPs inherited by this user's private twin. Resolve access and names from
	 * the catalog on each read, so the shared theme cache never holds a user's grants.
	 */
	public static List<Map<String, String>> mainTwinMcpApps(User user) {
		if (user == null) {
			return List.of();
		}
		List<String> ids = CollaborationBrand.digitalTwinMcpAppIds();
		// An empty project filter would return the whole catalog.
		if (ids.isEmpty()) {
			return List.of();
		}
		try {
			Map<String, Map<String, String>> apps = new HashMap<>();
			for (Map<String, Object> row : SecurityProjectUtils.getUserProjectList(user, List.of("CODE", "BLOCKS"),
					ids, false, Map.of("tag", List.of("MCP")), null, null, null, null)) {
				if (row.get("project_id") instanceof String id) {
					String name = StringUtils.firstNonBlank(CollaborationDbUtils.asString(row.get("project_display_name")),
							CollaborationDbUtils.asString(row.get("project_name")), id);
					apps.put(id, Map.of("id", id, "name", name, "type", "PROJECT"));
				}
			}
			return ids.stream().map(apps::get).filter(Objects::nonNull).toList();
		} catch (RuntimeException e) {
			classLogger.warn("Could not load the Digital Twin's default MCP apps", e);
			return List.of();
		}
	}

	/**
	 * The thread an assistant room was opened from (its source, or an older room's
	 * workThread option); null for a chat with no thread and any other room.
	 */
	public static String threadIdOf(Room room) {
		if (!isAssistantRoom(room)) {
			return null;
		}
		return threadIdOf(room.getOptionsMap());
	}

	/**
	 * Whether a Collaboration room's stored options make it one of the owner's own
	 * chats to search: not a delegation room (it quotes another person's request),
	 * not notes setup, not a subagent's room, and not opened from an email thread,
	 * which mail search already covers with its keep-out rules.
	 */
	public static boolean isSearchableChat(String optionsJson) {
		Map<String, Object> options = new HashMap<>();
		if (optionsJson != null && !optionsJson.isBlank()) {
			try {
				options = new JSONObject(optionsJson).toMap();
			} catch (RuntimeException e) {
				// unreadable options: treat it as a plain chat
			}
		}
		Object delegation = options.get(ROOM_OPTION_DELEGATION_ACTION_ID);
		if (delegation != null && !String.valueOf(delegation).isBlank()) {
			return false;
		}
		if (Boolean.TRUE.equals(options.get(ROOM_OPTION_NOTES_SETUP))
				|| options.get(AgentSubAgentRegistry.ROOM_OPTION_PARENT_ROOM_ID) != null) {
			return false;
		}
		return threadIdOf(options) == null;
	}

	// the same, from an assistant room's stored options
	static String threadIdOf(Map<String, Object> options) {
		if (options == null) {
			return null;
		}
		for (String key : List.of(ROOM_OPTION_SOURCE, ROOM_OPTION_WORK_THREAD)) {
			if (options.get(key) instanceof Map<?, ?> link) {
				Object threadId = link.get("threadId");
				if (threadId != null && !String.valueOf(threadId).isBlank()) {
					return String.valueOf(threadId);
				}
			}
		}
		return null;
	}

	/**
	 * The agent behind a chat's assistant, the Collaboration Agent, as {id, name,
	 * modelId}; null when the user cannot view it or it is not seeded or disabled.
	 */
	public static Map<String, Object> threadAgent(User user) {
		String id = Constants.AGENT_COLLABORATION;
		if (user == null || !SecurityProjectUtils.userCanViewProject(user, id)) {
			return null;
		}
		Map<String, Object> row = ModelInferenceLogsUtils.getWorkspaceEntry(id);
		if (row == null || Boolean.FALSE.equals(row.get("is_active"))) {
			return null;
		}
		JSONObject config = ModelInferenceLogsUtils.getWorkspaceConfigJson(id);
		Map<String, Object> agent = new LinkedHashMap<>();
		agent.put("id", id);
		agent.put("name", row.get("name") == null ? "Assistant" : String.valueOf(row.get("name")));
		agent.put("modelId", config == null ? null : config.optString("model_id", null));
		return agent;
	}

}
