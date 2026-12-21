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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.javatuples.Pair;

import prerna.auth.User;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.om.Insight;
import prerna.reactor.agent.AgentHarnessResult;
import prerna.reactor.agent.AgentRunContext;
import prerna.reactor.agent.IAgentRunHook;
import prerna.reactor.agent.run.AgentRunHandle;
import prerna.reactor.agent.run.AgentRunRequest;
import prerna.reactor.agent.run.AgentRunService;

/**
 * Starts once per owner as soon as setup begins: an unattended agent run, in a routine-style room, that reads the
 * owner's recent mail, Teams chats, calendar and files and writes their first notes, so the notes are ready by the
 * time the owner finishes setup.
 */
public final class CollaborationNotesSetupAgent {

	static final String PROMPT = """
			You are setting up the owner's personal notes for the first time, in the background. Nobody is watching \
			this run and tools that need approval are not available. Never send, post, or change anything outside \
			the owner's notes.

			Goal: a small, accurate set of starter notes about what the owner really works on, so later chats \
			start informed. Prefer fewer, better pages over many.

			1. Load collaboration/references/wiki/llm-wiki.md and follow it for page format, index.md and log.md.
			2. Look at the owner's recent work with the read tools: ListEvents for the last and next 14 days, \
			SearchMail for recent sent and received mail, ListChats for recent Teams chats, SearchFiles for \
			recently edited files. Use several narrow lookups instead of one broad one.
			3. Find the owner's real recurring workstreams, the key people and what they do for the owner, and \
			where the key files live. Include something only when at least two separate items support it.
			4. Write concepts/work-overview.md (the owner's role, active workstreams, key people, where things \
			live) and up to 5 pages for the most active workstreams. Name the source kind (mail, chat, calendar, \
			file) but never paste long message text. Skip anything sensitive: HR, health, legal, pay.
			5. Update index.md and log.md.
			6. End your final reply with one plain sentence naming the pages you wrote. If you found too little, \
			write only the overview and say so.
			""";

	private static final Set<String> STARTING = ConcurrentHashMap.newKeySet();

	private CollaborationNotesSetupAgent() {
	}

	/** Starts the run unless it already started, learning is off, notes already have pages, or no model is set. */
	public static Map<String, Object> start(Insight insight) {
		User user = insight == null ? null : insight.getUser();
		if (user == null) {
			return skipped("not signed in");
		}
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		if (!BrainProfileUtils.learnsMemory(owner.getValue0(), owner.getValue1())) {
			return skipped("learning is off");
		}
		String roomId = CollaborationDbUtils.deterministicId(owner.getValue0(), owner.getValue1(), "notes-setup");
		// one try per owner: a failed run is not retried behind their back
		if (ModelInferenceLogsUtils.doCheckRoomExistsForUser(roomId, owner)) {
			return skipped("already started");
		}
		// two starts at once (two tabs, a double effect) must not both launch a run
		if (!STARTING.add(roomId)) {
			return skipped("already starting");
		}
		try {
			return launch(user, insight, owner, roomId);
		} finally {
			STARTING.remove(roomId);
		}
	}

	private static Map<String, Object> launch(User user, Insight insight, Pair<String, String> owner, String roomId) {
		CollaborationWikiUtils.startNotes(user);
		Object active = CollaborationWikiUtils.listBundle(user).get("activePageCount");
		if (active instanceof Number n && n.longValue() > 0) {
			return skipped("notes already have pages");
		}
		String engine = BrainTopicModel.engine(user);
		if (engine == null) {
			return skipped("no text model configured");
		}
		Map<String, Object> options = new LinkedHashMap<>();
		options.put(CollaborationUtils.ROOM_OPTION_ROUTINE, true);
		options.put(CollaborationUtils.ROOM_OPTION_ROUTINE_DELIVERY, "none");
		options.put(CollaborationUtils.ROOM_OPTION_NOTES_SETUP, true);
		options.put("modelId", engine);
		// no project, so it stays out of the chat list like a routine's run room
		RoomUtils.createRoomIfNotExists(roomId, insight, null, "Set up my notes", null, options, null, null, null);
		AgentRunRequest request = new AgentRunRequest(roomId, PROMPT, engine, null, null,
				AgentRunContext.DEFAULT_MAX_TURNS, AgentRunContext.DEFAULT_MAX_REFLECTIONS, new LinkedHashMap<>(),
				new LinkedHashMap<>(), List.of(), List.of(), insight);
		AgentRunHandle handle = AgentRunService.get().run(request);
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("started", true);
		out.put("roomId", roomId);
		out.put("runId", handle.runId());
		return out;
	}

	/** Whether this is the setup agent's room. */
	public static boolean isSetupRoom(Room room) {
		return room != null && room.getOptionsMap() != null
				&& Boolean.TRUE.equals(room.getOptionsMap().get(CollaborationUtils.ROOM_OPTION_NOTES_SETUP));
	}

	/** Commits what the setup run wrote to the owner's notes, so it shows in their note history. */
	public static final class AfterRun implements IAgentRunHook {
		@Override
		public void afterRun(AgentRunContext ctx, AgentHarnessResult result) {
			User user = ctx.getInsight() == null ? null : ctx.getInsight().getUser();
			// also after a failed run, so what it wrote before failing is saved too
			if (user != null && ctx.getSpawnDepth() == AgentRunContext.ROOT_SPAWN_DEPTH) {
				CollaborationWikiUtils.snapshot(user, "wiki: starter notes from setup run in room " + ctx.getRoom().getId());
			}
		}
	}

	private static Map<String, Object> skipped(String reason) {
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("started", false);
		out.put("reason", reason);
		return out;
	}
}
