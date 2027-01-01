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

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.Lock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.common.util.concurrent.Striped;

import prerna.auth.User;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.impl.model.Room;
import prerna.om.Insight;
import prerna.reactor.agent.config.AgentConfigLoader;
import prerna.reactor.agent.run.AgentRunService;
import prerna.reactor.agent.skill.SkillStager;
import prerna.util.ValueUtils;

/**
 * Keeps the skill files in an agent chat's own folder the same as the skills
 * attached to the chat. {@link #sync} does it when the attached skills change,
 * so the chat's files show them before the next message, and
 * {@link #stageForRun} does it as each run starts, which also brings in the
 * agent's own skills and edits made to a skill since.
 */
public final class RoomSkillFolder {

	private static final Logger classLogger = LogManager.getLogger(RoomSkillFolder.class);

	/**
	 * Room option naming the harness an agent chat runs with. Other chats have
	 * none.
	 */
	private static final String ROOM_OPTION_HARNESS_TYPE = "harnessType";
	/**
	 * One lock per chat, by its id, that {@link #sync} works under. It copies files
	 * and can load a skill's project from cloud storage, too long to hold a lock
	 * that other saves of the chat wait for.
	 */
	private static final Striped<Lock> SYNC_LOCKS = Striped.lock(64);

	/** Not created: every method is static. */
	private RoomSkillFolder() {
	}

	/**
	 * The skills a chat's options put in its folder: the ones attached to an agent
	 * chat. A chat without an agent reads its skills from their projects, so its
	 * folder holds none.
	 *
	 * @param room the chat
	 * @return the ids of the skills, empty when the folder holds none
	 */
	public static Set<String> attachedSkillIds(Room room) {
		return isAgentChat(room) ? AgentConfigLoader.attachedSkillIds(room) : Set.of();
	}

	/**
	 * Copies the skills attached to a chat into its folder, and removes the copies
	 * of the ones it no longer has attached. The agent's own skills are copied when
	 * its run starts, since another agent can be picked until then. A failure is
	 * only logged, since the next run does the same as it starts.
	 *
	 * @param room    the chat, holding its latest options
	 * @param insight the insight of the person changing the chat
	 */
	public static void sync(Room room, Insight insight) {
		// A subagent's chat never changes another chat's folder
		if (worksInAnotherRoomsFolder(room)) {
			return;
		}
		// The chat's options are read under the lock, so after two saves at once the
		// folder holds the skills of the later one
		Lock syncLock = SYNC_LOCKS.get(room.getId());
		syncLock.lock();
		try {
			// A working run may be reading these files, so they wait for the next one
			if (AgentRunService.get().isRunWorking(room.getId(), insight)) {
				return;
			}
			User user = insight.getUser();
			// No run starts here with an agent the person may not use, so nothing of that
			// agent is read
			String agentId = AgentRunner.agentIdOf(room);
			if (agentId != null && !AgentUseAccess.mayUseAgent(user, room, agentId)) {
				return;
			}
			// The same folder a run works in, which an agent can set to a subfolder
			AgentRunTarget target = AgentRunner.resolveWorkingTarget(room, insight, new HashMap<>(), agentId);
			List<Map<String, String>> skills = isAgentChat(room) ? AgentConfigLoader.loadSkills(room, agentId, user)
					: List.of();
			// Worked out against the agent's own skills too, so one it also brings stays
			removeDetached(room, target, skills, insight);
			SkillStager.stage(target.getWorkingDirectory(), attachedByRoom(skills), user);
			ClusterUtil.pushRoomSubfolderAsync(room.getId(),
					Path.of(target.getWorkingSubdir(), SkillStager.STAGED_SKILLS_DIR).normalize().toString());
		} catch (Exception e) {
			classLogger.warn("RoomSkillFolder: could not match the skills in the folder of room='{}': {}", room.getId(),
					e.getMessage(), e);
		} finally {
			syncLock.unlock();
		}
	}

	/**
	 * Copies the skills of a run into the folder it works in, as the run starts. In
	 * the chat's own folder, the copies of skills the chat no longer has attached
	 * go first. A run that goes on after a pause may have read those already, so it
	 * removes none.
	 *
	 * @param room    the run's chat
	 * @param target  where the run works
	 * @param skills  the skills the run loads, the agent's own first
	 * @param insight the insight of the person the run is for
	 * @param resumed whether the run goes on after a pause
	 * @return the skills left out, with why
	 */
	static List<SkillStager.SkillNotLoaded> stageForRun(Room room, AgentRunTarget target,
			List<Map<String, String>> skills, Insight insight, boolean resumed) {
		if (!resumed && isOwnFolder(room, target)) {
			removeDetached(room, target, skills, insight);
		}
		return SkillStager.stage(target.getWorkingDirectory(), skills, insight.getUser());
	}

	/**
	 * Whether a run works in the chat's own folder, where a skill taken off the
	 * chat can be removed. A subagent can work in the folder of the chat that
	 * started it, and a project's folder can serve other chats, so nothing is
	 * removed from those.
	 *
	 * @param room   the chat
	 * @param target where the run works
	 * @return whether the folder is this chat's
	 */
	static boolean isOwnFolder(Room room, AgentRunTarget target) {
		return target.isInsight() && !worksInAnotherRoomsFolder(room);
	}

	/**
	 * Removes the copies of skills the chat no longer has attached. They stay while
	 * a subagent works in the chat's folder, since it can be using them, and when
	 * that cannot be checked; a later run removes them.
	 *
	 * @param room    the chat
	 * @param target  the chat's own folder
	 * @param skills  the skills a run in the chat loads, whose copies stay
	 * @param insight the insight of the person the change or the run is for
	 */
	private static void removeDetached(Room room, AgentRunTarget target, List<Map<String, String>> skills,
			Insight insight) {
		try {
			if (AgentRunService.get().isSubagentUsingFolderOf(room.getId(), insight)) {
				return;
			}
			SkillStager.unstageDetachedFromRoom(target.getWorkingDirectory(), skills);
		} catch (RuntimeException e) {
			classLogger.warn("RoomSkillFolder: kept the detached skills in the folder of room='{}': {}", room.getId(),
					e.getMessage(), e);
		}
	}

	/**
	 * The skills only the chat attaches, without the ones its agent brings.
	 *
	 * @param skills the skills a run in the chat loads
	 * @return the ones marked as the chat's
	 */
	private static List<Map<String, String>> attachedByRoom(List<Map<String, String>> skills) {
		return skills.stream().filter(skill -> SkillStager.ATTACHED_BY_ROOM.equals(skill.get(SkillStager.ATTACHED_BY)))
				.toList();
	}

	/**
	 * Whether the chat is a subagent's that works in another chat's folder. The
	 * spawn records that chat in an option only the server can change.
	 *
	 * @param room the chat
	 * @return whether its folder belongs to another chat
	 */
	private static boolean worksInAnotherRoomsFolder(Room room) {
		return ValueUtils.trimToNull(room.getOptionsMap().get(AgentRunner.ROOM_OPTION_WORKING_DIR_SOURCE_ROOM)) != null;
	}

	/**
	 * Whether an agent answers in the chat.
	 *
	 * @param room the chat
	 * @return whether its options name a harness
	 */
	private static boolean isAgentChat(Room room) {
		return ValueUtils.trimToNull(room.getOptionsMap().get(ROOM_OPTION_HARNESS_TYPE)) != null;
	}
}
