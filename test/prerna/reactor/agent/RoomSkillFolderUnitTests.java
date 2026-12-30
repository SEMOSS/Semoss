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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.json.JSONObject;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.reactor.agent.config.AgentConfigLoader;
import prerna.reactor.agent.run.AgentRunService;
import prerna.reactor.agent.skill.Skill;
import prerna.reactor.agent.skill.SkillStager;
import prerna.reactor.agent.subagent.AgentSubAgentRegistry;
import prerna.util.AssetUtility;

/**
 * An agent chat's folder holds the skills attached to the chat as soon as they
 * change, without a run. Nothing is removed while a run or a subagent can be
 * reading it, nor from a folder that is not the chat's own.
 */
class RoomSkillFolderUnitTests {

	private static final String ROOM_ID = "room-1";
	private static final String SKILL_ID = "reports";
	private static final String SLUG = "quarterly-reports";
	private static final String AGENT_ID = "agent-1";
	private static final String AGENT_SKILL_ID = "decks";
	private static final String AGENT_SKILL_SLUG = "slide-decks";
	private static final Map<String, Object> WITH_THE_SKILL = Map.of("harnessType", "semoss", "skills",
			List.of(Map.of("skill_id", SKILL_ID, "name", "Reports")));
	private static final Map<String, Object> WITHOUT_SKILLS = Map.of("harnessType", "semoss", "skills", List.of());

	@TempDir
	Path roomFolder;

	@TempDir
	Path skillAssets;

	@TempDir
	Path agentSkillAssets;

	private final User person = mock(User.class);
	private final Insight insight = mock(Insight.class);
	private final AgentRunService runs = mock(AgentRunService.class);

	private MockedStatic<AgentRunService> services;
	private MockedStatic<SecurityProjectUtils> security;
	private MockedStatic<AssetUtility> assets;
	private MockedStatic<ClusterUtil> cluster;
	private MockedStatic<ModelInferenceLogsUtils> agents;

	@BeforeEach
	void aSkillThePersonCanViewAndAnAgentWithOneOfItsOwn() throws IOException {
		when(insight.getUser()).thenReturn(person);
		services = mockStatic(AgentRunService.class);
		services.when(AgentRunService::get).thenReturn(runs);
		security = mockStatic(SecurityProjectUtils.class);
		security.when(() -> SecurityProjectUtils.userCanViewProject(person, AGENT_ID)).thenReturn(true);
		assets = mockStatic(AssetUtility.class);
		addSkill(SKILL_ID, SLUG, skillAssets);
		addSkill(AGENT_SKILL_ID, AGENT_SKILL_SLUG, agentSkillAssets);
		cluster = mockStatic(ClusterUtil.class);
		agents = mockStatic(ModelInferenceLogsUtils.class);
		agents.when(() -> ModelInferenceLogsUtils.getWorkspaceConfigJson(AGENT_ID))
				.thenReturn(new JSONObject().put("skills", List.of(Map.of("skill_id", AGENT_SKILL_ID))));
	}

	@AfterEach
	void closeMocks() {
		agents.close();
		cluster.close();
		assets.close();
		security.close();
		services.close();
	}

	@Test
	void attachingASkillPutsItsFilesInTheChatsFolder() {
		RoomSkillFolder.sync(room(WITH_THE_SKILL), insight);

		assertTrue(Files.exists(stagedSkill()));
	}

	@Test
	void onlyTheSkillFilesArePushedToCloudStorage() {
		RoomSkillFolder.sync(room(WITH_THE_SKILL), insight);

		cluster.verify(() -> ClusterUtil.pushRoomSubfolderAsync(ROOM_ID, SkillStager.STAGED_SKILLS_DIR));
		cluster.verify(() -> ClusterUtil.pushRoomAsync(any()), never());
	}

	@Test
	void theAgentsOwnSkillsWaitForItsRunToStart() {
		Room room = room(withTheAgent(WITH_THE_SKILL));

		RoomSkillFolder.sync(room, insight);
		assertTrue(Files.exists(stagedSkill()));
		assertFalse(Files.exists(stagedAgentSkill()));

		startRun(room, AgentConfigLoader.loadSkills(room, AGENT_ID, person));
		assertTrue(Files.exists(stagedSkill()));
		assertTrue(Files.exists(stagedAgentSkill()));
	}

	@Test
	void aRemovedSkillThatTheAgentAlsoBringsKeepsItsFiles() {
		RoomSkillFolder.sync(room(WITH_THE_SKILL), insight);
		agents.when(() -> ModelInferenceLogsUtils.getWorkspaceConfigJson(AGENT_ID))
				.thenReturn(new JSONObject().put("skills", List.of(Map.of("skill_id", SKILL_ID))));

		RoomSkillFolder.sync(room(withTheAgent(WITHOUT_SKILLS)), insight);

		assertTrue(Files.exists(stagedSkill()));
	}

	@Test
	void theFilesGoIntoTheSubfolderTheAgentWorksIn() {
		agents.when(() -> ModelInferenceLogsUtils.getWorkspaceConfigJson(AGENT_ID))
				.thenReturn(new JSONObject().put("subdir", "work"));

		RoomSkillFolder.sync(room(withTheAgent(WITH_THE_SKILL)), insight);

		assertTrue(Files.exists(stagedIn(roomFolder.resolve("work"), SLUG)));
		assertFalse(Files.exists(stagedSkill()));
		cluster.verify(() -> ClusterUtil.pushRoomSubfolderAsync(ROOM_ID, "work/" + SkillStager.STAGED_SKILLS_DIR));
	}

	@Test
	void anAgentThePersonMayNotUseChangesNothing() {
		security.when(() -> SecurityProjectUtils.userCanViewProject(person, AGENT_ID)).thenReturn(false);

		RoomSkillFolder.sync(room(withTheAgent(WITH_THE_SKILL)), insight);

		assertFalse(Files.exists(stagedSkill()));
		agents.verifyNoInteractions();
	}

	@Test
	void removingASkillTakesItsFilesOutOfTheChatsFolder() {
		RoomSkillFolder.sync(room(WITH_THE_SKILL), insight);

		RoomSkillFolder.sync(room(WITHOUT_SKILLS), insight);

		assertFalse(Files.exists(stagedSkill()));
	}

	@Test
	void leavingAgentModeTakesTheFilesOutThoughTheSkillStaysAttached() {
		RoomSkillFolder.sync(room(WITH_THE_SKILL), insight);
		Map<String, Object> withoutAnAgent = new HashMap<>(WITH_THE_SKILL);
		withoutAnAgent.remove("harnessType");

		RoomSkillFolder.sync(room(withoutAnAgent), insight);

		assertFalse(Files.exists(stagedSkill()));
	}

	@Test
	void nothingChangesWhileARunWorksInTheChat() {
		RoomSkillFolder.sync(room(WITH_THE_SKILL), insight);
		when(runs.isRunWorking(ROOM_ID, insight)).thenReturn(true);

		RoomSkillFolder.sync(room(WITHOUT_SKILLS), insight);

		assertTrue(Files.exists(stagedSkill()));
	}

	@Test
	void aSkillStaysWhileASubagentWorksInTheChatsFolderAndTheNextRunRemovesIt() {
		RoomSkillFolder.sync(room(WITH_THE_SKILL), insight);
		Room room = room(WITHOUT_SKILLS);
		when(runs.isSubagentUsingFolderOf(ROOM_ID, insight)).thenReturn(true);

		RoomSkillFolder.sync(room, insight);
		startRun(room, List.of());
		assertTrue(Files.exists(stagedSkill()));

		when(runs.isSubagentUsingFolderOf(ROOM_ID, insight)).thenReturn(false);
		startRun(room, List.of());
		assertFalse(Files.exists(stagedSkill()));
	}

	@Test
	void aRunThatGoesOnAfterAPauseKeepsASkillRemovedDuringIt() {
		RoomSkillFolder.sync(room(WITH_THE_SKILL), insight);

		RoomSkillFolder.stageForRun(room(WITHOUT_SKILLS), AgentRunTarget.insight(roomFolder.toString()), List.of(),
				insight, true);

		assertTrue(Files.exists(stagedSkill()));
	}

	@Test
	void aRunInAProjectsFolderRemovesNothingFromIt() {
		RoomSkillFolder.sync(room(WITH_THE_SKILL), insight);
		IProject project = mock(IProject.class);
		when(project.getProjectId()).thenReturn("project-1");

		RoomSkillFolder.stageForRun(room(WITHOUT_SKILLS), AgentRunTarget.project(project, roomFolder.toString(), null),
				List.of(), insight, false);

		assertTrue(Files.exists(stagedSkill()));
	}

	@Test
	void aSubagentsChatThatSharesAFolderChangesNoFiles() {
		Map<String, Object> options = new HashMap<>(WITH_THE_SKILL);
		options.put(AgentRunner.ROOM_OPTION_WORKING_DIR_SOURCE_ROOM, "parent-room");

		RoomSkillFolder.sync(room(options), insight);

		assertFalse(Files.exists(stagedSkill()));
		cluster.verifyNoInteractions();
	}

	@Test
	void aSubagentWithAFolderOfItsOwnKeepsItsSkillsThereLikeAnyChat() {
		Map<String, Object> options = new HashMap<>(WITH_THE_SKILL);
		options.put(AgentSubAgentRegistry.ROOM_OPTION_PARENT_ROOM_ID, "parent-room");

		RoomSkillFolder.sync(room(options), insight);

		assertTrue(Files.exists(stagedSkill()));
	}

	@Test
	void aFailureNeverReachesTheSaveThatChangedTheSkills() {
		when(runs.isRunWorking(ROOM_ID, insight)).thenThrow(new IllegalStateException("No database"));

		assertDoesNotThrow(() -> RoomSkillFolder.sync(room(WITH_THE_SKILL), insight));
	}

	@Test
	void onlyAnAgentChatKeepsItsSkillsInItsFolder() {
		Map<String, Object> withoutAnAgent = new HashMap<>(WITH_THE_SKILL);
		withoutAnAgent.remove("harnessType");

		assertEquals(Set.of(SKILL_ID), RoomSkillFolder.attachedSkillIds(room(WITH_THE_SKILL)));
		assertEquals(Set.of(), RoomSkillFolder.attachedSkillIds(room(WITHOUT_SKILLS)));
		assertEquals(Set.of(), RoomSkillFolder.attachedSkillIds(room(withoutAnAgent)));
	}

	/**
	 * Adds a skill the person can view, kept in this folder.
	 */
	private void addSkill(String skillId, String slug, Path assetsFolder) throws IOException {
		Path skillFolder = Files.createDirectories(assetsFolder.resolve(Skill.SKILL_ASSET_SUBFOLDER));
		Files.writeString(skillFolder.resolve(Skill.SKILL_FILE), "---\nname: " + slug + "\n---\nBody");
		security.when(() -> SecurityProjectUtils.userCanViewProject(person, skillId)).thenReturn(true);
		security.when(() -> SecurityProjectUtils.getProjectTypeForId(skillId))
				.thenReturn(IProject.PROJECT_TYPE.SKILL.name());
		assets.when(() -> AssetUtility.getProjectAssetsFolder(skillId)).thenReturn(assetsFolder.toString());
	}

	/**
	 * These options, in a chat with the agent.
	 */
	private static Map<String, Object> withTheAgent(Map<String, Object> options) {
		Map<String, Object> withAgent = new HashMap<>(options);
		withAgent.put("workspace", Map.of("workspace_id", AGENT_ID));
		return withAgent;
	}

	/**
	 * What a run that starts in the chat's folder does with these skills.
	 */
	private void startRun(Room room, List<Map<String, String>> skills) {
		assertEquals(List.of(), RoomSkillFolder.stageForRun(room, AgentRunTarget.insight(roomFolder.toString()), skills,
				insight, false));
	}

	/**
	 * The chat with these options, working in the test's folder.
	 */
	private Room room(Map<String, Object> options) {
		Room room = spy(new Room());
		doReturn(ROOM_ID).when(room).getId();
		doReturn(roomFolder.toString()).when(room).getRoomFolderPath();
		room.setInsight(insight);
		room.setOptionsMap(new HashMap<>(options));
		return room;
	}

	private Path stagedSkill() {
		return stagedIn(roomFolder, SLUG);
	}

	private Path stagedAgentSkill() {
		return stagedIn(roomFolder, AGENT_SKILL_SLUG);
	}

	private static Path stagedIn(Path workingDirectory, String slug) {
		return workingDirectory.resolve(SkillStager.STAGED_SKILLS_DIR).resolve(slug).resolve(Skill.SKILL_FILE);
	}
}
