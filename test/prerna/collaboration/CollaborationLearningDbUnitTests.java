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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.collaboration.BrainMemoryUtils.Memory;
import prerna.collaboration.CollaborationLearning.Change;
import prerna.collaboration.CollaborationLearning.Doc;
import prerna.collaboration.CollaborationLearning.Row;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.SystemEngineRegistry;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * What the assistant does with a proposed change, and what Undo and Apply do to it, against an in-memory H2
 * Collaboration schema. Skill files are a map here.
 */
class CollaborationLearningDbUnitTests {

	private final Map<String, String> skills = new LinkedHashMap<>();
	private final Map<String, String> names = new LinkedHashMap<>();
	private final List<String> used = new ArrayList<>();
	private final List<MockedStatic<?>> statics = new ArrayList<>();
	private boolean broken;
	private Connection connection;
	private User user;
	private String ownerId;
	private String ownerType;

	@BeforeEach
	void setUp() throws Exception {
		connection = DriverManager.getConnection("jdbc:h2:mem:collab_learning_" + UUID.randomUUID());
		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB);
		IRDBMSEngine engine = mock(IRDBMSEngine.class);
		when(engine.getConnection()).thenReturn(connection);
		when(engine.getQueryUtil()).thenReturn(queryUtil);
		when(engine.getPreparedStatement(anyString()))
				.thenAnswer(call -> connection.prepareStatement(call.getArgument(0)));
		MockedStatic<SystemEngineRegistry> registry = mockStatic(SystemEngineRegistry.class);
		statics.add(registry);
		registry.when(SystemEngineRegistry::getCollaborationDb).thenReturn(engine);
		try (Statement statement = connection.createStatement()) {
			for (Pair<String, List<Pair<String, String>>> table : new CollaborationOwlCreator(queryUtil).getDBSchema()) {
				List<String> columns = new ArrayList<>();
				for (Pair<String, String> column : table.getValue1()) {
					String name = column.getValue0();
					columns.add((queryUtil.isSelectorKeyword(name) ? queryUtil.getEscapeKeyword(name) : name) + " "
							+ column.getValue1());
				}
				statement.execute("CREATE TABLE " + table.getValue0() + " (" + String.join(", ", columns) + ")");
			}
		}
		AccessToken token = new AccessToken();
		token.setId("ownerid");
		token.setName("Owner");
		token.setProvider(AuthProvider.NATIVE);
		user = new User();
		user.setAccessToken(token);
		Pair<String, String> owner = User.getPrimaryUserIdAndTypePair(user);
		ownerId = owner.getValue0();
		ownerType = owner.getValue1();
		fakeSkills();
	}

	private void fakeSkills() {
		MockedStatic<CollaborationSkills> shelf = mockStatic(CollaborationSkills.class);
		statics.add(shelf);
		shelf.when(() -> CollaborationSkills.create(any(), anyString(), anyString(), anyString())).thenAnswer(call -> {
			if (broken) {
				throw new IllegalArgumentException("Failed to create skill");
			}
			String id = "skill-" + (skills.size() + 1);
			names.put(id, call.getArgument(1));
			skills.put(id, call.getArgument(3));
			return Map.of("id", id);
		});
		shelf.when(() -> CollaborationSkills.delete(any(), anyString()))
				.thenAnswer(call -> skills.remove(call.<String>getArgument(1)));
		shelf.when(() -> CollaborationSkills.isMine(any(), anyString()))
				.thenAnswer(call -> skills.containsKey(call.<String>getArgument(1)));
		shelf.when(() -> CollaborationSkills.keepMine(any(), any())).thenAnswer(
				call -> call.<Collection<?>>getArgument(1).stream().map(String::valueOf).filter(skills::containsKey).toList());
		shelf.when(() -> CollaborationSkills.mine(any())).thenAnswer(
				call -> skills.keySet().stream().map(id -> Map.<String, Object>of("id", id, "name", names.get(id))).toList());
		shelf.when(() -> CollaborationSkills.describe(anyString())).thenAnswer(call -> Map.of("id", call.getArgument(0),
				"name", names.get(call.<String>getArgument(0)), "description", "Use when asked."));
		MockedStatic<CollaborationSkillFiles> files = mockStatic(CollaborationSkillFiles.class);
		statics.add(files);
		files.when(() -> CollaborationSkillFiles.instructions(anyString()))
				.thenAnswer(call -> skills.get(call.<String>getArgument(0)));
		files.when(() -> CollaborationSkillFiles.saveInstructions(any(), anyString(), anyString(), anyString()))
				.thenAnswer(call -> skills.put(call.getArgument(1), call.getArgument(2)));
		MockedStatic<BrainProfileUtils> profile = mockStatic(BrainProfileUtils.class);
		statics.add(profile);
		profile.when(() -> BrainProfileUtils.assistantSkills(any())).thenAnswer(call -> new ArrayList<>(used));
		profile.when(() -> BrainProfileUtils.saveSettings(any(), anyMap())).thenAnswer(call -> {
			Object ids = call.<Map<String, Object>>getArgument(1).get("assistantSkills");
			// the real one refuses the whole list for one skill that is gone
			assertTrue(skills.keySet().containsAll((Collection<?>) ids));
			used.clear();
			((Collection<?>) ids).forEach(id -> used.add(String.valueOf(id)));
			return Map.of();
		});
		MockedStatic<CollaborationWikiUtils> wiki = mockStatic(CollaborationWikiUtils.class);
		statics.add(wiki);
		wiki.when(() -> CollaborationWikiUtils.exists(any())).thenReturn(false);
	}

	@AfterEach
	void tearDown() throws Exception {
		statics.forEach(MockedStatic::close);
		connection.close();
	}

	@Test
	void aLastingRuleMakesASkillAndTheNextOneIsAddedToIt() throws Exception {
		assertNotNull(decide(rule("Weekly status", "Put risks first.", true)));
		assertNotNull(decide(rule("weekly status", "Keep it to one page.", true)));

		assertEquals(1, skills.size());
		assertEquals(List.of("Put risks first.", "Keep it to one page."), lines("skill-1"));
		assertEquals(List.of("skill-1"), used);
		assertEquals(List.of("applied", "applied"), statuses());
	}

	@Test
	void aCorrectionIsOnlyNotedUntilAnotherChatRepeatsIt() throws Exception {
		assertNull(decide(rule("Incident summary", "Three sentences.", false)));
		assertTrue(skills.isEmpty());
		assertEquals(List.of("noted"), statuses());

		assertNotNull(decide(new Change(CollaborationLearning.SKILL, null, row("noted"), "Incident summary",
				"Use when asked.", "Three sentences at most.", null, false, "three sentences", "m2")));
		assertEquals(List.of("Three sentences at most."), lines("skill-1"));
	}

	@Test
	void aFailedWriteLeavesNothingBehind() throws Exception {
		broken = true;
		assertThrows(IllegalArgumentException.class, () -> decide(rule("Weekly status", "Put risks first.", true)));
		assertTrue(statuses().isEmpty());
	}

	@Test
	void aSkillTheOwnerDeletedDoesNotStopANewOne() throws Exception {
		used.add("deleted");
		assertNotNull(decide(rule("Weekly status", "Put risks first.", true)));
		assertEquals(List.of("skill-1"), used);
	}

	@Test
	void aSkillTheOwnerWroteIsOnlyChangedWhenTheyApplyIt() throws Exception {
		skills.put("own", "# Release notes\n\n- Group by team.\n");
		names.put("own", "Release notes");
		used.add("own");

		String id = decide(rule("Release notes", "Lead with fixes.", true));
		assertEquals(List.of("Group by team."), lines("own"));
		assertEquals(List.of("suggested"), statuses());

		CollaborationLearning.apply(user, id);
		assertEquals(List.of("Group by team.", "Lead with fixes."), lines("own"));
		assertThrows(IllegalArgumentException.class, () -> CollaborationLearning.apply(user, id));

		CollaborationLearning.undo(user, id);
		assertEquals(List.of("Group by team."), lines("own"));
		assertTrue(skills.containsKey("own"));
	}

	@Test
	void undoTakesBackOneLineAndTheSkillWithItsLast() throws Exception {
		String first = decide(rule("Weekly status", "Put risks first.", true));
		String second = decide(rule("Weekly status", "Keep it to one page.", true));

		CollaborationLearning.undo(user, first);
		assertEquals(List.of("Keep it to one page."), lines("skill-1"));
		assertThrows(IllegalArgumentException.class, () -> CollaborationLearning.undo(user, first));

		CollaborationLearning.undo(user, second);
		assertTrue(skills.isEmpty());
		assertTrue(used.isEmpty());
	}

	@Test
	void undoOfACorrectionBringsTheOldLineBackNewestFirst() throws Exception {
		String first = decide(rule("Weekly status", "Put risks first.", true));
		String second = decide(new Change(CollaborationLearning.SKILL, skill("skill-1"), null, "Weekly status",
				"Use when asked.", "Put wins first.", "Put risks first.", true, "wins first", "m2"));
		assertEquals(List.of("Put wins first."), lines("skill-1"));

		assertThrows(IllegalArgumentException.class, () -> CollaborationLearning.undo(user, first));
		CollaborationLearning.undo(user, second);
		assertEquals(List.of("Put risks first."), lines("skill-1"));
	}

	@Test
	void aWishAboutAllWorkIsPinnedOnceAndUndone() throws Exception {
		Change dates = new Change(CollaborationLearning.GENERAL, null, null, "", "", "Write dates day first, like 14 Mar 2027.",
				null, true, "day first", "m1");
		String id = decide(dates);
		assertNotNull(id);
		List<Memory> memories = BrainMemoryUtils.load(ownerId, ownerType, Set.of(BrainMemoryUtils.ACTIVE));
		assertEquals(1, memories.size());
		assertTrue(memories.get(0).pinned());
		assertFalse(memories.get(0).confirmed());
		assertNull(decide(dates));

		CollaborationLearning.undo(user, id);
		assertTrue(BrainMemoryUtils.load(ownerId, ownerType, Set.of(BrainMemoryUtils.ACTIVE)).isEmpty());
		assertNull(decide(dates));
		assertTrue(BrainMemoryUtils.load(ownerId, ownerType, Set.of(BrainMemoryUtils.ACTIVE)).isEmpty());
	}

	@Test
	void theOwnerSeesChangesButNotWhatWasOnlyNoted() throws Exception {
		decide(rule("Weekly status", "Put risks first.", true));
		decide(rule("Incident summary", "Three sentences.", false));

		Map<String, Object> learned = CollaborationLearning.list(user, null, 50, 0);
		assertEquals(1, learned.get("total"));
		assertEquals(0, CollaborationLearning.list(user, "another-room", 50, 0).get("total"));
		assertFalse(((List<?>) learned.get("items")).isEmpty());
	}

	// ---- helpers ----

	@Test
	void aFailedReviewIsTriedAgainLaterFromAnyChat() throws Exception {
		CollaborationLearning.saveScan(ownerId, ownerType, "room-1", null, "failed", "over the limit");
		assertTrue(leftBehind().isEmpty());
		assertFalse(CollaborationLearning.take(ownerId, ownerType, "room-1"));

		anHourLater();
		assertEquals(List.of("room-1"), leftBehind());
		assertTrue(CollaborationLearning.take(ownerId, ownerType, "room-1"));
		assertFalse(CollaborationLearning.take(ownerId, ownerType, "room-1"));

		CollaborationLearning.saveScan(ownerId, ownerType, "room-1", "m1", "done", null);
		anHourLater();
		assertTrue(leftBehind().isEmpty());
	}

	@Test
	void aChatThatKeepsFailingIsGivenUpUntilTheOwnerReturnsToIt() throws Exception {
		for (int i = 0; i < 20; i++) {
			CollaborationLearning.saveScan(ownerId, ownerType, "room-1", null, "failed", "unreadable");
		}
		anHourLater();
		assertTrue(leftBehind().isEmpty());

		CollaborationLearning.saveScan(ownerId, ownerType, "room-1", null, "waiting", null);
		CollaborationLearning.saveScan(ownerId, ownerType, "room-1", null, "failed", "unreadable");
		anHourLater();
		assertEquals(List.of("room-1"), leftBehind());
	}

	private List<String> leftBehind() {
		return CollaborationLearning.leftBehind(ownerId, ownerType, "room-now", 600);
	}

	private void anHourLater() throws Exception {
		try (Statement statement = connection.createStatement()) {
			statement.execute("UPDATE COLLAB_LEARNING_SCAN SET SCANNED_AT = DATEADD('HOUR', -1, SCANNED_AT)");
		}
	}

	private String decide(Change change) {
		return CollaborationLearning.decide(user, ownerId, ownerType, "room-1", change, List.of(change));
	}

	private Change rule(String name, String line, boolean lasting) {
		return new Change(CollaborationLearning.SKILL, null, null, name, "Use when asked.", line, null, lasting, line, "m1");
	}

	private static Row row(String status) {
		return new Row("earlier", "room-0", "m0", CollaborationLearning.SKILL, "create", status, null, "Incident summary",
				"Use when asked.", "Three sentences.", null, "three sentences", CollaborationDbUtils.now());
	}

	private Doc skill(String id) {
		return new Doc(CollaborationLearning.SKILL, id, names.get(id), "Use when asked.", skills.get(id));
	}

	private List<String> lines(String id) {
		return LearnedLines.items(skills.get(id));
	}

	private List<String> statuses() throws Exception {
		List<String> found = new ArrayList<>();
		try (PreparedStatement statement = connection
				.prepareStatement("SELECT STATUS FROM COLLAB_LEARNING ORDER BY CREATED_AT"); ResultSet rs = statement.executeQuery()) {
			while (rs.next()) {
				found.add(rs.getString(1));
			}
		}
		return found;
	}
}
