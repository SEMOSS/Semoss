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
import org.mockito.Mockito;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.collaboration.BrainMemoryUtils.Memory;
import prerna.collaboration.BrainMemoryUtils.Suggestion;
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
	private final Map<String, String> notes = new LinkedHashMap<>();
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
		wiki.when(() -> CollaborationWikiUtils.exists(any())).thenAnswer(call -> !notes.isEmpty());
		wiki.when(() -> CollaborationWikiUtils.notes(any())).thenAnswer(call -> notes.keySet().stream()
				.map(path -> Map.<String, Object>of("path", path, "title", "Acme programme")).toList());
		wiki.when(() -> CollaborationWikiUtils.readPage(any(), anyString())).thenAnswer(
				call -> Map.of("title", "Acme programme", "content", notes.get(call.<String>getArgument(1))));
		wiki.when(() -> CollaborationWikiUtils.createNote(any(), anyString(), anyString(), anyString())).thenAnswer(call -> {
			String path = "concepts/" + call.<String>getArgument(1).toLowerCase().replace(' ', '-') + ".md";
			notes.put(path, "# " + call.getArgument(1) + "\n\n## " + call.getArgument(2) + "\n\n- " + call.getArgument(3) + "\n");
			return path;
		});
		wiki.when(() -> CollaborationWikiUtils.writePage(any(), anyString(), anyString(), anyString()))
				.thenAnswer(call -> {
					notes.put(call.getArgument(1), call.getArgument(2));
					return Map.of();
				});
	}

	@AfterEach
	void tearDown() throws Exception {
		statics.forEach(MockedStatic::close);
		connection.close();
	}

	@Test
	void oneRuleStaysAMemoryAndTheSecondMovesBothToASkill() throws Exception {
		teach("room-1", "job", "Weekly status", "Put risks first.");
		assertTrue(skills.isEmpty());
		assertEquals(List.of("Put risks first."), inUse());

		teach("room-2", "job", "weekly status", "Keep it to one page.");
		assertEquals(List.of("Put risks first.", "Keep it to one page."), lines("skill-1"));
		assertEquals(List.of("skill-1"), used);
		assertTrue(inUse().isEmpty());

		// a third joins them, and each chat shows its own line
		teach("room-3", "job", "Weekly status", "Name an owner for each risk.");
		assertEquals(3, lines("skill-1").size());
		assertTrue(inUse().isEmpty());
		assertEquals("skill", learned("room-1").get(0).get("kind"));
		assertEquals(1, learned("room-3").size());
	}

	@Test
	void whatIsForAllWorkIsPinnedAndNeverMoves() throws Exception {
		teach("room-1", "everything", "", "Write dates day first, like 14 Mar 2027.");
		teach("room-1", "everything", "", "Sign emails as Rob.");
		assertEquals(2, memories().size());
		assertTrue(memories().stream().allMatch(Memory::pinned));
		assertTrue(memories().stream().noneMatch(Memory::confirmed));
		assertTrue(skills.isEmpty());
	}

	@Test
	void factsAboutOneSubjectMoveToANote() throws Exception {
		teach("room-1", "subject", "Acme programme", "Dana Whitfield approves Acme budgets.");
		teach("room-2", "subject", "Acme programme", "Acme pays in euros.");
		assertEquals(List.of("Dana Whitfield approves Acme budgets.", "Acme pays in euros."),
				LearnedLines.items(notes.get("concepts/acme-programme.md")));
		assertTrue(skills.isEmpty());
		assertTrue(inUse().isEmpty());
	}

	@Test
	void whatTheOwnerWroteOrConfirmedStaysAMemory() throws Exception {
		String first = teach("room-1", "job", "Weekly status", "Put risks first.");
		BrainMemoryUtils.resolveMemory(user, first, "confirm");
		teach("room-2", "job", "Weekly status", "Keep it to one page.");
		assertTrue(skills.isEmpty());
		assertEquals(2, memories().size());
	}

	@Test
	void aMemoryTheAssistantSavedInTheChatIsSortedToo() throws Exception {
		teach("room-1", "job", "Weekly status", "Put risks first.");
		String id = String.valueOf(((Map<?, ?>) BrainMemoryUtils.remember(user, Map.of("text", "Keep it to one page.",
				"kind", "preference"), BrainMemoryUtils.chatSource(null, "room-2")).get("memory")).get("id"));
		Map<String, Object> input = new LinkedHashMap<>();
		Map<String, String> unsorted = new LinkedHashMap<>();
		CollaborationLearning.describe(user, ownerId, ownerType, "room-2", "the status is too long", input,
				new ArrayList<>(), new LinkedHashMap<>(), unsorted);
		assertEquals(Map.of("u1", id), unsorted);
		assertEquals(List.of("Weekly status"), input.get("homes"));

		CollaborationLearning.file(user, ownerId, ownerType, "room-2", Map.of("memories", List.of(), "sorted",
				List.of(Map.of("id", "u1", "scope", "job", "name", "Weekly status"))), List.of(), List.of(), List.of(), unsorted);
		assertEquals(2, lines("skill-1").size());
		assertTrue(inUse().isEmpty());
	}

	@Test
	void aFailedWriteLosesNothingAndIsTriedAgain() throws Exception {
		broken = true;
		teach("room-1", "job", "Weekly status", "Put risks first.");
		teach("room-2", "job", "Weekly status", "Keep it to one page.");
		assertEquals(2, inUse().size());

		broken = false;
		teach("room-3", "everything", "", "Sign emails as Rob.");
		assertEquals(2, lines("skill-1").size());
		assertEquals(List.of("Sign emails as Rob."), inUse());
	}

	@Test
	void aSkillTheOwnerDeletedDoesNotStopANewOne() throws Exception {
		used.add("deleted");
		makeStatusSkill();
		assertEquals(List.of("skill-1"), used);
	}

	@Test
	void aSkillTheOwnerWroteIsOnlyChangedWhenTheyApplyIt() throws Exception {
		skills.put("own", "# Release notes\n\n- Group by team.\n");
		names.put("own", "Release notes");
		used.add("own");

		teach("room-1", "job", "Release notes", "Lead with fixes.");
		String id = String.valueOf(learned("room-1").get(0).get("id"));
		assertEquals("suggested", learned("room-1").get(0).get("status"));
		assertEquals(List.of("Group by team."), lines("own"));
		// until then it works as a memory, and the owner is asked once
		assertEquals(List.of("Lead with fixes."), inUse());
		CollaborationLearning.tidy(user, ownerId, ownerType);
		assertEquals(1, learned("room-1").size());

		CollaborationLearning.apply(user, id);
		assertEquals(List.of("Group by team.", "Lead with fixes."), lines("own"));
		assertTrue(inUse().isEmpty());
		assertThrows(IllegalArgumentException.class, () -> CollaborationLearning.apply(user, id));

		CollaborationLearning.undo(user, id);
		assertEquals(List.of("Group by team."), lines("own"));
		assertTrue(inUse().isEmpty());
		assertTrue(skills.containsKey("own"));
	}

	@Test
	void undoTakesTheLineAndItsMemoryAndTheSkillWithItsLast() throws Exception {
		makeStatusSkill();
		String first = String.valueOf(learned("room-1").get(0).get("id"));
		CollaborationLearning.undo(user, first);
		assertEquals(List.of("Keep it to one page."), lines("skill-1"));
		assertTrue(inUse().isEmpty());
		assertThrows(IllegalArgumentException.class, () -> CollaborationLearning.undo(user, first));
		// the owner took it back, so the same words do not bring it back
		assertNull(teach("room-4", "job", "Weekly status", "Put risks first."));

		// the skill is still the assistant's own to add to
		teach("room-5", "job", "Weekly status", "Name an owner for each risk.");
		assertEquals(2, lines("skill-1").size());
		for (String room : List.of("room-2", "room-5")) {
			CollaborationLearning.undo(user, String.valueOf(learned(room).get(0).get("id")));
		}
		assertTrue(skills.isEmpty());
		assertTrue(used.isEmpty());
	}

	@Test
	void aCorrectionReplacesTheLineInTheSkillAndUndoBringsItBack() throws Exception {
		makeStatusSkill();
		Map<String, String> kept = new LinkedHashMap<>();
		List<Map<String, Object>> shown = new ArrayList<>();
		CollaborationLearning.describe(user, ownerId, ownerType, "room-3", "wins first, not risks", new LinkedHashMap<>(),
				shown, kept, new LinkedHashMap<>());
		String alias = shown.stream().filter(m -> "Put risks first.".equals(m.get("text"))).findFirst().orElseThrow()
				.get("id").toString();

		// filed with the line it corrects, whatever the model calls the job
		teach("room-3", "job", "Friday mail", "Start with this week's wins.", kept.get(alias));
		assertEquals(List.of("Start with this week's wins.", "Keep it to one page."), lines("skill-1"));
		assertEquals(1, skills.size());

		String first = String.valueOf(learned("room-1").get(0).get("id"));
		assertThrows(IllegalArgumentException.class, () -> CollaborationLearning.undo(user, first));
		CollaborationLearning.undo(user, String.valueOf(learned("room-3").get(0).get("id")));
		assertEquals(List.of("Put risks first.", "Keep it to one page."), lines("skill-1"));
	}

	@Test
	void aRuleThatDidNotFitIsFoundByTheNameOfItsJob() throws Exception {
		try (MockedStatic<CollaborationLearning> learning = mockStatic(CollaborationLearning.class,
				Mockito.CALLS_REAL_METHODS)) {
			learning.when(CollaborationLearning::enabled).thenReturn(true);
			teach("room-1", "job", "Release notes", "Never more than four bullets for customers.");
			teach("room-2", "job", "Vendor comparison", "Give a table with cost and exit plan.");
			assertEquals(Set.of("Release notes", "Vendor comparison"),
					Set.copyOf(BrainMemoryRecall.recall(ownerId, ownerType, null, List.of(), "hello", 0).jobs()));
			assertTrue(BrainMemoryRecall.recall(ownerId, ownerType, null, List.of(), "hello", 4000).jobs().isEmpty());
			Object found = BrainMemoryUtils.search(user, "release note", null, null).get("items");
			assertEquals("Never more than four bullets for customers.",
					((Map<?, ?>) ((List<?>) found).get(0)).get("text"));
		}
	}

	// ---- reviews that failed or were cut off ----

	@Test
	void aFailedReviewIsTriedAgainLaterFromAnyChat() throws Exception {
		scan("failed");
		assertTrue(leftBehind().isEmpty());
		assertFalse(BrainMemoryReview.take(ownerId, ownerType, "room-1"));

		anHourLater();
		assertEquals(List.of("room-1"), leftBehind());
		assertTrue(BrainMemoryReview.take(ownerId, ownerType, "room-1"));
		assertFalse(BrainMemoryReview.take(ownerId, ownerType, "room-1"));

		scan("done");
		anHourLater();
		assertTrue(leftBehind().isEmpty());
	}

	@Test
	void aReviewWaitingWhenTheServerStoppedIsPickedUp() throws Exception {
		scan("waiting");
		anHourLater();
		assertEquals(List.of("room-1"), leftBehind());
	}

	@Test
	void aChatThatKeepsFailingIsGivenUpUntilTheOwnerReturnsToIt() throws Exception {
		for (int i = 0; i < 20; i++) {
			scan("failed");
		}
		anHourLater();
		assertTrue(leftBehind().isEmpty());

		scan("waiting");
		scan("failed");
		anHourLater();
		assertEquals(List.of("room-1"), leftBehind());
	}

	// ---- helpers ----

	private void scan(String status) {
		BrainMemoryReview.saveScan(ownerId, ownerType, "room-1", null, "m1", status, null);
	}

	private List<String> leftBehind() {
		return BrainMemoryReview.leftBehind(ownerId, ownerType, "room-now").stream().map(BrainMemoryReview.Chat::roomId)
				.toList();
	}

	private void anHourLater() throws Exception {
		try (Statement statement = connection.createStatement()) {
			statement.execute("UPDATE BRAIN_MEMORY_SCAN SET SCANNED_AT = DATEADD('HOUR', -1, SCANNED_AT)");
		}
	}

	private void makeStatusSkill() {
		teach("room-1", "job", "Weekly status", "Put risks first.");
		teach("room-2", "job", "Weekly status", "Keep it to one page.");
	}

	private String teach(String room, String scope, String name, String text) {
		return teach(room, scope, name, text, null);
	}

	// what the review does with one memory in the model's answer; returns the memory's id, or null when it is not saved
	private String teach(String room, String scope, String name, String text, String replaces) {
		List<Suggestion> suggestions = List.of(new Suggestion("preference", text, List.of(), replaces, "m1"));
		List<Memory> created = BrainMemoryUtils.learn(ownerId, ownerType, suggestions, null, room);
		CollaborationLearning.file(user, ownerId, ownerType, room,
				Map.of("memories", List.of(Map.of("text", text, "scope", scope, "name", name)), "sorted", List.of()),
				suggestions, created, List.of(new BrainMemoryReview.Turn("owner", text, "m1")), Map.of());
		return created.isEmpty() ? null : created.get(0).id();
	}

	private List<Memory> memories() {
		return BrainMemoryUtils.load(ownerId, ownerType, Set.of(BrainMemoryUtils.ACTIVE));
	}

	private List<String> inUse() {
		return memories().stream().map(Memory::text).toList();
	}

	@SuppressWarnings("unchecked")
	private List<Map<String, Object>> learned(String room) {
		return (List<Map<String, Object>>) CollaborationLearning.list(user, room, 50, 0).get("items");
	}

	private List<String> lines(String id) {
		return LearnedLines.items(skills.get(id));
	}
}
