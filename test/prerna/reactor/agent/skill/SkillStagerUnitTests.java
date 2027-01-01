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
package prerna.reactor.agent.skill;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;

/**
 * Which attached skills a run stages: only one the person can view or the agent
 * was given, checked before the skill is loaded. A staged skill is copied again
 * whenever its folder no longer matches the copy, whatever the files'
 * timestamps. A skill the room detached leaves the room's folder, and one an
 * agent brought stays.
 */
class SkillStagerUnitTests {

	private static final String SKILL_ID = "myskill";
	private static final String SLUG = "my-skill";
	private static final Map<String, String> ATTACHED_BY_THE_ROOM = Map.of("skill_id", SKILL_ID,
			SkillStager.ATTACHED_BY, SkillStager.ATTACHED_BY_ROOM);
	private static final FileTime OLDER = FileTime.fromMillis(1_700_000_000_000L);
	private static final FileTime NEWER = FileTime.fromMillis(1_700_000_100_000L);

	@TempDir
	Path workingDir;

	@TempDir
	Path skillSource;

	@TempDir
	Path outside;

	@Test
	void aSkillThePersonCannotViewAndTheAgentWasNotGivenIsLeftOutWithoutBeingLoaded() {
		User person = mock(User.class);
		try (MockedStatic<SecurityProjectUtils> security = mockStatic(SecurityProjectUtils.class);
				MockedStatic<SkillProjects> skills = mockStatic(SkillProjects.class)) {
			security.when(() -> SecurityProjectUtils.userCanViewProject(person, "privateskill")).thenReturn(false);

			List<SkillStager.SkillNotLoaded> notLoaded = SkillStager.stage(workingDir.toString(),
					List.of(Map.of("skill_id", "privateskill")), person);

			assertEquals(List.of(new SkillStager.SkillNotLoaded("privateskill", SkillStager.NO_ACCESS)), notLoaded);
			skills.verifyNoInteractions();
		}
	}

	@Test
	void withNoPersonOnlyTheAgentsGrantCouldLetASkillIn() {
		try (MockedStatic<SecurityProjectUtils> security = mockStatic(SecurityProjectUtils.class);
				MockedStatic<SkillProjects> skills = mockStatic(SkillProjects.class)) {
			List<SkillStager.SkillNotLoaded> notLoaded = SkillStager.stage(workingDir.toString(),
					List.of(Map.of("skill_id", "anyskill")), null);

			assertEquals(List.of(new SkillStager.SkillNotLoaded("anyskill", SkillStager.NO_ACCESS)), notLoaded);
			security.verifyNoInteractions();
			skills.verifyNoInteractions();
		}
	}

	@Test
	void theSecondOfTwoSkillsWithTheSameNameIsLeftOutWithTheReason() throws IOException {
		writeSkill();
		User person = mock(User.class);
		try (MockedStatic<SecurityProjectUtils> security = mockStatic(SecurityProjectUtils.class);
				MockedStatic<SkillProjects> skills = mockStatic(SkillProjects.class)) {
			for (String skillId : List.of(SKILL_ID, "sameskill")) {
				security.when(() -> SecurityProjectUtils.userCanViewProject(person, skillId)).thenReturn(true);
				skills.when(() -> SkillProjects.resolve(skillId))
						.thenReturn(new SkillProjects.SkillInfo(skillId, SLUG, SLUG, null, SLUG, skillSource, true));
			}

			List<SkillStager.SkillNotLoaded> notLoaded = SkillStager.stage(workingDir.toString(),
					List.of(Map.of("skill_id", SKILL_ID), Map.of("skill_id", "sameskill")), person);

			assertEquals(List.of(new SkillStager.SkillNotLoaded("sameskill", SkillStager.SAME_NAME)), notLoaded);
			// The copy in the folder is the first one's
			assertTrue(Files.readString(staged(".skill-meta")).contains(SKILL_ID));
		}
	}

	@Test
	void aSkillTheProjectKeepsItselfIsNotReplacedByAnAttachedOne() throws IOException {
		writeSkill();
		Files.createDirectories(staged("SKILL.md").getParent());
		Files.writeString(staged("SKILL.md"), "the project's own skill");

		assertEquals(List.of(new SkillStager.SkillNotLoaded(SKILL_ID, SkillStager.SAME_NAME)),
				stage(Map.of("skill_id", SKILL_ID)));

		assertEquals("the project's own skill", Files.readString(staged("SKILL.md")));
		assertFalse(Files.exists(staged(".skill-meta")));
	}

	@Test
	void aSkillsFolderThatLeadsOutOfTheWorkingDirectoryGetsNoSkill() throws IOException {
		writeSkill();
		Path skillsFolder = workingDir.resolve(SkillStager.STAGED_SKILLS_DIR);
		Files.createDirectories(skillsFolder.getParent());
		Files.createSymbolicLink(skillsFolder, outside);

		assertEquals(List.of(new SkillStager.SkillNotLoaded(SKILL_ID, SkillStager.NOT_COPIED)),
				stage(Map.of("skill_id", SKILL_ID)));

		try (Stream<Path> files = Files.list(outside)) {
			assertEquals(0, files.count());
		}
	}

	@Test
	void aCopyThatWasInterruptedIsMadeAgain() throws IOException {
		writeSkill();
		stageMySkill();
		Files.delete(staged("SKILL.md"));
		Files.writeString(staged(".skill-meta"), "{\"skill_id\":\"" + SKILL_ID + "\",\"source_fingerprint\":\"\"}");

		stageMySkill();

		assertTrue(Files.exists(staged("SKILL.md")));
	}

	@Test
	void anUnchangedSkillIsNotCopiedAgain() throws IOException {
		writeSkill();
		stageMySkill();
		Path marker = Files.writeString(staged("marker.txt"), "left by the last run");

		stageMySkill();

		assertTrue(Files.exists(marker));
	}

	@Test
	void deletingAFileThatIsNotTheNewestCopiesTheSkillAgain() throws IOException {
		writeSkill();
		stageMySkill();
		Files.delete(skillSource.resolve("references/older.md"));

		stageMySkill();

		assertFalse(Files.exists(staged("references/older.md")));
		assertTrue(Files.exists(staged("SKILL.md")));
	}

	@Test
	void renamingAFileCopiesTheSkillAgain() throws IOException {
		writeSkill();
		stageMySkill();
		Files.move(skillSource.resolve("references/older.md"), skillSource.resolve("references/renamed.md"));

		stageMySkill();

		assertFalse(Files.exists(staged("references/older.md")));
		assertEquals("older reference", Files.readString(staged("references/renamed.md")));
	}

	@Test
	void aFileAddedWithAnOldTimestampCopiesTheSkillAgain() throws IOException {
		writeSkill();
		stageMySkill();
		write("references/uploaded.md", "uploaded reference", OLDER);

		stageMySkill();

		assertEquals("uploaded reference", Files.readString(staged("references/uploaded.md")));
	}

	@Test
	void anEditThatKeepsTheSizeAndTimestampCopiesTheSkillAgain() throws IOException {
		writeSkill();
		stageMySkill();
		write("references/older.md", "newer reference", OLDER);

		stageMySkill();

		assertEquals("newer reference", Files.readString(staged("references/older.md")));
	}

	@Test
	void aLinkOutOfTheSkillIsNotStagedOrScanned() throws IOException {
		Path secret = Files.writeString(outside.resolve("secret.md"), "secret");
		writeSkill();
		Files.createSymbolicLink(skillSource.resolve("references/link.md"), secret);

		stageMySkill();
		// a link the agent makes in its own copy
		Files.createSymbolicLink(staged("references/later.md"), secret);

		assertFalse(Files.exists(staged("references/link.md"), LinkOption.NOFOLLOW_LINKS));
		List<SkillScanner.DiscoveredSkill> found = SkillScanner.scan(workingDir.toString(), true, true);
		assertEquals(1, found.size());
		assertTrue(found.get(0).getFiles().stream().noneMatch(file -> file.getContent().contains("secret")));
	}

	@Test
	void aStagedSkillIsFoundByTheScanner() throws IOException {
		writeSkill();

		stageMySkill();

		List<String> found = SkillScanner.scan(workingDir.toString()).stream()
				.map(SkillScanner.DiscoveredSkill::getDirectory).toList();
		assertEquals(List.of(SkillStager.STAGED_SKILLS_DIR + "/" + SLUG), found);
	}

	@Test
	void aSkillTheRoomDetachedLeavesTheRoomsFolder() throws IOException {
		writeSkill();
		stageMySkill(ATTACHED_BY_THE_ROOM);

		SkillStager.unstageDetachedFromRoom(workingDir.toString(), List.of());

		assertFalse(Files.exists(staged("SKILL.md")));
	}

	@Test
	void aSkillStillAttachedStaysInTheRoomsFolder() throws IOException {
		writeSkill();
		stageMySkill(ATTACHED_BY_THE_ROOM);

		SkillStager.unstageDetachedFromRoom(workingDir.toString(), List.of(ATTACHED_BY_THE_ROOM));

		assertTrue(Files.exists(staged("SKILL.md")));
	}

	@Test
	void aSkillAnAgentBroughtStaysWhenTheRoomDoesNotListIt() throws IOException {
		writeSkill();
		stageMySkill();

		SkillStager.unstageDetachedFromRoom(workingDir.toString(), List.of());

		assertTrue(Files.exists(staged("SKILL.md")));
	}

	@Test
	void theCopyRemembersWhatAttachedTheSkillLastWithoutBeingCopiedAgain() throws IOException {
		writeSkill();
		stageMySkill();
		Path marker = Files.writeString(staged("marker.txt"), "left by the last run");

		stageMySkill(ATTACHED_BY_THE_ROOM);
		assertTrue(Files.exists(marker));

		// Attached by the room now, so detaching it there removes the copy
		SkillStager.unstageDetachedFromRoom(workingDir.toString(), List.of());
		assertFalse(Files.exists(staged("SKILL.md")));
	}

	@Test
	void aCopyTheRoomAttachedStaysTheRoomsWhenAnAgentStagesItToo() throws IOException {
		writeSkill();
		stageMySkill(ATTACHED_BY_THE_ROOM);

		// First with nothing to copy, then with an edit that copies the skill again
		stageMySkill();
		write("SKILL.md", "---\nname: my-skill\n---\nEdited", NEWER);
		stageMySkill();

		SkillStager.unstageDetachedFromRoom(workingDir.toString(), List.of());
		assertFalse(Files.exists(staged("SKILL.md")));
	}

	@Test
	void aCopyWithAnUnreadableSidecarDoesNotKeepADetachedOneInTheFolder() throws IOException {
		writeSkill();
		stageMySkill(ATTACHED_BY_THE_ROOM);
		// More than one, since the order the folder lists its copies in is not fixed
		for (String slug : List.of("a-broken-skill", "z-broken-skill")) {
			Path broken = Files.createDirectories(workingDir.resolve(SkillStager.STAGED_SKILLS_DIR).resolve(slug));
			Files.writeString(broken.resolve(".skill-meta"), "not json");
		}

		SkillStager.unstageDetachedFromRoom(workingDir.toString(), List.of());

		assertFalse(Files.exists(staged("SKILL.md")));
	}

	@Test
	void twoRunsThatStageASkillAtOnceLeaveAWholeCopy() throws Exception {
		writeSkill();
		User person = mock(User.class);
		SkillProjects.SkillInfo info = new SkillProjects.SkillInfo(SKILL_ID, SLUG, SLUG, null, SLUG, skillSource, true);
		CyclicBarrier together = new CyclicBarrier(2);
		Callable<List<SkillStager.SkillNotLoaded>> stage = () -> {
			// A static mock is seen only by the thread that makes it
			try (MockedStatic<SecurityProjectUtils> security = mockStatic(SecurityProjectUtils.class);
					MockedStatic<SkillProjects> skills = mockStatic(SkillProjects.class)) {
				security.when(() -> SecurityProjectUtils.userCanViewProject(person, SKILL_ID)).thenReturn(true);
				skills.when(() -> SkillProjects.resolve(SKILL_ID)).thenReturn(info);
				together.await(10, TimeUnit.SECONDS);
				return SkillStager.stage(workingDir.toString(), List.of(ATTACHED_BY_THE_ROOM), person);
			}
		};
		try (ExecutorService threads = Executors.newFixedThreadPool(2)) {
			for (int round = 0; round < 20; round++) {
				// An edit makes both of them copy the skill again
				write("references/older.md", "edit " + round, OLDER);

				for (Future<List<SkillStager.SkillNotLoaded>> run : threads.invokeAll(List.of(stage, stage))) {
					assertEquals(List.of(), run.get());
				}

				assertTrue(Files.exists(staged("SKILL.md")));
				assertEquals("edit " + round, Files.readString(staged("references/older.md")));
			}
		}
	}

	@Test
	void aSkillAttachedInPlaceOfADetachedOneIsTheOnlyOneLeft() throws IOException {
		writeSkill();
		stageMySkill(ATTACHED_BY_THE_ROOM);
		User person = mock(User.class);
		try (MockedStatic<SecurityProjectUtils> security = mockStatic(SecurityProjectUtils.class);
				MockedStatic<SkillProjects> skills = mockStatic(SkillProjects.class)) {
			security.when(() -> SecurityProjectUtils.userCanViewProject(person, "otherskill")).thenReturn(true);
			skills.when(() -> SkillProjects.resolve("otherskill")).thenReturn(new SkillProjects.SkillInfo("otherskill",
					"other-skill", "other-skill", null, "other-skill", skillSource, true));

			List<Map<String, String>> attached = List
					.of(Map.of("skill_id", "otherskill", SkillStager.ATTACHED_BY, SkillStager.ATTACHED_BY_ROOM));
			SkillStager.unstageDetachedFromRoom(workingDir.toString(), attached);
			SkillStager.stage(workingDir.toString(), attached, person);
		}

		assertFalse(Files.exists(staged("SKILL.md")));
		assertTrue(Files.exists(workingDir.resolve(SkillStager.STAGED_SKILLS_DIR).resolve("other-skill/SKILL.md")));
	}

	/**
	 * Writes a skill whose SKILL.md is the newest file and whose reference is
	 * older.
	 */
	private void writeSkill() throws IOException {
		write("SKILL.md", "---\nname: my-skill\n---\nBody", NEWER);
		write("references/older.md", "older reference", OLDER);
	}

	/**
	 * Writes a file into the skill's source folder and sets its last-modified time.
	 */
	private void write(String relativePath, String content, FileTime modified) throws IOException {
		Path file = skillSource.resolve(relativePath);
		Files.createDirectories(file.getParent());
		Files.writeString(file, content);
		Files.setLastModifiedTime(file, modified);
	}

	/**
	 * Stages the skill as one of the agent's own.
	 */
	private void stageMySkill() {
		stageMySkill(Map.of("skill_id", SKILL_ID));
	}

	/**
	 * Stages the skill for a person who can view it, and checks nothing was left
	 * out.
	 */
	private void stageMySkill(Map<String, String> skillRef) {
		assertEquals(List.of(), stage(skillRef));
	}

	/**
	 * Stages the skill for a person who can view it.
	 *
	 * @return the skills that were left out
	 */
	private List<SkillStager.SkillNotLoaded> stage(Map<String, String> skillRef) {
		User person = mock(User.class);
		try (MockedStatic<SecurityProjectUtils> security = mockStatic(SecurityProjectUtils.class);
				MockedStatic<SkillProjects> skills = mockStatic(SkillProjects.class)) {
			security.when(() -> SecurityProjectUtils.userCanViewProject(person, SKILL_ID)).thenReturn(true);
			skills.when(() -> SkillProjects.resolve(SKILL_ID))
					.thenReturn(new SkillProjects.SkillInfo(SKILL_ID, SLUG, SLUG, null, SLUG, skillSource, true));

			return SkillStager.stage(workingDir.toString(), List.of(skillRef), person);
		}
	}

	/**
	 * Where a file of the skill sits in the run's working directory.
	 */
	private Path staged(String relativePath) {
		return workingDir.resolve(".claude/skills").resolve(SLUG).resolve(relativePath);
	}

}
