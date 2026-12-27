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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.collaboration.CollaborationLearning.Home;
import prerna.reactor.agent.skill.Skill;
import prerna.reactor.agent.skill.SkillScanner;
import prerna.reactor.agent.skill.SkillScanner.DiscoveredSkill;

class CollaborationLearningUnitTests {

	private static final String BODY = "# Weekly status\n\n## How the owner wants it\n\n- Put risks first.\n- One page at most.\n";

	// ---- where a memory belongs ----

	@Test
	void onlyAClearHomeIsUsed() {
		Home job = CollaborationLearning.home(Map.of("scope", "job", "name", "Weekly status", "when", "Use when asked."));
		assertEquals(new Home("job", "Weekly status", "Use when asked."), job);
		assertEquals("Use when the owner asks for Release notes.",
				CollaborationLearning.home(Map.of("scope", "job", "name", "Release notes")).when());
		assertEquals(new Home("everything", null, null),
				CollaborationLearning.home(Map.of("scope", "everything", "name", "Dates")));
		assertEquals("job", CollaborationLearning.home(Map.of("scope", "job: one recurring job", "name", "Weekly status")).scope());
		// without a name, or with a scope the model made up, it stays a plain memory
		assertNull(CollaborationLearning.home(Map.of("scope", "subject", "name", " ")));
		assertNull(CollaborationLearning.home(Map.of("scope", "sometimes", "name", "Weekly status")));
		assertNull(CollaborationLearning.home(Map.of()));
	}

	// ---- editing one line ----

	@Test
	void linesAreEditedOneAtATimeAndTakenBack() {
		String added = LearnedLines.add(BODY, CollaborationLearning.SKILL_HEADING, "Name the owner of each risk.");
		assertEquals(List.of("Put risks first.", "One page at most.", "Name the owner of each risk."),
				LearnedLines.items(added));
		assertEquals(BODY, LearnedLines.remove(added, "Name the owner of each risk."));
		String replaced = LearnedLines.replace(BODY, "One page at most.", "Two pages at most.");
		assertEquals(BODY, LearnedLines.replace(replaced, "Two pages at most.", "One page at most."));
		assertNull(LearnedLines.remove(BODY, "Not there."));
	}

	@Test
	void aPageSomebodyElseWroteKeepsItsOwnText() {
		String page = "---\ntype: note\nsources:\n- id: src-1\n---\n\n# Acme\n\n## Key facts\n\nSigned in May.\n\n"
				+ "## Links\n\n```\n- not an item\n```\n\n1. First\n";
		assertEquals(List.of("First"), LearnedLines.items(page));
		String added = LearnedLines.add(page, "Key facts", "Dana approves budgets.");
		assertTrue(added.contains("Signed in May.\n\n- Dana approves budgets.\n\n## Links"), added);
		assertTrue(added.startsWith("---\ntype: note\nsources:\n- id: src-1\n---\n"), added);
		assertTrue(LearnedLines.add(page, "Rules", "Be brief.").endsWith("1. First\n\n## Rules\n\n- Be brief.\n"));
	}

	// ---- what the prompt lists ----

	private static void skill(Path root, String name, String description) throws IOException {
		Path folder = Files.createDirectories(root.resolve(".claude/skills").resolve(name));
		Files.writeString(folder.resolve("SKILL.md"), Skill.buildFrontmatter(name, description) + "Do it well.\n");
	}

	@Test
	void theRightSkillIsListedAmongManyAndTheChatKeepsItsList(@TempDir Path root) throws IOException {
		Map<String, Long> own = new HashMap<>();
		skill(root, "pptx", "Use for presentations.");
		for (int i = 0; i < 100; i++) {
			String name = "job-" + i;
			skill(root, name, "Use when the owner asks for job number " + i + " of the many they have.");
			own.put(name, 1000L + i);
		}
		skill(root, "vendor-comparison", "Use when comparing vendors for the owner.");
		own.put("vendor-comparison", 1L);
		List<DiscoveredSkill> all = SkillScanner.scan(root.toString());
		List<DiscoveredSkill> shown = CollaborationSkillShelf.shown(all, own, "Compare two vendors for log storage",
				"shelf-room");
		assertEquals("pptx", shown.get(0).getName());
		assertEquals("vendor-comparison", shown.get(1).getName());
		// then the ones changed last
		assertEquals("job-99", shown.get(2).getName());
		assertTrue(shown.size() < 40, "listed " + shown.size());
		// a later change elsewhere does not reorder this chat
		own.put("job-3", 9_999L);
		assertEquals(shown, CollaborationSkillShelf.shown(all, own, "Compare two vendors for log storage", "shelf-room"));
		// one that is not listed is found by search
		assertEquals("job-3", CollaborationSkillShelf.search(all, "job 3").get(0).getName());
	}

	@Test
	void theNotesIndexKeepsTheNoteTheChatIsAbout() {
		StringBuilder index = new StringBuilder("# My notes\n\n## Concepts\n\n");
		for (int i = 0; i < 100; i++) {
			index.append("- [Project ").append(i).append("](/concepts/project-").append(i)
					.append(".md) - What the owner has said about it.\n");
		}
		index.append("- [Acme programme](/concepts/acme-programme.md) - Dana approves budgets.\n");
		String shown = CollaborationWikiUtils.capIndex(index.toString(), "Who approves spend on the Acme programme?",
				path -> path.contains("project-57.") ? 5 : 0);
		assertTrue(shown.length() < 2_800, "length " + shown.length());
		assertTrue(shown.startsWith("# My notes\n\n## Concepts\n"), shown);
		assertTrue(shown.contains("acme-programme.md"), shown);
		assertTrue(shown.contains("project-57.md"), shown);
		assertTrue(shown.contains("more notes are not shown here"), shown);
		// a short index is shown as it is
		assertEquals("# My notes\n\n- [A](/concepts/a.md)", CollaborationWikiUtils
				.capIndex("# My notes\n\n- [A](/concepts/a.md)\n", null, path -> 0));
	}
}
