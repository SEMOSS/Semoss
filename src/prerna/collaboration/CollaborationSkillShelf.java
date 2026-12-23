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

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.engine.impl.model.Room;
import prerna.reactor.agent.skill.SkillProjects;
import prerna.reactor.agent.skill.SkillScanner.DiscoveredSkill;

/**
 * Chooses which of the owner's skills a Collaboration chat lists in its prompt. There is no limit on how many skills
 * the owner keeps, only on the room their names and descriptions take: the ones that fit what the chat is about come
 * first, then the ones changed last, and ListSkill finds the rest. The choice is made once per chat, so the prompt
 * stays the same from turn to turn and the provider's cache of it keeps working.
 */
public final class CollaborationSkillShelf {

	private static final Logger classLogger = LogManager.getLogger(CollaborationSkillShelf.class);

	/** Names and descriptions of the owner's skills listed in a prompt, in characters. */
	static final int MAX_CHARS = 4_000;
	// the tags around one listed skill
	private static final int ENTRY_OVERHEAD = 130;
	private static final int MAX_ROOMS = 2_000;

	// room id -> folder names of the owner's skills listed there, in order; lost on a restart, when the
	// provider's cache has gone too
	private static final Map<String, List<String>> CHOSEN = Collections
			.synchronizedMap(new LinkedHashMap<>(64, 0.75f, true) {
				private static final long serialVersionUID = 1L;

				@Override
				protected boolean removeEldestEntry(Map.Entry<String, List<String>> eldest) {
					return size() > MAX_ROOMS;
				}
			});

	private CollaborationSkillShelf() {
	}

	/**
	 * The skills to list for this run: every skill that is not the owner's own, and the owner's that fit. All of them
	 * outside Collaboration, or when the owner's cannot be told apart.
	 */
	public static List<DiscoveredSkill> shown(User user, Room room, String userText, List<DiscoveredSkill> all) {
		if (user == null || CollaborationRunMode.of(room) == null) {
			return all;
		}
		try {
			Map<String, Long> own = new HashMap<>();
			for (String skillId : BrainProfileUtils.assistantSkills(user)) {
				SkillProjects.SkillInfo info = SkillProjects.resolve(skillId);
				if (info.skillDir != null) {
					own.put(info.slug, info.skillDir.resolve("SKILL.md").toFile().lastModified());
				}
			}
			return shown(all, own, BrainMemoryRecall.subject(room, userText), room.getId());
		} catch (RuntimeException e) {
			classLogger.warn("Could not choose the skills to list for room {}; listing all", room.getId(), e);
			return all;
		}
	}

	static List<DiscoveredSkill> shown(List<DiscoveredSkill> all, Map<String, Long> own, String subject, String roomId) {
		Map<String, DiscoveredSkill> mine = new LinkedHashMap<>();
		List<DiscoveredSkill> shown = new ArrayList<>();
		for (DiscoveredSkill skill : all) {
			if (own.containsKey(skill.getName())) {
				mine.put(skill.getName(), skill);
			} else {
				shown.add(skill);
			}
		}
		// what this chat already lists stays first; the rest is ranked behind it
		Set<String> order = new LinkedHashSet<>(CHOSEN.getOrDefault(roomId, List.of()));
		order.retainAll(mine.keySet());
		Set<String> wanted = BrainMemoryUtils.terms(subject);
		mine.values().stream()
				.sorted(Comparator
						.comparing((DiscoveredSkill skill) -> BrainMemoryUtils.score(wanted, words(skill), List.of()),
								Comparator.reverseOrder())
						.thenComparing(skill -> own.get(skill.getName()), Comparator.reverseOrder())
						.thenComparing(DiscoveredSkill::getName))
				.forEach(skill -> order.add(skill.getName()));
		List<String> chosen = new ArrayList<>();
		int used = 0;
		for (String name : order) {
			int cost = words(mine.get(name)).length() + ENTRY_OVERHEAD;
			if (used + cost <= MAX_CHARS) {
				chosen.add(name);
				shown.add(mine.get(name));
				used += cost;
			}
		}
		CHOSEN.put(roomId, List.copyOf(chosen));
		return shown;
	}

	/** The skills whose name or description share words with the query, best first. */
	public static List<DiscoveredSkill> search(List<DiscoveredSkill> skills, String query) {
		Set<String> wanted = BrainMemoryUtils.terms(query);
		return skills.stream().filter(skill -> BrainMemoryUtils.score(wanted, words(skill), List.of()) > 0)
				.sorted(Comparator.comparing(
						(DiscoveredSkill skill) -> BrainMemoryUtils.score(wanted, words(skill), List.of()),
						Comparator.reverseOrder()).thenComparing(DiscoveredSkill::getName))
				.toList();
	}

	private static String words(DiscoveredSkill skill) {
		return skill.getName() + " " + (skill.getDescription() == null ? "" : skill.getDescription());
	}
}
