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

import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

import prerna.auth.User;

/** Explicit, local snapshot of the owner's saved context. No mailbox or model access. */
final class CollaborationStarterNotes {
	private CollaborationStarterNotes() {
	}

	static String overview(User user) {
		var owner = CollaborationDbUtils.ownerOf(user);
		String id = owner.getValue0();
		String type = owner.getValue1();
		Set<String> profile = new LinkedHashSet<>();
		Map<String, Object> saved = BrainProfileUtils.getProfile(id, type);
		if (saved != null) {
			if (saved.get("role") instanceof Map<?, ?> role && BrainProfileUtils.YOU.equals(role.get("source"))
					&& role.get("value") instanceof String value && !value.isBlank()) {
				add(profile, "Role: " + value);
			}
			if (saved.get("org") instanceof String org && !org.isBlank()) {
				add(profile, "Organization: " + org);
			}
		}
		Set<String> work = new LinkedHashSet<>();
		Set<String> people = new LinkedHashSet<>();
		for (String line : BrainProfileUtils.workContext(id, type).lines().toList()) {
			add(work, line.replaceFirst("^[-*\\u2022\\s]+", ""));
		}
		var rules = BrainRulesGate.activeRules(id, type);
		var vips = CollaborationDbUtils.query(
				"SELECT PERSON_ID, EMAIL_NORM, DISPLAY_NAME FROM BRAIN_PERSON WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
						+ "AND IS_VIP = ? ORDER BY DISPLAY_NAME",
				rs -> new String[] { rs.getString(1), rs.getString(2), rs.getString(3) }, id, type, true);
		for (var vip : vips) {
			if (BrainRulesGate.neverRule(rules, BrainRulesGate.norm(vip[1]), vip[0], null) == null) {
				add(people, vip[2]);
			}
		}

		StringBuilder page = new StringBuilder("""
				---
				type: note
				title: Work overview
				description: A place to track current work, important people and decisions.
				tags: [work]
				sources: []
				generated: { by: semoss-agent/llm-wiki, at: %s }
				---

				# Work overview
				""".formatted(Instant.now()));
		section(page, "Profile", profile);
		section(page, "Workstreams", work);
		section(page, "Important people", people);
		if (work.isEmpty() && people.isEmpty()) {
			page.append("""

					## Getting started

					Edit this note and replace these questions with your own answers.

					- What project needs your attention this week?
					- Who is involved, and what are they responsible for?
					- What decision or deadline should you keep track of?
					""");
		}
		return page.toString();
	}

	private static void add(Set<String> items, String text) {
		if (items.size() < 12 && text != null && !text.isBlank() && !BrainMemoryUtils.looksSecret(text)) {
			items.add(text.strip().replaceAll("\\s+", " "));
		}
	}

	private static void section(StringBuilder page, String title, Set<String> items) {
		if (!items.isEmpty()) {
			page.append("\n## ").append(title).append("\n\n");
			for (String item : items) {
				page.append("- ").append(item.replace("\\", "\\\\").replace("[", "\\[").replace("<", "&lt;")).append("\n");
			}
		}
	}
}
