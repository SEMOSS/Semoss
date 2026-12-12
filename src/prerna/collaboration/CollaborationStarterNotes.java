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
