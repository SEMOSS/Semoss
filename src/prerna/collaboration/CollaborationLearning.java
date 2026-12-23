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

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.User;
import prerna.collaboration.BrainMemoryReview.Turn;
import prerna.collaboration.BrainMemoryUtils.Memory;
import prerna.collaboration.BrainMemoryUtils.Suggestion;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Decides where what the owner taught the assistant is kept, by when it is needed again:
 * <ul>
 * <li>in all their work: a memory, pinned when it is a wish, so every prompt has it;</li>
 * <li>for one kind of job: a line of a skill;</li>
 * <li>for one client, project or system: a line of a note.</li>
 * </ul>
 * Everything starts as a memory. When a second one is about the same job or subject, they move together into a skill or
 * note, and later ones join them. Each thing is kept in one place: the memory is out of use once its line is written.
 *
 * <p>
 * There is no model call of its own. BrainMemoryReview reads the chat, and the same answer names the job or subject of
 * each memory; everything after that is code. A memory quotes words the owner typed, so nothing an email, document or
 * tool said can become an instruction here. Memories the owner wrote or confirmed stay where they are, and a skill the
 * owner wrote is only changed when they apply the suggestion. Every change is a row in COLLAB_LEARNING that the owner
 * can undo.
 */
public final class CollaborationLearning {

	private static final Logger classLogger = LogManager.getLogger(CollaborationLearning.class);

	static final String MEMORY = "memory";
	static final String SKILL = "skill";
	static final String NOTE = "note";

	// when a memory is needed again
	static final String EVERYTHING = "everything";
	static final String JOB = "job";
	static final String SUBJECT = "subject";

	private static final String CREATE = "create";
	private static final String ADD = "add";
	private static final String REPLACE = "replace";
	// says where a memory the assistant saved during the chat belongs; the chat showed that memory already
	private static final String SORT = "sort";

	static final String APPLIED = "applied";
	static final String SUGGESTED = "suggested";
	static final String UNDONE = "undone";
	static final String DISMISSED = "dismissed";

	// a page is worth having once there are two things to put on it
	private static final int ENOUGH = 2;
	// names of jobs and subjects, and lines already moved, that the model is shown; the closest to the chat first
	private static final int MAX_HOMES_SHOWN = 60;
	private static final int MAX_MOVED_SHOWN = 20;
	private static final int MAX_LINE_CHARS = 400;
	private static final int MAX_NAME_CHARS = 60;
	private static final int MAX_WHEN_CHARS = 200;

	// the section a learned line goes to in a page somebody else laid out
	static final String SKILL_HEADING = "How the owner wants it";
	static final String NOTE_HEADING = "Key facts";

	/** Added to the memory review's instructions. */
	static final String INSTRUCTIONS = """

			Also say when each memory will be needed again. Answer with JSON only, with these fields added: \
			{"memories": [{"text": "", "kind": "", "about": [], "replaces": "", "evidence": "", "scope": "", \
			"name": "", "when": ""}], "sorted": [{"id": "u1", "scope": "", "name": "", "when": ""}]}
			- scope: "everything" when it holds for all or most of the owner's work, whatever the task, such as how \
			they write dates or sign off, or when it is a fact about the owner. "job" when it is how one kind of \
			recurring job is done, such as their weekly status, release notes or meeting agendas. "subject" when it \
			is about one client, project, team, person or system.
			- name: the job or subject in two to four plain words, such as "Weekly status" or "Acme programme", never \
			the content of this one piece of work. When a name in homes is the same job or subject, even if the owner \
			calls it something else, copy that name exactly. "" for everything.
			- when: for a job, one sentence on when to do it this way, starting with "Use when". Else "".
			Save each rule as a memory of its own, so that one can change without the others.
			unsorted lists memories (u1..) already saved that have no scope yet. Answer for each one in sorted, and do \
			not save it again. sorted is [] when unsorted is empty.
			""";

	private CollaborationLearning() {
	}

	/** One of the owner's skills or notes. */
	record Doc(String kind, String id, String name, String description, String body) {
		List<String> lines() {
			return LearnedLines.items(body);
		}
	}

	/** Where a memory belongs: the scope, and for a job or subject its name and when to use it. */
	record Home(String scope, String name, String when) {
	}

	/** One COLLAB_LEARNING row; memoryId is the memory a skill's or note's line came from. */
	record Row(String id, String roomId, String messageId, String kind, String action, String status, String targetId,
			String name, String description, String text, String oldText, String evidence, String scope, String memoryId,
			Timestamp createdAt) {
	}

	// ---- on and off ----

	/** The instance has learning on; off unless COLLAB_LEARNING is "true". */
	public static boolean enabled() {
		String set = Utility.getDIHelperProperty(Constants.COLLAB_LEARNING);
		return set != null && Boolean.parseBoolean(set.trim());
	}

	// ---- asking, as part of the memory review ----

	/**
	 * Adds to what the memory review shows the model: the names of the owner's jobs and subjects (homes), the lines
	 * that moved to a skill or note, among the kept memories so that the owner can still correct them, and the memories
	 * without a scope yet (unsorted, u1.. to memory id).
	 */
	static void describe(User user, String ownerId, String ownerType, String roomId, String said,
			Map<String, Object> input, List<Map<String, Object>> keptShown, Map<String, String> kept,
			Map<String, String> unsorted) {
		Set<String> words = BrainMemoryUtils.terms(said);
		List<Row> rows = rows(ownerId, ownerType, null);
		Map<Set<String>, String> names = new LinkedHashMap<>();
		docs(user).forEach(doc -> names.putIfAbsent(BrainMemoryUtils.terms(doc.name()), doc.name()));
		rows.stream().filter(row -> MEMORY.equals(row.kind()) && row.name() != null)
				.forEach(row -> names.putIfAbsent(BrainMemoryUtils.terms(row.name()), row.name()));
		input.put("homes", names.values().stream()
				.sorted(Comparator.comparing((String name) -> closeness(words, name), Comparator.reverseOrder()))
				.limit(MAX_HOMES_SHOWN).toList());
		rows.stream().filter(row -> row.memoryId() != null && APPLIED.equals(row.status()))
				.sorted(Comparator.comparing((Row row) -> BrainMemoryUtils.score(
						BrainMemoryUtils.terms(row.name() + " " + row.text()), said, List.of()), Comparator.reverseOrder()))
				.limit(MAX_MOVED_SHOWN).forEach(row -> {
					String alias = "m" + (keptShown.size() + 1);
					kept.put(alias, row.memoryId());
					keptShown.add(Map.of("id", alias, "text", row.text()));
				});
		Set<String> sorted = rows.stream().filter(row -> MEMORY.equals(row.kind()) && row.scope() != null)
				.map(Row::targetId).collect(Collectors.toSet());
		List<Map<String, Object>> shown = new ArrayList<>();
		for (Memory memory : BrainMemoryUtils.load(ownerId, ownerType, Set.of(BrainMemoryUtils.ACTIVE))) {
			if (memory.source() != null && roomId.equals(memory.source().roomId()) && !sorted.contains(memory.id())) {
				String alias = "u" + (shown.size() + 1);
				unsorted.put(alias, memory.id());
				shown.add(Map.of("id", alias, "text", memory.text()));
			}
		}
		input.put("unsorted", shown);
	}

	/** The job each memory is about, by memory id: how the assistant finds a rule when the owner asks in other words. */
	static Map<String, String> jobs(String ownerId, String ownerType) {
		Map<String, String> jobs = new HashMap<>();
		if (enabled()) {
			rows(ownerId, ownerType, null).stream().filter(row -> MEMORY.equals(row.kind()) && JOB.equals(row.scope()))
					.forEach(row -> jobs.putIfAbsent(row.targetId(), row.name()));
		}
		return jobs;
	}

	// ---- filing what the review saved ----

	/** Records what the review saved and where each memory belongs, then moves what is ready to move. */
	static void file(User user, String ownerId, String ownerType, String roomId, Map<String, Object> answer,
			List<Suggestion> suggestions, List<Memory> created, List<Turn> turns, Map<String, String> unsorted) {
		synchronized (CollaborationDbUtils.ownerLock("learning", ownerId, ownerType)) {
			List<Row> rows = rows(ownerId, ownerType, null);
			Map<String, Home> homes = new HashMap<>();
			for (Map<String, Object> item : maps(answer.get("memories"))) {
				homes.putIfAbsent(oneLine(item.get("text")), home(item));
			}
			for (Memory memory : created) {
				// what it corrects says where it belongs, better than the model does
				String corrected = suggestions.stream().filter(suggestion -> memory.text().equals(suggestion.text()))
						.map(Suggestion::replacesId).filter(Objects::nonNull).findFirst().orElse(null);
				Row line = rows.stream().filter(row -> corrected != null && corrected.equals(row.memoryId())
						&& APPLIED.equals(row.status())).findFirst().orElse(null);
				Row label = rows.stream().filter(row -> corrected != null && MEMORY.equals(row.kind())
						&& corrected.equals(row.targetId()) && row.scope() != null).findFirst().orElse(null);
				Home home = line != null ? new Home(SKILL.equals(line.kind()) ? JOB : SUBJECT, line.name(), line.description())
						: label != null ? new Home(label.scope(), label.name(), label.description())
								: homes.get(oneLine(memory.text()));
				String messageId = memory.source() == null ? null : memory.source().ref();
				String said = turns.stream().filter(turn -> turn.messageId() != null && turn.messageId().equals(messageId))
						.map(turn -> clip(turn.text(), MAX_LINE_CHARS)).findFirst().orElse(null);
				record(ownerId, ownerType, roomId, memory, memory.replacesId() == null ? ADD : REPLACE, home,
						line == null ? null : line.text(), messageId, said);
			}
			Map<String, Memory> active = active(ownerId, ownerType);
			for (Map<String, Object> item : maps(answer.get("sorted"))) {
				Memory memory = active.get(unsorted.get(oneLine(item.get("id"))));
				Home home = home(item);
				if (memory != null && home != null) {
					record(ownerId, ownerType, roomId, memory, SORT, home, null, null, null);
				}
			}
			tidy(user, ownerId, ownerType);
		}
	}

	private static void record(String ownerId, String ownerType, String roomId, Memory memory, String action, Home home,
			String oldText, String messageId, String said) {
		insert(ownerId, ownerType, new Row(UUID.randomUUID().toString(), roomId, messageId, MEMORY, action,
				BrainMemoryUtils.ACTIVE.equals(memory.state()) ? APPLIED : SUGGESTED, memory.id(),
				home == null ? null : home.name(), home == null ? null : home.when(), memory.text(), oldText, said,
				home == null ? null : home.scope(), null, CollaborationDbUtils.now()));
		// a wish about all work shares no words with any one request, so nothing else would bring it up
		if (home != null && EVERYTHING.equals(home.scope()) && BrainMemoryUtils.PREFERENCE.equals(memory.kind())
				&& memory.about().isEmpty()) {
			BrainMemoryUtils.pin(ownerId, ownerType, memory.id());
		}
	}

	// null when the model gave no usable scope, or no name for a job or subject; it then stays a plain memory
	static Home home(Map<String, Object> item) {
		// some models paste the option's description after its name
		String scope = oneLine(item.get("scope")).toLowerCase().split("[^a-z]", 2)[0];
		if (EVERYTHING.equals(scope)) {
			return new Home(scope, null, null);
		}
		if (!JOB.equals(scope) && !SUBJECT.equals(scope)) {
			return null;
		}
		String name = cleanName(JOB.equals(scope) ? SKILL : NOTE, item.get("name"));
		if (BrainMemoryUtils.terms(name).isEmpty()) {
			return null;
		}
		String when = clip(oneLine(item.get("when")), MAX_WHEN_CHARS);
		return new Home(scope, name, when.isEmpty() ? "Use when the owner asks for " + name + "." : when);
	}

	/**
	 * Moves memories about one job into its skill and about one subject into its note, once there is a page for it or
	 * enough for one. It looks at all of them, so what failed before is moved now.
	 */
	static void tidy(User user, String ownerId, String ownerType) {
		List<Row> rows = rows(ownerId, ownerType, null);
		Map<String, Memory> active = active(ownerId, ownerType);
		// the owner was asked about these, or took them back
		Set<String> settled = rows.stream().map(Row::memoryId).filter(Objects::nonNull).collect(Collectors.toSet());
		Map<String, Map<String, Row>> groups = new LinkedHashMap<>();
		for (Row row : rows.reversed()) {
			Memory memory = MEMORY.equals(row.kind()) ? active.get(row.targetId()) : null;
			if (memory != null && (JOB.equals(row.scope()) || SUBJECT.equals(row.scope())) && movable(memory)
					&& !settled.contains(memory.id())) {
				groups.computeIfAbsent(row.scope() + new TreeSet<>(BrainMemoryUtils.terms(row.name())),
						key -> new LinkedHashMap<>()).put(memory.id(), row);
			}
		}
		if (groups.isEmpty()) {
			return;
		}
		List<Doc> docs = docs(user);
		for (Map<String, Row> group : groups.values()) {
			Row first = group.values().iterator().next();
			String kind = JOB.equals(first.scope()) ? SKILL : NOTE;
			Doc doc = docs.stream().filter(d -> d.kind().equals(kind) && sameName(d.name(), first.name())).findFirst()
					.orElse(null);
			// a skill of that name the owner turned off for their assistant stays off
			if (doc == null && (group.size() < ENOUGH || (SKILL.equals(kind) && CollaborationSkills.mine(user).stream()
					.anyMatch(skill -> sameName(String.valueOf(skill.get("name")), first.name()))))) {
				continue;
			}
			for (Map.Entry<String, Row> entry : group.entrySet()) {
				try {
					doc = move(user, ownerId, ownerType, kind, active.get(entry.getKey()), entry.getValue(), doc);
				} catch (RuntimeException e) {
					// still a memory, so nothing is lost; the next review tries again
					classLogger.warn("Could not move memory {} to {}", entry.getKey(), first.name(), e);
				}
			}
		}
	}

	// what the owner wrote, confirmed or pinned stays where they put it; a note has no end date and no links to people
	private static boolean movable(Memory memory) {
		return !memory.ownerWrote() && !memory.pinned() && memory.expiresAt() == null && memory.about().isEmpty();
	}

	// writes the memory as a line of doc, making it first when there is none; returns the page as it is now
	private static Doc move(User user, String ownerId, String ownerType, String kind, Memory memory, Row label, Doc doc) {
		String line = memory.text();
		List<String> lines = doc == null ? List.of() : doc.lines();
		if (lines.stream().anyMatch(have -> plain(have).equals(plain(line)))) {
			BrainMemoryUtils.moveAway(ownerId, ownerType, memory.id());
			return doc;
		}
		// a line that says nearly the same is the old version of this one
		String old = label.oldText() != null && lines.contains(label.oldText()) ? label.oldText()
				: lines.stream().filter(have -> WorkThreadInsights.alike(have, line)).findFirst().orElse(null);
		boolean ask = doc != null && SKILL.equals(kind) && !mayEdit(ownerId, ownerType, doc, old);
		String name = doc == null ? label.name() : doc.name();
		Row row = new Row(UUID.randomUUID().toString(), label.roomId(), label.messageId(), kind,
				doc == null ? CREATE : old == null ? ADD : REPLACE, ask ? SUGGESTED : APPLIED, doc == null ? null : doc.id(),
				name, label.description(), line, old, label.evidence(), label.scope(), memory.id(),
				CollaborationDbUtils.now());
		if (ask) {
			insert(ownerId, ownerType, row);
			return doc;
		}
		String targetId = write(user, row, doc);
		insert(ownerId, ownerType, new Row(row.id(), row.roomId(), row.messageId(), kind, row.action(), APPLIED, targetId,
				name, row.description(), line, old, row.evidence(), row.scope(), memory.id(), row.createdAt()));
		BrainMemoryUtils.moveAway(ownerId, ownerType, memory.id());
		return load(user, kind, targetId);
	}

	private static Map<String, Memory> active(String ownerId, String ownerType) {
		return BrainMemoryUtils.load(ownerId, ownerType, Set.of(BrainMemoryUtils.ACTIVE)).stream()
				.collect(Collectors.toMap(Memory::id, memory -> memory, (a, b) -> a));
	}

	private static List<Map<String, Object>> maps(Object value) {
		return value instanceof List<?> items
				? items.stream().map(ValueUtils::toStringKeyMap).filter(Objects::nonNull).toList()
				: List.of();
	}

	/** The owner's skills their assistant uses, and their notes. */
	private static List<Doc> docs(User user) {
		List<Doc> docs = new ArrayList<>();
		for (String skillId : CollaborationSkills.keepMine(user, BrainProfileUtils.assistantSkills(user))) {
			Doc doc = skillDoc(skillId);
			if (doc != null) {
				docs.add(doc);
			}
		}
		if (CollaborationWikiUtils.exists(user)) {
			for (Map<String, Object> page : CollaborationWikiUtils.notes(user)) {
				docs.add(noteDoc(user, page));
			}
		}
		return docs;
	}

	private static Doc skillDoc(String skillId) {
		try {
			Map<String, Object> skill = CollaborationSkills.describe(skillId);
			return new Doc(SKILL, skillId, String.valueOf(skill.get("name")),
					CollaborationDbUtils.asString(skill.get("description")), CollaborationSkillFiles.instructions(skillId));
		} catch (RuntimeException e) {
			classLogger.warn("Could not read skill {}: {}", skillId, e.getMessage());
			return null;
		}
	}

	private static Doc noteDoc(User user, Map<String, Object> page) {
		String path = String.valueOf(page.get("path"));
		Object body = CollaborationWikiUtils.readPage(user, path).get("content");
		return new Doc(NOTE, path, String.valueOf(page.get("title")), CollaborationDbUtils.asString(page.get("summary")),
				String.valueOf(body));
	}

	// how much of a name the chat mentions
	private static double closeness(Set<String> words, String name) {
		Set<String> own = BrainMemoryUtils.terms(name);
		return own.isEmpty() ? 0 : (double) own.stream().filter(words::contains).count() / own.size();
	}

	// a skill is a project, so its name follows the rule for project names
	static String cleanName(String kind, Object value) {
		String name = oneLine(value);
		return clip(SKILL.equals(kind) ? Utility.toValidName(name) : name, MAX_NAME_CHARS);
	}

	static boolean sameName(String a, String b) {
		Set<String> first = BrainMemoryUtils.terms(a);
		Set<String> second = BrainMemoryUtils.terms(b);
		return !first.isEmpty() && first.equals(second);
	}

	private static String plain(String text) {
		return text.toLowerCase().replaceAll("[^\\p{L}\\p{N}]+", " ").trim();
	}

	// the assistant edits a skill it made itself, and in it only the lines it wrote
	private static boolean mayEdit(String ownerId, String ownerType, Doc doc, String replaces) {
		List<Row> own = rows(ownerId, ownerType, null).stream()
				.filter(row -> SKILL.equals(row.kind()) && doc.id().equals(row.targetId())).toList();
		return own.stream().anyMatch(row -> CREATE.equals(row.action())) && (replaces == null
				|| own.stream().anyMatch(row -> APPLIED.equals(row.status()) && replaces.equals(row.text())));
	}

	// ---- writing ----

	// puts the row's line in its skill or note, making it first when doc is null; returns the target's id
	private static String write(User user, Row row, Doc doc) {
		String reason = "learned from a chat: " + clip(row.text(), 120);
		if (doc == null) {
			if (SKILL.equals(row.kind())) {
				String id = String.valueOf(CollaborationSkills.create(user, row.name(), row.description(), """
						# %s

						## %s

						- %s
						""".formatted(row.name(), SKILL_HEADING, row.text())).get("id"));
				// without the skills the owner has deleted since, which the setting would refuse
				List<String> used = new ArrayList<>(
						CollaborationSkills.keepMine(user, BrainProfileUtils.assistantSkills(user)));
				used.add(id);
				BrainProfileUtils.saveSettings(user, Map.of("assistantSkills", used));
				return id;
			}
			return CollaborationWikiUtils.createNote(user, row.name(), NOTE_HEADING, row.text());
		}
		String body = row.oldText() == null ? null : LearnedLines.replace(doc.body(), row.oldText(), row.text());
		if (body == null) {
			body = LearnedLines.add(doc.body(), SKILL.equals(doc.kind()) ? SKILL_HEADING : NOTE_HEADING, row.text());
		}
		save(user, doc, body, reason);
		return doc.id();
	}

	private static void save(User user, Doc doc, String body, String reason) {
		if (SKILL.equals(doc.kind())) {
			CollaborationSkillFiles.saveInstructions(user, doc.id(), body, reason);
		} else {
			CollaborationWikiUtils.writePage(user, doc.id(), body, "**Update**: `" + doc.id() + "` " + reason);
			CollaborationWikiUtils.snapshot(user, "wiki: " + reason);
		}
	}

	private static Doc load(User user, String kind, String id) {
		if (SKILL.equals(kind)) {
			return CollaborationSkills.isMine(user, id) ? skillDoc(id) : null;
		}
		try {
			Map<String, Object> page = CollaborationWikiUtils.readPage(user, id);
			return new Doc(NOTE, id, String.valueOf(page.get("title")), null, String.valueOf(page.get("content")));
		} catch (IllegalArgumentException e) {
			// the owner deleted it
			return null;
		}
	}

	// ---- what the owner sees and does ----

	/** What the assistant learned, newest first; one chat's when roomId is given. */
	public static Map<String, Object> list(User user, String roomId, int limit, int offset) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		Map<String, String> memories = BrainMemoryUtils
				.load(owner.getValue0(), owner.getValue1(), Set.of(BrainMemoryUtils.ACTIVE, BrainMemoryUtils.SUGGESTED))
				.stream().collect(Collectors.toMap(Memory::id, Memory::state, (a, b) -> a));
		// a memory that moved shows as the line it became
		Set<String> moved = rows(owner.getValue0(), owner.getValue1(), null).stream()
				.filter(row -> !DISMISSED.equals(row.status())).map(Row::memoryId).filter(Objects::nonNull)
				.collect(Collectors.toSet());
		List<Map<String, Object>> all = new ArrayList<>();
		for (Row row : rows(owner.getValue0(), owner.getValue1(), roomId)) {
			String status = row.status();
			if (SORT.equals(row.action()) || (MEMORY.equals(row.kind()) && moved.contains(row.targetId()))) {
				continue;
			}
			if (MEMORY.equals(row.kind())) {
				// the memory page changes these too, so its state decides; one replaced since is history no more
				String state = memories.get(row.targetId());
				status = state == null ? UNDONE : BrainMemoryUtils.ACTIVE.equals(state) ? APPLIED : SUGGESTED;
			}
			Map<String, Object> item = new LinkedHashMap<>();
			item.put("id", row.id());
			item.put("kind", row.kind());
			item.put("action", row.action());
			item.put("status", status);
			item.put("scope", row.scope());
			item.put("targetId", row.targetId());
			item.put("name", row.name());
			item.put("text", row.text());
			item.put("oldText", row.oldText());
			item.put("evidence", row.evidence());
			item.put("roomId", row.roomId());
			item.put("messageId", row.messageId());
			item.put("createdAt", CollaborationDbUtils.toIso(row.createdAt()));
			all.add(item);
		}
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("enabled", enabled());
		out.put("total", all.size());
		int from = Math.min(Math.max(0, offset), all.size());
		out.put("items", all.subList(from, Math.min(from + Math.max(1, limit), all.size())));
		return out;
	}

	/**
	 * Takes one change back, or turns a suggestion down. Only its own line goes; a skill or note it made goes with its
	 * last line. The result names the memories that went with it.
	 */
	public static Map<String, Object> undo(User user, String learningId) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		synchronized (CollaborationDbUtils.ownerLock("learning", ownerId, ownerType)) {
			Row row = find(ownerId, ownerType, learningId);
			if (SUGGESTED.equals(row.status()) && !MEMORY.equals(row.kind())) {
				setStatus(ownerId, ownerType, row.id(), DISMISSED);
				return Map.of("id", row.id(), "status", DISMISSED);
			}
			if (!MEMORY.equals(row.kind()) && !APPLIED.equals(row.status())) {
				throw new IllegalArgumentException("This change is not in use, so there is nothing to undo");
			}
			List<String> forgotten = new ArrayList<>();
			if (MEMORY.equals(row.kind())) {
				forget(user, row.targetId());
				forgotten.add(row.targetId());
			} else {
				Doc doc = load(user, row.kind(), row.targetId());
				if (doc != null) {
					takeBack(user, ownerId, ownerType, row, doc);
				}
				// the memory the line came from goes too, so the rule does not live on there
				if (row.memoryId() != null) {
					BrainMemoryUtils.moveBack(ownerId, ownerType, row.memoryId());
					forget(user, row.memoryId());
					forgotten.add(row.memoryId());
				}
			}
			setStatus(ownerId, ownerType, row.id(), UNDONE);
			return Map.of("id", row.id(), "status", UNDONE, "forgottenMemoryIds", forgotten);
		}
	}

	private static void takeBack(User user, String ownerId, String ownerType, Row row, Doc doc) {
		String body = row.oldText() == null ? LearnedLines.remove(doc.body(), row.text())
				: LearnedLines.replace(doc.body(), row.text(), row.oldText());
		if (body == null) {
			// the line is not there any more: a later change replaced it, or the owner edited it
			if (rows(ownerId, ownerType, null).stream().anyMatch(later -> APPLIED.equals(later.status())
					&& doc.id().equals(later.targetId()) && row.text().equals(later.oldText()))) {
				throw new IllegalArgumentException("A later change replaced this line. Undo that one first");
			}
			return;
		}
		boolean made = rows(ownerId, ownerType, null).stream()
				.anyMatch(first -> CREATE.equals(first.action()) && doc.id().equals(first.targetId()));
		if (made && LearnedLines.items(body).isEmpty()) {
			if (SKILL.equals(doc.kind())) {
				CollaborationSkills.delete(user, doc.id());
				List<String> used = new ArrayList<>(BrainProfileUtils.assistantSkills(user));
				used.remove(doc.id());
				BrainProfileUtils.saveSettings(user, Map.of("assistantSkills", CollaborationSkills.keepMine(user, used)));
			} else {
				CollaborationWikiUtils.deletePage(user, doc.id(), "**Delete**: `" + doc.id() + "` undone by the owner");
				CollaborationWikiUtils.snapshot(user, "wiki: undo " + doc.id());
			}
			return;
		}
		save(user, doc, body, "undone by the owner: " + clip(row.text(), 120));
	}

	private static void forget(User user, String memoryId) {
		try {
			BrainMemoryUtils.resolveMemory(user, memoryId, BrainMemoryUtils.DISMISS);
		} catch (IllegalArgumentException e) {
			// gone or already dismissed on the memory page
			classLogger.debug("Memory {} was not dismissed: {}", memoryId, e.getMessage());
		}
	}

	/** Puts a suggested change in place, or one the owner undid back. */
	public static Map<String, Object> apply(User user, String learningId) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		synchronized (CollaborationDbUtils.ownerLock("learning", ownerId, ownerType)) {
			Row row = find(ownerId, ownerType, learningId);
			if (MEMORY.equals(row.kind())) {
				throw new IllegalArgumentException("Accept or restore a memory on the Memory page");
			}
			if (APPLIED.equals(row.status())) {
				throw new IllegalArgumentException("This change is already in place");
			}
			Doc doc = row.targetId() == null ? null : load(user, row.kind(), row.targetId());
			if (doc == null && !CREATE.equals(row.action())) {
				throw new IllegalArgumentException("The " + row.kind() + " this belonged to was deleted");
			}
			setApplied(ownerId, ownerType, row.id(), row.action(), write(user, row, doc));
			if (row.memoryId() != null) {
				BrainMemoryUtils.moveAway(ownerId, ownerType, row.memoryId());
			}
			return Map.of("id", row.id(), "status", APPLIED);
		}
	}

	// ---- database ----

	private static final String OWNED = " WHERE OWNER_ID = ? AND OWNER_TYPE = ?";

	private static List<Row> rows(String ownerId, String ownerType, String roomId) {
		List<Object> params = new ArrayList<>(List.of(ownerId, ownerType));
		if (roomId != null) {
			params.add(roomId);
		}
		return CollaborationDbUtils.query(
				"SELECT * FROM COLLAB_LEARNING" + OWNED + (roomId == null ? "" : " AND ROOM_ID = ?")
						+ " ORDER BY CREATED_AT DESC, LEARNING_ID",
				rs -> new Row(rs.getString("LEARNING_ID"), rs.getString("ROOM_ID"), rs.getString("MESSAGE_ID"),
						rs.getString("KIND"), rs.getString("ACTION"), rs.getString("STATUS"), rs.getString("TARGET_ID"),
						rs.getString("TARGET_NAME"), CollaborationDbUtils.getString(rs, "DESCRIPTION"),
						CollaborationDbUtils.getString(rs, "TEXT"), CollaborationDbUtils.getString(rs, "OLD_TEXT"),
						CollaborationDbUtils.getString(rs, "EVIDENCE"), rs.getString("SCOPE"), rs.getString("MEMORY_ID"),
						rs.getTimestamp("CREATED_AT")),
				params.toArray());
	}

	private static Row find(String ownerId, String ownerType, String learningId) {
		return rows(ownerId, ownerType, null).stream().filter(row -> row.id().equals(learningId)).findFirst()
				.orElseThrow(() -> new IllegalArgumentException("Nothing learned has the id " + learningId));
	}

	private static void insert(String ownerId, String ownerType, Row row) {
		CollaborationDbUtils.update(
				"INSERT INTO COLLAB_LEARNING (OWNER_ID, OWNER_TYPE, LEARNING_ID, ROOM_ID, MESSAGE_ID, KIND, ACTION, "
						+ "STATUS, TARGET_ID, TARGET_NAME, DESCRIPTION, TEXT, OLD_TEXT, EVIDENCE, SCOPE, "
						+ "MEMORY_ID, CREATED_AT, UPDATED_AT) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
				ownerId, ownerType, row.id(), row.roomId(), row.messageId(), row.kind(), row.action(), row.status(),
				row.targetId(), row.name(), row.description(), row.text(), row.oldText(), row.evidence(),
				row.scope(), row.memoryId(), row.createdAt(), row.createdAt());
	}

	private static void setStatus(String ownerId, String ownerType, String id, String status) {
		CollaborationDbUtils.update("UPDATE COLLAB_LEARNING SET STATUS = ?, UPDATED_AT = ?" + OWNED + " AND LEARNING_ID = ?",
				status, CollaborationDbUtils.now(), ownerId, ownerType, id);
	}

	private static void setApplied(String ownerId, String ownerType, String id, String action, String targetId) {
		CollaborationDbUtils.update("UPDATE COLLAB_LEARNING SET STATUS = ?, ACTION = ?, TARGET_ID = ?, UPDATED_AT = ?"
				+ OWNED + " AND LEARNING_ID = ?", APPLIED, action, targetId, CollaborationDbUtils.now(), ownerId, ownerType,
				id);
	}

	// ---- helpers ----

	private static String oneLine(Object value) {
		return value == null ? "" : String.valueOf(value).replaceAll("\\s+", " ").trim();
	}

	private static String clip(String text, int max) {
		return text.length() > max ? text.substring(0, max).trim() : text;
	}
}
