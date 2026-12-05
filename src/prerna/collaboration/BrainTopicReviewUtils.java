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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;

/** Owner-scoped, resumable topic setup. Draft writes and apply receipts use optimistic revisions. */
public final class BrainTopicReviewUtils {
	private static final Logger classLogger = LogManager.getLogger(BrainTopicReviewUtils.class);
	// topics whose conversations are found at once when the owner listed their work up front
	private static final int FIND_LANES = 15;
	private static final long WAIT_FOR_MAIL_MS = 15 * 60 * 1000L;
	private static final int MAX_TOPICS = 100;
	public static final String MAP_KIND = "topic_map";
	private static final String COLUMNS = "REVIEW_ID, REVISION, DRAFT_JSON, APPLIED_REVISION, RESULT_JSON, "
			+ "FILING_JOB_ID, UPDATED_AT";
	private static final Pattern BROWSER_SPACE = Pattern
			.compile("^[\\s\\p{Zs}\\u2028\\u2029\\uFEFF]+|[\\s\\p{Zs}\\u2028\\u2029\\uFEFF]+\\z");

	private BrainTopicReviewUtils() {
	}

	private static void requireBrainEnabled() {
		if (!CollaborationUtils.brainEnabled()) {
			throw new IllegalArgumentException("Topic review is off in live mode.");
		}
	}

	/** Read without generating suggestions or changing topic profiles. */
	public static Map<String, Object> get(User user) {
		if (!CollaborationUtils.brainEnabled()) {
			return envelope(user, null);
		}
		var owner = CollaborationDbUtils.ownerOf(user);
		Map<String, Object> review = read(owner.getValue0(), owner.getValue1(), false);
		if (review != null) {
			Map<String, Object> draft = map(review.get("draft"));
			BrainTopicReviewProfiles.initialize(owner.getValue0(), owner.getValue1(), draft);
			review.put("draft", draft);
		}
		return envelope(user, review);
	}

	/** Optional contextual suggestions. The model runs outside the transaction; no draft or room is changed. */
	public static Map<String, Object> suggestOrganization(User user, String reviewId, int revision) {
		requireBrainEnabled();
		var owner = CollaborationDbUtils.ownerOf(user);
		Map<String, Object> context = new LinkedHashMap<>();
		CollaborationDbUtils.batch(conn -> {
			Map<String, Object> review = requireReview(owner.getValue0(), owner.getValue1(), reviewId, true);
			requireRevision(review, revision);
			BrainTopicReviewProfiles.validate(owner.getValue0(), owner.getValue1(), map(review.get("draft")));
			context.putAll(BrainTopicReviewAssistant.context(owner.getValue0(), owner.getValue1(), review));
		});
		Map<String, Object> result = new LinkedHashMap<>(BrainTopicReviewAssistant.ask(user, context));
		requireRevision(requireReview(owner.getValue0(), owner.getValue1(), reviewId, false), revision);
		result.put("reviewId", reviewId);
		result.put("revision", revision);
		return result;
	}

	/** The owner's words as drafts of the topics to set up, one per line they wrote. Read-only. */
	public static Map<String, Object> startBuild(User user, String reviewId, int revision, String text) {
		requireBrainEnabled();
		String words = text(text, "What you wrote", 6000).trim();
		if (words.isEmpty()) throw new IllegalArgumentException("Write the topics you want to set up");
		var owner = CollaborationDbUtils.ownerOf(user);
		Map<String, Object> review = requireReview(owner.getValue0(), owner.getValue1(), reviewId, false);
		requireRevision(review, revision);
		Map<String, Object> result = new LinkedHashMap<>(BrainTopicBuilder.start(user, owner.getValue0(), owner.getValue1(), review, words));
		result.put("reviewId", reviewId);
		result.put("revision", revision);
		return result;
	}

	/** The conversations that fit a topic being set up, best first, for the owner to keep or turn down. Read-only. */
	public static Map<String, Object> findThreads(User user, String reviewId, int revision, Map<String, Object> profile) {
		requireBrainEnabled();
		var owner = CollaborationDbUtils.ownerOf(user);
		Map<String, Object> review = requireReview(owner.getValue0(), owner.getValue1(), reviewId, false);
		requireRevision(review, revision);
		Map<String, Object> result = new LinkedHashMap<>(BrainTopicBuilder.find(user, owner.getValue0(), owner.getValue1(), review, profile));
		result.put("reviewId", reviewId);
		result.put("revision", revision);
		return result;
	}

	/** How many of the owner's conversations involve these people, for a live count while shaping a topic. */
	public static Map<String, Object> reach(User user, Object people) {
		requireBrainEnabled();
		List<String> ids = strings(people);
		if (ids.size() > 60) throw new IllegalArgumentException("Count at most 60 people at a time");
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("threads", 0);
		result.put("together", 0);
		result.put("samples", List.of());
		if (ids.isEmpty()) return result;
		var owner = CollaborationDbUtils.ownerOf(user);
		List<Object> params = new ArrayList<>(List.of(owner.getValue0(), owner.getValue1(), true, false));
		params.addAll(ids);
		String matched = "SELECT p.THREAD_ID, COUNT(DISTINCT p.PERSON_ID) AS PEOPLE FROM BRAIN_THREAD t JOIN BRAIN_THREAD_PARTICIPANT p "
				+ "ON p.OWNER_ID = t.OWNER_ID AND p.OWNER_TYPE = t.OWNER_TYPE AND p.THREAD_ID = t.THREAD_ID "
				+ "WHERE t.OWNER_ID = ? AND t.OWNER_TYPE = ? AND (t.AUTOMATED IS NULL OR t.AUTOMATED <> ?) "
				+ "AND (p.INCLUDED IS NULL OR p.INCLUDED <> ?) AND p.PERSON_ID IN (" + CollaborationDbUtils.placeholders(ids.size()) + ") "
				+ "GROUP BY p.THREAD_ID";
		result.put("threads", CollaborationDbUtils.count("SELECT COUNT(*) FROM (" + matched + ") m", params.toArray()));
		int least = Math.min(2, ids.size());
		result.put("together", CollaborationDbUtils.count("SELECT COUNT(*) FROM (" + matched + ") m WHERE m.PEOPLE >= " + least, params.toArray()));
		// recent examples, preferring conversations with more of these people
		result.put("samples", CollaborationDbUtils.query(CollaborationDbUtils.page("SELECT t.SUBJECT, m.PEOPLE, t.LAST_MESSAGE_AT FROM ("
				+ matched + ") m JOIN BRAIN_THREAD t ON t.OWNER_ID = ? AND t.OWNER_TYPE = ? AND t.THREAD_ID = m.THREAD_ID "
				+ "ORDER BY m.PEOPLE DESC, t.LAST_MESSAGE_AT DESC", 3, 0), rs -> Objects.toString(rs.getString(1), "Untitled conversation"),
				concat(params, owner.getValue0(), owner.getValue1()).toArray()));
		return result;
	}

	private static List<Object> concat(List<Object> params, Object... more) {
		List<Object> out = new ArrayList<>(params);
		out.addAll(List.of(more));
		return out;
	}

	/** Preview the exact impact for manually chosen groups or assistant proposals. */
	public static Map<String, Object> previewOrganization(User user, String reviewId, int revision, Object groups) {
		requireBrainEnabled();
		var owner = CollaborationDbUtils.ownerOf(user);
		List<Map<String, Object>> requested = BrainTopicReviewStructure.groups(groups);
		Map<String, Object> result = new LinkedHashMap<>();
		CollaborationDbUtils.batch(conn -> {
			Map<String, Object> review = requireReview(owner.getValue0(), owner.getValue1(), reviewId, true);
			requireRevision(review, revision);
			BrainTopicReviewProfiles.validate(owner.getValue0(), owner.getValue1(), map(review.get("draft")));
			result.putAll(BrainTopicReviewStructure.preview(conn, owner.getValue0(), owner.getValue1(), review, requested));
		});
		return result;
	}

	/** Read bounded real metadata without applying the suggestion's provisional membership. */
	public static Map<String, Object> evidence(User user, String reviewId, int revision, String topicKey,
			String query, int offset, int limit) {
		requireBrainEnabled();
		var owner = CollaborationDbUtils.ownerOf(user);
		Map<String, Object> result = new LinkedHashMap<>();
		CollaborationDbUtils.batch(conn -> {
			Map<String, Object> review = requireReview(owner.getValue0(), owner.getValue1(), reviewId, true);
			requireRevision(review, revision);
			result.putAll(BrainTopicReviewEvidence.list(owner.getValue0(), owner.getValue1(), review, topicKey, query, offset, limit));
		});
		return result;
	}

	/** One revision-checked, idempotent draft correction; profiles and real links wait for final apply. */
	public static Map<String, Object> change(User user, String reviewId, int revision, String operationId,
			Map<String, Object> operation) {
		requireBrainEnabled();
		if (revision < 1) {
			throw conflict();
		}
		BrainTopicReviewOperations.text(operationId, "Operation ID", 100);
		Map<String, Object> request = BrainTopicReviewOperations.request(operation);
		var owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		synchronized (CollaborationDbUtils.ownerLock("topic-onboarding", ownerId, ownerType)) {
			CollaborationDbUtils.batch(conn -> {
				Map<String, Object> current = requireReview(ownerId, ownerType, reviewId, true);
				if (BrainTopicReviewOperations.wasApplied(map(current.get("draft")), operationId, request)) {
					if (revision > integer(current.get("revision"))) {
						throw conflict();
					}
					return;
				}
				requireRevision(current, revision);
				BrainTopicReviewOperations.change(conn, ownerId, ownerType, current, operationId, request);
				int updated = CollaborationDbUtils.update("UPDATE BRAIN_TOPIC_REVIEW SET DRAFT_JSON = ?, REVISION = ?, "
						+ "UPDATED_AT = ? WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND REVIEW_ID = ? AND REVISION = ?",
						CollaborationDbUtils.toJson(current.get("draft")), revision + 1, CollaborationDbUtils.now(),
						ownerId, ownerType, reviewId, revision);
				if (updated != 1) {
					throw conflict();
				}
			});
			return envelope(user, read(ownerId, ownerType, false));
		}
	}

	/** Initialize once, or resume the same draft. Generation is outside the database transaction. */
	/** The review draft, or the job building it: the topic map is made once, in the background. */
	public static Map<String, Object> start(User user) {
		requireBrainEnabled();
		var owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		synchronized (CollaborationDbUtils.ownerLock("topic-onboarding", ownerId, ownerType)) {
			Map<String, Object> existing = read(ownerId, ownerType, false);
			// an untouched first draft whose suggestions failed (e.g. not signed in yet) is generated again, once the
			// owner has been shown why: the page calls this when the job ends, and again on Retry
			if (existing != null && integer(existing.get("revision")) == 1 && existing.get("appliedRevision") == null
					&& !Objects.toString(map(existing.get("draft")).get("modelError"), "").isEmpty()
					&& Boolean.TRUE.equals(map(existing.get("draft")).get("modelErrorShown"))) {
				CollaborationDbUtils.update("DELETE FROM BRAIN_TOPIC_REVIEW WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
						+ "AND REVIEW_ID = ? AND REVISION = 1", ownerId, ownerType, existing.get("id"));
				existing = null;
			}
			Map<String, Object> current = existing;
			if (current != null) {
				CollaborationDbUtils.batch(conn -> {
					Map<String, Object> locked = requireReview(ownerId, ownerType, (String) current.get("id"), true);
					Map<String, Object> draft = map(locked.get("draft"));
					BrainTopicReviewProfiles.initialize(ownerId, ownerType, draft);
					if (!Objects.toString(draft.get("modelError"), "").isEmpty()) {
						draft.put("modelErrorShown", true);
					}
					CollaborationDbUtils.update("UPDATE BRAIN_TOPIC_REVIEW SET DRAFT_JSON = ? WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND REVIEW_ID = ?",
							CollaborationDbUtils.toJson(draft), ownerId, ownerType, locked.get("id"));
				});
				return envelope(user, read(ownerId, ownerType, false));
			}
		}
		return Map.of("exists", false, "pending", true, "job", startMap(user));
	}

	/** Start (or join) the job that builds the first draft; after a sort it runs on its own. */
	public static Map<String, Object> startMap(User user) {
		requireBrainEnabled();
		var owner = CollaborationDbUtils.ownerOf(user);
		return CollaborationJobUtils.start(owner.getValue0(), owner.getValue1(), MAP_KIND, Map.of(),
				job -> build(user, job));
	}

	/** After the onboarding sort: build the topic map while the owner looks at the sorted mail. */
	public static void prepare(User user) {
		if (!CollaborationUtils.brainEnabled()) {
			return;
		}
		var owner = CollaborationDbUtils.ownerOf(user);
		if (read(owner.getValue0(), owner.getValue1(), false) == null) {
			startMap(user);
		}
	}

	// suggestions, then broad areas over them, then the first draft
	private static void build(User user, CollaborationJobUtils.Job job) {
		var owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		// a mail sync (one runs after every server start) must finish first; wait for it rather than fail
		long until = System.currentTimeMillis() + WAIT_FOR_MAIL_MS;
		while (CollaborationJobUtils.anyRunning(ownerId, ownerType, MAP_KIND) && System.currentTimeMillis() < until) {
			job.step("waiting", 1);
			try {
				Thread.sleep(3000);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				break;
			}
		}
		job.step("reading", 2);
		Map<String, Object> suggestions = BrainTopicSuggest.topics(user, false, job);
		List<Map<String, Object>> topics = new ArrayList<>();
		for (Map<String, Object> suggestion : maps(suggestions.get("topics"))) {
			String id = text(suggestion.get("id"), "topic id", 50);
			Map<String, Object> saved = BrainTopicUtils.getTopic(ownerId, ownerType, id);
			Map<String, Object> topic = new LinkedHashMap<>(suggestion);
			topic.put("key", id);
			topic.put("keep", Boolean.TRUE.equals(suggestion.get("suggested")));
			topic.put("description", Objects.toString(saved.get("description"), ""));
			// Suggested short names are automatic. An explicit alias in an accepted topic is retained.
			String shortName = Objects.toString(saved.get("short"), "");
			topic.put("short", !BrainTopicUtils.SUGGESTED.equals(saved.get("status"))
					&& !shortName.equals(saved.get("name")) ? shortName : "");
			topic.put("removedPeople", List.of());
			topic.put("accepted", !BrainTopicUtils.SUGGESTED.equals(saved.get("status")));
			topics.add(topic);
		}
		Map<String, Object> draft = new LinkedHashMap<>();
		List<Map<String, Object>> fresh = topics.stream().filter(topic -> !Boolean.TRUE.equals(topic.get("accepted"))).toList();
		if (!fresh.isEmpty()) {
			job.step("areas", 80);
			List<BrainTopicAreas.Topic> named = fresh.stream().map(topic -> new BrainTopicAreas.Topic(
					(String) topic.get("name"), nullableText(topic.get("about")),
					BrainTopicReviewEvidence.strings(topic.get("threadIds")).size(),
					BrainTopicReviewEvidence.strings(topic.get("folders")).stream().findFirst().orElse(null))).toList();
			String engineId = BrainTopicModel.engine(user);
			List<BrainTopicAreas.Area> grouped = engineId == null ? BrainTopicAreas.single(named)
					: BrainTopicAreas.group(BrainTopicOnboarding.caller(user, engineId), named);
			List<Map<String, Object>> areas = BrainTopicReviewAreas.build(fresh, grouped);
			job.count("areas", areas.stream().map(area -> area.get("name")).toList());
			draft.put("areas", areas);
		}
		draft.put("topics", topics);
		draft.put("modelError", Objects.toString(suggestions.get("modelError"), ""));
		// the owner's own words come first: one card per line, its conversations already found
		String context = BrainProfileUtils.workContext(ownerId, ownerType);
		if (!context.isEmpty()) {
			draft.put("guidance", context);
			if (BrainTopicModel.engine(user) != null) draft.put("prebuilt", prebuild(user, ownerId, ownerType, draft, context, job));
		}
		job.step("saving", 95);
		synchronized (CollaborationDbUtils.ownerLock("topic-onboarding", ownerId, ownerType)) {
			// a draft made meanwhile wins; this map is dropped
			if (read(ownerId, ownerType, false) != null) {
				return;
			}
			BrainTopicReviewProfiles.initialize(ownerId, ownerType, draft);
			Timestamp now = CollaborationDbUtils.now();
			CollaborationDbUtils.update("INSERT INTO BRAIN_TOPIC_REVIEW (OWNER_ID, OWNER_TYPE, REVIEW_ID, REVISION, "
					+ "DRAFT_JSON, CREATED_AT, UPDATED_AT) VALUES (?, ?, ?, ?, ?, ?, ?)", ownerId, ownerType,
					UUID.randomUUID().toString(), 1, CollaborationDbUtils.toJson(draft), now, now);
		}
	}

	/** Keep an area's topics separate (split) or as one topic again. */
	// cards the builder opens with; a line whose search fails is found again when its card opens
	private static Map<String, Object> prebuild(User user, String ownerId, String ownerType, Map<String, Object> draft,
			String context, CollaborationJobUtils.Job job) {
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("text", context);
		Map<String, Object> review = Map.of("draft", draft);
		List<Map<String, Object>> cards;
		try {
			job.step("drafting", 84);
			Map<String, Object> started = BrainTopicBuilder.start(user, ownerId, ownerType, review, context);
			cards = maps(started.get("topics"));
			out.put("reply", Objects.toString(started.get("reply"), ""));
		} catch (RuntimeException e) {
			classLogger.warn("Could not draft topics from the owner's work context", e);
			out.put("error", e instanceof IllegalArgumentException ? e.getMessage() : "Brain could not draft your topics. Try again.");
			out.put("topics", List.of());
			return out;
		}
		job.count("topics", cards.size());
		job.count("topicsFound", 0);
		job.step("finding", 86);
		AtomicInteger done = new AtomicInteger();
		List<Map<String, Object>> rows = new ArrayList<>();
		ExecutorService lanes = Executors.newFixedThreadPool(Math.max(1, Math.min(FIND_LANES, cards.size())));
		try {
			List<Future<Map<String, Object>>> finds = new ArrayList<>();
			for (Map<String, Object> card : cards) {
				Map<String, Object> profile = new LinkedHashMap<>();
				profile.put("name", card.get("name"));
				profile.put("description", card.get("description"));
				profile.put("clues", card.get("clues"));
				profile.put("people", maps(card.get("people")).stream().map(person -> person.get("id")).toList());
				profile.put("suggestionKeys", maps(card.get("suggestions")).stream().map(row -> row.get("key")).toList());
				// the owner's other lines, so a conversation that fits one of them better is not pre-ticked here
				profile.put("otherTopics", cards.stream().filter(other -> other != card).map(other -> Map.of(
						"name", Objects.toString(other.get("name"), ""), "description", Objects.toString(other.get("description"), ""),
						"clues", other.get("clues") == null ? List.of() : other.get("clues"))).toList());
				finds.add(lanes.submit(() -> {
					try {
						return BrainTopicBuilder.find(user, ownerId, ownerType, review, profile);
					} finally {
						job.count("topicsFound", done.incrementAndGet());
						job.tick("finding", 86 + 8 * done.get() / cards.size());
					}
				}));
			}
			for (int i = 0; i < cards.size(); i++) {
				Map<String, Object> row = new LinkedHashMap<>();
				row.put("draft", cards.get(i));
				try {
					row.put("found", finds.get(i).get());
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					row.put("found", null);
				} catch (Exception e) {
					classLogger.warn("Could not find conversations for a topic from the owner's work context", e);
					row.put("found", null);
				}
				rows.add(row);
			}
		} finally {
			lanes.shutdownNow();
		}
		out.put("topics", rows);
		return out;
	}

	public static Map<String, Object> area(User user, String reviewId, int revision, String areaKey, boolean split) {
		requireBrainEnabled();
		var owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		synchronized (CollaborationDbUtils.ownerLock("topic-onboarding", ownerId, ownerType)) {
			CollaborationDbUtils.batch(conn -> {
				Map<String, Object> current = requireReview(ownerId, ownerType, reviewId, true);
				requireRevision(current, revision);
				Map<String, Object> draft = map(current.get("draft"));
				List<Map<String, Object>> areas = maps(draft.get("areas"));
				Map<String, Object> area = areas.stream().filter(entry -> Objects.equals(areaKey, entry.get("key")))
						.findFirst().orElseThrow(() -> new IllegalArgumentException("Area not found"));
				if (BrainTopicReviewEvidence.strings(area.get("topicKeys")).size() < 2 || split == Boolean.TRUE.equals(area.get("split"))) {
					return;
				}
				List<Map<String, Object>> topics = maps(draft.get("topics"));
				if (BrainTopicReviewEvidence.strings(area.get("topicKeys")).stream().anyMatch(key -> topics.stream().anyMatch(topic ->
						key.equals(topic.get("key")) && Boolean.TRUE.equals(topic.get("accepted"))))) {
					throw new IllegalArgumentException("A saved topic cannot be regrouped here");
				}
				List<Map<String, Object>> corrections = maps(draft.get("corrections"));
				draft.put("corrections", split ? BrainTopicReviewAreas.split(topics, corrections, area)
						: BrainTopicReviewAreas.join(topics, corrections, area));
				draft.put("topics", topics);
				draft.put("areas", areas);
				int updated = CollaborationDbUtils.update("UPDATE BRAIN_TOPIC_REVIEW SET DRAFT_JSON = ?, "
						+ "REVISION = ?, UPDATED_AT = ? WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND REVIEW_ID = ? "
						+ "AND REVISION = ?", CollaborationDbUtils.toJson(draft), revision + 1,
						CollaborationDbUtils.now(), ownerId, ownerType, reviewId, revision);
				if (updated != 1) {
					throw conflict();
				}
			});
			return envelope(user, read(ownerId, ownerType, false));
		}
	}

	/** Save editable profile fields only; source evidence and persisted topic IDs remain server-owned. */
	public static Map<String, Object> save(User user, String reviewId, int revision, Map<String, Object> changes) {
		requireBrainEnabled();
		if (revision < 1) {
			throw conflict();
		}
		var owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		synchronized (CollaborationDbUtils.ownerLock("topic-onboarding", ownerId, ownerType)) {
			CollaborationDbUtils.batch(conn -> {
				Map<String, Object> current = requireReview(ownerId, ownerType, reviewId, true);
				Map<String, Object> draft = map(current.get("draft"));
				BrainTopicReviewProfiles.initialize(ownerId, ownerType, draft);
				List<Map<String, Object>> topics = normalize(ownerId, ownerType, changes.get("topics"), maps(draft.get("topics")));
				String guidance = changes.containsKey("guidance") ? text(changes.get("guidance"), "Work context", 6000) : Objects.toString(draft.get("guidance"), "");
				String granularity = changes.containsKey("granularity") ? text(changes.get("granularity"), "Topic detail", 20) : Objects.toString(draft.get("granularity"), "broad");
				if (!Set.of("broad", "projects", "detailed").contains(granularity)) throw new IllegalArgumentException("Choose broad, projects or detailed topic grouping");
				// A retry after a committed-but-lost response is a no-op when the complete draft agrees.
				if (topics.equals(maps(draft.get("topics"))) && Objects.equals(guidance, draft.get("guidance"))
						&& Objects.equals(granularity, draft.get("granularity"))) {
					if (revision > integer(current.get("revision"))) {
						throw conflict();
					}
					return;
				}
				requireRevision(current, revision);
				draft.put("topics", topics);
				draft.put("guidance", guidance);
				draft.put("granularity", granularity);
				int updated = CollaborationDbUtils.update("UPDATE BRAIN_TOPIC_REVIEW SET DRAFT_JSON = ?, "
						+ "REVISION = ?, UPDATED_AT = ? WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND REVIEW_ID = ? "
						+ "AND REVISION = ?", CollaborationDbUtils.toJson(draft), revision + 1,
						CollaborationDbUtils.now(), ownerId, ownerType, reviewId, revision);
				if (updated != 1) {
					throw conflict();
				}
			});
			return envelope(user, read(ownerId, ownerType, false));
		}
	}

	/** Atomically keep/edit/create/remove topics, record their IDs, then start or resume exact filing. */
	public static Map<String, Object> apply(User user, String reviewId, int revision, boolean retryFiling) {
		requireBrainEnabled();
		var owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		synchronized (CollaborationDbUtils.ownerLock("topic-onboarding", ownerId, ownerType)) {
			synchronized (CollaborationDbUtils.ownerLock("job", ownerId, ownerType)) {
				CollaborationDbUtils.batch(conn -> {
					Map<String, Object> current = requireReview(ownerId, ownerType, reviewId, true);
					requireRevision(current, revision);
					if (Objects.equals(current.get("appliedRevision"), revision)) {
						return;
					}
					if (CollaborationJobUtils.anyRunning(ownerId, ownerType)) {
						throw new IllegalArgumentException("Import or sorting is still running. Your review draft is saved; try again after it finishes.");
					}
					Map<String, Object> draft = map(current.get("draft"));
					discardDroppedBuildCorrections(draft);
					BrainTopicReviewProfiles.initialize(ownerId, ownerType, draft);
					current.put("draft", draft);
					BrainTopicReviewProfiles.validate(ownerId, ownerType, draft);
					BrainTopicReviewStructure.validateApply(conn, ownerId, ownerType, current);
					BrainTopicReviewOperations.validateApply(ownerId, ownerType, current);
					List<Map<String, Object>> topics = maps(draft.get("topics"));
					// the parts of an area the owner skipped are skipped with it, not merged
					for (Map<String, Object> topic : topics) {
						if (topic.get("mergedIntoKey") instanceof String into && topics.stream().noneMatch(target ->
								into.equals(target.get("key")) && Boolean.TRUE.equals(target.get("keep")))) {
							topic.remove("mergedIntoKey");
						}
					}
					List<Map<String, Object>> kept = new ArrayList<>();
					List<String> skipped = new ArrayList<>();
					for (Map<String, Object> topic : topics) {
						String topicId = nullableText(topic.get("id"));
						if (!Boolean.TRUE.equals(topic.get("keep"))) {
							if (topic.get("mergedIntoKey") != null) continue;
							if (topicId != null) {
								if (!BrainTopicUtils.SUGGESTED.equals(BrainTopicUtils.requireTopic(ownerId, ownerType, topicId))) {
									throw new IllegalArgumentException("This topic is already saved. Manage its removal from Topics instead of skipping it in onboarding.");
								}
								BrainTopicUtils.deleteTopic(user, topicId);
								topic.put("id", null);
								skipped.add(topicId);
							}
							continue;
						}
						String name = browserTrim(text(topic.get("name"), "Topic name", 255));
						if (name.isEmpty()) {
							throw new IllegalArgumentException("Every kept topic needs a name");
						}
						String alias = browserTrim(text(topic.get("short"), "Short label", 255));
						Map<String, Object> edit = new LinkedHashMap<>();
						if (topicId != null) {
							edit.put("id", topicId);
						}
						edit.put("name", name);
						edit.put("short", alias.isEmpty() ? name : alias);
						edit.put("description", browserTrim(text(topic.get("description"), "Description", 12000)));
						edit.put("keywords", BrainTopicReviewProfiles.terms(trimClueLines(topic.get("terms"))));
						// no status: saving makes a new or suggested topic active and leaves one the owner archived
						if (topicId == null && nullableText(topic.get("kind")) != null) {
							edit.put("kind", topic.get("kind"));
							edit.put("accountId", topic.get("accountId"));
						}
						Map<String, Object> saved = BrainTopicUtils.saveTopic(user, edit);
						String savedId = (String) saved.get("id");
						if (topicId == null) {
							for (Map<String, Object> person : maps(topic.get("people"))) {
								BrainTopicUtils.setTopicPerson(user, savedId, (String) person.get("id"), BrainTopicUtils.SUGGESTED, null);
							}
						}
						for (String personId : strings(topic.get("removedPeople"))) {
							BrainTopicUtils.setTopicPerson(user, savedId, personId, BrainTopicUtils.REMOVED, null);
						}
						for (String personId : strings(topic.get("appliedRemovedPeople"))) {
							if (!strings(topic.get("removedPeople")).contains(personId)) {
								BrainTopicUtils.setTopicPerson(user, savedId, personId, BrainTopicUtils.SUGGESTED, null);
							}
						}
						topic.put("appliedRemovedPeople", strings(topic.get("removedPeople")));
						// an addition the owner took back after an earlier apply is removed, not left behind
						for (String personId : strings(topic.get("appliedAddedPeople"))) {
							if (!strings(topic.get("addedPeople")).contains(personId)) {
								BrainTopicUtils.setTopicPerson(user, savedId, personId, BrainTopicUtils.REMOVED, null);
							}
						}
						topic.put("appliedAddedPeople", strings(topic.get("addedPeople")));
						BrainMailFolders.fileFrom(ownerId, ownerType, savedId, BrainTopicReviewEvidence.strings(topic.get("folderIds")),
								Boolean.TRUE.equals(topic.get("fileFromFolder")));
						topic.put("accepted", true);
						topic.put("id", savedId);
						topic.put("name", saved.get("name"));
						topic.put("description", Objects.toString(saved.get("description"), ""));
						Map<String, Object> receipt = new LinkedHashMap<>();
						for (String field : List.of("id", "name", "short", "description")) {
							receipt.put(field, Objects.toString(saved.get(field), ""));
						}
						receipt.put("key", topic.get("key"));
						kept.add(receipt);
					}
					draft.put("topics", topics);
					List<Map<String, Object>> merges = BrainTopicReviewStructure.apply(user, draft);
					// The retained owner's profile and clues win over the merge helper's keyword union.
					for (Map<String, Object> topic : maps(draft.get("topics"))) {
						if (!Boolean.TRUE.equals(topic.get("keep"))) continue;
						String id = BrainTopicReviewProfiles.id(topic);
						Map<String, Object> saved = BrainTopicUtils.saveTopic(user, Map.of("id", id, "keywords", BrainTopicReviewProfiles.terms(trimClueLines(topic.get("terms")))));
						for (String personId : strings(topic.get("removedPeople"))) BrainTopicUtils.setTopicPerson(user, id, personId, BrainTopicUtils.REMOVED, null);
						for (String personId : strings(topic.get("addedPeople"))) BrainTopicUtils.setTopicPerson(user, id, personId, BrainTopicUtils.MEMBER, null);
						BrainTopicReviewProfiles.accept(ownerId, ownerType, topic);
						Map<String, Object> receipt = kept.stream().filter(row -> Objects.equals(row.get("key"), topic.get("key"))).findFirst().orElseThrow();
						receipt.put("keywords", saved.get("keywords"));
					}
					List<Map<String, Object>> corrections = BrainTopicReviewOperations.apply(user, ownerId, ownerType, draft, kept);
					// maps() returns copies; retain the refreshed profile bases in the durable draft.
					List<Map<String, Object>> finalTopics = maps(draft.get("topics"));
					finalTopics.forEach(topic -> BrainTopicReviewProfiles.accept(ownerId, ownerType, topic));
					draft.put("topics", finalTopics);
					Map<String, Object> result = Map.of("topics", kept, "skipped", skipped, "corrections", corrections, "merges", merges);
					int updated = CollaborationDbUtils.update("UPDATE BRAIN_TOPIC_REVIEW SET DRAFT_JSON = ?, "
							+ "APPLIED_REVISION = ?, RESULT_JSON = ?, FILING_JOB_ID = NULL, UPDATED_AT = ? "
							+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND REVIEW_ID = ? AND REVISION = ?",
							CollaborationDbUtils.toJson(draft), revision, CollaborationDbUtils.toJson(result),
							CollaborationDbUtils.now(), ownerId, ownerType, reviewId, revision);
					if (updated != 1) {
						throw conflict();
					}
				});
				Map<String, Object> current = requireReview(ownerId, ownerType, reviewId, false);
				if (!maps(map(current.get("result")).get("topics")).isEmpty()) {
					startFiling(user, ownerId, ownerType, current, retryFiling);
				}
				return envelope(user, read(ownerId, ownerType, false));
			}
		}
	}

	private static void startFiling(User user, String ownerId, String ownerType, Map<String, Object> review,
			boolean retry) {
		String reviewId = (String) review.get("id");
		int revision = integer(review.get("revision"));
		String jobId = nullableText(review.get("filingJobId"));
		if (jobId == null && !retry) {
			// Recover a crash between enqueuing the job and storing its ID in the receipt.
			for (Map<String, Object> candidate : CollaborationDbUtils.query(
					"SELECT JOB_ID, PARAMS_JSON FROM COLLAB_JOB WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND KIND = ? "
							+ "ORDER BY STARTED_AT DESC, JOB_ID DESC", rs -> Map.of("id", rs.getString("JOB_ID"), "params",
							CollaborationDbUtils.parseMap(CollaborationDbUtils.getString(rs, "PARAMS_JSON"))), ownerId, ownerType,
					BrainThreadClassifier.JOB_KIND)) {
				Map<String, Object> params = map(candidate.get("params"));
				if (reviewId.equals(params.get("reviewId")) && integer(params.get("reviewRevision")) == revision) {
					jobId = (String) candidate.get("id");
					break;
				}
			}
		}
		Map<String, Object> job = jobId == null ? null : CollaborationJobUtils.get(user, jobId);
		if (job != null) {
			Map<String, Object> params = map(job.get("params"));
			if (!"topics".equals(params.get("mode")) || !reviewId.equals(params.get("reviewId"))
					|| integer(params.get("reviewRevision")) != revision) {
				job = null;
			}
		}
		if (job != null && (!retry || CollaborationJobUtils.RUNNING.equals(job.get("status"))
				|| (CollaborationJobUtils.DONE.equals(job.get("status")) && integer(map(job.get("counts")).get("errors")) == 0))) {
			storeJob(ownerId, ownerType, reviewId, revision, jobId);
			return;
		}
		if (CollaborationJobUtils.anyRunning(ownerId, ownerType)) {
			throw new IllegalArgumentException("Your topics are saved. Another import or sort is running; retry filing after it finishes.");
		}
		job = BrainThreadClassifier.startTopics(user, Map.of("reviewId", reviewId, "reviewRevision", revision));
		Map<String, Object> params = map(job.get("params"));
		if (!"topics".equals(params.get("mode")) || !reviewId.equals(params.get("reviewId"))
				|| integer(params.get("reviewRevision")) != revision) {
			throw new IllegalStateException("Your topics are saved, but their filing job could not be started. Retry filing.");
		}
		storeJob(ownerId, ownerType, reviewId, revision, (String) job.get("id"));
	}

	private static void storeJob(String ownerId, String ownerType, String reviewId, int revision, String jobId) {
		CollaborationDbUtils.update("UPDATE BRAIN_TOPIC_REVIEW SET FILING_JOB_ID = ?, UPDATED_AT = ? "
				+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND REVIEW_ID = ? AND APPLIED_REVISION = ?", jobId,
				CollaborationDbUtils.now(), ownerId, ownerType, reviewId, revision);
	}

	/** A skipped builder card contributes no links, rejections, or exclusive version checks to final filing. */
	static void discardDroppedBuildCorrections(Map<String, Object> draft) {
		Set<String> dropped = new HashSet<>();
		for (Map<String, Object> topic : maps(draft.get("topics"))) {
			if (Boolean.TRUE.equals(topic.get("built")) && Boolean.FALSE.equals(topic.get("keep"))
					&& topic.get("mergedIntoKey") == null) dropped.add((String) topic.get("key"));
		}
		if (dropped.isEmpty()) return;
		List<Map<String, Object>> kept = new ArrayList<>();
		Set<String> droppedThreads = new HashSet<>();
		for (Map<String, Object> row : maps(draft.get("corrections"))) {
			if (dropped.contains(row.get("topicKey"))) droppedThreads.add((String) row.get("threadId"));
			else kept.add(row);
		}
		kept.forEach(row -> droppedThreads.remove(row.get("threadId")));
		Map<String, Object> versions = map(draft.get("baseVersions"));
		droppedThreads.forEach(versions::remove);
		draft.put("corrections", kept);
		draft.put("baseVersions", versions);
	}

	private static List<Map<String, Object>> normalize(String ownerId, String ownerType, Object value,
			List<Map<String, Object>> originals) {
		List<Map<String, Object>> incoming = maps(value);
		if (incoming.size() > MAX_TOPICS) {
			throw new IllegalArgumentException("Review up to " + MAX_TOPICS + " topics at a time");
		}
		Map<String, Map<String, Object>> byKey = new LinkedHashMap<>();
		originals.forEach(topic -> byKey.put((String) topic.get("key"), topic));
		Set<String> seen = new HashSet<>();
		List<Map<String, Object>> normalized = new ArrayList<>();
		for (Map<String, Object> edit : incoming) {
			String key = text(edit.get("key"), "Topic key", 100);
			if (key.isBlank() || !seen.add(key)) {
				throw new IllegalArgumentException("Each draft topic needs a unique key");
			}
			Map<String, Object> original = byKey.get(key);
			String requestedId = nullableText(edit.get("id"));
			if (original == null && (!key.startsWith("added-") || requestedId != null)) {
				throw new IllegalArgumentException("A new draft topic cannot reference an existing topic ID");
			}
			if (original != null && requestedId != null && !requestedId.equals(original.get("id"))) {
				throw new IllegalArgumentException("The draft topic identity has changed; reload the saved review");
			}
			if (!(edit.get("keep") instanceof Boolean)) {
				throw new IllegalArgumentException("Each draft topic needs a keep choice");
			}
			if (original != null && original.get("mergedIntoKey") != null && Boolean.TRUE.equals(edit.get("keep"))) {
				throw new IllegalArgumentException("Undo the grouping instead of reselecting a combined topic");
			}
			if (original != null && original.get("mergedIntoKey") == null && Boolean.TRUE.equals(original.get("accepted")) && !Boolean.TRUE.equals(edit.get("keep"))) {
				throw new IllegalArgumentException("This topic is already saved. Manage its removal from Topics instead of skipping it in onboarding.");
			}
			Map<String, Object> topic = original == null ? new LinkedHashMap<>() : new LinkedHashMap<>(original);
			topic.put("key", key);
			if (original == null) {
				topic.put("id", null);
			}
			for (String field : List.of("name", "description", "short")) {
				topic.put(field, text(edit.get(field), field, "description".equals(field) ? 12000 : 255));
			}
			String clues = edit.containsKey("terms") ? text(edit.get("terms"), "Topic clues", 4000) : Objects.toString(topic.get("terms"), "");
			BrainTopicReviewProfiles.terms(clues);
			topic.put("terms", clues);
			topic.put("keep", edit.get("keep"));
			// filing new mail from the topic's project folder: the owner's choice, offered only with a folder
			if (edit.get("fileFromFolder") instanceof Boolean file) {
				topic.put("fileFromFolder", file && !BrainTopicReviewEvidence.strings(topic.get("folderIds")).isEmpty());
			}
			Set<String> allowedPeople = new HashSet<>();
			maps(topic.get("people")).forEach(person -> allowedPeople.add((String) person.get("id")));
			List<String> removed = strings(edit.get("removedPeople"));
			if (!allowedPeople.containsAll(removed)) {
				throw new IllegalArgumentException("Only people shown on this topic can be removed from its draft");
			}
			topic.put("removedPeople", removed);
			// the owner may add any of their own non-automated people; names are kept for the card
			List<String> added = strings(edit.get("addedPeople"));
			if (added.size() > 30) {
				throw new IllegalArgumentException("Add at most 30 people to a topic");
			}
			List<Map<String, Object>> addedInfo = new ArrayList<>();
			for (String personId : added) {
				if (allowedPeople.contains(personId)) {
					throw new IllegalArgumentException("This person is already on the topic; restore them instead of adding them");
				}
				String name = CollaborationDbUtils.queryOne("SELECT DISPLAY_NAME, EMAIL_NORM FROM BRAIN_PERSON WHERE OWNER_ID = ? "
						+ "AND OWNER_TYPE = ? AND PERSON_ID = ? AND COALESCE(RELATIONSHIP, '') <> ?",
						rs -> Objects.toString(rs.getString(1), Objects.toString(rs.getString(2), "")), ownerId, ownerType,
						personId, BrainSenderTyping.AUTOMATED);
				if (name == null) {
					throw new IllegalArgumentException("Only your own contacts can be added to a topic");
				}
				addedInfo.add(Map.of("id", personId, "name", name.isBlank() ? personId : name));
			}
			topic.put("addedPeople", added);
			topic.put("addedPeopleInfo", addedInfo);
			normalized.add(topic);
		}
		for (String key : byKey.keySet()) {
			if (!seen.contains(key)) {
				throw new IllegalArgumentException("Keep the topic in the draft and change its keep choice instead of dropping it");
			}
		}
		return normalized;
	}

	private static Map<String, Object> read(String ownerId, String ownerType, boolean lock) {
		return CollaborationDbUtils.queryOne("SELECT " + COLUMNS + " FROM BRAIN_TOPIC_REVIEW "
				+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ?" + (lock ? " FOR UPDATE" : ""), rs -> {
			Map<String, Object> review = new LinkedHashMap<>();
			review.put("id", rs.getString("REVIEW_ID"));
			review.put("revision", rs.getInt("REVISION"));
			review.put("draft", CollaborationDbUtils.parseMap(CollaborationDbUtils.getString(rs, "DRAFT_JSON")));
			review.put("appliedRevision", CollaborationDbUtils.getInteger(rs, "APPLIED_REVISION"));
			review.put("result", CollaborationDbUtils.parseMap(CollaborationDbUtils.getString(rs, "RESULT_JSON")));
			review.put("filingJobId", CollaborationDbUtils.getString(rs, "FILING_JOB_ID"));
			review.put("updatedAt", CollaborationDbUtils.getTimestamp(rs, "UPDATED_AT"));
			return review;
		}, ownerId, ownerType);
	}

	private static Map<String, Object> requireReview(String ownerId, String ownerType, String reviewId, boolean lock) {
		Map<String, Object> review = read(ownerId, ownerType, lock);
		if (review == null || !Objects.equals(reviewId, review.get("id"))) {
			throw new IllegalArgumentException("Topic review not found for this owner");
		}
		return review;
	}

	private static void requireRevision(Map<String, Object> review, int revision) {
		if (revision < 1 || integer(review.get("revision")) != revision) {
			throw conflict();
		}
	}

	private static IllegalArgumentException conflict() {
		return new IllegalArgumentException("This review was changed elsewhere. Reload the saved review before applying changes.");
	}

	private static Map<String, Object> envelope(User user, Map<String, Object> review) {
		if (review != null) {
			var owner = CollaborationDbUtils.ownerOf(user);
			review.put("profileConflicts", BrainTopicReviewProfiles.conflicts(owner.getValue0(), owner.getValue1(), map(review.get("draft"))));
			String jobId = nullableText(review.get("filingJobId"));
			review.put("filingJob", jobId == null ? null : CollaborationJobUtils.get(user, jobId));
		}
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("exists", review != null);
		result.put("review", review);
		return result;
	}

	private static int integer(Object value) {
		return value instanceof Number number ? number.intValue() : -1;
	}

	private static String nullableText(Object value) {
		return value instanceof String text && !text.isBlank() ? text : null;
	}

	private static String text(Object value, String field, int max) {
		if (value == null) {
			return "";
		}
		if (!(value instanceof String text) || text.length() > max) {
			throw new IllegalArgumentException(field + " must be text of at most " + max + " characters");
		}
		return text;
	}

	// what JS trim() drops, since the page checks the receipt against it; Java's trim() keeps a no-break space
	private static String browserTrim(String text) {
		return BROWSER_SPACE.matcher(text).replaceAll("");
	}

	// each clue line trimmed the same way before the profile splits them
	private static Object trimClueLines(Object terms) {
		return terms instanceof String text
				? String.join("\n", List.of(text.split("\\R", -1)).stream().map(BrainTopicReviewUtils::browserTrim).toList())
				: terms;
	}

	@SuppressWarnings("unchecked")
	private static Map<String, Object> map(Object value) {
		return value instanceof Map<?, ?> ? new LinkedHashMap<>((Map<String, Object>) value) : new LinkedHashMap<>();
	}

	private static List<Map<String, Object>> maps(Object value) {
		if (value == null) {
			return List.of();
		}
		if (!(value instanceof List<?> values)) {
			throw new IllegalArgumentException("Expected a list of topic records");
		}
		List<Map<String, Object>> result = new ArrayList<>();
		for (Object item : values) {
			if (!(item instanceof Map<?, ?>)) {
				throw new IllegalArgumentException("Expected a topic record");
			}
			result.add(map(item));
		}
		return result;
	}

	// person IDs only; the draft's own lists (folders, threads, topic keys) are read with BrainTopicReviewEvidence.strings
	private static List<String> strings(Object value) {
		if (!(value instanceof List<?> values)) {
			return List.of();
		}
		List<String> result = new ArrayList<>();
		for (Object item : values) {
			String id = text(item, "Person ID", 50);
			if (id.isBlank()) {
				throw new IllegalArgumentException("Person ID is required");
			}
			if (!result.contains(id)) {
				result.add(id);
			}
		}
		return result;
	}
}
