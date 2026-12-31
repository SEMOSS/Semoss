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
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IModelEngine;
import prerna.om.Insight;
import prerna.util.Constants;
import prerna.util.RuntimeTimeContext;
import prerna.util.Utility;

// Sorts permitted thread content into Work state. Onboarding discovers topics afterward, then startTopics files
// against the accepted profiles without changing Work state. Thresholds were tuned on the fixture mailbox.
public final class BrainThreadClassifier {

	private static final Logger classLogger = LogManager.getLogger(BrainThreadClassifier.class);

	// threads classified at once; RDF_Map COLLAB_CLASSIFY_PARALLEL raises it for a model that keeps up
	// first words of an ask's reason when its sender looks like someone imitating a known org
	static final String SENDER_WARNING = "Check the sender: ";
	private static final int PARALLEL = 8;
	private static final int MAX_PARALLEL = 32;
	// what one model call reads by default: the newest message and up to nine before it, 12,000 characters in
	// all (about 4,000 tokens). On the fixture mailbox diffusion Gemma picked the right topic for 66% of threads
	// from the newest message alone, 81% with three earlier messages and 83% with nine (chats: 34%, 63%, 80%)
	private static final int MESSAGES = 10;
	private static final int BUDGET_CHARS = 12000;
	private static final int NEWEST_ONLY_MESSAGES = 2;
	private static final int TEXT_CHARS = 1500;
	// a forward, or mail from before the thread: the part that matters is under the
	// note
	private static final int HISTORY_CHARS = 5000;
	// an engine with a window set (COLLAB_CLASSIFIER_WINDOW {engineId: contextTokens}) reads more: up to
	// WIDE_MESSAGES messages, each as long as the cleaner keeps, with its footer, in half the window. A window of
	// 0 reads the newest message alone, for a model that does better without the earlier ones
	private static final int WIDE_MESSAGES = 10;
	private static final int WIDE_TEXT_CHARS = 12000;
	private static final int WIDE_FOOTER_CHARS = 2000;
	private static final int CHARS_PER_TOKEN = 3;
	private static final int MIN_WINDOW_TOKENS = 4000;
	private static final int KEY_PEOPLE = 8;
	private static final String[] URGENCY = { "Whenever", "This week", "Today", "Right now" };
	// the model always gets a way out, or every thread lands in one of the topics
	static final String OTHER_TOPIC = "other";
	// urgency is about the newest message now: older mail caps at Today, then This week
	private static final int TODAY_DAYS = 1;
	private static final int WEEK_DAYS = 7;
	static final int WAY_OUT_ASK_BAND = 15;
	// a machine notice from the owner's own organisation needs the owner at this much of the demand answer. On the
	// held-out mailbox (quillfield, 2026-11-14) 0.5 found 18 of the 26 notices that needed the owner with 3 false;
	// without the own-organisation rule the same question also flagged most spam
	static final double NOTICE_AT = 0.5;
	// "CA-318", "INC-21547", "GLA-2024-117", and ServiceNow's "INC0012345", "REQ0012345", "CHG0012345": the
	// ticket, request or order a notice is about
	private static final java.util.regex.Pattern TICKET = java.util.regex.Pattern.compile(
			"#?\\b([A-Z][A-Z0-9]{1,7}-\\d{2,}(?:-\\d+)*|[A-Z]{3,4}\\d{7})\\b");
	// whole words only: not "unapproved", "re-closed" or "paid-up"
	private static final java.util.regex.Pattern TICKET_OVER = java.util.regex.Pattern.compile(
			"(?<![\\w-])(closed|resolved|completed|approved|cancelled|canceled|withdrawn|paid)(?![\\w-])",
			java.util.regex.Pattern.CASE_INSENSITIVE);

	// the ticket a notice's subject names, or null
	static String ticket(String subject) {
		java.util.regex.Matcher named = TICKET.matcher(subject == null ? "" : subject);
		return named.find() ? named.group(1) : null;
	}

	// true when the subject says the ticket is over ("Ticket INC-20774 Closed")
	static boolean ticketOver(String subject) {
		return subject != null && TICKET_OVER.matcher(subject).find();
	}
	// a VIP of the best topic writing on the thread: this much surer it belongs there (untuned)
	static final int VIP_FILING_POINTS = 10;

	private BrainThreadClassifier() {
	}

	/** One thread's outcome; dry runs return scores and write nothing. */
	public record Result(String threadId, String topicId, Integer confidence, String band, String work, String priority,
			Map<String, Object> scores, String error) {
	}

	public static final String JOB_KIND = "classify";

	// the given threads, or every unmuted thread with no work item yet; dryRun
	// scores without writing
	public static Map<String, Object> classify(User user, Insight insight, List<String> threadIds, boolean dryRun) {
		return classify(user, insight, threadIds, dryRun, null);
	}

	// same as classify, as a background job polled with BrainGetJob(kind=classify);
	// results stay out of the job row
	public static Map<String, Object> start(User user, List<String> threadIds) {
		if (!CollaborationUtils.brainEnabled()) {
			throw new IllegalArgumentException("Thread classification is off in live mode.");
		}
		// fail here, not inside the job, when no model is set or the caller cannot use
		// it
		requireEngine(user);
		var owner = CollaborationDbUtils.ownerOf(user);
		Map<String, Object> params = new LinkedHashMap<>();
		if (threadIds != null && !threadIds.isEmpty()) {
			params.put("threads", threadIds.size());
		} else {
			// the full sort waits for the whole import, Teams chats included
			Map<String, Object> importing = CollaborationJobUtils.latest(owner.getValue0(), owner.getValue1(),
					BrainMailImport.KIND);
			if (importing != null && CollaborationJobUtils.RUNNING.equals(importing.get("status"))) {
				throw new IllegalArgumentException("Your import is still running. Sort starts once it finishes.");
			}
		}
		return CollaborationJobUtils.start(owner.getValue0(), owner.getValue1(), JOB_KIND, params, job -> {
			// own insight so the run does not depend on the page that started it
			Insight insight = new Insight();
			insight.setUser(user);
			job.step("classifying", 1);
			Map<String, Object> summary = classify(user, insight, threadIds, false, (done, total) -> {
				job.count("done", done);
				job.count("total", total);
				job.step("classifying", total == 0 ? 99 : Math.max(1, 99 * done / total));
			});
			for (String key : new String[] { "classifier", "threads", "topics", "work", "errors", "errorReason", "automatedPeople",
					"automatedSenders", "senderVoteCalls" }) {
				job.count(key, summary.get(key));
			}
		// a full sort during onboarding: topics are grouped and named while the owner looks at the sorted mail
		}, threadIds == null || threadIds.isEmpty() ? () -> BrainTopicReviewUtils.prepare(user) : null);
	}

	// onboarding, after topics are picked: real mail the sort kept (not automated, no topic link) is filed against
	// the kept topics; Work items keep their state and only gain the topic
	public static Map<String, Object> startTopics(User user) {
		return startTopics(user, Map.of());
	}

	/** Topic-review provenance is retained on the filing job for exact resume/retry. */
	static Map<String, Object> startTopics(User user, Map<String, Object> provenance) {
		if (!CollaborationUtils.brainEnabled()) {
			throw new IllegalArgumentException("Topics are off in live mode.");
		}
		requireEngine(user);
		var owner = CollaborationDbUtils.ownerOf(user);
		Map<String, Object> params = new LinkedHashMap<>(provenance);
		params.put("mode", "topics");
		return CollaborationJobUtils.start(owner.getValue0(), owner.getValue1(), JOB_KIND, params,
				job -> {
					Insight insight = new Insight();
					insight.setUser(user);
					job.step("filing", 1);
					Map<String, Object> summary = fileTopics(user, insight, (done, total) -> {
						job.count("done", done);
						job.count("total", total);
						job.step("filing", total == 0 ? 99 : Math.max(1, 99 * done / total));
					});
					for (String key : new String[] { "classifier", "threads", "topics", "errors" }) {
						job.count(key, summary.get(key));
					}
				});
	}

	private static Map<String, Object> fileTopics(User user, Insight insight, Progress progress) {
		Context ctx = context(user, insight, false);
		List<String> ids = ctx.topics().isEmpty() ? List.of() : CollaborationDbUtils.query(
				"SELECT t.THREAD_ID FROM BRAIN_THREAD t WHERE t.OWNER_ID = ? AND t.OWNER_TYPE = ? "
						+ "AND (t.MUTED IS NULL OR t.MUTED = ?) AND (t.AUTOMATED IS NULL OR t.AUTOMATED = ?) "
						+ "AND NOT EXISTS (SELECT 1 FROM BRAIN_THREAD_TOPIC l WHERE l.OWNER_ID = t.OWNER_ID "
						+ "AND l.OWNER_TYPE = t.OWNER_TYPE AND l.THREAD_ID = t.THREAD_ID) ORDER BY t.LAST_MESSAGE_AT DESC",
				rs -> rs.getString(1), ctx.ownerId(), ctx.ownerType(), false, false);
		// mail in a folder a topic stands for needs no model call
		List<Result> results = new ArrayList<>();
		List<String> left = new ArrayList<>();
		for (String threadId : ids) {
			String topicId = folderTopic(ctx.ownerId(), ctx.ownerType(), threadId, ctx.linkedFolders());
			if (topicId != null) {
				results.add(new Result(threadId, topicId, 100, "filed", null, null, null, null));
			} else {
				left.add(threadId);
			}
		}
		ids = left;
		ExecutorService pool = Executors.newFixedThreadPool(parallel());
		try {
			results.addAll(runAll(pool, ids, threadId -> {
					Map<String, Object> read = BrainThreadMessages.read(ctx.user(), ctx.ownerId(), ctx.ownerType(),
							threadId, ctx.window().messages(), BrainMessageSource.current());
					List<Map<String, Object>> messages = used(read);
					if (messages.isEmpty()) {
						return new Result(threadId, null, null, null, "skipped", null, null, null);
					}
					String subject = CollaborationDbUtils.queryOne("SELECT SUBJECT FROM BRAIN_THREAD WHERE OWNER_ID = ? "
							+ "AND OWNER_TYPE = ? AND THREAD_ID = ?", rs -> CollaborationDbUtils.getString(rs, "SUBJECT"),
							ctx.ownerId(), ctx.ownerType(), threadId);
					Filing filing = fileTopic(ctx, threadId, modelScores(ctx, threadId, subject, messages, false), true,
							vipTopics(ctx, threadId, (String) read.get("source"), messages));
					if (filing.topicId() != null) {
						CollaborationDbUtils.update("UPDATE WORK_ITEM SET LINK_TOPIC_ID = ? WHERE OWNER_ID = ? AND "
								+ "OWNER_TYPE = ? AND THREAD_ID = ? AND LINK_TOPIC_ID IS NULL", filing.topicId(),
								ctx.ownerId(), ctx.ownerType(), threadId);
					}
					return new Result(threadId, filing.topicId(), filing.confidence(), filing.band(), null, null, null,
							null);
			}, "Topic filing", progress));
		} finally {
			pool.shutdown();
		}
		return summary(ctx.classifier().version(), false, results);
	}

	/** File one explicitly imported thread using the usual topic confidence and rejection policy. */
	static void fileImportedThread(User user, Insight insight, String threadId, BrainMessageSource source) {
		var owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		if (CollaborationDbUtils.exists("SELECT 1 FROM BRAIN_THREAD_TOPIC WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
				+ "AND THREAD_ID = ? AND (SOURCE = ? OR CLASSIFIER_VERSION = ?)", ownerId, ownerType, threadId,
				BrainProfileUtils.YOU, BrainTopicOnboarding.VERSION)
				|| topics(ownerId, ownerType).isEmpty()) {
			return;
		}
		Context ctx = context(user, insight, false);
		Map<String, Object> read = BrainThreadMessages.read(user, ownerId, ownerType, threadId,
				ctx.window().messages(), source);
		List<Map<String, Object>> messages = used(read);
		if (messages.isEmpty()) {
			return;
		}
		String subject = CollaborationDbUtils.queryOne("SELECT SUBJECT FROM BRAIN_THREAD WHERE OWNER_ID = ? "
				+ "AND OWNER_TYPE = ? AND THREAD_ID = ?", rs -> CollaborationDbUtils.getString(rs, "SUBJECT"),
				ownerId, ownerType, threadId);
		BrainClassifier.Scores scores = modelScores(ctx, threadId, subject, messages, false);
		CollaborationDbUtils.batch(conn -> {
			BrainTopicReviewProfiles.lock(ownerId, ownerType);
			BrainThreadTopicDecisions.lockThread(ownerId, ownerType, threadId);
			if (CollaborationDbUtils.exists("SELECT 1 FROM BRAIN_THREAD_TOPIC WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
					+ "AND THREAD_ID = ? AND (SOURCE = ? OR CLASSIFIER_VERSION = ?)", ownerId, ownerType, threadId,
					BrainProfileUtils.YOU, BrainTopicOnboarding.VERSION)) {
				return;
			}
			CollaborationDbUtils.update(conn, "DELETE FROM BRAIN_THREAD_TOPIC WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
					+ "AND THREAD_ID = ?", ownerId, ownerType, threadId);
			CollaborationDbUtils.update(conn, "UPDATE BRAIN_REVIEW SET STATUS = ?, RESOLVED_AT = ?, RESOLVED_BY = ? "
					+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND REF_TYPE = ? AND REF_ID = ? AND KIND = ? AND STATUS = ?",
					BrainReviewUtils.DISMISSED, CollaborationDbUtils.now(), WorkItemUtils.BRAIN, ownerId, ownerType,
					"thread", threadId, BrainReviewUtils.TOPIC_CHOICE, BrainReviewUtils.OPEN);
			fileTopic(ctx, threadId, scores, true, vipTopics(ctx, threadId, (String) read.get("source"), messages));
			CollaborationDbUtils.update(conn, "UPDATE WORK_ITEM SET LINK_TOPIC_ID = NULL WHERE OWNER_ID = ? "
					+ "AND OWNER_TYPE = ? AND THREAD_ID = ? AND LINK_TOPIC_ID IS NOT NULL AND LINK_TOPIC_ID NOT IN "
					+ "(SELECT TOPIC_ID FROM BRAIN_THREAD_TOPIC WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ?)",
					ownerId, ownerType, threadId, ownerId, ownerType, threadId);
		});
	}

	@FunctionalInterface
	private interface Task {
		Result run(String threadId) throws Exception;
	}

	// runs every thread on the pool and reports progress as each one finishes, in whatever order they finish
	private static List<Result> runAll(ExecutorService pool, List<String> ids, Task task, String label,
			Progress progress) {
		CompletionService<Result> done = new ExecutorCompletionService<>(pool);
		for (String threadId : ids) {
			done.submit(() -> {
				try {
					return task.run(threadId);
				} catch (Exception e) {
					classLogger.warn("{} failed on thread {}", label, threadId, e);
					return new Result(threadId, null, null, null, null, null, null, rootMessage(e));
				}
			});
		}
		if (progress != null) {
			progress.report(0, ids.size());
		}
		List<Result> results = new ArrayList<>();
		for (int i = 0; i < ids.size(); i++) {
			try {
				results.add(done.take().get());
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new IllegalStateException("Classification was interrupted", e);
			} catch (ExecutionException e) {
				throw new IllegalStateException(e.getCause());
			}
			if (progress != null) {
				progress.report(i + 1, ids.size());
			}
		}
		return results;
	}

	@FunctionalInterface
	public interface Progress {
		void report(int done, int total);
	}

	static Map<String, Object> classify(User user, Insight insight, List<String> threadIds, boolean dryRun,
			Progress progress) {
		if (!CollaborationUtils.brainEnabled()) {
			Map<String, Object> skipped = summary("live", dryRun, List.of());
			skipped.put("skipped", "live");
			return skipped;
		}
		Context ctx = context(user, insight, dryRun);
		String ownerId = ctx.ownerId();
		String ownerType = ctx.ownerType();
		BrainClassifier classifier = ctx.classifier();
		List<String> ids = threadIds == null || threadIds.isEmpty() ? pending(ownerId, ownerType, dryRun) : threadIds;

		List<Result> results = new ArrayList<>();
		ExecutorService pool = Executors.newFixedThreadPool(parallel());
		BrainSenderVote.Outcome vote = null;
		try {
			// senders first: an automated one's threads then need no model call
			if (!dryRun) {
				vote = BrainSenderVote.run(ownerId, ownerType, ctx.self().personId(), new HashSet<>(ids), threadId -> {
					BrainClassifier.Scores scores = scoreOnly(ctx, threadId);
					if (scores == null) {
						return null;
					}
					ctx.scored().put(threadId, scores);
					return scores.automated();
				}, pool);
				ctx.automatedSenders().addAll(vote.automated());
			}
			results.addAll(runAll(pool, ids, threadId -> classifyOne(ctx, threadId), "Classifier", progress));
		} finally {
			pool.shutdown();
		}
		if (!dryRun) {
			recordSort(ownerId, ownerType, results);
		}
		Map<String, Object> summary = summary(classifier.version(), dryRun, results);
		if (vote != null) {
			summary.put("automatedSenders", vote.typed());
			summary.put("senderVoteCalls", vote.calls());
		}
		if (!dryRun) {
			// senders of only automated threads leave People, Topics and Follow
			summary.put("automatedPeople", BrainSenderTyping.fromThreads(ownerId, ownerType));
		}
		return summary;
	}

	record Self(String personId, String name, Set<String> addresses) {
	}

	private record Context(User user, Insight insight, String ownerId, String ownerType, BrainClassifier classifier,
			BrainClassifier.Cutoffs cutoffs, List<BrainClassifier.TopicOption> topics, int fileAt, int askAt,
			boolean dryRun, Self self, Set<String> vips, Map<String, Set<String>> topicVips,
			List<BrainRulesGate.Rule> rules, Set<String> followed, Set<String> automatedSenders,
			Map<String, BrainClassifier.Scores> scored, Window window, ZoneId timeZone, BrainMailFolders.Tree folders,
			Map<String, String> linkedFolders, BrainTopicEvidence.Evidence evidence, BrainOrgDomains.Org ownOrg,
			Map<String, Boolean> partners, Set<String> knownOrgs) {
	}

	// the organisations the owner works with, by domain: their own, their colleagues', their VIPs' and those of the
	// members of their topics. A sender whose domain only resembles one of these is flagged on the card.
	static Set<String> knownOrgs(String ownerId, String ownerType, BrainOrgDomains.Org own) {
		Set<String> orgs = new HashSet<>(own.domains());
		CollaborationDbUtils.query("SELECT DISTINCT p.EMAIL_NORM FROM BRAIN_PERSON p WHERE p.OWNER_ID = ? AND "
				+ "p.OWNER_TYPE = ? AND p.EMAIL_NORM IS NOT NULL AND (p.RELATIONSHIP IN (?, ?) OR p.IS_VIP = ? OR EXISTS "
				+ "(SELECT 1 FROM BRAIN_TOPIC_PERSON tp WHERE tp.OWNER_ID = p.OWNER_ID AND tp.OWNER_TYPE = p.OWNER_TYPE "
				+ "AND tp.PERSON_ID = p.PERSON_ID AND tp.STATE = ?))", rs -> {
					String org = BrainOrgDomains.org(BrainMailImport.domain(rs.getString(1)));
					if (org != null && !BrainTopicSuggest.FREEMAIL.contains(org)) {
						orgs.add(org);
					}
					return null;
				}, ownerId, ownerType, "self", "colleague", true, BrainTopicUtils.MEMBER);
		return orgs;
	}

	// how much of a thread one model call carries; budget is characters for all messages together
	record Window(int messages, int textChars, int historyChars, int footerChars, int budget, boolean earlier) {
	}

	// the model, cutoffs, topics and people a run needs; fails when no model is set or the caller cannot use it
	private static Context context(User user, Insight insight, boolean dryRun) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		Map<String, Object> settings = BrainProfileUtils.getSettings(ownerId, ownerType);
		String engine = requireEngine(user);
		IModelEngine model = Utility.getModel(engine);
		if (model == null) {
			throw new IllegalArgumentException("Model " + engine + " could not be loaded");
		}
		BrainClassifier classifier = BrainClassifier.forEngine(engine, model);
		BrainOrgDomains.Org ownOrg = ownOrg(ownerId, ownerType);
		List<BrainClassifier.TopicOption> topics = topicOptions(ownerId, ownerType);
		List<BrainRulesGate.Rule> rules = BrainRulesGate.activeRules(ownerId, ownerType);
		Set<String> vips = new HashSet<>(CollaborationDbUtils.query(
				"SELECT PERSON_ID FROM BRAIN_PERSON WHERE OWNER_ID = ? " + "AND OWNER_TYPE = ? AND IS_VIP = ?",
				rs -> rs.getString(1), ownerId, ownerType, true));
		Set<String> followed = new HashSet<>(CollaborationDbUtils.query(
				"SELECT PERSON_ID FROM BRAIN_PERSON WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND FOLLOW_STATE = ?",
				rs -> rs.getString(1), ownerId, ownerType, BrainFollow.FOLLOWING));
		return new Context(user, insight, ownerId, ownerType, classifier, cutoffs(engine, classifier), topics,
				(Integer) settings.get("fileAt"), (Integer) settings.get("askAt"), dryRun, self(ownerId, ownerType),
				vips, BrainTopicUtils.vipTopics(ownerId, ownerType), rules,
				followed, ConcurrentHashMap.newKeySet(), new ConcurrentHashMap<>(), window(engine),
				BrainProfileUtils.timeZone(user), BrainMailFolders.load(ownerId, ownerType),
				BrainMailFolders.linkedTopics(ownerId, ownerType),
				// read once for the run, so results do not depend on the order threads finish in
				BrainTopicEvidence.load(ownerId, ownerType, topics, rules), ownOrg, new ConcurrentHashMap<>(),
				knownOrgs(ownerId, ownerType, ownOrg));
	}

	// the owner's organisation, by the domains it mails from
	private static BrainOrgDomains.Org ownOrg(String ownerId, String ownerType) {
		String myDomain = BrainMailImport.domain(CollaborationDbUtils.queryOne("SELECT EMAIL_NORM FROM BRAIN_PERSON "
				+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND RELATIONSHIP = ?", rs -> rs.getString(1), ownerId, ownerType,
				"self"));
		return BrainOrgDomains.load(ownerId, ownerType, myDomain);
	}

	// the newest message on the thread is from someone not typed automated (the owner included): the thread
	// is live again. A thread with no messages has no reply to wait for.
	static boolean newestFromPerson(String ownerId, String ownerType, String threadId) {
		String relationship = CollaborationDbUtils.queryOne(CollaborationDbUtils.page("SELECT p.RELATIONSHIP FROM "
				+ "BRAIN_MESSAGE m LEFT JOIN BRAIN_PERSON p ON p.OWNER_ID = m.OWNER_ID AND p.OWNER_TYPE = m.OWNER_TYPE "
				+ "AND p.PERSON_ID = m.SENDER_PERSON_ID WHERE m.OWNER_ID = ? AND m.OWNER_TYPE = ? AND m.THREAD_ID = ? "
				+ "ORDER BY m.RECEIVED_AT DESC", 1, 0),
				rs -> CollaborationDbUtils.getString(rs, "RELATIONSHIP"), ownerId, ownerType, threadId);
		return relationship != null ? !BrainSenderTyping.AUTOMATED.equals(relationship) : false;
	}

	private static Result classifyOne(Context ctx, String threadId) {
		// database checks first: an automated thread needs no Graph read and no model call
		Map<String, Object> thread = CollaborationDbUtils
				.queryOne("SELECT SUBJECT, SOURCE, AUTOMATED, AUTOMATED_OVERRIDE FROM BRAIN_THREAD "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ?", rs -> {
							Map<String, Object> row = new LinkedHashMap<>();
							row.put("subject", CollaborationDbUtils.getString(rs, "SUBJECT"));
							row.put("source", CollaborationDbUtils.getString(rs, "SOURCE"));
							row.put("automated", CollaborationDbUtils.getBoolean(rs, "AUTOMATED"));
							row.put("override", CollaborationDbUtils.getBoolean(rs, "AUTOMATED_OVERRIDE"));
							return row;
						}, ctx.ownerId(), ctx.ownerType(), threadId);
		if (thread == null) {
			throw new IllegalArgumentException("Thread not found");
		}
		// the owner said "not automated": no automated verdict from any check below may stick
		boolean notAutomated = Boolean.TRUE.equals(thread.get("override"));
		// marked automated by an earlier run: no model call, unless a person (or the owner) has written since
		if (!ctx.dryRun() && !notAutomated && Boolean.TRUE.equals(thread.get("automated"))
				&& !newestFromPerson(ctx.ownerId(), ctx.ownerType(), threadId)) {
			// a sender typed as automated marks its threads without their being read here: its notices are
			// asked about once all the same
			return new Result(threadId, null, null, null, notice(ctx, threadId, thread, null) ? "notice" : "automated",
					null, null, null);
		}
		if (!ctx.dryRun() && Boolean.TRUE.equals(thread.get("automated")) && !notAutomated) {
			// a person replied on a thread an announcement once made automated: it is sorted like any other
			CollaborationDbUtils.update("UPDATE BRAIN_THREAD SET AUTOMATED = ? WHERE OWNER_ID = ? AND "
					+ "OWNER_TYPE = ? AND THREAD_ID = ?", false, ctx.ownerId(), ctx.ownerType(), threadId);
			thread.put("automated", false);
		}
		// the owner never wrote here and everyone else is an automated sender or says machine-sent: no model call.
		// A dry run takes this branch too (and writes nothing), or it scores filings the product never makes
		if (!notAutomated && machineOnly(ctx, threadId)) {
			if (!ctx.dryRun()) {
				CollaborationDbUtils.update("UPDATE BRAIN_THREAD SET AUTOMATED = ? WHERE OWNER_ID = ? AND "
						+ "OWNER_TYPE = ? AND THREAD_ID = ?", true, ctx.ownerId(), ctx.ownerType(), threadId);
			}
			ctx.scored().remove(threadId);
			return new Result(threadId, null, null, null, notice(ctx, threadId, thread, null) ? "notice" : "automated",
					null, null, null);
		}
		Map<String, Object> read = BrainThreadMessages.read(ctx.user(), ctx.ownerId(), ctx.ownerType(), threadId,
				ctx.window().messages(), BrainMessageSource.current());
		List<Map<String, Object>> messages = used(read);
		if (messages.isEmpty()) {
			return new Result(threadId, null, null, null, "skipped", null, null, null);
		}
		Map<String, Object> newest = messages.get(messages.size() - 1);
		boolean fromMe = ctx.self().personId() != null && ctx.self().personId().equals(newest.get("fromId"));
		String onIt = recipientRole(ctx.self(), newest, (String) thread.get("source"));
		// filed by the owner or by onboarding: no topic question, the link stays
		boolean kept = !ctx.dryRun() && hasKeptLink(ctx, threadId);

		// a sender vote may have scored it already
		BrainClassifier.Scores cached = ctx.scored().remove(threadId);
		BrainClassifier.Scores scores = cached != null ? cached
				: modelScores(ctx, threadId, (String) thread.get("subject"), messages, kept);
		Map<String, Object> signals = signals(scores);
		boolean automated = !notAutomated && scores.automated() >= ctx.cutoffs().automatedAt();

		// topic: the folder the owner filed it in when a topic stands for that folder; else file, ask, or leave.
		// Owner-made links are never touched and automated mail gets no topic (a dry run scores both anyway)
		String byFolder = automated || ctx.dryRun() ? null
				: BrainMailFolders.topicFor(ctx.ownerId(), ctx.ownerType(), threadId, ctx.linkedFolders());
		String source = (String) thread.get("source");
		Filing filing = byFolder != null && linkFolder(ctx.ownerId(), ctx.ownerType(), threadId, byFolder)
				? new Filing(byFolder, 100, "filed")
				: fileTopic(ctx, threadId, scores, ctx.dryRun() || (!automated && !kept),
						vipTopics(ctx, threadId, source, messages));
		String topicId = filing.topicId();
		Integer confidence = filing.confidence();
		String band = filing.band();
		// who wrote last, judged against the thread's topics now that it is filed
		Set<String> topicIds = new HashSet<>(CollaborationDbUtils.query("SELECT TOPIC_ID FROM BRAIN_THREAD_TOPIC "
				+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ?", rs -> rs.getString(1), ctx.ownerId(),
				ctx.ownerType(), threadId));
		if (topicId != null) {
			topicIds.add(topicId);
		}
		BrainRulesGate.Standing sender = standing(ctx, threadId, newest, source, topicIds);

		// work: the newest message decides; one item per newest message
		String work;
		String askType;
		boolean suggested = false;
		List<String> reasons = new ArrayList<>();
		if (automated) {
			if (!ctx.dryRun()) {
				CollaborationDbUtils
						.update("UPDATE BRAIN_THREAD SET AUTOMATED = ? WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
								+ "AND THREAD_ID = ?", true, ctx.ownerId(), ctx.ownerType(), threadId);
			}
			return new Result(threadId, topicId, confidence, band,
					notice(ctx, threadId, thread, messages) ? "notice" : "automated", null, signals, null);
		}
		// just filed in a topic that ignores the sender: their message is not used
		if (sender.keptOut()) {
			return new Result(threadId, topicId, confidence, band, "skipped", null, signals, null);
		}
		if (Boolean.TRUE.equals(newest.get("meeting"))) {
			// an invite, reply, or cancellation: the calendar has it, nothing to wait on or answer here
			work = "fyi";
			askType = "fyi";
			reasons.add("Calendar message");
		} else if (fromMe && scores.fyi() >= ctx.cutoffs().fyiAt()) {
			// the model already read the thread: the owner's own closing note ("Thanks, done") waits on nothing
			work = "fyi";
			askType = "fyi";
			reasons.add("You wrote last; nothing is waiting on a reply");
		} else if (fromMe) {
			work = "waiting";
			askType = "waiting_on";
			reasons.add("You wrote last; waiting on a reply");
		} else if (!"to".equals(onIt)) {
			// copied, or reached through a list or Bcc: worth knowing, not an ask of the
			// owner
			work = "fyi";
			askType = "fyi";
			reasons.add("cc".equals(onIt) ? "You were copied" : "Not addressed to you");
		} else if (scores.fyi() >= ctx.cutoffs().fyiAt()) {
			work = "fyi";
			askType = "fyi";
			reasons.add("Looks like an update with nothing to do");
		} else {
			suggested = scores.fyi() >= ctx.cutoffs().asksAt();
			work = suggested ? "suggested" : "needs_me";
			askType = "reply";
			reasons.add(suggested ? "Might need you; confirm" : "Asks you to act");
		}
		double urgency = scores.urgency();
		// a VIP's ask moves up one level (a topic VIP's only on that topic's threads), someone you follow half a level
		boolean topicVip = BrainRulesGate.TOPIC_VIP.equals(sender.level());
		boolean fromVip = topicVip || BrainRulesGate.VIP.equals(sender.level());
		boolean fromFollowed = newest.get("fromId") != null && ctx.followed().contains(newest.get("fromId"));
		if (fromVip && !"fyi".equals(work)) {
			urgency = Math.min(3, urgency + 0.8);
			reasons.add(topicVip ? "From a VIP in this topic" : "From a VIP");
		} else if (fromFollowed && !"fyi".equals(work) && !"waiting".equals(work)) {
			urgency = Math.min(3, urgency + 0.4);
			reasons.add("From someone you follow");
		}
		// a sender whose domain only resembles the owner's organisation or one they work with: said first, and
		// never urgent on the sender's word alone
		String fromDomain = BrainMailImport.domain((String) newest.get("fromAddress"));
		String imitated = BrainOrgDomains.lookalike(fromDomain, ctx.knownOrgs());
		if (imitated != null) {
			reasons.add(0, SENDER_WARNING + BrainOrgDomains.org(fromDomain) + " is not " + imitated);
			urgency = Math.min(urgency, 1);
		}
		long age = ageDays((String) newest.get("at"));
		if (age > WEEK_DAYS) {
			urgency = Math.min(urgency, 1);
		} else if (age > TODAY_DAYS) {
			urgency = Math.min(urgency, 2);
		}
		String priority = urgency >= 2.5 ? "P0" : urgency >= 1.8 ? "P1" : urgency >= 1.0 ? "P2" : "P3";
		reasons.add("Urgency: " + URGENCY[(int) Math.max(0, Math.min(3, Math.round(urgency)))]);
		if (!ctx.dryRun()) {
			Map<String, Object> item = new LinkedHashMap<>();
			item.put("dedupeKey", "classifier:" + threadId + ":" + newest.get("id"));
			item.put("threadId", threadId);
			item.put("channel", "teams".equals(thread.get("source")) ? "teams" : "email");
			item.put("title", thread.get("subject") == null ? "(no subject)" : thread.get("subject"));
			item.put("askType", askType);
			item.put("receivedAt", newest.get("at"));
			item.put("sourceRef", newest.get("id"));
			if (newest.get("fromId") != null) {
				item.put("actorType", "person");
				item.put("actorId", newest.get("fromId"));
			}
			item.put("actorName", newest.get("fromName"));
			item.put("status", "waiting".equals(work) ? "waiting" : "open");
			item.put("suggested", suggested);
			item.put("priority", priority);
			item.put("score", (int) Math.round(urgency / 3 * 100));
			item.put("reasons", reasons);
			item.put("linkTopicId", topicId);
			item.put("classifierVersion", ctx.classifier().version());
			item.put("reason", "classifier");
			// the thread's existing Work decides whether this is a new card, an update, or nothing
			Map<String, Object> created = WorkItemUtils.ingestOnThread(ctx.ownerId(), ctx.ownerType(), item);
			boolean wrote = Boolean.TRUE.equals(created.get("created")) || Boolean.TRUE.equals(created.get("updated"));
			if (wrote && created.get("item") instanceof Map<?, ?> saved) {
				CollaborationDbUtils.update(
						"UPDATE WORK_ITEM SET SIGNALS_JSON = ? WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
								+ "AND ITEM_ID = ?",
						CollaborationDbUtils.toJson(signals), ctx.ownerId(), ctx.ownerType(), saved.get("id"));
			}
		}
		return new Result(threadId, topicId, confidence, band, work, priority, signals, null);
	}

	private record Filing(String topicId, Integer confidence, String band) {
	}

	// files, asks about, or leaves the thread's topic from its scores; writes links unless a dry run. vipTopics are
	// the topics a sender here is a VIP in (vipTopics below)
	private static Filing fileTopic(Context ctx, String threadId, BrainClassifier.Scores scores, boolean allowed,
			Set<String> vipTopics) {
		String topicId = null;
		Integer confidence = null;
		String band = allowed ? "unassigned" : null;
		Set<String> rejected = BrainThreadTopicDecisions.rejected(ctx.ownerId(), ctx.ownerType(), threadId);
		List<Map.Entry<String, Double>> ranked = new ArrayList<>(scores.topics().entrySet().stream()
				.filter(entry -> !rejected.contains(entry.getKey())).toList());
		ranked.sort((a, b) -> Double.compare(b.getValue(), a.getValue()));
		if (!ranked.isEmpty() && allowed) {
			String bestId = ranked.get(0).getKey();
			String nextId = ranked.size() > 1 ? ranked.get(1).getKey() : null;
			// with a "Something else" choice the probability itself is the confidence
			// (fixture, one topic:
			// real threads 0.87 and up, others mostly under 0.75), and only near misses are
			// asked
			boolean wayOut = scores.topics().containsKey(OTHER_TOPIC);
			int askAt = wayOut ? Math.max(ctx.askAt(), ctx.fileAt() - WAY_OUT_ASK_BAND) : ctx.askAt();
			if (wayOut) {
				confidence = (int) Math.round(100 * ranked.get(0).getValue());
			} else {
				double margin = ranked.get(0).getValue() - (nextId != null ? ranked.get(1).getValue() : 0);
				// 0.1 of margin reads as 90 (a top-two gap that size was right every time in
				// the eval); a near
				// tie reads as no pick, so it stays unassigned instead of suggesting a topic
				confidence = (int) Math.min(100, Math.round(900 * margin));
			}
			// surer, never a different topic: the VIP only counts for the topic the model already ranks first
			if (vipTopics.contains(bestId)) {
				confidence = Math.min(100, confidence + VIP_FILING_POINTS);
			}
			if (OTHER_TOPIC.equals(bestId)) {
				band = "unassigned";
			} else if (confidence >= ctx.fileAt() && !noneOfItsPeople(ctx, threadId, bestId)) {
				band = "filed";
				topicId = bestId;
				if (!ctx.dryRun() && !link(ctx, threadId, bestId, "confirmed", confidence, scores.topics())) {
					return new Filing(null, confidence, "unassigned");
				}
			} else if (confidence >= askAt && nextId != null) {
				band = "asked";
				if (!ctx.dryRun()) {
					if (!link(ctx, threadId, bestId, "suggested", confidence, scores.topics())) {
						return new Filing(null, confidence, "unassigned");
					}
					List<String> candidates = OTHER_TOPIC.equals(nextId) ? List.of(bestId) : List.of(bestId, nextId);
					// the runner-up is linked too, so the owner can pick either one or both
					if (candidates.size() > 1) {
						link(ctx, threadId, nextId, "suggested", (int) Math.round(100 * ranked.get(1).getValue()),
								scores.topics());
					}
					ask(ctx, threadId, candidates);
				}
			} else {
				band = "unassigned";
			}
		}
		return new Filing(topicId, confidence, band);
	}

	// a topic with people files on its own only when one of them is on the thread: a confident pick with none of
	// them there was wrong as often as right on the fixture mailbox, so the owner is asked instead. A topic with no
	// people yet files on the model alone
	private static boolean noneOfItsPeople(Context ctx, String threadId, String topicId) {
		String self = ctx.self() == null ? null : ctx.self().personId();
		String people = "FROM BRAIN_TOPIC_PERSON tp WHERE tp.OWNER_ID = ? AND tp.OWNER_TYPE = ? AND tp.TOPIC_ID = ? "
				+ "AND tp.STATE IN (?, ?) AND tp.PERSON_ID <> ?";
		Object[] params = { ctx.ownerId(), ctx.ownerType(), topicId, BrainTopicUtils.MEMBER, BrainTopicUtils.SUGGESTED,
				self == null ? "" : self };
		if (!CollaborationDbUtils.exists("SELECT 1 " + people, params)) {
			return false;
		}
		Object[] onThread = Arrays.copyOf(params, params.length + 1);
		onThread[params.length] = threadId;
		return !CollaborationDbUtils.exists("SELECT 1 " + people + " AND EXISTS (SELECT 1 FROM "
				+ "BRAIN_THREAD_PARTICIPANT p WHERE p.OWNER_ID = tp.OWNER_ID AND p.OWNER_TYPE = tp.OWNER_TYPE "
				+ "AND p.PERSON_ID = tp.PERSON_ID AND p.THREAD_ID = ?)", onThread);
	}

	// keyed by its candidates, so a new question replaces the open one; Brain's own close is undone, the owner's stands
	private static void ask(Context ctx, String threadId, List<String> candidates) {
		Map<?, ?> review = (Map<?, ?>) BrainReviewUtils.addReview(ctx.ownerId(), ctx.ownerType(),
				BrainReviewUtils.TOPIC_CHOICE, "thread", threadId,
				ctx.classifier().version() + ":" + String.join(",", candidates), Map.of("candidates", candidates))
				.get("review");
		String questions = " WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND KIND = ? AND REF_TYPE = ? AND REF_ID = ?";
		CollaborationDbUtils.update("UPDATE BRAIN_REVIEW SET STATUS = ?, RESOLVED_AT = ?, RESOLVED_BY = ?" + questions
				+ " AND STATUS = ? AND REVIEW_ID <> ?", BrainReviewUtils.DISMISSED, CollaborationDbUtils.now(),
				WorkItemUtils.BRAIN, ctx.ownerId(), ctx.ownerType(), BrainReviewUtils.TOPIC_CHOICE, "thread", threadId,
				BrainReviewUtils.OPEN, review.get("id"));
		CollaborationDbUtils.update("UPDATE BRAIN_REVIEW SET STATUS = ?, RESOLVED_AT = NULL, RESOLVED_BY = NULL"
				+ questions + " AND REVIEW_ID = ? AND STATUS = ? AND RESOLVED_BY = ?", BrainReviewUtils.OPEN,
				ctx.ownerId(), ctx.ownerType(), BrainReviewUtils.TOPIC_CHOICE, "thread", threadId, review.get("id"),
				BrainReviewUtils.DISMISSED, WorkItemUtils.BRAIN);
	}

	private static BrainClassifier.Scores modelScores(Context ctx, String threadId, String subject,
			List<Map<String, Object>> messages, boolean kept) {
		return ctx.classifier().score(input(ctx, threadId, subject, messages, true,
				BrainMailFolders.facts(ctx.ownerId(), ctx.ownerType(), threadId, ctx.folders())),
				// each topic with what is filed under it, less this thread's own subject
				kept ? List.of() : BrainTopicEvidence.describe(ctx.topics(), ctx.evidence(), threadId),
				ctx.insight());
	}

	// Machine mail is left out of Work, but some of it is the cleanest ask there is: a ticket assigned to the
	// owner, an approval waiting on them. A notice from the owner's own organisation, or from one the owner works
	// with (worksWith), is asked one more question
	// (its own model call), and when it needs the owner it raises an item, one per ticket however many notices
	// name it. A later notice that says the ticket is closed finishes that item. messages: already read, or null.
	// True when the thread's newest notice needs the owner; a dry run writes nothing
	private static boolean notice(Context ctx, String threadId, Map<String, Object> thread,
			List<Map<String, Object>> messages) {
		if (!"email".equals(thread.get("source"))) {
			return false;
		}
		// the newest sender's organisation, from the database: no mail is fetched for anyone else's notices
		// and each notice is asked about once: CLASSIFIED_AT on the message says it was
		Object[] sent = CollaborationDbUtils.queryOne(CollaborationDbUtils.page("SELECT p.EMAIL_NORM, m.MESSAGE_KEY, "
				+ "m.CLASSIFIED_AT, p.PERSON_ID FROM BRAIN_MESSAGE m JOIN BRAIN_PERSON p ON p.OWNER_ID = m.OWNER_ID AND "
				+ "p.OWNER_TYPE = m.OWNER_TYPE AND p.PERSON_ID = m.SENDER_PERSON_ID WHERE m.OWNER_ID = ? AND "
				+ "m.OWNER_TYPE = ? AND m.THREAD_ID = ? ORDER BY m.RECEIVED_AT DESC", 1, 0),
				rs -> new Object[] { rs.getString(1), rs.getString(2), rs.getTimestamp(3), rs.getString(4) },
				ctx.ownerId(), ctx.ownerType(), threadId);
		String domain = sent == null ? null : BrainMailImport.domain((String) sent[0]);
		if (domain == null || (sent[2] != null && !ctx.dryRun())
				|| !(ctx.ownOrg().isMine(domain) || worksWith(ctx, domain, (String) sent[3]))) {
			return false;
		}
		String subject = (String) thread.get("subject");
		String ticket = ticket(subject);
		if (messages == null) {
			messages = used(BrainThreadMessages.read(ctx.user(), ctx.ownerId(), ctx.ownerType(), threadId,
					NEWEST_ONLY_MESSAGES, BrainMessageSource.current()));
		}
		if (messages.isEmpty()) {
			return false;
		}
		Map<String, Object> newest = messages.get(messages.size() - 1);
		Double demand = ctx.classifier().demand(input(ctx, threadId, subject, messages, false, null), ctx.insight());
		if (demand != null && !ctx.dryRun()) {
			CollaborationDbUtils.update("UPDATE BRAIN_MESSAGE SET CLASSIFIED_AT = ?, CLASSIFIER_VERSION = ? WHERE "
					+ "OWNER_ID = ? AND OWNER_TYPE = ? AND MESSAGE_KEY = ?", CollaborationDbUtils.now(),
					clip(ctx.classifier().version(), 50), ctx.ownerId(), ctx.ownerType(), sent[1]);
		}
		if (demand == null || demand < NOTICE_AT) {
			// "Ticket INC-20774 Closed": whatever an earlier notice about it raised is done
			if (demand != null && ticket != null && !ctx.dryRun() && ticketOver(subject)) {
				WorkItemUtils.closeNotice(ctx.ownerId(), ctx.ownerType(), ticket);
			}
			return false;
		}
		if (!ctx.dryRun()) {
			Map<String, Object> item = new LinkedHashMap<>();
			item.put("dedupeKey", WorkItemUtils.NOTICE_KEY + (ticket != null ? ticket : threadId + ":" + newest.get("id")));
			item.put("threadId", threadId);
			item.put("channel", "email");
			item.put("title", subject == null ? "(no subject)" : subject);
			item.put("askType", subject != null && subject.toLowerCase(java.util.Locale.ROOT).contains("approv")
					? "approve" : "errand");
			item.put("receivedAt", newest.get("at"));
			item.put("sourceRef", newest.get("id"));
			item.put("actorName", newest.get("fromName"));
			item.put("status", "open");
			item.put("suggested", false);
			item.put("priority", "P2");
			item.put("reasons", ticket == null ? List.of("A system notice that needs you")
					: List.of("A system notice that needs you", ticket));
			item.put("classifierVersion", ctx.classifier().version());
			item.put("reason", "classifier");
			WorkItemUtils.ingestOnThread(ctx.ownerId(), ctx.ownerType(), item);
		}
		return true;
	}

	// A notice from outside the owner's organisation is asked about only when the owner works with whoever sent it:
	// the sender or someone at its organisation is a VIP, someone there is a member of one of the owner's topics,
	// or the owner has written on a thread with someone there. Anyone else's notice is never asked about, so a
	// stranger's "verify your mailbox" raises nothing. Free mail is nobody's organisation
	private static boolean worksWith(Context ctx, String domain, String senderId) {
		if (senderId != null && (ctx.vips().contains(senderId)
				|| ctx.topicVips().containsKey(senderId))) {
			return true;
		}
		String org = BrainOrgDomains.org(domain);
		if (org == null || BrainTopicSuggest.FREEMAIL.contains(org)) {
			return false;
		}
		return ctx.partners().computeIfAbsent(org, o -> {
			String self = ctx.self() == null || ctx.self().personId() == null ? "" : ctx.self().personId();
			// people at the organisation who write themselves
			String there = "FROM BRAIN_PERSON p WHERE p.OWNER_ID = ? AND p.OWNER_TYPE = ? AND (p.EMAIL_NORM LIKE ? OR "
					+ "p.EMAIL_NORM LIKE ?) AND (p.RELATIONSHIP IS NULL OR p.RELATIONSHIP NOT IN (?, ?))";
			Object[] who = { ctx.ownerId(), ctx.ownerType(), "%@" + o, "%." + o, "automated", "self" };
			Object[] and = Arrays.copyOf(who, who.length + 1);
			and[who.length] = true;
			if (CollaborationDbUtils.exists("SELECT 1 " + there + " AND p.IS_VIP = ?", and)) {
				return true;
			}
			and[who.length] = BrainTopicUtils.MEMBER;
			if (CollaborationDbUtils.exists("SELECT 1 " + there + " AND EXISTS (SELECT 1 FROM BRAIN_TOPIC_PERSON tp "
					+ "WHERE tp.OWNER_ID = p.OWNER_ID AND tp.OWNER_TYPE = p.OWNER_TYPE AND tp.PERSON_ID = p.PERSON_ID "
					+ "AND tp.STATE = ?)", and)) {
				return true;
			}
			and[who.length] = self;
			return CollaborationDbUtils.exists("SELECT 1 " + there + " AND EXISTS (SELECT 1 FROM "
					+ "BRAIN_THREAD_PARTICIPANT tp JOIN BRAIN_MESSAGE m ON m.OWNER_ID = tp.OWNER_ID AND m.OWNER_TYPE = "
					+ "tp.OWNER_TYPE AND m.THREAD_ID = tp.THREAD_ID WHERE tp.OWNER_ID = p.OWNER_ID AND tp.OWNER_TYPE = "
					+ "p.OWNER_TYPE AND tp.PERSON_ID = p.PERSON_ID AND m.SENDER_PERSON_ID = ?)", and);
		});
	}

	// the thread as the classifier reads it: the newest messages within the window's budget, each with its
	// footer when asked for and the window has room; outlook is what the mailbox says of the thread, or null
	private static BrainClassifier.ThreadInput input(Context ctx, String threadId, String subject,
			List<Map<String, Object>> messages, boolean footers, Map<String, Object> outlook) {
		Window window = ctx.window();
		// newest first, so the budget always keeps the newest message
		List<BrainClassifier.Message> input = new ArrayList<>();
		int left = window.budget();
		for (int i = messages.size() - 1; i >= 0 && left > 0; i--) {
			Map<String, Object> m = messages.get(i);
			int max = Math.min(left,
					Boolean.TRUE.equals(m.get("history")) ? window.historyChars() : window.textChars());
			String text = clip(m.get("text"), max);
			left -= text.length();
			String footer = !footers || window.footerChars() == 0 ? null
					: clip(m.get("footer"), Math.min(left, window.footerChars()));
			left -= footer == null ? 0 : footer.length();
			input.add(0, new BrainClassifier.Message(from(ctx, m), names(ctx.self(), m.get("to")),
					names(ctx.self(), m.get("cc")), (String) m.get("at"), text,
					footer == null || footer.isEmpty() ? null : footer));
		}
		return new BrainClassifier.ThreadInput(threadId, ctx.self().name(), subject, participants(ctx, threadId), input,
				window.earlier(), RuntimeTimeContext.capture(ctx.timeZone()), outlook);
	}

	private static String clip(Object value, int max) {
		String text = value == null ? "" : String.valueOf(value);
		return text.length() > max ? text.substring(0, Math.max(0, max)) : text;
	}

	// "Name <address>": the address says no-reply or a notification service when the name says a person
	private static String from(Context ctx, Map<String, Object> m) {
		if (Objects.equals(ctx.self().personId(), m.get("fromId"))) {
			return "me";
		}
		String name = (String) m.get("fromName");
		String address = (String) m.get("fromAddress");
		if (address == null || address.isBlank()) {
			return name;
		}
		return name == null || name.isBlank() ? address : name + " <" + address + ">";
	}

	// the default, unless RDF_Map gives this engine a context window (or 0 for the newest message alone)
	private static Window window(String engine) {
		Map<String, Object> all = CollaborationDbUtils
				.parseMap(Utility.getDIHelperProperty(Constants.COLLAB_CLASSIFIER_WINDOW));
		return window(all == null ? null : all.get(engine));
	}

	static Window window(Object tokens) {
		if (tokens instanceof Number n && n.intValue() == 0) {
			return new Window(NEWEST_ONLY_MESSAGES, TEXT_CHARS, HISTORY_CHARS, 0, Integer.MAX_VALUE, false);
		}
		if (!(tokens instanceof Number n) || n.intValue() < MIN_WINDOW_TOKENS) {
			return new Window(MESSAGES, TEXT_CHARS, HISTORY_CHARS, 0, BUDGET_CHARS, true);
		}
		return new Window(WIDE_MESSAGES, WIDE_TEXT_CHARS, WIDE_TEXT_CHARS, WIDE_FOOTER_CHARS,
				n.intValue() / 2 * CHARS_PER_TOKEN, true);
	}

	// the same scores classifyOne would ask for, without writing anything; null for a muted or empty thread
	private static BrainClassifier.Scores scoreOnly(Context ctx, String threadId) {
		List<Map<String, Object>> messages = used(BrainThreadMessages.read(ctx.user(), ctx.ownerId(), ctx.ownerType(),
				threadId, ctx.window().messages(), BrainMessageSource.current()));
		if (messages.isEmpty()) {
			return null;
		}
		String subject = CollaborationDbUtils.queryOne("SELECT SUBJECT FROM BRAIN_THREAD WHERE OWNER_ID = ? AND "
				+ "OWNER_TYPE = ? AND THREAD_ID = ?", rs -> CollaborationDbUtils.getString(rs, "SUBJECT"), ctx.ownerId(),
				ctx.ownerType(), threadId);
		return modelScores(ctx, threadId, subject, messages, hasKeptLink(ctx, threadId));
	}

	// the messages read, less those of people kept out of the thread, as summaries and the assistant leave them
	// out; none for a muted thread
	@SuppressWarnings("unchecked")
	private static List<Map<String, Object>> used(Map<String, Object> read) {
		if (Boolean.TRUE.equals(read.get("muted")) || !(read.get("messages") instanceof List<?> messages)) {
			return List.of();
		}
		return ((List<Map<String, Object>>) messages).stream()
				.filter(message -> !Boolean.TRUE.equals(message.get("excluded"))).toList();
	}

	// the topics a sender here is a VIP in, unless kept out of that topic
	private static Set<String> vipTopics(Context ctx, String threadId, String source, List<Map<String, Object>> messages) {
		Set<String> out = new HashSet<>();
		for (Map<String, Object> message : messages) {
			for (String topicId : ctx.topicVips().getOrDefault(message.get("fromId"), Set.of())) {
				if (BrainRulesGate.TOPIC_VIP.equals(standing(ctx, threadId, message, source, List.of(topicId)).level())) {
					out.add(topicId);
				}
			}
		}
		return out;
	}

	// the message's sender on a thread with these topics (BrainRulesGate.standing)
	private static BrainRulesGate.Standing standing(Context ctx, String threadId, Map<String, Object> message, String source,
			Collection<String> topicIds) {
		String personId = (String) message.get("fromId");
		String from = BrainRulesGate.norm(CollaborationDbUtils.asString(message.get("fromAddress")));
		return BrainRulesGate.standing(BrainThreadRuleOverrides.rules(ctx.ownerId(), ctx.ownerType(), threadId, ctx.rules()),
				from == null ? "" : from, personId, null, source, topicIds,
				ctx.topicVips().getOrDefault(personId, Set.of()), ctx.vips().contains(personId));
	}

	// every other sender on the thread is automated or sent it as machine mail, and the owner never wrote
	private static boolean machineOnly(Context ctx, String threadId) {
		List<Object[]> rows = CollaborationDbUtils.query("SELECT SENDER_PERSON_ID, AUTO FROM BRAIN_MESSAGE WHERE "
				+ "OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ? AND SENDER_PERSON_ID IS NOT NULL",
				rs -> new Object[] { rs.getString(1), CollaborationDbUtils.getBoolean(rs, "AUTO") }, ctx.ownerId(),
				ctx.ownerType(), threadId);
		boolean allSenders = true;
		boolean allAuto = true;
		for (Object[] r : rows) {
			if (r[0].equals(ctx.self().personId())) {
				return false;
			}
			allSenders &= ctx.automatedSenders().contains(r[0]);
			allAuto &= Boolean.TRUE.equals(r[1]);
		}
		return !rows.isEmpty() && (allSenders || allAuto);
	}

	// the platform model (COLLAB_CLASSIFIER_ENGINE_ID); the caller needs access to
	// it
	static String requireEngine(User user) {
		String engine = platformEngine();
		if (engine == null) {
			throw new IllegalArgumentException("No classifier model is set; an admin sets "
					+ Constants.COLLAB_CLASSIFIER_ENGINE_ID + " in RDF_Map.prop");
		}
		if (!SecurityEngineUtils.userCanViewEngine(user, engine)) {
			throw new IllegalArgumentException("You do not have access to the classifier model (" + engine
					+ "); ask an admin to share it with you");
		}
		return engine;
	}

	/** The platform classifier engine id from RDF_Map.prop, or null when unset. */
	public static String platformEngine() {
		String id = Utility.getDIHelperProperty(Constants.COLLAB_CLASSIFIER_ENGINE_ID);
		return id == null || id.isBlank() ? null : id.trim();
	}

	// the classifier's defaults, unless RDF_Map carries cutoffs for this engine
	@SuppressWarnings("unchecked")
	private static BrainClassifier.Cutoffs cutoffs(String engine, BrainClassifier classifier) {
		BrainClassifier.Cutoffs base = classifier.cutoffs();
		Map<String, Object> all = CollaborationDbUtils
				.parseMap(Utility.getDIHelperProperty(Constants.COLLAB_CLASSIFIER_CUTOFFS));
		Object mine = all == null ? null : all.get(engine);
		if (!(mine instanceof Map<?, ?> m)) {
			return base;
		}
		Map<String, Object> c = (Map<String, Object>) m;
		return new BrainClassifier.Cutoffs(number(c.get("fyiAt"), base.fyiAt()), number(c.get("asksAt"), base.asksAt()),
				number(c.get("automatedAt"), base.automatedAt()));
	}

	private static double number(Object value, double fallback) {
		return value instanceof Number n ? n.doubleValue() : fallback;
	}

	// what gets stored and returned: the scores the policy used, plus the model's
	// own answer
	private static Map<String, Object> signals(BrainClassifier.Scores scores) {
		Map<String, Object> signals = new LinkedHashMap<>();
		signals.put("topics", scores.topics());
		signals.put("fyi", scores.fyi());
		signals.put("automated", scores.automated());
		signals.put("urgency", scores.urgency());
		signals.put("raw", scores.raw());
		return signals;
	}

	// the owner as a person: id, display name, and every address, to mark "me" in
	// from, to, and cc
	private static Self self(String ownerId, String ownerType) {
		Map<String, Object> person = CollaborationDbUtils.queryOne("SELECT PERSON_ID, DISPLAY_NAME, EMAIL_NORM "
				+ "FROM BRAIN_PERSON WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND RELATIONSHIP = ?", rs -> {
					Map<String, Object> row = new LinkedHashMap<>();
					row.put("id", rs.getString("PERSON_ID"));
					row.put("name", CollaborationDbUtils.getString(rs, "DISPLAY_NAME"));
					row.put("email", CollaborationDbUtils.getString(rs, "EMAIL_NORM"));
					return row;
				}, ownerId, ownerType, "self");
		if (person == null) {
			return new Self(null, "the owner", Set.of());
		}
		Set<String> addresses = new HashSet<>(CollaborationDbUtils.query(
				"SELECT VALUE_NORM FROM BRAIN_PERSON_ADDRESS "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND PERSON_ID = ?",
				rs -> rs.getString(1), ownerId, ownerType, person.get("id")));
		if (person.get("email") != null) {
			addresses.add((String) person.get("email"));
		}
		return new Self((String) person.get("id"), (String) person.get("name"), addresses);
	}

	// "to" or "cc" when the owner is on the newest message that way, else "none". By address only: a colleague with
	// the owner's name is someone else
	static String recipientRole(Self self, Map<String, Object> message, String source) {
		// the owner's addresses are not known yet: do not guess. A chat message read live has no To or Cc, and
		// everyone in the chat is on it (the import lists them all as To)
		if (self.addresses().isEmpty() || "teams".equals(source)) {
			return "to";
		}
		for (String field : new String[] { "to", "cc" }) {
			if (message.get(field) instanceof List<?> list) {
				for (Object r : list) {
					if (r instanceof Map<?, ?> m && self.addresses()
							.contains(BrainRulesGate.norm(CollaborationDbUtils.asString(m.get("address"))))) {
						return field;
					}
				}
			}
		}
		return "none";
	}

	private static List<String> names(Self self, Object recipients) {
		List<String> names = new ArrayList<>();
		if (recipients instanceof List<?> list) {
			for (Object r : list) {
				if (r instanceof Map<?, ?> m) {
					String address = BrainRulesGate.norm(CollaborationDbUtils.asString(m.get("address")));
					Object name = m.get("name");
					names.add(address != null && self.addresses().contains(address) ? "me"
							: name != null ? String.valueOf(name) : String.valueOf(m.get("address")));
				}
			}
		}
		return names;
	}

	// the topics a chat or thread can be scored against, with the "Something else" way out
	static List<BrainClassifier.TopicOption> topicOptions(String ownerId, String ownerType) {
		List<BrainClassifier.TopicOption> topics = new ArrayList<>(topics(ownerId, ownerType));
		if (!topics.isEmpty()) {
			topics.add(new BrainClassifier.TopicOption(OTHER_TOPIC, "Something else",
					"Not about the other topics: other work, personal, travel, automated mail, or a note that someone is away "
							+ "(time off, out of office, an appointment)."));
		}
		return topics;
	}

	// active and dormant topics with a description the model can match against
	private static List<BrainClassifier.TopicOption> topics(String ownerId, String ownerType) {
		// the topic's profile: its key people, and the outside domains they write from
		String myDomain = BrainMailImport.domain(CollaborationDbUtils.queryOne("SELECT EMAIL_NORM FROM BRAIN_PERSON "
				+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND RELATIONSHIP = ?", rs -> rs.getString(1), ownerId, ownerType,
				"self"));
		BrainOrgDomains.Org ownOrg = BrainOrgDomains.load(ownerId, ownerType, myDomain);
		Map<String, Set<String>> people = new HashMap<>();
		Map<String, Set<String>> domains = new HashMap<>();
		// the folders the owner keeps the topic's mail in
		Map<String, List<String>> folders = BrainMailFolders.topicFolders(ownerId, ownerType);
		CollaborationDbUtils.query("SELECT tp.TOPIC_ID, p.DISPLAY_NAME, p.EMAIL_NORM FROM BRAIN_TOPIC_PERSON tp JOIN "
				+ "BRAIN_PERSON p ON p.OWNER_ID = tp.OWNER_ID AND p.OWNER_TYPE = tp.OWNER_TYPE AND p.PERSON_ID = tp.PERSON_ID "
				+ "WHERE tp.OWNER_ID = ? AND tp.OWNER_TYPE = ? AND tp.STATE IN (?, ?) ORDER BY tp.CHANGED_AT", rs -> {
					String name = CollaborationDbUtils.getString(rs, "DISPLAY_NAME");
					if (name != null && !name.isBlank()) {
						people.computeIfAbsent(rs.getString(1), k -> new LinkedHashSet<>()).add(name);
					}
					String domain = BrainMailImport.domain(CollaborationDbUtils.getString(rs, "EMAIL_NORM"));
					if (domain != null && !ownOrg.isMine(domain)) {
						domains.computeIfAbsent(rs.getString(1), k -> new LinkedHashSet<>()).add(domain);
					}
					return null;
				}, ownerId, ownerType, BrainTopicUtils.MEMBER, BrainTopicUtils.SUGGESTED);
		return CollaborationDbUtils.query(
				"SELECT t.TOPIC_ID, t.NAME, t.DESCRIPTION, t.SUGGEST_REASON, t.KEYWORDS_JSON, " + "a.NAME AS ACCOUNT "
						+ "FROM BRAIN_TOPIC t LEFT JOIN BRAIN_ACCOUNT a ON a.OWNER_ID = t.OWNER_ID AND a.OWNER_TYPE = t.OWNER_TYPE "
						+ "AND a.ACCOUNT_ID = t.ACCOUNT_ID WHERE t.OWNER_ID = ? AND t.OWNER_TYPE = ? AND t.STATUS IN (?, ?) "
						+ "ORDER BY t.TOPIC_ID",
				rs -> {
					StringBuilder describe = new StringBuilder();
					// a suggested topic has no description yet; why it was suggested is the next
					// best thing
					String description = CollaborationDbUtils.getString(rs, "DESCRIPTION");
					if (description == null || description.isBlank()) {
						description = CollaborationDbUtils.getString(rs, "SUGGEST_REASON");
					}
					if (description != null) {
						describe.append(description);
					}
					String account = CollaborationDbUtils.getString(rs, "ACCOUNT");
					if (account != null) {
						describe.append(" Account: ").append(account).append('.');
					}
					String topicId = rs.getString("TOPIC_ID");
					if (people.containsKey(topicId)) {
						describe.append(" Key people: ")
								.append(String.join(", ", people.get(topicId).stream().limit(KEY_PEOPLE).toList())).append('.');
					}
					if (domains.containsKey(topicId)) {
						describe.append(" Domains: ").append(String.join(", ", domains.get(topicId))).append('.');
					}
					if (folders.containsKey(topicId)) {
						describe.append(" Outlook folder: ").append(String.join("; ", folders.get(topicId)))
								.append('.');
					}
					List<Object> keywords = CollaborationDbUtils
							.parseList(CollaborationDbUtils.getString(rs, "KEYWORDS_JSON"));
					if (!keywords.isEmpty()) {
						describe.append(" Keywords: ")
								.append(String.join(", ", CollaborationDbUtils.toStringList(keywords))).append('.');
					}
					return new BrainClassifier.TopicOption(rs.getString("TOPIC_ID"),
							CollaborationDbUtils.getString(rs, "NAME"), describe.toString().trim());
				}, ownerId, ownerType, BrainTopicUtils.ACTIVE, BrainTopicUtils.DORMANT);
	}

	// a dry run looks at every unmuted thread; a real run only at threads with no
	// work item yet
	private static List<String> pending(String ownerId, String ownerType, boolean all) {
		return CollaborationDbUtils
				.query("SELECT t.THREAD_ID FROM BRAIN_THREAD t WHERE t.OWNER_ID = ? AND t.OWNER_TYPE = ? "
						+ "AND (t.MUTED IS NULL OR t.MUTED = ?) AND (t.AUTOMATED IS NULL OR t.AUTOMATED = ?)"
						+ (all ? ""
								: " AND NOT EXISTS (SELECT 1 FROM WORK_ITEM w "
										+ "WHERE w.OWNER_ID = t.OWNER_ID AND w.OWNER_TYPE = t.OWNER_TYPE AND w.THREAD_ID = t.THREAD_ID)")
						+ " ORDER BY t.LAST_MESSAGE_AT DESC", rs -> rs.getString(1), ownerId, ownerType, false, false);
	}

	private static List<String> participants(Context ctx, String threadId) {
		return CollaborationDbUtils.query("SELECT p.PERSON_ID, p.DISPLAY_NAME, p.JOB_TITLE, p.COMPANY FROM "
				+ "BRAIN_THREAD_PARTICIPANT tp JOIN BRAIN_PERSON p ON p.OWNER_ID = tp.OWNER_ID AND p.OWNER_TYPE = tp.OWNER_TYPE "
				+ "AND p.PERSON_ID = tp.PERSON_ID WHERE tp.OWNER_ID = ? AND tp.OWNER_TYPE = ? AND tp.THREAD_ID = ? "
				+ "ORDER BY p.DISPLAY_NAME", rs -> {
					if (rs.getString("PERSON_ID").equals(ctx.self().personId())) {
						return null;
					}
					String name = CollaborationDbUtils.getString(rs, "DISPLAY_NAME");
					List<String> extra = new ArrayList<>();
					for (String column : new String[] { "JOB_TITLE", "COMPANY" }) {
						String value = CollaborationDbUtils.getString(rs, column);
						if (value != null && !value.isBlank()) {
							extra.add(value);
						}
					}
					return extra.isEmpty() ? name : name + " (" + String.join(", ", extra) + ")";
				}, ctx.ownerId(), ctx.ownerType(), threadId).stream().filter(Objects::nonNull).toList();
	}

	// a link the owner made, or one onboarding filed from the topic's own threads
	private static boolean hasKeptLink(Context ctx, String threadId) {
		return CollaborationDbUtils.exists(
				"SELECT 1 FROM BRAIN_THREAD_TOPIC WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
						+ "AND THREAD_ID = ? AND (SOURCE = ? OR CLASSIFIER_VERSION IN (?, ?))",
				ctx.ownerId(), ctx.ownerType(), threadId, BrainProfileUtils.YOU, BrainTopicOnboarding.VERSION,
				BrainMailFolders.FILED);
	}

	/**
	 * Files each thread under the topic of the folder its newest mail in a linked folder sits in, as when the owner
	 * moves mail into one; no model call. Automated threads, owner-made links and topics the owner turned down
	 * for the thread stay as they are. Returns how many were filed.
	 */
	static int fileByFolder(String ownerId, String ownerType, java.util.Collection<String> threadIds) {
		if (threadIds.isEmpty()) {
			return 0;
		}
		Map<String, String> linked = BrainMailFolders.linkedTopics(ownerId, ownerType);
		int filed = 0;
		for (String threadId : linked.isEmpty() ? List.<String>of() : threadIds) {
			if (folderTopic(ownerId, ownerType, threadId, linked) != null) {
				filed++;
			}
		}
		return filed;
	}

	// the topic a thread was just filed under for its folder, or null when it was not; one thread that cannot be
	// filed never stops the rest
	private static String folderTopic(String ownerId, String ownerType, String threadId, Map<String, String> linked) {
		try {
			String topicId = BrainMailFolders.topicFor(ownerId, ownerType, threadId, linked);
			return topicId != null && linkFolder(ownerId, ownerType, threadId, topicId) ? topicId : null;
		} catch (RuntimeException e) {
			// a topic deleted meanwhile; the next sync or classify run files the thread
			classLogger.warn("Could not file thread {} by its folder: {}", threadId, e.getMessage());
			return null;
		}
	}

	// the folder's topic becomes the thread's: links Brain guessed give way, the owner's own never do
	private static boolean linkFolder(String ownerId, String ownerType, String threadId, String topicId) {
		return linkKept(ownerId, ownerType, threadId, topicId, Map.of("folder", true), BrainMailFolders.FILED);
	}

	// files a thread under a topic on the owner's word (a folder they keep for it, a proposal they accepted): a
	// guess of Brain's gives way, a thread the owner filed or refused for this topic, or an automated one, is left
	static boolean linkKept(String ownerId, String ownerType, String threadId, String topicId,
			Map<String, Object> signals, String version) {
		Timestamp now = CollaborationDbUtils.now();
		boolean[] written = { false };
		CollaborationDbUtils.batch(conn -> {
			BrainTopicReviewProfiles.lock(ownerId, ownerType);
			BrainTopicUtils.requireTopic(ownerId, ownerType, topicId);
			BrainThreadTopicDecisions.lockThread(ownerId, ownerType, threadId);
			String owned = " WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ?";
			if (BrainThreadTopicDecisions.rejected(ownerId, ownerType, threadId).contains(topicId)
					|| CollaborationDbUtils.exists("SELECT 1 FROM BRAIN_THREAD_TOPIC" + owned
							+ " AND (SOURCE = ? OR TOPIC_ID = ?)", ownerId, ownerType, threadId, BrainProfileUtils.YOU,
							topicId)
					|| CollaborationDbUtils.exists("SELECT 1 FROM BRAIN_THREAD" + owned + " AND AUTOMATED = ? AND "
							+ "(AUTOMATED_OVERRIDE IS NULL OR AUTOMATED_OVERRIDE = ?)", ownerId, ownerType, threadId,
							true, false)) {
				return;
			}
			String guessed = " AND CHANGED_BY = ? AND (CLASSIFIER_VERSION IS NULL OR CLASSIFIER_VERSION <> ?)";
			List<String> replaced = CollaborationDbUtils.query("SELECT TOPIC_ID FROM BRAIN_THREAD_TOPIC" + owned
					+ guessed, rs -> rs.getString(1), ownerId, ownerType, threadId, "brain", BrainTopicOnboarding.VERSION);
			CollaborationDbUtils.update(conn, "DELETE FROM BRAIN_THREAD_TOPIC" + owned + guessed, ownerId, ownerType,
					threadId, "brain", BrainTopicOnboarding.VERSION);
			// the thread's cards follow it from the topic Brain had guessed
			for (String from : replaced) {
				CollaborationDbUtils.update(conn, "UPDATE WORK_ITEM SET LINK_TOPIC_ID = ?" + owned
						+ " AND LINK_TOPIC_ID = ?", topicId, ownerId, ownerType, threadId, from);
			}
			boolean hasPrimary = CollaborationDbUtils.exists(
					"SELECT 1 FROM BRAIN_THREAD_TOPIC" + owned + " AND IS_PRIMARY = ?", ownerId, ownerType, threadId,
					true);
			CollaborationDbUtils.update(conn,
					"INSERT INTO BRAIN_THREAD_TOPIC (OWNER_ID, OWNER_TYPE, THREAD_ID, TOPIC_ID, SOURCE, CONFIDENCE, "
							+ "IS_PRIMARY, SIGNALS_JSON, CLASSIFIER_VERSION, CHANGED_BY, CHANGED_AT) "
							+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
					ownerId, ownerType, threadId, topicId, "confirmed", 100, !hasPrimary,
					CollaborationDbUtils.toJson(signals), version, "brain", now);
			CollaborationDbUtils.update(conn, "UPDATE WORK_ITEM SET LINK_TOPIC_ID = ?" + owned
					+ " AND LINK_TOPIC_ID IS NULL", topicId, ownerId, ownerType, threadId);
			written[0] = true;
		});
		if (written[0]) {
			// a question about which topic it is no longer applies
			BrainReviewUtils.dismissForRef(ownerId, ownerType, "thread", threadId);
		}
		return written[0];
	}

	private static int parallel() {
		String value = Utility.getDIHelperProperty(Constants.COLLAB_CLASSIFY_PARALLEL);
		try {
			return value == null || value.isBlank() ? PARALLEL
					: Math.max(1, Math.min(MAX_PARALLEL, Integer.parseInt(value.trim())));
		} catch (NumberFormatException e) {
			classLogger.warn("{} is not a number; using {}", Constants.COLLAB_CLASSIFY_PARALLEL, PARALLEL);
			return PARALLEL;
		}
	}

	// whole days since an ISO time; 0 when unknown
	private static long ageDays(String at) {
		try {
			return at == null ? 0 : java.time.Duration.between(java.time.Instant.parse(at), java.time.Instant.now()).toDays();
		} catch (java.time.format.DateTimeParseException e) {
			return 0;
		}
	}

	// a classifier link replaces an earlier classifier link on the same topic, and a confirmed one also the topics
	// Brain suggested before; the first link left is the primary
	private static boolean link(Context ctx, String threadId, String topicId, String source, int confidence,
			Map<String, Double> topics) {
		Timestamp now = CollaborationDbUtils.now();
		boolean[] written = { false };
		boolean filed = "confirmed".equals(source);
		CollaborationDbUtils.batch(conn -> {
			BrainTopicReviewProfiles.lock(ctx.ownerId(), ctx.ownerType());
			BrainTopicUtils.requireTopic(ctx.ownerId(), ctx.ownerType(), topicId);
			BrainThreadTopicDecisions.lockThread(ctx.ownerId(), ctx.ownerType(), threadId);
			if (BrainThreadTopicDecisions.rejected(ctx.ownerId(), ctx.ownerType(), threadId).contains(topicId)
					|| hasKeptLink(ctx, threadId)) {
				return;
			}
			if (filed) {
				CollaborationDbUtils.update(conn, "DELETE FROM BRAIN_THREAD_TOPIC WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
						+ "AND THREAD_ID = ? AND SOURCE = ? AND CHANGED_BY = ?", ctx.ownerId(), ctx.ownerType(),
						threadId, "suggested", "brain");
			}
			boolean hasPrimary = CollaborationDbUtils.exists(
					"SELECT 1 FROM BRAIN_THREAD_TOPIC WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
							+ "AND THREAD_ID = ? AND IS_PRIMARY = ? AND TOPIC_ID <> ?",
					ctx.ownerId(), ctx.ownerType(), threadId, true, topicId);
			CollaborationDbUtils.update(conn, "DELETE FROM BRAIN_THREAD_TOPIC WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
					+ "AND THREAD_ID = ? AND TOPIC_ID = ?", ctx.ownerId(), ctx.ownerType(), threadId, topicId);
			CollaborationDbUtils.update(conn,
					"INSERT INTO BRAIN_THREAD_TOPIC (OWNER_ID, OWNER_TYPE, THREAD_ID, TOPIC_ID, "
							+ "SOURCE, CONFIDENCE, IS_PRIMARY, SIGNALS_JSON, CLASSIFIER_VERSION, CHANGED_BY, CHANGED_AT) "
							+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
					ctx.ownerId(), ctx.ownerType(), threadId, topicId, source, confidence, !hasPrimary,
					CollaborationDbUtils.toJson(topics), ctx.classifier().version(), "brain", now);
			written[0] = true;
		});
		if (written[0] && filed) {
			// a question about which topic it is no longer applies
			BrainReviewUtils.dismissForRef(ctx.ownerId(), ctx.ownerType(), "thread", threadId);
		}
		return written[0];
	}

	// sort attempts a thread may fail before it is left alone; each sync retries the ones still under this
	static final int SORT_TRIES = 3;

	// a failed sort counts one try, a sorted thread starts again from zero; the next sync reads the count
	private static void recordSort(String ownerId, String ownerType, List<Result> results) {
		for (Result r : results) {
			if (r.error() != null) {
				CollaborationDbUtils.update("UPDATE BRAIN_THREAD SET SORT_FAILS = COALESCE(SORT_FAILS, 0) + 1 WHERE "
						+ "OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ?", ownerId, ownerType, r.threadId());
			} else {
				CollaborationDbUtils.update("UPDATE BRAIN_THREAD SET SORT_FAILS = NULL WHERE OWNER_ID = ? AND "
						+ "OWNER_TYPE = ? AND THREAD_ID = ? AND SORT_FAILS IS NOT NULL", ownerId, ownerType,
						r.threadId());
			}
		}
	}

	private static Map<String, Object> summary(String version, boolean dryRun, List<Result> results) {
		Map<String, Integer> bands = new LinkedHashMap<>();
		Map<String, Integer> work = new LinkedHashMap<>();
		int errors = 0;
		String errorReason = null;
		List<Map<String, Object>> rows = new ArrayList<>();
		for (Result r : results) {
			if (r.error() != null) {
				errors++;
				// one reason is enough for the owner to see why; the log has every thread
				if (errorReason == null) {
					errorReason = r.error().length() > 300 ? r.error().substring(0, 300) : r.error();
				}
			}
			if (r.band() != null) {
				bands.merge(r.band(), 1, Integer::sum);
			}
			if (r.work() != null) {
				work.merge(r.work(), 1, Integer::sum);
			}
			Map<String, Object> row = new LinkedHashMap<>();
			row.put("threadId", r.threadId());
			row.put("topicId", r.topicId());
			row.put("confidence", r.confidence());
			row.put("band", r.band());
			row.put("work", r.work());
			row.put("priority", r.priority());
			row.put("scores", r.scores());
			row.put("error", r.error());
			rows.add(row);
		}
		Map<String, Object> summary = new LinkedHashMap<>();
		summary.put("classifier", version);
		summary.put("dryRun", dryRun);
		summary.put("threads", results.size());
		summary.put("topics", bands);
		summary.put("work", work);
		summary.put("errors", errors);
		summary.put("errorReason", errorReason);
		summary.put("results", rows);
		return summary;
	}

	private static String rootMessage(Throwable e) {
		Throwable t = e;
		while (t.getCause() != null) {
			t = t.getCause();
		}
		// a message-less failure (an NPE) still counts as one
		return t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
	}
}
