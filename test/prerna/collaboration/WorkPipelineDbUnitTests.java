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
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.TextStyle;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntFunction;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import com.google.common.util.concurrent.MoreExecutors;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.model.responses.AskStringModelEngineResponse;
import prerna.util.SystemEngineRegistry;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * Work's cursor and reconcile against an in-memory H2 Collaboration schema,
 * with the model and the mail source stubbed: mail left unread holds WORK_REF
 * back, mail that always fails is moved past, a thread behind on its mail is
 * taken again, and a done claim closes a loose step. Also the prompts' date,
 * Tidy, a rebuild that replaces old steps, the owners' lanes on the Work pool,
 * and the first build.
 */
class WorkPipelineDbUnitTests {

	private Connection connection;
	private MockedStatic<SystemEngineRegistry> registry;
	private MockedStatic<BrainMessageSource> source;
	private User user;
	private String ownerId;
	private String ownerType;
	private final IModelEngine model = mock(IModelEngine.class);
	// what each model call was given; a null reply is a model that fails
	private final List<String> prompts = new ArrayList<>();
	private String reply = "{\"candidates\": []}";
	// runs once, during the next model call
	private Runnable onAsk;
	private final Map<String, String> bodies = new HashMap<>();
	// graph id -> the addresses the message was
	// written to; graph ids of calendar messages
	private final Map<String, List<String>> sentTo = new HashMap<>();
	private final Set<String> invites = new HashSet<>();
	private final Set<String> failing = new HashSet<>();
	private Executor pool;
	private IntFunction<ExecutorService> readPool;
	private IntFunction<ExecutorService> titlePool;
	private IntFunction<ExecutorService> planPool;

	@BeforeEach
	void setUp() throws Exception {
		// the tries below come seconds apart; one test checks the real floor
		WorkPipeline.giveUpAfter = Duration.ZERO;
		// lane jobs and their thread reads run on the
		// test thread, where the static mocks are
		pool = WorkPipeline.pool;
		WorkPipeline.pool = Runnable::run;
		readPool = WorkPipeline.readPool;
		WorkPipeline.readPool = size -> MoreExecutors.newDirectExecutorService();
		titlePool = WorkPipeline.titlePool;
		WorkPipeline.titlePool = size -> MoreExecutors.newDirectExecutorService();
		planPool = WorkReconcile.planPool;
		WorkReconcile.planPool = size -> MoreExecutors.newDirectExecutorService();
		connection = DriverManager.getConnection("jdbc:h2:mem:collab_work_" + UUID.randomUUID());
		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB);
		IRDBMSEngine engine = mock(IRDBMSEngine.class);
		when(engine.getConnection()).thenReturn(connection);
		when(engine.getQueryUtil()).thenReturn(queryUtil);
		when(engine.getPreparedStatement(anyString()))
				.thenAnswer(call -> connection.prepareStatement(call.getArgument(0)));
		registry = mockStatic(SystemEngineRegistry.class);
		registry.when(SystemEngineRegistry::getCollaborationDb).thenReturn(engine);
		try (Statement statement = connection.createStatement()) {
			for (Pair<String, List<Pair<String, String>>> table : new CollaborationOwlCreator(queryUtil)
					.getDBSchema()) {
				List<String> columns = new ArrayList<>();
				for (Pair<String, String> column : table.getValue1()) {
					// quoted as the server quotes them: H2 2.x reserves words such as VALUE
					String name = column.getValue0();
					columns.add((queryUtil.isSelectorKeyword(name) ? queryUtil.getEscapeKeyword(name) : name) + " "
							+ column.getValue1());
				}
				statement.execute("CREATE TABLE " + table.getValue0() + " (" + String.join(", ", columns) + ")");
			}
		}
		// a new owner per test: unfinished tries are counted per owner on a server
		AccessToken token = new AccessToken();
		token.setId("owner-" + UUID.randomUUID());
		token.setName("Owner");
		token.setEmail("owner@test.com");
		token.setProvider(AuthProvider.NATIVE);
		user = new User();
		user.setAccessToken(token);
		Pair<String, String> owner = User.getPrimaryUserIdAndTypePair(user);
		ownerId = owner.getValue0();
		ownerType = owner.getValue1();
		when(model.ask(anyString(), anyString(), any(), anyMap())).thenAnswer(call -> {
			prompts.add(call.getArgument(0));
			Runnable during = onAsk;
			onAsk = null;
			if (during != null) {
				during.run();
			}
			if (reply == null) {
				throw new IllegalStateException("429 Too Many Requests");
			}
			return new AskStringModelEngineResponse(reply, 0, 0);
		});
		BrainMessageSource mail = (u, channel, conversation, graphId) -> {
			if (failing.contains(graphId)) {
				throw new IllegalStateException("Graph returned 503");
			}
			Map<String, Object> message = new HashMap<>(
					Map.of("subject", "Deck", "body", Map.of("content", bodies.get(graphId), "contentType", "text"),
							"from", Map.of("emailAddress", Map.of("name", "Kira", "address", "kira@test.com"))));
			if (sentTo.containsKey(graphId)) {
				message.put("toRecipients", sentTo.get(graphId).stream()
						.map(address -> Map.of("emailAddress", Map.of("name", address, "address", address))).toList());
			}
			if (invites.contains(graphId)) {
				message.put("@odata.type", "#microsoft.graph.eventMessageRequest");
			}
			return message;
		};
		source = mockStatic(BrainMessageSource.class);
		source.when(BrainMessageSource::current).thenReturn(mail);
	}

	@AfterEach
	void tearDown() throws Exception {
		WorkPipeline.giveUpAfter = Duration.ofHours(6);
		WorkPipeline.pool = pool;
		WorkPipeline.readPool = readPool;
		WorkPipeline.titlePool = titlePool;
		WorkReconcile.planPool = planPool;
		source.close();
		registry.close();
		connection.close();
	}

	@Test
	void anOutageOfAFewMinutesNeverMovesTheCursorPastUnreadMail() throws Exception {
		WorkPipeline.giveUpAfter = Duration.ofHours(6);
		thread("th-1", at("2026-11-05T10:00:00"), null);
		email("th-1", "g1", at("2026-11-05T10:00:00"), "Can you send the deck?");
		reply = null;
		for (int i = 0; i < 5; i++) {
			assertThrows(IllegalStateException.class, () -> extract("th-1"));
		}
		// five quick failures, as a model outage gives:
		// the ask is still there to read once it is over
		assertNull(workRef("th-1"));
	}

	@Test
	void mailWhoseFetchFailedHoldsTheCursorUntilThreeTriesInARowFailToReadIt() throws Exception {
		thread("th-1", at("2026-11-05T10:02:00"), null);
		email("th-1", "g1", at("2026-11-05T10:00:00"), "Can you send the deck?");
		email("th-1", "g2", at("2026-11-05T10:01:00"), "Here is the agenda.");
		email("th-1", "g3", at("2026-11-05T10:02:00"), "Thanks.");
		failing.add("g2");
		extract("th-1");
		// g2 was not read: the next run starts just before it, not after g3
		assertEquals("2026-11-05T10:00:59Z", workRef("th-1"));
		// it keeps failing: tries that end where they started
		// count, and the third in a row moves past it
		for (int i = 0; i < 2; i++) {
			extract("th-1");
			assertEquals("2026-11-05T10:00:59Z", workRef("th-1"));
		}
		extract("th-1");
		assertEquals("2026-11-05T10:02:00Z", workRef("th-1"));
	}

	@Test
	@SuppressWarnings("unchecked")
	void mailPastTheCharacterBudgetIsReadByTheNextRunInsteadOfSkipped() throws Exception {
		thread("th-1", at("2026-11-05T10:11:00"), null);
		for (int i = 0; i < 12; i++) {
			String n = String.format("%02d", i);
			// ten of these fill the budget
			email("th-1", "g" + n, at("2026-11-05T10:" + n + ":00"),
					("Part " + n + " " + "x".repeat(4000)).substring(0, 4000));
		}
		extract("th-1");
		assertEquals("2026-11-05T10:09:59Z", workRef("th-1"));
		extract("th-1");
		assertEquals("2026-11-05T10:11:00Z", workRef("th-1"));
		// the first ten, then the last two: none read twice, none skipped
		assertEquals(List.of(10, 2), prompts.stream()
				.map(p -> ((List<Object>) CollaborationDbUtils.firstJsonObject(p).get("messages")).size()).toList());
	}

	@Test
	void mailHiddenOnPurposeDoesNotHoldTheCursorBack() throws Exception {
		thread("th-1", at("2026-11-05T10:01:00"), null);
		email("th-1", "g1", at("2026-11-05T10:00:00"), "Can you send the deck?");
		email("th-1", "g2", at("2026-11-05T10:01:00"), "Weekly newsletter");
		sql("UPDATE BRAIN_MESSAGE SET DECISION = ? WHERE GRAPH_ID = 'g2'", BrainRulesGate.OFF);
		extract("th-1");
		// the cursor reaches the thread's newest
		// mail, so the thread is not behind on it
		assertEquals("2026-11-05T10:01:00Z", workRef("th-1"));
	}

	@Test
	void anExtractThatKeepsFailingMovesPastItsMailOnTheThirdTryInARow() throws Exception {
		thread("th-1", at("2026-11-05T10:00:00"), null);
		email("th-1", "g1", at("2026-11-05T10:00:00"), "Can you send the deck?");
		// a reply that cannot be read is about this
		// thread's mail, not about the model being down
		reply = "this is not json";
		for (int i = 0; i < 2; i++) {
			assertThrows(IllegalStateException.class, () -> extract("th-1"));
			assertNull(workRef("th-1"));
		}
		assertThrows(IllegalStateException.class, () -> extract("th-1"));
		assertEquals("2026-11-05T10:00:00Z", workRef("th-1"));
	}

	@Test
	void aLongModelOutageNeverMovesTheCursorWhateverTheTimeOrTheNumberOfTries() throws Exception {
		thread("th-1", at("2026-11-05T10:00:00"), null);
		email("th-1", "g1", at("2026-11-05T10:00:00"), "Can you send the deck?");
		// the model is down (429) for far more tries
		// than the give-up count, with no minimum span
		reply = null;
		for (int i = 0; i < 8; i++) {
			assertThrows(IllegalStateException.class, () -> extract("th-1"));
			assertNull(workRef("th-1"));
		}
		// back up: the ask is read
		reply = "{\"candidates\": [{\"kind\": \"task\", \"text\": \"Send the deck\", \"assignee\": \"me\", "
				+ "\"askedBy\": \"me\", \"directedAtOwner\": true, \"message\": \"m1\", \"due\": \"\", "
				+ "\"quote\": \"\"}]}";
		extract("th-1");
		assertEquals(1,
				value("SELECT COUNT(*) FROM WORK_CANDIDATE WHERE ASSIGNEE = 'me'") instanceof Number n ? n.intValue()
						: -1);
	}

	@Test
	void anAssigneeTheModelCannotPlaceStaysUnclearOnTheCandidate() throws Exception {
		thread("th-1", at("2026-11-05T10:00:00"), null);
		email("th-1", "g1", at("2026-11-05T10:00:00"), "Someone should send the deck.");
		reply = "{\"candidates\": [{\"kind\": \"task\", \"text\": \"Send the deck\", \"assignee\": \"Bob\", "
				+ "\"askedBy\": \"p1\", \"directedAtOwner\": false, \"message\": \"m1\", \"due\": \"\", "
				+ "\"quote\": \"\"}]}";
		extract("th-1");
		assertEquals("unclear", value("SELECT ASSIGNEE FROM WORK_CANDIDATE WHERE TEXT = 'Send the deck'"));
	}

	@Test
	void eachSyncRunAlsoTakesThreadsBehindOnTheirMailButNotTheBacklog() throws Exception {
		LocalDateTime now = LocalDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.SECONDS);
		thread("behind", now.minusHours(1), now.minusHours(2));
		thread("current", now.minusHours(1), now.minusHours(1));
		thread("muted", now.minusHours(1), now.minusHours(2));
		sql("UPDATE BRAIN_THREAD SET MUTED = TRUE WHERE THREAD_ID = 'muted'");
		thread("automated", now.minusHours(1), now.minusHours(2));
		sql("UPDATE BRAIN_THREAD SET AUTOMATED = TRUE WHERE THREAD_ID = 'automated'");
		thread("synced", now.minusMinutes(5), now.minusHours(2));
		// never read by Work: only recent mail counts
		thread("never-read", now.minusDays(2), null);
		thread("never-read-old", now.minusDays(10), null);
		thread("quiet-since-before-the-build", now.minusDays(40), now.minusDays(41));
		assertEquals(List.of("behind", "never-read"), WorkPipeline.lagging(ownerId, ownerType, List.of("synced")));
		for (int i = 0; i < 12; i++) {
			thread("more-" + i, now.minusMinutes(30 + i), now.minusHours(3));
		}
		assertEquals(10, WorkPipeline.lagging(ownerId, ownerType, List.of()).size());
	}

	@Test
	void aDoneClaimClosesAStepOfItsOwnThreadAndNotOneOfAnotherThreadItDoesNotName() throws Exception {
		LocalDateTime at = at("2026-11-05T10:00:00");
		// Kira's ask on an unfiled thread became a
		// loose step; the owner's reply is a done claim
		thread("unfiled", at, null);
		step("kira-step", "unfiled", null, "Send Kira the deck");
		candidate("reply", "unfiled", null, "Sent Kira the deck", at.plusMinutes(1));
		// a loose step under a topic, and a done claim on another of the topic's
		// threads that does not name it: on real mail such a claim matched the wrong
		// step far more often than the right one, so the step stays open
		sql("INSERT INTO BRAIN_TOPIC (OWNER_ID, OWNER_TYPE, TOPIC_ID, NAME, STATUS) VALUES (?, ?, 'budget', 'Budget', "
				+ "'active')", ownerId, ownerType);
		thread("ask", at, null);
		thread("answer", at, null);
		for (String threadId : List.of("ask", "answer")) {
			sql("INSERT INTO BRAIN_THREAD_TOPIC (OWNER_ID, OWNER_TYPE, THREAD_ID, TOPIC_ID, SOURCE, IS_PRIMARY) VALUES "
					+ "(?, ?, ?, 'budget', 'you', TRUE)", ownerId, ownerType, threadId);
		}
		step("budget-step", "ask", "budget", "Review the budget");
		candidate("reviewed", "answer", "budget", "The numbers are in", at.plusMinutes(2));
		// in each topic's batch the loose step is s1
		reply = "{\"decisions\": [{\"candidate\": \"c1\", \"action\": \"closes\", \"ref\": \"s1\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c2\", \"action\": \"closes\", \"ref\": \"s1\", \"reason\": \"\"}], "
				+ "\"newItems\": [], \"loose\": []}";
		WorkPipeline.reconcile(user, ownerId, ownerType, model);
		assertEquals("done", value("SELECT STATUS FROM WORK_THREAD_STEP WHERE STEP_ID = 'kira-step'"));
		assertEquals("open", value("SELECT STATUS FROM WORK_THREAD_STEP WHERE STEP_ID = 'budget-step'"));
		assertEquals("closes", value("SELECT RESULT FROM WORK_CANDIDATE WHERE CANDIDATE_ID = 'reply'"));
		// the claim is kept as news on the topic
		assertEquals("topic_update", value("SELECT RESULT FROM WORK_CANDIDATE WHERE CANDIDATE_ID = 'reviewed'"));
	}

	@Test
	void anAskTheOwnerWroteIsForThePersonItWentToNotForTheOwner() throws Exception {
		LocalDateTime at = at("2026-11-05T10:00:00");
		thread("inspection", at, null);
		person("self", "Owner", "owner@test.com", "self");
		person("peter", "Peter", "peter@test.com", null);
		sql("INSERT INTO BRAIN_THREAD_PARTICIPANT (OWNER_ID, OWNER_TYPE, THREAD_ID, PERSON_ID) VALUES (?, ?, "
				+ "'inspection', 'peter')", ownerId, ownerType);
		email("inspection", "g1", at, "Good work. Schedule the city inspection.");
		sql("UPDATE BRAIN_MESSAGE SET SENDER_PERSON_ID = 'self' WHERE GRAPH_ID = 'g1'");
		sentTo.put("g1", List.of("peter@test.com"));
		// the model hands the owner their own request,
		// and a promise of theirs in the same message
		reply = "{\"candidates\": [{\"kind\": \"task\", \"text\": \"Schedule the city inspection\", \"assignee\": "
				+ "\"me\", \"askedBy\": \"me\", \"directedAtOwner\": false, \"message\": \"m1\", \"due\": \"\", "
				+ "\"quote\": \"\"}, {\"kind\": \"commitment\", \"text\": \"Tell Ingrid\", \"assignee\": \"me\", "
				+ "\"askedBy\": \"me\", \"directedAtOwner\": false, \"message\": \"m1\", \"due\": \"\", \"quote\": \"\"}]}";
		WorkPipeline.extract(user, ownerId, ownerType, "inspection", model, new String[] { "self", "Owner" });
		assertEquals("peter", value("SELECT ASSIGNEE FROM WORK_CANDIDATE WHERE TEXT = 'Schedule the city inspection'"));
		assertNull(value("SELECT RESULT FROM WORK_CANDIDATE WHERE TEXT = 'Schedule the city inspection'"));
		assertEquals("me", value("SELECT ASSIGNEE FROM WORK_CANDIDATE WHERE TEXT = 'Tell Ingrid'"));
	}

	@Test
	void aLongThreadIsReadBackToItsCursorSoAnAskInItsOldestMailIsFound() throws Exception {
		LocalDateTime start = at("2026-11-05T08:00:00");
		thread("long", start.plusMinutes(69), null);
		person("self", "Owner", "owner@test.com", "self");
		person("peter", "Peter", "peter@test.com", null);
		sql("INSERT INTO BRAIN_THREAD_PARTICIPANT (OWNER_ID, OWNER_TYPE, THREAD_ID, PERSON_ID) VALUES (?, ?, "
				+ "'long', 'peter')", ownerId, ownerType);
		for (int i = 0; i < 70; i++) {
			email("long", "L" + i, start.plusMinutes(i), i == 0 ? "Please send the oldest report." : "Update " + i);
		}
		reply = "{\"candidates\": [{\"kind\": \"task\", \"text\": \"Send the oldest report\", \"assignee\": "
				+ "\"me\", \"askedBy\": \"peter\", \"directedAtOwner\": true, \"message\": \"m1\", \"due\": \"\", "
				+ "\"quote\": \"\"}]}";
		WorkPipeline.extract(user, ownerId, ownerType, "long", model, new String[] { "self", "Owner" });
		// the oldest message was given to the model, not only the newest sixty
		assertTrue(prompts.stream().anyMatch(p -> p.contains("Please send the oldest report.")));
		assertEquals("me", value("SELECT ASSIGNEE FROM WORK_CANDIDATE WHERE TEXT = 'Send the oldest report'"));
	}

	@Test
	void aRelativeDueDateCountsFromTheDayOfItsMailAndIsStoredAsADayNotAMidnight() throws Exception {
		// Thursday 2026-11-05 05:00 UTC is still Wednesday evening in Honolulu
		sql("INSERT INTO BRAIN_PROFILE (OWNER_ID, OWNER_TYPE, TIMEZONE) VALUES (?, ?, ?)", ownerId, ownerType,
				"Pacific/Honolulu");
		LocalDateTime at = at("2026-11-05T05:00:00");
		thread("due", at, null);
		person("self", "Owner", "owner@test.com", "self");
		email("due", "D1", at, "Please send the deck by Friday.");
		reply = "{\"candidates\": [{\"kind\": \"task\", \"text\": \"Send the deck\", \"assignee\": "
				+ "\"me\", \"askedBy\": \"\", \"directedAtOwner\": true, \"message\": \"m1\", "
				+ "\"due\": \"2026-11-06\", \"quote\": \"\"}]}";
		WorkPipeline.extract(user, ownerId, ownerType, "due", model, new String[] { "self", "Owner" });
		// the model is told the day of the mail (owner's
		// zone: Wednesday 2026-11-04), not only today
		assertTrue(prompts.stream().anyMatch(p -> p.contains("\"day\":\"2026-11-04 (Wednesday)\"")),
				prompts.toString());
		// stored at noon UTC, so the day holds for owners west of Greenwich
		assertEquals(Timestamp.valueOf("2026-11-06 12:00:00"),
				value("SELECT DUE_AT FROM WORK_CANDIDATE WHERE TEXT = 'Send the deck'"));
	}

	@Test
	void anAskSentToTheOwnerAloneIsTheOwnersEvenWhenTheModelReadsItAsGroupTalk() throws Exception {
		LocalDateTime at = at("2026-11-05T10:00:00");
		thread("ask", at, null);
		person("self", "Owner", "owner@test.com", "self");
		person("kyle", "Kyle", "kyle@test.com", null);
		sql("INSERT INTO BRAIN_THREAD_PARTICIPANT (OWNER_ID, OWNER_TYPE, THREAD_ID, PERSON_ID) VALUES (?, ?, "
				+ "'ask', 'kyle')", ownerId, ownerType);
		email("ask", "g2", at, "Can you send the budget by Friday?");
		sql("UPDATE BRAIN_MESSAGE SET SENDER_PERSON_ID = 'kyle' WHERE GRAPH_ID = 'g2'");
		sentTo.put("g2", List.of("owner@test.com"));
		reply = "{\"candidates\": [{\"kind\": \"task\", \"text\": \"Send the budget\", \"assignee\": "
				+ "\"me\", \"askedBy\": \"kyle\", \"directedAtOwner\": false, \"message\": \"m1\", \"due\": \"\", "
				+ "\"quote\": \"\"}]}";
		WorkPipeline.extract(user, ownerId, ownerType, "ask", model, new String[] { "self", "Owner" });
		assertEquals("me", value("SELECT ASSIGNEE FROM WORK_CANDIDATE WHERE TEXT = 'Send the budget'"));
		assertNull(value("SELECT DROP_REASON FROM WORK_CANDIDATE WHERE TEXT = 'Send the budget'"));
	}

	@Test
	void anAskTheOwnerWroteToSeveralPeopleIsNoOnesInParticular() {
		assertEquals("group", WorkPipeline.askedOf(Set.of("peter", "marco"), Map.of("p1", "peter", "p2", "marco")));
		assertEquals("peter", WorkPipeline.askedOf(Set.of("peter"), Map.of("p1", "peter", "p2", "marco")));
		// a 1:1 chat has no To: the other person on it
		assertEquals("kira", WorkPipeline.askedOf(Set.of(), Map.of("p1", "kira")));
		assertEquals("group", WorkPipeline.askedOf(null, Map.of("p1", "peter", "p2", "marco")));
	}

	@Test
	@SuppressWarnings("unchecked")
	void aDoneClaimOnAnotherThreadOfTheTopicFinishesTheStepItNames() {
		String reply = "{\"decisions\": [{\"candidate\": \"c1\", \"action\": \"leftover\", \"ref\": \"\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c2\", \"action\": \"leftover\", \"ref\": \"\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c3\", \"action\": \"closes\", \"ref\": \"c1\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c4\", \"action\": \"closes\", \"ref\": \"c2\", \"reason\": \"\"}], "
				+ "\"newItems\": [], \"loose\": [\"c1\", \"c2\"]}";
		Map<String, Object>[] all = new Map[] {
				on(task("c1", "Approve the Tarnwick invoice 4471"), "invoice", "2026-11-05T10:00:00Z"),
				on(task("c2", "Approve overtime request OT-2214"), "overtime", "2026-11-05T10:00:00Z"),
				// said done on the weekly thread, in the step's own words
				on(claim("c3", "Tarnwick invoice 4471 is approved"), "weekly", "2026-11-06T10:00:00Z"),
				// overtime again, but not that request
				on(claim("c4", "Delgado will work four hours of overtime"), "sanitation", "2026-11-12T10:00:00Z") };
		for (Map<String, Object> c : all) {
			c.put("topicId", "finance");
		}
		Map<String, Object> topic = plan(reply, all);
		List<Map<String, Object>> loose = (List<Map<String, Object>>) topic.get("looseSteps");
		assertEquals(List.of("done", "open"), loose.stream().map(s -> s.get("status")).toList());
		assertEquals(1, ((List<?>) topic.get("topicUpdates")).size());
	}

	@Test
	@SuppressWarnings("unchecked")
	void aWorkItemNeedsTheOwnerOnlyWhenAStepComesFromAConversationTheInboxDidNotSetAside() throws Exception {
		String card = "INSERT INTO WORK_ITEM (OWNER_ID, OWNER_TYPE, ITEM_ID, THREAD_ID, SOURCE, TITLE, ASK_TYPE, STATUS, "
				+ "ORIGIN) VALUES (?, ?, ?, ?, 'email', 't', ?, ?, 'brain')";
		for (String thread : List.of("th-fyi", "th-wait", "th-me")) {
			sql("INSERT INTO BRAIN_THREAD (OWNER_ID, OWNER_TYPE, THREAD_ID, SOURCE, SUBJECT) VALUES (?, ?, ?, 'email', ?)",
					ownerId, ownerType, thread, thread);
		}
		sql(card, ownerId, ownerType, "card-fyi", "th-fyi", "fyi", "open");
		sql(card, ownerId, ownerType, "card-wait", "th-wait", "waiting_on", "waiting");
		sql(card, ownerId, ownerType, "card-me", "th-me", "reply", "open");
		String aside = (String) WorkTaskUtils.saveWork(user, Map.of("title", "Read along"), "owner").get("id");
		WorkTaskUtils.addStep(user, Map.of("text", "Note the new date", "taskId", aside, "threadId", "th-fyi"),
				"owner");
		WorkTaskUtils.addStep(user, Map.of("text", "Chase the quote", "taskId", aside, "threadId", "th-wait"), "owner");
		String asked = (String) WorkTaskUtils.saveWork(user, Map.of("title", "Answer Kira"), "owner").get("id");
		WorkTaskUtils.addStep(user, Map.of("text", "Send the deck", "taskId", asked, "threadId", "th-me"), "owner");
		String hand = (String) WorkTaskUtils.saveWork(user, Map.of("title", "Book the room"), "owner").get("id");
		WorkTaskUtils.addStep(user, Map.of("text", "Call the venue", "taskId", hand), "owner");

		// a survey from an organisation the owner has never
		// written with, and an ask from one they have
		String person = "INSERT INTO BRAIN_PERSON (OWNER_ID, OWNER_TYPE, PERSON_ID, EMAIL_NORM, RELATIONSHIP) VALUES (?, "
				+ "?, ?, ?, ?)";
		String message = "INSERT INTO BRAIN_MESSAGE (OWNER_ID, OWNER_TYPE, MESSAGE_KEY, THREAD_ID, SENDER_PERSON_ID) "
				+ "VALUES (?, ?, ?, ?, ?)";
		sql(person, ownerId, ownerType, "p-me", "me@northpine.com", "self");
		sql(person, ownerId, ownerType, "p-panel", "invites@fieldline.com", "external");
		sql(person, ownerId, ownerType, "p-kira", "kira@adatum.com", "external");
		sql(person, ownerId, ownerType, "p-omar", "omar@adatum.com", "external");
		for (String[] row : new String[][] { { "th-survey", "reply" }, { "th-omar", "reply" },
				{ "th-kira", "reply" } }) {
			sql("INSERT INTO BRAIN_THREAD (OWNER_ID, OWNER_TYPE, THREAD_ID, SOURCE, SUBJECT) VALUES (?, ?, ?, 'email', ?)",
					ownerId, ownerType, row[0], row[0]);
			sql(card, ownerId, ownerType, "card-" + row[0], row[0], row[1], "open");
		}
		sql(message, ownerId, ownerType, "m1", "th-survey", "p-panel");
		sql(message, ownerId, ownerType, "m2", "th-omar", "p-omar");
		// the owner has written with Kira, so Omar's organisation is one they work with
		sql(message, ownerId, ownerType, "m3", "th-kira", "p-kira");
		sql(message, ownerId, ownerType, "m4", "th-kira", "p-me");
		String survey = (String) WorkTaskUtils.saveWork(user, Map.of("title", "Survey"), "owner").get("id");
		WorkTaskUtils.addStep(user, Map.of("text", "Take the survey", "taskId", survey, "threadId", "th-survey"),
				"owner");
		String omar = (String) WorkTaskUtils.saveWork(user, Map.of("title", "Omar"), "owner").get("id");
		WorkTaskUtils.addStep(user, Map.of("text", "Send Omar the quote", "taskId", omar, "threadId", "th-omar"),
				"owner");

		Map<String, Map<String, Object>> byId = new java.util.HashMap<>();
		for (Map<String, Object> item : (List<Map<String, Object>>) WorkTaskUtils.listMyWork(user, Map.of())
				.get("workItems")) {
			byId.put((String) item.get("id"), item);
		}
		assertEquals(false, byId.get(aside).get("needsYou"));
		assertEquals(true, byId.get(aside).get("mine"));
		assertEquals(true, byId.get(asked).get("needsYou"));
		// made by hand, no conversation behind it
		assertEquals(true, byId.get(hand).get("needsYou"));
		assertEquals(false, byId.get(survey).get("needsYou"));
		assertEquals(true, byId.get(omar).get("needsYou"));
		List<Map<String, Object>> steps = (List<Map<String, Object>>) byId.get(aside).get("openSteps");
		assertEquals(Set.of("fyi", "waiting"),
				steps.stream().map(step -> step.get("inbox")).collect(java.util.stream.Collectors.toSet()));

		// the owner says a set-aside step does need them: their word outranks the card
		String surveyStep = (String) ((List<Map<String, Object>>) byId.get(survey).get("openSteps")).get(0).get("id");
		WorkTaskUtils.updateStep(user, surveyStep, Map.of("status", "open"), "owner");
		for (Map<String, Object> item : (List<Map<String, Object>>) WorkTaskUtils.listMyWork(user, Map.of())
				.get("workItems")) {
			if (survey.equals(item.get("id"))) {
				assertEquals(true, item.get("needsYou"));
				assertEquals(null, ((List<Map<String, Object>>) item.get("openSteps")).get(0).get("inbox"));
			}
		}

		// a card that warns about its sender does not make its step need the owner,
		// until the owner says so
		String warning = WorkTaskUtils.SENDER_WARNING + "adatum-billing.com is not adatum.com";
		sql("UPDATE WORK_ITEM SET REASONS_JSON = ? WHERE ITEM_ID = ?", "[\"" + warning + "\",\"Asks you to pay\"]",
				"card-th-omar");
		Map<String, Object> warned = item(omar);
		Map<String, Object> warnedStep = ((List<Map<String, Object>>) warned.get("openSteps")).get(0);
		assertEquals(false, warned.get("needsYou"));
		assertEquals("outside", warnedStep.get("inbox"));
		assertEquals(warning, warnedStep.get("senderWarning"));
		WorkTaskUtils.updateStep(user, (String) warnedStep.get("id"), Map.of("status", "open"), "owner");
		warned = item(omar);
		assertEquals(true, warned.get("needsYou"));
		assertEquals(warning, ((List<Map<String, Object>>) warned.get("openSteps")).get(0).get("senderWarning"));
	}

	@SuppressWarnings("unchecked")
	private Map<String, Object> item(String id) {
		return ((List<Map<String, Object>>) WorkTaskUtils.listMyWork(user, Map.of()).get("workItems")).stream()
				.filter(item -> id.equals(item.get("id"))).findFirst().orElseThrow();
	}

	@Test
	@SuppressWarnings("unchecked")
	void whatTheOwnerSettledIsNotMadeAgainOrClosedAgainByOlderMail() throws Exception {
		// the owner removed one step and reopened another that a message had closed;
		// then the mail is read again
		step("s-gone", "deck", null, "Send Kira the deck");
		step("s-back", "quote", null, "Approve the Tarnwick quote 4471");
		// removed, not "not mine": newer mail may raise a removed step again, a "not
		// mine" one stays away
		WorkTaskUtils.updateStep(user, "s-gone", Map.of("status", "dropped"), "owner");
		WorkTaskUtils.updateStep(user, "s-back", Map.of("status", "open"), "owner");
		String reply = "{\"decisions\": [{\"candidate\": \"c1\", \"action\": \"leftover\", \"ref\": \"\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c2\", \"action\": \"closes\", \"ref\": \"s1\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c3\", \"action\": \"leftover\", \"ref\": \"\", \"reason\": \"\"}], "
				+ "\"newItems\": [], \"loose\": [\"c1\", \"c3\"]}";
		Map<String, Object> topic = plan(reply,
				// the same ask, from before the owner removed it
				on(task("c1", "Send Kira the deck"), "deck", "2026-11-05T10:00:00Z"),
				// the old done message on the reopened step's conversation
				on(claim("c2", "Approved the Tarnwick quote"), "quote", "2026-11-05T10:00:00Z"),
				// another ask on the same conversation is still work
				on(task("c3", "Book the venue for the offsite"), "deck", "2026-11-05T10:00:00Z"));
		List<Map<String, Object>> loose = (List<Map<String, Object>>) topic.get("looseSteps");
		assertEquals(List.of("Book the venue for the offsite"), loose.stream().map(st -> st.get("text")).toList());
		assertEquals(0, ((List<?>) topic.get("closes")).size());
		assertTrue(((List<Map<String, Object>>) topic.get("dropped")).stream()
				.anyMatch(d -> "the owner already settled this".equals(d.get("reason"))));
		// mail written after the owner's change is new:
		// it may ask again and may finish the step
		String later = java.time.Instant.now().plusSeconds(3600).toString();
		Map<String, Object> next = plan(reply.replace("c3", "c9"), on(task("c1", "Send Kira the deck"), "deck", later),
				on(claim("c2", "Approved the Tarnwick quote"), "quote", later));
		assertEquals(1, ((List<?>) next.get("looseSteps")).size());
		assertEquals(1, ((List<?>) next.get("closes")).size());
	}

	@Test
	void aReminderOfAnAskTheOwnerSaidIsNotTheirsDoesNotComeBackButAFinishedOneCanBeAskedAgain() {
		Map<String, Object> reminder = on(task("c1", "Send Kira the deck"), "deck", "2026-11-09T10:00:00Z");
		Map<String, Object> notMine = new HashMap<>(Map.of("threadId", "deck", "text", "Send Kira the deck", "note",
				"not mine", "ownerSetAt", "2026-11-06 10:00:00"));
		Map<String, Object> finished = new HashMap<>(
				Map.of("threadId", "deck", "text", "Send Kira the deck", "ownerSetAt", "2026-11-06 10:00:00"));
		assertTrue(WorkReconcile.settledBefore(reminder, List.of(notMine)));
		assertFalse(WorkReconcile.settledBefore(reminder, List.of(finished)));
	}

	@Test
	@SuppressWarnings("unchecked")
	void aDoneClaimFinishesOnlyAnEarlierAskOfItsOwnThreadWhenNoTopicHoldsThem() {
		String reply = "{\"decisions\": [{\"candidate\": \"c1\", \"action\": \"leftover\", \"ref\": \"\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c2\", \"action\": \"leftover\", \"ref\": \"\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c3\", \"action\": \"closes\", \"ref\": \"c1\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c4\", \"action\": \"closes\", \"ref\": \"c2\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c5\", \"action\": \"closes\", \"ref\": \"c2\", \"reason\": \"\"}], "
				+ "\"newItems\": [], \"loose\": [\"c1\", \"c2\"]}";
		Map<String, Object> topic = plan(reply, on(task("c1", "Send Kira the deck"), "deck", "2026-11-05T10:00:00Z"),

				on(task("c2", "Approve overtime request OT-2214"), "overtime", "2026-11-05T10:00:00Z"),
				// the owner's reply on the deck thread
				on(claim("c3", "Sent Kira the deck"), "deck", "2026-11-05T11:00:00Z"),
				// overtime on another thread a week later, and a claim older than the ask
				on(claim("c4", "Delgado will work four hours of overtime"), "sanitation", "2026-11-12T10:00:00Z"),
				on(claim("c5", "Overtime is fine"), "overtime", "2026-11-04T10:00:00Z"));
		List<Map<String, Object>> loose = (List<Map<String, Object>>) topic.get("looseSteps");
		assertEquals(List.of("done", "open"), loose.stream().map(s -> s.get("status")).toList());
		assertEquals(1, ((List<?>) topic.get("closes")).size());
		// the two that finish nothing are kept as news
		assertEquals(2, ((List<?>) topic.get("topicUpdates")).size());
	}

	@Test
	@SuppressWarnings("unchecked")
	void aNewAskIsNeverTheEndOfAnOlderOneAndAnAskOfTheOwnerIsNeverDropped() {
		String reply = "{\"decisions\": [{\"candidate\": \"c1\", \"action\": \"leftover\", \"ref\": \"\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c2\", \"action\": \"closes\", \"ref\": \"c1\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c3\", \"action\": \"drop\", \"ref\": \"\", \"reason\": \"personal\"}], "
				+ "\"newItems\": [], \"loose\": [\"c1\"]}";
		Map<String, Object> topic = plan(reply,
				on(task("c1", "Review the last paragraph of the draft"), "bureau", "2026-11-05T10:00:00Z"),
				on(task("c2", "Sign the response on page 3"), "bureau", "2026-11-06T10:00:00Z"),
				on(task("c3", "Take the cat for Saturday night"), "move", "2026-11-06T10:00:00Z"));
		List<Map<String, Object>> loose = (List<Map<String, Object>>) topic.get("looseSteps");
		assertEquals(List.of("open", "open", "open"), loose.stream().map(s -> s.get("status")).toList());
		assertTrue(((List<?>) topic.get("closes")).isEmpty());
		assertTrue(((List<?>) topic.get("dropped")).isEmpty());
	}

	@Test
	void topicDiscoveryReadsWhatThePoolSaysThroughTheThreadReadAndKeepsNone() throws Exception {
		LocalDateTime at = at("2026-11-05T10:00:00");
		thread("freezer", at, null);
		email("freezer", "g1", at, "The compressor teardown is booked for Tuesday");
		email("freezer", "g2", at.plusMinutes(5), "Crane deposit is paid");
		thread("away", at, null);
		email("away", "g3", at, "Cannot be fetched");
		failing.add("g3");
		// reads run on the test thread, where the static mocks are
		int readers = BrainTopicOnboarding.readers;
		BrainTopicOnboarding.readers = 1;
		try {
			Map<String, Object> notes = new HashMap<>();
			List<BrainTopicStructure.Facts> pool = new ArrayList<>();
			for (String id : List.of("freezer", "away")) {
				pool.add(new BrainTopicStructure.Facts(id, "About " + id, at.toString(), List.of(), Set.of(), false,
						false, false, false, 1, true, null, Set.of()));
			}
			Map<String, List<BrainTopicStructure.Text>> read = BrainTopicOnboarding
					.reader(user, ownerId, ownerType, BrainMessageSource.current(), notes).read(pool);
			// oldest first, as the thread read cleans them;
			// the thread that cannot be read has no words
			assertEquals(Set.of("freezer"), read.keySet());
			assertEquals(List.of("The compressor teardown is booked for Tuesday", "Crane deposit is paid"),
					read.get("freezer").stream().map(BrainTopicStructure.Text::text).toList());
			assertEquals(1, notes.get("readThreads"));
			assertEquals(1, notes.get("unreadThreads"));
		} finally {
			BrainTopicOnboarding.readers = readers;
		}
	}

	@Test
	void aCalendarMessageIsNotReadForWork() throws Exception {
		LocalDateTime at = at("2026-11-05T10:00:00");
		thread("call", at, null);
		email("call", "g1", at, "Coldspan escalation call Tue 08:00-08:30");
		invites.add("g1");
		extract("call");
		// no model call, and the cursor still moves past the invite
		assertTrue(prompts.isEmpty());
		assertNotNull(workRef("call"));
	}

	@Test
	void aClaimFromAnotherConversationClosesAStepOnlyWhenItsWriterIsWhoTheStepIsFor() throws Exception {
		LocalDateTime at = at("2026-11-05T10:00:00");
		person("self", "Owner", "owner@test.com", "self");
		person("kira", "Kira", "kira@test.com", null);
		sql("INSERT INTO BRAIN_TOPIC (OWNER_ID, OWNER_TYPE, TOPIC_ID, NAME, STATUS) VALUES (?, ?, 'budget', 'Budget', "
				+ "'active')", ownerId, ownerType);
		sql("INSERT INTO BRAIN_SETTINGS (OWNER_ID, OWNER_TYPE, WORK_CLOSE_ACROSS) VALUES (?, ?, TRUE)", ownerId,
				ownerType);
		for (String id : List.of("ask", "kira-says", "owner-says")) {
			thread(id, at, null);
			sql("INSERT INTO BRAIN_THREAD_TOPIC (OWNER_ID, OWNER_TYPE, THREAD_ID, TOPIC_ID, IS_PRIMARY) VALUES (?, ?, ?, "
					+ "'budget', TRUE)", ownerId, ownerType, id);
		}
		step("mine-1", "ask", "budget", "Send Kira the budget");
		step("mine-2", "ask", "budget", "Send Kira the forecast");
		// as the product stores them: an open step with no one
		// named is the owner's loose steps are listed newest
		// first: the forecast step is s1, the budget step s2
		sql("UPDATE WORK_THREAD_STEP SET CREATED_AT = ? WHERE STEP_ID = 'mine-2'",
				Timestamp.valueOf("2026-11-04 10:00:00"));
		// Kira did something else with the same words;
		// the owner did what the other step asks
		candidate("kira-claim", "kira-says", "budget", "Kira approved the budget", at.plusMinutes(1));
		sql("UPDATE WORK_CANDIDATE SET ASKED_BY = 'kira' WHERE CANDIDATE_ID = 'kira-claim'");
		candidate("owner-claim", "owner-says", "budget", "Sent Kira the forecast", at.plusMinutes(2));
		sql("UPDATE WORK_CANDIDATE SET ASKED_BY = 'me' WHERE CANDIDATE_ID = 'owner-claim'");
		reply = "{\"decisions\": [{\"candidate\": \"c1\", \"action\": \"closes\", \"ref\": \"s2\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c2\", \"action\": \"closes\", \"ref\": \"s1\", \"reason\": \"\"}], "
				+ "\"newItems\": [], \"loose\": []}";
		WorkPipeline.reconcile(user, ownerId, ownerType, model);
		String prompt = prompts.get(prompts.size() - 1);
		// the model is told whose each step is and who wrote each claim
		assertTrue(prompt.contains("\"for\":\"me\"") || prompt.contains("\"for\": \"me\""), prompt);
		assertTrue(prompt.contains("\"by\":\"Kira\"") || prompt.contains("\"by\": \"Kira\""), prompt);
		assertTrue(prompt.contains("\"by\":\"me\"") || prompt.contains("\"by\": \"me\""), prompt);
		// Kira's message does not finish the owner's
		// step; the owner's own message finishes theirs
		assertEquals("open", stepStatus("mine-1"));
		assertEquals("done", stepStatus("mine-2"));
	}

	@Test
	void aStepChangesHandsWhenAMessageSaysSoButNotAgainstWhatTheOwnerSetLater() throws Exception {
		LocalDateTime at = at("2026-11-05T10:00:00");
		person("self", "Owner", "owner@test.com", "self");
		person("bob", "Bob", "bob@test.com", null);
		thread("deck", at, null);
		step("deck-step", "deck", null, "Send Kira the deck");
		candidate("handover", "deck", null, "Bob will send Kira the deck", at.plusMinutes(1));
		sql("UPDATE WORK_CANDIDATE SET KIND = 'update', ASSIGNEE = 'bob', MESSAGE_REF = '2026-11-05T10:01:00Z' "
				+ "WHERE CANDIDATE_ID = 'handover'");
		reply = "{\"decisions\": [{\"candidate\": \"c1\", \"action\": \"reassign\", \"ref\": \"s1\", \"reason\": \"\"}], "
				+ "\"newItems\": [], \"loose\": []}";
		WorkPipeline.reconcile(user, ownerId, ownerType, model);
		// Bob has it now, and the owner waits on him
		assertEquals("bob", value("SELECT STEP_OWNER_ID FROM WORK_THREAD_STEP WHERE STEP_ID = 'deck-step'"));
		assertEquals("waiting", stepStatus("deck-step"));
		assertEquals("reassign", value("SELECT RESULT FROM WORK_CANDIDATE WHERE CANDIDATE_ID = 'handover'"));

		// the owner takes it back; the same old message
		// read again does not hand it over a second time
		Map<String, Object> back = new HashMap<>();
		back.put("assigneeId", null);
		back.put("status", "open");
		WorkTaskUtils.updateStep(user, "deck-step", back, "owner");
		candidate("handover-again", "deck", null, "Bob will send Kira the deck", at.plusMinutes(1));
		sql("UPDATE WORK_CANDIDATE SET KIND = 'update', ASSIGNEE = 'bob', MESSAGE_REF = '2026-11-05T10:01:00Z' "
				+ "WHERE CANDIDATE_ID = 'handover-again'");
		WorkPipeline.reconcile(user, ownerId, ownerType, model);
		assertNull(value("SELECT STEP_OWNER_ID FROM WORK_THREAD_STEP WHERE STEP_ID = 'deck-step'"));
		assertEquals("open", stepStatus("deck-step"));
	}

	@Test
	void aStepWhoseMailDidNotSayWhoItIsForKeepsThatDoubt() throws Exception {
		LocalDateTime at = at("2026-11-05T10:00:00");
		thread("venue", at, null);
		candidate("who", "venue", null, "Book the venue", at.plusMinutes(1));
		sql("UPDATE WORK_CANDIDATE SET KIND = 'task', ASSIGNEE = 'unclear' WHERE CANDIDATE_ID = 'who'");
		reply = "{\"decisions\": [{\"candidate\": \"c1\", \"action\": \"leftover\", \"ref\": \"\", \"reason\": \"\"}], "
				+ "\"newItems\": [], \"loose\": [\"c1\"]}";
		WorkPipeline.reconcile(user, ownerId, ownerType, model);
		assertEquals(WorkTaskUtils.UNCLEAR_WHO,
				CollaborationDbUtils.queryOne("SELECT NOTE FROM WORK_THREAD_STEP " + "WHERE OWNER_ID = ?",
						rs -> CollaborationDbUtils.getString(rs, "NOTE"), ownerId));
	}

	@Test
	void aDoneClaimThatNamesARepeatedAskClosesTheStepItRepeats() throws Exception {
		LocalDateTime at = at("2026-11-05T10:00:00");
		thread("deck", at, null);
		step("kira-step", "deck", null, "Send Kira the deck");
		// Kira asks again and the owner's reply finishes it; the close names the repeat
		// (c1), not the step (s1)
		candidate("again", "deck", null, "Send Kira the deck", at.plusMinutes(1));
		sql("UPDATE WORK_CANDIDATE SET KIND = 'task', ASSIGNEE = 'me' WHERE CANDIDATE_ID = 'again'");
		candidate("reply", "deck", null, "Sent Kira the deck", at.plusMinutes(2));
		reply = "{\"decisions\": [{\"candidate\": \"c1\", \"action\": \"same_step\", \"ref\": \"s1\", \"reason\": \"\"}, "
				+ "{\"candidate\": \"c2\", \"action\": \"closes\", \"ref\": \"c1\", \"reason\": \"\"}], "
				+ "\"newItems\": [], \"loose\": []}";
		WorkPipeline.reconcile(user, ownerId, ownerType, model);
		assertEquals("done", value("SELECT STATUS FROM WORK_THREAD_STEP WHERE STEP_ID = 'kira-step'"));
		assertEquals("kira-step", value("SELECT RESULT_REF FROM WORK_CANDIDATE WHERE CANDIDATE_ID = 'reply'"));
	}

	@Test
	void tidyNeverFoldsOrRewordsAStepTheOwnerMade() throws Exception {
		sql("INSERT INTO WORK_TASK (OWNER_ID, OWNER_TYPE, TASK_ID, KIND, TITLE, STATUS, ORIGIN, STATE) VALUES (?, ?, "
				+ "'bill', 'work', 'Answer Bill', 'active', 'brain', 'proposed')", ownerId, ownerType);
		itemStep("brain", "waiting", "brain", "Send Bill the response");
		itemStep("mine", "open", "owner", "Reply to Bill with the response");
		// added on a thread's workspace, which records no origin
		itemStep("workspace", "open", null, "Email Bill the response");
		itemStep("brain-2", "waiting", "brain", "Get Bill the response");
		// only Brain's own duplicate folds, and the owner's open steps that stay do not
		// make the kept step theirs
		assertEquals(1, WorkTaskUtils.mergeSteps(ownerId, ownerType, "bill", "brain", "Send Bill the final response",
				List.of("mine", "workspace", "brain-2")));
		assertEquals(List.of("waiting", "open", "open", "dropped"),
				List.of(stepStatus("brain"), stepStatus("mine"), stepStatus("workspace"), stepStatus("brain-2")));
		// Brain's step folds into the owner's, which keeps the owner's words
		assertEquals(1, WorkTaskUtils.mergeSteps(ownerId, ownerType, "bill", "mine", "Send Bill the response",
				List.of("brain")));
		assertEquals("dropped", stepStatus("brain"));
		assertEquals("Reply to Bill with the response",
				CollaborationDbUtils.queryOne("SELECT TEXT FROM " + "WORK_THREAD_STEP WHERE STEP_ID = ?",
						rs -> CollaborationDbUtils.getString(rs, "TEXT"), "mine"));
	}

	@Test
	void theExtractAndReconcilePromptsGiveTheOwnersDateAndWeekday() throws Exception {
		// 26 hours apart, so one of them is on another date than the server's
		ZoneId zone = ZoneId.of("Pacific/Kiritimati");
		if (LocalDate.now(zone).equals(LocalDate.now())) {
			zone = ZoneId.of("Etc/GMT+12");
		}
		sql("INSERT INTO BRAIN_PROFILE (OWNER_ID, OWNER_TYPE, TIMEZONE) VALUES (?, ?, ?)", ownerId, ownerType,
				zone.getId());
		LocalDate day = LocalDate.now(zone);
		String today = day + " (" + day.getDayOfWeek().getDisplayName(TextStyle.FULL, Locale.ENGLISH) + ")";
		LocalDateTime at = at("2026-11-05T10:00:00");
		thread("th-1", at, null);
		email("th-1", "g1", at, "Can you send the deck tomorrow?");
		extract("th-1");
		candidate("sent", "th-1", null, "Sent the deck", at);
		reply = "{\"decisions\": [], \"newItems\": [], \"loose\": []}";
		WorkPipeline.reconcile(user, ownerId, ownerType, model);
		assertEquals(List.of(today, today),
				prompts.stream().map(p -> CollaborationDbUtils.firstJsonObject(p).get("today")).toList());
	}

	@Test
	void replacingOldStepsRetiresAndRereadsOnlyTheThreadsInTheBuildsWindow() throws Exception {
		LocalDateTime now = LocalDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.SECONDS);
		// both read before, each with a loose step Brain made
		thread("recent", now.minusDays(1), now.minusDays(1));
		email("recent", "g-recent", now.minusDays(1), "Can you send the deck?");
		step("recent-step", "recent", null, "Send the deck");
		thread("older", now.minusDays(20), now.minusDays(20));
		step("older-step", "older", null, "Book the venue");
		Map<String, Object> out;
		try (AutoCloseable models = models(model)) {
			out = WorkPipeline.backfill(user, 7, true);
		}
		assertEquals(1, out.get("retiredSteps"));
		assertEquals(WorkTaskUtils.DROPPED, stepStatus("recent-step"));
		// the window's thread was read again from the start
		assertEquals(1, prompts.size());
		// one quiet since before the window keeps its step and its cursor
		assertEquals("open", stepStatus("older-step"));
		assertEquals(now.minusDays(20).toInstant(ZoneOffset.UTC).toString(), workRef("older"));
	}

	@Test
	void aLongLaneGivesTheOnlyPoolThreadToAnotherOwnerBetweenItsJobs() throws Exception {
		ExecutorService one = Executors.newSingleThreadExecutor();
		WorkPipeline.pool = one;
		try {
			List<String> order = Collections.synchronizedList(new ArrayList<>());
			CountDownLatch go = new CountDownLatch(1);
			CountDownLatch done = new CountDownLatch(4);
			String a = "owner-a-" + UUID.randomUUID();
			String b = "owner-b-" + UUID.randomUUID();
			// A's first job holds the only thread until two
			// more of A's jobs and one of B's are waiting
			WorkPipeline.submit(WorkPipeline.lane(a, ownerType), job(order, "a1", go, done));
			WorkPipeline.submit(WorkPipeline.lane(a, ownerType), job(order, "a2", null, done));
			WorkPipeline.submit(WorkPipeline.lane(a, ownerType), job(order, "a3", null, done));
			WorkPipeline.submit(WorkPipeline.lane(b, ownerType), job(order, "b1", null, done));
			go.countDown();
			assertTrue(done.await(10, TimeUnit.SECONDS));
			assertEquals(List.of("a1", "b1", "a2", "a3"), order);
		} finally {
			one.shutdownNow();
		}
	}

	@Test
	void anOwnersJobsStillRunOneAtATimeAndInOrderOnABiggerPool() throws Exception {
		ExecutorService three = Executors.newFixedThreadPool(3);
		WorkPipeline.pool = three;
		try {
			List<String> order = Collections.synchronizedList(new ArrayList<>());
			List<String> expected = new ArrayList<>();
			AtomicInteger running = new AtomicInteger();
			AtomicBoolean overlapped = new AtomicBoolean();
			CountDownLatch done = new CountDownLatch(40);
			String a = "owner-a-" + UUID.randomUUID();
			String b = "owner-b-" + UUID.randomUUID();
			for (int i = 0; i < 20; i++) {
				String name = "a" + i;
				expected.add(name);
				WorkPipeline.submit(WorkPipeline.lane(a, ownerType), () -> {
					if (running.incrementAndGet() > 1) {
						overlapped.set(true);
					}
					LockSupport.parkNanos(1_000_000);
					order.add(name);
					running.decrementAndGet();
					done.countDown();
				});
				WorkPipeline.submit(WorkPipeline.lane(b, ownerType), done::countDown);
			}
			assertTrue(done.await(10, TimeUnit.SECONDS));
			assertFalse(overlapped.get());
			assertEquals(expected, order);
		} finally {
			three.shutdownNow();
		}
	}

	@Test
	void workFoundWhileTopicsWereReviewedDoesNotStopANewOwnersFirstBuild() throws Exception {
		LocalDateTime now = LocalDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.SECONDS);
		job(BrainMailImport.KIND, "done", "{\"days\": 30}");
		job(BrainThreadClassifier.JOB_KIND, "done", "{}");
		backlog(now, 2);
		// a sync while the owner reviewed topics found an ask on new mail
		thread("new", now.minusHours(1), now.minusHours(1));
		candidate("found", "new", null, "Send Kira the deck", now.minusHours(1));
		sql("UPDATE WORK_CANDIDATE SET RESULT = 'step' WHERE CANDIDATE_ID = 'found'");
		// the filing job this build ends
		job(BrainThreadClassifier.JOB_KIND, "running", "{\"mode\": \"topics\"}");
		try (AutoCloseable models = models(model)) {
			WorkPipeline.firstBuild(user);
		}
		assertEquals(2, backlogRead());
		assertEquals("done", buildState());
	}

	@Test
	void anOwnerWhoseTopicsWereFiledBeforeTheMarkerIsNotBuiltAgain() throws Exception {
		LocalDateTime now = LocalDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.SECONDS);
		job(BrainMailImport.KIND, "done", "{\"days\": 30}");
		// the old first build ran when this filing finished; it found nothing, so no
		// candidate shows it ran
		job(BrainThreadClassifier.JOB_KIND, "done", "{\"mode\": \"topics\"}");
		backlog(now, 2);
		try (AutoCloseable models = models(model)) {
			WorkPipeline.firstBuild(user);
		}
		assertEquals(0, backlogRead());
		assertTrue(prompts.isEmpty());
	}

	@Test
	void aFirstBuildCutOffMidwayIsFinishedByTheNextSyncRunsAPartAtATime() throws Exception {
		LocalDateTime now = LocalDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.SECONDS);
		int part = WorkPipeline.BUILD_PART;
		backlog(now, 2 * part + 5);
		// the model is gone after the first part,
		// which cuts the build off as a restart would
		try (AutoCloseable models = models(model, null, model)) {
			WorkPipeline.firstBuild(user);
			assertEquals(part, backlogRead());
			assertEquals("building", buildState());
			thread("new", now.minusMinutes(5), null);
			email("new", "g-new", now.minusMinutes(5), "Can you send the deck?");
			WorkPipeline.queue(user, ownerId, ownerType, List.of("new"));
			// one more part, besides the sync's own mail
			assertEquals(2 * part, backlogRead());
			WorkPipeline.queue(user, ownerId, ownerType, List.of("new"));
			assertEquals(2 * part + 5, backlogRead());
		}
		assertEquals("done", buildState());
	}

	@Test
	void aFirstBuildAskedForWhileARunIsGoingIsQueuedBehindIt() throws Exception {
		LocalDateTime now = LocalDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.SECONDS);
		backlog(now, 2);
		thread("new", now.minusMinutes(5), null);
		email("new", "g-new", now.minusMinutes(5), "Can you send the deck?");
		// topic filing finishes while a sync run is reading the new mail
		onAsk = () -> WorkPipeline.firstBuild(user);
		try (AutoCloseable models = models(model)) {
			WorkPipeline.queue(user, ownerId, ownerType, List.of("new"));
		}
		assertEquals(2, backlogRead());
		assertEquals("done", buildState());
	}

	@Test
	void aFirstBuildAskedForBeforeTheWorkModelIsSetIsBuiltBySyncRunsOnceItIs() throws Exception {
		LocalDateTime now = LocalDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.SECONDS);
		backlog(now, 2);
		// topic filing has a model of its own; the admin sets the Work model later
		try (MockedStatic<BrainTopicModel> none = mockStatic(BrainTopicModel.class)) {
			WorkPipeline.firstBuild(user);
		}
		assertEquals(0, backlogRead());
		assertEquals("building", buildState());
		thread("new", now.minusMinutes(5), null);
		email("new", "g-new", now.minusMinutes(5), "Can you send the deck?");
		try (AutoCloseable models = models(model)) {
			WorkPipeline.queue(user, ownerId, ownerType, List.of("new"));
		}
		assertEquals(2, backlogRead());
		assertEquals("done", buildState());
	}

	// notes its name once go (if any) opens
	private static Runnable job(List<String> order, String name, CountDownLatch go, CountDownLatch done) {
		return () -> {
			try {
				if (go != null) {
					go.await(10, TimeUnit.SECONDS);
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
			order.add(name);
			done.countDown();
		};
	}

	// the owner's Work model, and what each load of
	// it gives in turn (null: it cannot be loaded)
	private static AutoCloseable models(IModelEngine first, IModelEngine... then) {
		MockedStatic<BrainTopicModel> engine = mockStatic(BrainTopicModel.class);
		engine.when(() -> BrainTopicModel.engine(any())).thenReturn("work-model");
		MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
		utility.when(() -> Utility.getModel("work-model")).thenReturn(first, then);
		// one reader, so threads are read on the
		// test thread, where the static mocks are
		utility.when(() -> Utility.getDIHelperProperty(Constants.COLLAB_WORK_EXTRACT_PARALLEL)).thenReturn("1");
		return () -> {
			utility.close();
			engine.close();
		};
	}

	// threads with an ask each, older than a sync
	// run takes up on its own (they were never read)
	private void backlog(LocalDateTime now, int count) throws Exception {
		for (int i = 0; i < count; i++) {
			String threadId = String.format("old-%02d", i);
			LocalDateTime at = now.minusDays(10).minusMinutes(i);
			thread(threadId, at, null);
			email(threadId, "g-" + threadId, at, "Can you review part " + i + "?");
		}
	}

	private int backlogRead() throws Exception {
		return ((Number) value(
				"SELECT COUNT(*) FROM BRAIN_THREAD WHERE THREAD_ID LIKE 'old-%' AND WORK_REF IS NOT " + "NULL"))
				.intValue();
	}

	private String buildState() {
		Map<String, Object> build = CollaborationDbUtils.parseMap(CollaborationDbUtils.queryOne(
				"SELECT WORK_BUILD_JSON " + "FROM BRAIN_SETTINGS WHERE OWNER_ID = ? AND OWNER_TYPE = ?",
				rs -> CollaborationDbUtils.getString(rs, "WORK_BUILD_JSON"), ownerId, ownerType));
		return build == null ? null : (String) build.get("state");
	}

	private void job(String kind, String status, String params) throws Exception {
		sql("INSERT INTO COLLAB_JOB (OWNER_ID, OWNER_TYPE, JOB_ID, KIND, STATUS, PARAMS_JSON, STARTED_AT) VALUES (?, ?, "
				+ "?, ?, ?, ?, ?)", ownerId, ownerType, UUID.randomUUID().toString(), kind, status, params,
				Timestamp.valueOf(LocalDateTime.now(ZoneOffset.UTC)));
	}

	private void extract(String threadId) {
		WorkPipeline.extract(user, ownerId, ownerType, threadId, model, null);
	}

	private void thread(String threadId, LocalDateTime lastMessageAt, LocalDateTime workRef) throws Exception {
		sql("INSERT INTO BRAIN_THREAD (OWNER_ID, OWNER_TYPE, THREAD_ID, THREAD_KEY, SOURCE, SUBJECT, MUTED, AUTOMATED, "
				+ "MESSAGE_COUNT, LAST_MESSAGE_AT, WORK_REF, CREATED_AT) VALUES (?, ?, ?, ?, 'email', ?, FALSE, FALSE, 0, "
				+ "?, ?, ?)", ownerId, ownerType, threadId, "email:conv-" + threadId, "About " + threadId,
				Timestamp.valueOf(lastMessageAt), workRef == null ? null : workRef.toInstant(ZoneOffset.UTC).toString(),
				Timestamp.valueOf(lastMessageAt));
	}

	private void email(String threadId, String graphId, LocalDateTime receivedAt, String body) throws Exception {
		sql("INSERT INTO BRAIN_MESSAGE (OWNER_ID, OWNER_TYPE, MESSAGE_KEY, THREAD_ID, GRAPH_ID, FOLDER, RECEIVED_AT, "
				+ "DECISION) VALUES (?, ?, ?, ?, ?, 'inbox', ?, 'include')", ownerId, ownerType, "key-" + graphId,
				threadId, graphId, Timestamp.valueOf(receivedAt));
		bodies.put(graphId, body);
	}

	private static Map<String, Object> on(Map<String, Object> c, String threadId, String at) {
		c.put("threadId", threadId);
		c.put("at", at);
		return c;
	}

	private static Map<String, Object> claim(String id, String text) {
		Map<String, Object> c = new LinkedHashMap<>();
		c.put("id", id);
		c.put("kind", "done_claim");
		c.put("assignee", "");
		c.put("text", text);
		return c;
	}

	private static Map<String, Object> task(String id, String text) {
		Map<String, Object> c = new LinkedHashMap<>();
		c.put("id", id);
		c.put("kind", "task");
		c.put("assignee", "me");
		c.put("text", text);
		return c;
	}

	// one batch with no topic, planned against the owner's (empty) work list
	@SafeVarargs
	@SuppressWarnings("unchecked")
	private final Map<String, Object> plan(String modelReply, Map<String, Object>... candidates) {
		reply = modelReply;
		Map<String, Object> plan = WorkReconcile.plan(user, ownerId, ownerType, model, List.of(candidates));
		return ((List<Map<String, Object>>) plan.get("topics")).get(0);
	}

	private void person(String personId, String name, String email, String relationship) throws Exception {
		sql("INSERT INTO BRAIN_PERSON (OWNER_ID, OWNER_TYPE, PERSON_ID, DISPLAY_NAME, EMAIL_NORM, RELATIONSHIP) VALUES "
				+ "(?, ?, ?, ?, ?, ?)", ownerId, ownerType, personId, name, email, relationship);
	}

	private void step(String stepId, String threadId, String topicId, String text) throws Exception {
		sql("INSERT INTO WORK_THREAD_STEP (OWNER_ID, OWNER_TYPE, STEP_ID, THREAD_ID, TEXT, KIND, STATUS, LINK_TOPIC_ID, "
				+ "ORIGIN, CREATED_AT, UPDATED_AT) VALUES (?, ?, ?, ?, ?, 'task', 'open', ?, 'brain', ?, ?)", ownerId,
				ownerType, stepId, threadId, text, topicId, Timestamp.valueOf("2026-11-04 09:00:00"),
				Timestamp.valueOf("2026-11-04 09:00:00"));
	}

	// an item closes when its last open step is done, and
	// reopens when a step on it is open again; one the owner
	// closed stays closed, and one with no steps is left alone
	@Test
	void anItemFollowsItsStepsUnlessTheOwnerClosedIt() throws Exception {
		sql("INSERT INTO WORK_TASK (OWNER_ID, OWNER_TYPE, TASK_ID, KIND, TITLE, STATUS, ORIGIN, STATE) VALUES (?, ?, "
				+ "'bill', 'work', 'Answer Bill', 'active', 'brain', 'proposed')", ownerId, ownerType);
		itemStep("a", "open", "owner", "Reply to Bill");
		itemStep("b", "waiting", "brain", "Send Bill the file");
		WorkTaskUtils.updateStep(user, "a", Map.of("status", "done"), "owner");
		assertEquals("active", value("SELECT STATUS FROM WORK_TASK WHERE TASK_ID = 'bill'"));
		WorkTaskUtils.updateStep(user, "b", Map.of("status", "done"), "brain");
		assertEquals("done", value("SELECT STATUS FROM WORK_TASK WHERE TASK_ID = 'bill'"));
		WorkTaskUtils.updateStep(user, "b", Map.of("status", "open"), "owner");
		assertEquals("active", value("SELECT STATUS FROM WORK_TASK WHERE TASK_ID = 'bill'"));

		// the owner closed the item itself: a step
		// reopened on it does not reopen the item
		WorkTaskUtils.saveWork(user, Map.of("id", "bill", "title", "Answer Bill", "status", "done"), "owner");
		WorkTaskUtils.updateStep(user, "a", Map.of("status", "open"), "owner");
		assertEquals("done", value("SELECT STATUS FROM WORK_TASK WHERE TASK_ID = 'bill'"));

		// the owner reopens an item whose steps are
		// all finished: the next build leaves it open
		WorkTaskUtils.updateStep(user, "a", Map.of("status", "done"), "owner");
		WorkTaskUtils.updateStep(user, "b", Map.of("status", "done"), "owner");
		assertEquals("done", value("SELECT STATUS FROM WORK_TASK WHERE TASK_ID = 'bill'"));
		assertEquals(0L, ((Number) value(
				"SELECT COUNT(*) FROM WORK_THREAD_STEP WHERE TASK_ID = 'bill' AND STATUS IN " + "('open', 'waiting')"))
				.longValue());
		Thread.sleep(20);
		WorkTaskUtils.saveWork(user, Map.of("id", "bill", "title", "Answer Bill", "status", "active"), "owner");
		WorkTaskUtils.settleAll(ownerId, ownerType);
		assertEquals("active", value("SELECT STATUS FROM WORK_TASK WHERE TASK_ID = 'bill'"));

		// an ongoing item is never closed by its steps
		sql("INSERT INTO WORK_TASK (OWNER_ID, OWNER_TYPE, TASK_ID, KIND, TITLE, STATUS, ONGOING, ORIGIN, STATE) VALUES "
				+ "(?, ?, 'ongoing', 'work', 'Watch the line', 'active', ?, 'brain', 'proposed')", ownerId, ownerType,
				true);
		sql("INSERT INTO WORK_THREAD_STEP (OWNER_ID, OWNER_TYPE, STEP_ID, TASK_ID, TEXT, KIND, STATUS, ORIGIN, CREATED_AT, "
				+ "UPDATED_AT) VALUES (?, ?, 'watch', 'ongoing', 'Check the line', 'task', 'open', 'owner', ?, ?)",
				ownerId, ownerType, Timestamp.valueOf("2026-11-04 09:00:00"), Timestamp.valueOf("2026-11-04 09:00:00"));
		WorkTaskUtils.updateStep(user, "watch", Map.of("status", "done"), "owner");
		assertEquals("active", value("SELECT STATUS FROM WORK_TASK WHERE TASK_ID = 'ongoing'"));
	}

	// a step of the work item 'bill'
	private void itemStep(String stepId, String status, String origin, String text) throws Exception {
		sql("INSERT INTO WORK_THREAD_STEP (OWNER_ID, OWNER_TYPE, STEP_ID, TASK_ID, TEXT, KIND, STATUS, ORIGIN, CREATED_AT, "
				+ "UPDATED_AT) VALUES (?, ?, ?, 'bill', ?, 'task', ?, ?, ?, ?)", ownerId, ownerType, stepId, text,
				status, origin, Timestamp.valueOf("2026-11-04 09:00:00"), Timestamp.valueOf("2026-11-04 09:00:00"));
	}

	private Object stepStatus(String stepId) throws Exception {
		return value("SELECT STATUS FROM WORK_THREAD_STEP WHERE STEP_ID = '" + stepId + "'");
	}

	private void candidate(String candidateId, String threadId, String topicId, String text, LocalDateTime at)
			throws Exception {
		sql("INSERT INTO WORK_CANDIDATE (OWNER_ID, OWNER_TYPE, CANDIDATE_ID, THREAD_ID, KIND, TEXT, TOPIC_ID, MESSAGE_AT) "
				+ "VALUES (?, ?, ?, ?, 'done_claim', ?, ?, ?)", ownerId, ownerType, candidateId, threadId, text,
				topicId, Timestamp.valueOf(at));
	}

	private String workRef(String threadId) throws Exception {
		return (String) value("SELECT WORK_REF FROM BRAIN_THREAD WHERE THREAD_ID = '" + threadId + "'");
	}

	private static LocalDateTime at(String text) {
		return LocalDateTime.parse(text);
	}

	private void sql(String sql, Object... params) throws Exception {
		try (PreparedStatement statement = connection.prepareStatement(sql)) {
			for (int i = 0; i < params.length; i++) {
				statement.setObject(i + 1, params[i]);
			}
			statement.executeUpdate();
		}
	}

	private Object value(String sql) throws Exception {
		try (Statement statement = connection.createStatement(); ResultSet rs = statement.executeQuery(sql)) {
			return rs.next() ? rs.getObject(1) : null;
		}
	}
}
