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
package prerna.reactor.agent.run;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.impl.model.Room;
import prerna.om.Insight;
import prerna.om.InsightStore;
import prerna.reactor.agent.GetQueuedAgentRunsReactor;
import prerna.reactor.agent.RemoveQueuedAgentRunReactor;
import prerna.util.JdbcTestDatabase;

/**
 * A message sent while a run works is read by that run at its next step, or
 * starts as the room's next run, or is removed by its sender: one of the three,
 * once. The room's queue lists what waits, in the sender's words.
 */
class AgentRunSteeringUnitTests {

	private static final Pair<String, String> ALICE = Pair.with("alice", "MICROSOFT");

	JdbcTestDatabase db;
	Insight alice;
	/** What the working run was told it read, and how many messages then waited. */
	List<Map<String, Object>> read = new ArrayList<>();
	List<Integer> leftWaiting = new ArrayList<>();

	@BeforeEach
	void setup() throws Exception {
		db = new JdbcTestDatabase();
		when(db.engine.getPreparedStatement(anyString()))
				.thenAnswer(invocation -> db.connection.prepareStatement(invocation.getArgument(0, String.class)));
		db.execute("CREATE TABLE AGENT_RUN (RUN_ID VARCHAR, PARENT_RUN_ID VARCHAR, ROOM_ID VARCHAR, "
				+ "WORKSPACE_ID VARCHAR, MODEL_ID VARCHAR, HARNESS_TYPE VARCHAR, JOB_ID VARCHAR, STATUS VARCHAR, "
				+ "INPUT CLOB, REQUEST_JSON CLOB, INPUT_MESSAGE_ID VARCHAR, FINAL_OUTPUT CLOB, "
				+ "FINAL_OUTPUT_MESSAGE_ID VARCHAR, ERROR_MESSAGE CLOB, PROGRESS_JSON CLOB, DATE_CREATED TIMESTAMP, "
				+ "STARTED_AT TIMESTAMP, COMPLETED_AT TIMESTAMP, USER_ID VARCHAR, USER_TYPE VARCHAR, "
				+ "QUEUE_STATE VARCHAR)",
				"CREATE TABLE ROOM (ROOM_ID VARCHAR, USER_ID VARCHAR, ROOM_NAME VARCHAR, IS_ACTIVE BOOLEAN)");
		alice = signedInAs("alice");
		// The run that works in the room
		AgentRunStore.insertSubmitted("working", request("Summarize the report", "agent-a", null), "alice",
				"MICROSOFT");
		AgentRunStore.markRunningIfSubmitted("working", "working");
		createdAt("working", "10:00");
	}

	@AfterEach
	void close() throws Exception {
		// A failed test can leave the flag set on the shared test thread
		Thread.interrupted();
		db.close();
	}

	private static Insight signedInAs(String userId) {
		AccessToken login = new AccessToken();
		login.setId(userId);
		login.setProvider(AuthProvider.MICROSOFT);
		User user = mock(User.class);
		when(user.getPrimaryLoginToken()).thenReturn(login);
		when(user.getPrimaryLogin()).thenReturn(AuthProvider.MICROSOFT);
		when(user.getAccessToken(AuthProvider.MICROSOFT)).thenReturn(login);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		return insight;
	}

	private static AgentRunRequest request(String input, String agentId, String delivery) {
		AgentRunRequest request = new AgentRunRequest("r1", input, "model-1", "semoss", agentId, 5, 1, null, null,
				null);
		return delivery == null ? request : request.withDelivery(delivery);
	}

	/** Sends a message to the room while the run works. */
	private void send(String runId, String delivery, String input, String time) throws Exception {
		AgentRunStore.insertSubmitted(runId, request(input, "agent-a", delivery), "alice", "MICROSOFT");
		createdAt(runId, time);
	}

	private void createdAt(String runId, String time) throws Exception {
		db.execute("UPDATE AGENT_RUN SET DATE_CREATED = TIMESTAMP '2026-10-01 " + time + ":00' WHERE RUN_ID = '"
				+ runId + "'");
	}

	private Object column(String column, String runId) throws Exception {
		return db.value("SELECT " + column + " FROM AGENT_RUN WHERE RUN_ID = '" + runId + "'");
	}

	/** The working run looks for messages before it asks the model again. */
	private AgentRunSteering look() {
		return AgentRunSteering.look("working", "r1", alice, (messages, left) -> {
			read.addAll(messages);
			leftWaiting.add(left);
		});
	}

	private List<String> waitingIds() {
		return AgentRunStore.getWaitingRuns("r1", ALICE).stream().map(AgentRunStore.WaitingRun::runId).toList();
	}

	@Test
	void aRunWithNothingWaitingFindsNothing() {
		assertNull(look());
	}

	@Test
	void theWorkingRunReadsEachWaitingSteerOnceOldestFirst() throws Exception {
		send("after-1", "after", "Then draft the email", "10:01");
		send("steer-1", "steer", "Use the 2026 numbers", "10:02");
		send("steer-2", "steer", "And keep it short", "10:03");

		AgentRunSteering waiting = look();
		assertEquals(3, waiting.count());
		assertTrue(waiting.hasSteer());
		// the steers, oldest first; the message sent to run after is passed over
		List<Room.MessageAfterTools> taken = waiting.take();
		assertEquals(List.of("Use the 2026 numbers", "And keep it short"),
				taken.stream().map(Room.MessageAfterTools::text).toList());
		assertEquals("steer-1", taken.get(0).shown().get("runId"));
		assertEquals("Use the 2026 numbers", taken.get(0).shown().get("text"));
		assertNotNull(taken.get(0).shown().get("dateCreated"));
		assertNotNull(taken.get(0).shown().get("readAt"));
		assertEquals(1, waiting.count());
		// while they are taken nothing else has them: not a second look, such as one
		// from another server, and not the queue
		assertEquals(List.of(), look().take());
		assertEquals(false, AgentRunStore.markRunningIfSubmitted("steer-1", "steer-1"));

		waiting.saved("results-1");
		assertEquals("COMPLETED", column("STATUS", "steer-1"));
		assertEquals("READ", column("QUEUE_STATE", "steer-1"));
		assertEquals("results-1", column("INPUT_MESSAGE_ID", "steer-2"));
		assertEquals(List.of("steer-1", "steer-2"), read.stream().map(entry -> entry.get("runId")).toList());
		assertEquals("results-1", read.get(0).get("messageId"));
		assertEquals(List.of(1), leftWaiting);

		// read once: the next look has no steer, and the other message still waits
		AgentRunSteering again = look();
		assertEquals(1, again.count());
		assertFalse(again.hasSteer());
		assertEquals(List.of(), again.take());
		assertEquals(List.of("after-1"), waitingIds());
		assertEquals(2, read.size());
	}

	@Test
	void aSteerThatWasNotSavedStartsAsTheNextRun() throws Exception {
		send("steer-1", "steer", "Use the 2026 numbers", "10:02");

		AgentRunSteering waiting = look();
		assertEquals(1, waiting.take().size());
		waiting.notSaved();

		assertEquals(1, waiting.count());
		assertEquals(List.of(), read);
		assertNull(column("QUEUE_STATE", "steer-1"));
		assertEquals(true, AgentRunStore.isOldestSubmittedRunForRoom("steer-1", "r1"));
		assertEquals(true, AgentRunStore.markRunningIfSubmitted("steer-1", "steer-1"));
	}

	@Test
	void aRunBeingStoppedReadsNothingAndLetsGoOfWhatItTook() throws Exception {
		send("steer-1", "steer", "Use the 2026 numbers", "10:02");
		send("steer-2", "steer", "And keep it short", "10:03");

		// stopped before it looks, and before it takes
		AgentRunSteering waiting = look();
		Thread.currentThread().interrupt();
		assertNull(look());
		assertEquals(List.of(), waiting.take());
		assertTrue(Thread.interrupted());
		assertNull(column("QUEUE_STATE", "steer-1"));

		// stopped while it saves: the claim is given back with the flag cleared for
		// the update, and the flag is set again after
		assertEquals(2, waiting.take().size());
		Thread.currentThread().interrupt();
		waiting.notSaved();
		assertTrue(Thread.interrupted());
		assertNull(column("QUEUE_STATE", "steer-1"));
		assertNull(column("QUEUE_STATE", "steer-2"));
		assertEquals(List.of("steer-1", "steer-2"), waitingIds());
	}

	@Test
	void onlyASteerForTheSameAgentWithoutFilesIsRead() throws Exception {
		AgentRunStore.insertSubmitted("other-agent", request("Ask the other agent", "agent-b", "steer"), "alice",
				"MICROSOFT");
		AgentRunStore.insertSubmitted("with-file", new AgentRunRequest("r1", "Look at this", "model-1", "semoss",
				"agent-a", 5, 1, null, null, List.of("chart.png"), null, null).withDelivery("steer"), "alice",
				"MICROSOFT");
		AgentRunStore.insertSubmitted("no-delivery", request("From an older screen", "agent-a", null), "alice",
				"MICROSOFT");
		AgentRunStore.insertSubmitted("bobs", request("Not hers", "agent-a", "steer"), "bob", "MICROSOFT");

		AgentRunSteering waiting = look();
		assertEquals(3, waiting.count());
		assertFalse(waiting.hasSteer());
		assertEquals(List.of(), waiting.take());
		assertEquals(Set.of("other-agent", "with-file", "no-delivery"), new HashSet<>(waitingIds()));
		assertNull(column("QUEUE_STATE", "bobs"));
	}

	@Test
	void theQueueListsWhatThePersonSentAndRemovesAMessageOnce() throws Exception {
		send("after-1", "after", "Then draft the email", "10:01");
		send("steer-1", "steer", "Use the 2026 numbers", "10:02");
		AgentRunStore.insertSubmitted("no-delivery", request("From an older screen", "agent-a", null), "alice",
				"MICROSOFT");

		Map<String, Object> queue = AgentRunService.get().getQueue("r1", alice);
		Map<?, ?> activeRun = (Map<?, ?>) queue.get("activeRun");
		assertEquals("working", activeRun.get("runId"));
		assertEquals("RUNNING", activeRun.get("status"));
		assertEquals(true, activeRun.get("steerable"));
		List<?> waiting = (List<?>) queue.get("waiting");
		assertEquals(List.of("after-1", "steer-1"), waiting.stream().map(m -> ((Map<?, ?>) m).get("runId")).toList());
		Map<?, ?> first = (Map<?, ?>) waiting.get(0);
		assertEquals("after", first.get("delivery"));
		assertEquals("Then draft the email", first.get("input"));
		assertEquals(false, first.get("hasAttachments"));
		assertEquals("WAITING", first.get("state"));

		// someone else has nothing in a room of the same id, and no message of hers
		Insight bob = signedInAs("bob");
		assertNull(AgentRunService.get().getQueue("r1", bob).get("activeRun"));
		assertEquals(List.of(), AgentRunService.get().getQueue("r1", bob).get("waiting"));
		assertThrows(IllegalArgumentException.class, () -> AgentRunService.get().removeQueued("steer-1", bob));

		// removed once; the second call says what became of it
		assertEquals(true, AgentRunService.get().removeQueued("after-1", alice).get("removed"));
		Map<String, Object> again = AgentRunService.get().removeQueued("after-1", alice);
		assertEquals(false, again.get("removed"));
		assertEquals("REMOVED", again.get("queueState"));

		// a message the working run already read stays read
		AgentRunSteering steering = look();
		steering.take();
		steering.saved("results-1");
		Map<String, Object> tooLate = AgentRunService.get().removeQueued("steer-1", alice);
		assertEquals(false, tooLate.get("removed"));
		assertEquals("READ", tooLate.get("queueState"));
		assertEquals("COMPLETED", tooLate.get("status"));

		// only a waiting message is removed: not a working run, not one sent the old way
		assertEquals(false, AgentRunService.get().removeQueued("working", alice).get("removed"));
		assertEquals(false, AgentRunService.get().removeQueued("no-delivery", alice).get("removed"));
		assertEquals("RUNNING", column("STATUS", "working"));
		assertEquals(List.of(), AgentRunService.get().getQueue("r1", alice).get("waiting"));
	}

	@Test
	void aMessageThatDidNotStartSaysSoAndARunThatTakesNoneSaysSo() throws Exception {
		send("steer-1", "steer", "Use the 2026 numbers", "10:02");

		// a harness that reads nothing between its steps, and a run whose progress
		// says it takes none
		db.execute("UPDATE AGENT_RUN SET HARNESS_TYPE = 'claude_code' WHERE RUN_ID = 'working'");
		assertEquals(false,
				((Map<?, ?>) AgentRunService.get().getQueue("r1", alice).get("activeRun")).get("steerable"));
		db.execute("UPDATE AGENT_RUN SET HARNESS_TYPE = 'semoss', PROGRESS_JSON = '{\"steerable\":false}' "
				+ "WHERE RUN_ID = 'working'");
		assertEquals(false,
				((Map<?, ?>) AgentRunService.get().getQueue("r1", alice).get("activeRun")).get("steerable"));

		// the run ended long ago and the message is still first in line: the server
		// that took it in restarted
		db.execute("UPDATE AGENT_RUN SET STATUS = 'COMPLETED', COMPLETED_AT = TIMESTAMP '2026-10-01 10:05:00' "
				+ "WHERE RUN_ID = 'working'");
		Map<String, Object> queue = AgentRunService.get().getQueue("r1", alice);
		assertNull(queue.get("activeRun"));
		assertEquals("STALLED", ((Map<?, ?>) ((List<?>) queue.get("waiting")).get(0)).get("state"));
		// the person can see it and remove it
		assertEquals(true, AgentRunService.get().removeQueued("steer-1", alice).get("removed"));

		// one sent a moment ago with nothing working is about to start
		AgentRunStore.insertSubmitted("fresh", request("And one more thing", "agent-a", "after"), "alice",
				"MICROSOFT");
		db.execute("UPDATE AGENT_RUN SET COMPLETED_AT = NULL WHERE RUN_ID = 'working'");
		queue = AgentRunService.get().getQueue("r1", alice);
		assertEquals("WAITING", ((Map<?, ?>) ((List<?>) queue.get("waiting")).get(0)).get("state"));
	}

	@Test
	void theContextOfAMessageThatNeverRunsHereIsLetGoOnceItsRowIsOver() throws Exception {
		send("steer-1", "steer", "Use the 2026 numbers", "10:02");
		AgentRunQueueLoop loop = new AgentRunQueueLoop();
		Set<String> before = new HashSet<>(InsightStore.getInstance().getAllInsights());
		loop.rememberInsight("steer-1", alice);
		assertEquals(before.size() + 1, InsightStore.getInstance().getAllInsights().size());

		// still waiting, though the scan missed it: kept
		loop.releaseStaleHandles(Set.of("steer-1"), Set.of());
		assertEquals(before.size() + 1, InsightStore.getInstance().getAllInsights().size());

		// the working run read it: its row is over, and the context goes
		AgentRunSteering steering = look();
		steering.take();
		steering.saved("results-1");
		loop.releaseStaleHandles(Set.of("steer-1"), Set.of());
		assertEquals(before, new HashSet<>(InsightStore.getInstance().getAllInsights()));
	}

	@Test
	void theTwoCallsDescribeThemselves() {
		assertTrue(new GetQueuedAgentRunsReactor().getReactorDefinition().getDescription().contains("activeRun"));
		assertTrue(new RemoveQueuedAgentRunReactor().getReactorDefinition().getDescription().contains("removed"));
	}
}
