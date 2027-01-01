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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Timestamp;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.javatuples.Pair;
import org.junit.jupiter.api.Test;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.om.Insight;
import prerna.util.JdbcTestDatabase;
import prerna.util.Utility;

/**
 * A run records its owner as an id and a login type, and the worker and the
 * owner's own reads match them together. Every read of another user's runs
 * takes the admin pass.
 */
class AgentRunStoreUnitTests {

	JdbcTestDatabase db;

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
				"CREATE TABLE ROOM (ROOM_ID VARCHAR, USER_ID VARCHAR, ROOM_NAME VARCHAR, IS_ACTIVE BOOLEAN, "
						+ "OPTIONS CLOB)");
	}

	@AfterEach
	void close() throws Exception {
		db.close();
	}

	private static final Set<AgentRunStatus> ANY_STATUS = EnumSet.noneOf(AgentRunStatus.class);

	private static Insight signedInAs(String userId, AuthProvider provider) {
		AccessToken login = new AccessToken();
		login.setId(userId);
		login.setProvider(provider);
		User user = mock(User.class);
		when(user.getPrimaryLoginToken()).thenReturn(login);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		return insight;
	}

	private static AgentRunRequest request(String roomId) {
		return new AgentRunRequest(roomId, "Summarize the report", "model-1", "semoss", "agent-a", 5, 1, null, null,
				null);
	}

	@Test
	void aSubmittedRunStoresItsOwnersLoginTypeForTheWorker() throws Exception {
		AgentRunStore.insertSubmitted("run1", request("r1"), "alice", "MICROSOFT");

		assertEquals("alice", db.value("SELECT USER_ID FROM AGENT_RUN WHERE RUN_ID = 'run1'"));
		assertEquals("MICROSOFT", db.value("SELECT USER_TYPE FROM AGENT_RUN WHERE RUN_ID = 'run1'"));
		List<AgentRunRecord> submitted = AgentRunStore.getSubmittedRuns(0, null);
		assertEquals(List.of("run1"), submitted.stream().map(run -> run.runId()).toList());
		assertEquals("alice", submitted.get(0).userId());
		assertEquals("MICROSOFT", submitted.get(0).userType());
	}

	@Test
	void aTaskForAPersonStoresItsOwnersLoginType() throws Exception {
		AgentRunStore.insertInputRequired("run2", request(null), "bob", "NATIVE");

		assertEquals("INPUT_REQUIRED", db.value("SELECT STATUS FROM AGENT_RUN WHERE RUN_ID = 'run2'"));
		assertEquals("bob", db.value("SELECT USER_ID FROM AGENT_RUN WHERE RUN_ID = 'run2'"));
		assertEquals("NATIVE", db.value("SELECT USER_TYPE FROM AGENT_RUN WHERE RUN_ID = 'run2'"));
	}

	@Test
	void theCallersOwnRoomsAndRunsAreReadByTheirLogin() throws Exception {
		AgentRunStore.insertSubmitted("alice-ms", request("r1"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("alice-native", request("r1"), "alice", "NATIVE");
		AgentRunStore.insertSubmitted("bob-run", request("r1"), "bob", "MICROSOFT");
		Insight alice = signedInAs("alice", AuthProvider.MICROSOFT);

		assertEquals(List.of("alice-ms"),
				AgentRunStore.getRunsForRoomByLogin(alice, "r1").stream().map(run -> run.get("runId")).toList());
		List<Map<String, Object>> rooms = AgentRunStore.getRoomsForAgent(alice, "agent-a", null, ANY_STATUS, 25, 0);
		assertEquals(List.of("r1"), rooms.stream().map(room -> room.get("roomId")).toList());
		assertEquals(1L, rooms.get(0).get("runCount"));
		assertEquals(1L, AgentRunStore.countRoomsForAgent(alice, "agent-a", null, ANY_STATUS));
	}

	@Test
	void aRoomsFolderIsInUseWhileASubagentThatSharesItHasNotFinished() throws Exception {
		db.execute("INSERT INTO ROOM (ROOM_ID, USER_ID, OPTIONS) VALUES "
				+ "('shares-r1', 'alice', '{\"working_dir_source_room_id\":\"r1\"}'), "
				+ "('own-folder', 'alice', '{\"subagent_parent_room_id\":\"r1\"}'), ('no-options', 'alice', NULL)");
		Insight alice = signedInAs("alice", AuthProvider.MICROSOFT);
		AgentRunStore.insertSubmitted("parent", request("r1"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("isolated", request("own-folder"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("other", request("no-options"), "alice", "MICROSOFT");
		assertEquals(false, AgentRunStore.isSubagentUsingFolderOf("r1", alice));

		AgentRunStore.insertSubmitted("sharing", request("shares-r1"), "alice", "MICROSOFT");
		assertEquals(true, AgentRunStore.isSubagentUsingFolderOf("r1", alice));
		assertEquals(false, AgentRunStore.isSubagentUsingFolderOf("r2", alice));

		AgentRunStore.markRunning("sharing", "sharing");
		assertEquals(true, AgentRunStore.isSubagentUsingFolderOf("r1", alice));
		AgentRunStore.markCompleted("sharing", "sharing", "Done");
		assertEquals(false, AgentRunStore.isSubagentUsingFolderOf("r1", alice));
	}

	@Test
	void aSignedOutCallerReadsNoRoomsOrRuns() {
		Insight signedOut = mock(Insight.class);

		assertThrows(SecurityException.class, () -> AgentRunStore.getRunsForRoomByLogin(signedOut, "r1"));
		assertThrows(SecurityException.class,
				() -> AgentRunStore.getRoomsForAgent(signedOut, "agent-a", null, ANY_STATUS, 25, 0));
		assertThrows(SecurityException.class,
				() -> AgentRunStore.countRoomsForAgent(signedOut, "agent-a", null, ANY_STATUS));
	}

	@Test
	void everyReadOfAnotherUsersRunsTakesTheAdminPass() throws Exception {
		AgentRunStore.insertSubmitted("alice-ms", request("r1"), "alice", "MICROSOFT");
		AgentRunStore.RoomFilter everyRoom = new AgentRunStore.RoomFilter(null, null, null, null, ANY_STATUS);

		assertThrows(SecurityException.class, () -> AgentRunStore.getRunMapForAdmin(null, "alice-ms"));
		assertThrows(SecurityException.class, () -> AgentRunStore.getSubagentRunsForAdmin(null, "alice-ms"));
		assertThrows(SecurityException.class, () -> AgentRunStore.getRunsForRoomForAdmin(null, "r1", "alice", null));
		assertThrows(SecurityException.class, () -> AgentRunStore.getRoomsForAdmin(null, everyRoom, 25, 0));
		assertThrows(SecurityException.class, () -> AgentRunStore.countRoomsForAdmin(null, everyRoom));
		assertThrows(SecurityException.class, () -> AgentRunStore.getRoomAgentsForAdmin(null, null, List.of(), 25));
		assertThrows(SecurityException.class, () -> AgentRunStore.getRoomUsersForAdmin(null, null, List.of(), 25));
		assertThrows(SecurityException.class, () -> AgentRunService.get().getRunForAdmin(null, "alice-ms", false));
	}

	@Test
	void aCancelledRunStaysCancelledWhateverItsThreadReports() throws Exception {
		AgentRunStore.insertSubmitted("run1", request("r1"), "alice", "MICROSOFT");
		AgentRunStore.markCancelledIfNotTerminal("run1", "run1", "Agent run cancelled: an admin closed the room");

		assertEquals(false, AgentRunStore.markCompleted("run1", "run1", "Here is the summary."));
		assertEquals(false, AgentRunStore.markIncomplete("run1", "run1", "Partial", "Out of turns"));
		assertEquals(false, AgentRunStore.markFailed("run1", "run1", "Model call failed"));

		assertEquals("CANCELLED", db.value("SELECT STATUS FROM AGENT_RUN WHERE RUN_ID = 'run1'"));
		assertEquals("Agent run cancelled: an admin closed the room", AgentRunStore.getErrorMessage("run1"));
	}

	@Test
	void aRunningRunTakesItsOutcome() throws Exception {
		AgentRunStore.insertSubmitted("run1", request("r1"), "alice", "MICROSOFT");

		assertEquals(true, AgentRunStore.markCompleted("run1", "run1", "Here is the summary."));
		assertEquals("COMPLETED", db.value("SELECT STATUS FROM AGENT_RUN WHERE RUN_ID = 'run1'"));
		assertEquals(null, AgentRunStore.getErrorMessage("missing"));
	}

	@Test
	void aCancelledRunKeepsTheFinalTextItsThreadStillReached() throws Exception {
		AgentRunStore.insertSubmitted("run1", request("r1"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("run2", request("r1"), "alice", "MICROSOFT");
		AgentRunStore.markCancelledIfNotTerminal("run1", "run1", "Agent run cancelled: an admin closed the room");

		AgentRunStore.recordFinalOutputAfterCancel("run1", "Here is the summary.");
		AgentRunStore.recordFinalOutputAfterCancel("run2", "Not cancelled");

		assertEquals("CANCELLED", db.value("SELECT STATUS FROM AGENT_RUN WHERE RUN_ID = 'run1'"));
		assertEquals("Agent run cancelled: an admin closed the room", AgentRunStore.getErrorMessage("run1"));
		assertEquals("Here is the summary.", db.value("SELECT FINAL_OUTPUT FROM AGENT_RUN WHERE RUN_ID = 'run1'"));
		assertEquals(null, db.value("SELECT FINAL_OUTPUT FROM AGENT_RUN WHERE RUN_ID = 'run2'"));
	}

	private static final Pair<String, String> ALICE = Pair.with("alice", "MICROSOFT");

	/** A message sent while a run works in the room. */
	private static AgentRunRequest message(String roomId, String delivery) {
		return request(roomId).withDelivery(delivery);
	}

	/** The time before which a claim counts as cut off. */
	private static Timestamp aMinuteAgo() {
		return Timestamp.valueOf(Utility.getCurrentSqlTimestampUTC().toLocalDateTime().minusSeconds(60));
	}

	private Object column(String column, String runId) throws Exception {
		return db.value("SELECT " + column + " FROM AGENT_RUN WHERE RUN_ID = '" + runId + "'");
	}

	private void createdAt(String runId, String time) throws Exception {
		db.execute("UPDATE AGENT_RUN SET DATE_CREATED = TIMESTAMP '2026-10-01 " + time + ":00' WHERE RUN_ID = '"
				+ runId + "'");
	}

	@Test
	void aWaitingMessageIsReadStartedOrRemovedByExactlyOneOfThem() throws Exception {
		AgentRunStore.insertSubmitted("read", message("r1", "steer"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("started", message("r1", "steer"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("removed", message("r1", "after"), "alice", "MICROSOFT");

		// the working run claims it: the queue, a stop and its sender all lose
		assertEquals(true, AgentRunStore.claimWaitingRun("read"));
		assertEquals(false, AgentRunStore.claimWaitingRun("read"));
		assertEquals(false, AgentRunStore.markRunningIfSubmitted("read", "read"));
		assertEquals(false, AgentRunStore.removeWaitingRun("read", aMinuteAgo()));
		assertEquals(false, AgentRunStore.markCancelledIfNotTerminal("read", "read", "Agent run cancelled"));
		assertEquals(true, AgentRunStore.markWaitingRunRead("read", "message-1"));
		assertEquals(false, AgentRunStore.markWaitingRunRead("read", "message-2"));
		assertEquals("COMPLETED", column("STATUS", "read"));
		assertEquals("READ", AgentRunStore.getQueueState("read"));
		assertEquals("message-1", column("INPUT_MESSAGE_ID", "read"));
		assertEquals(true, AgentRunStore.hasEnded("read"));

		// the queue starts it: no run reads it and its sender cannot remove it
		assertEquals(true, AgentRunStore.markRunningIfSubmitted("started", "started"));
		assertEquals(false, AgentRunStore.claimWaitingRun("started"));
		assertEquals(false, AgentRunStore.removeWaitingRun("started", aMinuteAgo()));
		assertEquals("RUNNING", column("STATUS", "started"));
		assertNull(AgentRunStore.getQueueState("started"));
		assertEquals(false, AgentRunStore.hasEnded("started"));

		// its sender removes it: no run reads it and the queue never starts it
		assertEquals(true, AgentRunStore.removeWaitingRun("removed", aMinuteAgo()));
		assertEquals(false, AgentRunStore.removeWaitingRun("removed", aMinuteAgo()));
		assertEquals(false, AgentRunStore.claimWaitingRun("removed"));
		assertEquals(false, AgentRunStore.markRunningIfSubmitted("removed", "removed"));
		assertEquals("CANCELLED", column("STATUS", "removed"));
		assertEquals("REMOVED", AgentRunStore.getQueueState("removed"));
		assertEquals(false, AgentRunStore.hasEnded("missing"));
	}

	@Test
	void aClaimThatIsNotSavedGoesBackInLineAndOneCutOffCanBeRemoved() throws Exception {
		AgentRunStore.insertSubmitted("back", message("r1", "steer"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("cut-off", message("r1", "steer"), "alice", "MICROSOFT");

		// the save failed: the message waits again, and starts as a run of its own
		assertEquals(true, AgentRunStore.claimWaitingRun("back"));
		assertEquals(true, AgentRunStore.releaseWaitingRun("back"));
		assertEquals(false, AgentRunStore.releaseWaitingRun("back"));
		assertNull(column("STARTED_AT", "back"));
		assertEquals(true, AgentRunStore.markRunningIfSubmitted("back", "back"));

		// the run that claimed it died: after a minute its sender can remove it
		assertEquals(true, AgentRunStore.claimWaitingRun("cut-off"));
		assertEquals(false, AgentRunStore.removeWaitingRun("cut-off", aMinuteAgo()));
		db.execute("UPDATE AGENT_RUN SET STARTED_AT = TIMESTAMP '2026-10-01 10:00:00' WHERE RUN_ID = 'cut-off'");
		assertEquals(true, AgentRunStore.removeWaitingRun("cut-off", aMinuteAgo()));
	}

	@Test
	void onlyTheOwnersRunsThatNeverStartedWaitAndAClaimedOneDoesNotHoldTheLine() throws Exception {
		AgentRunStore.insertSubmitted("working", request("r1"), "alice", "MICROSOFT");
		AgentRunStore.markRunningIfSubmitted("working", "working");
		AgentRunStore.insertSubmitted("first", message("r1", "after"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("second", message("r1", "steer"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("bobs", message("r1", "steer"), "bob", "MICROSOFT");
		AgentRunStore.insertSubmitted("other-room", message("r2", "steer"), "alice", "MICROSOFT");
		createdAt("working", "10:00");
		createdAt("first", "10:01");
		createdAt("second", "10:02");
		createdAt("bobs", "10:03");

		List<AgentRunStore.WaitingRun> waiting = AgentRunStore.getWaitingRuns("r1", ALICE);
		assertEquals(List.of("first", "second"), waiting.stream().map(AgentRunStore.WaitingRun::runId).toList());
		// how it is delivered survives the stored request
		assertEquals(List.of("after", "steer"), waiting.stream().map(run -> run.request().getDelivery()).toList());
		assertNull(waiting.get(0).claimedAt());
		assertEquals("working", AgentRunStore.getWorkingRunMap("r1", signedInAs("alice", AuthProvider.MICROSOFT))
				.get("runId"));
		assertNull(AgentRunStore.getWorkingRunMap("r1", signedInAs("carol", AuthProvider.MICROSOFT)));

		// the oldest unclaimed run is next; a claimed one is listed but holds nobody up
		assertEquals(true, AgentRunStore.isOldestSubmittedRunForRoom("first", "r1"));
		assertEquals(true, AgentRunStore.claimWaitingRun("first"));
		assertEquals(false, AgentRunStore.isOldestSubmittedRunForRoom("first", "r1"));
		assertEquals(true, AgentRunStore.isOldestSubmittedRunForRoom("second", "r1"));
		waiting = AgentRunStore.getWaitingRuns("r1", ALICE);
		assertEquals(List.of("first", "second"), waiting.stream().map(AgentRunStore.WaitingRun::runId).toList());
		assertEquals(true, waiting.get(0).claimedAt() != null);
	}

	@Test
	void aPausedRunHoldsWhatWasSentAfterIt() throws Exception {
		AgentRunStore.insertSubmitted("paused", request("r1"), "alice", "MICROSOFT");
		AgentRunStore.markRunningIfSubmitted("paused", "paused");
		AgentRunStore.markInputRequired("paused", "paused");
		AgentRunStore.insertSubmitted("later", message("r1", "steer"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("elsewhere", message("r2", "steer"), "alice", "MICROSOFT");
		createdAt("paused", "10:00");
		createdAt("later", "10:05");
		createdAt("elsewhere", "10:05");

		assertEquals(true, AgentRunStore.hasOlderPausedRun("later", "r1"));
		assertEquals(false, AgentRunStore.hasOlderPausedRun("elsewhere", "r2"));
		// a paused run that is not a waiting message is not one of them
		assertEquals(List.of("later"),
				AgentRunStore.getWaitingRuns("r1", ALICE).stream().map(AgentRunStore.WaitingRun::runId).toList());

		// answered: the run goes back in line, ahead of what was sent after it
		assertEquals(true, AgentRunStore.markResumed("paused", "paused"));
		assertEquals(false, AgentRunStore.hasOlderPausedRun("paused", "r1"));
		assertEquals(false, AgentRunStore.hasOlderPausedRun("later", "r1"));
		assertEquals(true, AgentRunStore.isOldestSubmittedRunForRoom("paused", "r1"));
		assertEquals(List.of("later"),
				AgentRunStore.getWaitingRuns("r1", ALICE).stream().map(AgentRunStore.WaitingRun::runId).toList());
		assertEquals("paused", AgentRunStore.getWorkingRunMap("r1", signedInAs("alice", AuthProvider.MICROSOFT))
				.get("runId"));
	}

	@Test
	void aMessageThatWasReadOrRemovedIsNotARunOfTheRoom() throws Exception {
		AgentRunStore.insertSubmitted("run1", request("r1"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("read", message("r1", "steer"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("removed", message("r1", "after"), "alice", "MICROSOFT");
		AgentRunStore.insertSubmitted("run2", request("r1"), "alice", "MICROSOFT");
		createdAt("run1", "10:00");
		createdAt("read", "10:01");
		createdAt("removed", "10:02");
		createdAt("run2", "10:03");
		AgentRunStore.claimWaitingRun("read");
		AgentRunStore.markWaitingRunRead("read", "message-1");
		AgentRunStore.removeWaitingRun("removed", aMinuteAgo());
		Insight alice = signedInAs("alice", AuthProvider.MICROSOFT);

		assertEquals(Set.of("run1", "run2"), Set.copyOf(
				AgentRunStore.getRunsForRoomByLogin(alice, "r1").stream().map(run -> run.get("runId")).toList()));
		assertEquals("run1", AgentRunStore.getPreviousRunId("r1", ALICE, "run2"));
		// read by id, the row still says what became of the message
		assertEquals("READ", AgentRunStore.getRunMap("read", alice).get("queueState"));
		assertEquals(false, AgentRunStore.getRunMap("run1", alice).containsKey("queueState"));
	}

	@Test
	void aChildRunJoinsTheRunThatStartedItOnlyUnderTheSameLogin() throws Exception {
		db.execute("INSERT INTO AGENT_RUN (RUN_ID, PARENT_RUN_ID, ROOM_ID, STATUS, USER_ID, USER_TYPE) VALUES "
				+ "('parent', NULL, 'parent-room', 'RUNNING', 'alice', 'MICROSOFT'), "
				+ "('child', 'parent', 'child-room', 'COMPLETED', 'alice', 'MICROSOFT'), "
				+ "('other-login-child', 'parent', 'other-room', 'COMPLETED', 'alice', 'NATIVE')");

		assertEquals(List.of("child"), AgentRunStore.getTerminalChildCompletions(null, "parent", null, null, 0).stream()
				.map(completion -> completion.get("childRunId")).toList());
		assertEquals("parent-room", AgentRunStore.getParentRoomId("child"));
		assertNull(AgentRunStore.getParentRoomId("other-login-child"));
	}

	@Test
	void aChildRunWithNoLoginTypeJoinsAParentWithNone() throws Exception {
		db.execute("INSERT INTO AGENT_RUN (RUN_ID, PARENT_RUN_ID, ROOM_ID, STATUS, USER_ID, USER_TYPE) VALUES "
				+ "('parent', NULL, 'parent-room', 'RUNNING', 'alice', NULL), "
				+ "('child', 'parent', 'child-room', 'FAILED', 'alice', NULL)");

		assertEquals(List.of("child"), AgentRunStore.getTerminalChildCompletions(null, "parent", null, null, 0).stream()
				.map(completion -> completion.get("childRunId")).toList());
		assertEquals("parent-room", AgentRunStore.getParentRoomId("child"));
	}
}
