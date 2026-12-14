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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.util.JdbcTestDatabase;

/**
 * An action belongs to the id and login type of the person who decides it. The
 * same id under another login type neither reads nor decides it.
 */
class AgentRunActionStoreUnitTests {

	private static final Pair<String, String> ALICE = Pair.with("alice", "MICROSOFT");
	// the same id under another login type is another person
	private static final Pair<String, String> ALICE_NATIVE = Pair.with("alice", "NATIVE");

	JdbcTestDatabase db;

	@BeforeEach
	void setup() throws Exception {
		db = new JdbcTestDatabase();
		when(db.engine.getPreparedStatement(anyString()))
				.thenAnswer(invocation -> db.connection.prepareStatement(invocation.getArgument(0, String.class)));
		db.execute("CREATE TABLE AGENT_RUN_ACTION (ACTION_ID VARCHAR, RUN_ID VARCHAR, ROOM_ID VARCHAR, "
				+ "PARENT_MESSAGE_ID VARCHAR, TOOL_CALL_ID VARCHAR, TOOL_NAME VARCHAR, TOOL_ARGS CLOB, "
				+ "EDITED_ARGS CLOB, TOOL_META CLOB, HAS_UI VARCHAR, UI_URL CLOB, STATUS VARCHAR, RESULT CLOB, "
				+ "TOOL_STATUS VARCHAR, DATE_CREATED TIMESTAMP, DECIDED_AT TIMESTAMP, USER_ID VARCHAR, "
				+ "USER_TYPE VARCHAR)");
		AgentRunActionStore.insertPendingActions("run1", "room1", ALICE, List.of(Map.<String, Object>of("actionId",
				"action1", "toolCallId", "call1", "toolName", "send_email", "toolArgs", "{\"to\":\"bob\"}")));
	}

	@AfterEach
	void close() throws Exception {
		db.close();
	}

	private String status() throws Exception {
		return (String) db.value("SELECT STATUS FROM AGENT_RUN_ACTION WHERE ACTION_ID = 'action1'");
	}

	@Test
	void anActionStoresTheLoginTypeOfWhoDecidesIt() throws Exception {
		assertEquals("alice", db.value("SELECT USER_ID FROM AGENT_RUN_ACTION WHERE ACTION_ID = 'action1'"));
		assertEquals("MICROSOFT", db.value("SELECT USER_TYPE FROM AGENT_RUN_ACTION WHERE ACTION_ID = 'action1'"));
	}

	@Test
	void theSameIdUnderAnotherLoginReadsNoAction() {
		assertEquals("action1", AgentRunActionStore.getActionById("action1", ALICE).get("actionId"));
		assertEquals(1, AgentRunActionStore.getActionsForRun("run1", ALICE).size());
		assertEquals(1, AgentRunActionStore.getAssignedActions(ALICE, "send_email", null, 10).size());

		assertNull(AgentRunActionStore.getActionById("action1", ALICE_NATIVE));
		assertNull(AgentRunActionStore.getPendingActionById("action1", ALICE_NATIVE));
		assertTrue(AgentRunActionStore.getActionsForRun("run1", ALICE_NATIVE).isEmpty());
		assertTrue(AgentRunActionStore.getAssignedActions(ALICE_NATIVE, "send_email", null, 10).isEmpty());
	}

	@Test
	void theSameIdUnderAnotherLoginDecidesNoAction() throws Exception {
		assertFalse(AgentRunActionStore.claimForExecution("action1", "run1", ALICE_NATIVE));
		assertFalse(AgentRunActionStore.markDecided("action1", "run1", ALICE_NATIVE, null, "Sent", "APPROVED", null));
		assertEquals("PENDING", status());

		assertTrue(AgentRunActionStore.claimForExecution("action1", "run1", ALICE));
		assertFalse(AgentRunActionStore.releaseExecutionClaim("action1", "run1", ALICE_NATIVE));
		assertEquals("EXECUTING", status());

		assertTrue(AgentRunActionStore.markDecided("action1", "run1", ALICE, null, "Sent", "APPROVED", null));
		assertEquals("APPROVED", status());
	}

	@Test
	void aCallerWithNoLoginTypeMatchesTheIdUnderAnyType() {
		assertEquals("action1", AgentRunActionStore.getActionById("action1", Pair.with("alice", null)).get("actionId"));
		assertNull(AgentRunActionStore.getActionById("action1", Pair.with("bob", null)));
	}
}
