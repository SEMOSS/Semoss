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
package prerna.reactor.agent.a2a;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;

import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.model.message.AbstractMessage;
import prerna.engine.impl.model.message.ResponseMessage;
import prerna.reactor.agent.AgentHarnessRegistry;

class ExternalAgentsUnitTests {

	private static final String AGENT = A2AConversation.agentKey("agent-1", "https://a.example.com");

	@Test
	void theAgentDecidesTheHarness() {
		try (MockedStatic<SecurityProjectUtils> projects = Mockito.mockStatic(SecurityProjectUtils.class)) {
			projects.when(() -> SecurityProjectUtils.isExternalAgent("outside")).thenReturn(true);

			assertEquals("a2a", ExternalAgents.harnessFor("outside", "semoss"));
			assertEquals("a2a", ExternalAgents.harnessFor("outside", null));
			assertEquals("semoss", ExternalAgents.harnessFor("inside", "semoss"));
			assertNull(ExternalAgents.harnessFor(null, null));
			assertThrows(IllegalArgumentException.class, () -> ExternalAgents.harnessFor("inside", "a2a"));
			assertThrows(IllegalArgumentException.class, () -> ExternalAgents.harnessFor(null, "A2A"));
		}
	}

	@Test
	void theHarnessNeedsNoModel() {
		assertFalse(AgentHarnessRegistry.get("a2a").usesModel());
		assertTrue(AgentHarnessRegistry.getOrDefault(null).usesModel());
	}

	@Test
	void aTaskThatWaitsIsContinued() {
		A2AConversation next = A2AConversation.latest(
				List.of(message(AGENT, "TASK_STATE_COMPLETED"), message(AGENT, "TASK_STATE_INPUT_REQUIRED")), AGENT);

		assertEquals("c", next.contextId());
		assertEquals("t", next.taskId());
		assertTrue(next.withoutTask().contextId() != null && next.withoutTask().taskId() == null);
	}

	@Test
	void aTaskThatEndedIsNotContinuedButTheConversationIs() {
		A2AConversation next = A2AConversation.latest(
				List.of(message(AGENT, "TASK_STATE_INPUT_REQUIRED"), message(AGENT, "TASK_STATE_COMPLETED")), AGENT);

		assertEquals("c", next.contextId());
		assertNull(next.taskId());
	}

	@Test
	void anotherAgentsConversationIsNotUsed() {
		String moved = A2AConversation.agentKey("agent-1", "https://b.example.com");

		assertTrue(A2AConversation.latest(List.of(message(AGENT, "TASK_STATE_INPUT_REQUIRED")), moved).isNew());
	}

	private static AbstractMessage message(String agentKey, String state) {
		A2AReply reply = new A2AReply();
		reply.accept(new JSONObject(Map.of("task",
				Map.of("id", "t", "contextId", "c", "status", Map.of("state", state)))));
		ResponseMessage message = ResponseMessage.builder().withText("x").build();
		message.setOrnament(A2AConversation.ORNAMENT, A2AConversation.ornament(agentKey, reply));
		return message;
	}
}
