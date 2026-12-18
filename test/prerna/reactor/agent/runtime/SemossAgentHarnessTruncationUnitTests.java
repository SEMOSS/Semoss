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
package prerna.reactor.agent.runtime;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.engine.impl.model.message.ResponseMessage;
import prerna.engine.impl.model.responses.AskModelEngineResponse;
import prerna.reactor.agent.AgentRunContext;

class SemossAgentHarnessTruncationUnitTests {

	private static ResponseMessage truncatedResponse(boolean outputTruncated, boolean usageCapped) {
		Map<String, Object> raw = new HashMap<>();
		raw.put(AskModelEngineResponse.RESPONSE, "Writing it now.");
		raw.put(AskModelEngineResponse.MESSAGE_TYPE, AskModelEngineResponse.CHAT);
		raw.put(AskModelEngineResponse.NUMBER_OF_TOKENS_IN_PROMPT, 1000);
		raw.put(AskModelEngineResponse.NUMBER_OF_TOKENS_IN_RESPONSE, 16400);
		if (outputTruncated) {
			raw.put(AskModelEngineResponse.OUTPUT_TRUNCATED_KEY, true);
		}
		if (usageCapped) {
			raw.put(AskModelEngineResponse.USAGE_CAPPED_KEY, true);
		}
		AskModelEngineResponse<?> askResp = AskModelEngineResponse.fromMap(raw);
		return ResponseMessage.Builder.fromAskModelEngineResponse(askResp).build();
	}

	@Test
	void fromMapAndResponseMessagePreserveOutputTruncatedFlag() {
		ResponseMessage msg = truncatedResponse(true, false);
		assertTrue(msg.isOutputTruncated());
		assertFalse(msg.isUsageCapped());
		assertTrue(Boolean.TRUE.equals(msg.getOrnament("outputTruncated")));
	}

	@Test
	void shouldContinueTruncatedResponseRespectsFlagsAndBudgets() {
		AgentRunContext ctx = mock(AgentRunContext.class);
		when(ctx.getMaxTurns()).thenReturn(10);

		AgentLoopState state = new AgentLoopState();
		assertTrue(SemossAgentHarness.shouldContinueTruncatedResponse(truncatedResponse(true, false), state, ctx));
		assertFalse(SemossAgentHarness.shouldContinueTruncatedResponse(truncatedResponse(false, false), state, ctx));
		assertFalse(SemossAgentHarness.shouldContinueTruncatedResponse(truncatedResponse(true, true), state, ctx));

		// Exhaust continuation cap
		for (int i = 0; i < SemossAgentHarness.MAX_OUTPUT_TRUNCATION_CONTINUATIONS; i++) {
			state.incrementTruncationContinuations();
		}
		assertFalse(SemossAgentHarness.shouldContinueTruncatedResponse(truncatedResponse(true, false), state, ctx));

		// Exhaust turn cap
		AgentLoopState maxTurnState = new AgentLoopState();
		when(ctx.getMaxTurns()).thenReturn(0);
		assertFalse(SemossAgentHarness.shouldContinueTruncatedResponse(truncatedResponse(true, false), maxTurnState, ctx));
	}
}
