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

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;

import prerna.collaboration.CollaborationUtils;
import prerna.reactor.agent.AgentRunContext;
import prerna.reactor.agent.run.AgentRunSteering;

/**
 * Before the harness asks the model again after tool results, it decides
 * whether this call reads what the person sent while the run worked, and tells
 * the run's progress whether the run takes messages and how many wait.
 */
class SemossAgentHarnessSteeringUnitTests {

	@Test
	void aRunReadsAWaitingSteerOnlyWhenItCanActOnIt() {
		AgentRunContext ctx = mock(AgentRunContext.class, RETURNS_DEEP_STUBS);
		when(ctx.getRunId()).thenReturn("working");
		when(ctx.getRoom().getId()).thenReturn("r1");
		when(ctx.getMaxTurns()).thenReturn(30);
		AgentLoopState state = mock(AgentLoopState.class);
		AgentRunProgress progress = mock(AgentRunProgress.class);
		when(state.progress()).thenReturn(progress);
		AgentRunSteering waiting = mock(AgentRunSteering.class);
		when(waiting.count()).thenReturn(2);
		var told = inOrder(progress);
		try (var steering = mockStatic(AgentRunSteering.class); var rooms = mockStatic(CollaborationUtils.class)) {
			// nothing waits: the call is the one a run always made
			assertNull(SemossAgentHarness.waitingMessages(ctx, state));
			told.verify(progress).queue(true, 0);

			// messages wait, all sent to run after this one
			steering.when(() -> AgentRunSteering.look(eq("working"), eq("r1"), any(), any())).thenReturn(waiting);
			assertNull(SemossAgentHarness.waitingMessages(ctx, state));
			told.verify(progress).queue(true, 2);

			// one of them was sent to steer
			when(waiting.hasSteer()).thenReturn(true);
			assertSame(waiting, SemossAgentHarness.waitingMessages(ctx, state));

			// no tool round left: the model can only answer, so the steer runs next
			when(state.getIterations()).thenReturn(30);
			assertNull(SemossAgentHarness.waitingMessages(ctx, state));
			told.verify(progress, org.mockito.Mockito.times(2)).queue(true, 2);
			when(state.getIterations()).thenReturn(3);

			// a PPTX workflow's steps are the harness's own
			when(state.pptxWorkflow()).thenReturn(mock(PptxWorkflow.class));
			assertNull(SemossAgentHarness.waitingMessages(ctx, state));
			told.verify(progress).queue(false, 2);
			when(state.pptxWorkflow()).thenReturn(null);

			// a routine's unattended run takes no messages
			rooms.when(() -> CollaborationUtils.isUnattendedRoom(any())).thenReturn(true);
			assertNull(SemossAgentHarness.waitingMessages(ctx, state));
			told.verify(progress).queue(false, 2);
		}
	}
}
