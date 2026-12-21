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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.reactor.agent.AgentRunContext;
import prerna.reactor.agent.run.AgentRunStore;

/**
 * A run's progress is saved with the thread's interrupt flag cleared, so a
 * stop's interrupt never reaches the database connection, and the flag is set
 * again after, so the run still sees the stop.
 */
class AgentRunProgressUnitTests {

	private String runId;
	private AgentRunContext ctx;

	@BeforeEach
	void setup() {
		// Each test has a run of its own, since the active records are shared
		runId = "run-" + UUID.randomUUID();
		ctx = mock(AgentRunContext.class, RETURNS_DEEP_STUBS);
		when(ctx.getRunId()).thenReturn(runId);
		when(ctx.getMaxTurns()).thenReturn(30);
	}

	@AfterEach
	void clearInterrupt() {
		// A failed test can leave the flag set on the shared test thread
		Thread.interrupted();
	}

	@Test
	void aSaveDuringAStopRunsWithTheFlagClearedAndSetsItAgain() {
		List<Boolean> interruptedDuringSave = new ArrayList<>();
		try (var store = mockStatic(AgentRunStore.class)) {
			store.when(() -> AgentRunStore.updateProgress(eq(runId), any()))
					.thenAnswer(call -> interruptedDuringSave.add(Thread.currentThread().isInterrupted()));
			AgentRunProgress progress = AgentRunProgress.start(ctx);
			progress.beginModel();
			// A stop interrupts the run's thread during its model call
			Thread.currentThread().interrupt();
			progress.endModel();
			// The run's cancel checks still see the stop
			assertTrue(Thread.interrupted());
			progress.close("cancelled");
		}
		// The start, the model call's start and end, and the close each saved, none
		// with the flag set
		assertEquals(List.of(false, false, false, false), interruptedDuringSave);
	}

	@Test
	void aRunSaysWhatWaitsInItsRoomOnlyWhenSomethingDoes() {
		List<Map<String, Object>> published = new ArrayList<>();
		Map<String, Object> read = Map.of("runId", "steer-1", "messageId", "results-1", "readAt",
				"2026-10-01 10:02:00");
		try (var store = mockStatic(AgentRunStore.class)) {
			store.when(() -> AgentRunStore.updateProgress(eq(runId), any()))
					.thenAnswer(call -> published.add(call.getArgument(1)));
			AgentRunProgress progress = AgentRunProgress.start(ctx);
			// nothing waits: nothing more is published, and no key is added to what a
			// run always published
			progress.queue(true, 0);
			assertEquals(1, published.size());
			Map<String, Object> usual = progress.snapshot();
			assertFalse(usual.containsKey("steerable") || usual.containsKey("waiting") || usual.containsKey("steers"));

			// two messages wait; looking again with the same two publishes nothing
			progress.queue(true, 2);
			progress.queue(true, 2);
			assertEquals(2, published.size());
			assertEquals(2, published.getLast().get("waiting"));

			// the run read one of them
			progress.steersRead(List.of(read), 1);
			assertEquals(1, published.getLast().get("waiting"));
			assertEquals(List.of(read), published.getLast().get("steers"));
			assertFalse(published.getLast().containsKey("steerable"));

			// a run that reads nothing as it works says so
			progress.queue(false, 1);
			assertEquals(false, published.getLast().get("steerable"));

			// a run that goes on after a pause keeps the messages it read listed
			Map<String, Object> saved = published.getLast();
			AgentRunProgress resumed = AgentRunProgress.start(ctx);
			resumed.restore(saved);
			assertEquals(List.of(read), resumed.snapshot().get("steers"));
			assertFalse(resumed.snapshot().containsKey("waiting"));
			resumed.close("completed");
		}
	}

	@Test
	void aFailedSaveDuringAStopStillSetsTheFlagAgain() {
		try (var store = mockStatic(AgentRunStore.class)) {
			store.when(() -> AgentRunStore.updateProgress(eq(runId), any()))
					.thenThrow(new IllegalStateException("Failed to persist progress for runId=" + runId));
			AgentRunProgress progress = AgentRunProgress.start(ctx);
			Thread.currentThread().interrupt();
			progress.endModel();
			// The failure is logged, and the run still sees the stop
			assertTrue(Thread.interrupted());
			progress.close("cancelled");
		}
	}
}
