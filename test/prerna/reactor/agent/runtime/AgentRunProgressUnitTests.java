package prerna.reactor.agent.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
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
