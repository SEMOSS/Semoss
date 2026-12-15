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

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import org.apache.logging.log4j.CloseableThreadContext;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.om.Insight;
import prerna.reactor.agent.stream.AgentRunStreamService;
import prerna.usertracking.UserAuditTrailUtils;

/**
 * Decides which submitted agent runs start on this node, and when.
 *
 * <p>
 * One daemon thread polls for {@code SUBMITTED} rows, and each run it takes is
 * handed to {@link AgentRunExecutor} on its own virtual thread. Virtual threads
 * are what make this cheap: an agent run spends most of its life blocked on
 * model provider calls, so thousands can be in flight at once.
 *
 * <h3>What a run must pass to start</h3> {@link #tryExecute} applies four gates
 * in order, and a run that fails any of them stays {@code SUBMITTED} for a
 * later scan:
 * <ol>
 * <li>it is the oldest submitted run for its room, which is the per-room FIFO
 * order;</li>
 * <li>the room is free on this node, held by {@link AgentRunRegistry};</li>
 * <li>the cluster grants this node the room's turn, held by
 * {@link ClusterRoomTurnLock};</li>
 * <li>the {@code SUBMITTED} to {@code RUNNING} update succeeds, which is the
 * atomic step that settles who executes the run.</li>
 * </ol>
 *
 * <h3>Execution identity</h3> Runs reuse the submitting node's remembered
 * {@link InsightHandle}. A deterministic continuation may recreate the same
 * server-owned background Insight after restart; ordinary user submissions
 * remain node-affine because their live tokens are not persisted.
 */
final class AgentRunQueueLoop {

	/** The logger for this class. */
	private static final Logger logger = LogManager.getLogger(AgentRunQueueLoop.class);
	/** How many SUBMITTED runs a scan reads; 0 reads every one. */
	private static final int SCAN_LIMIT = 0;
	/** How long the loop waits for a signal after a pass that did no work. */
	private static final long IDLE_WAIT_MS = 1000L;
	/** The wait before the first retry of a failed child result delivery. */
	private static final long DELIVERY_RETRY_BASE_MS = 1000L;
	/** The longest wait between retries of a failed delivery. */
	private static final long DELIVERY_RETRY_MAX_MS = 60000L;

	/** Whether the loop's thread was started; only the first signal starts it. */
	private final AtomicBoolean started = new AtomicBoolean(false);
	/** What the idle loop waits on, and what signal() wakes. */
	private final Object monitor = new Object();
	/**
	 * The submitter's context for each run, by run id, which the run's thread
	 * executes with.
	 */
	private final Map<String, InsightHandle> insightsByRun = new ConcurrentHashMap<>();
	/**
	 * The owner's room for each Automation resume, by run id, until the run starts.
	 */
	private final Map<String, Room> automationResumeRoomsByRun = new ConcurrentHashMap<>();
	/**
	 * The ids of child runs whose result waits for delivery to the parent's room.
	 */
	private final Queue<String> childCompletions = new ConcurrentLinkedQueue<>();
	/** The ids queued or being delivered, so each child run is queued once. */
	private final Set<String> queuedChildCompletions = ConcurrentHashMap.newKeySet();
	// Failed deliveries wait here until their backoff expires.
	/** Each child run id's failed attempts and when the next one may start. */
	private final Map<String, DeliveryRetry> deliveryRetries = new ConcurrentHashMap<>();
	/** Whether the one recovery scan of undelivered child results has started. */
	private final AtomicBoolean recoveryScanStarted = new AtomicBoolean(false);
	/** Owns the room lock, the run threads, and the turn leases for this node. */
	private final AgentRunRegistry activeRuns = new AgentRunRegistry();

	/**
	 * Snapshots the submitting thread's context so the run can be executed later.
	 * Call this on the request thread, before {@link #signal}.
	 */
	void rememberInsight(String runId, Insight insight) {
		rememberInsight(runId, insight, false);
	}

	/**
	 * Snapshots the submitting thread's context as
	 * {@link #rememberInsight(String, Insight)} does. {@code ownsUser} is true for
	 * a continuation run, whose user the server built; the handle then gives that
	 * user's memory back when it is released.
	 */
	void rememberInsight(String runId, Insight insight, boolean ownsUser) {
		// Nothing to remember without a run and an insight
		if (runId == null || insight == null) {
			return;
		}
		// The insight is copied and registered on the calling thread, whose context the
		// snapshot reads; a later call for the same run replaces the handle
		insightsByRun.put(runId, InsightHandle.capture(runId, insight, ownsUser));
	}

	/**
	 * Captures the approving editor context and the durable owner's room for an
	 * Automation-authorized resume.
	 */
	void rememberAutomationResume(String runId, Insight insight, Room ownerRoom) {
		// Nothing to remember without the run, the editor's insight and the owner's
		// room
		if (runId == null || insight == null || ownerRoom == null) {
			return;
		}
		// The owner's room waits for the run's start; the editor's insight is
		// snapshotted as any submitter's is
		automationResumeRoomsByRun.put(runId, ownerRoom);
		rememberInsight(runId, insight);
	}

	/** Starts the loop if it is not running, and wakes it if it is idle. */
	void signal() {
		// Starts the loop's thread on the first call
		start();
		// Wakes the loop when it waits between passes
		synchronized (monitor) {
			monitor.notifyAll();
		}
	}

	/**
	 * Queue one idempotent platform-message append without starting a model run.
	 */
	void enqueueChildCompletion(String childRunId) {
		// A blank id queues nothing
		if (childRunId == null || childRunId.isBlank()) {
			return;
		}
		String normalized = childRunId.trim();
		// Queued once: an id already queued or being delivered is not added again
		if (queuedChildCompletions.add(normalized)) {
			childCompletions.offer(normalized);
		}
		// Wakes the loop, which delivers queued results before it scans runs
		signal();
	}

	/**
	 * Stops the run and frees its room. See
	 * {@link AgentRunRegistry#requestCancel(String)} for why the room is released
	 * without waiting for the run's thread to unwind.
	 *
	 * @return {@code true} when this node was executing the run
	 */
	boolean cancel(String runId) {
		return activeRuns.requestCancel(runId);
	}

	/**
	 * Starts the loop's daemon thread, agent-run-worker, on the first call only.
	 */
	private void start() {
		// Only the first call starts the thread
		if (!started.compareAndSet(false, true)) {
			return;
		}
		// A daemon thread, so it does not keep the process from exiting
		Thread workerThread = new Thread(this::loop, "agent-run-worker");
		workerThread.setDaemon(true);
		workerThread.start();
	}

	/**
	 * The loop's thread. Each pass delivers ready child results, then scans the
	 * SUBMITTED runs and tries to start each one this server holds a context for. A
	 * pass that does no work waits for a signal, or {@link #IDLE_WAIT_MS}.
	 */
	private void loop() {
		// The one recovery scan of child results not yet delivered, on its own thread
		startRecoveryScan();
		// Runs for the life of the server
		while (true) {
			boolean didWork = false;
			try {
				// Ready child results take their parent room's turn before the runs
				didWork = tryExecuteChildCompletions();
				// Snapshot before the scan so a handle remembered mid-scan is never swept.
				Set<String> rebuiltBeforeScan = rebuiltHandleRunIds();
				// Every user's SUBMITTED runs, oldest first; their requests carry no insight
				List<AgentRunRecord> records = AgentRunStore.getSubmittedRuns(SCAN_LIMIT, null);
				// The ids still SUBMITTED. A rebuilt context whose run is neither waiting nor
				// executing here is released
				Set<String> submittedRunIds = new HashSet<>();
				for (AgentRunRecord record : records) {
					submittedRunIds.add(record.runId());
				}
				releaseStaleRebuiltHandles(rebuiltBeforeScan, submittedRunIds);
				// Each waiting run, oldest first
				for (AgentRunRecord record : records) {
					// The context remembered on this server when the run was submitted or resumed
					// here
					InsightHandle insightHandle = insightsByRun.get(record.runId());
					// A continuation has no submitter's context: any server builds one from the
					// owner's stored user id and login type
					if (insightHandle == null && record.request().getContinuationChildRunId() != null) {
						try {
							Insight continuationInsight = AgentRunService
									.createBackgroundExecutionInsight(record.userId(), record.request());
							rememberInsight(record.runId(), continuationInsight, true);
							insightHandle = insightsByRun.get(record.runId());
						} catch (SecurityException e) {
							// The owner is missing, locked or invalid: the run fails before it starts, and
							// its stream ends
							String error = "Background agent authorization failed: " + e.getMessage();
							if (AgentRunStore.markFailedIfSubmitted(record.runId(), record.runId(), error)) {
								AgentRunStreamService.get().markTerminal(record.runId());
							}
							logger.warn("AgentRunQueueLoop: rejected continuation runId={}: {}", record.runId(),
									e.getMessage());
							didWork = true;
							continue;
						}
					}
					// No context here: only the server that holds the run's context starts it
					if (insightHandle == null) {
						continue;
					}
					// Starts the run when it passes every gate; one that does not stays SUBMITTED
					// for a later pass
					if (tryExecute(record, insightHandle)) {
						didWork = true;
					}
				}
			} catch (Exception e) {
				// A failed pass is logged and the loop goes on; runs not reached wait for the
				// next pass
				logger.warn("AgentRunQueueLoop: queue scan failed: {}", e.getMessage(), e);
			}
			// Nothing done this pass: wait for a signal, or the idle wait
			if (!didWork) {
				waitForSignal();
			}
		}
	}

	// Lost in-memory queue items are rebuilt once per JVM from recent durable child
	// rows.
	/**
	 * Starts, on a virtual thread, the one scan that queues each recent ended child
	 * run whose result is missing from its parent's room or whose follow-up run is
	 * missing.
	 */
	private void startRecoveryScan() {
		// Only the first call scans
		if (!recoveryScanStarted.compareAndSet(false, true)) {
			return;
		}
		Thread.ofVirtual().name("child-completion-recovery").start(() -> {
			try {
				// The recent ended child runs whose result or follow-up run is missing, each
				// put back on the delivery queue
				List<String> childRunIds = ChildRunCompletionService.findRecentUndeliveredChildIds();
				for (String childRunId : childRunIds) {
					enqueueChildCompletion(childRunId);
				}
				if (!childRunIds.isEmpty()) {
					logger.info("AgentRunQueueLoop: recovered {} undelivered child completions", childRunIds.size());
				}
			} catch (Exception e) {
				// A failed scan is logged; it does not run again on this server
				logger.warn("AgentRunQueueLoop: child completion recovery scan failed: {}", e.getMessage(), e);
			}
		});
	}

	/**
	 * The ids of the runs whose context owns its user: the continuation runs, whose
	 * user the server built.
	 */
	private Set<String> rebuiltHandleRunIds() {
		// Only the contexts that own their user
		Set<String> runIds = new HashSet<>();
		for (Map.Entry<String, InsightHandle> entry : insightsByRun.entrySet()) {
			if (entry.getValue().ownsUser()) {
				runIds.add(entry.getKey());
			}
		}
		return runIds;
	}

	// A rebuilt context whose run started on another node would otherwise stay in
	// memory forever.
	/**
	 * Releases the context of each run in {@code rebuiltBeforeScan} that is neither
	 * SUBMITTED nor executing on this server.
	 */
	private void releaseStaleRebuiltHandles(Set<String> rebuiltBeforeScan, Set<String> submittedRunIds) {
		for (String runId : rebuiltBeforeScan) {
			// Neither waiting nor held here: the run started on another server, or ended
			if (!submittedRunIds.contains(runId) && !activeRuns.isRegistered(runId)) {
				// Released only when this call removed it from the map
				InsightHandle removed = insightsByRun.remove(runId);
				if (removed != null) {
					removed.release();
				}
			}
		}
	}

	/**
	 * Give ready child results the parent room turn before a later submitted run so
	 * that run receives the result in its model context.
	 */
	private boolean tryExecuteChildCompletions() {
		boolean didWork = false;
		// One pass over the items queued at the start; an item put back during the pass
		// waits for the next one
		int pending = childCompletions.size();
		for (int i = 0; i < pending; i++) {
			String childRunId = childCompletions.poll();
			if (childRunId == null) {
				break;
			}
			// An item still backing off from a failed delivery goes back on the queue
			DeliveryRetry retry = deliveryRetries.get(childRunId);
			if (retry != null && retry.nextAttemptAtMs() > System.currentTimeMillis()) {
				childCompletions.offer(childRunId);
				continue;
			}
			try {
				// The ended child's result and its parent's room, read from the database
				ChildRunCompletionService.Delivery delivery = ChildRunCompletionService.load(childRunId);
				if (delivery == null) {
					// Terminal child or its same-owner parent no longer exists; nothing to deliver.
					deliveryRetries.remove(childRunId);
					queuedChildCompletions.remove(childRunId);
					continue;
				}
				// A parent that waits on the child reads the result itself; nothing to deliver
				if (delivery.mode() == SubAgentRunCompletionMode.WAIT) {
					queuedChildCompletions.remove(childRunId);
					continue;
				}
				// Delivered on its own thread when the parent's room is free here and across
				// servers; otherwise it goes back on the queue
				if (tryExecuteChildCompletion(delivery)) {
					didWork = true;
				} else {
					childCompletions.offer(childRunId);
				}
			} catch (Exception e) {
				// A failure loading or starting the delivery is retried after a backoff
				retryDelivery(childRunId, e);
			}
		}
		return didWork;
	}

	// Durable work never gives up; capped backoff keeps a stuck item cheap.
	/**
	 * Puts a child result back on the queue after a failed delivery, with a wait
	 * that doubles each attempt up to {@link #DELIVERY_RETRY_MAX_MS}.
	 */
	private void retryDelivery(String childRunId, Exception e) {
		// The attempt count and the wait before the next attempt
		DeliveryRetry previous = deliveryRetries.get(childRunId);
		int attempts = previous == null ? 1 : previous.attempts() + 1;
		long delayMs = Math.min(DELIVERY_RETRY_MAX_MS, DELIVERY_RETRY_BASE_MS << Math.min(attempts - 1, 16));
		// Recorded, and the id goes back on the queue
		deliveryRetries.put(childRunId, new DeliveryRetry(attempts, System.currentTimeMillis() + delayMs));
		childCompletions.offer(childRunId);
		// Log on attempts 1, 2, 4, 8, ... so a permanently stuck item does not flood
		// the log.
		if (Integer.bitCount(attempts) == 1) {
			logger.warn("AgentRunQueueLoop: child completion delivery failed runId={} attempt={} retryInMs={}: {}",
					childRunId, attempts, delayMs, e.getMessage(), e);
		}
	}

	/**
	 * A child result's failed deliveries so far, and when the next attempt may
	 * start, in milliseconds since the epoch.
	 */
	private record DeliveryRetry(int attempts, long nextAttemptAtMs) {
	}

	/**
	 * Runs {@code work} on the calling thread while holding the room alone, on this
	 * server and across servers. A submitted run for the room waits until it ends.
	 *
	 * @return the work's result, or empty when a run or delivery holds the room
	 */
	<T> Optional<T> runExclusive(String workId, String roomId, Supplier<T> work) {
		Optional<AgentRunRegistry.ActiveRun> claim = activeRuns.claimRoom(workId, roomId);
		if (claim.isEmpty()) {
			return Optional.empty();
		}
		AgentRunRegistry.ActiveRun activeRun = claim.get();
		try {
			ClusterRoomTurnLock.RoomTurnLease lease = ClusterRoomTurnLock.tryClaim(workId, roomId);
			if (lease == null) {
				// Another server holds the room's turn
				return Optional.empty();
			}
			activeRun.attachLease(lease);
			return Optional.of(work.get());
		} finally {
			// Frees the room, then wakes the loop so a waiting run starts at once
			activeRun.close();
			signal();
		}
	}

	/**
	 * Starts the delivery of one child result on its own virtual thread, which
	 * holds the parent's room on this server and across servers while it runs.
	 *
	 * @return true when the delivery started; false when the parent's room is busy
	 */
	private boolean tryExecuteChildCompletion(ChildRunCompletionService.Delivery delivery) {
		String childRunId = delivery.childRunId();
		// The delivery claims the room under its own work id, apart from any run's
		String workId = "child-completion:" + childRunId;
		// The parent's room on this server; busy when a run or a delivery holds it
		Optional<AgentRunRegistry.ActiveRun> claim = activeRuns.claimRoom(workId, delivery.parentRoomId());
		if (claim.isEmpty()) {
			return false;
		}
		AgentRunRegistry.ActiveRun activeRun = claim.get();
		try {
			// The parent's room across servers
			ClusterRoomTurnLock.RoomTurnLease lease = ClusterRoomTurnLock.tryClaim(workId, delivery.parentRoomId());
			if (lease == null) {
				// Another server holds the room's turn: the claim here is given back
				activeRun.close();
				return false;
			}
			// On the claim, so closing the claim releases the lease
			activeRun.attachLease(lease);

			// The delivery's own virtual thread, created but not started
			Thread thread = Thread.ofVirtual().name("child-completion-" + childRunId).unstarted(() -> {
				try {
					// Appends the result once, and submits the follow-up run when one is asked for;
					// the id then leaves the retry map and the queued set
					ChildRunCompletionService.deliver(delivery);
					deliveryRetries.remove(childRunId);
					queuedChildCompletions.remove(childRunId);
				} catch (Exception e) {
					// A failed delivery goes back on the queue with a backoff
					retryDelivery(childRunId, e);
				} finally {
					// The room is freed, and the loop is woken so the room's next work does not
					// wait for the idle timeout
					activeRun.close();
					signal();
				}
			});
			// The thread goes on the claim before it starts
			activeRun.attachThread(thread);
			thread.start();
			return true;
		} catch (RuntimeException e) {
			// Anything thrown after the claim frees the room before it goes on
			activeRun.close();
			throw e;
		}
	}

	/**
	 * Starts {@code record} if this node can take it, per the gates in the class
	 * javadoc.
	 *
	 * <p>
	 * From the moment the room is claimed, {@code activeRun.close()} is the only
	 * teardown: every path that gives up below runs it, and the run's own thread
	 * runs it in a {@code finally}. It is idempotent, so overlapping releases are
	 * fine.
	 *
	 * @return {@code true} when a run was started, which tells the loop to keep
	 *         scanning instead of going idle
	 */
	private boolean tryExecute(AgentRunRecord record, InsightHandle insightHandle) {
		String runId = record.runId();
		String roomId = record.roomId();
		// Gate 1: only the room's oldest SUBMITTED run may start, so a room's runs
		// start in the order they were submitted
		if (!AgentRunStore.isOldestSubmittedRunForRoom(runId, roomId)) {
			return false;
		}
		// Gate 2: the room on this server; empty when a run or a delivery holds it, or
		// this run is already registered
		Optional<AgentRunRegistry.ActiveRun> claim = activeRuns.claimRoom(runId, roomId);
		if (claim.isEmpty()) {
			return false;
		}
		AgentRunRegistry.ActiveRun activeRun = claim.get();

		try {
			// Gate 3: the room's turn across servers; the no-op lease when the cluster
			// queue is off
			ClusterRoomTurnLock.RoomTurnLease lease = ClusterRoomTurnLock.tryClaim(runId, roomId);
			if (lease == null) {
				// Another node holds this room's turn. Stay SUBMITTED and retry later.
				activeRun.close();
				return false;
			}
			// Attach immediately so a cancel arriving before the thread starts still
			// finds the lease to close.
			activeRun.attachLease(lease);

			// A room closed while the run waited takes no turn; the run is cancelled.
			if (ModelInferenceLogsUtils.isRoomInActive(record.userIdAndType(), roomId)) {
				// The claim and the context are given back before the row is cancelled
				activeRun.close();
				cleanupInsight(runId, insightHandle);
				if (AgentRunStore.markCancelledIfNotTerminal(runId, runId, AgentRunService.ROOM_CLOSED_MESSAGE)) {
					// Only when this call cancelled the row: its stream ends and its pending
					// approvals are cancelled
					AgentRunStreamService.get().markTerminal(runId);
					AgentRunActionStore.cancelPendingForRun(runId);
					// A child cancelled before it started has no executor to report it.
					if (record.request() != null && record.request().getParentRunId() != null) {
						enqueueChildCompletion(runId);
					}
				}
				// The pass did work, so the loop scans again at once
				return true;
			}

			// Gate 4: the row moves from SUBMITTED to RUNNING, with the run id as its job
			// id; only one server's update matches
			if (!AgentRunStore.markRunningIfSubmitted(runId, runId)) {
				// Already claimed, cancelled, or otherwise no longer SUBMITTED.
				activeRun.close();
				cleanupInsight(runId, insightHandle);
				return false;
			}

			// An Automation resume's owner room, taken for this start
			Room automationResumeRoom = automationResumeRoomsByRun.remove(runId);
			// The run's own virtual thread, agent-run-<runId>, created but not started
			Thread thread = Thread.ofVirtual().name("agent-run-" + runId).unstarted(() -> {
				AgentRunRequest request = record.request();
				// The handle's logging context and the agent's audit context wrap the whole
				// run, so its logs and audit rows carry them
				try (var ignored = CloseableThreadContext.putAll(insightHandle.log4jContextMap())
						.putAll(UserAuditTrailUtils.agentContext(request == null ? null : request.getWorkspaceId(),
								request == null ? null : request.getHarnessType(), runId))) {
					// The run: the harness, then its row, stream and room updated for how it ended
					AgentRunExecutor.execute(record, insightHandle, activeRun, automationResumeRoom);
				} finally {
					// Teardown whatever the outcome: the context is released first, then the claim
					// frees the room and the cluster lease
					cleanupInsight(runId, insightHandle);
					activeRun.close();
				}
			});
			// Attached before start, so a cancel from here on interrupts the thread, or
			// leaves the flag the run checks first
			activeRun.attachThread(thread);
			thread.start();
			return true;
		} catch (RuntimeException e) {
			// Anything thrown after the claim frees the room before it goes on; the loop
			// logs it
			activeRun.close();
			throw e;
		}
	}

	/** Waits for a signal, or {@link #IDLE_WAIT_MS} at most. */
	private void waitForSignal() {
		synchronized (monitor) {
			try {
				// A signal or the timeout ends the wait
				monitor.wait(IDLE_WAIT_MS);
			} catch (InterruptedException e) {
				// The interrupt is kept on the thread's flag
				Thread.currentThread().interrupt();
			}
		}
	}

	/**
	 * Drops the run's remembered context and unregisters its insight copy. Falls
	 * back to {@code insightHandle} so the insight is released even when the map
	 * entry is already gone.
	 */
	private void cleanupInsight(String runId, InsightHandle insightHandle) {
		// The Automation resume room is dropped too, when one is left
		automationResumeRoomsByRun.remove(runId);
		// The map's handle, or the caller's when the map's entry is gone
		InsightHandle removed = insightsByRun.remove(runId);
		InsightHandle toCleanup = removed != null ? removed : insightHandle;
		// Released once: release() does its work on the first call only
		if (toCleanup != null) {
			toCleanup.release();
		}
	}
}
