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

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.reactor.agent.run.ClusterRoomTurnLock.RoomTurnLease;

/**
 * In-memory record of the agent runs this node is executing, and the single
 * place that starts, cancels, and tears them down.
 *
 * <p>
 * A room runs one agent at a time. That rule is enforced here:
 * {@link #claimRoom} is the room lock, and holding an {@link ActiveRun} is what
 * it means to own a room. Everything a run holds while in flight -- the room,
 * the executing thread, the cluster turn lease -- lives on that one object and
 * is released by one call to {@link ActiveRun#close()}.
 *
 * <h3>Why the state is centralized</h3> A leaked room is unrecoverable without
 * a restart, because every later run in that room fails to start. Keeping all
 * of a run's gates on one object with one teardown path is what makes leaking
 * one impossible: there is no call site that can release the thread but forget
 * the room, or free the room but leave the lease held.
 *
 * <h3>Ownership, and why release is safe</h3> Cancelling interrupts the run's
 * thread, but an interrupt does not free a thread parked in a non-interruptible
 * call such as an HTTP request to a model provider. So {@link #requestCancel}
 * releases the room immediately rather than waiting for a thread that may never
 * unwind, which means a newer run can claim the room while the previous thread
 * is still alive.
 *
 * <p>
 * That is safe because the {@link ActiveRun} instance is itself the ownership
 * token. Release uses {@code remove(key, value)} against the exact instance
 * that claimed the room, so a late-finishing run can only ever remove its own
 * entry, never the entry of whichever run holds the room now.
 *
 * <p>
 * Instances are safe for concurrent use. {@link ActiveRun#close()} is
 * idempotent and may be called from any thread.
 */
final class AgentRunRegistry {

	/** The logger for this class. */
	private static final Logger logger = LogManager.getLogger(AgentRunRegistry.class);

	/**
	 * roomId to the run currently holding it. This map is the room lock: presence
	 * of a key means the room is busy.
	 */
	private final Map<String, ActiveRun> byRoom = new ConcurrentHashMap<>();

	/** runId to the same {@link ActiveRun} instances, for lookup by run. */
	private final Map<String, ActiveRun> byRun = new ConcurrentHashMap<>();

	/**
	 * Claims {@code roomId} for {@code runId}.
	 *
	 * <p>
	 * The returned run is registered but not yet started. Call
	 * {@link ActiveRun#attachLease} and {@link ActiveRun#attachThread} as those
	 * become available, and {@link ActiveRun#close()} when the run finishes or is
	 * abandoned -- including on every path that gives up between claiming and
	 * starting.
	 *
	 * @return the claim, or empty when the room is already busy or this run is
	 *         already registered
	 */
	Optional<ActiveRun> claimRoom(String runId, String roomId) {
		// A claim needs both ids
		if (runId == null || runId.isBlank() || roomId == null || roomId.isBlank()) {
			throw new IllegalArgumentException(
					"runId and roomId are required to claim a room. runId=" + runId + " roomId=" + roomId);
		}
		// This instance is the ownership token for the room
		ActiveRun candidate = new ActiveRun(runId, roomId);
		// putIfAbsent checks and claims the room in one step; a holder means the room
		// is busy
		ActiveRun roomHolder = byRoom.putIfAbsent(roomId, candidate);
		if (roomHolder != null) {
			logger.debug("AgentRunRegistry: room '{}' busy with runId='{}', not claiming for runId='{}'", roomId,
					roomHolder.runId, runId);
			return Optional.empty();
		}
		// Losing this race means the same run was submitted twice. Give the room back
		// so the registry never holds a room for a run it did not register.
		ActiveRun runHolder = byRun.putIfAbsent(runId, candidate);
		if (runHolder != null) {
			byRoom.remove(roomId, candidate);
			logger.warn("AgentRunRegistry: runId='{}' is already registered, releasing room '{}'", runId, roomId);
			return Optional.empty();
		}
		// Held in both maps; the caller owns the claim
		return Optional.of(candidate);
	}

	/** Whether this node currently holds a claim for {@code runId}. */
	boolean isRegistered(String runId) {
		return runId != null && byRun.containsKey(runId);
	}

	/**
	 * Marks the run cancelled, interrupts its thread, and releases its room.
	 *
	 * <p>
	 * The room is freed even when the interrupt cannot take effect, so a run wedged
	 * in a provider call never leaves the room permanently unusable. The wedged
	 * thread may still be running afterwards; see the class javadoc for why that
	 * cannot corrupt the next run.
	 *
	 * @return {@code true} when a run was registered under {@code runId}
	 */
	boolean requestCancel(String runId) {
		// Only a run this server holds is cancelled here; a run waiting, or executing
		// on another server, is stopped through its row
		ActiveRun run = byRun.get(runId);
		if (run == null) {
			logger.debug("AgentRunRegistry: no active run to cancel for runId='{}'", runId);
			return false;
		}
		// The flag first, so a run whose thread has not started sees the cancel when it
		// does
		run.cancelRequested.set(true);
		// The attached thread is interrupted; a thread not yet started ignores it, and
		// the flag covers that case
		Thread thread = run.thread;
		if (thread != null) {
			thread.interrupt();
		}
		logger.info("AgentRunRegistry: cancel requested for runId='{}' room='{}' (thread {})", run.runId, run.roomId,
				thread == null ? "not yet started" : "interrupted");
		// The room and the lease are freed without waiting for the thread to unwind
		run.close();
		return true;
	}

	/**
	 * One agent run in flight on this node, and every gate it holds.
	 *
	 * <p>
	 * Obtained from {@link #claimRoom} and released by {@link #close()}. The
	 * instance is the ownership token for its room, so it must not be recreated or
	 * copied -- pass this object along rather than the ids it carries.
	 */
	final class ActiveRun implements AutoCloseable {

		/** The run, or a delivery's work id, holding the room. */
		private final String runId;
		/** The room this claim holds. */
		private final String roomId;
		/** Set by requestCancel; the run's thread checks it before it starts work. */
		private final AtomicBoolean cancelRequested = new AtomicBoolean(false);
		/** Set by the first close(), so later calls return at once. */
		private final AtomicBoolean released = new AtomicBoolean(false);

		/** Set by {@link #attachThread}; null until the run's thread exists. */
		private volatile Thread thread;
		/**
		 * Set by {@link #attachLease}; null until it is attached. With the cluster
		 * queue off, the lease attached is {@code RoomTurnLease.NO_OP}.
		 */
		private volatile RoomTurnLease lease;

		/** Creates a claim; only claimRoom calls it. */
		private ActiveRun(String runId, String roomId) {
			this.runId = runId;
			this.roomId = roomId;
		}

		/**
		 * Attaches the cluster turn lease this run holds, so {@link #close()} releases
		 * it. Call it as soon as the turn is granted, so a cancel arriving before the
		 * thread starts still closes the lease. When this claim was already released,
		 * for example by a cancel that came while the turn was being granted, the lease
		 * is closed here, because no later {@link #close()} would do it.
		 */
		void attachLease(RoomTurnLease lease) {
			this.lease = lease;
			// close() sets released before it reads the lease, so either it sees this lease
			// or this check sees the release. Both may close it: the release deletes the key only
			// while it holds this lease's token
			if (released.get()) {
				lease.close();
			}
		}

		/**
		 * Attaches the thread executing this run, so a cancel can interrupt it. Call
		 * this before {@code thread.start()}: a cancel that lands in the gap between
		 * attaching and starting sets {@link #isCancelRequested()}, which the run
		 * checks before doing any work.
		 */
		void attachThread(Thread thread) {
			this.thread = thread;
		}

		/**
		 * Whether {@link AgentRunRegistry#requestCancel} has been called for this run.
		 *
		 * <p>
		 * Read it from this object, not by looking the run up by id: cancelling
		 * unregisters the run as it frees the room, so a lookup afterwards finds
		 * nothing. This flag stays readable for as long as anyone holds the instance,
		 * which is what lets the run's own thread see a cancel that arrived before it
		 * started.
		 */
		boolean isCancelRequested() {
			return cancelRequested.get();
		}

		/**
		 * Releases the room, the registry entries, and the cluster turn lease.
		 *
		 * <p>
		 * Idempotent and callable from any thread: the run's own thread releases in a
		 * {@code finally}, and a cancel may release the same run concurrently from a
		 * request thread. The first call does the work; later calls return immediately.
		 */
		@Override
		public void close() {
			// Only the first call releases; a concurrent or later call returns here
			if (!released.compareAndSet(false, true)) {
				return;
			}
			// Two-arg remove compares against this exact instance, so a run finishing
			// after its room was reclaimed cannot evict the run that holds it now.
			byRoom.remove(roomId, this);
			byRun.remove(runId, this);
			// The cluster lease is closed last; a failure is logged and the release goes on
			if (lease != null) {
				try {
					lease.close();
				} catch (RuntimeException e) {
					logger.warn("AgentRunRegistry: failed to close turn lease for runId='{}': {}", runId,
							e.getMessage(), e);
				}
			}
			logger.debug("AgentRunRegistry: released runId='{}' room='{}'", runId, roomId);
		}

		/**
		 * The run, its room, whether a thread is attached and whether a cancel came.
		 */
		@Override
		public String toString() {
			return "ActiveRun[runId=" + runId + ", roomId=" + roomId + ", started=" + (thread != null)
					+ ", cancelRequested=" + cancelRequested.get() + "]";
		}
	}
}
