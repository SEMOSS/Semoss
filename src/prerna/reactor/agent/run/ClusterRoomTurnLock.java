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

import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.impl.model.RoomMessageRedisClient;
import prerna.engine.impl.model.RoomMessageStore;
import prerna.redis.RedisConnectionConfig;
import prerna.util.Utility;

/**
 * The cluster-wide half of the one-agent-per-room rule: a room's turn is held
 * by at most one node at a time.
 *
 * <p>
 * {@link AgentRunRegistry} enforces the same rule inside a single JVM. This
 * lock is what keeps two nodes from starting agents in the same room, and the
 * Redis commands behind it live in {@code RoomMessageRedisClient}. What is
 * decided here is the policy around them: whether the lock is used at all, the
 * fencing token that makes release and renewal safe, the lease TTL, and the
 * heartbeat that keeps a long run's claim alive.
 *
 * <p>
 * When the queue is disabled the claim always succeeds and returns
 * {@link RoomTurnLease#NO_OP}, so callers take one code path and the in-JVM
 * registry is the only gate.
 */
final class ClusterRoomTurnLock {

	/** The logger for this class. */
	private static final Logger logger = LogManager.getLogger(ClusterRoomTurnLock.class);

	/**
	 * The setting that turns the cluster lock on; it also needs the shared store
	 * enabled.
	 */
	private static final String QUEUE_ENABLED = "AGENT_RUN_QUEUE_ENABLED";
	/** The setting for a lease's lifetime without a renewal, in milliseconds. */
	private static final String ACTIVE_TTL_MS = "AGENT_RUN_ACTIVE_TTL_MS";
	/** A lease's lifetime when the setting is missing or invalid: five minutes. */
	private static final long DEFAULT_ACTIVE_TTL_MS = 300000L;

	/** Not instantiated: every method is static. */
	private ClusterRoomTurnLock() {

	}

	/**
	 * Whether the cluster lock is used. With the setting missing, it is on whenever
	 * the shared store is enabled; when set, it must be true and the store enabled.
	 */
	static boolean isQueueEnabled() {
		String configured = Utility.getDIHelperProperty(QUEUE_ENABLED);
		// Not set: on whenever the shared store is enabled
		if (configured == null || configured.trim().isEmpty()) {
			return RedisConnectionConfig.isRedisEnabled();
		}
		// the queue is Redis-backed, so an explicit opt-in still needs Redis enabled
		return Boolean.parseBoolean(configured.trim()) && RedisConnectionConfig.isRedisEnabled();
	}

	/**
	 * Claims {@code roomId}'s turn for {@code runId} across the cluster.
	 *
	 * @return the lease, which the caller must close when the run settles, or
	 *         {@code null} when another node holds the room
	 */
	static RoomTurnLease tryClaim(String runId, String roomId) {
		// Off: every claim succeeds with the no-op lease, and this server's registry is
		// the only gate
		if (!isQueueEnabled()) {
			return RoomTurnLease.NO_OP;
		}
		// The lease's lifetime, at least one second
		long activeTtlMs = Math.max(1000L, getLongProperty(ACTIVE_TTL_MS, DEFAULT_ACTIVE_TTL_MS));
		RoomMessageRedisClient redis = RoomMessageStore.redisClient();
		// A random token fences this claim: release and renewal act only while the
		// room's key still holds this run and token
		String token = UUID.randomUUID().toString();
		// Set only when the room's key is absent, with the lifetime; any other holder
		// means the room is busy
		if (!redis.tryClaimActiveRun(roomId, runId, token, activeTtlMs)) {
			return null;
		}
		// Held: renewal keeps the key alive until the lease is closed
		RoomTurnLease lease = new RoomTurnLease(redis, roomId, runId, token, activeTtlMs);
		lease.startRenewal();
		return lease;
	}

	/**
	 * Reads a whole number setting, or the default when it is missing or not a
	 * number.
	 */
	private static long getLongProperty(String key, long defaultValue) {
		String value = Utility.getDIHelperProperty(key);
		if (value == null || value.trim().isEmpty()) {
			return defaultValue;
		}
		try {
			return Long.parseLong(value.trim());
		} catch (NumberFormatException e) {
			return defaultValue;
		}
	}

	/**
	 * One room's turn held across the cluster, renewed in the background until it
	 * is closed.
	 */
	static final class RoomTurnLease implements AutoCloseable {
		/**
		 * The lease every claim returns when the cluster lock is off; closing it does
		 * nothing.
		 */
		static final RoomTurnLease NO_OP = new RoomTurnLease(null, null, null, null, 0L);

		/** The shared store's client, or null for the no-op lease. */
		private final RoomMessageRedisClient redis;
		/** The room whose turn this is. */
		private final String roomId;
		/** The run, or a delivery's work id, holding the turn. */
		private final String runId;
		/** The random token that fences this claim. */
		private final String token;
		/** How long the key lives without a renewal, in milliseconds. */
		private final long ttlMs;
		/** Set by close(); the renewal thread stops at its next wake. */
		private volatile boolean closed;

		/** Creates a lease; tryClaim and NO_OP make the only ones. */
		private RoomTurnLease(RoomMessageRedisClient redis, String roomId, String runId, String token, long ttlMs) {
			this.redis = redis;
			this.roomId = roomId;
			this.runId = runId;
			this.token = token;
			this.ttlMs = ttlMs;
		}

		/**
		 * Starts a daemon thread that renews the room's key every third of its
		 * lifetime, at most once a second, until the lease is closed.
		 */
		private void startRenewal() {
			// The no-op lease has nothing to renew
			if (redis == null || ttlMs <= 0L) {
				return;
			}
			// A daemon thread per lease, so it never keeps the process from exiting
			Thread renewalThread = new Thread(() -> {
				// A third of the lifetime, so one failed renewal still leaves time for the next
				long sleepMs = Math.max(1000L, ttlMs / 3L);
				// Until close() sets closed; a close is seen when the current sleep ends
				while (!closed) {
					try {
						Thread.sleep(sleepMs);
						// Checked again after the sleep, so a closed lease is not renewed
						if (!closed) {
							// Extends the key only while it still holds this run and token
							redis.renewActiveRun(roomId, runId, token, ttlMs);
						}
					} catch (InterruptedException e) {
						// An interrupt ends the renewal
						Thread.currentThread().interrupt();
						return;
					} catch (Exception e) {
						// A failed renewal is logged and tried again at the next wake
						logger.warn("AgentRun active-run lease renewal failed for room={} runId={}", roomId, runId, e);
					}
				}
			}, "agent-run-active-renewal");
			renewalThread.setDaemon(true);
			renewalThread.start();
		}

		/**
		 * Stops the renewal and deletes the room's key while it still holds this run
		 * and token. Closing the no-op lease, or a closed lease, does nothing.
		 */
		@Override
		public void close() {
			// The no-op lease, or one already closed
			if (closed || redis == null) {
				return;
			}
			// Set first, so the renewal thread stops at its next check
			closed = true;
			try {
				// Deletes the key only while it holds this run and token, so a lease that
				// expired never removes the next holder's claim
				redis.releaseActiveRun(roomId, runId, token);
			} catch (Exception e) {
				// A failed release is logged; the key then expires at the end of its lifetime
				logger.warn("AgentRun active-run lease release failed for room={} runId={}", roomId, runId, e);
			}
		}
	}
}
