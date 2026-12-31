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
package prerna.reactor.agent.stream;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * In-memory item-event stream sessions for canonical agent runs, keyed by
 * runId. Sessions buffer canonical item.started / item.updated / item.completed
 * events until a single consumer drains them.
 */
public final class AgentRunStreamService {

	/** Internal completion metadata, in addition to the ordinary content and tool deltas. */
	public static final String RESPONSE_ITEM = "response_item";

	/** Logs suppressed stream types and buffer overflows. */
	private static final Logger logger = LogManager.getLogger(AgentRunStreamService.class);

	/** Most events a session buffers; past it the oldest are dropped. */
	private static final int MAX_EVENTS_PER_RUN = 2000;
	/** How long an ended run's session stays readable before it is dropped. */
	private static final long TERMINAL_GRACE_MS = 60_000L;
	/** Seconds between sweeps that drop sessions past their grace period. */
	private static final long SWEEP_INTERVAL_SEC = 30L;

	/** Event type for an item that starts, such as a reply or a tool call. */
	private static final String TYPE_ITEM_STARTED = "item.started";
	/** Event type for a change to an item: a text delta or a patch. */
	private static final String TYPE_ITEM_UPDATED = "item.updated";
	/** Event type for an item in its final form. */
	private static final String TYPE_ITEM_COMPLETED = "item.completed";

	/** The single instance, created when the class loads. */
	private static final AgentRunStreamService INSTANCE = new AgentRunStreamService();

	/** This server's sessions, by run id. */
	private final Map<String, Session> sessions = new ConcurrentHashMap<>();

	/** Starts the background sweep that drops ended sessions. */
	private AgentRunStreamService() {
		// One daemon thread, so the sweep never keeps the JVM from exiting
		ScheduledExecutorService sweeper = Executors.newSingleThreadScheduledExecutor(r -> {
			Thread t = new Thread(r, "agent-run-stream-sweeper");
			t.setDaemon(true);
			return t;
		});
		// Each interval, sessions past their grace period are dropped
		sweeper.scheduleAtFixedRate(this::sweepExpired, SWEEP_INTERVAL_SEC, SWEEP_INTERVAL_SEC, TimeUnit.SECONDS);
	}

	/** The service of this server. */
	public static AgentRunStreamService get() {
		return INSTANCE;
	}

	/**
	 * What one poll takes from a session: its buffered events, and how many were
	 * dropped for overflow since the previous poll.
	 */
	public static final class DrainResult {
		/** The buffered events, oldest first. */
		private final List<Map<String, Object>> events;
		/** Events dropped for overflow since the previous drain. */
		private final long droppedEvents;

		/** Holds one drain's events and drop count. */
		private DrainResult(List<Map<String, Object>> events, long droppedEvents) {
			this.events = events;
			this.droppedEvents = droppedEvents;
		}

		/** The drained events, oldest first. */
		public List<Map<String, Object>> getEvents() {
			return events;
		}

		/** How many events overflow dropped since the previous drain. */
		public long getDroppedEvents() {
			return droppedEvents;
		}
	}

	/**
	 * One run's live stream: the events waiting for a poll, the reply and reasoning
	 * streaming at the moment, and when the session expires. Fields change under
	 * {@code lock}; the sweep reads {@code expiresAtMs} without it.
	 */
	private static final class Session {
		/** The run these events belong to. */
		private final String runId;
		/** Events waiting for the next drain, oldest first. */
		private final ArrayDeque<Map<String, Object>> events = new ArrayDeque<>();
		/** Guards the session's changing fields. */
		private final Lock lock = new ReentrantLock();
		/** The last event's number; each event takes the next one. */
		private long sequence = 0L;
		/** Events dropped for overflow since the last drain. */
		private long droppedEvents = 0L;
		/** Whether the overflow warning was logged; it is logged once per run. */
		private boolean overflowWarned = false;
		/** Counts the run's model calls; the count names reply and reasoning items. */
		private int modelCallOrdinal = 0;
		/** The item id of the reply streaming at the moment, or null. */
		private String activeMessageId = null;
		/** Responses may produce several messages within one model call. */
		private int messageCount;
		private String lastSavedMessageId;
		/** Completed text items still belonging to the unfinished model call. */
		private final StringBuilder precedingText = new StringBuilder();
		private Integer outputIndex;
		private String formattedText;
		/** Provider calls already published before the saved reply reached the harness. */
		private final Set<String> providerTools = new HashSet<>();
		/** The text the streaming reply has so far. */
		private final StringBuilder messageText = new StringBuilder();
		/** The item id of the reasoning streaming at the moment, or null. */
		private String activeReasoningId = null;
		/** The text the streaming reasoning has so far. */
		private final StringBuilder reasoningText = new StringBuilder();
		/**
		 * Child runs whose completed item was sent; later events for them are dropped.
		 */
		private final Set<String> completedSubagents = new HashSet<>();
		/** When the session may be dropped; null until the run ends. */
		private volatile Long expiresAtMs = null;
		/** The reply text streaming when the run ended, or null when none was. */
		private String textAtEnd = null;

		/** An empty session for a run. */
		private Session(String runId) {
			this.runId = runId;
		}
	}

	/**
	 * Opens a run's session, so the run's stream events are kept for polling. A run
	 * that has one keeps it as it is.
	 *
	 * @param runId the run
	 */
	public void register(String runId) {
		// No run id, no session
		if (runId == null || runId.isBlank()) {
			return;
		}
		// Sessions past their grace period go first
		sweepExpired();
		// An existing session, such as a resumed run's, stays as it is
		sessions.computeIfAbsent(runId, Session::new);
	}

	/**
	 * Whether this server holds a session for the job, which sends the job's stream
	 * envelopes here instead of to the job's own stream output.
	 *
	 * @param jobId the job; a run's thread uses its run id as its job id
	 * @return true when a session exists, ended or not
	 */
	public boolean isRegistered(String jobId) {
		return jobId != null && sessions.containsKey(jobId);
	}

	/**
	 * Translate a raw provider stream envelope into item events. Unrecognized
	 * shapes are suppressed.
	 */
	@SuppressWarnings("unchecked")
	public void acceptEnvelope(String jobId, Map<String, Object> envelope) {
		// Only a run with a session here takes envelopes
		Session session = jobId == null ? null : sessions.get(jobId);
		if (session == null || envelope == null) {
			return;
		}
		// The payload is a map under data; anything else is ignored
		Object dataObj = envelope.get("data");
		if (!(dataObj instanceof Map)) {
			return;
		}
		Map<String, Object> data = (Map<String, Object>) dataObj;
		// An external agent harness's provider event: its adapter publishes the
		// items
		if (ClaudeCodeRunActivityAdapter.isProviderEnvelope(data)) {
			ClaudeCodeRunActivityAdapter.publishLive(jobId, data, this);
			return;
		}
		// Platform envelopes carry a kind, such as a tool result or a cancelled
		// job; they are not model text, so they make no item
		if (data.get("kind") != null) {
			return;
		}
		// Model text arrives as content deltas, reasoning as thinking deltas
		String streamType = String.valueOf(envelope.get("stream_type"));
		Integer index = data.get("output_index") instanceof Number n ? n.intValue() : null;
		if (RESPONSE_ITEM.equals(streamType)) {
			if (data.get("text") instanceof String text && !text.isEmpty()) {
				acceptMessage(session, index, text, true);
			} else if (data.get("id") instanceof String id && data.get("name") instanceof String name) {
				Map<String, Object> args = data.get("arguments") instanceof Map<?, ?> map
						? (Map<String, Object>) map : Map.of();
				Map<String, Object> item = AgentStreamItems.toolItem(id, name, args, null, AgentStreamItems.TOOL_COMPLETED);
				if (data.get("output") instanceof String output) {
					item.put("output", AgentStreamItems.truncate(output, AgentStreamItems.MAX_TOOL_OUTPUT_CHARS));
				}
				publishProviderTool(jobId, item);
			}
		} else if ("content".equals(streamType)) {
			// A piece of the reply
			Object delta = data.get("content");
			if (delta instanceof String && !((String) delta).isEmpty()) {
				acceptMessage(session, index, (String) delta, false);
			}
		} else if ("thinking".equals(streamType)) {
			// A piece of the model's reasoning
			Object delta = data.get("thinking");
			if (delta instanceof String && !((String) delta).isEmpty()) {
				appendReasoningDelta(session, (String) delta);
			}
		} else {
			// Other stream types make no item
			logger.debug("AgentRunStreamService: suppressing stream_type={} for runId={}", streamType, jobId);
		}
	}

	/**
	 * Marks the start of a model call: the reply and reasoning the previous call
	 * streamed complete, and the next deltas start items of their own.
	 *
	 * @param runId the run
	 */
	public void beginModelCall(String runId) {
		Session session = sessionFor(runId);
		// No session: the run streams nothing here
		if (session == null) {
			return;
		}
		session.lock.lock();
		try {
			// Whatever the previous call left streaming completes first
			completeActiveReasoningLocked(session);
			completeActiveMessageLocked(session, null, session.formattedText);
			// The next call's items take their ids from this count
			session.modelCallOrdinal++;
			session.messageCount = 0;
			session.lastSavedMessageId = null;
			session.precedingText.setLength(0);
			session.providerTools.clear();
		} finally {
			session.lock.unlock();
		}
	}

	/**
	 * Completes the current model call's reply with its final text and its room
	 * message id. A reply that streamed no deltas is sent whole. Once the run's
	 * stream has ended, nothing is sent, so the reply stays as the user saw it.
	 *
	 * @param runId     the run
	 * @param messageId the reply's room message id, or null
	 * @param finalText the reply's full text, or null to keep the streamed text
	 */
	public void completeActiveMessage(String runId, String messageId, String finalText) {
		Session session = sessionFor(runId);
		// No session: nothing to complete
		if (session == null) {
			return;
		}
		session.lock.lock();
		try {
			// The run ended: a reply from a model call that returned after a stop is
			// neither completed nor sent whole, so what the user saw stays as it was
			if (session.expiresAtMs != null) {
				return;
			}
			// A result tool can deliver a separate saved reply without another
			// model call. Only suppress a replay of the same saved message.
			if (session.activeMessageId == null && messageId != null && messageId.equals(session.lastSavedMessageId)) {
				return;
			}
			session.lastSavedMessageId = messageId;
			boolean alreadySent = !session.precedingText.isEmpty();
			session.precedingText.setLength(0);
			// Only the last item can carry the saved message ID. Its text must
			// not include earlier items or lose citations to a legacy snapshot.
			if (session.activeMessageId != null && session.outputIndex != null) {
				completeActiveMessageLocked(session, messageId, session.formattedText);
				return;
			}
			if (session.activeMessageId == null && alreadySent) {
				return;
			}
			// Nothing streamed, as from a model call that sent no deltas: the reply
			// goes out as a started and a completed item at once
			if (session.activeMessageId == null && finalText != null && !finalText.isBlank()) {
				String itemId = nextMessageId(session);
				emitLocked(session, TYPE_ITEM_STARTED, Map.of("item",
						AgentStreamItems.messageItem(itemId, finalText, messageId)));
				emitLocked(session, TYPE_ITEM_COMPLETED, Map.of("item",
						AgentStreamItems.messageItem(itemId, finalText, messageId)));
				return;
			}
			// The streaming reply completes, with the final text when there is one
			completeActiveMessageLocked(session, messageId, finalText);
		} finally {
			session.lock.unlock();
		}
	}

	/**
	 * Completes the reasoning streaming in the run, if any.
	 *
	 * @param runId the run
	 */
	public void completeActiveReasoning(String runId) {
		Session session = sessionFor(runId);
		// No session: nothing to complete
		if (session == null) {
			return;
		}
		session.lock.lock();
		try {
			completeActiveReasoningLocked(session);
		} finally {
			session.lock.unlock();
		}
	}

	/**
	 * Sends a whole reply as one item, started and completed at once, for a source
	 * that sends whole text blocks rather than deltas.
	 *
	 * @param runId     the run
	 * @param itemId    the item's id
	 * @param text      the reply text
	 * @param messageId the reply's room message id, or null
	 */
	public void publishMessageCompleted(String runId, String itemId, String text, String messageId) {
		Map<String, Object> item = AgentStreamItems.messageItem(itemId, text, messageId);
		// The started and completed events carry the same item
		publishItemEvent(runId, TYPE_ITEM_STARTED, item);
		publishItemEvent(runId, TYPE_ITEM_COMPLETED, item);
	}

	/**
	 * Sends a whole reasoning summary as one item, started and completed at once.
	 *
	 * @param runId   the run
	 * @param itemId  the item's id
	 * @param summary the reasoning text
	 */
	public void publishReasoningCompleted(String runId, String itemId, String summary) {
		Map<String, Object> item = AgentStreamItems.reasoningItem(itemId, summary);
		// The started and completed events carry the same item
		publishItemEvent(runId, TYPE_ITEM_STARTED, item);
		publishItemEvent(runId, TYPE_ITEM_COMPLETED, item);
	}

    /** A complete replacement of the run's current measured progress. */
    public void publishProgress(String runId, Map<String, Object> progress) {
        // A copy of the snapshot with a fixed id per run, so each one replaces
        // the last
        Map<String, Object> item = new LinkedHashMap<>(progress);
        item.put("id", runId + ":progress");
        item.put("kind", "progress");
        // Each snapshot goes out whole, as a completed item
        publishItemEvent(runId, TYPE_ITEM_COMPLETED, item);
    }

	/**
	 * Publish a provider-executed call once, whether it arrives first in the
	 * provider stream or only with the saved response. Never dispatch the tool.
	 */
	public void publishProviderTool(String runId, Map<String, Object> item) {
		Session session = sessionFor(runId);
		if (session == null || !(item.get("id") instanceof String id) || id.isBlank()) {
			return;
		}
		session.lock.lock();
		try {
			if (session.expiresAtMs != null || !session.providerTools.add(id)) {
				return;
			}
			completeActiveReasoningLocked(session);
			finishProviderItemLocked(session);
			Map<String, Object> started = new LinkedHashMap<>(item);
			started.remove("output");
			started.put("status", AgentStreamItems.TOOL_RUNNING);
			emitLocked(session, TYPE_ITEM_STARTED, Map.of("item", started));
			emitLocked(session, TYPE_ITEM_COMPLETED, Map.of("item", item));
		} finally {
			session.lock.unlock();
		}
	}

	/**
	 * Sends a tool call's item as started.
	 *
	 * @param runId    the run
	 * @param toolItem the tool call's item
	 */
	public void publishToolStarted(String runId, Map<String, Object> toolItem) {
		publishItemEvent(runId, TYPE_ITEM_STARTED, toolItem);
	}

	/**
	 * Sends a change to a tool call's item, such as its status.
	 *
	 * @param runId      the run
	 * @param toolCallId the tool call's id, which is its item's id
	 * @param patch      the fields that change, or null for none
	 */
	public void publishToolUpdated(String runId, String toolCallId, Map<String, Object> patch) {
		Session session = sessionFor(runId);
		// No session, or no tool call to update
		if (session == null || toolCallId == null || toolCallId.isBlank()) {
			return;
		}
		// An update names the item and its kind, and carries the patch
		Map<String, Object> payload = new LinkedHashMap<>();
		payload.put("itemId", toolCallId);
		payload.put("kind", AgentStreamItems.KIND_TOOL);
		payload.put("patch", patch == null ? new LinkedHashMap<>() : patch);
		// Takes the session lock for the one event
		emit(session, TYPE_ITEM_UPDATED, payload);
	}

	/**
	 * Sends a tool call's item in its final form.
	 *
	 * @param runId    the run
	 * @param toolItem the tool call's item
	 */
	public void publishToolCompleted(String runId, Map<String, Object> toolItem) {
		publishItemEvent(runId, TYPE_ITEM_COMPLETED, toolItem);
	}

	/**
	 * Sends a child run's item to its parent run's stream, as started.
	 *
	 * @param parentRunId  the parent run
	 * @param subagentItem the child run's item
	 */
	public void publishSubagentStarted(String parentRunId, Map<String, Object> subagentItem) {
		publishItemEvent(parentRunId, TYPE_ITEM_STARTED, subagentItem);
	}

	/**
	 * Sends a change to a child run's item in its parent's stream, unless the
	 * child's completed item was already sent.
	 *
	 * @param parentRunId the parent run
	 * @param childRunId  the child run, which is its item's id
	 * @param patch       the fields that change, or null for none
	 */
	public void publishSubagentUpdated(String parentRunId, String childRunId, Map<String, Object> patch) {
		Session session = sessionFor(parentRunId);
		// No parent session, or no child run
		if (session == null || childRunId == null || childRunId.isBlank()) {
			return;
		}
		session.lock.lock();
		try {
			// The child's completed item was sent: later updates are dropped
			if (session.completedSubagents.contains(childRunId)) {
				return;
			}
			// An update names the child's item and carries the patch
			Map<String, Object> payload = new LinkedHashMap<>();
			payload.put("itemId", childRunId);
			payload.put("kind", AgentStreamItems.KIND_SUBAGENT);
			payload.put("patch", patch == null ? new LinkedHashMap<>() : patch);
			emitLocked(session, TYPE_ITEM_UPDATED, payload);
		} finally {
			session.lock.unlock();
		}
	}

	/**
	 * Sends a child run's final item to its parent's stream, once per child.
	 *
	 * @param parentRunId  the parent run
	 * @param subagentItem the child run's final item
	 */
	public void publishSubagentCompleted(String parentRunId, Map<String, Object> subagentItem) {
		Session session = sessionFor(parentRunId);
		// No parent session, or no item
		if (session == null || subagentItem == null) {
			return;
		}
		// The child's run id, which keys the set of completed children
		String childRunId = String.valueOf(subagentItem.get("childRunId"));
		session.lock.lock();
		try {
			// Only the first completion goes out: a stop and the child's own thread
			// can both publish one
			if (!session.completedSubagents.add(childRunId)) {
				return;
			}
			emitLocked(session, TYPE_ITEM_COMPLETED, Map.of("item", subagentItem));
		} finally {
			session.lock.unlock();
		}
	}

	/**
	 * Takes every buffered event of a run for one poll, with how many were dropped
	 * for overflow since the previous poll.
	 *
	 * @param runId the run
	 * @return the events, oldest first; empty when the run has no session
	 */
	public DrainResult drain(String runId) {
		// Sessions past their grace period go first, so a poll after it finds
		// none
		sweepExpired();
		Session session = sessionFor(runId);
		// No session: an empty result
		if (session == null) {
			return new DrainResult(new ArrayList<>(), 0L);
		}
		session.lock.lock();
		try {
			// The buffer is handed over and emptied, so each event goes to one poll
			List<Map<String, Object>> drained = new ArrayList<>(session.events);
			session.events.clear();
			// The drop count starts over with each poll
			long dropped = session.droppedEvents;
			session.droppedEvents = 0L;
			return new DrainResult(drained, dropped);
		} finally {
			session.lock.unlock();
		}
	}

	/**
	 * Marks a run's stream ended: it is dropped once the grace period passes, and
	 * the reply text streaming at this moment is kept as the text the user saw.
	 * Text that arrives later, such as from a provider call a stop could not
	 * interrupt, is ignored.
	 *
	 * @param runId the run
	 */
	public void markTerminal(String runId) {
		Session session = sessionFor(runId);
		if (session == null) {
			return;
		}
		session.lock.lock();
		try {
			// Only the first call ends the stream: a stop and the run's own thread
			// both call this
			if (session.expiresAtMs == null) {
				// The reply streaming now is what the user saw of it; between model
				// calls no reply is streaming
				String text = session.precedingText.toString();
				if (session.activeMessageId != null) {
					text += (text.isEmpty() ? "" : "\n\n") + session.messageText;
				}
				session.textAtEnd = text.isEmpty() ? null : text;
				// Pollers can still read the ended stream until the grace period
				// passes
				session.expiresAtMs = System.currentTimeMillis() + TERMINAL_GRACE_MS;
			}
		} finally {
			session.lock.unlock();
		}
	}

	/**
	 * The reply text that was streaming when a run ended, which is what the user
	 * saw of an answer a stop cut off. It is kept only on the server that ran the
	 * run, and only until the stream is dropped.
	 *
	 * @param runId the run
	 * @return the text, or null when the run has not ended here, was not streaming
	 *         a reply when it ended, or its stream was already dropped
	 */
	public String getTextAtEnd(String runId) {
		Session session = sessionFor(runId);
		// The run has no session on this server
		if (session == null) {
			return null;
		}
		session.lock.lock();
		try {
			// Read under the lock markTerminal writes it under
			return session.textAtEnd;
		} finally {
			session.lock.unlock();
		}
	}

	/**
	 * Drops a run's session at once, without a grace period.
	 *
	 * @param runId the run
	 */
	public void clear(String runId) {
		if (runId != null) {
			sessions.remove(runId);
		}
	}

	/** The run's session, or null when it has none or the id is null. */
	private Session sessionFor(String runId) {
		return runId == null ? null : sessions.get(runId);
	}

	private static String nextMessageId(Session session) {
		String id = AgentStreamItems.messageItemId(session.runId, session.modelCallOrdinal);
		int ordinal = session.messageCount++;
		return ordinal == 0 ? id : id + ":" + ordinal;
	}

	/** Close one item, retaining its visible text until the whole response is saved. */
	private void finishProviderItemLocked(Session session) {
		if (session.activeMessageId != null) {
			if (!session.precedingText.isEmpty()) {
				session.precedingText.append("\n\n");
			}
			session.precedingText.append(session.formattedText != null ? session.formattedText : session.messageText);
			completeActiveMessageLocked(session, null, session.formattedText);
		}
	}

	/** A new provider output index starts a separate message within this call. */
	private void acceptMessage(Session session, Integer index, String delta, boolean complete) {
		session.lock.lock();
		try {
			if (session.expiresAtMs != null) {
				return;
			}
			completeActiveReasoningLocked(session);
			if (index != null && session.outputIndex != null && !index.equals(session.outputIndex)) {
				finishProviderItemLocked(session);
			}
			if (session.activeMessageId == null) {
				session.activeMessageId = nextMessageId(session);
				emitLocked(session, TYPE_ITEM_STARTED, Map.of("item",
						AgentStreamItems.messageItem(session.activeMessageId, "", null)));
			}
			if (index != null) {
				session.outputIndex = index;
			}
			if (complete) {
				// Wait for the next item or the saved message ID before closing.
				session.formattedText = delta;
				if (!session.messageText.isEmpty()) {
					return;
				}
			}
			// The full text is kept for the completed item and for markTerminal
			session.messageText.append(delta);
			// The update carries only this piece
			Map<String, Object> payload = new LinkedHashMap<>();
			payload.put("itemId", session.activeMessageId);
			payload.put("kind", AgentStreamItems.KIND_MESSAGE);
			payload.put("delta", delta);
			emitLocked(session, TYPE_ITEM_UPDATED, payload);
		} finally {
			session.lock.unlock();
		}
	}

	/**
	 * Adds a piece of reasoning: the model call's first piece starts the reasoning
	 * item, and each piece goes out as an update carrying it.
	 */
	private void appendReasoningDelta(Session session, String delta) {
		session.lock.lock();
		try {
			// The run ended: later reasoning is dropped too
			if (session.expiresAtMs != null) {
				return;
			}
			// The call's first piece starts the reasoning item
			if (session.activeReasoningId == null) {
				session.activeReasoningId = AgentStreamItems.reasoningItemId(session.runId, session.modelCallOrdinal);
				session.reasoningText.setLength(0);
				emitLocked(session, TYPE_ITEM_STARTED, Map.of("item",
						AgentStreamItems.reasoningItem(session.activeReasoningId, "")));
			}
			// The full text is kept for the completed item
			session.reasoningText.append(delta);
			// The update carries only this piece
			Map<String, Object> payload = new LinkedHashMap<>();
			payload.put("itemId", session.activeReasoningId);
			payload.put("kind", AgentStreamItems.KIND_REASONING);
			payload.put("delta", delta);
			emitLocked(session, TYPE_ITEM_UPDATED, payload);
		} finally {
			session.lock.unlock();
		}
	}

	/**
	 * Sends the streaming reply's completed item and clears it. The caller holds
	 * the session lock.
	 */
	private void completeActiveMessageLocked(Session session, String messageId, String finalText) {
		// No reply is streaming
		if (session.activeMessageId == null) {
			return;
		}
		// The final text when given, else the text streamed
		String text = finalText != null ? finalText : session.messageText.toString();
		emitLocked(session, TYPE_ITEM_COMPLETED, Map.of("item",
				AgentStreamItems.messageItem(session.activeMessageId, text, messageId)));
		// No reply streams until the next piece starts one
		session.activeMessageId = null;
		session.outputIndex = null;
		session.formattedText = null;
		session.messageText.setLength(0);
	}

	/**
	 * Sends the streaming reasoning's completed item and clears it. The caller
	 * holds the session lock.
	 */
	private void completeActiveReasoningLocked(Session session) {
		// No reasoning is streaming
		if (session.activeReasoningId == null) {
			return;
		}
		// The completed item carries the full reasoning text
		emitLocked(session, TYPE_ITEM_COMPLETED, Map.of("item",
				AgentStreamItems.reasoningItem(session.activeReasoningId, session.reasoningText.toString())));
		// No reasoning streams until the next piece starts one
		session.activeReasoningId = null;
		session.reasoningText.setLength(0);
	}

	/** Sends one event carrying a whole item. */
	private void publishItemEvent(String runId, String type, Map<String, Object> item) {
		Session session = sessionFor(runId);
		// No session, or no item
		if (session == null || item == null) {
			return;
		}
		emit(session, type, Map.of("item", item));
	}

	/** Sends one event, under the session lock. */
	private void emit(Session session, String type, Map<String, Object> payload) {
		session.lock.lock();
		try {
			emitLocked(session, type, payload);
		} finally {
			session.lock.unlock();
		}
	}

	/**
	 * Buffers one event with the run's next sequence number. The caller holds the
	 * session lock.
	 */
	private void emitLocked(Session session, String type, Map<String, Object> payload) {
		// Each event takes the run's next number, which also makes its eventId
		session.sequence++;
		// The fields every event carries, then the payload's own
		Map<String, Object> event = new LinkedHashMap<>();
		event.put("version", 1);
		event.put("eventId", session.runId + ":" + session.sequence);
		event.put("sequence", session.sequence);
		event.put("runId", session.runId);
		event.put("timestamp", Instant.now().toString());
		event.put("type", type);
		event.putAll(payload);
		// Buffered until the next drain
		session.events.addLast(event);
		// Over the cap: the oldest event goes, and the next drain reports the
		// count
		if (session.events.size() > MAX_EVENTS_PER_RUN) {
			session.events.removeFirst();
			session.droppedEvents++;
			// Warned once per run
			if (!session.overflowWarned) {
				session.overflowWarned = true;
				logger.warn("AgentRunStreamService: event buffer overflow for runId={}; dropping oldest events",
						session.runId);
			}
		}
	}

	/** Drops every session whose grace period has passed. */
	private void sweepExpired() {
		// One clock reading for the whole sweep
		long now = System.currentTimeMillis();
		for (Map.Entry<String, Session> entry : sessions.entrySet()) {
			// Read without the session lock; the field is volatile
			Long expiresAt = entry.getValue().expiresAtMs;
			if (expiresAt != null && now > expiresAt) {
				// Removes only this session, not one registered again under the id
				sessions.remove(entry.getKey(), entry.getValue());
			}
		}
	}
}
