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

import java.util.HashMap;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.impl.model.IRoomWriteGuard;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomMessageStore;
import prerna.om.ThreadStore;
import prerna.reactor.agent.AgentHarnessResult;
import prerna.reactor.agent.AgentRunner;
import prerna.reactor.agent.exceptions.AgentCancelledException;
import prerna.reactor.agent.exceptions.AgentInputRequiredException;
import prerna.reactor.agent.stream.AgentRunStreamService;
import prerna.reactor.agent.stream.AgentStreamItems;
import prerna.reactor.agent.subagent.AgentSubAgentRegistry;
import prerna.reactor.agent.subagent.SubAgentMeta;
import prerna.security.SecretRedactor;

/**
 * Runs one agent run to completion and records how it ended.
 *
 * <p>
 * {@link AgentRunQueueLoop} decides which runs start and on what thread; this
 * class is what that thread does. It seeds the run's identity, invokes the
 * harness, and translates the outcome into a durable status plus the stream
 * events a parent run needs.
 *
 * <h3>How an outcome is classified</h3> The harness signals its result by
 * throwing, so the catch block is the real decision point:
 * <ul>
 * <li>a cancel, direct or via the thread's interrupt flag, settles the run as
 * {@code CANCELLED};</li>
 * <li>{@link AgentInputRequiredException} means the harness paused on a tool
 * needing approval and is not terminal, so the run becomes
 * {@code INPUT_REQUIRED} and no terminal stream event is published;</li>
 * <li>anything else is {@code FAILED}.</li>
 * </ul>
 *
 * <h3>The room</h3> A run that ends {@code CANCELLED} or {@code FAILED} has its
 * question and the reply it had streamed saved to its room
 * ({@link AgentRunConversation}). Before a new run starts, the turn of the run
 * before it in the room is saved the same way when nothing saved it yet, and
 * while a run executes, its room is no longer written once it is cancelled.
 */
final class AgentRunExecutor {

	/** The logger for this class. */
	private static final Logger logger = LogManager.getLogger(AgentRunExecutor.class);

	/** Cap on what gets written to the {@code ERROR_MESSAGE} column. */
	private static final int MAX_ERROR_LENGTH = 8000;

	/** Not instantiated: every method is static. */
	private AgentRunExecutor() {

	}

	/**
	 * Runs the harness on the calling thread and records the outcome.
	 *
	 * <p>
	 * {@code activeRun} is passed rather than looked up by id because a cancel
	 * unregisters the run as it releases the room; the object outlives the registry
	 * entry and is what still carries the cancel flag.
	 */
	static void execute(AgentRunRecord record, InsightHandle insightHandle, AgentRunRegistry.ActiveRun activeRun,
			Room automationResumeRoom) {
		// The run's ids. Its job id starts as the run id; a root run has no parent
		String runId = record.runId();
		String jobId = runId;
		String parentRunId = record.request() != null ? record.request().getParentRunId() : null;
		try {
			// The run's user, insight and job go on this thread, where the harness
			// and its tools read them
			insightHandle.seedThreadStore(runId);
			// A cancel can land after the room is claimed but before this thread starts,
			// and interrupting an unstarted thread does nothing. The flag is the only
			// record of it, so check before announcing RUNNING or doing any work.
			if (activeRun.isCancelRequested()) {
				throw new AgentCancelledException();
			}
			// A parent run watching this one sees it running
			publishSubagentPatch(parentRunId, runId, AgentRunStatus.RUNNING);
			AgentRunRequest request = record.request();
			// Detect resume: the persisted request always has resumeMode=false on initial
			// submission, so fall back to checking for existing AGENT_RUN_ACTION rows.
			boolean resumeMode = request.isResumeMode() || AgentRunActionStore.hasAnyActions(runId);
			// A new turn first saves the turn before it in the room, when that run
			// was stopped and nothing saved it, so this question comes after it. A
			// resumed run continues its own turn instead
			if (!resumeMode && automationResumeRoom == null) {
				savePreviousStoppedTurn(record);
			}
			// From here every save of the run's room on this thread first checks
			// that the run was not cancelled
			RoomMessageStore.setWriteGuard(roomWriteGuard(activeRun, runId, request.getRoomId()));
			AgentHarnessResult result;
			try {
				// The harness loop: model calls and tool batches until the run's
				// answer, a pause for an approval, or an exception
				result = automationResumeRoom == null
						? AgentRunner.run(request.getRoomId(), request.getInput(), request.getEngineIdFallback(),
								request.getHarnessType(), request.getMaxTurns(), request.getMaxReflections(),
								request.getParamMap(), request.getAgentParamMap(), request.getMediaInputPaths(),
								request.getMediaUrls(), runId, insightHandle.insight(), resumeMode)
						: AgentRunner.resumeAutomationRun(request.getRoomId(), request.getInput(),
								request.getEngineIdFallback(), request.getHarnessType(), request.getMaxTurns(),
								request.getMaxReflections(), request.getParamMap(), request.getAgentParamMap(),
								request.getMediaInputPaths(), request.getMediaUrls(), runId, insightHandle.insight(),
								automationResumeRoom);
			} finally {
				// The check ends with the loop, so the saves below and in the catch
				// are never refused
				RoomMessageStore.setWriteGuard(null);
			}
			// The ids of the question and the final reply, which the UIs read
			if (result != null) {
				AgentRunStore.markInputMessage(runId, result.getInputMessageId());
			}

			// The job id the thread carries, or the run id, for the status writes below
			jobId = firstNonBlank(ThreadStore.getJobId(), jobId);
			if (result != null) {
				AgentRunStore.markFinalOutputMessage(runId, result.getFinalOutputMessageId());
			}
			// A cancel that came after the harness last checked for one
			if (Thread.currentThread().isInterrupted()) {
				throw new AgentCancelledException();
			}
			// The answer is recorded. A run that answered but did not complete,
			// such as one that ran out of turns, is recorded as failed with it
			String completionError = result == null ? null : result.getCompletionError();
			String finalText = result == null ? null : result.getFinalText();
			boolean recorded = completionError == null ? AgentRunStore.markCompleted(runId, jobId, finalText)
					: AgentRunStore.markIncomplete(runId, jobId, finalText, completionError);
			// Pollers see the stream end
			AgentRunStreamService.get().markTerminal(runId);
			// A parent run watching this one sees how it ended
			if (recorded) {
				publishSubagentTerminal(parentRunId, record, runId,
						completionError == null ? AgentRunStatus.COMPLETED : AgentRunStatus.FAILED, finalText,
						completionError);
			} else {
				// A cancel landed while the run finished: the run stays cancelled,
				// and its row still keeps the answer
				AgentRunStore.recordFinalOutputAfterCancel(runId, finalText);
				publishCancelledMeanwhile(parentRunId, record, runId);
			}
			// A child run's result goes to its parent, unless the parent waits on
			// the run directly
			queueChildCompletion(parentRunId, record, runId);
		} catch (Exception e) {
			// A cancel reaches this thread as an interrupt and the flag is still set.
			// Clear it before the bookkeeping below, because this thread is virtual and
			// an interrupted virtual thread closes whatever socket it blocks on -- which
			// here would be the shared connection these status writes need, taking the
			// engine down for every other caller too. The flag is not restored: the run
			// is over, and the teardown that follows this method also does I/O.
			boolean interrupted = Thread.interrupted();
			// The job id the thread carries, or the run id, for the status writes below
			jobId = firstNonBlank(ThreadStore.getJobId(), jobId);
			// The run was stopped: by a user, by its parent's cancel, or by its
			// room closing
			if (isCancelled(e, interrupted)) {
				// A stop, a cascade or an admin closing the room records why, and when, as it
				// cancels the run; keep that over the exception the interrupt surfaced as.
				AgentRunStore.markCancelledIfNotTerminal(runId, jobId, boundedError(e));
				// Keeps the text streaming now as what the user saw, when the stop
				// did not already
				AgentRunStreamService.get().markTerminal(runId);
				// The question and the reply so far go to the room, now that this
				// thread no longer holds it
				saveStoppedTurn(runId);
				// A parent run watching this one sees it cancelled, and a child run's result is
				// queued for its parent's room
				publishSubagentTerminal(parentRunId, record, runId, AgentRunStatus.CANCELLED, null, boundedError(e));
				queueChildCompletion(parentRunId, record, runId);
				logger.info("AgentRunExecutor: runId={} cancelled: {}", runId, e.getMessage());
			} else if (e instanceof AgentInputRequiredException) {
				// The harness already persisted the AGENT_RUN_ACTION rows; only
				// transition the durable run status here.
				AgentRunStore.markInputRequired(runId, jobId);
				// A parent run watching this one sees it waiting for input. The run is not
				// over, so its stream stays open
				publishSubagentPatch(parentRunId, runId, AgentRunStatus.INPUT_REQUIRED);
				logger.info("AgentRunExecutor: runId={} paused for user input", runId);
			} else {
				// Any other exception fails the run
				boolean recorded = AgentRunStore.markFailed(runId, jobId, boundedError(e));
				// Pollers see the stream end
				AgentRunStreamService.get().markTerminal(runId);
				// The question and the reply so far go to the room
				saveStoppedTurn(runId);
				// A parent run watching this one sees it failed. When a cancel landed first,
				// the row stays cancelled and the parent sees the cancel
				if (recorded) {
					publishSubagentTerminal(parentRunId, record, runId, AgentRunStatus.FAILED, null, boundedError(e));
				} else {
					publishCancelledMeanwhile(parentRunId, record, runId);
				}
				// A child run's result is queued for its parent's room
				queueChildCompletion(parentRunId, record, runId);
				logger.warn("AgentRunExecutor: runId={} failed: {}", runId, e.getMessage(), e);
			}
		} finally {
			// The run's user and insight leave the thread with the run
			ThreadStore.remove();
		}
	}

	/**
	 * Saves the turn of the run before this one in the room, when it was stopped or
	 * failed and nothing saved it yet, so this run's question comes after it. A
	 * failure is only logged: this run still starts.
	 */
	private static void savePreviousStoppedTurn(AgentRunRecord record) {
		try {
			AgentRunConversation.savePreviousStoppedTurn(record);
		} catch (RuntimeException e) {
			logger.warn("AgentRunExecutor: runId={} could not save the turn of the run before it: {}", record.runId(),
					e.getMessage(), e);
		}
	}

	/**
	 * Saves the question and the reply of a run that was stopped or failed to its
	 * room. A failure is only logged: the next run in the room saves the turn
	 * before it starts.
	 */
	private static void saveStoppedTurn(String runId) {
		try {
			AgentRunConversation.saveStoppedTurn(runId);
		} catch (RuntimeException e) {
			logger.warn("AgentRunExecutor: could not save the turn of runId={}: {}", runId, e.getMessage(), e);
		}
	}

	/**
	 * The check every save of the run's room makes while the run executes: once the
	 * run is cancelled, its thread and its tool threads no longer write the room,
	 * so a late reply or tool result cannot land after, or over, the stopped turn.
	 * A cancel on this server shows on {@code activeRun} or as an interrupt, and is
	 * checked first, since an interrupted virtual thread closes the connection a
	 * read would use. A cancel from another server shows only on the run's row,
	 * read before each save.
	 *
	 * @param activeRun the run's claim, which carries this server's cancel
	 * @param runId     the run
	 * @param roomId    the run's room; saves of other rooms are not checked
	 * @return the check
	 */
	private static IRoomWriteGuard roomWriteGuard(AgentRunRegistry.ActiveRun activeRun, String runId, String roomId) {
		return writeRoomId -> {
			// Saves of other rooms, such as ones the run's tools write, are allowed
			if (roomId == null || !roomId.equals(writeRoomId)) {
				return;
			}
			// This server's cancel, then the interrupt, then the run's row, read
			// only when neither shows a cancel
			if (activeRun.isCancelRequested() || Thread.currentThread().isInterrupted()
					|| AgentRunStore.isCancelled(runId)) {
				throw new AgentCancelledException("Agent run was cancelled; its room is no longer written");
			}
		};
	}

	/**
	 * Queues a child run's result for delivery to its parent's room, unless the
	 * parent collects it itself with WaitForSubAgent.
	 *
	 * @param parentRunId the run that spawned it, or null for a root run
	 * @param record      the run
	 * @param childRunId  the run's id
	 */
	private static void queueChildCompletion(String parentRunId, AgentRunRecord record, String childRunId) {
		// Only a child run reports to a parent, and only when its completion mode is
		// not WAIT, where the parent reads the result itself
		if (parentRunId != null && !parentRunId.isBlank() && record.request() != null
				&& record.request().getCompletionMode() != SubAgentRunCompletionMode.WAIT) {
			AgentRunService.get().queueChildCompletion(childRunId);
		}
	}

	/**
	 * Tells the live stream of a parent run that a child run's status changed, such
	 * as to RUNNING or INPUT_REQUIRED.
	 *
	 * @param parentRunId the run that spawned it, or null for a root run
	 * @param childRunId  the child run
	 * @param status      the status it moved to
	 */
	private static void publishSubagentPatch(String parentRunId, String childRunId, AgentRunStatus status) {
		// A root run has no parent to tell
		if (parentRunId == null || parentRunId.isBlank()) {
			return;
		}
		// The patch carries the status alone. Only a parent stream held on this server
		// gets it, and not after that stream showed the child's end
		Map<String, Object> patch = new HashMap<>();
		patch.put("status", status.name());
		AgentRunStreamService.get().publishSubagentUpdated(parentRunId, childRunId, patch);
	}

	/**
	 * Reports a run that was cancelled while it ran, such as by a room closed from
	 * another server, as the cancel its row keeps rather than the outcome this
	 * thread reached, so the parent's live view and the database agree.
	 *
	 * @param parentRunId the run that spawned it, or null
	 * @param record      the run
	 * @param runId       the run's id
	 */
	private static void publishCancelledMeanwhile(String parentRunId, AgentRunRecord record, String runId) {
		logger.info("AgentRunExecutor: runId={} was cancelled before it finished; it stays cancelled", runId);
		// A parent run watching this one sees the cancel, with the reason its row keeps
		if (parentRunId != null && !parentRunId.isBlank()) {
			publishSubagentTerminal(parentRunId, record, runId, AgentRunStatus.CANCELLED, null,
					AgentRunStore.getErrorMessage(runId));
		}
	}

	/**
	 * Tells the live stream of a parent run that a child run ended, with a preview
	 * of its answer or its error. Does nothing for a root run.
	 *
	 * @param parentRunId   the run that spawned it, or null for a root run
	 * @param record        the run
	 * @param runId         the run's id
	 * @param status        how it ended
	 * @param resultPreview its final text, or null
	 * @param error         why it failed or was cancelled, or null
	 */
	private static void publishSubagentTerminal(String parentRunId, AgentRunRecord record, String runId,
			AgentRunStatus status, String resultPreview, String error) {
		// A root run has no parent to tell
		if (parentRunId == null || parentRunId.isBlank()) {
			return;
		}
		// The child's alias and agent come from its spawn record when this server
		// spawned it; otherwise the agent is the one its request names
		String alias = null;
		String label = record.request() != null ? record.request().getLabel() : null;
		String workspaceId = record.request() != null ? record.request().getWorkspaceId() : null;
		SubAgentMeta meta = AgentSubAgentRegistry.getManager().lookup(runId);
		if (meta != null) {
			alias = meta.getAlias();
			if (meta.getLabel() != null) {
				label = meta.getLabel();
			}
			if (meta.getWorkspaceId() != null) {
				workspaceId = meta.getWorkspaceId();
			}
		}
		// The item the parent's stream shows for the child
		Map<String, Object> item = AgentStreamItems.subagentItem(runId, alias, label, record.roomId(), workspaceId,
				status.name());
		// The answer and the error are cut to the preview length
		if (resultPreview != null && !resultPreview.isBlank()) {
			item.put("resultPreview",
					AgentStreamItems.truncate(resultPreview, AgentStreamItems.MAX_RESULT_PREVIEW_CHARS));
		}
		if (error != null && !error.isBlank()) {
			item.put("error", AgentStreamItems.truncate(error, AgentStreamItems.MAX_RESULT_PREVIEW_CHARS));
		}
		// The parent's stream shows each child's end once, and only on the server that
		// holds that stream
		AgentRunStreamService.get().publishSubagentCompleted(parentRunId, item);
	}

	/**
	 * Whether {@code t} represents a cancel rather than a failure, so the run
	 * settles as {@code CANCELLED}.
	 *
	 * @param interrupted whether the run's thread was interrupted, read and cleared
	 *                    by the caller. It counts as a cancel because a cancel
	 *                    interrupts the run's thread, and whatever that unblocks
	 *                    may surface as an unrelated exception type
	 */
	private static boolean isCancelled(Throwable t, boolean interrupted) {
		// An AgentCancelledException anywhere in the cause chain is a cancel
		Throwable cur = t;
		while (cur != null) {
			if (cur instanceof AgentCancelledException) {
				return true;
			}
			cur = cur.getCause();
		}
		// Otherwise only the interrupt makes it one
		return interrupted;
	}

	/**
	 * Message for the {@code ERROR_MESSAGE} column, never null and never oversized.
	 */
	private static String boundedError(Throwable t) {
		// A blank message falls back to the exception's class name
		String message = t == null ? null : t.getMessage();
		if (message == null || message.trim().isEmpty()) {
			message = t == null ? "Unknown agent run failure" : t.getClass().getName();
		}
		// Recorded secret values and secret shapes are redacted before it is stored
		message = SecretRedactor.redactError(message);
		// Cut to the column's cap
		if (message.length() <= MAX_ERROR_LENGTH) {
			return message;
		}
		return message.substring(0, MAX_ERROR_LENGTH);
	}

	/** The first value when it is not blank, otherwise the second. */
	private static String firstNonBlank(String first, String second) {
		if (first != null && !first.trim().isEmpty()) {
			return first;
		}
		return second;
	}
}
