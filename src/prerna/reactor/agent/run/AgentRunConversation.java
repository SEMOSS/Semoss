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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomMessageStore;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.message.AbstractMessage;
import prerna.engine.impl.model.message.AgentRunMessageContext;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.MessagePart;
import prerna.engine.impl.model.message.MessageUtils;
import prerna.engine.impl.model.message.ResponseMessage;
import prerna.engine.impl.model.message.ToolCallMessagePart;
import prerna.engine.impl.model.message.ToolResultMessagePart;
import prerna.engine.impl.model.message.ToolResultPart;
import prerna.reactor.agent.AgentRunner;
import prerna.reactor.agent.AgentUserContent;
import prerna.reactor.agent.runtime.SemossAgentHarness;
import prerna.reactor.agent.stream.AgentRunStreamService;
import prerna.util.ValueUtils;

/**
 * Saves the turn of an agent run that was stopped or failed, so its room keeps
 * the user's question and the reply up to that point: the user sees both when
 * they reopen the room, and the model reads both on the next message.
 *
 * <p>
 * A run adds its question and each reply to the room only once the model call
 * that answers it returns, so a run stopped during a model call has saved
 * neither. {@link #saveStoppedTurn} adds what is missing under the room's lock:
 * the question, a "cancelled" result for each tool call still waiting for one,
 * and a reply holding the text the user saw, with a note for the model that it
 * is incomplete. The question and the reply have ids derived from the run id,
 * and a turn already saved is left as it is, so any number of callers can save
 * the same turn:
 * <ul>
 * <li>the stop, which tries without waiting for a run still in a model
 * call;</li>
 * <li>the run's own thread once it unwinds, the usual path;</li>
 * <li>the next run in the room, before it adds its own question, for a turn the
 * other two could not save, such as after a restart.</li>
 * </ul>
 *
 * <p>
 * Only turns of the SEMOSS harness and of external agents are saved: the other
 * harnesses keep their conversations in their own transcripts.
 */
public final class AgentRunConversation {

	/** The logger for saves of stopped turns. */
	private static final Logger logger = LogManager.getLogger(AgentRunConversation.class);

	/**
	 * Ornament on the reply that ends a stopped run's turn: CANCELLED or FAILED.
	 */
	public static final String STATUS_ORNAMENT = "agentRunStatus";
	/**
	 * Ornament on the reply that ends a stopped run's turn: false when the run had
	 * streamed no text, so the reply shows only that it stopped.
	 */
	public static final String PARTIAL_TEXT_ORNAMENT = "agentRunPartialText";

	/** The status of a result given to a tool call a stop left open. */
	private static final String TOOL_STATUS_CANCELLED = "cancelled";
	/** The most characters of a run's error that the model's note quotes. */
	private static final int MAX_REASON_CHARS = 300;

	/** The reply the user sees for a stopped run that had streamed no text. */
	private static final String STOPPED_REPLY = "Response stopped.";
	/** The reply the user sees for a failed run that had streamed no text. */
	private static final String FAILED_REPLY = "Response failed.";
	/** The note the model reads after the reply of a stopped run. */
	private static final String STOPPED_NOTE = """
			[The user stopped this response before it finished. Treat it as incomplete: do not assume that \
			anything it described, began or called, including tools, ran or took effect. Do not resume on \
			your own; answer the user's next message, and if they ask you to continue, pick up where this \
			response left off.]""";
	/** The note the model reads after the reply of a failed run; %s is why. */
	private static final String FAILED_NOTE = """
			[This response ended early because the run failed: %s. Treat it as incomplete: do not assume \
			that anything it described, began or called, including tools, ran or took effect. If the user \
			asks you to continue, pick up where this response left off.]""";
	/** The result a stopped run's open tool calls get. */
	private static final String STOPPED_TOOL_RESULT = """
			The run was stopped before this tool finished, so its result is not available and whether it \
			ran is uncertain.""";
	/** The result a failed run's open tool calls get. */
	private static final String FAILED_TOOL_RESULT = """
			The run ended before this tool finished, so its result is not available and whether it ran is \
			uncertain.""";

	/** No instances: the class holds only static methods. */
	private AgentRunConversation() {

	}

	/**
	 * The id of the message holding a run's question, the same for every caller, so
	 * the run and a save of its stopped turn never add the question twice.
	 *
	 * @param runId the run
	 * @return the message id
	 */
	public static String inputMessageId(String runId) {
		// A name-based UUID: the same run id always gives the same message id
		return UUID.nameUUIDFromBytes(("semoss:agent-run-input:" + runId).getBytes(StandardCharsets.UTF_8)).toString();
	}

	/**
	 * The id of the reply that ends a stopped run's turn, the same for every
	 * caller.
	 *
	 * @param runId the run
	 * @return the message id
	 */
	public static String stoppedReplyId(String runId) {
		// A name-based UUID under its own prefix, so it differs from the question's
		return UUID.nameUUIDFromBytes(("semoss:agent-run-stopped:" + runId).getBytes(StandardCharsets.UTF_8))
				.toString();
	}

	/**
	 * Adds a run's question to its room as the platform saves it, for a harness that
	 * writes its own turn. Adding it again changes nothing. The caller holds the
	 * room's lock, has the room's latest messages, and saves the room.
	 *
	 * @param room      the run's room
	 * @param runId     the run
	 * @param ornaments ornaments to put on the message
	 * @return the message's id
	 * @throws IllegalStateException when the run is not recorded
	 */
	public static String addQuestion(Room room, String runId, Map<String, Object> ornaments) {
		if (findInput(turnMessages(room, runId), runId) == null) {
			AgentRunRecord run = AgentRunStore.getRunForPlatform(runId);
			if (run == null || run.request() == null) {
				throw new IllegalStateException("The run " + runId + " is not recorded");
			}
			InputMessage question = buildInput(room, run, lastMessageId(room));
			ornaments.forEach(question::setOrnament);
			room.getMessages().add(question);
		}
		return inputMessageId(runId);
	}

	/**
	 * Saves a stopped or failed run's turn, waiting for the room's lock as long as
	 * any room write does.
	 *
	 * @param runId the run
	 * @return true when the room holds the turn, saved now or before; false when
	 *         the run is not a stopped or failed one kept here, its room has no saved
	 *         row, or a later run already wrote to the room
	 * @throws IllegalStateException when the room stays busy, or the save fails
	 */
	static boolean saveStoppedTurn(String runId) {
		return save(runId, null);
	}

	/**
	 * Saves a stopped or failed run's turn when the room's lock frees up within
	 * {@code lockWaitMs}. A run still inside a model call holds that lock, and its
	 * own thread saves the turn once it unwinds.
	 *
	 * @param runId      the run
	 * @param lockWaitMs how long to wait for the room's lock; 0 tries once
	 * @return true when the room holds the turn, saved now or before; false when
	 *         the room stayed busy, or as {@link #saveStoppedTurn(String)} returns
	 */
	static boolean trySaveStoppedTurn(String runId, long lockWaitMs) {
		return save(runId, lockWaitMs);
	}

	/**
	 * Saves the turn of the run started in the same room just before {@code next},
	 * when that run was stopped or failed and its turn is not saved yet, so the new
	 * question comes after it.
	 *
	 * @param next the run about to start
	 */
	static void savePreviousStoppedTurn(AgentRunRecord next) {
		// A run without a room or a user has no turn before it
		if (next == null || next.roomId() == null || next.userId() == null) {
			return;
		}
		// The run the same user started in the room just before this one
		String previousRunId = AgentRunStore.getPreviousRunId(next.roomId(), next.userIdAndType(), next.runId());
		// The save checks that run itself: one that completed, or whose turn is
		// already saved, is left as it is
		if (previousRunId != null) {
			saveStoppedTurn(previousRunId);
		}
	}

	/**
	 * Saves a stopped or failed run's turn.
	 *
	 * @param lockWaitMs how long to wait for the room's lock; null waits as long as
	 *                   any room write does
	 */
	private static boolean save(String runId, Long lockWaitMs) {
		// The run's row, read for the platform rather than for a user
		AgentRunRecord run = AgentRunStore.getRunForPlatform(runId);
		// Only a stopped or failed run whose harness keeps its turns in the room, with
		// a room and a user, has a turn to save here
		if (run == null || run.roomId() == null || run.userId() == null || !isStoppedOrFailed(run.status())
				|| run.request() == null || !AgentRunService.keepsTurnsInRoom(run.request().getHarnessType())) {
			return false;
		}
		// A message its sender removed while it waited never ran, so it has no turn
		if (AgentRunStore.getQueueState(runId) != null) {
			return false;
		}
		// Read before waiting for the lock: a cancelled run's text is kept on its
		// row here, so a later save has it even when this one gives up
		String text = replyText(run);
		// Every save of the room takes its lock, so this save and the run's own
		// writes never interleave. With a time limit, null means the room stayed
		// busy: the run's thread is still in a model call and saves the turn itself
		RoomMessageStore.RoomMutationLock lock = lockWaitMs == null ? RoomMessageStore.acquireMutationLock(run.roomId())
				: RoomMessageStore.tryAcquireMutationLock(run.roomId(), lockWaitMs);
		if (lock == null) {
			logger.info("AgentRunConversation: room={} is busy; runId={} saves its own turn", run.roomId(), runId);
			return false;
		}
		// try-with-resources releases the lock however the save ends
		try (lock) {
			return saveLocked(run, text);
		}
	}

	/**
	 * The text the user saw of the reply a run was streaming when it ended. A stop
	 * keeps it on the run's row too, so a server that did not run it, or a save
	 * after the stream was dropped, still has it.
	 */
	private static String replyText(AgentRunRecord run) {
		// The reply text streaming on this server when the run ended; null when
		// the run executed on another server or its stream was already dropped
		String textAtEnd = AgentRunStreamService.get().getTextAtEnd(run.runId());
		// Only a cancelled run's row keeps the text: a stop can come from any
		// server, while a failure is saved by the run's own thread, on the server
		// whose stream holds the text
		if (run.status() != AgentRunStatus.CANCELLED) {
			return textAtEnd;
		}
		// The row keeps the first text kept, so a save on any server, or after
		// the stream is dropped, still has it
		if (textAtEnd != null && !textAtEnd.isBlank()) {
			AgentRunStore.recordStoppedText(run.runId(), textAtEnd);
			return textAtEnd;
		}
		// Not on this server: the text the stop's server kept on the row, if any
		return AgentRunStore.getFinalOutput(run.runId());
	}

	/**
	 * Saves the run's turn while this save holds the room's lock: the question when
	 * it is missing, a result for each open tool call, and a reply that ends the
	 * turn, or a mark on the run's own answer when the room already ends with one,
	 * all in one write. Returns true when the room holds the turn, whether this
	 * save or an earlier one wrote it; false when the room has no saved row, a
	 * later run wrote to it, the run was asked nothing, or the write fails.
	 */
	private static boolean saveLocked(AgentRunRecord run, String text) {
		String runId = run.runId();
		// The room as saved, read again now that this save holds its lock
		Room room = ModelInferenceLogsUtils.getRoomById(run.roomId(), run.userIdAndType());
		// A room with no saved row has nowhere to keep the turn
		if (room == null) {
			logger.info("AgentRunConversation: room={} of runId={} has no saved row; nothing to save", run.roomId(),
					runId);
			return false;
		}
		// The run's messages already in the room, from its first tagged one on
		List<AbstractMessage> turn = turnMessages(room, runId);
		// The turn already ends with an answer: the run's own final reply, or one
		// an earlier save added. Only the ids are recorded on the row again
		if (isSaved(turn, runId)) {
			markRunMessages(runId, turn);
			return true;
		}
		// A later run has written to the room: a reply added now would come after
		// its messages
		if (laterRunWrote(room, run)) {
			logger.warn("AgentRunConversation: a later run already wrote to room={}; runId={} stays unsaved",
					room.getId(), runId);
			return false;
		}
		// The question is not in the room: the run was stopped before its first
		// model call returned, which is when Room.ask saves the question
		if (findInput(turn, runId) == null) {
			String command = run.request().getInput();
			// Nothing was asked, so there is no turn
			if (command == null || command.isBlank()) {
				logger.info("AgentRunConversation: runId={} has no question to save", runId);
				return false;
			}
			// The question follows the room's latest message
			room.getMessages().add(buildInput(room, run, lastMessageId(room)));
		}
		boolean cancelled = run.status() == AgentRunStatus.CANCELLED;
		// Every tool call of the turn gets a result, a cancelled one if it has none
		settleToolCalls(room, runId, cancelled ? STOPPED_TOOL_RESULT : FAILED_TOOL_RESULT);
		// The text the user saw, unless the room already holds it as a reply
		String partialText = isRepeat(text, turnMessages(room, runId)) ? null : ValueUtils.trimToNull(text);
		AbstractMessage last = room.getMessages().getLast();
		// The room ends with a full answer of the run's: it is marked as the end
		// of the turn rather than followed by a second reply
		if (last instanceof ResponseMessage reply && endsTurn(reply)) {
			// Room.ask saved the reply before the run could tag it
			if (reply.getAgentRun() == null) {
				reply.setAgentRun(new AgentRunMessageContext(runId, SemossAgentHarness.RUN_ROLE_FINAL_OUTPUT));
			}
			markReplyStopped(reply, run.status(), true);
		} else {
			// A new reply ends the turn: the text the user saw, or a line saying
			// the response stopped or failed
			room.getMessages().add(buildStoppedReply(room, run, last.getMessageId(), partialText));
		}
		// One write saves the question, the results and the reply together
		if (!RoomMessageStore.persist(room, run.userIdAndType())) {
			logger.warn("AgentRunConversation: room={} was not updated for runId={}", room.getId(), runId);
			return false;
		}
		// The run's row names the turn's question and final reply, which the UIs
		// read to find them in the room
		markRunMessages(runId, turnMessages(room, runId));
		logger.info("AgentRunConversation: saved the {} turn of runId={} in room={}", run.status(), runId,
				room.getId());
		return true;
	}

	/** Whether a run ended CANCELLED or FAILED, the two endings saved here. */
	private static boolean isStoppedOrFailed(AgentRunStatus status) {
		return status == AgentRunStatus.CANCELLED || status == AgentRunStatus.FAILED;
	}

	/**
	 * The messages of the run's turn: from the first message tagged with the run to
	 * the end of the room. A run tags a reply only after {@code Room.ask} saved it,
	 * and the results of a tool batch only once the batch ends, so the room can
	 * hold the run's latest messages untagged. No later run wrote to the room, so
	 * every message from there on is the run's.
	 *
	 * @return the messages, empty when the room holds none of the run's
	 */
	private static List<AbstractMessage> turnMessages(Room room, String runId) {
		List<AbstractMessage> messages = room.getMessages();
		for (int i = 0; i < messages.size(); i++) {
			// The first message tagged with the run starts its turn; every message
			// after it is the run's, tagged or not
			if (isTaggedWith(messages.get(i), runId)) {
				return new ArrayList<>(messages.subList(i, messages.size()));
			}
		}
		// No message is tagged with the run
		return new ArrayList<>();
	}

	/**
	 * Whether the run's turn already ends with an answer: its final output, or a
	 * reply a save of its stopped turn marked.
	 */
	private static boolean isSaved(List<AbstractMessage> turn, String runId) {
		for (AbstractMessage message : turn) {
			// Marked by a save as the end of the turn, or tagged by the run as its
			// final reply
			if (message.getOrnament(STATUS_ORNAMENT) != null || (isTaggedWith(message, runId)
					&& SemossAgentHarness.RUN_ROLE_FINAL_OUTPUT.equals(message.getAgentRun().getRole()))) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Whether a run the same user started in the room after this one has a message
	 * there, so a reply this save adds would land after it.
	 */
	private static boolean laterRunWrote(Room room, AgentRunRecord run) {
		// Runs the same user started in the room since this one started
		Set<String> laterRunIds = AgentRunStore.getLaterRunIds(run.roomId(), run.userIdAndType(), run.runId());
		if (laterRunIds.isEmpty()) {
			return false;
		}
		// One of them has a message in the room
		for (AbstractMessage message : room.getMessages()) {
			AgentRunMessageContext agentRun = message.getAgentRun();
			if (agentRun != null && laterRunIds.contains(agentRun.getRunId())) {
				return true;
			}
		}
		return false;
	}

	/**
	 * The run's question in its turn: the input message tagged with the run in the
	 * input role, or null.
	 */
	private static InputMessage findInput(List<AbstractMessage> turn, String runId) {
		for (AbstractMessage message : turn) {
			// An input message the run tagged as its question
			if (message instanceof InputMessage input && isTaggedWith(message, runId)
					&& SemossAgentHarness.RUN_ROLE_INPUT.equals(message.getAgentRun().getRole())) {
				return input;
			}
		}
		return null;
	}

	/**
	 * Whether a reply the run already saved can end its turn: a visible answer of
	 * the model's that asks for no tools, rather than, say, a compaction summary.
	 */
	private static boolean endsTurn(ResponseMessage reply) {
		return reply.isVisible() && !reply.isPlatformGenerated() && !hasPlatformToolCalls(reply);
	}

	/**
	 * Builds the run's question as the harness does, from what the run was asked,
	 * with the id the harness gives it.
	 */
	private static InputMessage buildInput(Room room, AgentRunRecord run, String parentMessageId) {
		AgentRunRequest request = run.request();
		Map<String, Object> agentParams = request.getAgentParamMap();
		// The model reads the command; the UI shows the words the user typed,
		// which the command can wrap in context from the caller
		String command = request.getInput() == null ? "" : request.getInput();
		String userText = AgentRunner.userText(agentParams, command);
		InputMessage input;
		try {
			// The question with the files the user attached
			input = InputMessage.builder(room).withText(command, userText)
					.withMediaInputs(request.getMediaInputPaths(), room).withMediaUrls(request.getMediaUrls()).build();
		} catch (RuntimeException e) {
			// A file that can no longer be read: the question is saved without its
			// files rather than not at all
			logger.warn("AgentRunConversation: runId={} saves its question without its media: {}", run.runId(),
					e.getMessage());
			input = InputMessage.builder(room).withText(command, userText).build();
		}
		// Rich (HTML) content the user sent shows as rich text in the UI
		AgentUserContent.annotate(input, agentParams);
		// A continuation prompt is the platform's, not the user's, so it is hidden
		if (command.startsWith(ChildRunCompletionService.CONTINUATION_PREFIX)) {
			input.setVisible(false);
		}
		// The id the harness gives the run's question, so the question is never
		// in the room twice
		input.setMessageId(inputMessageId(run.runId()));
		// Under the room's model, after the message it follows
		input.setModelId(room.getModelId());
		input.setParentMessageId(parentMessageId);
		// Tagged as the run's question, which findInput and the UIs look for
		input.setAgentRun(new AgentRunMessageContext(run.runId(), SemossAgentHarness.RUN_ROLE_INPUT));
		return input;
	}

	/**
	 * The id of the room's latest message, which a new message follows, or null.
	 */
	private static String lastMessageId(Room room) {
		return room.getMessages().isEmpty() ? null : room.getMessages().getLast().getMessageId();
	}

	/** Whether a message is tagged with the run. */
	private static boolean isTaggedWith(AbstractMessage message, String runId) {
		return message.getAgentRun() != null && runId.equals(message.getAgentRun().getRunId());
	}

	/**
	 * Settles the run's tool calls: gives every call still waiting for a result a
	 * "cancelled" result, in the message that holds the call's other results, so
	 * the next request to the model keeps the whole turn instead of cutting the
	 * history off at the first call without a result. A run tags the results of a
	 * tool batch only once the batch ends, so results saved before a stop are
	 * tagged here.
	 */
	private static void settleToolCalls(Room room, String runId, String resultText) {
		// The tool calls the room already holds a result for
		Set<String> answered = toolResultIds(room);
		for (AbstractMessage message : turnMessages(room, runId)) {
			// Only replies that ask the platform to run tools
			if (!(message instanceof ResponseMessage reply) || !hasPlatformToolCalls(reply)) {
				continue;
			}
			// Room.ask saved the reply before the run could tag it
			if (reply.getAgentRun() == null) {
				reply.setAgentRun(new AgentRunMessageContext(runId, SemossAgentHarness.RUN_ROLE_ASSISTANT_TOOL));
			}
			// The results the reply's tools saved before the stop, tagged here when
			// the stop came before the batch ended
			InputMessage results = findToolResults(room, reply.getMessageId());
			if (results != null && results.getAgentRun() == null) {
				results.setAgentRun(new AgentRunMessageContext(runId, SemossAgentHarness.RUN_ROLE_TOOL_RESULT));
			}
			// Each call with no result gets a cancelled one
			for (Map<String, Object> call : openToolCalls(reply, answered)) {
				String callId = ValueUtils.toStringOrNull(call.get("id"));
				String toolName = ValueUtils.toStringOrNull(call.get("name"));
				// No tool of the batch saved a result: a new results message, whose
				// parent is the reply, holds the cancelled ones
				if (results == null) {
					results = InputMessage.toolExecution(room, callId, toolName, resultText, new HashMap<>(),
							TOOL_STATUS_CANCELLED, false);
					results.setParentMessageId(reply.getMessageId());
					results.setModelId(room.getModelId());
					results.setAgentRun(new AgentRunMessageContext(runId, SemossAgentHarness.RUN_ROLE_TOOL_RESULT));
					room.getMessages().add(results);
				} else {
					// The cancelled result joins the batch's other results
					results.addPart(new ToolResultMessagePart(new ToolResultPart(callId, toolName, resultText,
							new HashMap<>(), TOOL_STATUS_CANCELLED, false)));
					results.normalizeForWrite();
				}
				// The call counts as answered for the rest of the turn
				answered.add(callId);
			}
		}
	}

	/** The ids of the tool calls the room holds a result for. */
	private static Set<String> toolResultIds(Room room) {
		Set<String> ids = new HashSet<>();
		for (AbstractMessage message : room.getMessages()) {
			for (MessagePart part : message.getParts()) {
				// A result names the call it answers
				if (part instanceof ToolResultMessagePart resultPart && resultPart.getToolResult() != null) {
					String id = resultPart.getToolResult().getToolCallId();
					if (id != null) {
						ids.add(id);
					}
				}
			}
		}
		return ids;
	}

	/**
	 * The calls of a reply that the platform runs and that have no result yet. A
	 * provider runs its own tools, so their calls never get one here.
	 */
	private static List<Map<String, Object>> openToolCalls(ResponseMessage reply, Set<String> answered) {
		List<Map<String, Object>> open = new ArrayList<>();
		// A call with an id and no result in the room is still open
		for (Map<String, Object> call : platformToolCalls(reply)) {
			String id = ValueUtils.toStringOrNull(call.get("id"));
			if (id != null && !id.isBlank() && !answered.contains(id)) {
				open.add(call);
			}
		}
		return open;
	}

	/**
	 * Whether a reply asks the platform to run tools, so it does not end a turn.
	 */
	private static boolean hasPlatformToolCalls(ResponseMessage reply) {
		return !platformToolCalls(reply).isEmpty();
	}

	/** The tool calls in a reply that the platform runs, without the provider's. */
	private static List<Map<String, Object>> platformToolCalls(ResponseMessage reply) {
		List<Map<String, Object>> calls = new ArrayList<>();
		for (MessagePart part : reply.getParts()) {
			// A call the provider runs itself, such as its web search, is left out
			if (part instanceof ToolCallMessagePart callPart && callPart.getToolCall() != null
					&& !MessageUtils.isServerToolCall(callPart.getToolCall())) {
				calls.add(callPart.getToolCall());
			}
		}
		return calls;
	}

	/** The message holding the results of a reply's tool calls, or null. */
	private static InputMessage findToolResults(Room room, String replyId) {
		for (AbstractMessage message : room.getMessages()) {
			// An input message of tool results whose parent is the reply
			if (message instanceof InputMessage input && input.hasToolResultPart()
					&& replyId.equals(input.getParentMessageId())) {
				return input;
			}
		}
		return null;
	}

	/**
	 * Whether the text the user saw is a reply the run already saved, as when a
	 * stop lands after a model call returned but before the run moved on.
	 */
	private static boolean isRepeat(String text, List<AbstractMessage> turn) {
		String trimmed = ValueUtils.trimToNull(text);
		// No text, so nothing it can repeat
		if (trimmed == null) {
			return false;
		}
		for (AbstractMessage message : turn) {
			// A reply Room.ask saved holds the text that streamed for it
			if (message instanceof ResponseMessage reply && trimmed.equals(ValueUtils.trimToNull(reply.getContent()))) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Builds the reply that ends the turn: the text the user saw, or a line that
	 * says the response stopped or failed when there is none, and a note the model
	 * reads that the response is incomplete.
	 */
	private static ResponseMessage buildStoppedReply(Room room, AgentRunRecord run, String parentMessageId,
			String partialText) {
		boolean cancelled = run.status() == AgentRunStatus.CANCELLED;
		// The note the model reads, naming the error when the run failed
		String note = cancelled ? STOPPED_NOTE : FAILED_NOTE.formatted(failureReason(run.runId()));
		// What the user sees: the text they saw stream, or a line saying how the
		// response ended
		String uiText = partialText != null ? partialText : cancelled ? STOPPED_REPLY : FAILED_REPLY;
		// What the model reads: the same text with the note after it
		String modelText = partialText != null ? partialText + "\n\n" + note : note;
		ResponseMessage reply = ResponseMessage.builder().withText(modelText, uiText).build();
		// The same id for every save of this run's turn
		String replyId = stoppedReplyId(run.runId());
		reply.setMessageId(replyId);
		reply.setTransactionId(replyId);
		// In the room, under its model, after the turn's last message
		reply.setRoom(room);
		reply.setModelId(room.getModelId());
		reply.setParentMessageId(parentMessageId);
		// Tagged as the run's final reply and marked with how the run ended
		reply.setAgentRun(new AgentRunMessageContext(run.runId(), SemossAgentHarness.RUN_ROLE_FINAL_OUTPUT));
		markReplyStopped(reply, run.status(), partialText != null);
		return reply;
	}

	/**
	 * Marks the reply that ends a stopped run's turn, so every UI shows how the run
	 * ended, also after the room is reopened.
	 */
	private static void markReplyStopped(ResponseMessage reply, AgentRunStatus status, boolean hasPartialText) {
		// The UIs show "Response stopped" or "Response failed" from it
		reply.setOrnament(STATUS_ORNAMENT, status.name());
		// False when the reply's text is only the line saying how it ended
		reply.setOrnament(PARTIAL_TEXT_ORNAMENT, hasPartialText);
		// The turn's final reply, which isSaved and markRunMessages look for
		reply.getAgentRun().setRole(SemossAgentHarness.RUN_ROLE_FINAL_OUTPUT);
	}

	/** Why the run failed, short enough for the model's note. */
	private static String failureReason(String runId) {
		// The error the run's row records; with none, the note says "an error"
		String reason = ValueUtils.trimToNull(AgentRunStore.getErrorMessage(runId));
		if (reason == null) {
			return "an error";
		}
		// A long error, such as a stack trace, is cut so the note stays short
		return reason.length() <= MAX_REASON_CHARS ? reason : reason.substring(0, MAX_REASON_CHARS) + "...";
	}

	/**
	 * Records the turn's question and final reply on the run's row, so a UI that
	 * reads the run finds both in the room.
	 */
	private static void markRunMessages(String runId, List<AbstractMessage> turn) {
		// The question, for a UI to put the user's message back in place
		InputMessage input = findInput(turn, runId);
		if (input != null) {
			AgentRunStore.markInputMessage(runId, input.getMessageId());
		}
		// The last final reply of the turn, for a UI to find the answer
		for (AbstractMessage message : turn.reversed()) {
			if (isTaggedWith(message, runId)
					&& SemossAgentHarness.RUN_ROLE_FINAL_OUTPUT.equals(message.getAgentRun().getRole())) {
				AgentRunStore.markFinalOutputMessage(runId, message.getMessageId());
				return;
			}
		}
	}
}
