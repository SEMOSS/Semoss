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
package prerna.reactor.agent.a2a;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.hc.core5.util.Timeout;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONArray;
import org.json.JSONObject;

import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomMessageStore;
import prerna.engine.impl.model.message.AgentRunMessageContext;
import prerna.engine.impl.model.message.MessageType;
import prerna.engine.impl.model.message.ResponseMessage;
import prerna.project.impl.ProjectExternalAgent;
import prerna.project.impl.ProjectExternalAgent.Connection;
import prerna.reactor.agent.AgentHarnessResult;
import prerna.reactor.agent.AgentRunContext;
import prerna.reactor.agent.IAgentHarness;
import prerna.reactor.agent.exceptions.AgentCancelledException;
import prerna.reactor.agent.run.AgentRunConversation;
import prerna.reactor.agent.runtime.SemossAgentHarness;
import prerna.reactor.agent.stream.AgentRunStreamService;
import prerna.util.Utility;

/**
 * Passes a chat to an agent that runs outside the platform, over A2A 1.0. The
 * agent keeps its own model, tools and steps; this harness sends it the person's
 * message, shows its reply as it comes, and saves both in the room.
 * <p>
 * The agent's ids for the conversation and the task are kept with the messages
 * ({@link A2AConversation}), so the next message goes on where the last one
 * ended. A task that asks something back ends the run with the question as its
 * reply, and the next message answers it. A stop is passed on to the agent.
 */
public final class A2AAgentHarness implements IAgentHarness {

	/** The harness's name in the registry and on its runs. */
	public static final String NAME = "a2a";

	private static final Logger classLogger = LogManager.getLogger(A2AAgentHarness.class);

	/** How long an agent may send nothing before its task is asked for instead. */
	private static final Timeout READ_TIMEOUT = Timeout.ofMinutes(5);
	/** How long a call that cancels a task may take. */
	private static final Timeout CANCEL_TIMEOUT = Timeout.ofSeconds(10);
	/** How long a run waits for the agent when the agent's settings set no time. */
	private static final long DEFAULT_MAX_SECONDS = TimeUnit.HOURS.toSeconds(1);
	/** The waits between looks at a task that is still going. */
	private static final long FIRST_POLL_MS = 500;
	private static final long LAST_POLL_MS = 5000;
	/** How many looks at a task may fail in a row. */
	private static final int MAX_FAILED_POLLS = 5;
	/** How long a task may stand as it did before the message that goes on with it. */
	private static final long MAX_UNCHANGED_NANOS = TimeUnit.SECONDS.toNanos(30);

	private static final String NO_TEXT_REPLY = "The agent finished without a text reply.";
	private static final String WAITING_REPLY = "The agent is waiting for your answer.";
	private static final String SIGN_IN_REPLY = "The agent needs you to sign in on its side before it can go on.";

	@Override
	public String getName() {
		return NAME;
	}

	@Override
	public boolean usesModel() {
		return false;
	}

	@Override
	public AgentHarnessResult execute(AgentRunContext ctx) throws Exception {
		String workspaceId = ctx.getAgentConfig().getWorkspaceId();
		Connection connection = ProjectExternalAgent.read(Utility.getProject(workspaceId));
		if (connection == null) {
			throw new IllegalStateException("This external agent has no address. Its owner can set it on the agent's page");
		}
		if (connection.isMissingToken()) {
			throw new IllegalStateException(
					"This external agent's sign in has no token. Its owner can add it on the agent's page");
		}
		try (A2AClient client = new A2AClient(connection, READ_TIMEOUT)) {
			return new Exchange(ctx, connection, client, A2AConversation.agentKey(workspaceId, connection.address()))
					.run();
		}
	}

	/** One message to the agent and its reply. */
	private static final class Exchange {

		private final AgentRunContext ctx;
		private final Connection connection;
		private final A2AClient client;
		private final String agentKey;
		private final String runId;
		private final AgentRunStreamService streams = AgentRunStreamService.get();
		private final long deadline;
		private A2AAgentCard card;
		private A2AReply reply = new A2AReply();
		private String questionId;

		Exchange(AgentRunContext ctx, Connection connection, A2AClient client, String agentKey) {
			this.ctx = ctx;
			this.connection = connection;
			this.client = client;
			this.agentKey = agentKey;
			this.runId = ctx.getRunId();
			int maxSeconds = ctx.getAgentConfig().getBudgets().getMaxSeconds();
			this.deadline = System.nanoTime()
					+ TimeUnit.SECONDS.toNanos(maxSeconds > 0 ? maxSeconds : DEFAULT_MAX_SECONDS);
		}

		AgentHarnessResult run() throws Exception {
			try {
				streams.beginModelCall(runId);
				card = client.readCard();
				A2AConversation conversation = A2AConversation.latest(ctx.getRoom().getMessages(), agentKey);
				reply = new A2AReply(taskBefore(conversation));
				send(conversation);
				awaitTask();
				return finish();
			} catch (Exception e) {
				// A stop interrupts this thread, which also closes the connection it
				// waits on. The flag is cleared so the work after this can use one
				if (Thread.interrupted() || e instanceof AgentCancelledException || e instanceof InterruptedException) {
					cancelTask();
					throw new AgentCancelledException();
				}
				throw e;
			}
		}

		/** The task the message goes on with as it stands, or null when there is none. */
		private JSONObject taskBefore(A2AConversation conversation) {
			if (conversation.taskId() == null) {
				return null;
			}
			try {
				JSONObject result = client.getTask(card, conversation.taskId());
				return result == null || result.optJSONObject("task") == null ? result : result.getJSONObject("task");
			} catch (A2AException e) {
				if (Thread.currentThread().isInterrupted()) {
					throw e;
				}
				// An agent that cannot give the task out can still go on with it
				classLogger.info("The task of runId={} could not be read before the message: {}", runId, e.getMessage());
				return null;
			}
		}

		/**
		 * Sends the message in the conversation so far. An agent can have forgotten
		 * the task or the conversation, and then refuses before doing anything, so the
		 * message goes again without them.
		 */
		private void send(A2AConversation conversation) {
			try {
				send(message(conversation));
			} catch (A2AException e) {
				if (!e.refusesTheConversation() || conversation.isNew() || reply.taskId() != null
						|| Thread.currentThread().isInterrupted()) {
					throw e;
				}
				classLogger.info("External agent refused the conversation of runId={}: {}", runId, e.getMessage());
				reply = new A2AReply();
				send(conversation.taskId() != null ? conversation.withoutTask() : new A2AConversation(null, null));
			}
		}

		private void send(JSONObject params) {
			if (!card.streaming()) {
				// Answered at once with the task when the agent can, so a stop knows
				// what to cancel
				params.getJSONObject("configuration").put("returnImmediately", true);
				take(client.sendMessage(card, params));
				return;
			}
			try {
				client.streamMessage(card, params, this::take);
			} catch (A2AException e) {
				// A stream that breaks off leaves the task going, so it is read instead
				if (reply.taskId() == null || Thread.currentThread().isInterrupted()) {
					throw e;
				}
				classLogger.info("The stream of runId={} ended early: {}", runId, e.getMessage());
			}
		}

		private JSONObject message(A2AConversation conversation) {
			JSONObject message = new JSONObject().put("messageId", UUID.randomUUID().toString()).put("role", "ROLE_USER")
					.put("parts", new JSONArray().put(new JSONObject().put("text", ctx.getInput())));
			if (conversation.contextId() != null) {
				message.put("contextId", conversation.contextId());
			}
			if (conversation.taskId() != null) {
				message.put("taskId", conversation.taskId());
			}
			return new JSONObject().put("message", message).put("configuration",
					new JSONObject().put("acceptedOutputModes", new JSONArray().put("text/plain")));
		}

		/** Takes one result, shows what it adds, and says whether more is wanted. */
		private boolean take(JSONObject result) {
			checkTime();
			A2AReply.Update update = reply.accept(result);
			if (update.progress() != null) {
				streams.acceptEnvelope(runId,
						Map.of("stream_type", "thinking", "data", Map.of("thinking", update.progress() + "\n")));
			}
			if (update.text() != null) {
				streams.acceptEnvelope(runId,
						Map.of("stream_type", "content", "data", Map.of("content", update.text())));
			}
			if (questionId == null && (reply.contextId() != null || reply.taskId() != null)) {
				saveQuestion();
			}
			return !reply.isDone();
		}

		/** Looks at the task until it ends or waits for the person. */
		private void awaitTask() throws InterruptedException {
			long wait = FIRST_POLL_MS;
			int failed = 0;
			long started = System.nanoTime();
			while (!reply.isDone()) {
				if (reply.isAsBefore() && System.nanoTime() - started > MAX_UNCHANGED_NANOS) {
					reply.acceptAsBefore();
					return;
				}
				if (reply.taskId() == null) {
					throw new A2AException("The agent ended the connection without a reply");
				}
				Thread.sleep(wait);
				wait = Math.min(LAST_POLL_MS, wait * 2);
				checkTime();
				try {
					take(client.getTask(card, reply.taskId()));
					failed = 0;
				} catch (A2AException e) {
					if (Thread.currentThread().isInterrupted() || ++failed >= MAX_FAILED_POLLS) {
						throw e;
					}
				}
			}
		}

		private void checkTime() {
			if (Thread.currentThread().isInterrupted()) {
				throw new AgentCancelledException();
			}
			if (System.nanoTime() - deadline > 0) {
				cancelTask();
				throw new IllegalStateException("The agent did not finish in the time allowed");
			}
		}

		/** Saves the reply, or fails the run when the agent's task failed. */
		private AgentHarnessResult finish() {
			String text = reply.text();
			switch (reply.state()) {
			case FAILED -> throw new IllegalStateException(withReason("The agent could not finish"));
			case REJECTED -> throw new IllegalStateException(withReason("The agent did not take this request"));
			case CANCELED -> throw new IllegalStateException(withReason("The agent canceled this request"));
			case INPUT_REQUIRED -> text = text == null ? WAITING_REPLY : text;
			case AUTH_REQUIRED -> text = text == null ? SIGN_IN_REPLY : text;
			default -> text = text == null ? NO_TEXT_REPLY : text;
			}
			if (questionId == null) {
				saveQuestion();
			}
			String replyId = saveReply(text);
			streams.completeActiveMessage(runId, replyId, text);
			return new AgentHarnessResult(text, 1, List.of(), 0, questionId, replyId);
		}

		private String withReason(String what) {
			return reply.message() == null ? what : what + ": " + reply.message();
		}

		/**
		 * Saves the person's message as soon as the agent's ids are known, so a run
		 * that is stopped or fails still goes on in the same conversation.
		 */
		private void saveQuestion() {
			Room room = ctx.getRoom();
			try (RoomMessageStore.RoomMutationLock ignored = RoomMessageStore.acquireMutationLock(room)) {
				RoomMessageStore.refreshFromLatestProjection(room, ctx.getUserIdAndType());
				questionId = AgentRunConversation.addQuestion(room, runId,
						Map.of(A2AConversation.ORNAMENT, A2AConversation.ornament(agentKey, reply)));
				persist(room);
			}
		}

		private String saveReply(String text) {
			Room room = ctx.getRoom();
			ResponseMessage message = ResponseMessage.builder().withText(text).withType(MessageType.RESPONSE_TEXT).build();
			message.setTransactionId(message.getMessageId());
			message.setRoom(room);
			message.setAgentRun(new AgentRunMessageContext(runId, SemossAgentHarness.RUN_ROLE_FINAL_OUTPUT));
			message.setOrnament(A2AConversation.ORNAMENT, A2AConversation.ornament(agentKey, reply));
			try (RoomMessageStore.RoomMutationLock ignored = RoomMessageStore.acquireMutationLock(room)) {
				RoomMessageStore.refreshFromLatestProjection(room, ctx.getUserIdAndType());
				message.setParentMessageId(questionId);
				room.getMessages().add(message);
				persist(room);
			}
			return message.getMessageId();
		}

		private void persist(Room room) {
			if (!RoomMessageStore.persist(room, ctx.getUserIdAndType())) {
				throw new IllegalStateException("The conversation could not be saved");
			}
		}

		/**
		 * Asks the agent to stop its task, on a thread of its own so the stop does not
		 * wait for the answer.
		 */
		private void cancelTask() {
			String taskId = reply.taskId();
			if (card == null || taskId == null || reply.isDone()) {
				return;
			}
			A2AAgentCard target = card;
			Thread.ofVirtual().name("a2a-cancel-" + runId).start(() -> {
				try (A2AClient canceler = new A2AClient(connection, CANCEL_TIMEOUT)) {
					canceler.cancelTask(target, taskId);
				} catch (Exception e) {
					classLogger.warn("The external agent did not cancel the task of runId={}: {}", runId,
							e.getMessage());
				}
			});
		}
	}
}
