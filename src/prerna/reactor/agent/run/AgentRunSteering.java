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

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.User;
import prerna.engine.impl.model.Room;
import prerna.om.Insight;
import prerna.reactor.agent.AgentRunner;
import prerna.reactor.agent.AgentUserContent;
import prerna.reactor.agent.stream.AgentRunStreamService;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Lets a working run read what its person sent to the room while it worked.
 *
 * <p>
 * A message sent while a run works is a run of its own that waits, SUBMITTED,
 * for the room. One sent to steer carries {@link AgentRunRequest#DELIVERY_STEER}.
 * Before the working run asks the model again after a tool batch, it looks for
 * such messages with {@link #look}, and the room, under its lock, takes them
 * through this object: each is claimed with one conditional update, its words
 * are saved after the batch's last result, and its row then ends READ. Of this
 * claim, the queue starting the message as a run of its own, and its sender
 * removing it, exactly one wins, on one server or several. A message that is
 * not read stays in line and starts as the room's next run.
 */
public final class AgentRunSteering implements Room.MessagesAfterTools {

	/** The logger for this class. */
	private static final Logger logger = LogManager.getLogger(AgentRunSteering.class);

	/** The working run. */
	private final String runId;
	/** The working run's room. */
	private final String roomId;
	/**
	 * The agent the working run was sent to, as its request names it; a message
	 * sent to another agent is not read.
	 */
	private String workspaceId;
	/** The id and login type of the person whose run and messages these are. */
	private final Pair<String, String> user;
	/** Told what was read, and how many messages still wait, once it is saved. */
	private final BiConsumer<List<Map<String, Object>>, Integer> onRead;
	/** The messages claimed by {@link #take()}, until they are saved or let go. */
	private final List<AgentRunStore.WaitingRun> taken = new ArrayList<>();
	/** When {@link #take()} claimed them, as the room and the progress show it. */
	private String readAt;
	/** How many messages wait in the room, not counting the ones taken. */
	private int count;
	/** Whether one of the waiting messages can be read by the working run. */
	private boolean hasSteer;

	/** Built by {@link #look}. */
	private AgentRunSteering(String runId, String roomId, Pair<String, String> user,
			BiConsumer<List<Map<String, Object>>, Integer> onRead) {
		this.runId = runId;
		this.roomId = roomId;
		this.user = user;
		this.onRead = onRead;
	}

	/**
	 * Looks for the messages the person has waiting in the working run's room: one
	 * read of the room's runs. A look that fails is logged and finds nothing, so
	 * the run goes on as it would with no message waiting.
	 *
	 * @param runId   the working run
	 * @param roomId  its room
	 * @param insight the run's insight, whose user the messages belong to
	 * @param onRead  told which messages were read, each as its run id, the id of
	 *                the room message that holds it and the time, and how many
	 *                still wait
	 * @return the waiting messages, or null when none waits
	 */
	public static AgentRunSteering look(String runId, String roomId, Insight insight,
			BiConsumer<List<Map<String, Object>>, Integer> onRead) {
		// A run being stopped reads nothing more
		if (runId == null || roomId == null || insight == null || Thread.currentThread().isInterrupted()) {
			return null;
		}
		try {
			Pair<String, String> user = User.getPrimaryUserIdAndTypePair(insight.getUser());
			AgentRunSteering steering = new AgentRunSteering(runId, roomId, user, onRead);
			List<AgentRunStore.WaitingRun> waiting = AgentRunStore.getWaitingRuns(roomId, user);
			if (waiting.isEmpty()) {
				return null;
			}
			steering.count = waiting.size();
			// The working run's own request, read only now that something waits
			AgentRunRecord working = AgentRunStore.getRunForPlatform(runId);
			steering.workspaceId = working == null || working.request() == null ? null
					: ValueUtils.trimToNull(working.request().getWorkspaceId());
			steering.hasSteer = waiting.stream().anyMatch(steering::canRead);
			return steering;
		} catch (RuntimeException e) {
			logger.warn("AgentRunSteering: runId={} could not look for waiting messages: {}", runId, e.getMessage(), e);
			return null;
		}
	}

	/**
	 * How many messages wait in the room: after {@link #take()}, the ones it left.
	 *
	 * @return the count
	 */
	public int count() {
		return count;
	}

	/**
	 * Whether the look found a message the working run can read.
	 *
	 * @return true when at least one waiting message was sent to steer and meets
	 *         {@link #canRead}
	 */
	public boolean hasSteer() {
		return hasSteer;
	}

	/**
	 * Whether the working run can read a waiting message: it was sent to steer, no
	 * run is taking it, it is for the same agent on the SEMOSS harness, and it
	 * carries no files, which only a run of its own attaches.
	 */
	private boolean canRead(AgentRunStore.WaitingRun message) {
		AgentRunRequest request = message.request();
		return request != null && message.claimedAt() == null
				&& AgentRunRequest.DELIVERY_STEER.equals(request.getDelivery()) && !request.hasMedia()
				&& request.getParentRunId() == null && request.getContinuationChildRunId() == null
				&& AgentRunService.isSemossHarness(request.getHarnessType())
				&& Objects.equals(ValueUtils.trimToNull(request.getWorkspaceId()), workspaceId);
	}

	/**
	 * Claims every waiting message the working run can read, oldest first, passing
	 * over the ones sent to run after it. The list is read again here, under the
	 * room's lock: a message can have been sent or removed since the look.
	 */
	@Override
	public List<Room.MessageAfterTools> take() {
		List<Room.MessageAfterTools> messages = new ArrayList<>();
		// A run being stopped takes nothing: what waits starts as the next run
		if (Thread.currentThread().isInterrupted()) {
			return messages;
		}
		Timestamp now = Utility.getCurrentSqlTimestampUTC();
		readAt = ValueUtils.toStringOrNull(now);
		int left = 0;
		for (AgentRunStore.WaitingRun message : AgentRunStore.getWaitingRuns(roomId, user)) {
			// Only the claim that changes the row has the message
			if (canRead(message) && AgentRunStore.claimWaitingRun(message.runId())) {
				taken.add(message);
				messages.add(toRoomMessage(message));
			} else {
				left++;
			}
		}
		count = left;
		return messages;
	}

	/**
	 * A waiting message as the room saves it: the text the model reads, the words
	 * the person typed, and what the room keeps to show it.
	 */
	private Room.MessageAfterTools toRoomMessage(AgentRunStore.WaitingRun message) {
		AgentRunRequest request = message.request();
		// As a run's first message: the model reads the input, which can wrap the
		// person's words in context from the caller, and people see the words
		String input = request.getInput() == null ? "" : request.getInput();
		String userText = AgentRunner.userText(request.getAgentParamMap(), input);
		Map<String, Object> shown = new LinkedHashMap<>();
		shown.put("runId", message.runId());
		shown.put("text", userText);
		// Rich text shows as rich text, as it does on a first message
		if (AgentUserContent.isRich(request.getAgentParamMap())) {
			shown.put(AgentUserContent.FORMAT_KEY, request.getAgentParamMap().get(AgentUserContent.FORMAT_KEY));
		}
		shown.put("dateCreated", ValueUtils.toStringOrNull(message.dateCreated()));
		shown.put("readAt", readAt);
		return new Room.MessageAfterTools(input, userText, shown);
	}

	/**
	 * Ends each taken message's row as READ, with the room message that holds it,
	 * ends the live stream it would have run on, and reports what was read.
	 */
	@Override
	public void saved(String messageId) {
		List<Map<String, Object>> read = new ArrayList<>();
		for (AgentRunStore.WaitingRun message : taken) {
			// The room holds the message now, so a row that cannot be updated is only
			// logged; it shows as not started until its sender removes it
			boolean marked = false;
			try {
				marked = withoutInterrupt(() -> AgentRunStore.markWaitingRunRead(message.runId(), messageId));
			} catch (RuntimeException e) {
				logger.warn("AgentRunSteering: runId={} read message runId={} but could not record it: {}", runId,
						message.runId(), e.getMessage(), e);
			}
			if (marked) {
				// When this server took the message in, its stream is open here
				AgentRunStreamService.get().markTerminal(message.runId());
			}
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("runId", message.runId());
			entry.put("messageId", messageId);
			entry.put("readAt", readAt);
			read.add(entry);
		}
		logger.info("AgentRunSteering: runId={} read {} waiting message(s) in room={} messageId={}", runId, read.size(),
				roomId, messageId);
		taken.clear();
		if (onRead != null) {
			onRead.accept(read, count);
		}
	}

	/** Puts each taken message back in line, in the place it had. */
	@Override
	public void notSaved() {
		for (AgentRunStore.WaitingRun message : taken) {
			try {
				withoutInterrupt(() -> AgentRunStore.releaseWaitingRun(message.runId()));
			} catch (RuntimeException e) {
				// The claim then stays, and after a minute its sender can remove the message
				logger.warn("AgentRunSteering: runId={} could not put message runId={} back in line: {}", runId,
						message.runId(), e.getMessage(), e);
			}
		}
		count += taken.size();
		taken.clear();
	}

	/**
	 * Runs a row update with the thread's interrupt flag cleared, then sets the
	 * flag again. A stop interrupts the run's virtual thread, and a virtual thread
	 * that waits on a socket with the flag set closes that socket, which would
	 * lose the update and can close a database connection other callers share.
	 */
	private static boolean withoutInterrupt(Supplier<Boolean> update) {
		boolean interrupted = Thread.interrupted();
		try {
			return update.get();
		} finally {
			if (interrupted) {
				Thread.currentThread().interrupt();
			}
		}
	}
}
