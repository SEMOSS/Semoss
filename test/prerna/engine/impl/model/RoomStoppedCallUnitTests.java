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
package prerna.engine.impl.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.stream.Stream;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import prerna.auth.User;
import prerna.engine.api.IModelEngine;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.ResponseMessage;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.reactor.agent.exceptions.AgentCancelledException;
import prerna.sablecc2.comm.PixelJobManager;
import prerna.sablecc2.comm.PixelJobStatus;

/**
 * What a room logs when its model call fails: a call that was stopped is one
 * INFO line, and any other failure is an ERROR with its stack trace.
 */
class RoomStoppedCallUnitTests {

	private static final String ROOM_ID = "stopped-call-test";
	private static final String JOB_ID = "stopped-call-job";
	private static final String SYSTEM = "Stable agent instructions.";
	/** Nothing happens during the call but its failure. */
	private static final Runnable NOTHING = () -> {
	};

	private final Logger roomLogger = (Logger) LogManager.getLogger(Room.class);
	private final List<LogEvent> logged = new ArrayList<>();
	private Level levelBefore;
	private AbstractAppender capture;

	@BeforeEach
	void captureTheRoomsLog() {
		capture = new AbstractAppender("room-log", null, null, true, Property.EMPTY_ARRAY) {
			@Override
			public void append(LogEvent event) {
				logged.add(event.toImmutable());
			}
		};
		capture.start();
		levelBefore = roomLogger.getLevel();
		roomLogger.addAppender(capture);
		roomLogger.setLevel(Level.INFO);
	}

	@AfterEach
	void leaveNothingOnTheThread() {
		roomLogger.removeAppender(capture);
		roomLogger.setLevel(levelBefore);
		PixelJobManager.getManager().removeJob(JOB_ID);
		ThreadStore.remove();
		// the flag is cleared, so a failed test does not stop the next one
		Thread.interrupted();
	}

	/** A failure that names a stop somewhere in its causes. */
	private static Stream<RuntimeException> stops() {
		return Stream.of(new AgentCancelledException("The run was cancelled"),
				new IllegalStateException("The call ended", new InterruptedException("interrupted")),
				new UncheckedIOException("The read ended", new InterruptedIOException("interrupted")),
				new IllegalStateException("The call ended",
						new ExecutionException("The task ended", new AgentCancelledException())));
	}

	/** A failure of the model or the network. */
	private static Stream<RuntimeException> faults() {
		return Stream.of(new IllegalStateException("The model refused the request"),
				new UncheckedIOException("The connection dropped", new IOException("Connection reset")),
				// an InterruptedIOException by its type, though nobody stopped the call
				new UncheckedIOException("The model took too long", new SocketTimeoutException("Read timed out")));
	}

	private static Room room() {
		Room room = spy(new Room());
		room.setId(ROOM_ID);
		room.setOptionsMap(Map.of());
		room.setMessages(new ArrayList<>());
		doReturn(List.of()).when(room).getAllToolsJsonForRoom(anyInt(), anyBoolean());
		return room;
	}

	private static Insight insight() {
		Insight insight = mock(Insight.class);
		User user = mock(User.class, RETURNS_DEEP_STUBS);
		when(user.getPrimaryLoginToken().getId()).thenReturn("fixture-user");
		when(insight.getUser()).thenReturn(user);
		return insight;
	}

	/** A model that does something during the call, then fails. */
	private static IModelEngine failingModel(Runnable duringTheCall, RuntimeException failure) {
		IModelEngine engine = mock(IModelEngine.class);
		when(engine.keepInputOutput()).thenReturn(true);
		when(engine.keepsConversationHistory()).thenReturn(true);
		when(engine.askRoom(any(), any(), anyMap())).thenAnswer(call -> {
			duringTheCall.run();
			throw failure;
		});
		return engine;
	}

	/**
	 * Asks the room a question the model fails to answer, and checks that the
	 * caller gets that failure and that the turn is not kept.
	 */
	private static void askAndFail(Runnable duringTheCall, RuntimeException failure) {
		Room room = room();
		room.setInsight(insight());
		InputMessage question = InputMessage.builder(room).withText("Summarize the plan").build();
		try (var store = mockStatic(RoomMessageStore.class)) {
			assertSame(failure, assertThrows(RuntimeException.class,
					() -> room.ask(question, failingModel(duringTheCall, failure))));
			store.verify(() -> RoomMessageStore.persist(any(), any()), never());
			store.verify(() -> RoomMessageStore.persist(any(), any(), any(), any()), never());
		}
		assertTrue(room.getMessages().isEmpty());
	}

	/** Sends the model a finished tool result it fails to reply to. */
	private static void replyToToolResultAndFail(RuntimeException failure) {
		Room room = room();
		ResponseMessage call = ResponseMessage
				.toolResponses(List.of(Map.of("id", "a", "name", "ReadFile", "arguments", Map.of("path", "a.txt"))));
		call.setRoom(room);
		room.getMessages().add(call);
		InputMessage result = InputMessage.builder(room).withSystemPrompt(SYSTEM)
				.withToolResult("a", "ReadFile", "output", Map.of("path", "a.txt"), "success", false).build();
		result.setParentMessageId(call.getMessageId());
		room.getMessages().add(result);
		try (var store = mockStatic(RoomMessageStore.class)) {
			store.when(() -> RoomMessageStore.persist(eq(room), any())).thenReturn(true);
			assertSame(failure,
					assertThrows(RuntimeException.class,
							() -> room.continueAfterToolExecutionResultsWithRuntimeContext(new HashMap<>(),
									call.getMessageId(), failingModel(NOTHING, failure), insight(), SYSTEM,
									"39 remaining")));
		}
	}

	/** One INFO line with the room and the reason, and no stack trace. */
	private void assertLoggedAsStopped(RuntimeException failure) {
		assertEquals(1, logged.size(), logged.toString());
		LogEvent event = logged.get(0);
		assertEquals(Level.INFO, event.getLevel());
		assertNull(event.getThrown());
		String line = event.getMessage().getFormattedMessage();
		assertTrue(line.contains(ROOM_ID), line);
		assertTrue(line.contains(failure.getMessage()), line);
	}

	/** One ERROR with the failure's stack trace. */
	private void assertLoggedAsError(RuntimeException failure) {
		assertEquals(1, logged.size(), logged.toString());
		LogEvent event = logged.get(0);
		assertEquals(Level.ERROR, event.getLevel());
		assertSame(failure, event.getThrown());
	}

	@ParameterizedTest
	@MethodSource("stops")
	void aFailureCausedByAStopIsLoggedWithoutItsTrace(RuntimeException stop) {
		askAndFail(NOTHING, stop);
		assertLoggedAsStopped(stop);
	}

	@ParameterizedTest
	@MethodSource("faults")
	void anyOtherFailureIsAnErrorWithItsTrace(RuntimeException fault) {
		askAndFail(NOTHING, fault);
		assertLoggedAsError(fault);
	}

	@ParameterizedTest
	@MethodSource("faults")
	void anyFailureOnAnInterruptedThreadIsAStopAndTheThreadStaysInterrupted(RuntimeException failure) {
		askAndFail(() -> Thread.currentThread().interrupt(), failure);
		// read and cleared here; the run's own cancel checks still need it after the
		// call
		assertTrue(Thread.interrupted());
		assertLoggedAsStopped(failure);
	}

	@ParameterizedTest
	@MethodSource("faults")
	void anyFailureInACancelledJobIsAStop(RuntimeException failure) {
		PixelJobManager jobs = PixelJobManager.getManager();
		jobs.makeJob(JOB_ID, insight(), "session", "route");
		ThreadStore.setJobId(JOB_ID);
		askAndFail(() -> jobs.interruptThread(JOB_ID), failure);
		assertLoggedAsStopped(failure);
	}

	@Test
	void aFailureInAJobThatIsStillRunningIsAnError() {
		PixelJobManager.getManager().makeJob(JOB_ID, insight(), "session", "route")
				.setStatus(PixelJobStatus.IN_PROGRESS);
		ThreadStore.setJobId(JOB_ID);
		RuntimeException fault = new IllegalStateException("The model refused the request");
		askAndFail(NOTHING, fault);
		assertLoggedAsError(fault);
	}

	@Test
	void aFailureInAJobThatIsNoLongerHeldIsAnError() {
		ThreadStore.setJobId(JOB_ID);
		RuntimeException fault = new IllegalStateException("The model refused the request");
		askAndFail(NOTHING, fault);
		assertLoggedAsError(fault);
	}

	@ParameterizedTest
	@MethodSource("stops")
	void aStoppedReplyToAToolResultIsLoggedWithoutItsTrace(RuntimeException stop) {
		replyToToolResultAndFail(stop);
		assertLoggedAsStopped(stop);
	}

	@ParameterizedTest
	@MethodSource("faults")
	void aFailedReplyToAToolResultIsAnErrorWithItsTrace(RuntimeException fault) {
		replyToToolResultAndFail(fault);
		assertLoggedAsError(fault);
	}
}
