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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.engine.api.IModelEngine;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.MessagePart;
import prerna.engine.impl.model.message.MessagePartType;
import prerna.engine.impl.model.message.ResponseMessage;
import prerna.engine.impl.model.message.TextMessagePart;
import prerna.engine.impl.model.responses.AskStringModelEngineResponse;
import prerna.om.Insight;

class RoomRuntimeContextTest {

	private static final String SYSTEM = "Stable agent instructions. Use the latest SEMOSS runtime status.";

	private Room room() {
		var room = spy(new Room());
		room.setId("runtime-context-test");
		room.setOptionsMap(Map.of("instructions", SYSTEM));
		room.setMessages(new ArrayList<>());
		doReturn(List.of()).when(room).getAllToolsJsonForRoom(anyInt(), anyBoolean());
		return room;
	}

	private Insight insight() {
		var insight = mock(Insight.class);
		var user = mock(User.class, RETURNS_DEEP_STUBS);
		when(user.getPrimaryLoginToken().getId()).thenReturn("fixture-user");
		when(insight.getUser()).thenReturn(user);
		return insight;
	}

	private ResponseMessage calls(Room room, String... ids) {
		List<Map<String, Object>> calls = new ArrayList<>();
		for (String id : ids) {
			calls.add(Map.of("id", id, "name", "ReadFile", "arguments", Map.of("path", id + ".txt")));
		}
		var call = ResponseMessage.toolResponses(calls);
		call.setRoom(room);
		if (!room.getMessages().isEmpty()) {
			call.setParentMessageId(room.getMessages().getLast().getMessageId());
		}
		room.getMessages().add(call);
		return call;
	}

	private InputMessage results(Room room, ResponseMessage call, String... ids) {
		var builder = InputMessage.builder(room).withSystemPrompt(SYSTEM);
		for (String id : ids) {
			builder.withToolResult(id, "ReadFile", "output-" + id, Map.of("path", id + ".txt"), "success", false);
		}
		var input = builder.build();
		input.setParentMessageId(call.getMessageId());
		input.setVisible(false);
		room.getMessages().add(input);
		return input;
	}

	private static final String STATUS = "[SEMOSS runtime status]\n39 remaining\n[/SEMOSS runtime status]";

	/**
	 * What a person sent while the tools ran. It records what the room does with
	 * it, in order, in a list a test also adds its saves and model calls to.
	 */
	private static final class Sent implements Room.MessagesAfterTools {
		final List<Room.MessageAfterTools> waiting = new ArrayList<>();
		final List<String> events;

		Sent(List<String> events, String... texts) {
			this.events = events;
			for (String text : texts) {
				// the model reads the words with the context their sender's screen added
				waiting.add(new Room.MessageAfterTools("[sent from the workbench]\n" + text, text,
						Map.of("runId", "run-" + waiting.size(), "text", text)));
			}
		}

		@Override
		public List<Room.MessageAfterTools> take() {
			events.add("take");
			var taken = List.copyOf(waiting);
			waiting.clear();
			return taken;
		}

		@Override
		public void saved(String messageId) {
			events.add("saved " + messageId);
		}

		@Override
		public void notSaved() {
			events.add("notSaved");
		}
	}

	private static List<MessagePartType> types(InputMessage message) {
		return message.getParts().stream().map(MessagePart::getType).toList();
	}

	@Test
	void aSteerFollowsTheLastToolResultAsItsOwnTextAndIsSavedBeforeTheModelIsAsked() throws Exception {
		var room = room();
		var insight = insight();
		var engine = mock(IModelEngine.class);
		List<String> events = new ArrayList<>();
		List<JSONArray> requests = new ArrayList<>();
		when(engine.askRoom(any(), eq(room), anyMap())).thenAnswer(call -> {
			events.add("ask");
			requests.add(new JSONArray((String) ((Map<?, ?>) call.getArgument(2)).get("message_json")));
			return new AskStringModelEngineResponse("Next step", 1, 1);
		});
		var initial = InputMessage.builder(room).withSystemPrompt(SYSTEM).withText("Create slides.").build();
		room.getMessages().add(initial);
		var firstCall = calls(room, "a", "b");
		var first = results(room, firstCall, "a", "b");
		try (var store = mockStatic(RoomMessageStore.class); var media = mockStatic(RoomUtils.class)) {
			store.when(() -> RoomMessageStore.currentMessageHistory(room)).thenCallRealMethod();
			store.when(() -> RoomMessageStore.providerContext(org.mockito.ArgumentMatchers.anyList()))
					.thenCallRealMethod();
			store.when(() -> RoomMessageStore.persist(eq(room), any())).thenAnswer(call -> {
				events.add("save");
				return true;
			});
			room.continueAfterToolExecutionResultsWithUserMessages(new HashMap<>(), firstCall.getMessageId(), engine,
					insight, SYSTEM, new Sent(events, "Use the 2026 numbers", "And keep it short"));

			// in the room before the model is asked, so the run read it whatever becomes
			// of the request
			assertEquals(List.of("take", "save", "saved " + first.getMessageId(), "ask"), events.subList(0, 4));
			// one text of its own straight after the last result, oldest message first,
			// and no status beside it
			assertEquals(List.of(MessagePartType.SYSTEM, MessagePartType.TOOL_RESULT, MessagePartType.TOOL_RESULT,
					MessagePartType.TEXT), types(first));
			var steer = (TextMessagePart) first.getParts().getLast();
			assertEquals("[sent from the workbench]\nUse the 2026 numbers\n\n[sent from the workbench]\nAnd keep it short",
					steer.getText());
			assertEquals("Use the 2026 numbers\n\nAnd keep it short", steer.getUiText());
			// what people are shown: each message under the run it was sent as
			assertEquals(
					List.of(Map.of("runId", "run-0", "text", "Use the 2026 numbers"),
							Map.of("runId", "run-1", "text", "And keep it short")),
					first.getOrnament(InputMessage.AGENT_STEERS));
			// the model reads the results and then the person's words, as the last thing
			// in its request
			var asked = requests.getFirst().getJSONObject(requests.getFirst().length() - 1).getJSONArray("parts");
			assertEquals("TOOL_RESULT", asked.getJSONObject(asked.length() - 2).getString("type"));
			assertEquals(steer.getText(), asked.getJSONObject(asked.length() - 1).getString("text"));
			assertFalse(requests.getFirst().toString().contains("[SEMOSS runtime status]"));

			// the next results get their status again, and the steer is sent as it was
			var secondCall = calls(room, "c");
			var second = results(room, secondCall, "c");
			room.continueAfterToolExecutionResultsWithRuntimeContext(new HashMap<>(), secondCall.getMessageId(), engine,
					insight, SYSTEM, STATUS);
			assertEquals(STATUS, ((TextMessagePart) second.getParts().getLast()).getText());
			assertNull(second.getOrnament(InputMessage.AGENT_STEERS));
			assertEquals(asked.toString(), requests.get(1).getJSONObject(requests.getFirst().length() - 1)
					.getJSONArray("parts").toString());
		}
		// Optional bridge fixture: the Python test of each provider's builder reads the
		// actual Java serialization of a steered request.
		String output = System.getProperty("semoss.steerFixture");
		if (output != null) {
			Files.writeString(Path.of(output), new JSONObject().put("requests", new JSONArray(requests)).toString(2));
		}
	}

	@Test
	void aResultsMessageThatHoldsASteerTakesNoMoreMessagesAndNoStatus() {
		var room = room();
		var engine = mock(IModelEngine.class);
		var call = calls(room, "a");
		var input = results(room, call, "a");
		when(engine.askRoom(any(), any(), anyMap())).thenThrow(new IllegalStateException("offline provider failure"));
		List<String> events = new ArrayList<>();
		try (var store = mockStatic(RoomMessageStore.class)) {
			store.when(() -> RoomMessageStore.currentMessageHistory(room)).thenCallRealMethod();
			store.when(() -> RoomMessageStore.persist(eq(room), any())).thenReturn(true);
			assertThrows(IllegalStateException.class,
					() -> room.continueAfterToolExecutionResultsWithUserMessages(new HashMap<>(), call.getMessageId(),
							engine, insight(), SYSTEM, new Sent(events, "Use the 2026 numbers")));
			// the request failed; the person's words were read and stay in the room
			assertEquals(List.of("take", "saved " + input.getMessageId()), events);

			// a retry with another message waiting, and one that carries a status, send
			// the same message again
			var later = new Sent(events, "And keep it short");
			assertThrows(IllegalStateException.class,
					() -> room.continueAfterToolExecutionResultsWithUserMessages(new HashMap<>(), call.getMessageId(),
							engine, insight(), SYSTEM, later));
			assertThrows(IllegalStateException.class,
					() -> room.continueAfterToolExecutionResultsWithRuntimeContext(new HashMap<>(),
							call.getMessageId(), engine, insight(), SYSTEM, STATUS));
			assertEquals(2, events.size());
			assertEquals(1, later.waiting.size());
			assertEquals(List.of(MessagePartType.SYSTEM, MessagePartType.TOOL_RESULT, MessagePartType.TEXT),
					types(input));
			assertEquals("Use the 2026 numbers", ((TextMessagePart) input.getParts().getLast()).getUiText());
		}
	}

	@Test
	void aSteerThatIsNotSavedIsTakenBackOutAndStaysWaiting() {
		var room = room();
		var engine = mock(IModelEngine.class);
		when(engine.askRoom(any(), any(), anyMap())).thenReturn(new AskStringModelEngineResponse("Next step", 1, 1));
		var call = calls(room, "a");
		var input = results(room, call, "a");
		List<String> events = new ArrayList<>();
		try (var store = mockStatic(RoomMessageStore.class); var media = mockStatic(RoomUtils.class)) {
			store.when(() -> RoomMessageStore.currentMessageHistory(room)).thenCallRealMethod();
			store.when(() -> RoomMessageStore.providerContext(org.mockito.ArgumentMatchers.anyList()))
					.thenCallRealMethod();
			// the room's row was not written: the run goes on as it would with no message
			room.continueAfterToolExecutionResultsWithUserMessages(new HashMap<>(), call.getMessageId(), engine,
					insight(), SYSTEM, new Sent(events, "Use the 2026 numbers"));
			assertEquals(List.of("take", "notSaved"), events);
			assertEquals(List.of(MessagePartType.SYSTEM, MessagePartType.TOOL_RESULT), types(input));
			assertNull(input.getOrnament(InputMessage.AGENT_STEERS));
			verify(engine, times(1)).askRoom(any(), any(), anyMap());

			// the run was stopped, so the save is refused: the model is not asked
			var nextCall = calls(room, "c");
			var next = results(room, nextCall, "c");
			store.when(() -> RoomMessageStore.persist(eq(room), any()))
					.thenThrow(new IllegalStateException("The run was stopped"));
			events.clear();
			assertThrows(IllegalStateException.class,
					() -> room.continueAfterToolExecutionResultsWithUserMessages(new HashMap<>(),
							nextCall.getMessageId(), engine, insight(), SYSTEM, new Sent(events, "And keep it short")));
			assertEquals(List.of("take", "notSaved"), events);
			assertFalse(next.hasTextPart());
			assertNull(next.getOrnament(InputMessage.AGENT_STEERS));
			verify(engine, times(1)).askRoom(any(), any(), anyMap());
		}
	}

	@Test
	void aSteerWaitsWhileAProviderToolOfTheBatchHasNoResult() {
		var room = room();
		var engine = mock(IModelEngine.class);
		when(engine.askRoom(any(), any(), anyMap())).thenReturn(new AskStringModelEngineResponse("Next step", 1, 1));
		var initial = InputMessage.builder(room).withSystemPrompt(SYSTEM).withText("Which certifications?").build();
		room.getMessages().add(initial);
		// the provider runs its own search only when our results are all the message
		// holds, so the person's words are read with the next results
		var mixed = ResponseMessage.toolResponses(
				List.of(Map.of("id", "a", "name", "ReadFile", "arguments", Map.of("path", "a.txt")), Map.of("id",
						"srvtoolu_1", "name", "web_search", "arguments", Map.of("query", "q"), "server_tool", true)));
		mixed.setRoom(room);
		mixed.setParentMessageId(initial.getMessageId());
		room.getMessages().add(mixed);
		var ours = results(room, mixed, "a");
		List<String> events = new ArrayList<>();
		try (var store = mockStatic(RoomMessageStore.class); var media = mockStatic(RoomUtils.class)) {
			store.when(() -> RoomMessageStore.currentMessageHistory(room)).thenCallRealMethod();
			store.when(() -> RoomMessageStore.providerContext(org.mockito.ArgumentMatchers.anyList()))
					.thenCallRealMethod();
			store.when(() -> RoomMessageStore.persist(eq(room), any())).thenReturn(true);
			room.continueAfterToolExecutionResultsWithUserMessages(new HashMap<>(), mixed.getMessageId(), engine,
					insight(), SYSTEM, new Sent(events, "Use the 2026 numbers"));
			assertEquals(List.of(), events);
			assertEquals(List.of(MessagePartType.SYSTEM, MessagePartType.TOOL_RESULT), types(ours));
			verify(engine, times(1)).askRoom(any(), any(), anyMap());
		}
	}

	@Test
	void successiveRequestsKeepPriorPartsAndAppendStatusAfterAllToolResults() throws Exception {
		var room = room();
		var insight = insight();
		var engine = mock(IModelEngine.class);
		List<JSONArray> requests = new ArrayList<>();
		when(engine.askRoom(any(), eq(room), anyMap())).thenAnswer(call -> {
			requests.add(new JSONArray((String) ((Map<?, ?>) call.getArgument(2)).get("message_json")));
			return new AskStringModelEngineResponse("Next step", 1, 1);
		});
		var initial = InputMessage.builder(room).withSystemPrompt(SYSTEM)
				.withText("Create slides.\n\n[SEMOSS runtime status]\n40 remaining\n[/SEMOSS runtime status]",
						"Create slides.")
				.build();
		room.getMessages().add(initial);
		var firstCall = calls(room, "a", "b");
		var first = results(room, firstCall, "a", "b");
		try (var store = mockStatic(RoomMessageStore.class); var media = mockStatic(RoomUtils.class)) {
			store.when(() -> RoomMessageStore.currentMessageHistory(room)).thenCallRealMethod();
			store.when(() -> RoomMessageStore.providerContext(org.mockito.ArgumentMatchers.anyList()))
					.thenCallRealMethod();
			room.continueAfterToolExecutionResultsWithRuntimeContext(new HashMap<>(), firstCall.getMessageId(), engine,
					insight, SYSTEM, "[SEMOSS runtime status]\n39 remaining\n[/SEMOSS runtime status]");
			String priorParts = new JSONArray(requests.getFirst().getJSONObject(requests.getFirst().length() - 1)
					.getJSONArray("parts").toString()).toString();
			var secondCall = calls(room, "c");
			var second = results(room, secondCall, "c");
			room.continueAfterToolExecutionResultsWithRuntimeContext(new HashMap<>(), secondCall.getMessageId(), engine,
					insight, SYSTEM,
					"[SEMOSS runtime status]\n38 remaining; repair rounds remaining: 3\n[/SEMOSS runtime status]");
			assertEquals(SYSTEM, first.getSystemPrompt());
			assertEquals(SYSTEM, second.getSystemPrompt());
			assertEquals(List.of(MessagePartType.SYSTEM, MessagePartType.TOOL_RESULT, MessagePartType.TOOL_RESULT,
					MessagePartType.TEXT), first.getParts().stream().map(MessagePart::getType).toList());
			assertEquals("Create slides.", initial.getInputUIPrompt());
			assertTrue(
					((TextMessagePart) second.getParts().getLast()).getText().contains("repair rounds remaining: 3"));
			assertEquals(priorParts,
					requests.get(1).getJSONObject(requests.getFirst().length() - 1).getJSONArray("parts").toString());
			for (int i = 0; i < requests.getFirst().length(); i++) {
				assertEquals(requests.getFirst().getJSONObject(i).getJSONArray("parts").toString(),
						requests.get(1).getJSONObject(i).getJSONArray("parts").toString());
			}
		}
		// Optional bridge fixture: the Python tests consume the actual Java
		// provider-history serialization.
		String output = System.getProperty("semoss.runtimeContextFixture");
		if (output != null) {
			Files.writeString(Path.of(output), new JSONObject().put("requests", new JSONArray(requests)).toString(2));
		}
	}

	@Test
	void focusedEditOmitsHistoricalCodeButKeepsStoredChatAndCompleteToolPairs() {
		var room = room();
		var old = InputMessage.builder(room).withText("Original brief").build();
		room.getMessages().add(old);
		var oldReply = ResponseMessage.text("OLD_GENERATOR_CODE");
		oldReply.setRoom(room);
		oldReply.setParentMessageId(old.getMessageId());
		room.getMessages().add(oldReply);
		var edit = InputMessage.builder(room).withText("Edit slide 3. Original/recent user requests included here.")
				.build();
		edit.setParentMessageId(oldReply.getMessageId());
		edit.setOrnament(RoomMessageStore.PPTX_EDIT_CONTEXT_START, true);
		String first = RoomMessageStore.messageHistoryWithNewMessage(room, edit);
		assertFalse(first.contains("OLD_GENERATOR_CODE"));
		assertTrue(first.contains("Edit slide 3"));
		assertEquals(2, room.getMessages().size()); // Provider inspection did not delete any history.
		room.getMessages().add(edit);
		var call = calls(room, "inspect-slide");
		results(room, call, "inspect-slide");
		String continuation = RoomMessageStore.currentMessageHistory(room);
		assertFalse(continuation.contains("OLD_GENERATOR_CODE"));
		assertTrue(continuation.contains("TOOL_CALL") && continuation.contains("TOOL_RESULT"));
		assertEquals(5, room.getMessages().size());
		assertEquals(oldReply.getMessageId(), edit.getParentMessageId());
		String persisted = prerna.engine.impl.model.message.MessageUtils.toJsonArray(room.getMessages());
		room.setMessages(
				prerna.engine.impl.model.message.MessageUtils.fromJsonArrayPreservingToolState(persisted, room));
		assertFalse(RoomMessageStore.currentMessageHistory(room).contains("OLD_GENERATOR_CODE"));
		var ordinary = InputMessage.builder(room).withText("A subsequent ordinary request").build();
		ordinary.setParentMessageId(room.getMessages().getLast().getMessageId());
		assertTrue(RoomMessageStore.messageHistoryWithNewMessage(room, ordinary).contains("OLD_GENERATOR_CODE"));
	}

	@Test
	void pendingParallelBatchDoesNotSendStatusOrCallModel() {
		var room = room();
		var engine = mock(IModelEngine.class);
		var call = calls(room, "a", "b");
		var input = results(room, call, "a");
		try (var store = mockStatic(RoomMessageStore.class)) {
			assertNull(room.continueAfterToolExecutionResultsWithRuntimeContext(new HashMap<>(), call.getMessageId(),
					engine, insight(), SYSTEM, "[SEMOSS runtime status]\n39 remaining\n[/SEMOSS runtime status]"));
			assertFalse(input.hasTextPart());
			verify(engine, never()).askRoom(any(), any(), any());
		}
	}

	@Test
	void providerToolCalledBesideOursWaitsForOurResultsAlone() throws Exception {
		var room = room();
		var insight = insight();
		var engine = mock(IModelEngine.class);
		List<JSONArray> requests = new ArrayList<>();
		when(engine.askRoom(any(), eq(room), anyMap())).thenAnswer(call -> {
			requests.add(new JSONArray((String) ((Map<?, ?>) call.getArgument(2)).get("message_json")));
			return new AskStringModelEngineResponse("Next step", 1, 1);
		});
		var initial = InputMessage.builder(room).withSystemPrompt(SYSTEM).withText("Which certifications?").build();
		room.getMessages().add(initial);
		// one batch holds our tool and the provider's own web search, which the
		// provider has not run yet: it comes back with no result
		var mixed = ResponseMessage.toolResponses(
				List.of(Map.of("id", "a", "name", "ReadFile", "arguments", Map.of("path", "a.txt")), Map.of("id",
						"srvtoolu_1", "name", "web_search", "arguments", Map.of("query", "q"), "server_tool", true)));
		mixed.setRoom(room);
		mixed.setParentMessageId(initial.getMessageId());
		room.getMessages().add(mixed);
		// a call of ours with no result is still refused, and only that one is named
		var refused = assertThrows(IllegalStateException.class, () -> RoomMessageStore.currentMessageHistory(room));
		assertTrue(refused.getMessage().endsWith("unresolved tool calls: [a]"), refused.getMessage());
		var ours = results(room, mixed, "a");
		assertTrue(RoomMessageStore.currentMessageHistory(room).contains("srvtoolu_1"));

		String note = "[SEMOSS runtime status]\n39 remaining\n[/SEMOSS runtime status]";
		try (var store = mockStatic(RoomMessageStore.class); var media = mockStatic(RoomUtils.class)) {
			store.when(() -> RoomMessageStore.currentMessageHistory(room)).thenCallRealMethod();
			store.when(() -> RoomMessageStore.providerContext(org.mockito.ArgumentMatchers.anyList()))
					.thenCallRealMethod();
			room.continueAfterToolExecutionResultsWithRuntimeContext(new HashMap<>(), mixed.getMessageId(), engine,
					insight, SYSTEM, note);
			// the provider runs its search only when our results are all the message holds
			assertEquals(List.of(MessagePartType.SYSTEM, MessagePartType.TOOL_RESULT),
					ours.getParts().stream().map(MessagePart::getType).toList());
			assertTrue(requests.getFirst().toString().contains("srvtoolu_1"));

			// its next response carries the search result; a later batch gets its status again
			var searched = (ResponseMessage) room.getMessages().getLast();
			searched.addPart(new prerna.engine.impl.model.message.ToolResultMessagePart(
					new prerna.engine.impl.model.message.ToolResultPart("srvtoolu_1", "web_search", "[]", null,
							"success", true)));
			var next = calls(room, "c");
			var nextResults = results(room, next, "c");
			room.continueAfterToolExecutionResultsWithRuntimeContext(new HashMap<>(), next.getMessageId(), engine,
					insight, SYSTEM, note);
			assertEquals(note, ((TextMessagePart) nextResults.getParts().getLast()).getText());
			assertFalse(ours.hasTextPart());
		}
	}

	@Test
	void retryOfPendingContinuationDoesNotDuplicateOrRewriteStatus() {
		var room = room();
		var engine = mock(IModelEngine.class);
		var call = calls(room, "a");
		var input = results(room, call, "a");
		when(engine.askRoom(any(), any(), anyMap())).thenThrow(new IllegalStateException("offline provider failure"));
		String note = "[SEMOSS runtime status]\n39 remaining\n[/SEMOSS runtime status]";
		try (var store = mockStatic(RoomMessageStore.class)) {
			store.when(() -> RoomMessageStore.currentMessageHistory(room)).thenCallRealMethod();
			for (int i = 0; i < 2; i++) {
				assertThrows(IllegalStateException.class,
						() -> room.continueAfterToolExecutionResultsWithRuntimeContext(new HashMap<>(),
								call.getMessageId(), engine, insight(), SYSTEM, note));
			}
			assertEquals(1, input.getParts().stream().filter(p -> p instanceof TextMessagePart).count());
			assertEquals(SYSTEM, input.getSystemPrompt());
			assertEquals(note, ((TextMessagePart) input.getParts().getLast()).getText());
		}
	}
}
