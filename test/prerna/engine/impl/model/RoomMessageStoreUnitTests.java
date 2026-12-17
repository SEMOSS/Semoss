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
/*******************************************************************************
 * Copyright 2015 Defense Health Agency (DHA)
 * Licensed under the Apache License, Version 2.0 (the "License");
 ******************************************************************************/
package prerna.engine.impl.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;

import org.javatuples.Pair;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.engine.impl.model.message.AbstractMessage;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.MessageUtils;
import prerna.engine.impl.model.message.ResponseMessage;

class RoomMessageStoreUnitTests {

	private static final String INVALID_PARENT_JSON = "[{\"io\":\"INPUT\",\"messageId\":\"child\",\"parentMessageId\":\"missing\",\"parts\":[]}]";

	@Test
	void loadAllowsMessagesWithInvalidParents() {
		Room room = roomWithId();

		List<AbstractMessage> messages = RoomMessageStore.loadFromPersistedJson(room, INVALID_PARENT_JSON);

		assertEquals(1, messages.size());
		assertEquals("child", messages.get(0).getMessageId());
		assertEquals("missing", messages.get(0).getParentMessageId());
	}

	@Test
	void providerPayloadRejectsMessagesWithInvalidParents() {
		Room room = roomWithId();
		List<AbstractMessage> messages = RoomMessageStore.loadFromPersistedJson(room, INVALID_PARENT_JSON);

		assertThrows(IllegalStateException.class, () -> RoomMessageStore.providerMessageHistory(room, messages));
	}

	@Test
	void reloadedToolCallsKeepIntegerArgumentsInProviderHistory() {
		Room room = roomWithId();
		Map<String, Object> args = Map.of("max_chars", 8000, "offset", 0, "url", "https://example.org/sports");
		ResponseMessage call = ResponseMessage.toolResponse(
				Map.of("id", "fetch", "type", "function", "name", "web_fetch", "arguments", args));
		InputMessage result = InputMessage.toolExecution(room, "fetch", "web_fetch", "Headlines", args, "success",
				false);
		result.setParentMessageId(call.getMessageId());

		String saved = MessageUtils.toJsonArray(List.of(call, result));
		room.setMessages(RoomMessageStore.loadFromPersistedJson(room, saved));
		JsonObject replayed = firstToolArguments(RoomMessageStore.currentMessageHistory(room));

		// Compare the JSON tokens since getAsInt() also accepts 8000.0 and 0.0.
		assertEquals("8000", replayed.get("max_chars").toString());
		assertEquals("0", replayed.get("offset").toString());
	}

	@Test
	void importedToolCallsKeepIntegerAndFractionalArgumentsInProviderHistory() {
		Room room = roomWithId();
		var function = Map.of("name", "lookup", "arguments", "{\"limit\":10,\"threshold\":0.75}");
		var call = Map.of("id", "lookup-1", "type", "function", "function", function);
		var prompt = List.of(Map.of("role", "assistant", "tool_calls", List.of(call)),
				Map.of("role", "tool", "tool_call_id", "lookup-1", "content", "Done"));

		List<AbstractMessage> messages = MessageUtils.convertFullPrompt(prompt, room, null);
		JsonObject replayed = firstToolArguments(RoomMessageStore.providerMessageHistory(room, messages));

		assertEquals("10", replayed.get("limit").toString());
		assertEquals("0.75", replayed.get("threshold").toString());
	}

	@Test
	void persistRejectsMessagesWithInvalidParents() {
		Room room = roomWithId();
		room.setMessages(RoomMessageStore.loadFromPersistedJson(room, INVALID_PARENT_JSON));

		assertThrows(IllegalStateException.class, () -> RoomMessageStore.persist(room, Pair.with("user-id", "NATIVE")));
	}

	@Test
	void providerPayloadUsesTheGuardrailReplacementMessage() {
		Room room = roomWithId();
		InputMessage original = InputMessage.builder(room).withText("api_key=secret").build();
		room.getMessages().add(original);
		original.setFullInputPrompt("api_key=[masked]");

		String payload = RoomMessageStore.messageHistoryWithNewMessage(room, original);

		assertTrue(payload.contains("api_key=[masked]"));
		assertFalse(payload.contains("api_key=secret"));
		assertEquals("api_key=[masked]", original.getFullInputPrompt());
	}

	private static JsonObject firstToolArguments(String history) {
		JsonObject message = JsonParser.parseString(history).getAsJsonArray().get(0).getAsJsonObject();
		JsonObject part = message.getAsJsonArray("parts").get(0).getAsJsonObject();
		return part.getAsJsonObject("toolCall").getAsJsonObject("arguments");
	}

	private static Room roomWithId() {
		Room room = new Room();
		room.setId("room-id");
		return room;
	}
}
