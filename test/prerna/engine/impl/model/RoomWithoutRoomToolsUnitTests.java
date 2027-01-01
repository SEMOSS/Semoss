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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.engine.api.IModelEngine;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.responses.AskStringModelEngineResponse;
import prerna.reactor.agent.mcp.ToolActivityDescription;

class RoomWithoutRoomToolsUnitTests {

	private static final Map<String, Object> ROOM_TOOL = Map.of("name", "ReadFile", "description", "Reads a file",
			"inputSchema", Map.of("type", "object"));

	private static Room room() {
		Room room = spy(new Room());
		room.setId("without-room-tools-test");
		room.setOptionsMap(Map.of());
		room.setMessages(new ArrayList<>());
		doReturn(List.of(ROOM_TOOL)).when(room).getAllToolsJsonForRoom(anyInt(), anyBoolean());
		return room;
	}

	/**
	 * The parameters the model receives for a one-off ask with the given
	 * parameters.
	 */
	private static Map<String, Object> sentFor(Map<String, Object> params) {
		Room room = room();
		IModelEngine engine = mock(IModelEngine.class);
		List<Map<String, Object>> sent = new ArrayList<>();
		when(engine.askRoom(any(), eq(room), anyMap())).thenAnswer(call -> {
			Map<String, Object> modelParams = call.getArgument(2);
			sent.add(modelParams);
			return new AskStringModelEngineResponse("Quarterly Revenue Review", 1, 1);
		});
		InputMessage message = InputMessage.builder(room).withText("Name this room").withParamMap(params).build();
		room.ask(message, engine, null, false);
		assertEquals(1, sent.size());
		return sent.get(0);
	}

	@Test
	void aTitleAskLeavesTheRoomsToolsOff() {
		Map<String, Object> sent = sentFor(Map.of("use_history", false, Room.WITHOUT_ROOM_TOOLS_PARAM, true));
		assertFalse(sent.containsKey("tools"));
		assertFalse(sent.containsKey(Room.WITHOUT_ROOM_TOOLS_PARAM));
	}

	@Test
	void theFlagGivenAsTextAlsoLeavesTheToolsOff() {
		Map<String, Object> sent = sentFor(Map.of("use_history", false, Room.WITHOUT_ROOM_TOOLS_PARAM, "true"));
		assertFalse(sent.containsKey("tools"));
		assertFalse(sent.containsKey(Room.WITHOUT_ROOM_TOOLS_PARAM));
	}

	@Test
	void anOrdinaryOneOffAskStillGetsTheRoomsTools() {
		Map<String, Object> sent = sentFor(Map.of("use_history", false));
		assertEquals(ToolActivityDescription.addToTools(List.of(ROOM_TOOL)), sent.get("tools"));
	}
}
