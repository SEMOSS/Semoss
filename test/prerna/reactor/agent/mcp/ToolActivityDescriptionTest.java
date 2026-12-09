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
package prerna.reactor.agent.mcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.engine.impl.model.message.ResponseMessage;

class ToolActivityDescriptionTest {

	private static Map<String, Object> mcpTool(Map<String, Object> properties) {
		Map<String, Object> schema = new LinkedHashMap<>();
		schema.put("type", "object");
		schema.put("properties", properties);
		Map<String, Object> tool = new LinkedHashMap<>();
		tool.put("name", "eng_search");
		tool.put("inputSchema", schema);
		return tool;
	}

	@Test
	@SuppressWarnings("unchecked")
	void addsArgumentFirstWithoutChangingTheOriginal() {
		Map<String, Object> properties = new LinkedHashMap<>();
		properties.put("query", Map.of("type", "string"));
		Map<String, Object> tool = mcpTool(properties);

		Map<String, Object> copy = ToolActivityDescription.addToTools(List.of(tool)).get(0);

		Map<String, Object> copied = (Map<String, Object>) ((Map<String, Object>) copy.get("inputSchema"))
				.get("properties");
		assertEquals(List.of(ToolActivityDescription.ARGUMENT, "query"), List.copyOf(copied.keySet()));
		assertFalse(properties.containsKey(ToolActivityDescription.ARGUMENT));
		Map<String, Object> schema = (Map<String, Object>) copy.get("inputSchema");
		assertNull(schema.get("required"));
	}

	@Test
	@SuppressWarnings("unchecked")
	void addsToOpenAiFunctionParameters() {
		Map<String, Object> function = new LinkedHashMap<>();
		function.put("name", "f");
		function.put("parameters", Map.of("type", "object", "properties", Map.of()));
		Map<String, Object> tool = new LinkedHashMap<>();
		tool.put("type", "function");
		tool.put("function", function);

		Map<String, Object> copy = ToolActivityDescription.addToTools(List.of(tool)).get(0);
		Map<String, Object> params = (Map<String, Object>) ((Map<String, Object>) copy.get("function"))
				.get("parameters");
		assertTrue(((Map<String, Object>) params.get("properties")).containsKey(ToolActivityDescription.ARGUMENT));
	}

	@Test
	void leavesToolsWithoutSchemaOrWithTheNameAlone() {
		Map<String, Object> server = new LinkedHashMap<>();
		server.put("type", "web_search_20250305");
		server.put("name", "web_search");
		Map<String, Object> declared = mcpTool(
				new LinkedHashMap<>(Map.of(ToolActivityDescription.ARGUMENT, Map.of("type", "integer"))));

		List<Map<String, Object>> copies = ToolActivityDescription.addToTools(List.of(server, declared));
		assertEquals(server, copies.get(0));
		assertEquals(declared, copies.get(1));
	}

	@Test
	void addingTwiceAddsOnce() {
		Map<String, Object> once = ToolActivityDescription.addToTools(List.of(mcpTool(new LinkedHashMap<>())))
				.get(0);
		Map<String, Object> twice = ToolActivityDescription.addToTools(List.of(once)).get(0);
		assertEquals(once, twice);
	}

	@Test
	void extractsFromMapArguments() {
		Map<String, Object> args = new HashMap<>();
		args.put(ToolActivityDescription.ARGUMENT, "  Searching   March invoices ");
		args.put("query", "march");
		Map<String, Object> call = new HashMap<>();
		call.put("name", "eng_search");
		call.put("arguments", args);

		assertEquals("Searching March invoices", ToolActivityDescription.extract(call));
		assertEquals(Map.of("query", "march"), call.get("arguments"));
		assertEquals("Searching March invoices", call.get(ToolActivityDescription.FIELD));
		// a second pass keeps the line
		assertEquals("Searching March invoices", ToolActivityDescription.extract(call));
	}

	@Test
	void extractsFromJsonTextArguments() {
		Map<String, Object> call = new HashMap<>();
		call.put("arguments", "{\"" + ToolActivityDescription.ARGUMENT + "\":\"Reading the guide\",\"id\":3}");

		assertEquals("Reading the guide", ToolActivityDescription.extract(call));
		JsonObject args = JsonParser.parseString((String) call.get("arguments")).getAsJsonObject();
		assertFalse(args.has(ToolActivityDescription.ARGUMENT));
		assertEquals(3, args.get("id").getAsInt());
	}

	@Test
	void blankLineLeavesNoField() {
		Map<String, Object> args = new HashMap<>();
		args.put(ToolActivityDescription.ARGUMENT, "   ");
		Map<String, Object> call = new HashMap<>();
		call.put("arguments", args);

		assertNull(ToolActivityDescription.extract(call));
		assertFalse(call.containsKey(ToolActivityDescription.FIELD));
		assertTrue(((Map<?, ?>) call.get("arguments")).isEmpty());
	}

	@Test
	void longLineIsCut() {
		Map<String, Object> args = new HashMap<>();
		args.put(ToolActivityDescription.ARGUMENT, "x".repeat(500));
		Map<String, Object> call = new HashMap<>();
		call.put("arguments", args);

		assertEquals(ToolActivityDescription.MAX_LENGTH, ToolActivityDescription.extract(call).length());
	}

	@Test
	void stripRemovesFromArguments() {
		Map<String, Object> args = new HashMap<>();
		args.put(ToolActivityDescription.ARGUMENT, "Doing it");
		args.put("a", 1);
		assertEquals("Doing it", ToolActivityDescription.strip(args));
		assertEquals(Map.of("a", 1), args);
		assertNull(ToolActivityDescription.strip(args));
	}

	@Test
	void restoresInHistoryFirst() {
		JsonObject call = JsonParser.parseString(
				"{\"name\":\"t\",\"arguments\":{\"q\":1},\"" + ToolActivityDescription.FIELD + "\":\"Looking\"}")
				.getAsJsonObject();
		ToolActivityDescription.restoreInHistory(call);
		JsonObject args = call.getAsJsonObject("arguments");
		assertEquals(ToolActivityDescription.ARGUMENT, args.keySet().iterator().next());
		assertEquals("Looking", args.get(ToolActivityDescription.ARGUMENT).getAsString());
	}

	@Test
	void restoresInHistoryJsonText() {
		JsonObject call = new JsonObject();
		call.addProperty("arguments", "{\"q\":1}");
		call.addProperty(ToolActivityDescription.FIELD, "Looking");
		ToolActivityDescription.restoreInHistory(call);
		JsonObject args = JsonParser.parseString(call.get("arguments").getAsString()).getAsJsonObject();
		assertEquals("Looking", args.get(ToolActivityDescription.ARGUMENT).getAsString());
	}

	@Test
	void restoreWithoutFieldChangesNothing() {
		JsonObject call = JsonParser.parseString("{\"arguments\":{\"q\":1}}").getAsJsonObject();
		JsonObject before = call.deepCopy();
		ToolActivityDescription.restoreInHistory(call);
		assertEquals(before, call);
	}

	@Test
	void enabledUnlessRoomSaysFalse() {
		assertTrue(ToolActivityDescription.isEnabled(null));
		assertTrue(ToolActivityDescription.isEnabled(Map.of()));
		assertTrue(ToolActivityDescription.isEnabled(Map.of(ToolActivityDescription.ROOM_OPTION, true)));
		assertFalse(ToolActivityDescription.isEnabled(Map.of(ToolActivityDescription.ROOM_OPTION, false)));
		assertFalse(ToolActivityDescription.isEnabled(Map.of(ToolActivityDescription.ROOM_OPTION, "false")));
	}

	@Test
	void enrichmentTakesTheLineOutOfTheArguments() {
		Map<String, Object> args = new HashMap<>();
		args.put(ToolActivityDescription.ARGUMENT, "Searching mail");
		args.put("query", "q");
		Map<String, Object> toolCall = new HashMap<>();
		toolCall.put("name", "unknown_tool");
		toolCall.put("arguments", args);
		ResponseMessage response = ResponseMessage.toolResponse(toolCall);

		MCPUtility.updateToolResponseWithProjectMeta(response, null, Map.of());

		Map<String, Object> enriched = response.getToolResponses().get(0);
		assertEquals("Searching mail", enriched.get(ToolActivityDescription.FIELD));
		assertEquals(Map.of("query", "q"), enriched.get("arguments"));
		assertSame(enriched, response.getToolResponses().get(0));
	}

	@Test
	void toolUiMetadataCanTurnTheLineOff() {
		Map<String, Object> tool = mcpTool(new LinkedHashMap<>());
		tool.put("_meta", Map.of(MCPUtility.SMSS_MCP_UI, Map.of(MCPUtility.UI_SHOW_ACTIVITY_DESCRIPTION, false)));
		assertFalse(ToolActivityDescription.isEnabledForTool(tool));
		assertEquals(tool, ToolActivityDescription.addToTools(List.of(tool)).get(0));

		Map<String, Object> asText = mcpTool(new LinkedHashMap<>());
		asText.put("_meta", Map.of(MCPUtility.SMSS_MCP_UI, Map.of(MCPUtility.UI_SHOW_ACTIVITY_DESCRIPTION, "false")));
		assertFalse(ToolActivityDescription.isEnabledForTool(asText));

		Map<String, Object> on = mcpTool(new LinkedHashMap<>());
		on.put("_meta", Map.of(MCPUtility.SMSS_MCP_UI, Map.of(MCPUtility.UI_SHOW_ACTIVITY_DESCRIPTION, true)));
		assertTrue(ToolActivityDescription.isEnabledForTool(on));
		assertTrue(ToolActivityDescription.isEnabledForTool(mcpTool(new LinkedHashMap<>())));
	}

	@Test
	void uiHintsCarryTheSetting() {
		org.json.JSONObject to = new org.json.JSONObject();
		MCPUtility.copyUiHints(Map.of(MCPUtility.UI_SHOW_ACTIVITY_DESCRIPTION, "false"), to);
		assertFalse(to.getBoolean(MCPUtility.UI_SHOW_ACTIVITY_DESCRIPTION));
		org.json.JSONObject none = new org.json.JSONObject();
		MCPUtility.copyUiHints(Map.of(), none);
		assertFalse(none.has(MCPUtility.UI_SHOW_ACTIVITY_DESCRIPTION));
	}
}
