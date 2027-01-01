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
package prerna.collaboration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.impl.model.Room;
import prerna.io.connector.ConnectorScopeAccess;
import prerna.reactor.agent.a2ui.RenderUIReactor;
import prerna.reactor.agent.a2ui.ShowUIReactor;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.collaboration.WorkShowUIReactor;

class CollaborationAgentToolsUnitTests {

	private static List<Map<String, Object>> allDefinitions() throws Exception {
		Method method = CollaborationAgentTools.class.getDeclaredMethod("definitions", boolean.class, boolean.class,
				boolean.class);
		method.setAccessible(true);
		// each tool copied with string keys; its values are the ones the run
		// returned, so changing a value changes that run's definition
		List<Map<String, Object>> tools = new ArrayList<>();
		for (Object tool : (List<?>) method.invoke(null, true, true, true)) {
			Map<String, Object> definition = new LinkedHashMap<>();
			((Map<?, ?>) tool).forEach((key, value) -> definition.put(String.valueOf(key), value));
			tools.add(definition);
		}
		return tools;
	}

	@Test
	void everyDedicatedToolHasAViewAndItsOwnApprovalSchema() throws Exception {
		List<Map<String, Object>> tools = allDefinitions();
		assertEquals(61, tools.size());
		for (Map<String, Object> value : tools) {
			JSONObject tool = new JSONObject(value);
			JSONObject meta = tool.getJSONObject("_meta");
			String uri = meta.getJSONObject(MCPUtility.SMSS_MCP_UI).getString(MCPUtility.UI_RESOURCE_URI);
			assertTrue(uri.startsWith(MCPUtility.UI_COMPONENT_SCHEME), tool.getString("name"));
			assertTrue(tool.getJSONObject("inputSchema").similar(meta.getJSONObject("SMSS_TOOL_INPUT_SCHEMA")),
					tool.getString("name"));
		}
	}

	@Test
	void existingConnectorAndEmailEditorViewsArePreserved() throws Exception {
		for (Map<String, Object> value : allDefinitions()) {
			JSONObject tool = new JSONObject(value);
			JSONObject ui = tool.getJSONObject("_meta").getJSONObject(MCPUtility.SMSS_MCP_UI);
			switch (tool.getString("name")) {
			case "ListEvents" -> assertEquals("component://calendar/agenda?provider=microsoft",
					ui.getString(MCPUtility.UI_RESOURCE_URI));
			case "ListM365Mail" ->
				assertEquals("component://mail/list?provider=microsoft", ui.getString(MCPUtility.UI_RESOURCE_URI));
			case "EditTopic" ->
				assertEquals("component://collaboration/tool?tool=EditTopic", ui.getString(MCPUtility.UI_RESOURCE_URI));
			default -> {
			}
			}
		}
	}

	@Test
	void orgChartIsAnAutomaticNativeToolOnlyInTheOwnersRootChat() {
		Room room = new Room();
		room.setProjectId(CollaborationUtils.COLLABORATION_PROJECT_ID);
		User user = mock(User.class);
		try (MockedStatic<BrainMemoryUtils> memory = mockStatic(BrainMemoryUtils.class)) {
			JSONObject tool = new JSONObject(CollaborationAgentTools.definitions(room, user, true).stream()
					.filter(t -> "ShowOrgChart".equals(t.get("name"))).findFirst().orElseThrow());
			JSONObject meta = tool.getJSONObject("_meta");
			assertEquals("WorkShowOrgChart", meta.getString(MCPUtility.SMSS_FUNCTION_NAME));
			assertEquals(MCPUtility.MCPExecution.AUTO.getValue(), meta.getString(MCPUtility.SMSS_MCP_EXECUTION));
			assertEquals("org-chart", meta.getJSONObject(MCPUtility.SMSS_MCP_UI).getString(MCPUtility.UI_COMPONENT));
			assertEquals("inline", meta.getJSONObject(MCPUtility.SMSS_MCP_UI).getString(MCPUtility.UI_DISPLAY_LOCATION));
			assertTrue(CollaborationAgentTools.definitions(room, user, false).stream()
					.noneMatch(t -> "ShowOrgChart".equals(t.get("name"))));
			room.setOptionsMap(Map.of(CollaborationUtils.ROOM_OPTION_ROUTINE, true));
			assertTrue(CollaborationAgentTools.definitions(room, user, true).stream()
					.noneMatch(t -> "ShowOrgChart".equals(t.get("name"))));
		}
	}

	@Test
	void executiveAssistantOnlyReadsMailAndStyleAndSavesNativeReplies() {
		Room room = new Room();
		room.setOptionsMap(Map.of(CollaborationUtils.ROOM_OPTION_ROUTINE, true,
				CollaborationUtils.ROOM_OPTION_ROUTINE_DELIVERY, WorkExecutiveEmailRoutine.DELIVERY));
		List<Map<String, Object>> tools = CollaborationAgentTools.definitions(room, mock(User.class), true);
		assertEquals(List.of("ListM365Mail", "GetWritingStyle", "SaveReplyDraft"),
				tools.stream().map(tool -> tool.get("name")).toList());
		for (Map<String, Object> tool : tools) {
			assertTrue(WorkExecutiveEmailRoutine.allowsTool(room, (String) tool.get("name")));
			assertFalse(((Map<?, ?>) tool.get("_meta")).containsKey(MCPUtility.SMSS_MCP_DEFERRED));
		}
		for (String name : List.of("SaveDraft", "ComposeEmail", "ExecutePythonCode", "SpawnAgent")) {
			assertFalse(WorkExecutiveEmailRoutine.allowsTool(room, name));
		}
		String prompt = CollaborationPrompts.routinePrompt(WorkExecutiveEmailRoutine.DELIVERY);
		assertTrue(prompt.contains("SaveReplyDraft"));
		assertTrue(prompt.contains("Nothing is sent"));
		assertFalse(prompt.contains("SaveDraft"));

		room.setOptionsMap(Map.of(CollaborationUtils.ROOM_OPTION_ROUTINE, true,
				CollaborationUtils.ROOM_OPTION_ROUTINE_DELIVERY, WorkExecutiveEmailRoutine.DELIVERY,
				CollaborationUtils.ROOM_OPTION_ROUTINE_HANDED_OVER, true));
		assertFalse(WorkExecutiveEmailRoutine.allowsTool(room, "SaveReplyDraft"));
		assertTrue(WorkExecutiveEmailRoutine.allowsTool(room, "SearchMail"));

		room.setOptionsMap(Map.of(CollaborationUtils.ROOM_OPTION_ROUTINE, true));
		assertFalse(WorkExecutiveEmailRoutine.allowsTool(room, "SaveReplyDraft"));
		assertTrue(WorkExecutiveEmailRoutine.allowsTool(room, "SaveDraft"));
		assertTrue(CollaborationAgentTools.definitions(room, null, true).stream()
				.noneMatch(tool -> "SaveReplyDraft".equals(tool.get("name"))));
	}

	@Test
	void changingRoutinePreferencesWaitsForTheOwnerSoAnUnattendedRoutineNeverGetsIt() throws Exception {
		for (Map<String, Object> value : allDefinitions()) {
			JSONObject tool = new JSONObject(value);
			if ("SetRoutinePreferences".equals(tool.getString("name"))) {
				assertEquals(MCPUtility.MCPExecution.ASK.getValue(),
						tool.getJSONObject("_meta").getString(MCPUtility.SMSS_MCP_EXECUTION));
				assertEquals(WorkRoutinePreferences.ROUTINE_IDS, tool.getJSONObject("inputSchema")
						.getJSONObject("properties").getJSONObject("routine").getJSONArray("enum").toList());
				return;
			}
		}
		throw new AssertionError("SetRoutinePreferences is not a collaboration tool");
	}

	@Test
	void createRoutineDescribesSkillsAsAnArrayOfIds() throws Exception {
		JSONObject tool = new JSONObject(allDefinitions().stream()
				.filter(value -> "CreateRoutine".equals(value.get("name"))).findFirst().orElseThrow());
		JSONObject skills = tool.getJSONObject("inputSchema").getJSONObject("properties").getJSONObject("skills");
		assertEquals("array", skills.getString("type"));
		assertEquals("string", skills.getJSONObject("items").getString("type"));
		assertTrue(skills.getString("description").contains("do not pass skill objects"));
		assertTrue(skills.getString("description").contains("Existing skills are kept"));
		assertEquals("WorkSaveChatCustomRoutine",
				tool.getJSONObject("_meta").getString(MCPUtility.SMSS_FUNCTION_NAME));
		assertTrue(tool.getJSONObject("inputSchema")
				.similar(tool.getJSONObject("_meta").getJSONObject("SMSS_TOOL_INPUT_SCHEMA")));
	}

	@Test
	void interactiveAndRenderedInterfacesUseTheOwnerChat() throws Exception {
		JSONObject showUi = allDefinitions().stream().map(JSONObject::new)
				.filter(value -> "ShowUI".equals(value.getString("name"))).findFirst().orElseThrow();
		JSONObject showMeta = showUi.getJSONObject("_meta");
		assertEquals("ask", showMeta.getString(MCPUtility.SMSS_MCP_EXECUTION));
		assertEquals(ShowUIReactor.UI_RESOURCE_URI,
				showMeta.getJSONObject(MCPUtility.SMSS_MCP_UI).getString(MCPUtility.UI_RESOURCE_URI));
		assertEquals("inline", showMeta.getJSONObject(MCPUtility.SMSS_MCP_UI).getString(MCPUtility.UI_DISPLAY_LOCATION));
		assertEquals("array", showUi.getJSONObject("inputSchema").getJSONObject("properties")
				.getJSONObject("messages").getString("type"));

		JSONObject renderUi = allDefinitions().stream().map(JSONObject::new)
				.filter(value -> "RenderUI".equals(value.getString("name"))).findFirst().orElseThrow();
		JSONObject renderMeta = renderUi.getJSONObject("_meta");
		assertEquals("auto", renderMeta.getString(MCPUtility.SMSS_MCP_EXECUTION));
		assertEquals(RenderUIReactor.UI_RESOURCE_URI,
				renderMeta.getJSONObject(MCPUtility.SMSS_MCP_UI).getString(MCPUtility.UI_RESOURCE_URI));
		// A visual summary opens beside the chat, not inline in it
		assertEquals("sidebar",
				renderMeta.getJSONObject(MCPUtility.SMSS_MCP_UI).getString(MCPUtility.UI_DISPLAY_LOCATION));

		Method definitions = CollaborationAgentTools.class.getDeclaredMethod("definitions", boolean.class,
				boolean.class, boolean.class);
		definitions.setAccessible(true);
		Object withoutChat = definitions.invoke(null, true, false, true);
		assertTrue(withoutChat instanceof List<?>);
		assertTrue(((List<?>) withoutChat).stream().noneMatch(value -> value instanceof Map<?, ?> map
				&& ("ShowUI".equals(map.get("name")) || "RenderUI".equals(map.get("name")))));

		org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
				() -> new WorkShowUIReactor().execute());
	}

	@Test
	void readingAMeetingTranscriptIsOfferedOnlyWhereTheSignInAsksForItsScope() throws Exception {
		// nothing in this test asks for the scope, as on a deployment whose
		// organization has not consented to it
		assertTrue(allDefinitions().stream().noneMatch(tool -> "GetMeetingTranscript".equals(tool.get("name"))));

		try (MockedStatic<ConnectorScopeAccess> scopes = mockStatic(ConnectorScopeAccess.class)) {
			scopes.when(() -> ConnectorScopeAccess.requestsAnyScope(AuthProvider.MICROSOFT,
					List.of("OnlineMeetingTranscript.Read.All"))).thenReturn(true);
			List<Map<String, Object>> tools = allDefinitions();
			assertEquals(62, tools.size());
			JSONObject tool = new JSONObject(tools.stream()
					.filter(value -> "GetMeetingTranscript".equals(value.get("name"))).findFirst().orElseThrow());
			// a read, so it runs without waiting for the owner and a routine keeps it
			assertEquals(MCPUtility.MCPExecution.AUTO.getValue(),
					tool.getJSONObject("_meta").getString(MCPUtility.SMSS_MCP_EXECUTION));
			assertEquals("Id of the event, as returned by ListEvents.", tool.getJSONObject("inputSchema")
					.getJSONObject("properties").getJSONObject("id").getString("description"));
		}
	}

	@Test
	void definitionsDoNotShareMutableApprovalSchemasBetweenRuns() throws Exception {
		List<Map<String, Object>> first = allDefinitions();
		Map<?, ?> meta = (Map<?, ?>) first.getFirst().get("_meta");
		Map<?, ?> schema = (Map<?, ?>) meta.get("SMSS_TOOL_INPUT_SCHEMA");
		schema.clear();
		JSONObject second = new JSONObject(allDefinitions().getFirst());
		assertTrue(second.getJSONObject("inputSchema")
				.similar(second.getJSONObject("_meta").getJSONObject("SMSS_TOOL_INPUT_SCHEMA")));
	}
}
