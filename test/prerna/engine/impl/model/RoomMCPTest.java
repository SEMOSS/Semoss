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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import com.google.gson.Gson;

import prerna.auth.User;
import prerna.collaboration.CollaborationUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.agent.subagent.AgentSubAgentRegistry;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ValueUtils;

class RoomMCPTest {

	@TempDir
	Path tempDir;

	@Test
	void webSearchFollowsTheDeploymentAndTheMainTwinWithoutChangingRoomOptions() {
		Room room = new Room();
		room.setProjectId(CollaborationUtils.COLLABORATION_PROJECT_ID);
		IProject images = mock(IProject.class);
		IProject web = mock(IProject.class);
		when(images.getMCPTools()).thenAnswer(call -> new JSONObject("""
				{"tools":[{"name":"image_search"}]}
				"""));
		when(web.getMCPTools()).thenAnswer(call -> new JSONObject("""
				{"tools":[{"name":"web_search"},{"name":"web_fetch"}]}
				"""));
		try (var utility = mockStatic(Utility.class); var workspaces = mockStatic(ModelInferenceLogsUtils.class)) {
			utility.when(() -> Utility.getEngine(Constants.MCP_PIXABAY)).thenReturn(images);
			utility.when(() -> Utility.getEngine(Constants.MCP_WEB_SEARCH)).thenReturn(web);
			// An existing chat can use the default agent without a stored workspace.
			List<String> ordinary = List.of("image_search");
			List<String> withWeb = List.of("image_search", "web_search", "web_fetch");
			assertEquals(ordinary, toolNames(room));
			utility.when(Utility::isWebSearchEnabled).thenReturn(true);
			assertEquals(withWeb, toolNames(room));
			assertTrue(room.getOptionsMap().isEmpty());

			room.getOptionsMap().put("workspace", Map.of("workspace_id", Constants.AGENT_COLLABORATION));
			assertEquals(withWeb, toolNames(room));
			room.getOptionsMap().put("mcp", List.of(Map.of("id", Constants.MCP_WEB_SEARCH)));
			assertEquals(List.of("web_search", "web_fetch", "image_search"), toolNames(room));
			utility.when(Utility::isWebSearchEnabled).thenReturn(false);
			assertEquals(ordinary, toolNames(room));
			utility.when(Utility::isWebSearchEnabled).thenReturn(true);
			room.getOptionsMap().remove("mcp");

			room.getOptionsMap().put(CollaborationUtils.ROOM_OPTION_ROUTINE, true);
			assertEquals(ordinary, toolNames(room));
			room.getOptionsMap().put(CollaborationUtils.ROOM_OPTION_ROUTINE_HANDED_OVER, true);
			assertEquals(withWeb, toolNames(room));
			room.getOptionsMap().put(AgentSubAgentRegistry.ROOM_OPTION_PARENT_ROOM_ID, "parent");
			assertEquals(ordinary, toolNames(room));
			room.getOptionsMap().clear();
			room.getOptionsMap().put("workspace", Map.of("workspace_id", "shared-twin"));
			assertEquals(ordinary, toolNames(room));
			room.getOptionsMap().put("workspace", "other-agent");
			assertEquals(ordinary, toolNames(room));
		}
	}

	@Test
	void onlyTheMainTwinLoadsThemeAppToolsWithoutSavingThemOnTheRoom() {
		Room room = new Room();
		room.setProjectId(CollaborationUtils.COLLABORATION_PROJECT_ID);
		Insight insight = mock(Insight.class);
		User owner = mock(User.class);
		when(insight.getUser()).thenReturn(owner);
		room.setInsight(insight);
		IProject images = mock(IProject.class);
		IProject app = mock(IProject.class);
		when(images.getMCPTools()).thenAnswer(call -> new JSONObject("""
				{"tools":[{"name":"image_search"}]}
				"""));
		when(app.getMCPTools()).thenAnswer(call -> new JSONObject("""
				{"tools":[{"name":"find_invoice"}]}
				"""));
		try (var utility = mockStatic(Utility.class); var workspaces = mockStatic(ModelInferenceLogsUtils.class);
				var collaboration = mockStatic(CollaborationUtils.class, CALLS_REAL_METHODS)) {
			utility.when(() -> Utility.getEngine(Constants.MCP_PIXABAY)).thenReturn(images);
			utility.when(() -> Utility.getEngine("billing-app")).thenReturn(app);
			collaboration.when(() -> CollaborationUtils.mainTwinMcpApps(owner))
					.thenReturn(List.of(Map.of("id", "billing-app", "name", "Billing", "type", "PROJECT")));

			List<String> ordinary = List.of("image_search");
			List<String> withApp = List.of("image_search", "find_invoice");
			assertEquals(withApp, toolNames(room));
			assertTrue(room.getOptionsMap().isEmpty());
			room.getOptionsMap().put("workspace", Map.of("workspace_id", Constants.AGENT_COLLABORATION));
			room.getOptionsMap().put("mcp", List.of(Map.of("id", "billing-app")));
			assertEquals(List.of("find_invoice", "image_search"), toolNames(room));
			room.getOptionsMap().remove("mcp");

			room.getOptionsMap().put(CollaborationUtils.ROOM_OPTION_ROUTINE, true);
			assertEquals(ordinary, toolNames(room));
			room.getOptionsMap().put(CollaborationUtils.ROOM_OPTION_ROUTINE_HANDED_OVER, true);
			assertEquals(withApp, toolNames(room));
			room.getOptionsMap().put(AgentSubAgentRegistry.ROOM_OPTION_PARENT_ROOM_ID, "parent");
			assertEquals(ordinary, toolNames(room));
			room.getOptionsMap().clear();
			room.getOptionsMap().put("workspace", Map.of("workspace_id", "shared-twin"));
			assertEquals(ordinary, toolNames(room));

			// Removing the app from the theme takes effect in the same chat.
			room.getOptionsMap().clear();
			collaboration.when(() -> CollaborationUtils.mainTwinMcpApps(owner)).thenReturn(List.of());
			assertEquals(ordinary, toolNames(room));
		}
	}

	private List<String> toolNames(Room room) {
		return room.getAllToolsJsonForRoom().stream()
				.map(tool -> room.resolveOriginalToolName((String) tool.get("name"))).toList();
	}

	/**
	 * A room playback tool executes against the room's own virtual toolbox while
	 * its sidebar UI is served from the deployed web app. The UI identity now
	 * travels in {@code SMSS_MCP_UI.resourceURI} as a {@code system://} URI, so no
	 * project id has to be stamped onto the tool to build an iframe URL.
	 */
	@Test
	void enrichesRoomToolWithInsightExecutionAndSystemAppUi() throws Exception {
		String roomId = "room-mcp-test";
		Path roomFolder = tempDir.resolve("room").resolve(roomId);
		Path mcpDir = roomFolder.resolve("mcp");
		Files.createDirectories(mcpDir);
		Files.writeString(mcpDir.resolve("pixel_mcp.json"), """
				{
				  "tools": [{
				    "name": "play_checkout",
				    "title": "Play checkout",
				    "description": "Replay checkout",
				    "inputSchema": {"type": "object", "properties": {}},
				    "_meta": {
				      "SMSS_ENGINE_ID": "a-stale-engine-id",
				      "SMSS_FUNCTION_NAME": "PlayPlaywrightSocketsRoomRecording",
				      "SMSS_MCP_EXECUTION": "ask",
				      "SMSS_MCP_UI": {
				        "displayLocation": "sidebar",
				        "resourceURI": "system://browser-automation/"
				      }
				    }
				  }]
				}
				""");

		Map<String, Object> options = Map.of("mcp", List.of(Map.of("type", MCPUtility.ROOM_MCP_TYPE, "id",
				MCPUtility.ROOM_MCP_ID, "name", MCPUtility.ROOM_MCP_NAME)));
		Timestamp now = Timestamp.from(Instant.now());
		Room room;
		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			utility.when(Utility::getBaseFolder).thenReturn(tempDir.toString());
			room = new Room(roomId, "user", "NATIVE", "Room", null, null, null, true, now, now, "[]", false,
					new Gson().toJson(options), null, null);
		}

		List<Map<String, Object>> tools = room.getAllToolsJsonForRoom(Integer.MAX_VALUE);
		assertEquals(1, tools.size());
		String llmName = String.valueOf(tools.get(0).get("name"));
		Map<String, Object> lookup = room.getToolLookupByLLMName().get(llmName);
		assertTrue(lookup.containsKey("_meta"));
		Map<String, Object> meta = ValueUtils.toStringKeyMap(lookup.get("_meta"));

		// The fixture declares a wrong SMSS_ENGINE_ID on purpose: the room replaces it,
		// so a generator never has to write it.
		assertEquals(MCPUtility.ROOM_MCP_ID, meta.get(MCPUtility.SMSS_ENGINE_ID));
		assertEquals("play_checkout", meta.get(MCPUtility.SMSS_ORIGINAL_TOOL_NAME));
		assertEquals("PlayPlaywrightSocketsRoomRecording", meta.get(MCPUtility.SMSS_FUNCTION_NAME));

		assertNull(meta.get(MCPUtility.SMSS_PROJECT_ID));

		// the system app URI survives the engine/tool meta merge intact
		Map<String, Object> ui = ValueUtils.toStringKeyMap(meta.get(MCPUtility.SMSS_MCP_UI));
		assertEquals("system://browser-automation/", ui.get(MCPUtility.UI_RESOURCE_URI));
	}

	/**
	 * The aliasing applied when tools are shown to the model is only half
	 * reversible by string work: the engine id prefix can be stripped, but a name
	 * truncated to a provider limit cannot be rebuilt. The room keeps the real name
	 * in its lookup map, so resolving through the room returns it exactly.
	 */
	@Test
	void resolvesTruncatedAliasBackToTheOriginalToolName() throws Exception {
		String roomId = "room-alias-test";
		Path mcpDir = tempDir.resolve("room").resolve(roomId).resolve("mcp");
		Files.createDirectories(mcpDir);
		Files.writeString(mcpDir.resolve("pixel_mcp.json"), """
				{
				  "tools": [{
				    "name": "play_a_recording_title_long_enough_to_be_cut_by_the_limit",
				    "inputSchema": {"type": "object", "properties": {}},
				    "_meta": {"SMSS_FUNCTION_NAME": "PlayPlaywrightSocketsRoomRecording"}
				  }]
				}
				""");

		Map<String, Object> options = Map.of("mcp", List.of(Map.of("type", MCPUtility.ROOM_MCP_TYPE, "id",
				MCPUtility.ROOM_MCP_ID, "name", MCPUtility.ROOM_MCP_NAME)));
		Timestamp now = Timestamp.from(Instant.now());
		Room room;
		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			utility.when(Utility::getBaseFolder).thenReturn(tempDir.toString());
			room = new Room(roomId, "user", "NATIVE", "Room", null, null, null, true, now, now, "[]", false,
					new Gson().toJson(options), null, null);
		}

		// 64 is the OpenAI/Azure cap, the only setting that truncates today
		List<Map<String, Object>> tools = room.getAllToolsJsonForRoom(64);
		String aliasedName = String.valueOf(tools.get(0).get("name"));

		// the alias really is a lossy shortening, not just a prefixed name
		assertTrue(aliasedName.length() <= 64);
		assertNotEquals("play_a_recording_title_long_enough_to_be_cut_by_the_limit", aliasedName);

		assertEquals("play_a_recording_title_long_enough_to_be_cut_by_the_limit",
				room.resolveOriginalToolName(aliasedName));
	}

	@Test
	void modelAliasesStayDistinctWhenReplacingPunctuationOrTruncatingNames() {
		Room room = new Room();
		String id = "12345678-1234-1234-1234-123456789abc";
		room.getOptionsMap().put("mcp", List.of(Map.of("id", id)));
		IProject project = mock(IProject.class);
		List<String> names = List.of("graph.context", "graph_context", "graph:context", "find-by-id",
				"graph.search.with_a_very_long_common_prefix_to_exceed_the_limit.one",
				"graph.search.with_a_very_long_common_prefix_to_exceed_the_limit.two");
		when(project.getMCPTools()).thenAnswer(call -> new JSONObject()
				.put("tools", names.stream().map(name -> Map.of("name", name)).toList()));
		try (var utility = mockStatic(Utility.class)) {
			utility.when(() -> Utility.getEngine(id)).thenReturn(project);
			for (int limit : List.of(64, Integer.MAX_VALUE)) {
				List<Map<String, Object>> tools = room.getAllToolsJsonForRoom(limit);
				assertEquals(names.size(), room.getToolLookupByLLMName().size());
				assertEquals("a" + id + "_graph_context", tools.get(1).get("name"));
				assertEquals("a" + id + "_find-by-id", tools.get(3).get("name"));
				for (int i = 0; i < names.size(); i++) {
					String alias = (String) tools.get(i).get("name");
					assertTrue(alias.matches("[a-zA-Z0-9_-]+") && alias.length() <= limit, alias);
					assertEquals(names.get(i), room.resolveOriginalToolName(alias));
				}
			}
			for (var tool : room.getAllToolsJsonForRoom(Integer.MAX_VALUE, true)) {
				assertTrue(((String) tool.get("name")).matches("[a-zA-Z0-9_]+"));
			}
		}
	}

	@Test
	void shortenedAliasesCannotOverwriteAnotherProjectsTool() {
		Room room = new Room();
		String first = "12345678-aaaa-1234-1234-123456789abc";
		String second = "12345678-bbbb-1234-1234-123456789abc";
		room.getOptionsMap().put("mcp", List.of(Map.of("id", first), Map.of("id", second)));
		try (var utility = mockStatic(Utility.class)) {
			for (String id : List.of(first, second)) {
				IProject project = mock(IProject.class);
				when(project.getMCPTools()).thenAnswer(call -> new JSONObject()
						.put("_meta", Map.of(MCPUtility.SMSS_ENGINE_ID, id))
						.put("tools", List.of(Map.of("name", "graph.context"))));
				utility.when(() -> Utility.getEngine(id)).thenReturn(project);
			}
			var tools = room.getAllToolsJsonForRoom(24);
			assertEquals(2, tools.size());
			assertNotEquals(tools.getFirst().get("name"), tools.getLast().get("name"));
			for (int i = 0; i < tools.size(); i++) {
				String name = (String) tools.get(i).get("name");
				assertTrue(name.length() <= 24);
				var meta = (Map<?, ?>) room.getToolLookupByLLMName().get(name).get("_meta");
				assertEquals(i == 0 ? first : second, meta.get(MCPUtility.SMSS_ENGINE_ID));
				assertEquals("graph.context", room.resolveOriginalToolName(name));
			}
		}
	}

	@Test
	void resolveOriginalToolNamePassesThroughWhatItDoesNotKnow() throws Exception {
		String roomId = "room-alias-passthrough";
		Path mcpDir = tempDir.resolve("room").resolve(roomId).resolve("mcp");
		Files.createDirectories(mcpDir);
		Files.writeString(mcpDir.resolve("pixel_mcp.json"), """
				{"tools": []}
				""");

		Timestamp now = Timestamp.from(Instant.now());
		Room room;
		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			utility.when(Utility::getBaseFolder).thenReturn(tempDir.toString());
			room = new Room(roomId, "user", "NATIVE", "Room", null, null, null, true, now, now, "[]", false,
					new Gson().toJson(Map.of()), null, null);
		}

		// nothing in the map, so callers keep whatever they were given and fall back
		assertEquals("something_unmapped", room.resolveOriginalToolName("something_unmapped"));
		assertEquals("", room.resolveOriginalToolName(""));
		assertEquals(null, room.resolveOriginalToolName(null));
	}
}
