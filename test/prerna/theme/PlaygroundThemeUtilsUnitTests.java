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
package prerna.theme;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.gson.JsonParser;

import prerna.engine.api.IRDBMSEngine;
import prerna.reactor.agent.runtime.PreChatContext;
import prerna.util.SystemEngineRegistry;

class PlaygroundThemeUtilsUnitTests {

	@Test
	void readsPreChatTool() {
		PreChatContext.Spec spec = PlaygroundThemeUtils.parsePreChatTool(JsonParser.parseString(
				"{\"toolboxId\":\"ecu\",\"tool\":\"GetRoomResources\",\"args\":{\"mode\":\"brief\"},\"maxChars\":500}"),
				JsonParser.parseString("[{\"id\":\"other\"}]"));
		assertEquals(List.of("ecu"), spec.toolboxIds());
		assertEquals("GetRoomResources", spec.tool());
		assertEquals(Map.of("mode", "brief"), spec.args());
		assertEquals(500, spec.maxChars());
	}

	@Test
	void fallsBackToThemeDefaultTools() {
		PreChatContext.Spec spec = PlaygroundThemeUtils.parsePreChatTool(
				JsonParser.parseString("{\"tool\":\"GetRoomResources\"}"),
				JsonParser.parseString(
						"[{\"type\":\"PROJECT\",\"id\":\"ecu\",\"name\":\"ECU\"},{\"id\":\" \"},\"bad\",{\"id\":\"other\"}]"));
		assertEquals(List.of("ecu", "other"), spec.toolboxIds());
		assertEquals("GetRoomResources", spec.tool());
	}

	@Test
	void ignoresIncompleteOrMalformedPreChatTool() {
		assertNull(PlaygroundThemeUtils.parsePreChatTool(null, null));
		assertNull(PlaygroundThemeUtils.parsePreChatTool(JsonParser.parseString("\"GetRoomResources\""), null));
		assertNull(PlaygroundThemeUtils.parsePreChatTool(JsonParser.parseString("{\"tool\":\"GetRoomResources\"}"), null));
		PreChatContext.Spec spec = PlaygroundThemeUtils.parsePreChatTool(JsonParser.parseString(
				"{\"toolboxId\":\"ecu\",\"tool\":\"T\",\"args\":[1],\"maxChars\":\"big\"}"), null);
		assertEquals(Map.of(), spec.args());
		assertEquals(PreChatContext.DEFAULT_MAX_CHARS, spec.maxChars());
	}
	/** Loads {@code themeMap} as the active theme's map into the cache. */
	private static void activate(String themeMap) {
		try (var registry = mockStatic(SystemEngineRegistry.class); var admin = mockStatic(AdminThemeUtils.class)) {
			registry.when(SystemEngineRegistry::getThemesDb).thenReturn(mock(IRDBMSEngine.class));
			admin.when(AdminThemeUtils::getActiveAdminTheme).thenReturn(Map.of("THEME_MAP", themeMap));
			PlaygroundThemeUtils.refreshCacheFromActiveTheme();
		}
	}

	@Test
	void readsTheServerSettingsFromTheVersion3ChatGroup() {
		activate("""
				{"version":3,"playground":{"chat":{
				  "globalSystemPrompt":"  Be brief.  ","systemPromptVars":{"DATE":"Date();","EMPTY":" ","NESTED":{}},
				  "hideSystemMessages":true,"preChatTool":{"tool":"GetRoomResources"},
				  "defaultTools":[{"type":"PROJECT","id":"ecu","name":"ECU"}]
				}}}
				""");
		assertEquals("Be brief.", PlaygroundThemeUtils.getPlaygroundGlobalSystemPrompt());
		assertEquals(Map.of("DATE", "Date();"), PlaygroundThemeUtils.getPlaygroundSystemPromptVars());
		assertTrue(PlaygroundThemeUtils.hidePlaygroundSystemMessages());
		assertEquals(List.of("ecu"), PlaygroundThemeUtils.getPlaygroundPreChatTool().toolboxIds());
	}

	@Test
	void ignoresTheVersion1PlaygroundKeys() {
		activate("""
				{"playground":{"globalSystemPrompt":"Old","systemPromptVars":{"DATE":"Date();"},
				  "hide_system_messages":true,"preChatTool":{"toolboxId":"ecu","tool":"T"}}}
				""");
		assertNull(PlaygroundThemeUtils.getPlaygroundGlobalSystemPrompt());
		assertEquals(Map.of(), PlaygroundThemeUtils.getPlaygroundSystemPromptVars());
		assertFalse(PlaygroundThemeUtils.hidePlaygroundSystemMessages());
		assertNull(PlaygroundThemeUtils.getPlaygroundPreChatTool());
	}
}
