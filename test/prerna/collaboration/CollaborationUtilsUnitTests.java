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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.javatuples.Pair;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import com.google.gson.Gson;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.message.AgentRunMessageContext;
import prerna.engine.impl.model.message.InputMessage;
import prerna.playground.PlaygroundUtils;
import prerna.theme.AdminThemeUtils;

class CollaborationUtilsUnitTests {

	private static Room room(String projectId, Map<String, Object> options) {
		Room room = new Room();
		room.setProjectId(projectId);
		room.setOptionsMap(new HashMap<>(options));
		return room;
	}

	private static Room collaboration(Map<String, Object> options) {
		return room(CollaborationUtils.COLLABORATION_PROJECT_ID, options);
	}

	@Test
	void theThemeCachesOnlyAppIdsAndResolvesVisibleMcpAppsForEachUserInOrder() {
		String theme = """
				{"version":3,"collaboration":{"brand":{"name":"DWork"},"digitalTwinMcpAppIds":[
				  " travel ",null,12,true,{},["nested"],"","travel","__room__",
				  "web-search","pixabay","reactor-help","hidden","billing"
				]}}
				""";
		User owner = mock(User.class);
		User other = mock(User.class);
		List<String> ids = List.of("travel", "hidden", "billing");
		CollaborationBrand.refresh();
		try (var themes = mockStatic(AdminThemeUtils.class); var projects = mockStatic(SecurityProjectUtils.class)) {
			themes.when(AdminThemeUtils::getActiveAdminTheme)
					.thenReturn(Map.of("ADMIN_THEME__THEME_MAP", new Gson().toJson(theme)));
			assertEquals(ids, CollaborationBrand.digitalTwinMcpAppIds());
			assertEquals("DWork", CollaborationBrand.name());
			assertFalse(CollaborationBrand.asInputs().containsKey("digitalTwinMcpAppIds"));
			projects.when(() -> SecurityProjectUtils.getUserProjectList(owner, List.of("CODE", "BLOCKS"), ids, false,
					Map.of("tag", List.of("MCP")), null, null, null, null))
					.thenReturn(List.of(Map.of("project_id", "billing", "project_name", "Billing"),
							Map.of("project_id", "travel", "project_name", "Trips", "project_display_name", "Travel desk")));
			assertEquals(List.of(Map.of("id", "travel", "name", "Travel desk", "type", "PROJECT"),
					Map.of("id", "billing", "name", "Billing", "type", "PROJECT")),
					CollaborationUtils.mainTwinMcpApps(owner));
			assertTrue(CollaborationUtils.mainTwinMcpApps(other).isEmpty());
			assertTrue(CollaborationUtils.mainTwinMcpApps(null).isEmpty());
			projects.when(() -> SecurityProjectUtils.getUserProjectList(owner, List.of("CODE", "BLOCKS"), ids, false,
					Map.of("tag", List.of("MCP")), null, null, null, null))
					.thenThrow(new IllegalStateException("Catalog unavailable"));
			assertTrue(CollaborationUtils.mainTwinMcpApps(owner).isEmpty());
		} finally {
			CollaborationBrand.refresh();
		}
	}

	@Test
	void theBrandReadsTheVersion3NameDraftFolderAndEmailStyling() {
		String theme = """
				{"version":3,"collaboration":{"brand":{"name":"Acme.Work"},"email":{
				  "draftFolderName":"Acme drafts","header":"Acme","headerAccent":"A","preparedBy":"Prepared by Acme",
				  "font":"Georgia, serif","accent":"#FF6600","link":"url(javascript:alert(1))","text":""
				}}}
				""";
		CollaborationBrand.refresh();
		try (var themes = mockStatic(AdminThemeUtils.class)) {
			themes.when(AdminThemeUtils::getActiveAdminTheme).thenReturn(Map.of("THEME_MAP", theme));
			assertEquals("Acme.Work", CollaborationBrand.name());
			assertEquals("Acme drafts", CollaborationBrand.draftFolderName());
			// an unsafe colour and a blank one keep the routines' neutral default
			assertEquals(Map.of("header", "Acme", "headerAccent", "A", "preparedBy", "Prepared by Acme", "font",
					"Georgia, serif", "accent", "#FF6600"), CollaborationBrand.asInputs().get("email"));

			// the version 1 keys are no longer read
			themes.when(AdminThemeUtils::getActiveAdminTheme).thenReturn(Map.of("THEME_MAP",
					"{\"collaboration\":{\"name\":\"Old\",\"draftFolderName\":\"Old drafts\"}}"));
			CollaborationBrand.refresh();
			assertEquals(CollaborationBrand.DEFAULT_NAME, CollaborationBrand.name());
			assertEquals(CollaborationBrand.DEFAULT_NAME + " drafts", CollaborationBrand.draftFolderName());
		} finally {
			CollaborationBrand.refresh();
		}
	}

	@Test
	void emptyOrMalformedDefaultsNeverQueryTheWholeCatalog() {
		User user = mock(User.class);
		try (var themes = mockStatic(AdminThemeUtils.class); var projects = mockStatic(SecurityProjectUtils.class)) {
			for (String theme : List.of("{}", "broken", """
					{"version":3,"collaboration":{"digitalTwinMcpAppIds":"billing"}}
					""", """
					{"version":3,"collaboration":{"digitalTwinMcpAppIds":[]}}
					""")) {
				themes.when(AdminThemeUtils::getActiveAdminTheme).thenReturn(Map.of("THEME_MAP", theme));
				CollaborationBrand.refresh();
				assertTrue(CollaborationUtils.mainTwinMcpApps(user).isEmpty());
			}
			projects.verifyNoInteractions();
		} finally {
			CollaborationBrand.refresh();
		}
	}

	@Test
	void aHomeChatIsTheOwnersAssistantWithNoThread() {
		Room home = collaboration(Map.of("modelId", "m-1"));
		assertTrue(CollaborationUtils.isAssistantRoom(home));
		assertNull(CollaborationUtils.threadIdOf(home));
	}

	@Test
	void aRoomOpenedFromAThreadNamesItsThread() {
		Room opened = collaboration(Map.of(CollaborationUtils.ROOM_OPTION_SOURCE,
				Map.of("version", 1, "threadId", "th-1", "channel", "email")));
		assertTrue(CollaborationUtils.isAssistantRoom(opened));
		assertEquals("th-1", CollaborationUtils.threadIdOf(opened));
	}

	@Test
	void anOlderWorkThreadRoomStillNamesItsThread() {
		Room older = collaboration(Map.of(CollaborationUtils.ROOM_OPTION_WORK_THREAD,
				Map.of("threadId", "session:9f0c", "contextRevision", "")));
		assertTrue(CollaborationUtils.isAssistantRoom(older));
		assertEquals("session:9f0c", CollaborationUtils.threadIdOf(older));
	}

	@Test
	void aBlankThreadIdIsNoThread() {
		assertNull(CollaborationUtils
				.threadIdOf(collaboration(Map.of(CollaborationUtils.ROOM_OPTION_SOURCE, Map.of("threadId", " ")))));
	}

	@Test
	void aDelegationRoomIsNotAnAssistantRoom() {
		Room delegation = collaboration(Map.of(CollaborationUtils.ROOM_OPTION_DELEGATION_ACTION_ID, "a-1",
				CollaborationUtils.ROOM_OPTION_SOURCE, Map.of("threadId", "th-1")));
		assertFalse(CollaborationUtils.isAssistantRoom(delegation));
		assertNull(CollaborationUtils.threadIdOf(delegation));
	}

	@Test
	void aRoutineRoomStaysUnattendedForItsOwnRunAndIsTheOwnersChatOnceTheyFollowUp() {
		Room routine = room(null, Map.of(CollaborationUtils.ROOM_OPTION_ROUTINE, true));
		routine.setId("routine-room");
		routine.setUserIdAndType(Pair.with("owner-one", "NATIVE"));
		try (MockedStatic<ModelInferenceLogsUtils> logs = mockStatic(ModelInferenceLogsUtils.class)) {
			// the routine's first turn, then the same run resumed
			CollaborationUtils.handOverRoutineRoom(routine, "routine-run");
			InputMessage command = InputMessage.builder(routine).withText("Run the routine").build();
			command.setAgentRun(new AgentRunMessageContext("routine-run", "input"));
			routine.setMessages(List.of(command));
			CollaborationUtils.handOverRoutineRoom(routine, "routine-run");
			assertEquals(CollaborationRunMode.ROUTINE, CollaborationRunMode.of(routine));
			assertFalse(CollaborationUtils.isAssistantRoom(routine));
			logs.verify(() -> ModelInferenceLogsUtils.setRoomOptions(anyString(), any(), anyMap()), never());

			CollaborationUtils.handOverRoutineRoom(routine, "follow-up-run");

			assertEquals(CollaborationRunMode.CHAT, CollaborationRunMode.of(routine));
			assertTrue(CollaborationUtils.isAssistantRoom(routine));
			assertTrue(CollaborationUtils.isCollaborationRoom(routine));
			logs.verify(() -> ModelInferenceLogsUtils.setRoomOptions(eq("routine-room"),
					eq(Pair.with("owner-one", "NATIVE")), eq(Map.of(CollaborationUtils.ROOM_OPTION_ROUTINE, true,
							CollaborationUtils.ROOM_OPTION_ROUTINE_HANDED_OVER, true))));
		}
		// a client options write keeps it, so only the server hands a room over
		assertTrue(CollaborationUtils.SERVER_OWNED_ROOM_OPTIONS
				.contains(CollaborationUtils.ROOM_OPTION_ROUTINE_HANDED_OVER));
	}

	@Test
	void aPlaygroundRoomIsNotAnAssistantRoom() {
		Room playground = room(PlaygroundUtils.PLAYGROUND_PROJECT_ID,
				Map.of(CollaborationUtils.ROOM_OPTION_SOURCE, Map.of("threadId", "th-1")));
		assertFalse(CollaborationUtils.isAssistantRoom(playground));
		assertNull(CollaborationUtils.threadIdOf(playground));
		assertFalse(CollaborationUtils.isAssistantRoom(null));
	}
}
