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
package prerna.engine.impl.model.inferencetracking.reactors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomMessageStore;
import prerna.engine.impl.model.RoomUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.om.Insight;
import prerna.reactor.agent.RoomSkillFolder;
import prerna.reactor.agent.run.DeferredAgentTools;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;

/**
 * Saving a chat's options changes the skill files in its folder only when the
 * save changes which skills belong there, and only once the chat holds the new
 * options.
 */
class UpdateRoomOptionsReactorUnitTests {

	private static final String ROOM_ID = "room-1";
	private static final List<Map<String, Object>> REPORTS = List.of(Map.of("skill_id", "reports"));

	private final Insight insight = mock(Insight.class);
	private final Room room = new Room();

	private MockedStatic<RoomUtils> rooms;
	private MockedStatic<ModelInferenceLogsUtils> logs;
	private MockedStatic<DeferredAgentTools> deferredTools;
	private MockedStatic<RoomSkillFolder> skillFolder;

	@BeforeEach
	void anAgentChatWithNoSkills() {
		AccessToken token = new AccessToken();
		token.setId("person");
		token.setProvider(AuthProvider.NATIVE);
		User person = new User();
		person.setAccessToken(token);
		person.setPrimaryLogin(AuthProvider.NATIVE);
		when(insight.getUser()).thenReturn(person);
		room.setOptionsMap(new HashMap<>(Map.of("harnessType", "semoss")));
		rooms = mockStatic(RoomUtils.class);
		rooms.when(() -> RoomUtils.createRoomIfNotExists(ROOM_ID, insight, null, null)).thenReturn(room);
		logs = mockStatic(ModelInferenceLogsUtils.class);
		deferredTools = mockStatic(DeferredAgentTools.class);
		// Which skills belong in the folder is worked out for real; no files change
		skillFolder = mockStatic(RoomSkillFolder.class,
				call -> "sync".equals(call.getMethod().getName()) ? null : call.callRealMethod());
	}

	@AfterEach
	void closeMocks() {
		skillFolder.close();
		deferredTools.close();
		logs.close();
		rooms.close();
	}

	@Test
	void attachingASkillChangesTheFolderOnceTheChatHoldsTheNewOptions() {
		skillFolder.when(() -> RoomSkillFolder.sync(room, insight)).thenAnswer(call -> {
			assertEquals(REPORTS, room.getOptionsMap().get("skills"));
			return null;
		});

		save(Map.of("harnessType", "semoss", "skills", REPORTS));

		skillFolder.verify(() -> RoomSkillFolder.sync(room, insight));
	}

	@Test
	void theFolderChangesOnceOtherSavesOfTheChatCanGoOn() {
		RoomMessageStore.RoomMutationLock optionsLock = mock(RoomMessageStore.RoomMutationLock.class);
		try (MockedStatic<RoomMessageStore> store = mockStatic(RoomMessageStore.class)) {
			store.when(() -> RoomMessageStore.acquireOptionsLock(room)).thenReturn(optionsLock);
			skillFolder.when(() -> RoomSkillFolder.sync(room, insight)).thenAnswer(call -> {
				verify(optionsLock).close();
				return null;
			});

			save(Map.of("harnessType", "semoss", "skills", REPORTS));

			skillFolder.verify(() -> RoomSkillFolder.sync(room, insight));
		}
	}

	@Test
	void removingASkillChangesTheFolder() {
		room.setOptionsMap(new HashMap<>(Map.of("harnessType", "semoss", "skills", REPORTS)));

		save(Map.of("harnessType", "semoss", "skills", List.of()));

		skillFolder.verify(() -> RoomSkillFolder.sync(room, insight));
	}

	@Test
	void aSaveThatKeepsTheSkillsLeavesTheFolderAlone() {
		room.setOptionsMap(new HashMap<>(Map.of("harnessType", "semoss", "skills", REPORTS)));

		save(Map.of("harnessType", "semoss", "skills", REPORTS, "instructions", "Be brief"));

		skillFolder.verify(() -> RoomSkillFolder.sync(any(), any()), never());
		logs.verify(() -> ModelInferenceLogsUtils.setRoomOptions(eq(ROOM_ID), any(), any()));
	}

	@Test
	void aChatWithoutAnAgentKeepsNoSkillFiles() {
		room.setOptionsMap(new HashMap<>());

		save(Map.of("skills", REPORTS));

		skillFolder.verify(() -> RoomSkillFolder.sync(any(), any()), never());
	}

	/**
	 * Saves these as the chat's options.
	 */
	private void save(Map<String, Object> options) {
		NounStore store = new NounStore("update-room-options-test");
		store.makeGenRowStruct(ReactorKeysEnum.ROOM_ID.getKey()).addLiteral(ROOM_ID);
		store.makeGenRowStruct("roomOptions").add(new HashMap<>(options), PixelDataType.MAP);
		UpdateRoomOptionsReactor reactor = new UpdateRoomOptionsReactor();
		reactor.setInsight(insight);
		reactor.setNounStore(store);
		reactor.execute();
	}
}
