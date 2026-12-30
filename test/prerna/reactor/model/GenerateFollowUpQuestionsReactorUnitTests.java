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
package prerna.reactor.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IModelEngine;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.ResponseMessage;
import prerna.engine.impl.model.responses.AskStringModelEngineResponse;
import prerna.om.Insight;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.Utility;

/**
 * The follow-up suggestions of a chat: what the model is asked, and which of
 * its answers are suggestions.
 */
class GenerateFollowUpQuestionsReactorUnitTests {

	private static final String TWO_SUGGESTIONS = "{\"suggestions\":[\"Show it by month\",\"Compare it with 2025\"]}";

	private final GenerateFollowUpQuestionsReactor reactor = new GenerateFollowUpQuestionsReactor();
	private final User user = user();
	private final Insight insight = mock(Insight.class);
	private final IModelEngine model = mock(IModelEngine.class);
	private final Room room = mock(Room.class);
	/** The parameters of each call the model got */
	private final List<Map<String, Object>> asked = new ArrayList<>();

	@BeforeEach
	void setup() {
		when(this.insight.getUser()).thenReturn(this.user);
		when(this.room.getId()).thenReturn("room-1");
		when(this.room.createInferenceSnapshot()).thenReturn(this.room);
		this.reactor.In();
		this.reactor.setInsight(this.insight);
		add(ReactorKeysEnum.ENGINE.getKey(), "model-id");
		add(ReactorKeysEnum.ROOM_ID.getKey(), "room-1");
		add(ReactorKeysEnum.LIMIT.getKey(), "2");
	}

	@Test
	void theModelIsAskedForAnObjectAndGetsNoTools() {
		this.reactor.getNounStore().makeGenRowStruct(ReactorKeysEnum.PARAM_VALUES_MAP.getKey())
				.add(Map.of("tools", List.of(Map.of("name", "ReadTable")), "effort", "low"), PixelDataType.MAP);
		theLastMessageIsAnAnswer();

		assertEquals(Map.of("suggestions", List.of("Show it by month", "Compare it with 2025")),
				suggest(TWO_SUGGESTIONS));

		Map<String, Object> parameters = this.asked.get(0);
		Map<?, ?> schema = (Map<?, ?>) parameters.get("schema");
		assertEquals("object", schema.get("type"));
		assertEquals(List.of("suggestions"), schema.get("required"));
		assertEquals("low", parameters.get("effort"));
		assertFalse(parameters.containsKey("tools"));
	}

	@Test
	void anAnswerThatHoldsNoSuggestionsFails() {
		theLastMessageIsAnAnswer();

		assertThrows(IllegalArgumentException.class, () -> suggest("Show it by month"));
		assertThrows(IllegalStateException.class, () -> suggest("{\"suggestions\":[\"Show it by month\"]}"));
	}

	@Test
	void aChatWithNoAnswerYetHasNoSuggestions() {
		assertEquals(Map.of("suggestions", List.of()), suggest(TWO_SUGGESTIONS));

		InputMessage question = InputMessage.builder(this.room).withText("How many sales are there?").build();
		when(this.room.getMessages()).thenReturn(List.of(question));
		assertEquals(Map.of("suggestions", List.of()), suggest(TWO_SUGGESTIONS));
		assertTrue(this.asked.isEmpty());
	}

	@Test
	void aModelTheUserCannotSeeIsNotAsked() {
		try (MockedStatic<SecurityEngineUtils> security = mockStatic(SecurityEngineUtils.class)) {
			assertThrows(IllegalArgumentException.class, this.reactor::execute);
			verifyNoInteractions(this.model);
		}
	}

	@Test
	void eachSuggestionIsAShortTextOfItsOwn() {
		assertEquals(Map.of("suggestions", List.of("Show it by month")), GenerateFollowUpQuestionsReactor
				.validateSuggestions(Map.of("suggestions", List.of(" Show it by month ")), 1));

		for (List<?> refused : List.of(List.of("Show it", 5), List.of("Show it", " "), List.of("Show it", "show  it"),
				List.of("Show it", "word ".repeat(25)), List.of("Show it", "a".repeat(241)))) {
			assertThrows(IllegalStateException.class, () -> GenerateFollowUpQuestionsReactor
					.validateSuggestions(Map.of("suggestions", refused), refused.size()));
		}
	}

	private void theLastMessageIsAnAnswer() {
		when(this.room.getMessages())
				.thenReturn(List.of(ResponseMessage.builder().withText("There are 12 sales.").build()));
	}

	/** Runs the reactor with a model that gives this answer */
	private Object suggest(String answer) {
		doAnswer(call -> {
			this.asked.add(call.getArgument(2));
			return new AskStringModelEngineResponse(answer, 1, 1);
		}).when(this.model).askRoom(any(), eq(this.room), anyMap());
		try (MockedStatic<SecurityEngineUtils> security = mockStatic(SecurityEngineUtils.class);
				MockedStatic<ModelInferenceLogsUtils> logs = mockStatic(ModelInferenceLogsUtils.class);
				MockedStatic<RoomUtils> rooms = mockStatic(RoomUtils.class);
				MockedStatic<Utility> utility = mockStatic(Utility.class)) {
			security.when(() -> SecurityEngineUtils.userCanViewEngine(this.user, "model-id")).thenReturn(true);
			rooms.when(() -> RoomUtils.getOrLoadRoom("room-1", this.insight)).thenReturn(this.room);
			utility.when(() -> Utility.getModel("model-id")).thenReturn(this.model);
			return this.reactor.execute().getValue();
		}
	}

	private void add(String key, String value) {
		this.reactor.getNounStore().makeGenRowStruct(key).addLiteral(value);
	}

	private static User user() {
		AccessToken token = new AccessToken();
		token.setProvider(AuthProvider.NATIVE);
		token.setId("jdoe");
		User user = new User();
		user.setAccessToken(token);
		return user;
	}
}
