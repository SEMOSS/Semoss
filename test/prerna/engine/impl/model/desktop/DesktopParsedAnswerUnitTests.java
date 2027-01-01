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
package prerna.engine.impl.model.desktop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.engine.impl.model.desktop.DesktopParsedAnswer.ToolCall;

/**
 * How the text a command line program answers with is read: as what the model
 * says, or as a message with tool calls.
 */
class DesktopParsedAnswerUnitTests {

	private static final DesktopParsedAnswer READ_SALES = new DesktopParsedAnswer("Looking it up.",
			List.of(new ToolCall("ReadTable", Map.of("table", "SALES", "limit", 8000L))));

	@ParameterizedTest
	@ValueSource(strings = {
			"{\"message\":\"Looking it up.\",\"tool_calls\":[{\"name\":\"ReadTable\",\"arguments\":{\"table\":\"SALES\",\"limit\":8000}}]}",
			"{\"message\":\"Looking it up.\",\"tool_calls\":[{\"name\":\"ReadTable\",\"arguments\":\"{\\\"table\\\":\\\"SALES\\\",\\\"limit\\\":8000}\"}]}",
			"```json\n{\"message\":\"Looking it up.\",\"tool_calls\":[{\"name\":\"ReadTable\",\"arguments\":{\"table\":\"SALES\",\"limit\":8000}}]}\n```" })
	void aToolCallIsReadWithItsArgumentsAsAnObjectOrAsText(String text) {
		assertEquals(READ_SALES, DesktopParsedAnswer.parse(text, true));
	}

	@Test
	void aToolCallWithoutArgumentsHasNone() {
		assertEquals(new DesktopParsedAnswer("", List.of(new ToolCall("ListTables", Map.of()))), DesktopParsedAnswer
				.parse("{\"message\":\"\",\"tool_calls\":[{\"name\":\"ListTables\",\"arguments\":\"\"}]}", true));
	}

	@Test
	void aFinalAnswerIsItsMessage() {
		assertEquals(new DesktopParsedAnswer("There are 12 rows.", List.of()),
				DesktopParsedAnswer.parse("{\"message\":\"There are 12 rows.\",\"tool_calls\":[]}", true));
	}

	@ParameterizedTest
	@ValueSource(strings = { "There are 12 rows.", "{braces} can start a sentence", "{\"total\": 12}" })
	void ordinaryTextIsWhatTheModelSays(String text) {
		assertEquals(new DesktopParsedAnswer(text, List.of()), DesktopParsedAnswer.parse(text, true));
	}

	@Test
	void aStepWithoutToolsKeepsJsonAsTheText() {
		String text = "{\"message\":\"Hello\",\"tool_calls\":[]}";

		assertEquals(new DesktopParsedAnswer(text, List.of()), DesktopParsedAnswer.parse(text, false));
	}

	@ParameterizedTest
	@ValueSource(strings = { " ", "{\"message\":\"\",\"tool_calls\":[]}", "{\"message\":\"Hi\",\"tool_calls\":[{\"na",
			"{\"message\":\"Hi\",\"tool_calls\":[{\"arguments\":{}}]}",
			"{\"message\":\"Hi\",\"tool_calls\":[{\"name\":\"ReadTable\",\"arguments\":\"SALES\"}]}" })
	void anAnswerThatCannotBeUsedIsRefused(String text) {
		assertThrows(IllegalArgumentException.class, () -> DesktopParsedAnswer.parse(text, true));
	}

	@ParameterizedTest
	@ValueSource(strings = { "{\"rows\": {\"total\": 12}}", "```json\n{\"rows\": {\"total\": 12}}\n```",
			"Here you go: {\"rows\": {\"total\": 12}}\nAnything else?" })
	void aFinalAnswerWithASchemaIsItsObjectAlone(String text) {
		assertEquals("{\"rows\": {\"total\": 12}}",
				new DesktopParsedAnswer(text, List.of()).requireJsonMessage().message());
	}

	@ParameterizedTest
	@ValueSource(strings = { "There are 12 rows.", "[12]", "{braces} can start a sentence",
			"{\"rows\": {\"total\": 12}", "} and {" })
	void aFinalAnswerWithASchemaIsRefusedWhenItHoldsNoObject(String text) {
		DesktopParsedAnswer answer = new DesktopParsedAnswer(text, List.of());

		assertThrows(IllegalArgumentException.class, answer::requireJsonMessage);
	}

	@Test
	void anAnswerThatCallsToolsCanSayAnything() {
		assertEquals(READ_SALES, READ_SALES.requireJsonMessage());
	}

	@Test
	void theCallsAProgramNamesBesideItsTextAreKept() {
		List<ToolCall> calls = DesktopParsedAnswer.parseCalls(
				List.of(Map.of("name", "ReadTable", "arguments", Map.of("rows", 5L)), Map.of("name", "ListTables")));
		assertEquals(List.of(new ToolCall("ReadTable", Map.of("rows", 5L)), new ToolCall("ListTables", Map.of())),
				calls);

		DesktopStepAnswer answer = new DesktopStepAnswer("", 0, 0, 0, 0, 0, calls);
		assertEquals(new DesktopParsedAnswer("", calls), DesktopParsedAnswer.parse(answer, false));
		DesktopStepAnswer text = new DesktopStepAnswer("There are 12.", 0, 0, 0, 0, 0);
		assertEquals(new DesktopParsedAnswer("There are 12.", List.of()), DesktopParsedAnswer.parse(text, false));

		assertEquals(List.of(), DesktopParsedAnswer.parseCalls(null));
		assertThrows(IllegalArgumentException.class, () -> DesktopParsedAnswer.parseCalls("ReadTable"));
		assertThrows(IllegalArgumentException.class, () -> DesktopParsedAnswer.parseCalls(List.of(Map.of())));
	}
}
