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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.google.gson.Gson;

import prerna.engine.impl.model.responses.AskStringModelEngineResponse;

/**
 * What a reader is sent while an answer is written, wherever the parts of the
 * answer are cut.
 */
class DesktopAnswerStreamUnitTests {

	private final List<Map<String, Object>> chunks = new ArrayList<>();

	@Test
	void plainTextIsSentAsItComes() {
		DesktopAnswerStream stream = new DesktopAnswerStream(this.chunks::add, false);
		stream.accept("{\"message\"");
		stream.accept(": 1}");

		assertEquals(List.of("{\"message\"", ": 1}"), texts());
	}

	@ParameterizedTest
	@ValueSource(strings = { "Looking it up.", "He said \"hi\", then {left}, [really]\\ \n\t\r\b\f/",
			"caf\u00e9 \ud83d\ude00 done", "" })
	void theMessageOfAJsonAnswerReadsTheSameWhereverItIsCut(String message) {
		Map<String, Object> call = Map.of("name", "SendMail", "arguments", Map.of("message", "not this one"));
		String escaped = new Gson().toJson(message).replace("\u00e9", "\\u00e9").replace("\ud83d", "\\uD83D")
				.replace("\ude00", "\\ude00");
		for (String json : List.of("{\"message\": " + escaped + ", \"tool_calls\": [" + new Gson().toJson(call) + "]}",
				" {\"tool_calls\":[" + new Gson().toJson(call) + "],\"other\":[\"message\",1,true],\"message\":"
						+ new Gson().toJson(message) + "}")) {
			for (int size = 1; size <= json.length(); size++) {
				this.chunks.clear();
				DesktopAnswerStream stream = new DesktopAnswerStream(this.chunks::add, true);
				for (int from = 0; from < json.length(); from += size) {
					stream.accept(json.substring(from, Math.min(json.length(), from + size)));
				}

				assertEquals(message, String.join("", texts()));
				assertFalse(
						texts().stream().anyMatch(text -> Character.isHighSurrogate(text.charAt(text.length() - 1))));
			}
		}
	}

	@Test
	void theEndSendsTheRestOfTheMessageAndNothingFollows() {
		DesktopAnswerStream stream = new DesktopAnswerStream(this.chunks::add, false);
		stream.accept("Look");
		stream.finish("Looking", List.of(), new AskStringModelEngineResponse("Looking", 10, 2));
		stream.close();
		stream.accept(" late");

		assertEquals(List.of("Look", "ing"), texts());
		assertEquals(Map.of("stream_type", "content", "data", Map.of("finish_reason", "stop")),
				this.chunks.get(this.chunks.size() - 1));
	}

	@Test
	void aMessageThatDiffersFromTheTextThatWasSentIsNotSentAfterIt() {
		DesktopAnswerStream stream = new DesktopAnswerStream(this.chunks::add, false);
		stream.accept("First");
		stream.finish("Second", List.of(), new AskStringModelEngineResponse("Second", 10, 2));

		assertEquals(List.of("First"), texts());
	}

	@Test
	void aReaderThatFailsDoesNotFailTheCall() {
		DesktopAnswerStream stream = new DesktopAnswerStream(chunk -> {
			throw new IllegalStateException("gone");
		}, false);

		assertDoesNotThrow(() -> stream.accept("Looking"));
	}

	/** The texts that were sent, in order */
	private List<String> texts() {
		return this.chunks.stream().map(chunk -> ((Map<?, ?>) chunk.get("data")).get("content"))
				.filter(String.class::isInstance).map(String.class::cast).toList();
	}
}
