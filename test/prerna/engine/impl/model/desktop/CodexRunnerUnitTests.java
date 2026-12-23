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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

/**
 * How the codex command is asked a step and how its output is read.
 */
class CodexRunnerUnitTests {

	private final CodexRunner runner = new CodexRunner();
	@TempDir
	private Path folder;

	@Test
	void theStepIsWrittenAsOptionsFilesAndInput() throws IOException {
		DesktopStepRequest request = new DesktopStepRequest(DesktopProgram.CODEX, "gpt-5", "high", "the rules",
				List.of(new DesktopMessage("the question",
						List.of(new DesktopAttachment("chart.png", "image/png", null, "AQID"))),
						DesktopMessage.of("the next question")),
				Map.of("type", "object"));

		List<String> options = this.runner.writeOptions(request, this.folder, this.folder.resolve("work"));

		assertEquals("exec", options.get(0));
		assertEquals("read-only", options.get(options.indexOf("--sandbox") + 1));
		assertEquals("model_reasoning_effort=\"high\"", options.get(options.indexOf("-c") + 1));
		assertEquals("{\"type\":\"object\"}",
				Files.readString(Path.of(options.get(options.indexOf("--output-schema") + 1))));
		Path image = Path.of(options.get(options.indexOf("--image") + 1));
		assertEquals("file1.png", image.getFileName().toString());
		assertArrayEquals(new byte[] { 1, 2, 3 }, Files.readAllBytes(image));
		assertEquals("-", options.get(options.size() - 1));
		assertEquals("the rules\n\nthe question\nthe next question\n\nWrite the assistant's next reply.",
				this.runner.writeInput(request));
	}

	@Test
	void theAnswerIsReadFromItsFileAndTheTokensFromTheEvents() throws IOException {
		Files.writeString(this.folder.resolve("answer.txt"), "144");

		assertEquals(new DesktopStepAnswer("144", 100, 20, 90, 0, 8), read("{\"type\": \"turn.started\"}", """
				{"type": "turn.completed", "usage": {"input_tokens": 100, "cached_input_tokens": 90,
				  "output_tokens": 20, "reasoning_output_tokens": 8}}"""));
	}

	@Test
	void anErrorIsReportedInItsOwnWords() {
		IllegalStateException error = assertThrows(IllegalStateException.class,
				() -> read("{\"type\": \"turn.failed\", \"error\": {\"message\": \"not signed in\"}}"));

		assertEquals("not signed in", error.getMessage());
	}

	@Test
	void outputWithNoAnswerIsNoAnswer() throws IOException {
		assertNull(read("{\"type\": \"turn.started\"}"));
	}

	private DesktopStepAnswer read(String... events) throws IOException {
		List<JsonObject> read = Arrays.stream(events).map(event -> JsonParser.parseString(event).getAsJsonObject())
				.toList();
		return this.runner.readAnswer(read, this.folder);
	}
}
