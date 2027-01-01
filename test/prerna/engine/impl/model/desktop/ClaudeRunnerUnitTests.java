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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

/**
 * How the claude command is asked a step and how its output is read.
 */
class ClaudeRunnerUnitTests {

	private final ClaudeRunner runner = new ClaudeRunner();
	@TempDir
	private Path folder;

	@Test
	void itsOwnToolsAreOffAndThePromptsAreNotOptions() throws IOException {
		List<String> options = this.runner.writeOptions(request(null, null), this.folder, this.folder);

		assertEquals("", options.get(options.indexOf("--tools") + 1));
		assertTrue(options.contains("--restricted"));
		assertTrue(options.contains("--strict-mcp-config"));
		assertEquals("sonnet", options.get(options.indexOf("--model") + 1));
		assertEquals("the rules", Files.readString(Path.of(options.get(options.indexOf("--system-prompt-file") + 1))));
		assertFalse(options.contains("the question"));
		assertFalse(options.contains("--effort"));
		assertFalse(options.contains("--json-schema"));
	}

	@Test
	void theEffortAndTheAnswerSchemaAreOptions() throws IOException {
		List<String> options = this.runner.writeOptions(request("high", Map.of("type", "object")), this.folder,
				this.folder);

		assertEquals("high", options.get(options.indexOf("--effort") + 1));
		assertEquals("{\"type\":\"object\"}", options.get(options.indexOf("--json-schema") + 1));
	}

	@Test
	void eachMessageIsABlockFollowedByItsFiles() throws IOException {
		DesktopStepRequest request = new DesktopStepRequest(DesktopProgram.CLAUDE, "sonnet", null, "the rules",
				List.of(new DesktopMessage("the question",
						List.of(new DesktopAttachment("chart.png", "image/png", null, "AAAA"))),
						DesktopMessage.of("the answer"), new DesktopMessage("the next question",
								List.of(new DesktopAttachment("report.pdf", "application/pdf", null, "BBBB")))),
				null);

		assertEquals(JsonParser.parseString("""
				{"type": "user", "message": {"role": "user", "content": [
				  {"type": "text", "text": "the question"},
				  {"type": "text", "text": "Attached file 1: chart.png"},
				  {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "AAAA"}},
				  {"type": "text", "text": "the answer"},
				  {"type": "text", "text": "the next question"},
				  {"type": "text", "text": "Attached file 2: report.pdf"},
				  {"type": "document", "source":
				    {"type": "base64", "media_type": "application/pdf", "data": "BBBB"}}]}}"""),
				JsonParser.parseString(this.runner.writeInput(request)));
	}

	@Test
	void theTextIsReadAsTheModelWritesIt() {
		assertEquals("Looking it up.", readText(request(null, null),
				"""
						{"type": "system", "subtype": "init"}
						{"type": "stream_event", "event": {"type": "content_block_start", "content_block": {"type": "thinking"}}}
						{"type": "stream_event", "event": {"type": "content_block_delta", "delta": {"text": "not the reply"}}}
						{"type": "stream_event", "event": {"type": "content_block_start", "content_block": {"type": "text"}}}
						{"type": "stream_event", "event": {"type": "content_block_delta", "delta": {"text": "Looking"}}}
						{"type": "stream_event", "event": {"type": "content_block_delta", "delta": {"text": " it up."}}}
						{"type": "result", "result": "Looking it up."}"""));
	}

	@Test
	void anAnswerWithASchemaIsWhatTheModelGivesTheAnswerTool() {
		assertEquals("{\"message\": \"Hi\"}", readText(request(null, Map.of("type", "object")), """
				{"type": "stream_event", "event": {"type": "content_block_start", "content_block": {"type": "text"}}}
				{"type": "stream_event", "event": {"type": "content_block_delta", "delta": {"text": "{\\"message\\""}}}
				{"type": "stream_event", "event": {"type": "content_block_start",\
				 "content_block": {"type": "tool_use", "name": "SendMail"}}}
				{"type": "stream_event", "event": {"type": "content_block_delta",\
				 "delta": {"partial_json": "{\\"message\\": \\"a mail\\"}"}}}
				{"type": "stream_event", "event": {"type": "content_block_start",\
				 "content_block": {"type": "tool_use", "name": "StructuredOutput"}}}
				{"type": "stream_event", "event": {"type": "content_block_delta",\
				 "delta": {"partial_json": "{\\"message\\": "}}}
				{"type": "stream_event", "event": {"type": "content_block_delta",\
				 "delta": {"partial_json": "\\"Hi\\"}"}}}"""));
	}

	@Test
	void theCacheIsCountedInThePromptTokens() {
		DesktopStepAnswer answer = read("""
				{"type": "result", "subtype": "success", "is_error": false, "result": "144", "usage": {
				  "input_tokens": 3, "cache_read_input_tokens": 90, "cache_creation_input_tokens": 7,
				  "output_tokens": 20, "output_tokens_details": {"thinking_tokens": 8}}}""");

		assertEquals(new DesktopStepAnswer("144", 100, 20, 90, 7, 8), answer);
	}

	@Test
	void anAnswerWithASchemaIsReadFromItsObject() {
		DesktopStepAnswer answer = read("""
				{"type": "result", "subtype": "success", "is_error": false, "result": "done",
				 "structured_output": {"message": "Hi", "tool_calls": []}}""");

		assertEquals("{\"message\":\"Hi\",\"tool_calls\":[]}", answer.text());
	}

	@Test
	void anAnswerWithASchemaKeepsItsEmptyFields() {
		DesktopStepAnswer answer = read("""
				{"type": "result", "subtype": "success", "is_error": false, "result": "done",
				 "structured_output": {"title": "Q&A", "due": null}}""");

		assertEquals("{\"title\":\"Q&A\",\"due\":null}", answer.text());
	}

	@Test
	void anErrorIsReportedInItsOwnWords() {
		IllegalStateException error = assertThrows(IllegalStateException.class, () -> read("""
				{"type": "result", "subtype": "success", "is_error": true, "result": "Please run /login"}"""));

		assertEquals("Please run /login", error.getMessage());
	}

	@Test
	void outputWithNoResultIsNoAnswer() {
		assertNull(read("{\"type\": \"system\"}"));
	}

	/** Joins the text of the events, one on each line */
	private String readText(DesktopStepRequest request, String events) {
		return events.lines()
				.map(event -> this.runner.readText(request, JsonParser.parseString(event).getAsJsonObject()))
				.filter(Objects::nonNull).collect(Collectors.joining());
	}

	private DesktopStepAnswer read(String event) {
		JsonObject last = JsonParser.parseString(event).getAsJsonObject();
		return this.runner.readAnswer(List.of(JsonParser.parseString("{\"type\":\"system\"}").getAsJsonObject(), last),
				this.folder);
	}

	private static DesktopStepRequest request(String effort, Map<String, Object> schema) {
		return new DesktopStepRequest(DesktopProgram.CLAUDE, "sonnet", effort, "the rules",
				List.of(DesktopMessage.of("the question")), schema);
	}
}
