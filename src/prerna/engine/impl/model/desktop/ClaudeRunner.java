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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import prerna.engine.impl.model.ClaudeCodeManager;
import prerna.util.ValueUtils;

/**
 * Asks the {@code claude} command one step, with its own tools, settings and
 * saved sessions off.
 */
final class ClaudeRunner extends AbstractCommandRunner {

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();
	/** The program's own tool a model gives an answer with a schema to */
	private static final String ANSWER_TOOL = "StructuredOutput";

	/** Whether the model is writing the answer now, and not something before it */
	private boolean inAnswer;

	/**
	 * Makes the runner of one step. The setting
	 * {@link ClaudeCodeManager#CLAUDE_CODE_CLI_PATH} can name where the
	 * {@code claude} command is.
	 */
	ClaudeRunner() {
		super(ClaudeCodeManager.CLAUDE_CODE_CLI_PATH);
	}

	/**
	 * Writes the options that have {@code claude} answer once, without its own
	 * tools, settings and saved sessions, and writes the system prompt to
	 * {@code system.txt}. The effort and the schema are there only when the step
	 * has them:
	 *
	 * <pre>
	 * -p --model claude-sonnet-5-6 --tools "" --restricted --strict-mcp-config --disable-slash-commands
	 * --no-session-persistence --input-format stream-json --output-format stream-json --verbose
	 * --include-partial-messages --system-prompt-file /.../system.txt
	 * --effort high --json-schema {"type":"object","properties":{...}}
	 * </pre>
	 *
	 * @param request the step
	 * @param folder  the step's own folder, where {@code system.txt} goes
	 * @param work    the empty folder the command works in, which no option names
	 * @return the options, without the command itself
	 * @throws IOException when the system prompt cannot be written
	 */
	@Override
	protected List<String> writeOptions(DesktopStepRequest request, Path folder, Path work) throws IOException {
		// In a file, as a long prompt can be more than a command line holds
		Path systemPrompt = Files.writeString(folder.resolve("system.txt"), request.systemPrompt());
		// The command answers once and ends. Its own tools, settings, slash commands
		// and saved sessions are off, since SEMOSS keeps the conversation and runs the
		// tools. It writes its answer as events, the text in parts among them
		List<String> options = new ArrayList<>(List.of("-p", "--model", request.model(), "--tools", "", "--restricted",
				"--strict-mcp-config", "--disable-slash-commands", "--no-session-persistence", "--input-format",
				"stream-json", "--output-format", "stream-json", "--verbose", "--include-partial-messages",
				"--system-prompt-file", systemPrompt.toString()));
		if (request.effort() != null) {
			options.addAll(List.of("--effort", request.effort()));
		}
		// The model then answers with one JSON object that matches the schema
		if (request.answersInJson()) {
			options.addAll(List.of("--json-schema", GSON.toJson(request.responseSchema())));
		}
		return options;
	}

	/**
	 * Writes the conversation as the content of one user message, each message
	 * followed by its files. The program's prompt cache works by whole blocks of
	 * content, so each message is a block of its own:
	 *
	 * <pre>
	 * {"type": "user", "message": {"role": "user", "content": [
	 *   {"type": "text", "text": "&lt;user-5f1c&gt;..."},
	 *   {"type": "text", "text": "Attached file 1: chart.png"},
	 *   {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "..."}},
	 *   {"type": "text", "text": "&lt;assistant-5f1c&gt;..."},
	 *   {"type": "text", "text": "&lt;user-5f1c&gt;..."}]}}
	 * </pre>
	 *
	 * A PDF file is a {@code document} where an image is an {@code image}.
	 *
	 * @param request the step
	 * @return the user message, as one line of JSON
	 * @throws IOException when an attached file cannot be read
	 */
	@Override
	protected String writeInput(DesktopStepRequest request) throws IOException {
		List<Map<String, Object>> content = new ArrayList<>();
		int number = 1;
		for (DesktopMessage message : request.messages()) {
			content.add(Map.of("type", "text", "text", message.text()));
			for (DesktopAttachment file : message.attachments()) {
				content.add(Map.of("type", "text", "text", "Attached file " + number++ + ": " + file.name()));
				content.add(Map.of("type", "application/pdf".equals(file.mimeType()) ? "document" : "image", "source",
						Map.of("type", "base64", "media_type", file.mimeType(), "data", file.readBase64())));
			}
		}
		return GSON.toJson(Map.of("type", "user", "message", Map.of("role", "user", "content", content))) + "\n";
	}

	/**
	 * Reads the text of a {@code stream_event}. An answer with a schema is what the
	 * model gives the {@code StructuredOutput} tool, and any text or other tool
	 * before it is not part of the answer:
	 *
	 * <pre>
	 * {"type": "stream_event", "event": {"type": "content_block_start", "content_block": {"type": "text", "text": ""}}}
	 * {"type": "stream_event", "event": {"type": "content_block_delta",
	 *   "delta": {"type": "text_delta", "text": "Looking it"}}}
	 *
	 * {"type": "stream_event", "event": {"type": "content_block_start",
	 *   "content_block": {"type": "tool_use", "name": "StructuredOutput", "input": {}}}}
	 * {"type": "stream_event", "event": {"type": "content_block_delta",
	 *   "delta": {"type": "input_json_delta", "partial_json": "{\"message\": \"Looking it"}}}
	 * </pre>
	 *
	 * @param request the step, which says whether the answer follows a schema
	 * @param event   an event the command wrote, each one once and in order
	 * @return the text or the piece of JSON the event brings, or null when it
	 *         brings no part of the answer
	 */
	@Override
	protected String readText(DesktopStepRequest request, JsonObject event) {
		if (!"stream_event".equals(DesktopJson.text(event, "type"))) {
			return null;
		}
		JsonObject streamed = DesktopJson.object(event, "event");
		String type = DesktopJson.text(streamed, "type");
		// A new block begins: remember whether it is the answer or something before it,
		// such as the model's thinking
		if ("content_block_start".equals(type)) {
			JsonObject block = DesktopJson.object(streamed, "content_block");
			this.inAnswer = request.answersInJson() ? ANSWER_TOOL.equals(DesktopJson.text(block, "name"))
					: "text".equals(DesktopJson.text(block, "type"));
		} else if ("content_block_delta".equals(type) && this.inAnswer) {
			return DesktopJson.text(DesktopJson.object(streamed, "delta"),
					request.answersInJson() ? "partial_json" : "text");
		}
		return null;
	}

	/**
	 * Reads the last {@code result} event:
	 *
	 * <pre>
	 * {"type": "result", "subtype": "success", "is_error": false, "result": "...", "structured_output": {...},
	 *  "usage": {"input_tokens": 3, "cache_read_input_tokens": 90, "cache_creation_input_tokens": 7,
	 *            "output_tokens": 20, "output_tokens_details": {"thinking_tokens": 8}}}
	 * </pre>
	 *
	 * An answer that follows a schema is in {@code structured_output}, and any
	 * other is in {@code result}.
	 *
	 * @param events the events the command wrote, without those that brought text
	 * @param folder the step's own folder, which is not read, as the answer is in
	 *               the events
	 * @return the answer with its tokens, or null when there is no {@code result}
	 *         event
	 * @throws IllegalStateException when the event reports an error, with its text
	 *                               or else its {@code subtype}
	 */
	@Override
	protected DesktopStepAnswer readAnswer(List<JsonObject> events, Path folder) {
		// The last event sums up the run. A command that broke off wrote none
		JsonObject result = events.stream().filter(event -> "result".equals(DesktopJson.text(event, "type")))
				.reduce((first, second) -> second).orElse(null);
		if (result == null) {
			return null;
		}
		String text = DesktopJson.text(result, "result");
		String outcome = DesktopJson.text(result, "subtype");
		if (Boolean.parseBoolean(DesktopJson.text(result, "is_error")) || !"success".equals(outcome)) {
			throw new IllegalStateException(ValueUtils.defaultIfBlank(text, outcome));
		}
		// An answer that follows the schema is in a field of its own
		JsonElement structured = result.get("structured_output");
		if (structured != null && !structured.isJsonNull()) {
			// Written with every field, those whose value is null too
			text = structured.toString();
		}
		JsonObject usage = DesktopJson.object(result, "usage");
		int read = DesktopJson.number(usage, "cache_read_input_tokens");
		int created = DesktopJson.number(usage, "cache_creation_input_tokens");
		// input_tokens leaves the cache out here, and SEMOSS counts it in
		return new DesktopStepAnswer(ValueUtils.toStringOrEmpty(text),
				DesktopJson.number(usage, "input_tokens") + read + created, DesktopJson.number(usage, "output_tokens"),
				read, created,
				DesktopJson.number(DesktopJson.object(usage, "output_tokens_details"), "thinking_tokens"));
	}
}
