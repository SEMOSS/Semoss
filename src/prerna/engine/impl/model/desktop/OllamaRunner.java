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

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import prerna.engine.impl.model.desktop.DesktopParsedAnswer.ToolCall;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Asks Ollama, which is already running on the computer and is called over
 * HTTP. It takes the conversation as it is, with the tool calls and their
 * results:
 *
 * <pre>
 * POST http://localhost:11434/api/chat
 * {"model": "gemma4", "stream": true, "truncate": false,
 *  "messages": [
 *    {"role": "system", "content": "Answer in French"},
 *    {"role": "user", "content": "How many sales did we have?"},
 *    {"role": "assistant", "content": "", "tool_calls": [{"function": {"name": "CountRows", "arguments": {"table": "SALES"}}}]},
 *    {"role": "tool", "tool_name": "CountRows", "content": "4187"}],
 *  "tools": [{"type": "function", "function": {"name": "CountRows", "description": "...", "parameters": {...}}}]}
 * </pre>
 * <p>
 * It answers with a JSON object on each line, and an {@code error} can stand on
 * any of them:
 * </p>
 *
 * <pre>
 * {"message": {"role": "assistant", "content": "We had"}, "done": false}
 * {"message": {"role": "assistant", "content": " 4187 sales."}, "done": false}
 * {"message": {"role": "assistant", "content": "", "tool_calls": [{"function": {"name": "CountRows", "arguments": {}}}]},
 *  "done": false}
 * {"message": {"role": "assistant", "content": ""}, "done": true, "prompt_eval_count": 105, "eval_count": 12}
 * </pre>
 */
final class OllamaRunner implements IDesktopRunner {

	private static final Logger classLogger = LogManager.getLogger(OllamaRunner.class);

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();
	/** The setting that names where Ollama is for a server that calls it itself */
	private static final String OLLAMA_URL = "OLLAMA_URL";
	private static final String DEFAULT_URL = "http://localhost:11434";
	/** What Ollama calls each level of effort. Any other keeps its default */
	private static final Map<String, Object> THINKING = Map.of("none", false, "minimal", "low", "low", "low", "medium",
			"medium", "high", "high", "xhigh", "high", "max", "high");

	private final StringBuilder text = new StringBuilder();
	private final List<ToolCall> calls = new ArrayList<>();
	/** The line that ends the answer and has its tokens, or null before it */
	private JsonObject end;

	/**
	 * Writes the step for a client that calls the Ollama on its own computer:
	 * {@code chat}, the whole body to send to its {@code /api/chat} as it is.
	 */
	@Override
	public Map<String, Object> describeForClient(DesktopStepRequest request) throws IOException {
		return Map.of("chat", writeBody(request));
	}

	/**
	 * Writes the body of the chat call. A conversation that is longer than the
	 * model reads is refused with an error, as Ollama would otherwise leave out its
	 * oldest messages and answer without them.
	 *
	 * @param request the step
	 * @return the body
	 * @throws IOException when an attached file cannot be read
	 */
	static Map<String, Object> writeBody(DesktopStepRequest request) throws IOException {
		List<Map<String, Object>> messages = new ArrayList<>();
		// The instructions are the first message
		if (!ValueUtils.isBlank(request.systemPrompt())) {
			messages.add(Map.of("role", "system", "content", request.systemPrompt()));
		}
		for (DesktopMessage message : request.messages()) {
			messages.add(writeMessage(message));
		}

		Map<String, Object> body = new LinkedHashMap<>();
		body.put("model", request.model());
		body.put("stream", true);
		body.put("truncate", false);
		// Left out for a level Ollama does not know, which keeps the model's default
		if (request.effort() != null && THINKING.containsKey(request.effort())) {
			body.put("think", THINKING.get(request.effort()));
		}
		body.put("messages", messages);
		// Ollama does not run the tools. The model names the ones to call,
		// and SEMOSS runs them
		if (!request.tools().isEmpty()) {
			body.put(
					"tools", request
							.tools().stream().map(tool -> Map.of("type", "function", "function", Map.of("name",
									tool.name(), "description", tool.description(), "parameters", tool.schema())))
							.toList());
		}
		return body;
	}

	private static Map<String, Object> writeMessage(DesktopMessage message) throws IOException {
		Map<String, Object> written = new LinkedHashMap<>();
		written.put("role", message.role());
		written.put("content", message.text());
		// A tool's result says which tool it is from
		if (message.toolName() != null) {
			written.put("tool_name", message.toolName());
		}
		if (!message.calls().isEmpty()) {
			written.put("tool_calls",
					message.calls().stream()
							.map(call -> Map.of("function", Map.of("name", call.name(), "arguments", call.arguments())))
							.toList());
		}
		// Images are given as base64 alone, without a name or a type
		if (!message.attachments().isEmpty()) {
			List<String> images = new ArrayList<>();
			for (DesktopAttachment file : message.attachments()) {
				images.add(file.readBase64());
			}
			written.put("images", images);
		}
		return written;
	}

	@Override
	public DesktopStepAnswer run(DesktopStepRequest request, Consumer<String> onText) throws InterruptedException {
		return run(request, onText,
				ValueUtils.defaultIfBlank(ValueUtils.trimToNull(Utility.getDIHelperProperty(OLLAMA_URL)), DEFAULT_URL));
	}

	/** Asks the Ollama at an address */
	DesktopStepAnswer run(DesktopStepRequest request, Consumer<String> onText, String url) throws InterruptedException {
		// Each step has a connection of its own, so closing it ends this answer alone
		HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
		try {
			HttpRequest call = HttpRequest.newBuilder(URI.create(StringUtils.stripEnd(url, "/") + "/api/chat"))
					.header("Content-Type", "application/json")
					.POST(BodyPublishers.ofString(GSON.toJson(writeBody(request)))).build();
			// Reading holds its thread for as long as the model is silent, and this thread
			// stays free to be stopped
			FutureTask<DesktopStepAnswer> reading = new FutureTask<>(
					() -> readAnswer(client.send(call, BodyHandlers.ofInputStream()), onText));
			Thread.ofVirtual().name("ollama-answer").start(reading);
			// Waits for the whole answer. The other thread passes the text
			// on in the meantime
			return reading.get(DesktopStepRegistry.LONGEST_STEP.toMillis(), TimeUnit.MILLISECONDS);
		} catch (ExecutionException e) {
			throw new IllegalStateException(request.program().describeFailure(explain(e.getCause(), url)),
					e.getCause());
		} catch (TimeoutException e) {
			throw new IllegalStateException(
					request.program().describeFailure(
							"it did not finish within " + DesktopStepRegistry.LONGEST_STEP.toMinutes() + " minutes"),
					e);
		} catch (IOException | IllegalArgumentException e) {
			throw new IllegalStateException(request.program().describeFailure(e.getMessage()), e);
		} finally {
			// Closing the connection stops a model that still writes
			client.shutdownNow();
		}
	}

	/** Says why a call failed */
	private static String explain(Throwable failure, String url) {
		if (failure instanceof ConnectException) {
			return "nothing answers at " + url + ". Start Ollama, or set " + OLLAMA_URL + " to where it runs";
		}
		if (failure instanceof IOException) {
			classLogger.error("Failed to read the answer of Ollama at {}", url, failure);
			return "its answer could not be read";
		}
		return failure.getMessage();
	}

	/**
	 * Reads the answer while the model writes it.
	 */
	private DesktopStepAnswer readAnswer(HttpResponse<InputStream> response, Consumer<String> onText)
			throws IOException {
		try (BufferedReader lines = new BufferedReader(
				new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
			String line;
			while ((line = lines.readLine()) != null) {
				JsonObject object = DesktopJson.parseLine(line);
				if (object != null) {
					read(object, onText);
				}
			}
		}
		// The line that ends an answer never came: Ollama broke off, or refused the
		// call without saying why
		if (this.end == null) {
			throw new IllegalStateException(response.statusCode() == 200 ? "it ended before its answer was complete"
					: "it answered with the HTTP status " + response.statusCode());
		}
		return new DesktopStepAnswer(this.text.toString(), DesktopJson.number(this.end, "prompt_eval_count"),
				DesktopJson.number(this.end, "eval_count"), 0, 0, 0, List.copyOf(this.calls));
	}

	private void read(JsonObject line, Consumer<String> onText) {
		String error = DesktopJson.text(line, "error");
		// A line with an error ends the answer, such as when the model is not installed
		if (error != null) {
			throw new IllegalStateException(error);
		}
		JsonObject message = DesktopJson.object(line, "message");
		String part = DesktopJson.text(message, "content");
		if (part != null && !part.isEmpty()) {
			this.text.append(part);
			if (onText != null) {
				onText.accept(part);
			}
		}
		// Tool calls stand beside the text, each one whole
		JsonElement called = message == null ? null : message.get("tool_calls");
		if (called != null && called.isJsonArray()) {
			for (JsonElement call : called.getAsJsonArray()) {
				this.calls.add(DesktopParsedAnswer.parseCall(call.getAsJsonObject().get("function")));
			}
		}
		// The last line, which has the token counts
		if (Boolean.parseBoolean(DesktopJson.text(line, "done"))) {
			this.end = line;
		}
	}
}
