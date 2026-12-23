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

import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;
import com.google.gson.ToNumberPolicy;
import com.google.gson.reflect.TypeToken;

import prerna.util.ValueUtils;

/**
 * What the model said and the tools it wants to call, found in the
 * {@link DesktopStepAnswer} a program gave. A program that does not name its
 * tool calls beside its text writes both as one JSON object:
 *
 * <pre>
 * {"message": "Looking it up.", "tool_calls": [{"name": "ReadTable", "arguments": {"table": "SALES"}}]}
 * {"message": "Looking it up.", "tool_calls": [{"name": "ReadTable", "arguments": "{\"table\": \"SALES\"}"}]}
 * </pre>
 *
 * @param message what the model says to the person, or an empty text
 * @param calls   the tools to call, in order
 */
public record DesktopParsedAnswer(String message, List<ToolCall> calls) {

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping()
			.setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();
	private static final Type ARGUMENTS_TYPE = new TypeToken<LinkedHashMap<String, Object>>() {
	}.getType();
	static final String MESSAGE = "message";
	private static final String TOOL_CALLS = "tool_calls";

	/**
	 * One tool the model wants to call.
	 *
	 * @param name      the tool's name
	 * @param arguments its arguments by name
	 */
	public record ToolCall(String name, Map<String, Object> arguments) {
	}

	/**
	 * Finds the message and the tool calls in a program's answer.
	 *
	 * @param answer the answer
	 * @param inJson whether its text is the JSON object that holds both
	 * @return the message and the tool calls
	 * @throws IllegalArgumentException when the answer is empty, or a tool call in
	 *                                  it cannot be read, with what is wrong with
	 *                                  it
	 */
	public static DesktopParsedAnswer parse(DesktopStepAnswer answer, boolean inJson) {
		// When the tool calls came beside the text, the text is the message as it is
		return answer.calls().isEmpty() ? parse(answer.text(), inJson)
				: new DesktopParsedAnswer(ValueUtils.toStringOrEmpty(answer.text()), answer.calls());
	}

	/**
	 * Reads the text a program answered with. A text that should be a JSON object
	 * and is not one is what the model says, with no tool called.
	 */
	static DesktopParsedAnswer parse(String text, boolean inJson) {
		String answer = ValueUtils.requireNonBlank(text, "it is empty");
		JsonObject json = inJson ? parseObject(answer) : null;
		// The whole text is what the model says
		if (json == null) {
			return new DesktopParsedAnswer(answer, List.of());
		}

		JsonElement message = json.get(MESSAGE);
		String said = message != null && message.isJsonPrimitive() ? message.getAsString() : "";
		List<ToolCall> calls = new ArrayList<>();
		JsonElement listed = json.get(TOOL_CALLS);
		if (listed != null && listed.isJsonArray()) {
			listed.getAsJsonArray().forEach(call -> calls.add(parseCall(call)));
		}
		// Nothing for the person to read and nothing to run, so the
		// model is asked again
		if (calls.isEmpty() && ValueUtils.isBlank(said)) {
			throw new IllegalArgumentException("it has no message and no tool call");
		}
		return new DesktopParsedAnswer(said, List.copyOf(calls));
	}

	/**
	 * Reads the tool calls a program named beside its text.
	 *
	 * @param calls the list of calls, each with its {@code name} and its
	 *              {@code arguments}, or null for none
	 * @return the calls, in order
	 * @throws IllegalArgumentException when it is not such a list
	 */
	public static List<ToolCall> parseCalls(Object calls) {
		if (calls == null) {
			return List.of();
		}
		JsonElement listed = GSON.toJsonTree(calls);
		if (!listed.isJsonArray()) {
			throw new IllegalArgumentException("the tool calls are not a list");
		}
		return listed.getAsJsonArray().asList().stream().map(DesktopParsedAnswer::parseCall).toList();
	}

	/**
	 * Reads the JSON object of an answer, with or without a code fence around it.
	 *
	 * @param answer the program's answer
	 * @return the object, or null when the answer is ordinary text
	 */
	private static JsonObject parseObject(String answer) {
		String json = answer;
		// Some models put a code fence around their JSON
		if (json.startsWith("```") && json.endsWith("```") && json.indexOf('\n') > 0) {
			json = json.substring(json.indexOf('\n'), json.length() - 3).trim();
		}
		if (!json.startsWith("{")) {
			return null;
		}
		try {
			JsonObject object = JsonParser.parseString(json).getAsJsonObject();
			// An object with neither field is something the model shows the person
			return object.has(MESSAGE) || object.has(TOOL_CALLS) ? object : null;
		} catch (JsonParseException | IllegalStateException e) {
			// Text about JSON can start with a brace too; only a broken answer names the
			// field of the tool calls
			if (json.contains("\"" + TOOL_CALLS + "\"")) {
				throw new IllegalArgumentException("it is not complete, valid JSON", e);
			}
			return null;
		}
	}

	/**
	 * Reads a tool call, whose arguments can be an object or a text that holds one
	 */
	static ToolCall parseCall(JsonElement element) {
		JsonObject call = element != null && element.isJsonObject() ? element.getAsJsonObject() : new JsonObject();
		JsonElement named = call.get("name");
		String name = ValueUtils.requireNonBlank(named != null && named.isJsonPrimitive() ? named.getAsString() : null,
				"a tool call has no name");
		JsonElement arguments = call.get("arguments");
		try {
			// Arguments that were written as a text hold the object in it
			if (arguments != null && arguments.isJsonPrimitive()) {
				String held = arguments.getAsString();
				arguments = ValueUtils.isBlank(held) ? null : JsonParser.parseString(held);
			}
			Map<String, Object> values = arguments == null || arguments.isJsonNull() ? new LinkedHashMap<>()
					: GSON.fromJson(arguments.getAsJsonObject(), ARGUMENTS_TYPE);
			return new ToolCall(name, values);
		} catch (JsonParseException | IllegalStateException e) {
			throw new IllegalArgumentException("the arguments of the tool call " + name + " are not a JSON object", e);
		}
	}
}
