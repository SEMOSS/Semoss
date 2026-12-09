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
package prerna.reactor.agent.mcp;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;

import prerna.util.ValueUtils;
import prerna.util.gson.GsonUtility;

/**
 * A short line the model writes on each tool call to tell the user what the call
 * does, such as "Searching March invoices", shown by the Playground in place of
 * the tool's name.
 *
 * <p>
 * The model writes it as a reserved argument, {@link #ARGUMENT}, which
 * {@link #addToTools(List)} adds to every tool it is offered. When the reply
 * comes back, {@link #extract(Map)} takes the argument out of the call's
 * arguments, so no tool ever receives it, and keeps it on the call as
 * {@link #FIELD}. When the conversation is sent to the model again,
 * {@link #restoreInHistory(JsonObject)} puts it back in the arguments, so the
 * model sees its own earlier calls as it wrote them.
 */
public final class ToolActivityDescription {

	private static final Logger classLogger = LogManager.getLogger(ToolActivityDescription.class);
	private static final Gson GSON = GsonUtility.getDefaultGson();

	/** The reserved argument the model writes the line in. */
	public static final String ARGUMENT = "smss_activity_description";

	/** The tool call's field holding the line once it is out of the arguments. */
	public static final String FIELD = "activity_description";

	/**
	 * The room option that turns the line off with {@code false}; it is on by
	 * default.
	 */
	public static final String ROOM_OPTION = "toolActivityDescriptions";

	/** The longest line kept; a longer one is cut. */
	static final int MAX_LENGTH = 200;

	/** What the model is told the argument is for. */
	static final String ARGUMENT_DESCRIPTION = "A short present-tense phrase, under 10 words, telling the user "
			+ "what this call does, such as 'Searching March invoices' or 'Reading the onboarding guide'. "
			+ "Shown to the user in place of the tool's name. It is not passed to the tool.";

	/** The keys a tool definition may hold its input schema under. */
	private static final List<String> SCHEMA_KEYS = List.of("inputSchema", "input_schema", "parameters");

	private ToolActivityDescription() {
	}

	/**
	 * Whether a room's options leave the line on: on unless {@link #ROOM_OPTION}
	 * is {@code false}.
	 */
	public static boolean isEnabled(Map<String, Object> roomOptions) {
		Object value = roomOptions == null ? null : roomOptions.get(ROOM_OPTION);
		return !(Boolean.FALSE.equals(value) || "false".equalsIgnoreCase(String.valueOf(value).trim()));
	}

	/**
	 * Whether a tool leaves the line on: on unless its
	 * {@code _meta.SMSS_MCP_UI.showActivityDescription} is {@code false}.
	 */
	public static boolean isEnabledForTool(Map<String, Object> tool) {
		Map<String, Object> meta = tool == null ? null : ValueUtils.toStringKeyMap(tool.get("_meta"));
		Map<String, Object> ui = meta == null ? null : ValueUtils.toStringKeyMap(meta.get(MCPUtility.SMSS_MCP_UI));
		Object value = ui == null ? null : ui.get(MCPUtility.UI_SHOW_ACTIVITY_DESCRIPTION);
		return !(Boolean.FALSE.equals(value) || "false".equalsIgnoreCase(String.valueOf(value).trim()));
	}

	/**
	 * Copies of the tools with {@link #ARGUMENT} added as their schema's first
	 * property. The tools passed in are not changed. A tool without an object
	 * schema, such as a provider's built-in tool, one that already declares a
	 * property of that name, or one whose UI metadata turns the line off
	 * ({@link #isEnabledForTool(Map)}), is copied as it is.
	 */
	public static List<Map<String, Object>> addToTools(List<Map<String, Object>> tools) {
		List<Map<String, Object>> result = new ArrayList<>();
		if (tools == null) {
			return result;
		}
		for (Map<String, Object> tool : tools) {
			result.add(addToTool(tool));
		}
		return result;
	}

	private static Map<String, Object> addToTool(Map<String, Object> tool) {
		if (tool == null) {
			return null;
		}
		Map<String, Object> copy = new LinkedHashMap<>(tool);
		// A tool can turn the line off in its UI metadata
		if (!isEnabledForTool(tool)) {
			return copy;
		}
		// OpenAI style keeps the schema in function.parameters
		Map<String, Object> function = ValueUtils.toStringKeyMap(tool.get("function"));
		if (function != null) {
			Map<String, Object> functionCopy = new LinkedHashMap<>(function);
			if (addToSchemaIn(functionCopy)) {
				copy.put("function", functionCopy);
			}
			return copy;
		}
		addToSchemaIn(copy);
		return copy;
	}

	/** Replaces the schema in the map with one holding the argument; false when none. */
	private static boolean addToSchemaIn(Map<String, Object> holder) {
		for (String key : SCHEMA_KEYS) {
			Map<String, Object> schema = ValueUtils.toStringKeyMap(holder.get(key));
			if (schema == null) {
				continue;
			}
			Object type = schema.get("type");
			if (type != null && !"object".equals(type)) {
				return false;
			}
			Map<String, Object> properties = ValueUtils.toStringKeyMap(schema.get("properties"));
			if (properties != null && properties.containsKey(ARGUMENT)) {
				return false;
			}
			// First, so the model tends to write it first and it streams early
			Map<String, Object> newProperties = new LinkedHashMap<>();
			Map<String, Object> property = new LinkedHashMap<>();
			property.put("type", "string");
			property.put("description", ARGUMENT_DESCRIPTION);
			newProperties.put(ARGUMENT, property);
			if (properties != null) {
				newProperties.putAll(properties);
			}
			Map<String, Object> newSchema = new LinkedHashMap<>(schema);
			newSchema.putIfAbsent("type", "object");
			newSchema.put("properties", newProperties);
			holder.put(key, newSchema);
			return true;
		}
		return false;
	}

	/**
	 * Takes {@link #ARGUMENT} out of a tool call's arguments and keeps its text on
	 * the call as {@link #FIELD}. Arguments given as JSON text stay JSON text. A
	 * call already handled keeps its line; a blank one leaves no field.
	 *
	 * @param toolCall a tool call map from a model reply; changed in place
	 * @return the line, or null when there is none
	 */
	public static String extract(Map<String, Object> toolCall) {
		if (toolCall == null) {
			return null;
		}
		String found = null;
		Object args = toolCall.containsKey("arguments") ? toolCall.get("arguments") : toolCall.get("input");
		String argsKey = toolCall.containsKey("arguments") ? "arguments" : "input";
		if (args instanceof Map<?, ?>) {
			Map<String, Object> map = ValueUtils.toStringKeyMap(args);
			if (map != null && map.containsKey(ARGUMENT)) {
				Map<String, Object> stripped = new LinkedHashMap<>(map);
				found = clean(stripped.remove(ARGUMENT));
				toolCall.put(argsKey, stripped);
			}
		} else if (args instanceof String json && json.contains(ARGUMENT)) {
			try {
				JsonElement parsed = JsonParser.parseString(json);
				if (parsed.isJsonObject() && parsed.getAsJsonObject().has(ARGUMENT)) {
					JsonObject obj = parsed.getAsJsonObject();
					JsonElement value = obj.remove(ARGUMENT);
					found = clean(value != null && value.isJsonPrimitive() ? value.getAsString() : null);
					toolCall.put(argsKey, GSON.toJson(obj));
				}
			} catch (Exception e) {
				classLogger.debug("Tool call arguments are not JSON; activity description left in place", e);
			}
		}
		if (found != null) {
			toolCall.put(FIELD, found);
			return found;
		}
		return clean(toolCall.get(FIELD));
	}

	/**
	 * Takes {@link #ARGUMENT} out of arguments about to go to a tool.
	 *
	 * @param arguments the arguments; changed in place
	 * @return the line, or null when there is none
	 */
	public static String strip(Map<String, Object> arguments) {
		if (arguments == null || !arguments.containsKey(ARGUMENT)) {
			return null;
		}
		return clean(arguments.remove(ARGUMENT));
	}

	/**
	 * Puts a serialized tool call's {@link #FIELD} back in its arguments as
	 * {@link #ARGUMENT}, first, for the conversation sent to the model.
	 *
	 * @param toolCall a tool call as serialized for the model; changed in place
	 */
	public static void restoreInHistory(JsonObject toolCall) {
		if (toolCall == null) {
			return;
		}
		JsonElement field = toolCall.get(FIELD);
		if (field == null || !field.isJsonPrimitive()) {
			return;
		}
		String line = clean(field.getAsString());
		if (line == null) {
			return;
		}
		JsonElement args = toolCall.get("arguments");
		if (args == null || args.isJsonNull()) {
			toolCall.add("arguments", withLine(new JsonObject(), line));
		} else if (args.isJsonObject()) {
			toolCall.add("arguments", withLine(args.getAsJsonObject(), line));
		} else if (args.isJsonPrimitive() && args.getAsJsonPrimitive().isString()) {
			try {
				JsonElement parsed = JsonParser.parseString(args.getAsString());
				if (parsed.isJsonObject()) {
					toolCall.add("arguments", new JsonPrimitive(GSON.toJson(withLine(parsed.getAsJsonObject(), line))));
				}
			} catch (Exception e) {
				classLogger.debug("Tool call arguments are not JSON; activity description not restored", e);
			}
		}
	}

	private static JsonObject withLine(JsonObject args, String line) {
		if (args.has(ARGUMENT)) {
			return args;
		}
		JsonObject ordered = new JsonObject();
		ordered.addProperty(ARGUMENT, line);
		for (Map.Entry<String, JsonElement> entry : args.entrySet()) {
			ordered.add(entry.getKey(), entry.getValue());
		}
		return ordered;
	}

	private static String clean(Object value) {
		if (!(value instanceof String text)) {
			return null;
		}
		String trimmed = text.trim().replaceAll("\\s+", " ");
		if (trimmed.isEmpty()) {
			return null;
		}
		return trimmed.length() > MAX_LENGTH ? trimmed.substring(0, MAX_LENGTH) : trimmed;
	}
}
