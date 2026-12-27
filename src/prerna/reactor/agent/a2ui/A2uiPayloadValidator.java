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
package prerna.reactor.agent.a2ui;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;
import org.json.JSONTokener;

import prerna.sablecc2.om.GenRowStruct;
import prerna.util.gson.GsonUtility;

/**
 * Validates A2UI 1.0 message batches shared by {@code ShowUI} and {@code RenderUI}.
 */
public final class A2uiPayloadValidator {

	public static final String CATALOG_ID = "urn:semoss:a2ui:1";
	/** The published basic catalog's id, accepted as an alias because the UI treats it as {@link #CATALOG_ID}. */
	public static final String SPEC_BASIC_CATALOG_ID = "https://a2ui.org/specification/v1_0/catalogs/basic/catalog.json";
	public static final int MAX_TITLE_LENGTH = 200;
	public static final int MAX_MESSAGES = 32;
	public static final int MAX_COMPONENTS = 128;
	public static final int MAX_DEPTH = 16;
	public static final int MAX_PAYLOAD_BYTES = 64 * 1024;

	private static final String COMPONENT_ID_RULE = "[A-Za-z_][A-Za-z0-9_]{0,127}";
	private static final Pattern COMPONENT_ID_PATTERN = Pattern.compile(COMPONENT_ID_RULE);
	private static final Set<String> INPUT_COMPONENTS = Set.of("TextField", "CheckBox", "ChoicePicker", "Slider",
			"DateTimeInput");

	private static final Set<String> ALLOWED_CATALOG_IDS = Set.of(CATALOG_ID, SPEC_BASIC_CATALOG_ID);

	private static final Set<String> SUPPORTED_COMPONENTS = Set.of(
			"Text", "Heading", "Row", "Column", "Grid", "List", "Card", "Stat", "Tabs", "Divider", "Badge",
			"Callout", "Table", "ComparisonTable", "Button", "TextField", "CheckBox", "ChoicePicker", "Slider",
			"DateTimeInput", "Image", "Video", "AudioPlayer", "Icon", "Modal");

	private static final Set<String> MESSAGE_OPERATIONS = Set.of(
			"createSurface", "updateComponents", "updateDataModel", "deleteSurface");

	private static final Set<String> FORBIDDEN_KEYS = Set.of("__proto__", "prototype", "constructor");

	/**
	 * The functions a payload may call: validators, boolean logic, formatting,
	 * {@code @index} for list items, and {@code openUrl}. All run locally in the UI on
	 * plain data; none is routed to the agent. Mirrors {@code A2UI_FUNCTION_NAMES} in
	 * {@code libs/a2ui}.
	 */
	private static final Set<String> ALLOWED_FUNCTIONS = Set.of("required", "regex", "length", "numeric", "email",
			"and", "or", "not", "formatString", "formatNumber", "formatCurrency", "formatDate", "pluralize", "openUrl",
			"@index");

	/** Functions that act on the page, so they may only run from a button's action. */
	private static final Set<String> ACTION_FUNCTIONS = Set.of("openUrl");

	/** What {@code openUrl} may open: https, http, mailto, tel, or a path on this site. */
	private static final Pattern OPENABLE_URL = Pattern.compile("^(?:https?:|mailto:|tel:|/(?!/))",
			Pattern.CASE_INSENSITIVE);

	/** Most items a list template may repeat over; the UI checks the data behind it. */
	public static final int MAX_TEMPLATE_ITEMS = 200;

	public record ValidationResult(String title, String surfaceId, int componentCount, JSONArray messages) {
	}

	private static final class SurfaceState {
		final String surfaceId;
		final Map<String, JSONObject> components = new LinkedHashMap<>();
		boolean sendDataModel;

		SurfaceState(String surfaceId) {
			this.surfaceId = surfaceId;
		}
	}

	private A2uiPayloadValidator() {
	}

	public static ValidationResult validateArguments(Map<String, Object> arguments, boolean requireButton) {
		Object title = arguments == null ? null : arguments.get("title");
		Object messages = arguments == null ? null : arguments.get("messages");
		return validate(title instanceof String text ? text : null, messages, requireButton);
	}

	public static ValidationResult validate(String rawTitle, Object rawMessages, boolean requireButton) {
		String title = rawTitle == null ? "" : rawTitle.trim();
		if (title.isEmpty()) {
			throw new IllegalArgumentException("title is required and must be non-empty.");
		}
		if (title.length() > MAX_TITLE_LENGTH) {
			throw new IllegalArgumentException("title must be at most " + MAX_TITLE_LENGTH + " characters.");
		}

		JSONArray messages = parseMessages(rawMessages);
		if (messages.length() < 1 || messages.length() > MAX_MESSAGES) {
			throw new IllegalArgumentException(
					"messages must contain between 1 and " + MAX_MESSAGES + " entries (got " + messages.length() + ").");
		}
		int byteLength = messages.toString().getBytes(StandardCharsets.UTF_8).length;
		if (byteLength > MAX_PAYLOAD_BYTES) {
			throw new IllegalArgumentException(
					"messages JSON exceeds the " + MAX_PAYLOAD_BYTES + " byte limit (" + byteLength + " bytes).");
		}

		scanForbiddenKeys(messages, "messages");

		Map<String, SurfaceState> activeSurfaces = new LinkedHashMap<>();
		for (int i = 0; i < messages.length(); i++) {
			Object entry = messages.get(i);
			if (!(entry instanceof JSONObject msg)) {
				throw new IllegalArgumentException("messages[" + i + "] must be a JSON object.");
			}
			applyMessage(msg, i, activeSurfaces);
		}

		if (activeSurfaces.size() != 1) {
			throw new IllegalArgumentException(
					"The message batch must leave exactly one active surface (found " + activeSurfaces.size() + ").");
		}

		SurfaceState surface = activeSurfaces.values().iterator().next();
		validateSurfaceGraph(surface, requireButton);

		return new ValidationResult(title, surface.surfaceId, surface.components.size(), messages);
	}

	private static JSONArray parseMessages(Object rawMessages) {
		if (rawMessages == null) {
			throw new IllegalArgumentException("messages is required.");
		}
		if (rawMessages instanceof GenRowStruct grs) {
			rawMessages = grs.getAllValues();
		}
		if (rawMessages instanceof JSONArray arr) {
			return arr;
		}
		if (rawMessages instanceof Collection<?> col) {
			return new JSONArray(GsonUtility.getDefaultGson().toJson(col));
		}
		if (rawMessages instanceof String text) {
			String trimmed = text.trim();
			if (trimmed.isEmpty()) {
				throw new IllegalArgumentException("messages must not be empty.");
			}
			try {
				Object parsed = new JSONTokener(trimmed).nextValue();
				if (parsed instanceof JSONArray arr) {
					return arr;
				}
			} catch (JSONException e) {
				throw new IllegalArgumentException("messages must be valid JSON: " + e.getMessage(), e);
			}
		}
		throw new IllegalArgumentException("messages must be a non-empty array of A2UI 1.0 message objects.");
	}

	private static void scanForbiddenKeys(Object node, String path) {
		scan(node, path, null, false);
	}

	/**
	 * Walks the payload for prototype keys and function calls. A call must name an allowed
	 * function; a page-acting one ({@code openUrl}) may only be a button's
	 * {@code action.functionCall}.
	 *
	 * @param parentKey the key holding {@code node}, which is how an action is recognized
	 * @param inAction  whether {@code node} sits inside a button's action function call
	 */
	private static void scan(Object node, String path, String parentKey, boolean inAction) {
		if (node instanceof JSONObject obj) {
			for (String key : obj.keySet()) {
				if (FORBIDDEN_KEYS.contains(key)) {
					throw new IllegalArgumentException(
							"Forbidden key \"" + key + "\" found at " + path + "." + key
									+ ". Prototype keys are not permitted.");
				}
				Object value = obj.get(key);
				if ("functionCall".equals(key)) {
					assertActionFunctionCall(parentKey, value, path + "." + key);
				}
				if ("@call".equals(key)) {
					assertCallAllowed(String.valueOf(value), inAction, path + "." + key);
				}
				scan(value, path + "." + key, key, inAction || ("functionCall".equals(key) && "action".equals(parentKey)));
			}
		} else if (node instanceof JSONArray arr) {
			for (int i = 0; i < arr.length(); i++) {
				scan(arr.get(i), path + "[" + i + "]", parentKey, inAction);
			}
		}
	}

	private static void assertCallAllowed(String name, boolean inAction, String path) {
		if (!ALLOWED_FUNCTIONS.contains(name)) {
			throw new IllegalArgumentException("The interface calls \"" + name + "\" at " + path
					+ ", which is not supported. Use only " + String.join(", ", new java.util.TreeSet<>(ALLOWED_FUNCTIONS))
					+ ".");
		}
		if (ACTION_FUNCTIONS.contains(name) && !inAction) {
			throw new IllegalArgumentException(
					"\"" + name + "\" at " + path + " can only run from a button, as its action.functionCall.");
		}
	}

	private static void assertActionFunctionCall(String parentKey, Object call, String path) {
		Object name = call instanceof JSONObject callObject ? callObject.opt("@call") : null;
		if (!"action".equals(parentKey) || !(name instanceof String fn) || !ACTION_FUNCTIONS.contains(fn)) {
			throw new IllegalArgumentException("A button action at " + path + " may only call "
					+ String.join(", ", ACTION_FUNCTIONS) + "; use an event to tell the agent something.");
		}
		JSONObject args = ((JSONObject) call).optJSONObject("args");
		Object url = args == null ? null : args.opt("url");
		if (url instanceof String text && !OPENABLE_URL.matcher(text.trim()).find()) {
			throw new IllegalArgumentException(
					"openUrl at " + path + " opens only https, http, mailto and tel links, or a path on this site.");
		}
	}

	private static void applyMessage(JSONObject msg, int index, Map<String, SurfaceState> activeSurfaces) {
		Object version = msg.opt("version");
		if (!"1.0".equals(version)) {
			throw new IllegalArgumentException(
					"messages[" + index + "].version must be \"1.0\" (got \"" + version + "\").");
		}

		String op = null;
		for (String candidate : MESSAGE_OPERATIONS) {
			if (msg.has(candidate) && !msg.isNull(candidate)) {
				if (op != null) {
					throw new IllegalArgumentException("messages[" + index + "] contains multiple operations ("
							+ op + ", " + candidate + ").");
				}
				op = candidate;
			}
		}
		if (op == null) {
			throw new IllegalArgumentException("messages[" + index
					+ "] must specify one of createSurface, updateComponents, updateDataModel, or deleteSurface.");
		}

		JSONObject payload = msg.optJSONObject(op);
		if (payload == null) {
			throw new IllegalArgumentException("messages[" + index + "]." + op + " must be an object.");
		}

		String surfaceId = trimmedString(payload.opt("surfaceId"));
		if (surfaceId == null || surfaceId.length() > 100) {
			throw new IllegalArgumentException("messages[" + index + "]." + op + ".surfaceId must contain 1–100 characters.");
		}

		switch (op) {
		case "createSurface" -> {
			if (activeSurfaces.containsKey(surfaceId)) {
				throw new IllegalArgumentException(
						"Duplicate createSurface for active surfaceId \"" + surfaceId + "\".");
			}
			String catalogId = trimmedString(payload.opt("catalogId"));
			if (catalogId == null || !ALLOWED_CATALOG_IDS.contains(catalogId)) {
				throw new IllegalArgumentException("messages[" + index
						+ "].createSurface.catalogId must be \"" + CATALOG_ID + "\".");
			}
			SurfaceState state = new SurfaceState(surfaceId);
			state.sendDataModel = payload.optBoolean("sendDataModel", false);
			JSONArray components = payload.optJSONArray("components");
			if (payload.has("components") && components == null) {
				throw new IllegalArgumentException(
						"messages[" + index + "].createSurface.components must be an array.");
			}
			if (components != null) {
				upsertComponents(state, components, "messages[" + index + "].createSurface.components");
			}
			activeSurfaces.put(surfaceId, state);
		}
		case "updateComponents" -> {
			SurfaceState state = activeSurfaces.get(surfaceId);
			if (state == null) {
				throw new IllegalArgumentException(
						"messages[" + index + "].updateComponents references unknown surface \"" + surfaceId + "\".");
			}
			JSONArray components = payload.optJSONArray("components");
			if (components == null || components.length() == 0) {
				throw new IllegalArgumentException(
						"messages[" + index + "].updateComponents.components must be a non-empty array.");
			}
			upsertComponents(state, components, "messages[" + index + "].updateComponents.components");
		}
		case "updateDataModel" -> {
			if (!activeSurfaces.containsKey(surfaceId)) {
				throw new IllegalArgumentException(
						"messages[" + index + "].updateDataModel references unknown surface \"" + surfaceId + "\".");
			}
		}
		case "deleteSurface" -> {
			if (activeSurfaces.remove(surfaceId) == null) {
				throw new IllegalArgumentException(
						"messages[" + index + "].deleteSurface references unknown surface \"" + surfaceId + "\".");
			}
		}
		default -> throw new IllegalArgumentException("Unsupported operation: " + op);
		}
	}

	private static void upsertComponents(SurfaceState state, JSONArray components, String path) {
		for (int i = 0; i < components.length(); i++) {
			Object item = components.get(i);
			if (!(item instanceof JSONObject comp)) {
				throw new IllegalArgumentException(path + "[" + i + "] must be a component object.");
			}
			Object rawId = comp.opt("id");
			if (!(rawId instanceof String id) || !COMPONENT_ID_PATTERN.matcher(id).matches()) {
				throw new IllegalArgumentException(path + "[" + i
						+ "].id must match " + COMPONENT_ID_RULE + " (got \"" + rawId + "\").");
			}
			String type = trimmedString(comp.opt("component"));
			if (type == null || !SUPPORTED_COMPONENTS.contains(type)) {
				throw new IllegalArgumentException(path + "[" + i + "] component \"" + type
						+ "\" is not supported. Supported components: " + String.join(", ", SUPPORTED_COMPONENTS));
			}
			if (INPUT_COMPONENTS.contains(type)) {
				validateInputBinding(comp, path + "[" + i + "]");
			}
			state.components.put(id, comp);
			if (state.components.size() > MAX_COMPONENTS) {
				throw new IllegalArgumentException(
						"Surface \"" + state.surfaceId + "\" exceeds the " + MAX_COMPONENTS + " component limit.");
			}
		}
	}

	private static void validateInputBinding(JSONObject input, String path) {
		if ("obscured".equals(input.opt("variant"))) {
			throw new IllegalArgumentException(path + ".variant cannot be obscured.");
		}
	}

	/** An input binds to an absolute path, or, inside a list template, to a path relative to its row. */
	private static void validateInputPath(String id, JSONObject input, boolean scoped) {
		JSONObject binding = input.optJSONObject("value");
		String dataPath = binding == null ? null : trimmedString(binding.opt("@path"));
		if (dataPath == null || (!scoped && !dataPath.startsWith("/"))) {
			throw new IllegalArgumentException("Component \"" + id + "\" value must bind to "
					+ (scoped ? "a" : "an absolute") + " @path in the data model.");
		}
	}

	/** Visible text is a non-blank literal, or a binding or function call that computes it. */
	private static boolean isVisibleText(Object value) {
		return value instanceof JSONObject || trimmedString(value) != null;
	}

	private static void validateSurfaceGraph(SurfaceState surface, boolean requireButton) {
		if (!surface.components.containsKey("root")) {
			throw new IllegalArgumentException(
					"Surface \"" + surface.surfaceId + "\" is missing a required \"root\" component.");
		}

		Set<String> visited = new HashSet<>();
		int[] buttonCount = new int[1];
		walkComponent("root", surface.components, visited, 1, buttonCount, false);

		if (visited.size() < surface.components.size()) {
			for (String definedId : surface.components.keySet()) {
				if (!visited.contains(definedId)) {
					throw new IllegalArgumentException(
							"Component \"" + definedId + "\" is not reachable from \"root\".");
				}
			}
		}

		if (requireButton && buttonCount[0] == 0) {
			throw new IllegalArgumentException(
					"ShowUI surfaces require at least one Button with action.event (use RenderUI for display-only surfaces).");
		}
		if (requireButton && !surface.sendDataModel && hasInput(surface) && !sendsValues(surface)) {
			throw new IllegalArgumentException(
					"A form must send its values: give the Button's action.event a context that binds each input, "
							+ "such as {\"name\":{\"@path\":\"/name\"}}, or set sendDataModel to true on createSurface.");
		}
	}

	private static boolean hasInput(SurfaceState surface) {
		return surface.components.values().stream().anyMatch(comp -> INPUT_COMPONENTS.contains(comp.optString("component")));
	}

	/** Whether some Button's event names at least one value to send back. */
	private static boolean sendsValues(SurfaceState surface) {
		return surface.components.values().stream().anyMatch(comp -> {
			JSONObject action = "Button".equals(comp.optString("component")) ? comp.optJSONObject("action") : null;
			JSONObject event = action == null ? null : action.optJSONObject("event");
			JSONObject context = event == null ? null : event.optJSONObject("context");
			return context != null && !context.isEmpty();
		});
	}

	private static void walkComponent(String id, Map<String, JSONObject> components, Set<String> visited, int depth,
			int[] buttonCount, boolean scoped) {
		if (depth > MAX_DEPTH) {
			throw new IllegalArgumentException(
					"Component tree exceeds maximum nesting depth of " + MAX_DEPTH + " at \"" + id + "\".");
		}
		if (!visited.add(id)) {
			throw new IllegalArgumentException(
					"Component \"" + id + "\" is referenced multiple times or forms a cycle; the graph must be a tree.");
		}

		JSONObject comp = components.get(id);
		if (comp == null) {
			throw new IllegalArgumentException("Referenced component \"" + id + "\" is not defined.");
		}

		String type = comp.getString("component");
		switch (type) {
		case "Row", "Column", "List", "Grid" -> {
			Object rawChildren = comp.opt("children");
			if (rawChildren instanceof JSONObject template) {
				// A template repeats one component per item of a list in the data model
				String templateId = trimmedString(template.opt("componentId"));
				if (templateId == null || trimmedString(template.opt("path")) == null) {
					throw new IllegalArgumentException(type + " \"" + id
							+ "\" template needs a componentId and a path to the list.");
				}
				requireChildDefined(id, templateId, components);
				walkComponent(templateId, components, visited, depth + 1, buttonCount, true);
			} else if (rawChildren instanceof JSONArray children) {
				for (int i = 0; i < children.length(); i++) {
					Object child = children.get(i);
					if (!(child instanceof String childId) || childId.isBlank()) {
						throw new IllegalArgumentException(
								type + " \"" + id + "\".children[" + i + "] must be a component ID string.");
					}
					requireChildDefined(id, childId, components);
					walkComponent(childId, components, visited, depth + 1, buttonCount, scoped);
				}
			} else {
				throw new IllegalArgumentException(type + " \"" + id
						+ "\" requires children as an array of component IDs or a {path, componentId} template.");
			}
		}
		case "Card" -> {
			String childId = trimmedString(comp.opt("child"));
			if (childId == null) {
				throw new IllegalArgumentException("Card \"" + id + "\" requires a \"child\" component ID.");
			}
			requireChildDefined(id, childId, components);
			walkComponent(childId, components, visited, depth + 1, buttonCount, scoped);
		}
		case "Tabs" -> {
			JSONArray tabs = comp.optJSONArray("tabs");
			if (tabs == null || tabs.length() == 0) {
				throw new IllegalArgumentException("Tabs \"" + id + "\" requires a non-empty \"tabs\" array.");
			}
			for (int i = 0; i < tabs.length(); i++) {
				JSONObject tab = tabs.optJSONObject(i);
				if (tab == null) {
					throw new IllegalArgumentException("Tabs \"" + id + "\".tabs[" + i + "] must be an object.");
				}
				String childId = trimmedString(tab.opt("child"));
				if (childId == null) {
					throw new IllegalArgumentException(
							"Tabs \"" + id + "\".tabs[" + i + "] requires a \"child\" component ID.");
				}
				requireChildDefined(id, childId, components);
				walkComponent(childId, components, visited, depth + 1, buttonCount, scoped);
			}
		}
		case "Modal" -> {
			String triggerId = trimmedString(comp.opt("trigger"));
			String contentId = trimmedString(comp.opt("content"));
			if (triggerId == null || contentId == null) {
				throw new IllegalArgumentException("Modal \"" + id + "\" needs a trigger and a content component ID.");
			}
			requireChildDefined(id, triggerId, components);
			requireChildDefined(id, contentId, components);
			walkComponent(triggerId, components, visited, depth + 1, buttonCount, scoped);
			walkComponent(contentId, components, visited, depth + 1, buttonCount, scoped);
		}
		case "Button" -> {
			String childId = trimmedString(comp.opt("child"));
			if (childId == null) {
				throw new IllegalArgumentException("Button \"" + id + "\" needs a child: a Text component with a visible label.");
			}
			requireChildDefined(id, childId, components);
			JSONObject child = components.get(childId);
			if (!"Text".equals(child.opt("component")) || !isVisibleText(child.opt("text"))) {
				throw new IllegalArgumentException("Button \"" + id + "\" needs a Text child with a visible label.");
			}
			walkComponent(childId, components, visited, depth + 1, buttonCount, scoped);
			JSONObject action = comp.optJSONObject("action");
			if (action == null || (!action.has("event") && !action.has("functionCall"))) {
				throw new IllegalArgumentException(
						"Button \"" + id + "\" needs an action: an event, or a functionCall to openUrl.");
			}
			if (action.has("event")) {
				Object event = action.opt("event");
				Object name = event instanceof JSONObject eventObject ? eventObject.opt("name") : event;
				if (trimmedString(name) == null) {
					throw new IllegalArgumentException("Button \"" + id + "\" needs an action.event name.");
				}
				// only a button that answers the agent counts for a ShowUI form
				buttonCount[0]++;
			}
		}
		default -> {
			// Leaf component
			if (INPUT_COMPONENTS.contains(type)) {
				validateInputPath(id, comp, scoped);
			}
		}
		}
	}

	private static void requireChildDefined(String parentId, String childId, Map<String, JSONObject> components) {
		if (!components.containsKey(childId)) {
			throw new IllegalArgumentException(
					"Component \"" + parentId + "\" references unknown child \"" + childId + "\".");
		}
	}

	private static String trimmedString(Object value) {
		if (!(value instanceof String str)) {
			return null;
		}
		String trimmed = str.trim();
		return trimmed.isEmpty() ? null : trimmed;
	}
}
