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
package prerna.util.smssjson;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;

/**
 * The catalog settings smss.json holds for one engine or project, read from the
 * file or from the security database. A field the file leaves out is null, and
 * the database keeps its value for it; so a file holding only a name does not
 * clear the description.
 *
 * The file is JSON that Gson reads leniently, so comments are allowed. Writing
 * it renders the whole file again: comments are not kept, but members this
 * version does not read, such as {@code environments}, are.
 *
 * @param name         the display name, or null
 * @param description  the description, or null; an empty string clears it
 * @param dependencies the manual dependencies by alias, in file order, or null
 * @param metadata     every other metadata key: a String for a key that takes
 *                     one value, a List of Strings for one that takes many; or
 *                     null
 * @param warnings     what could not be read, in words for the person who wrote
 *                     the file
 */
public record SmssJson(String name, String description, Map<String, DependencyEntry> dependencies,
		Map<String, Object> metadata, List<String> warnings) {

	/** The file's name, at the top of the item's assets folder */
	public static final String FILE_NAME = "smss.json";

	/** The member that holds the display name */
	public static final String NAME = "name";
	/** The member that holds the description */
	public static final String DESCRIPTION = "description";
	/** The member that holds the dependencies */
	public static final String DEPENDENCIES = "dependencies";
	/** The member that holds the other metadata */
	public static final String METADATA = "metadata";

	/** The first line of the file, for the people and tools that open it */
	static final String HEADER_COMMENT = "// The source of truth for this item's catalog name, description, dependencies"
			+ " and metadata. Edits here update the catalog, and catalog edits update this file.";

	private static final Set<String> FIELDS = Set.of(NAME, DESCRIPTION, DEPENDENCIES, METADATA);
	private static final Gson GSON = new GsonBuilder().setPrettyPrinting().disableHtmlEscaping().create();

	/**
	 * One dependency: in the file, the id alone or {@code { "id", "description" }}.
	 *
	 * @param id          the engine id or project id it names
	 * @param description what it is for, or null
	 */
	public record DependencyEntry(String id, String description) {
		public DependencyEntry {
			Objects.requireNonNull(id, "id");
			description = description == null || description.isBlank() ? null : description.strip();
		}

		private JsonElement toJson() {
			if (description == null) {
				return new JsonPrimitive(id);
			}
			JsonObject json = new JsonObject();
			json.addProperty("id", id);
			json.addProperty("description", description);
			return json;
		}
	}

	public SmssJson {
		dependencies = dependencies == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(dependencies));
		metadata = metadata == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
		warnings = warnings == null ? List.of() : List.copyOf(warnings);
	}

	/**
	 * Parses the file's text into its top-level object.
	 *
	 * @param text the file's text
	 * @return the top-level object
	 * @throws JsonParseException when the text is not JSON or does not hold an
	 *                            object
	 */
	static JsonObject parseObject(String text) {
		JsonElement root = JsonParser.parseString(text);
		if (!root.isJsonObject()) {
			throw new JsonParseException("The top-level value must be an object");
		}
		return root.getAsJsonObject();
	}

	/**
	 * Reads smss.json text. Nothing in it fails the read: what cannot be used is
	 * left out and described in {@link #warnings()}, so the rest still applies.
	 *
	 * @param text the file's text
	 * @return what it holds
	 */
	public static SmssJson parse(String text) {
		List<String> warnings = new ArrayList<>();
		JsonObject root;
		try {
			root = parseObject(text);
		} catch (JsonParseException e) {
			warnings.add(FILE_NAME + " is not valid JSON, so none of it was applied: " + messageOf(e));
			return new SmssJson(null, null, null, null, warnings);
		}
		String name = readString(root, NAME, warnings);
		if (name != null && name.isBlank()) {
			warnings.add("\"name\" cannot be blank, so the name was not changed");
			name = null;
		}
		return new SmssJson(name == null ? null : name.strip(), readString(root, DESCRIPTION, warnings),
				readDependencies(root, warnings), readMetadata(root, warnings), warnings);
	}

	/**
	 * The file's text: this one's fields that are not null, then the members of
	 * {@code base} it does not hold, such as {@code environments}.
	 *
	 * @param base the file's current top-level object, or null
	 * @return the text to write
	 */
	public String toText(JsonObject base) {
		JsonObject root = new JsonObject();
		if (name != null) {
			root.addProperty(NAME, name);
		}
		if (description != null) {
			root.addProperty(DESCRIPTION, description);
		}
		if (dependencies != null) {
			JsonObject json = new JsonObject();
			dependencies.forEach((alias, entry) -> json.add(alias, entry.toJson()));
			root.add(DEPENDENCIES, json);
		}
		if (metadata != null) {
			root.add(METADATA, GSON.toJsonTree(metadata));
		}
		if (base != null) {
			base.entrySet().stream().filter(member -> !FIELDS.contains(member.getKey()))
					.forEach(member -> root.add(member.getKey(), member.getValue()));
		}
		return render(root);
	}

	/**
	 * @param root a top-level object
	 * @return its text, as smss.json is written
	 */
	static String render(JsonObject root) {
		return HEADER_COMMENT + "\n" + GSON.toJson(root) + "\n";
	}

	private static String readString(JsonObject root, String key, List<String> warnings) {
		JsonElement value = root.get(key);
		if (value == null) {
			return null;
		}
		if (value.isJsonNull()) {
			return "";
		}
		if (value.isJsonPrimitive() && value.getAsJsonPrimitive().isString()) {
			return value.getAsString();
		}
		warnings.add("\"" + key + "\" must be a string, so it was not applied");
		return null;
	}

	private static Map<String, DependencyEntry> readDependencies(JsonObject root, List<String> warnings) {
		JsonElement value = root.get(DEPENDENCIES);
		if (value == null) {
			return null;
		}
		if (value.isJsonNull()) {
			return Map.of();
		}
		if (!value.isJsonObject()) {
			warnings.add("\"dependencies\" must be an object of alias to engine or project id, so it was not applied");
			return null;
		}
		Map<String, DependencyEntry> read = new LinkedHashMap<>();
		Map<String, String> aliasByLowerCase = new HashMap<>();
		for (Map.Entry<String, JsonElement> dependency : value.getAsJsonObject().entrySet()) {
			String alias = dependency.getKey().strip();
			if (alias.isEmpty()) {
				warnings.add("A dependency has a blank alias, so it was not applied");
				continue;
			}
			// Aliases are unique ignoring case, as the catalog keeps them
			String earlier = aliasByLowerCase.putIfAbsent(alias.toLowerCase(Locale.ROOT), alias);
			if (earlier != null) {
				warnings.add("The alias \"" + alias + "\" is used twice (aliases ignore case), so only the first, \""
						+ earlier + "\", was applied");
				continue;
			}
			DependencyEntry entry = readDependency(dependency.getValue());
			if (entry == null) {
				warnings.add("The dependency \"" + alias
						+ "\" must be an engine or project id, or an object with an \"id\", so it was not applied");
			} else {
				read.put(alias, entry);
			}
		}
		return read;
	}

	private static DependencyEntry readDependency(JsonElement value) {
		if (isText(value)) {
			return value.getAsString().isBlank() ? null : new DependencyEntry(value.getAsString().strip(), null);
		}
		if (value.isJsonObject() && isText(value.getAsJsonObject().get("id"))
				&& !value.getAsJsonObject().get("id").getAsString().isBlank()) {
			JsonElement description = value.getAsJsonObject().get("description");
			return new DependencyEntry(value.getAsJsonObject().get("id").getAsString().strip(),
					isText(description) ? description.getAsString() : null);
		}
		return null;
	}

	private static Map<String, Object> readMetadata(JsonObject root, List<String> warnings) {
		JsonElement value = root.get(METADATA);
		if (value == null) {
			return null;
		}
		if (value.isJsonNull()) {
			return Map.of();
		}
		if (!value.isJsonObject()) {
			warnings.add("\"metadata\" must be an object, so it was not applied");
			return null;
		}
		Map<String, Object> read = new LinkedHashMap<>();
		for (Map.Entry<String, JsonElement> entry : value.getAsJsonObject().entrySet()) {
			String key = entry.getKey();
			JsonElement item = entry.getValue();
			if (DESCRIPTION.equals(key)) {
				warnings.add("\"description\" belongs at the top of " + FILE_NAME + ", not in \"metadata\"");
			} else if (item.isJsonNull()) {
				read.put(key, List.of());
			} else if (item.isJsonPrimitive()) {
				read.put(key, item.getAsString());
			} else if (item.isJsonArray()) {
				List<String> values = new ArrayList<>();
				// Nulls are skipped, so a trailing comma does no harm
				item.getAsJsonArray().forEach(element -> {
					if (element.isJsonPrimitive()) {
						values.add(element.getAsString());
					} else if (!element.isJsonNull()) {
						warnings.add("The metadata \"" + key + "\" can only hold text values, so one was left out");
					}
				});
				read.put(key, values);
			} else {
				warnings.add("The metadata \"" + key + "\" must be text or a list of text, so it was not applied");
			}
		}
		return read;
	}

	private static boolean isText(JsonElement value) {
		return value != null && value.isJsonPrimitive() && value.getAsJsonPrimitive().isString();
	}

	private static String messageOf(Exception e) {
		return e.getCause() != null && e.getCause().getMessage() != null ? e.getCause().getMessage() : e.getMessage();
	}
}
