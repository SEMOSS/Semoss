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
package prerna.util.runai;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;

/**
 * Null-safe navigation and conversion helpers for NVIDIA Run:ai REST API JSON
 * payloads held as Gson trees.
 */
public final class RunaiJson {

	private static final DateTimeFormatter SPACE_TIMESTAMP = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss[.SSS]");

	private RunaiJson() {
	}

	public static JsonElement element(JsonObject root, String... path) {
		JsonElement current = root;
		for (String field : path) {
			if (current == null || !current.isJsonObject()) {
				return null;
			}
			current = current.getAsJsonObject().get(field);
		}
		return current == null || current.isJsonNull() ? null : current;
	}

	public static JsonObject obj(JsonObject root, String... path) {
		JsonElement element = element(root, path);
		return element != null && element.isJsonObject() ? element.getAsJsonObject() : null;
	}

	public static String str(JsonObject root, String... path) {
		JsonElement element = element(root, path);
		return element != null && element.isJsonPrimitive() ? element.getAsString() : null;
	}

	public static Integer integer(JsonObject root, String... path) {
		JsonElement element = element(root, path);
		if (element == null || !element.isJsonPrimitive()) {
			return null;
		}
		JsonPrimitive primitive = element.getAsJsonPrimitive();
		if (primitive.isNumber()) {
			return primitive.getAsInt();
		}
		if (primitive.isString()) {
			try {
				return Integer.parseInt(primitive.getAsString().strip());
			} catch (NumberFormatException e) {
				return null;
			}
		}
		return null;
	}

	public static Long longVal(JsonObject root, String... path) {
		JsonElement element = element(root, path);
		if (element == null || !element.isJsonPrimitive()) {
			return null;
		}
		JsonPrimitive primitive = element.getAsJsonPrimitive();
		if (primitive.isNumber()) {
			return primitive.getAsLong();
		}
		if (primitive.isString()) {
			try {
				return Long.parseLong(primitive.getAsString().strip());
			} catch (NumberFormatException e) {
				return null;
			}
		}
		return null;
	}

	public static Double doubleVal(JsonObject root, String... path) {
		JsonElement element = element(root, path);
		if (element == null || !element.isJsonPrimitive()) {
			return null;
		}
		JsonPrimitive primitive = element.getAsJsonPrimitive();
		if (primitive.isNumber()) {
			return primitive.getAsDouble();
		}
		if (primitive.isString()) {
			try {
				return Double.parseDouble(primitive.getAsString().strip());
			} catch (NumberFormatException e) {
				return null;
			}
		}
		return null;
	}

	public static Boolean bool(JsonObject root, String... path) {
		JsonElement element = element(root, path);
		if (element == null || !element.isJsonPrimitive()) {
			return null;
		}
		JsonPrimitive primitive = element.getAsJsonPrimitive();
		if (primitive.isBoolean()) {
			return primitive.getAsBoolean();
		}
		if (primitive.isString()) {
			String text = primitive.getAsString().strip();
			if ("true".equalsIgnoreCase(text)) {
				return Boolean.TRUE;
			}
			if ("false".equalsIgnoreCase(text)) {
				return Boolean.FALSE;
			}
		}
		return null;
	}

	public static boolean isTrue(JsonObject root, String... path) {
		return Boolean.TRUE.equals(bool(root, path));
	}

	public static List<JsonObject> objects(JsonObject root, String... path) {
		JsonElement element = element(root, path);
		if (element == null || !element.isJsonArray()) {
			return Collections.emptyList();
		}
		return objects(element.getAsJsonArray());
	}

	public static List<JsonObject> objects(JsonArray array) {
		List<JsonObject> result = new ArrayList<>();
		if (array != null) {
			for (JsonElement item : array) {
				if (item != null && item.isJsonObject()) {
					result.add(item.getAsJsonObject());
				}
			}
		}
		return result;
	}

	public static List<String> strings(JsonObject root, String... path) {
		JsonElement element = element(root, path);
		List<String> result = new ArrayList<>();
		if (element != null && element.isJsonArray()) {
			for (JsonElement item : element.getAsJsonArray()) {
				if (item != null && item.isJsonPrimitive()) {
					result.add(item.getAsString());
				}
			}
		}
		return result;
	}

	/**
	 * Parses RFC 3339 timestamps (such as {@code 2022-01-01T03:49:52.531Z}) as well
	 * as Run:ai telemetry timestamps formatted as {@code 2023-06-06 12:09:18.211}.
	 */
	public static Instant time(JsonObject root, String... path) {
		return parseTime(str(root, path));
	}

	public static Instant parseTime(String value) {
		if (value == null || value.isBlank()) {
			return null;
		}
		String stripped = value.strip();
		try {
			return OffsetDateTime.parse(stripped).toInstant();
		} catch (DateTimeParseException e) {
			try {
				return LocalDateTime.parse(stripped, SPACE_TIMESTAMP).toInstant(ZoneOffset.UTC);
			} catch (DateTimeParseException ignored) {
				return null;
			}
		}
	}

	/** Convert a Gson element into plain Java objects (Map/List/String/Number/Boolean). */
	public static Object toPlainObject(JsonElement element) {
		if (element == null || element.isJsonNull()) {
			return null;
		}
		if (element.isJsonPrimitive()) {
			JsonPrimitive primitive = element.getAsJsonPrimitive();
			if (primitive.isBoolean()) {
				return primitive.getAsBoolean();
			}
			if (primitive.isNumber()) {
				double d = primitive.getAsDouble();
				long l = primitive.getAsLong();
				return d == l ? Long.valueOf(l) : Double.valueOf(d);
			}
			return primitive.getAsString();
		}
		if (element.isJsonArray()) {
			List<Object> list = new ArrayList<>();
			for (JsonElement item : element.getAsJsonArray()) {
				list.add(toPlainObject(item));
			}
			return list;
		}
		Map<String, Object> map = new LinkedHashMap<>();
		for (Map.Entry<String, JsonElement> entry : element.getAsJsonObject().entrySet()) {
			map.put(entry.getKey(), toPlainObject(entry.getValue()));
		}
		return map;
	}

	@SuppressWarnings("unchecked")
	public static Map<String, Object> toMap(JsonObject object) {
		return object == null ? null : (Map<String, Object>) toPlainObject(object);
	}

	/** Convert a plain Java value (Map/List/String/Number/Boolean) into a Gson element. */
	public static JsonElement fromPlainObject(Object value) {
		if (value == null) {
			return com.google.gson.JsonNull.INSTANCE;
		}
		if (value instanceof JsonElement element) {
			return element;
		}
		if (value instanceof Boolean b) {
			return new JsonPrimitive(b);
		}
		if (value instanceof Number n) {
			return new JsonPrimitive(n);
		}
		if (value instanceof String s) {
			return new JsonPrimitive(s);
		}
		if (value instanceof Map<?, ?> map) {
			JsonObject obj = new JsonObject();
			for (Map.Entry<?, ?> entry : map.entrySet()) {
				if (entry.getKey() != null) {
					obj.add(entry.getKey().toString(), fromPlainObject(entry.getValue()));
				}
			}
			return obj;
		}
		if (value instanceof Iterable<?> iterable) {
			JsonArray array = new JsonArray();
			for (Object item : iterable) {
				array.add(fromPlainObject(item));
			}
			return array;
		}
		return new JsonPrimitive(value.toString());
	}
}
