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

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;

import prerna.util.ValueUtils;

/**
 * Reads the JSON a program writes, where any field can be missing.
 */
final class DesktopJson {

	private static final Logger classLogger = LogManager.getLogger(DesktopJson.class);

	private DesktopJson() {

	}

	/**
	 * Reads a line of a program's output.
	 *
	 * @param line the line
	 * @return the JSON object on it, or null when it holds none
	 */
	static JsonObject parseLine(String line) {
		// Programs also write lines for people, such as warnings
		if (!line.startsWith("{")) {
			return null;
		}
		try {
			return JsonParser.parseString(line).getAsJsonObject();
		} catch (JsonParseException e) {
			classLogger.debug("Passing over a line that is not JSON", e);
			return null;
		}
	}

	/**
	 * Reads a field as text.
	 *
	 * @param from  the object, or null
	 * @param field the field
	 * @return its text, or null when it is missing or holds an object or a list
	 */
	static String text(JsonObject from, String field) {
		JsonElement value = from == null ? null : from.get(field);
		return value != null && value.isJsonPrimitive() ? value.getAsString() : null;
	}

	/**
	 * Reads a field that holds an object.
	 *
	 * @param from  the object, or null
	 * @param field the field
	 * @return the object it holds, or null when it is missing or holds none
	 */
	static JsonObject object(JsonObject from, String field) {
		JsonElement value = from == null ? null : from.get(field);
		return value != null && value.isJsonObject() ? value.getAsJsonObject() : null;
	}

	/**
	 * Reads a field as a count.
	 *
	 * @param from  the object, or null
	 * @param field the field
	 * @return the count, or 0 when it is missing or not a positive number
	 */
	static int number(JsonObject from, String field) {
		Number value = ValueUtils.toNumberOrNull(text(from, field));
		return value == null ? 0 : Math.clamp(value.longValue(), 0, Integer.MAX_VALUE);
	}
}
