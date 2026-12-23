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
package prerna.collaboration;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.reactor.agent.mcp.MCPUtility;
import prerna.theme.AdminThemeUtils;
import prerna.util.Constants;
import prerna.util.SystemDefaultEngines;

/**
 * Branding and Digital Twin defaults from the "collaboration" block of the active
 * admin theme (version 3: {@code brand.name}, {@code email.*} and
 * {@code digitalTwinMcpAppIds}; {@link prerna.theme.ThemeMigrator} rewrites older
 * themes at startup). Only the branding is passed to routines.
 */
public final class CollaborationBrand {

	private static final Logger classLogger = LogManager.getLogger(CollaborationBrand.class);

	public static final String DEFAULT_NAME = "Collaboration";

	// the email keys a theme can set; the routines' Python steps supply a neutral default for each
	private static final List<String> EMAIL_COLORS = List.of("headerBackground", "headerText", "headerMuted", "accent",
			"text", "muted", "line", "fill", "link", "font");
	private static final List<String> EMAIL_TEXTS = List.of("header", "headerAccent", "preparedBy");
	// these land in inline styles, so nothing but a color or font name gets through
	private static final Pattern STYLE_VALUE = Pattern.compile("[#A-Za-z0-9(),.%\\s-]{1,80}");
	private static final long TTL_MILLIS = 5 * 60 * 1000L;

	private static final Object LOCK = new Object();
	private static volatile Brand cached;
	private static volatile long loadedAt;

	private record Brand(String name, String draftFolderName, Map<String, Object> email, List<String> digitalTwinMcpAppIds) {
	}

	private CollaborationBrand() {
	}

	/** The app's name for messages shown to a person. */
	public static String name() {
		return load().name();
	}

	/** The Outlook folder routine drafts are saved in. */
	public static String draftFolderName() {
		return load().draftFolderName();
	}

	/** Configured app ids in theme order. Visibility is checked separately for each user. */
	static List<String> digitalTwinMcpAppIds() {
		return load().digitalTwinMcpAppIds();
	}

	/** What a routine's Python steps read as the "brand" input. */
	public static Map<String, Object> asInputs() {
		Brand brand = load();
		Map<String, Object> inputs = new LinkedHashMap<>();
		inputs.put("name", brand.name());
		inputs.put("draftFolderName", brand.draftFolderName());
		inputs.put("email", brand.email());
		return inputs;
	}

	/** Forgets the brand so the next read takes it from the active theme; called when a theme changes. */
	public static void refresh() {
		synchronized (LOCK) {
			cached = null;
		}
	}

	private static Brand load() {
		Brand brand = cached;
		if (brand != null && System.currentTimeMillis() - loadedAt < TTL_MILLIS) {
			return brand;
		}
		synchronized (LOCK) {
			if (cached == null || System.currentTimeMillis() - loadedAt >= TTL_MILLIS) {
				cached = read();
				loadedAt = System.currentTimeMillis();
			}
			return cached;
		}
	}

	private static Brand read() {
		String name = DEFAULT_NAME;
		String folder = null;
		Map<String, Object> email = new LinkedHashMap<>();
		List<String> mcpApps = List.of();
		try {
			JsonObject block = collaborationBlock();
			if (block != null) {
				name = text(object(block, "brand"), "name", 80, DEFAULT_NAME);
				mcpApps = mcpAppIds(block.get("digitalTwinMcpAppIds"));
				JsonObject styling = object(block, "email");
				folder = text(styling, "draftFolderName", 120, null);
				for (String key : EMAIL_TEXTS) {
					String value = text(styling, key, 100, null);
					if (value != null) {
						email.put(key, value);
					}
				}
				for (String key : EMAIL_COLORS) {
					String value = text(styling, key, 80, null);
					if (value != null && STYLE_VALUE.matcher(value).matches()) {
						email.put(key, value);
					}
				}
			}
		} catch (Exception e) {
			// a broken theme leaves the app unbranded rather than failing a routine
			classLogger.debug(Constants.STACKTRACE, e);
		}
		return new Brand(name, folder == null ? name + " drafts" : folder, email, mcpApps);
	}

	private static List<String> mcpAppIds(JsonElement value) {
		if (value == null || !value.isJsonArray()) {
			return List.of();
		}
		LinkedHashSet<String> ids = new LinkedHashSet<>();
		for (JsonElement entry : value.getAsJsonArray()) {
			if (!entry.isJsonPrimitive() || !entry.getAsJsonPrimitive().isString()) {
				continue;
			}
			String id = entry.getAsString().strip();
			// Web search is registered conditionally and has its own deployment switch.
			if (!id.isEmpty() && !MCPUtility.ROOM_MCP_ID.equals(id) && !Constants.MCP_WEB_SEARCH.equals(id)
					&& !SystemDefaultEngines.isSystemProject(id)) {
				ids.add(id);
			}
		}
		return List.copyOf(ids);
	}

	private static JsonObject collaborationBlock() {
		if (!(AdminThemeUtils.getActiveAdminTheme() instanceof Map<?, ?> row)) {
			return null;
		}
		Object raw = row.get("THEME_MAP");
		if (!(raw instanceof String)) {
			raw = row.get("ADMIN_THEME__THEME_MAP");
		}
		if (!(raw instanceof String themeMap) || StringUtils.isBlank(themeMap)) {
			return null;
		}
		JsonElement theme = JsonParser.parseString(themeMap);
		// some servers store the theme encoded twice, as a JSON string of JSON
		if (theme.isJsonPrimitive()) {
			theme = JsonParser.parseString(theme.getAsString());
		}
		if (!theme.isJsonObject()) {
			return null;
		}
		JsonElement block = theme.getAsJsonObject().get("collaboration");
		return block != null && block.isJsonObject() ? block.getAsJsonObject() : null;
	}

	/** The object under {@code key}, or an empty one, so a missing group reads as its defaults. */
	private static JsonObject object(JsonObject obj, String key) {
		JsonElement elem = obj.get(key);
		return elem != null && elem.isJsonObject() ? elem.getAsJsonObject() : new JsonObject();
	}

	private static String text(JsonObject obj, String key, int max, String fallback) {
		JsonElement elem = obj.get(key);
		if (elem == null || !elem.isJsonPrimitive()) {
			return fallback;
		}
		String value = StringUtils.trimToNull(elem.getAsString());
		return value == null || value.length() > max ? fallback : value;
	}
}
