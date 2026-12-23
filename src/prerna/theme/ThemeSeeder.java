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
package prerna.theme;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.collaboration.CollaborationBrand;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

/**
 * Seeds the theme database with the default themes kept in
 * {@code default-themes.json}, which sits beside this class so it is easy to edit:
 *
 * <pre>
 * {
 *   "id": "2026-12-15-1",
 *   "themes": [ { "id": "default", "name": "Default", "themeMap": { "version": 1 } } ]
 * }
 * </pre>
 *
 * The top-level {@code id} is the seed's version. Themes are written only when it differs
 * from the one stored in {@code THEME_SEED}, so an admin's edits and deletes stay until the
 * id is changed. A changed id upserts every theme by its own {@code id}: a theme that exists
 * gets the file's name and map, and a missing one is inserted inactive. {@code IS_ACTIVE} is
 * never changed, and themes left out of the file are never deleted.
 */
public final class ThemeSeeder {

	private static final Logger classLogger = LogManager.getLogger(ThemeSeeder.class);

	private static final String RESOURCE = "default-themes.json";

	private ThemeSeeder() {

	}

	/**
	 * Seeds the default themes when the file's seed id is not the one last applied. A
	 * missing or invalid file, or a failed write, is logged and leaves the theme database as
	 * it was, so startup goes on and the next start tries again.
	 */
	public static void seedIfChanged() {
		IRDBMSEngine themeDb = SystemEngineRegistry.getThemesDb();
		if (themeDb == null) {
			return;
		}
		try (InputStream in = ThemeSeeder.class.getResourceAsStream(RESOURCE)) {
			if (in == null) {
				classLogger.warn("No {} found, so no default themes were seeded", RESOURCE);
				return;
			}
			try (Reader reader = new InputStreamReader(in, StandardCharsets.UTF_8)) {
				seedIfChanged(themeDb, reader);
			}
		} catch (Exception e) {
			classLogger.error("Failed to seed the default themes", e);
		}
	}

	/**
	 * Seeds the themes read from {@code reader} when its seed id is not the one stored.
	 *
	 * @param themeDb the theme database
	 * @param reader  the seed JSON
	 * @return true when the themes were written; false when the seed id was already applied
	 * @throws Exception when the JSON is invalid or the write fails; nothing is written then
	 */
	static boolean seedIfChanged(IRDBMSEngine themeDb, Reader reader) throws Exception {
		return seed(themeDb, reader) > 0;
	}

	/**
	 * Writes the themes read from {@code reader} unless the seed id is the one stored.
	 *
	 * @return the number of themes written; 0 when the seed id was already applied
	 */
	private static int seed(IRDBMSEngine themeDb, Reader reader) throws Exception {
		JsonObject seed = parse(reader);
		String seedId = seed.get("id").getAsString();
		String applied = QueryExecutionUtility.queryOne(themeDb, "SELECT SEED_ID FROM THEME_SEED",
				QueryExecutionUtility.NO_PARAMETERS, result -> result.getString(1));
		if (seedId.equals(applied)) {
			return 0;
		}

		QueryExecutionUtility.write(themeDb, connection -> {
			for (JsonElement element : seed.getAsJsonArray("themes")) {
				JsonObject theme = element.getAsJsonObject();
				String id = theme.get("id").getAsString();
				String name = theme.get("name").getAsString();
				String map = theme.get("themeMap").toString();
				int updated = QueryExecutionUtility.executeUpdate(connection,
						"UPDATE ADMIN_THEME SET THEME_NAME=?, THEME_MAP=? WHERE ID=?", ps -> {
							ps.setString(1, name);
							themeDb.getQueryUtil().setNullableLargeText(ps, 2, map);
							ps.setString(3, id);
						});
				if (updated == 0) {
					QueryExecutionUtility.executeUpdate(connection,
							"INSERT INTO ADMIN_THEME (ID, THEME_NAME, THEME_MAP, IS_ACTIVE) VALUES (?,?,?,?)", ps -> {
								ps.setString(1, id);
								ps.setString(2, name);
								themeDb.getQueryUtil().setNullableLargeText(ps, 3, map);
								ps.setBoolean(4, false);
							});
				}
			}
			QueryExecutionUtility.executeUpdate(connection, "DELETE FROM THEME_SEED",
					QueryExecutionUtility.NO_PARAMETERS);
			QueryExecutionUtility.executeUpdate(connection, "INSERT INTO THEME_SEED (SEED_ID) VALUES (?)",
					ps -> ps.setString(1, seedId));
			return null;
		});
		classLogger.info("Seeded the default themes with seed id {}", seedId);
		// a seeded theme may be the active one
		PlaygroundThemeUtils.refreshCacheFromActiveTheme();
		CollaborationBrand.refresh();
		return seed.getAsJsonArray("themes").size();
	}

	/**
	 * Reads and checks the seed JSON: a non-blank {@code id}, and {@code themes}, each with a
	 * unique non-blank {@code id}, a {@code name} and an object {@code themeMap}.
	 */
	private static JsonObject parse(Reader reader) throws IOException {
		JsonObject seed = JsonParser.parseReader(reader).getAsJsonObject();
		if (!isText(seed.get("id")) || !seed.has("themes") || !seed.get("themes").isJsonArray()) {
			throw new IOException(RESOURCE + " needs a text \"id\" and a \"themes\" list");
		}
		Set<String> ids = new HashSet<>();
		for (JsonElement element : seed.getAsJsonArray("themes")) {
			JsonObject theme = element.getAsJsonObject();
			if (!isText(theme.get("id")) || !isText(theme.get("name")) || !theme.has("themeMap")
					|| !theme.get("themeMap").isJsonObject()) {
				throw new IOException(RESOURCE + " themes need a text \"id\" and \"name\" and an object \"themeMap\"");
			}
			if (!ids.add(theme.get("id").getAsString())) {
				throw new IOException(RESOURCE + " repeats the theme id " + theme.get("id").getAsString());
			}
		}
		return seed;
	}

	private static boolean isText(JsonElement element) {
		return element != null && element.isJsonPrimitive() && element.getAsJsonPrimitive().isString()
				&& StringUtils.isNotBlank(element.getAsString());
	}
}
