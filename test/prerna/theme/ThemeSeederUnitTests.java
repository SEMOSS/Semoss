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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.StringReader;

import org.junit.jupiter.api.Test;

import com.google.gson.JsonParser;

import prerna.collaboration.CollaborationBrand;
import prerna.util.JdbcTestDatabase;

class ThemeSeederUnitTests {

	private static String seed(String seedId, String... themes) {
		return "{\"id\":\"" + seedId + "\",\"themes\":[" + String.join(",", themes) + "]}";
	}

	private static String theme(String id, String name, String map) {
		return "{\"id\":\"" + id + "\",\"name\":\"" + name + "\",\"themeMap\":" + map + "}";
	}

	private static boolean run(JdbcTestDatabase db, String json) throws Exception {
		return ThemeSeeder.seedIfChanged(db.engine, new StringReader(json));
	}

	private static JdbcTestDatabase database() throws Exception {
		var db = new JdbcTestDatabase();
		db.execute("CREATE TABLE ADMIN_THEME (ID VARCHAR, THEME_NAME VARCHAR, THEME_MAP CLOB, IS_ACTIVE BOOLEAN)",
				"CREATE TABLE THEME_SEED (SEED_ID VARCHAR(255))");
		return db;
	}

	@Test
	void seedsNewThemesInactiveAndRecordsTheSeedId() throws Exception {
		try (var db = database();
				var playground = org.mockito.Mockito.mockStatic(PlaygroundThemeUtils.class);
				var brand = org.mockito.Mockito.mockStatic(CollaborationBrand.class)) {
			assertTrue(run(db, seed("s1", theme("a", "A", "{\"version\":1}"), theme("b", "B", "{\"version\":1}"))));
			assertEquals("2", db.value("SELECT COUNT(*) FROM ADMIN_THEME").toString());
			assertEquals("{\"version\":1}", db.value("SELECT THEME_MAP FROM ADMIN_THEME WHERE ID='a'"));
			assertEquals("0", db.value("SELECT COUNT(*) FROM ADMIN_THEME WHERE IS_ACTIVE").toString());
			assertEquals("s1", db.value("SELECT SEED_ID FROM THEME_SEED"));
		}
	}

	@Test
	void sameSeedIdChangesNothingSoAdminEditsAndDeletesStay() throws Exception {
		try (var db = database();
				var playground = org.mockito.Mockito.mockStatic(PlaygroundThemeUtils.class);
				var brand = org.mockito.Mockito.mockStatic(CollaborationBrand.class)) {
			String json = seed("s1", theme("a", "A", "{\"version\":1}"), theme("b", "B", "{\"version\":1}"));
			assertTrue(run(db, json));
			db.execute("UPDATE ADMIN_THEME SET THEME_NAME='Edited' WHERE ID='a'", "DELETE FROM ADMIN_THEME WHERE ID='b'");
			assertFalse(run(db, json));
			assertEquals("Edited", db.value("SELECT THEME_NAME FROM ADMIN_THEME WHERE ID='a'"));
			assertEquals("1", db.value("SELECT COUNT(*) FROM ADMIN_THEME").toString());
		}
	}

	@Test
	void changedSeedIdReplacesRowsInPlaceKeepsTheActiveFlagAndLeavesOtherThemes() throws Exception {
		try (var db = database();
				var playground = org.mockito.Mockito.mockStatic(PlaygroundThemeUtils.class);
				var brand = org.mockito.Mockito.mockStatic(CollaborationBrand.class)) {
			assertTrue(run(db, seed("s1", theme("a", "A", "{\"version\":1}"), theme("b", "B", "{\"version\":1}"))));
			db.execute("UPDATE ADMIN_THEME SET IS_ACTIVE=TRUE WHERE ID='a'",
					"INSERT INTO ADMIN_THEME VALUES ('mine','Mine','{}',FALSE)", "DELETE FROM ADMIN_THEME WHERE ID='b'");
			assertTrue(run(db, seed("s2", theme("a", "A2", "{\"version\":1,\"x\":1}"), theme("b", "B", "{\"version\":1}"))));
			assertEquals("A2", db.value("SELECT THEME_NAME FROM ADMIN_THEME WHERE ID='a'"));
			assertEquals("{\"version\":1,\"x\":1}", db.value("SELECT THEME_MAP FROM ADMIN_THEME WHERE ID='a'"));
			assertEquals("TRUE", db.value("SELECT IS_ACTIVE FROM ADMIN_THEME WHERE ID='a'").toString().toUpperCase());
			assertEquals("B", db.value("SELECT THEME_NAME FROM ADMIN_THEME WHERE ID='b'"));
			assertEquals("Mine", db.value("SELECT THEME_NAME FROM ADMIN_THEME WHERE ID='mine'"));
			assertEquals("1", db.value("SELECT COUNT(*) FROM THEME_SEED").toString());
			assertEquals("s2", db.value("SELECT SEED_ID FROM THEME_SEED"));
		}
	}

	@Test
	void adminThemeIdsAreUnique() throws Exception {
		var creator = new ThemeOwlCreator(prerna.util.sql.SqlQueryUtilFactory.initialize(prerna.util.sql.RdbmsTypeEnum.H2_DB));
		creator.createColumnsAndTypes(prerna.util.sql.SqlQueryUtilFactory.initialize(prerna.util.sql.RdbmsTypeEnum.H2_DB));
		assertTrue(creator.getIndexes().stream().anyMatch(index -> index.unique()
				&& index.tableName().equals("ADMIN_THEME") && index.columns().equals(java.util.List.of("ID"))));
	}

	@Test
	void invalidJsonWritesNothingAndKeepsTheOldSeedId() throws Exception {
		try (var db = database();
				var playground = org.mockito.Mockito.mockStatic(PlaygroundThemeUtils.class);
				var brand = org.mockito.Mockito.mockStatic(CollaborationBrand.class)) {
			assertTrue(run(db, seed("s1", theme("a", "A", "{}"))));
			assertThrows(Exception.class, () -> run(db, "not json"));
			assertThrows(Exception.class, () -> run(db, seed("s2", theme("a", "A", "{}"), theme("a", "Again", "{}"))));
			assertThrows(Exception.class, () -> run(db, seed("s2", "{\"id\":\"x\",\"name\":\"X\",\"themeMap\":[]}")));
			assertEquals("s1", db.value("SELECT SEED_ID FROM THEME_SEED"));
			assertEquals("A", db.value("SELECT THEME_NAME FROM ADMIN_THEME WHERE ID='a'"));
		}
	}

	@Test
	void shippedDefaultThemesFileIsValidAndSeeds() throws Exception {
		try (var db = database();
				var playground = org.mockito.Mockito.mockStatic(PlaygroundThemeUtils.class);
				var brand = org.mockito.Mockito.mockStatic(CollaborationBrand.class);
				var in = ThemeSeeder.class.getResourceAsStream("default-themes.json")) {
			String json = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
			int shipped = JsonParser.parseString(json).getAsJsonObject().getAsJsonArray("themes").size();
			assertTrue(shipped > 0);
			assertTrue(run(db, json));
			// every shipped theme is saved as a row of its own
			assertEquals(String.valueOf(shipped), db.value("SELECT COUNT(*) FROM ADMIN_THEME").toString());
			// the UI hides a theme saved with any other version, so every shipped theme is the current one
			assertEquals("0",
					db.value("SELECT COUNT(*) FROM ADMIN_THEME WHERE THEME_MAP NOT LIKE '{\"version\":3,%'").toString());
		}
	}
}
