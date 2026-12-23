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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.util.JdbcTestDatabase;

class ThemeMigratorUnitTests {

	@TempDir
	Path backups;

	private static String resource(String name) throws Exception {
		try (InputStream in = ThemeMigratorUnitTests.class.getResourceAsStream(name)) {
			return new String(in.readAllBytes(), StandardCharsets.UTF_8);
		}
	}

	private static JdbcTestDatabase database() throws Exception {
		var db = new JdbcTestDatabase();
		db.execute("CREATE TABLE ADMIN_THEME (ID VARCHAR, THEME_NAME VARCHAR, THEME_MAP CLOB, IS_ACTIVE BOOLEAN)");
		return db;
	}

	private static JsonObject json(Object value) {
		return JsonParser.parseString(value.toString()).getAsJsonObject();
	}

	@Test
	void movesEveryOriginalKeyToItsVersion3Place() throws Exception {
		ThemeMigrator.Migration migration = ThemeMigrator.migrate(resource("theme-v1-full.json"));
		assertEquals(json(resource("theme-v3-expected.json")), migration.theme());
		assertEquals(1, migration.fromVersion());
		assertEquals(List.of("homeIntroObj", "helpDropdown", "materialTheme", "homeLeftNavItems", "loginImage",
				"isLoginImageUrl", "homeIntroImage", "isHomeIntroImageUrl", "backgroundImage", "backgroundImageOpacity",
				"visualizationColorPalette", "visualizationBackgroundColor", "cookiePolicyMessageReact", "loginCenterHTML",
				"loginAndSignupTextCustomHtml", "isLogoUrl", "loginHeroImage", "playground.images.logo",
				"playground.bannerBackgroundColor", "playground.bannerTextColor", "playground.overrides",
				"collaboration.images.mark", "collaboration.images.hero", "collaboration.colors.brand",
				"collaboration.colors.light.ring-offset", "collaboration.typeface", "cookiePoliciesReact.Unlisted",
				"helpBannerValues.tutorials").stream().sorted().toList(),
				migration.dropped().stream().sorted().toList());
	}

	@Test
	void dropsBiKeysAndKeepsNothingFromThem() {
		ThemeMigrator.Migration migration = ThemeMigrator.migrate("""
				{"name":"Acme","materialTheme":{"palette":{}},"homeIntroObj":{"homeIntroHtml":"x"},
				 "isLogoUrl":true,"visualizationColorPalette":"Semoss","backgroundImageOpacity":0.5}
				""");
		assertEquals(json("{\"version\":3,\"client\":{\"brand\":{\"name\":\"Acme\"}}}"), migration.theme());
		assertEquals(List.of("backgroundImageOpacity", "homeIntroObj", "isLogoUrl", "visualizationColorPalette"),
				migration.dropped().stream().sorted().toList());
	}

	@Test
	void anEmptyOriginalIsAnEmptyVersion3Theme() {
		assertEquals(json("{\"version\":3}"), ThemeMigrator.migrate("{}").theme());
	}

	@Test
	void readsAThemeEncodedTwice() {
		String once = "{\"name\":\"Acme\"}";
		String twice = new Gson().toJson(once);
		assertEquals(ThemeMigrator.migrate(once).theme(), ThemeMigrator.migrate(twice).theme());
	}

	@Test
	void leavesAVersion3ThemeAndBlankRowsAlone() {
		assertNull(ThemeMigrator.migrate("{\"version\":3,\"client\":{\"brand\":{\"name\":\"Acme\"}}}"));
		assertNull(ThemeMigrator.migrate(new Gson().toJson("{\"version\":3}")));
		assertNull(ThemeMigrator.migrate(""));
		assertNull(ThemeMigrator.migrate(null));
		assertNull(ThemeMigrator.migrate("null"));
	}

	@Test
	void stampsTheVersion3DraftsWithoutMovingAnything() {
		for (int version : new int[] { 1, 2 }) {
			ThemeMigrator.Migration migration = ThemeMigrator
					.migrate("{\"version\":" + version + ",\"playground\":{\"brand\":{\"name\":\"Acme\"}}}");
			assertEquals("{\"version\":3,\"playground\":{\"brand\":{\"name\":\"Acme\"}}}", migration.theme().toString());
			assertEquals(version, migration.fromVersion());
			assertTrue(migration.dropped().isEmpty());
		}
	}

	@Test
	void refusesWhatItCannotRead() {
		assertThrows(IllegalArgumentException.class, () -> ThemeMigrator.migrate("{\"version\":4}"));
		assertThrows(IllegalArgumentException.class, () -> ThemeMigrator.migrate("[1]"));
		assertThrows(RuntimeException.class, () -> ThemeMigrator.migrate("not json"));
	}

	@Test
	void theLegacyTopLevelPlaygroundFlagsGiveWayToExplicitOnes() {
		JsonObject theme = ThemeMigrator.migrate("""
				{"playground":{"hideToolsInIframe":true,"enableKnowledgeMCP":"false","allowEmbeddingOptions":false,
				 "showPlatformLinks":true,"featureFlags":{"showPlatformLinks":false,"enableRewrite":"maybe"}}}
				""").theme();
		assertEquals(json("""
				{"hideToolsInIframe":true,"enableKnowledgeMCP":false,"allowEmbeddingOptions":false,"showPlatformLinks":false}
				"""), theme.getAsJsonObject("playground").getAsJsonObject("featureFlags"));
		assertFalse(theme.getAsJsonObject("playground").has("chat"));
	}

	@Test
	void theSnakeCaseHideSystemMessagesWins() {
		JsonObject theme = ThemeMigrator
				.migrate("{\"playground\":{\"hideSystemMessages\":true,\"hide_system_messages\":false}}").theme();
		assertEquals(false, theme.getAsJsonObject("playground").getAsJsonObject("chat").get("hideSystemMessages")
				.getAsBoolean());
	}

	@ParameterizedTest
	@CsvSource({ "true, true, true, agentOnly", "true, false, false, agentOnly", "false, true, true, followsAgent",
			"false, false, true, choice", "false, false, false, off" })
	void theAgentFlagsBecomeOneAgentMode(boolean agentModeOnly, boolean modeFollowsAgent, boolean enableAgentHarness,
			String expected) {
		JsonObject theme = ThemeMigrator.migrate("{\"playground\":{\"featureFlags\":{\"agentModeOnly\":" + agentModeOnly
				+ ",\"modeFollowsAgent\":" + modeFollowsAgent + ",\"enableAgentHarness\":" + enableAgentHarness + "}}}")
				.theme();
		JsonObject playground = theme.getAsJsonObject("playground");
		assertEquals(expected, playground.getAsJsonObject("chat").get("agentMode").getAsString());
		// the three flags become the mode, not feature flags
		assertFalse(playground.has("featureFlags"));
	}

	@Test
	void noAgentFlagsLeavesTheModeToTheDefault() {
		JsonObject theme = ThemeMigrator.migrate("{\"playground\":{\"featureFlags\":{\"enableAgent\":true}}}").theme();
		assertFalse(theme.getAsJsonObject("playground").has("chat"));
	}

	@Test
	void theClientsBundledLogosAreLeftEmpty() {
		assertTrue(ThemeMigrator.isBundledLogo("/SemossWeb/packages/client/dist/assets/logo-Bx3_9a.svg"));
		assertTrue(ThemeMigrator.isBundledLogo("./assets/logo-light-1a2b3c.svg"));
		assertTrue(ThemeMigrator.isBundledLogo("data:image/svg+xml;base64,"
				+ java.util.Base64.getEncoder().encodeToString("<svg><path d=\"M3.97336 10.9854V15.5672H6.53422V\"/></svg>"
						.getBytes(StandardCharsets.UTF_8))));
		assertFalse(ThemeMigrator.isBundledLogo("https://acme.example/logo.svg"));
		assertFalse(ThemeMigrator.isBundledLogo("data:image/svg+xml,%3Csvg%3E%3C%2Fsvg%3E"));
	}

	@Test
	void rewritesEachRowOnceKeepsNameAndActiveFlagAndBacksUpTheOriginal() throws Exception {
		String original = "{\"name\":\"Acme\",\"playground\":{\"globalSystemPrompt\":\"Be brief.\"}}";
		String doubled = new Gson().toJson("{\"name\":\"Twice\"}");
		String current = "{\"version\":3,\"client\":{\"brand\":{\"name\":\"Now\"}}}";
		try (var db = database()) {
			db.execute("INSERT INTO ADMIN_THEME VALUES ('acme','Acme Theme','" + original + "',TRUE)",
					"INSERT INTO ADMIN_THEME VALUES ('two/../x','Doubled','" + doubled.replace("'", "''") + "',FALSE)",
					"INSERT INTO ADMIN_THEME VALUES ('now','Now','" + current + "',FALSE)",
					"INSERT INTO ADMIN_THEME VALUES ('bad','Bad','{\"version\":9}',FALSE)",
					"INSERT INTO ADMIN_THEME VALUES ('empty','Empty',NULL,FALSE)");
			assertEquals(2, ThemeMigrator.migrateAll(db.engine, backups));

			assertEquals("{\"version\":3,\"client\":{\"brand\":{\"name\":\"Acme\"}},"
					+ "\"playground\":{\"chat\":{\"globalSystemPrompt\":\"Be brief.\"}}}",
					db.value("SELECT THEME_MAP FROM ADMIN_THEME WHERE ID='acme'"));
			assertEquals("Acme Theme", db.value("SELECT THEME_NAME FROM ADMIN_THEME WHERE ID='acme'"));
			assertEquals("TRUE", db.value("SELECT IS_ACTIVE FROM ADMIN_THEME WHERE ID='acme'").toString().toUpperCase());
			// stored once, not as a string of JSON
			assertEquals("{\"version\":3,\"client\":{\"brand\":{\"name\":\"Twice\"}}}",
					db.value("SELECT THEME_MAP FROM ADMIN_THEME WHERE ID='two/../x'"));
			assertEquals(current, db.value("SELECT THEME_MAP FROM ADMIN_THEME WHERE ID='now'"));
			assertEquals("{\"version\":9}", db.value("SELECT THEME_MAP FROM ADMIN_THEME WHERE ID='bad'"));

			assertEquals(original, Files.readString(backups.resolve("acme-v1.json")));
			assertEquals(doubled, Files.readString(backups.resolve("two_.._x-v1.json")));
			try (var files = Files.list(backups)) {
				assertEquals(2, files.count());
			}

			// a second start finds nothing to do
			assertEquals(0, ThemeMigrator.migrateAll(db.engine, backups));
		}
	}
}
