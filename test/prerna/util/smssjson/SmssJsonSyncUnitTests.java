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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.engine.api.IEngine;
import prerna.util.smssjson.SmssJson.DependencyEntry;
import prerna.util.smssjson.SmssJsonSync.Result;

class SmssJsonSyncUnitTests {

	private static final SmssJsonTarget APP = new SmssJsonTarget("app-1", IEngine.CATALOG_TYPE.PROJECT, "Orders");
	private static final SmssJsonTarget VENV = new SmssJsonTarget("venv-1", IEngine.CATALOG_TYPE.VENV, "Env");

	/** The catalog, as a map the tests can read */
	private static final class FakeCatalog implements SmssJsonCatalog {
		String name = "Orders";
		String description = "";
		Map<String, DependencyEntry> dependencies = new LinkedHashMap<>();
		Map<String, Object> metadata = new LinkedHashMap<>();
		boolean owner = true;
		Set<String> viewable = Set.of("db-1", "gpt-1");
		int renames;
		int metadataWrites;
		int dependencyWrites;

		@Override
		public SmssJson read(SmssJsonTarget target) {
			return new SmssJson(name, description, dependencies, metadata, List.of());
		}

		@Override
		public Map<String, Boolean> metakeys(SmssJsonTarget target) {
			Map<String, Boolean> keys = new LinkedHashMap<>();
			keys.put("markdown", false);
			keys.put("tag", true);
			return keys;
		}

		@Override
		public boolean canRename(User user, SmssJsonTarget target) {
			return user == null || owner;
		}

		@Override
		public void rename(User user, SmssJsonTarget target, String name) {
			this.name = name;
			renames++;
		}

		@Override
		public void setMetadata(User user, SmssJsonTarget target, Map<String, Object> values) {
			metadataWrites++;
			values.forEach((key, value) -> {
				if (key.equals("description")) {
					description = value instanceof String text ? text : "";
				} else if (value instanceof List<?> list && list.isEmpty()) {
					metadata.remove(key);
				} else {
					metadata.put(key, value);
				}
			});
		}

		@Override
		public Map<String, String> settableDependencyTypes(User user, SmssJsonTarget target,
				Collection<String> ids) {
			Map<String, String> types = new HashMap<>();
			for (String id : ids) {
				boolean existing = dependencies.values().stream().anyMatch(entry -> entry.id().equals(id));
				if (existing || (user != null && viewable.contains(id))) {
					types.put(id, "DATABASE");
				}
			}
			return types;
		}

		@Override
		public boolean canHaveDependencies(SmssJsonTarget target) {
			return target.catalogType() != IEngine.CATALOG_TYPE.VENV;
		}

		@Override
		public void setDependencies(User user, SmssJsonTarget target, Map<String, DependencyEntry> dependencies,
				Map<String, String> typeById) {
			dependencyWrites++;
			this.dependencies = new LinkedHashMap<>(dependencies);
		}
	}

	private static final class FakeFiles implements SmssJsonSync.Files {
		final Map<String, String> text = new HashMap<>();
		final List<String> messages = new ArrayList<>();

		@Override
		public String read(SmssJsonTarget target) {
			return text.get(target.id());
		}

		@Override
		public void write(User user, SmssJsonTarget target, String text, String message) {
			this.text.put(target.id(), text);
			messages.add(message);
		}
	}

	private FakeCatalog catalog;
	private FakeFiles files;
	private SmssJsonSync sync;
	private final User user = mock(User.class);

	@BeforeEach
	void setUp() {
		catalog = new FakeCatalog();
		files = new FakeFiles();
		sync = new SmssJsonSync(catalog, files);
	}

	@Test
	void loadMakesAMissingFileFromTheCatalog() {
		catalog.description = "Order management app";
		catalog.dependencies.put("MAIN_DB", new DependencyEntry("db-1", null));
		catalog.metadata.put("tag", List.of("finance"));
		assertTrue(sync.load(null, APP).warnings().isEmpty());
		SmssJson written = SmssJson.parse(files.text.get("app-1"));
		assertEquals("Orders", written.name());
		assertEquals("Order management app", written.description());
		assertEquals(Map.of("MAIN_DB", new DependencyEntry("db-1", null)), written.dependencies());
		assertEquals(Map.of("tag", List.of("finance")), written.metadata());
		assertTrue(files.text.get("app-1").startsWith("//"));
	}

	@Test
	void theFileWinsOnSave() {
		files.text.put("app-1", """
				{
				  "name": "Sales",
				  "description": "Sales app",
				  "dependencies": { "MAIN_DB": "db-1", "LLM": { "id": "gpt-1", "description": "Chat" } },
				  "metadata": { "tag": ["a", "b"], "markdown": "# Hi" }
				}
				""");
		Result result = sync.afterAssetsChanged(user, APP, List.of("smss.json"));
		assertTrue(result.warnings().isEmpty(), result.warnings().toString());
		assertEquals("Sales", catalog.name);
		assertEquals("Sales app", catalog.description);
		assertEquals(new DependencyEntry("gpt-1", "Chat"), catalog.dependencies.get("LLM"));
		assertEquals(List.of("a", "b"), catalog.metadata.get("tag"));
		assertEquals("# Hi", catalog.metadata.get("markdown"));
	}

	@Test
	void anUnchangedFileWritesNothing() {
		sync.load(null, APP);
		sync.afterAssetsChanged(user, APP, List.of("smss.json"));
		assertEquals(0, catalog.renames + catalog.metadataWrites + catalog.dependencyWrites);
	}

	@Test
	void otherPathsAreIgnored() {
		files.text.put("app-1", "{ \"name\": \"Sales\" }");
		sync.afterAssetsChanged(user, APP, List.of("portals/index.html", "src/smss.json"));
		assertEquals("Orders", catalog.name);
		sync.afterAssetsChanged(user, APP, List.of("/assets/smss.json"));
		assertEquals("Sales", catalog.name);
	}

	@Test
	void absentFieldsLeaveTheCatalogAlone() {
		catalog.description = "Keep me";
		catalog.dependencies.put("MAIN_DB", new DependencyEntry("db-1", null));
		files.text.put("app-1", "{ \"name\": \"Sales\" }");
		sync.afterAssetsChanged(user, APP, null);
		assertEquals("Keep me", catalog.description);
		assertEquals(1, catalog.dependencies.size());
	}

	@Test
	void unknownIdsAreWarnedAndTheRestApplies() {
		files.text.put("app-1", "{ \"dependencies\": { \"MAIN_DB\": \"db-1\", \"SECRET\": \"hidden-1\" } }");
		Result result = sync.afterAssetsChanged(user, APP, List.of("smss.json"));
		assertEquals(Set.of("MAIN_DB"), catalog.dependencies.keySet());
		assertEquals(1, result.warnings().size());
		assertTrue(result.warnings().get(0).contains("SECRET"));
		// the file keeps what its author wrote
		assertTrue(files.text.get("app-1").contains("hidden-1"));
	}

	@Test
	void withoutAUserOnlyExistingDependenciesApply() {
		catalog.dependencies.put("MAIN_DB", new DependencyEntry("db-1", null));
		files.text.put("app-1", "{ \"dependencies\": { \"DB\": \"db-1\", \"LLM\": \"gpt-1\" } }");
		Result result = sync.load(null, APP);
		assertEquals(Map.of("DB", new DependencyEntry("db-1", null)), catalog.dependencies);
		assertTrue(result.warnings().get(0).contains("outside the platform"));
	}

	@Test
	void aNonOwnerRenameIsSetBackInTheFile() {
		catalog.owner = false;
		files.text.put("app-1", "{\n  // mine\n  \"name\": \"Sales\"\n}");
		Result result = sync.afterAssetsChanged(user, APP, List.of("smss.json"));
		assertEquals("Orders", catalog.name);
		assertEquals("Orders", SmssJson.parse(files.text.get("app-1")).name());
		assertTrue(result.warnings().get(0).contains("Only an owner"));
	}

	@Test
	void badJsonAppliesNothingAndWarns() {
		files.text.put("app-1", "{ \"name\": ");
		Result result = sync.afterAssetsChanged(user, APP, List.of("smss.json"));
		assertEquals("Orders", catalog.name);
		assertTrue(result.warnings().get(0).contains("not valid JSON"));
	}

	@Test
	void aRemovedFileIsMadeAgain() {
		Result result = sync.afterAssetsChanged(user, APP, List.of("smss.json"));
		assertTrue(files.text.containsKey("app-1"));
		assertTrue(result.warnings().get(0).contains("made again"));
	}

	@Test
	void catalogEditsWriteTheCatalogAndKeepOtherMembers() {
		files.text.put("app-1", """
				{
				  // hand written
				  "name": "Orders",
				  "dependencies": { "OLD": "db-9" },
				  "environments": { "production": {} }
				}
				""");
		catalog.name = "Sales";
		catalog.dependencies.put("LLM", new DependencyEntry("gpt-1", "Chat"));
		sync.afterCatalogChanged(user, APP);
		String written = files.text.get("app-1");
		SmssJson parsed = SmssJson.parse(written);
		assertEquals("Sales", parsed.name());
		// db-9 never applied, since the user cannot view it, so it stays
		assertEquals(Map.of("LLM", new DependencyEntry("gpt-1", "Chat"), "OLD", new DependencyEntry("db-9", null)),
				parsed.dependencies());
		assertTrue(written.contains("\"environments\""), written);
	}

	@Test
	void catalogEditsKeepWhatTheCatalogCouldNotTake() {
		files.text.put("app-1", """
				{
				  "dependencies": { "MAIN_DB": "db-1", "SECRET": "hidden-1" },
				  "metadata": { "tag": ["a"], "owner_team": "finance" }
				}
				""");
		sync.afterAssetsChanged(user, APP, List.of("smss.json"));
		assertEquals(Set.of("MAIN_DB"), catalog.dependencies.keySet());

		// MAIN_DB is removed and the tags change in the catalog
		catalog.dependencies.clear();
		catalog.metadata.put("tag", List.of("b"));
		sync.afterCatalogChanged(user, APP);
		SmssJson parsed = SmssJson.parse(files.text.get("app-1"));
		assertEquals(Map.of("SECRET", new DependencyEntry("hidden-1", null)), parsed.dependencies());
		assertEquals(Map.of("tag", List.of("b"), "owner_team", "finance"), parsed.metadata());
	}

	@Test
	void commentsAndTrailingCommasInListsAreRead() {
		SmssJson parsed = SmssJson.parse("""
				// header
				{
				  /* block */ "name": "Sales", // line
				  "metadata": { "tag": ["a", "b",] }
				}
				""");
		assertEquals("Sales", parsed.name());
		assertEquals(Map.of("tag", List.of("a", "b")), parsed.metadata());
		assertTrue(parsed.warnings().isEmpty(), parsed.warnings().toString());
	}

	@Test
	void catalogEditsThatChangeNothingDoNotWrite() {
		sync.load(null, APP);
		files.messages.clear();
		sync.afterCatalogChanged(user, APP);
		assertTrue(files.messages.isEmpty(), files.messages.toString());
	}

	@Test
	void metadataEditsSetAndRemoveKeys() {
		files.text.put("app-1", "{\n  \"metadata\": {\n    \"tag\": [\"a\"],\n    \"markdown\": \"x\"\n  }\n}");
		catalog.metadata.put("tag", List.of("a", "b"));
		sync.afterCatalogChanged(user, APP);
		assertEquals(Map.of("tag", List.of("a", "b")), SmssJson.parse(files.text.get("app-1")).metadata());
	}

	@Test
	void aCopyTakesItsOwnNameThenTheRestOfTheFile() {
		files.text.put("app-1", "{ \"name\": \"Template\", \"description\": \"T\", \"metadata\": { \"tag\": [\"t\"] } }");
		catalog.name = "Copy";
		sync.afterCopy(user, APP);
		assertEquals("Copy", catalog.name);
		assertEquals("", catalog.description);
		assertEquals(List.of("t"), catalog.metadata.get("tag"));
		assertEquals("Copy", SmssJson.parse(files.text.get("app-1")).name());
	}

	@Test
	void aVenvCannotHaveDependencies() {
		files.text.put("venv-1", "{ \"dependencies\": { \"DB\": \"db-1\" } }");
		Result result = sync.afterAssetsChanged(user, VENV, null);
		assertEquals(0, catalog.dependencyWrites);
		assertTrue(result.warnings().get(0).contains("cannot have dependencies"));
	}

	@Test
	void parseWarnsAboutWrongTypesAndRepeatedAliases() {
		SmssJson parsed = SmssJson.parse("""
				{
				  "name": 3,
				  "dependencies": { "DB": "db-1", "db": "db-2", "BAD": 1 },
				  "metadata": { "tag": "one", "description": "x" }
				}
				""");
		assertNull(parsed.name());
		assertEquals(Set.of("DB"), parsed.dependencies().keySet());
		assertEquals(Map.of("tag", "one"), parsed.metadata());
		assertEquals(4, parsed.warnings().size(), parsed.warnings().toString());
	}

	@Test
	void touchesFileOnlyForTheFileOrTheWholeFolder() {
		assertTrue(SmssJsonSync.touchesFile("smss.json"));
		assertTrue(SmssJsonSync.touchesFile("./smss.json"));
		assertTrue(SmssJsonSync.touchesFile(""));
		assertTrue(SmssJsonSync.touchesFile("/"));
		assertTrue(SmssJsonSync.touchesFile("version/assets/smss.json"));
		assertTrue(SmssJsonSync.touchesFile("/app_root/version/assets/smss.json"));
		assertFalse(SmssJsonSync.touchesFile("portals/smss.json"));
		assertFalse(SmssJsonSync.touchesFile("smss.json.bak"));
	}

	@Test
	void uniqueAliasesComeFromNames() {
		Set<String> taken = new java.util.HashSet<>(Set.of("main_db"));
		assertEquals("MAIN_DB_2", SecuritySmssJsonCatalog.uniqueAlias("Main DB", taken));
		assertEquals("GPT_4O", SecuritySmssJsonCatalog.uniqueAlias(" GPT-4o ", taken));
		assertEquals("DEPENDENCY", SecuritySmssJsonCatalog.uniqueAlias("!!!", taken));
	}
}
