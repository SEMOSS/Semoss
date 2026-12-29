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
package prerna.engine.impl;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.engine.api.IEngine;
import prerna.io.connector.secrets.ISecrets;
import prerna.io.connector.secrets.SecretsFactory;
import prerna.util.Constants;
import prerna.util.ContentChangedException;

class SmssEditCopyUnitTests {

	@TempDir
	Path folder;

	private MockedStatic<SecretsFactory> secretsFactory;
	private ISecrets secretStore;

	@BeforeEach
	void setup() {
		this.secretsFactory = mockStatic(SecretsFactory.class);
		this.secretStore = mock(ISecrets.class);
	}

	@AfterEach
	void cleanup() {
		this.secretsFactory.close();
	}

	@Test
	void theCopyMasksTheSecretsTheFileHolds() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\nPASSWORD\thunter2\n"));

		SmssEditCopy copy = SmssEditCopy.read(engine);

		assertTrue(copy.getSmss().startsWith("ENGINE\tid\n"), copy.getSmss());
		assertFalse(copy.getSmss().contains("hunter2"), copy.getSmss());
		assertTrue(copy.getSmssHash().matches("[0-9a-f]{64}"), copy.getSmssHash());
		Map<String, Object> reactorCopy = copy.toMap();
		assertEquals(copy.getSmss(), reactorCopy.get(SmssEditCopy.SMSS));
		assertEquals(copy.getSmssHash(), reactorCopy.get(SmssEditCopy.SMSS_HASH));
	}

	@Test
	void theHashChangesWhenTheFileChanges() throws IOException {
		Path smss = write("ENGINE\tid\nURL\tone\n");
		IEngine engine = engineAt(smss);
		String before = SmssEditCopy.read(engine).getSmssHash();

		Files.writeString(smss, "ENGINE\tid\nURL\ttwo\n");

		assertNotEquals(before, SmssEditCopy.read(engine).getSmssHash());
	}

	@Test
	void theHashChangesWhenOnlyASecretChanges() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\n"));
		secretsAre(Map.of("PASSWORD", "one"));
		String before = SmssEditCopy.read(engine).getSmssHash();

		secretsAre(Map.of("PASSWORD", "two"));

		assertNotEquals(before, SmssEditCopy.read(engine).getSmssHash());
	}

	@Test
	void theOrderTheSecretStoreGivesItsKeysInDoesNotChangeTheHash() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\n"));
		Map<String, Object> ab = new LinkedHashMap<>();
		ab.put("A_KEY", "1");
		ab.put("B_KEY", "2");
		Map<String, Object> ba = new LinkedHashMap<>();
		ba.put("B_KEY", "2");
		ba.put("A_KEY", "1");

		secretsAre(ab);
		String first = SmssEditCopy.read(engine).getSmssHash();
		secretsAre(ba);

		assertEquals(first, SmssEditCopy.read(engine).getSmssHash());
	}

	@Test
	void theSecretSectionStartsOnItsOwnLine() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\nLAST\tvalue"));
		secretsAre(Map.of("API_KEY", "abc"));

		String smss = SmssEditCopy.read(engine).getSmss();

		assertTrue(smss.contains("LAST\tvalue\n#Comments below this section will be lost\n"), smss);
		assertFalse(smss.contains("abc"), smss);
	}

	@Test
	void theCopyShowsWhatTheEngineReads() throws IOException {
		Path smss = this.folder.resolve("engine.smss");
		for (Charset savedAs : List.of(StandardCharsets.UTF_8, StandardCharsets.ISO_8859_1)) {
			Files.write(smss, "ENGINE\tid\nNOTE\tCaf\u00e9\n".getBytes(savedAs));

			SmssEditCopy copy = SmssEditCopy.read(engineAt(smss));

			assertEquals("ENGINE\tid\nNOTE\tCaf\u00e9\n", copy.getSmss());
			assertEquals("Caf\u00e9", copy.getEntries().get(1).value());
		}
	}

	@Test
	void aMissingFileOrAFolderIsReported() throws IOException {
		IEngine missing = engineAt(this.folder.resolve("missing.smss"));
		IEngine folderEngine = engineAt(Files.createDirectory(this.folder.resolve("folder")));

		for (IEngine engine : new IEngine[] { missing, folderEngine }) {
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SmssEditCopy.read(engine));
			assertEquals("Could not find smss file for engine id. Please reach out to an administrator for assistance",
					e.getMessage());
		}
	}

	@Test
	void aFileThatCannotBeReadIsReported() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\n"));
		try (MockedStatic<Files> files = mockStatic(Files.class, CALLS_REAL_METHODS)) {
			files.when(() -> Files.readAllBytes(any(Path.class))).thenThrow(new IOException("disk"));

			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SmssEditCopy.read(engine));
			assertEquals("An error occurred reading the current smss details of engine id. Detailed message = disk",
					e.getMessage());
		}
	}

	@Test
	void aSaveFromTheCurrentCopyGoesThrough() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\n"));
		String smssHash = SmssEditCopy.read(engine).getSmssHash();

		assertDoesNotThrow(() -> SmssEditCopy.requireCurrent(engine, smssHash));
	}

	@Test
	void aSaveFromAnOlderCopyIsRefusedAsChanged() throws IOException {
		Path smss = write("ENGINE\tid\nURL\tone\n");
		IEngine engine = engineAt(smss);
		String smssHash = SmssEditCopy.read(engine).getSmssHash();
		Files.writeString(smss, "ENGINE\tid\nURL\ttwo\n");

		ContentChangedException e = assertThrows(ContentChangedException.class,
				() -> SmssEditCopy.requireCurrent(engine, smssHash));

		assertEquals(SmssEditCopy.SMSS_CHANGED, e.getErrorCode());
		assertTrue(e.getMessage().contains("changed since you opened it"), e.getMessage());
	}

	@Test
	void aSaveWithoutTheHashIsRefused() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\n"));

		for (String smssHash : new String[] { null, " " }) {
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
					() -> SmssEditCopy.requireCurrent(engine, smssHash));
			assertFalse(e instanceof ContentChangedException);
			assertTrue(e.getMessage().contains(SmssEditCopy.SMSS_HASH), e.getMessage());
		}
	}

	/**
	 * The values are listed in the file's order, a secret without its value, and
	 * the engine's id, name and type locked.
	 */
	@Test
	void theEntriesFollowTheFileOrder() throws IOException {
		IEngine engine = engineAt(write("# settings\nENGINE\tid\nZ_LAST\tz\nA_FIRST\t a \nPASSWORD\thunter2\n"));

		List<SmssEditCopy.Entry> entries = SmssEditCopy.read(engine).getEntries();

		assertEquals(List.of(new SmssEditCopy.Entry("ENGINE", "id", false, SmssEditCopy.STORED_IN_FILE, true, false),
				new SmssEditCopy.Entry("Z_LAST", "z", false, SmssEditCopy.STORED_IN_FILE, false, true),
				new SmssEditCopy.Entry("A_FIRST", "a", false, SmssEditCopy.STORED_IN_FILE, false, true),
				new SmssEditCopy.Entry("PASSWORD", null, true, SmssEditCopy.STORED_IN_FILE, false, true)), entries);
	}

	/**
	 * The secret store's values come after the file's, in key order. A key in both
	 * keeps its place in the file with the store's value, which the engine reads,
	 * and a key the file holds cannot be removed, since a save with a secret store
	 * leaves the file as it is.
	 */
	@Test
	void aKeyInTheFileAndTheSecretStoreIsListedOnceWithTheStoresValue() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\nURL\tfile-url\nPORT\t1\n"));
		Map<String, Object> secrets = new LinkedHashMap<>();
		secrets.put("URL", "store-url");
		secrets.put("TOKEN", "t");
		secrets.put("B", "b");
		secretsAre(secrets);

		List<SmssEditCopy.Entry> entries = SmssEditCopy.read(engine).getEntries();

		assertEquals(List.of(new SmssEditCopy.Entry("ENGINE", "id", false, SmssEditCopy.STORED_IN_FILE, true, false),
				new SmssEditCopy.Entry("URL", "store-url", false, SmssEditCopy.STORED_IN_SECRET_STORE, false, false),
				new SmssEditCopy.Entry("PORT", "1", false, SmssEditCopy.STORED_IN_FILE, false, false),
				new SmssEditCopy.Entry("B", "b", false, SmssEditCopy.STORED_IN_SECRET_STORE, false, true),
				new SmssEditCopy.Entry("TOKEN", null, true, SmssEditCopy.STORED_IN_SECRET_STORE, false, true)),
				entries);
	}

	/**
	 * A Google model's PROJECT is its cloud project, not the engine's id, so an
	 * engine can change it.
	 */
	@Test
	void anEnginesProjectKeyIsNotLocked() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\nPROJECT\tmy-gcp-project\n"));
		SmssEditCopy copy = SmssEditCopy.read(engine);

		assertFalse(copy.getEntries().get(1).locked());
		assertEquals("ENGINE\tid\nPROJECT\tother-project\n",
				copy.withChanges(List.of(new SmssEditCopy.Change("PROJECT", "other-project", false))));
	}

	/**
	 * A changed key keeps its place, new keys go at the end in the order given, and
	 * every other line, comments and blank lines included, stays as it is.
	 */
	@Test
	void changesKeepEveryLineInPlaceAndAddNewKeysInOrder() throws IOException {
		IEngine engine = engineAt(write("# header\nENGINE\tid\nURL\tone\n\nPORT\t1\n"));

		String text = SmssEditCopy.read(engine)
				.withChanges(List.of(new SmssEditCopy.Change("NEW_B", "b", false),
						new SmssEditCopy.Change("URL", "two", false), new SmssEditCopy.Change("NEW_A", "a", false)));

		assertEquals("# header\nENGINE\tid\nURL\ttwo\n\nPORT\t1\nNEW_B\tb\nNEW_A\ta\n", text);
	}

	/**
	 * A removed key loses every line its value goes on over.
	 */
	@Test
	void aRemovalTakesEveryLineOfTheValue() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\nINIT\tone \\\n  two\nURL\tu\n"));

		String text = SmssEditCopy.read(engine).withChanges(List.of(new SmssEditCopy.Change("INIT", null, true)));

		assertEquals("ENGINE\tid\nURL\tu\n", text);
	}

	/**
	 * The secrets left alone stay masked, so the save keeps their values, and a
	 * secret given a new value takes it.
	 */
	@Test
	void secretsLeftAloneStayMasked() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\nPASSWORD\thunter2\nAPI_KEY\tk\nURL\tu\n"));

		String text = SmssEditCopy.read(engine).withChanges(
				List.of(new SmssEditCopy.Change("URL", "v", false), new SmssEditCopy.Change("API_KEY", "new", false)));

		assertEquals("ENGINE\tid\nPASSWORD\t" + Constants.SENSITIVE_INFO_MASK + "\nAPI_KEY\tnew\nURL\tv\n",
				text);
	}

	/**
	 * A file saved on Windows keeps its line endings, on changed and new lines too.
	 */
	@Test
	void changesKeepWindowsLineEndings() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\r\nURL\tone\r\n"));

		String text = SmssEditCopy.read(engine).withChanges(
				List.of(new SmssEditCopy.Change("URL", "two", false), new SmssEditCopy.Change("NEW", "n", false)));

		assertEquals("ENGINE\tid\r\nURL\ttwo\r\nNEW\tn\r\n", text);
	}

	/**
	 * The engine's id, name and type are refused in any case, and so is a new key
	 * spelled like one of them.
	 */
	@Test
	void theEnginesOwnKeysCannotBeChanged() throws IOException {
		SmssEditCopy copy = SmssEditCopy.read(engineAt(write("ENGINE\tid\nENGINE_ALIAS\tname\n")));

		for (SmssEditCopy.Change change : List.of(new SmssEditCopy.Change("ENGINE", "other", false),
				new SmssEditCopy.Change("ENGINE_ALIAS", null, true),
				new SmssEditCopy.Change("engine_type", "x", false))) {
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
					() -> copy.withChanges(List.of(change)));
			assertTrue(e.getMessage().contains("cannot be changed or removed"), e.getMessage());
		}
	}

	/**
	 * With a secret store, a save leaves the file as it is, so a key the file holds
	 * can be changed but not removed.
	 */
	@Test
	void aFileKeyCannotBeRemovedWhenASecretStoreIsSetUp() throws IOException {
		IEngine engine = engineAt(write("ENGINE\tid\nURL\tu\n"));
		secretsAre(Map.of("TOKEN", "t"));
		SmssEditCopy copy = SmssEditCopy.read(engine);

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> copy.withChanges(List.of(new SmssEditCopy.Change("URL", null, true))));

		assertTrue(e.getMessage().contains("can be changed but not removed"), e.getMessage());
		assertDoesNotThrow(() -> copy.withChanges(List.of(new SmssEditCopy.Change("TOKEN", null, true))));
	}

	/**
	 * Changes the save cannot make are refused before anything is written.
	 */
	@Test
	void changesTheSaveCannotMakeAreRefused() throws IOException {
		SmssEditCopy copy = SmssEditCopy.read(engineAt(write("ENGINE\tid\nURL\tu\n")));

		assertThrows(IllegalArgumentException.class, () -> copy.withChanges(List.of()));
		assertThrows(IllegalArgumentException.class,
				() -> copy.withChanges(List.of(new SmssEditCopy.Change(" ", "v", false))));
		assertThrows(IllegalArgumentException.class, () -> copy.withChanges(
				List.of(new SmssEditCopy.Change("URL", "a", false), new SmssEditCopy.Change("URL", "b", false))));
		assertThrows(IllegalArgumentException.class,
				() -> copy.withChanges(List.of(new SmssEditCopy.Change("MISSING", null, true))));
		assertThrows(IllegalArgumentException.class,
				() -> copy.withChanges(List.of(new SmssEditCopy.Change("URL", null, false))));
		assertThrows(IllegalArgumentException.class,
				() -> copy.withChanges(List.of(new SmssEditCopy.Change("a new key", "v", false))));
	}

	/**
	 * The copy a reactor returns carries the entries beside the text and hash.
	 */
	@Test
	void theReactorCopyCarriesTheEntries() throws IOException {
		Map<String, Object> copy = SmssEditCopy.read(engineAt(write("ENGINE\tid\n"))).toMap();

		assertEquals(List.of(SmssEditCopy.SMSS, SmssEditCopy.SMSS_HASH, SmssEditCopy.ENTRIES),
				List.copyOf(copy.keySet()));
		List<?> entries = (List<?>) copy.get(SmssEditCopy.ENTRIES);
		assertEquals("ENGINE", ((Map<?, ?>) entries.get(0)).get("key"));
		assertNull(SmssEditCopy.read(engineAt(write("PASSWORD\tp\n"))).getEntries().get(0).value());
	}

	private Path write(String content) throws IOException {
		return Files.writeString(this.folder.resolve("engine.smss"), content);
	}

	private void secretsAre(Map<String, Object> secrets) {
		this.secretsFactory.when(SecretsFactory::getSecretConnector).thenReturn(this.secretStore);
		when(this.secretStore.getEngineSecrets(IEngine.CATALOG_TYPE.DATABASE, "id", "name")).thenReturn(secrets);
	}

	private static IEngine engineAt(Path smssFile) {
		IEngine engine = mock(IEngine.class);
		when(engine.getSmssFilePath()).thenReturn(smssFile.toString());
		when(engine.getEngineId()).thenReturn("id");
		when(engine.getEngineName()).thenReturn("name");
		when(engine.getCatalogType()).thenReturn(IEngine.CATALOG_TYPE.DATABASE);
		return engine;
	}
}
