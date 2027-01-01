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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.engine.api.IEngine;
import prerna.engine.impl.storage.GoogleCloudStorageEngine;
import prerna.engine.impl.storage.JCIFSStorageEngine;
import prerna.engine.impl.storage.LocalFileSystemStorageEngine;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.InternalUtility;

/**
 * Each test has an engine named Sales in the base folder, and a user who is not
 * an admin unless the test says so.
 */
class SmssFileSettingsGuardUnitTests {

	private static final String REFUSED = "Only an admin can have an engine open a file outside its own folder, "
			+ "so these settings cannot be saved: ";

	@TempDir
	Path tempDir;

	private final User user = new User();
	private Path engineFolder;
	private Properties savedCoreProp;
	private MockedStatic<SecurityAdminUtils> admins;

	@BeforeEach
	void createTheEngineFolder() throws IOException {
		this.savedCoreProp = InternalUtility.getCoreProp();
		Path base = Files.createDirectories(this.tempDir.resolve("base"));
		Properties rdfMap = new Properties();
		rdfMap.setProperty(Constants.BASE_FOLDER, base.toString());
		InternalUtility.setCoreProp(rdfMap);
		this.engineFolder = Files.createDirectories(base.resolve("db/Sales__engine-1"));
		this.admins = mockStatic(SecurityAdminUtils.class);
		this.admins.when(() -> SecurityAdminUtils.userIsAdmin(any())).thenReturn(false);
	}

	@AfterEach
	void restore() {
		this.admins.close();
		InternalUtility.setCoreProp(this.savedCoreProp);
	}

	@Test
	void aSettingIsFoundInAnyCase() {
		assertThrows(IllegalArgumentException.class,
				() -> create(IEngine.CATALOG_TYPE.DATABASE, settings("tinker_file", "/data/sales.tg")));
	}

	@Test
	void aSettingWithTwoValuesIsRefused() {
		Properties settings = settings("TINKER_FILE", "@BaseFolder@/db/@ENGINE@/sales.tg", "tinker_file",
				"/data/sales.tg");

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> create(IEngine.CATALOG_TYPE.DATABASE, settings));

		assertTrue(refused.getMessage().endsWith("can have only one value"), refused.getMessage());
	}

	@ParameterizedTest
	@CsvSource({ "TINKER_FILE, @BaseFolder@/db/@ENGINE@/sales.tg", "DATA_FILE, @BaseFolder@/db/@ENGINE@/sales.csv",
			"RDF_FILE_NAME, sales.jnl" })
	void aFileInTheEngineFolderIsAccepted(String setting, String file) {
		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.DATABASE, settings(setting, file)));
	}

	@ParameterizedTest
	@CsvSource({ "TINKER_FILE, /data/sales.tg", "TINKER_FILE, @BaseFolder@/db/@ENGINE@/../other/sales.tg",
			"DATA_FILE, @BaseFolder@/db/other/sales.csv", "RDF_FILE_NAME, ../other/sales.jnl",
			"RDF_FILE_NAME, /data/sales.jnl", "RDF_FILE_NAME, file:/data/sales.jnl", "RDF_FILE_PATH, /data/sales.rdf" })
	void aFileOutsideTheEngineFolderIsRefused(String setting, String file) {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> create(IEngine.CATALOG_TYPE.DATABASE, settings(setting, file)));

		assertEquals(REFUSED + setting, refused.getMessage());
	}

	@Test
	void aLinkOutOfTheEngineFolderIsRefused() throws IOException {
		Files.createSymbolicLink(this.engineFolder.resolve("linked"),
				Files.createDirectories(this.tempDir.resolve("outside")));

		assertThrows(IllegalArgumentException.class, () -> create(IEngine.CATALOG_TYPE.DATABASE,
				settings(Constants.TINKER_FILE, "@BaseFolder@/db/@ENGINE@/linked/sales.tg")));
	}

	@Test
	void theAddressOfAJsonEngineIsCheckedOnlyWhenItIsAFile() {
		assertThrows(IllegalArgumentException.class, () -> create(IEngine.CATALOG_TYPE.DATABASE,
				settings("input_type", "file", "input_url", "db/other/sales.json")));
		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.DATABASE,
				settings("input_type", "file", "input_url", "db/Sales__engine-1/sales.json")));
		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.DATABASE,
				settings("input_type", "rest", "input_url", "https://example.com/sales")));
	}

	@Test
	void thePrefixIsAFolderOnlyForALocalStorage() {
		assertThrows(IllegalArgumentException.class,
				() -> create(IEngine.CATALOG_TYPE.STORAGE,
						settings(Constants.ENGINE_TYPE, LocalFileSystemStorageEngine.class.getName(),
								LocalFileSystemStorageEngine.PATH_PREFIX, "/data")));
		assertThrows(IllegalArgumentException.class,
				() -> create(IEngine.CATALOG_TYPE.STORAGE,
						settings(Constants.ENGINE_TYPE, LocalFileSystemStorageEngine.class.getName(),
								LocalFileSystemStorageEngine.LEGACY_LOCAL_PATH_PREFIX, "/data")));
		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.STORAGE, settings(Constants.ENGINE_TYPE,
				JCIFSStorageEngine.class.getName(), LocalFileSystemStorageEngine.PATH_PREFIX, "/data")));
	}

	@ParameterizedTest
	@ValueSource(strings = { GoogleCloudStorageEngine.GCS_SERVICE_ACCOUNT_FILE_KEY,
			GoogleCloudStorageEngine.GCP_SERVICE_ACCOUNT_FILE_KEY })
	void theKeyFileOfAServiceAccountIsInTheEngineFolder(String setting) {
		String keyInFolder = EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.STORAGE, "engine-1",
				"Sales") + "/key.json";

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> create(IEngine.CATALOG_TYPE.STORAGE, settings(setting, "/data/key.json")));

		assertEquals(REFUSED + setting, refused.getMessage());
		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.STORAGE, settings(setting, keyInFolder)));
		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.STORAGE, settings(setting, " ")));
	}

	@Test
	void theInsightsDatabaseOfAProjectIsInTheFolderOfTheProject() {
		Properties settings = settings(Constants.PROJECT, "project-1", Constants.PROJECT_ALIAS, "Reports",
				Constants.RDBMS_INSIGHTS, "project/@PROJECT@/insights_database");
		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.PROJECT, settings));

		settings.setProperty(Constants.RDBMS_INSIGHTS, "db/security/database");
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> create(IEngine.CATALOG_TYPE.PROJECT, settings));

		assertEquals(REFUSED.replace("an engine", "a project") + Constants.RDBMS_INSIGHTS, refused.getMessage());
	}

	@Test
	void anAdminCanHaveAnEngineOpenAnyFile() {
		this.admins.when(() -> SecurityAdminUtils.userIsAdmin(this.user)).thenReturn(true);
		Properties settings = settings(Constants.TINKER_FILE, "/data/sales.tg");

		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.DATABASE, settings));
		assertDoesNotThrow(() -> SmssFileSettingsGuard.requireUserCanSave(this.user, engine(settings()), settings));
	}

	@Test
	void aFileTheEngineOpensAlreadyCanStay() {
		IEngine engine = engine(settings(Constants.TINKER_FILE, "/data/sales.tg"));

		assertDoesNotThrow(() -> SmssFileSettingsGuard.requireUserCanSave(this.user, engine,
				settings(Constants.TINKER_FILE, "/data/sales.tg", "TINKER_DRIVER", "TG")));
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, () -> SmssFileSettingsGuard
				.requireUserCanSave(this.user, engine, settings(Constants.TINKER_FILE, "/data/other.tg")));
		assertEquals(REFUSED + Constants.TINKER_FILE, refused.getMessage());
	}

	@Test
	void aFolderAnOpenStorageKeepsUnderAnotherNameCanStay() {
		String local = LocalFileSystemStorageEngine.class.getName();
		IEngine engine = engine(
				settings(Constants.ENGINE_TYPE, local, LocalFileSystemStorageEngine.PATH_PREFIX, "/data"));

		assertDoesNotThrow(
				() -> SmssFileSettingsGuard.requireUserCanSave(this.user, engine, settings(Constants.ENGINE_TYPE, local,
						LocalFileSystemStorageEngine.LEGACY_LOCAL_PATH_PREFIX, "/data")));
	}

	private void create(IEngine.CATALOG_TYPE type, Properties settings) {
		SmssFileSettingsGuard.requireUserCanCreate(this.user, type, settings);
	}

	private static IEngine engine(Properties settings) {
		IEngine engine = mock(IEngine.class);
		when(engine.getCatalogType()).thenReturn(IEngine.CATALOG_TYPE.DATABASE);
		when(engine.getSmssProp()).thenReturn(settings);
		return engine;
	}

	/**
	 * The settings of the engine named Sales.
	 *
	 * @param namesAndValues the settings to add, each name followed by its value
	 * @return the settings
	 */
	private static Properties settings(String... namesAndValues) {
		Properties settings = new Properties();
		settings.setProperty(Constants.ENGINE, "engine-1");
		settings.setProperty(Constants.ENGINE_ALIAS, "Sales");
		for (int i = 0; i < namesAndValues.length; i += 2) {
			settings.setProperty(namesAndValues[i], namesAndValues[i + 1]);
		}
		return settings;
	}
}
