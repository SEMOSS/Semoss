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

import java.io.File;
import java.io.IOException;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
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

	private static final String MISPLACED = "An engine can only open files in its own folder, and no H2 database in its "
			+ "assets, so these settings cannot be saved: ";

	private static final String ADMIN_ONLY = "Only an admin can have an engine run code when it connects or use other "
			+ "files of the server, so these settings cannot be saved: ";

	private static final String CODE = "CREATE ALIAS TWICE AS 'int twice(int i) { return 2 * i; }'";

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

	@ParameterizedTest
	@ValueSource(strings = { "jdbc:h2:@BaseFolder@/db/@ENGINE@/database",
			"jdbc:h2:nio:@BaseFolder@/db/@ENGINE@/database", "jdbc:h2:tcp://db.example.com/sales" })
	void aDatabaseInTheEngineFolderOrOnAServerIsAccepted(String url) {
		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.DATABASE,
				settings(Constants.RDBMS_TYPE, "H2_DB", Constants.CONNECTION_URL, url)));
	}

	@ParameterizedTest
	@CsvSource({ "H2_DB, jdbc:h2:@BaseFolder@/db/security/database", "H2_DB, jdbc:h2:/data/sales",
			"H2_DB, jdbc:h2:/data/sales;INIT=SELECT 1",
			"SQLITE, jdbc:sqlite:@BaseFolder@/db/@ENGINE@/../security/database.sqlite",
			"SQLITE, jdbc:sqlite:file:/data/sales.db", "H2_DB, jdbc:derby:/data/sales",
			// the driver goes by the URL, whatever the type says
			"POSTGRES, jdbc:h2:/data/sales",
			// users can change the files in the assets
			"H2_DB, jdbc:h2:@BaseFolder@/db/@ENGINE@/app_root/version/assets/database",
			"H2_DB, jdbc:h2:@BaseFolder@/db/@ENGINE@/app_root/version/assets/database;INIT=SELECT 1" })
	void noOneCanMoveADatabaseOutOfTheEngineFolder(String type, String url) {
		Properties settings = settings(Constants.RDBMS_TYPE, type, Constants.CONNECTION_URL, url);

		assertNoOneCanSave(settings, Constants.CONNECTION_URL);
	}

	@ParameterizedTest
	@CsvSource({ "H2_DB, jdbc:h2:@BaseFolder@/db/@ENGINE@/database;INIT=SELECT 1", "H2_DB, jdbc:h2:mem:sales",
			// a Derby database cannot be checked for code
			"H2_DB, jdbc:derby:@BaseFolder@/db/@ENGINE@/database",
			"MARIADB, jdbc:mariadb://db.example.com/sales?allowLocalInfile=true" })
	void onlyAnAdminCanHaveAnEngineRunCodeWhenItConnects(String type, String url) {
		Properties settings = settings(Constants.RDBMS_TYPE, type, Constants.CONNECTION_URL, url);

		assertOnlyAnAdminCanSave(IEngine.CATALOG_TYPE.DATABASE, settings, Constants.CONNECTION_URL);
	}

	@Test
	void aConnectionUrlIsFoundInAnyCase() {
		assertThrows(IllegalArgumentException.class, () -> create(IEngine.CATALOG_TYPE.DATABASE,
				settings("rdbms_type", "H2_DB", "connection_url", "jdbc:h2:/data/sales")));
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

	@Test
	void everyDatabaseOfAnEngineWithSeveralIsChecked() {
		Properties settings = settings("CONNECTIONS_TO_FILL", "1,2", "SETUP_RDBMS_TYPE", "H2_DB",
				"SETUP_CONNECTION_URL", "jdbc:h2:/data/setup", "1_RDBMS_TYPE", "POSTGRES", "1_CONNECTION_URL",
				"jdbc:postgresql://db.example.com/sales", "2_RDBMS_TYPE", "H2_DB", "2_CONNECTION_URL",
				"jdbc:h2:/data/sales");

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> create(IEngine.CATALOG_TYPE.DATABASE, settings));

		assertEquals(MISPLACED + "2_CONNECTION_URL, SETUP_CONNECTION_URL", refused.getMessage());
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
	void noOneCanHaveAnEngineOpenAFileOutsideItsFolder(String setting, String file) {
		assertNoOneCanSave(settings(setting, file), setting);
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
	void onlyAnAdminCanGiveALocalStorageAFolderOfTheServer() {
		for (String setting : List.of(LocalFileSystemStorageEngine.PATH_PREFIX,
				LocalFileSystemStorageEngine.LEGACY_LOCAL_PATH_PREFIX)) {
			assertOnlyAnAdminCanSave(IEngine.CATALOG_TYPE.STORAGE,
					settings(Constants.ENGINE_TYPE, LocalFileSystemStorageEngine.class.getName(), setting, "/data"),
					setting);
		}
	}

	@Test
	void thePrefixIsAFolderOnlyForALocalStorage() {
		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.STORAGE, settings(Constants.ENGINE_TYPE,
				JCIFSStorageEngine.class.getName(), LocalFileSystemStorageEngine.PATH_PREFIX, "/data")));
	}

	@ParameterizedTest
	@ValueSource(strings = { GoogleCloudStorageEngine.GCS_SERVICE_ACCOUNT_FILE_KEY,
			GoogleCloudStorageEngine.GCP_SERVICE_ACCOUNT_FILE_KEY })
	void onlyAnAdminCanUseAKeyFileOutsideTheEngineFolder(String setting) {
		String keyInFolder = EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.STORAGE, "engine-1",
				"Sales") + "/key.json";

		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.STORAGE, settings(setting, keyInFolder)));
		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.STORAGE, settings(setting, " ")));
		assertOnlyAnAdminCanSave(IEngine.CATALOG_TYPE.STORAGE, settings(setting, "/data/key.json"), setting);
	}

	@Test
	void theInsightsDatabaseOfAProjectIsInTheFolderOfTheProject() {
		Properties settings = settings(Constants.PROJECT, "project-1", Constants.PROJECT_ALIAS, "Reports",
				Constants.RDBMS_INSIGHTS, "project/@PROJECT@/insights_database");
		assertDoesNotThrow(() -> create(IEngine.CATALOG_TYPE.PROJECT, settings));

		settings.setProperty(Constants.RDBMS_INSIGHTS, "db/security/database");
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> create(IEngine.CATALOG_TYPE.PROJECT, settings));

		assertEquals(MISPLACED.replace("An engine", "A project") + Constants.RDBMS_INSIGHTS, refused.getMessage());
	}

	@Test
	void aFileTheEngineOpensAlreadyCanStay() {
		IEngine engine = engine(settings(Constants.TINKER_FILE, "/data/sales.tg"));

		assertDoesNotThrow(() -> SmssFileSettingsGuard.requireUserCanSave(this.user, engine,
				settings(Constants.TINKER_FILE, "/data/sales.tg", "TINKER_DRIVER", "TG")));
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, () -> SmssFileSettingsGuard
				.requireUserCanSave(this.user, engine, settings(Constants.TINKER_FILE, "/data/other.tg")));
		assertEquals(MISPLACED + Constants.TINKER_FILE, refused.getMessage());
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

	@Test
	void anUploadCanOnlyBringAnH2FileWithData() throws Exception {
		Properties settings = settings(Constants.RDBMS_TYPE, "H2_DB", Constants.CONNECTION_URL,
				"jdbc:h2:@BaseFolder@/db/@ENGINE@/database");
		File smssFile = smssFile(settings);
		h2File(this.engineFolder.resolve("database"), "CREATE TABLE SALES(ID INT)");
		assertDoesNotThrow(() -> upload(IEngine.CATALOG_TYPE.DATABASE, settings, smssFile));

		h2File(this.engineFolder.resolve("database"), CODE);
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> upload(IEngine.CATALOG_TYPE.DATABASE, settings, smssFile));
		assertTrue(refused.getMessage().contains("It holds a Java function"), refused.getMessage());

		this.admins.when(() -> SecurityAdminUtils.userIsAdmin(this.user)).thenReturn(true);
		assertDoesNotThrow(() -> upload(IEngine.CATALOG_TYPE.DATABASE, settings, smssFile));
	}

	@Test
	void anUploadedProjectCanOnlyBringInsightsWithoutCode() throws Exception {
		Properties settings = settings(Constants.PROJECT, "project-1", Constants.PROJECT_ALIAS, "Reports",
				Constants.RDBMS_INSIGHTS, "project/@PROJECT@/insights_database");
		File smssFile = smssFile(settings);
		Path insights = Files.createDirectories(this.tempDir.resolve("base/project/Reports__project-1"))
				.resolve("insights_database");
		// the platform makes the file when the upload brings none
		assertDoesNotThrow(() -> upload(IEngine.CATALOG_TYPE.PROJECT, settings, smssFile));

		h2File(insights, CODE);
		assertThrows(IllegalArgumentException.class, () -> upload(IEngine.CATALOG_TYPE.PROJECT, settings, smssFile));
	}

	@Test
	void anUploadOpensWithTheSettingsThatWereChecked() throws Exception {
		Properties checked = settings(Constants.TINKER_FILE, "@BaseFolder@/db/@ENGINE@/sales.tg");
		File smssFile = smssFile(settings(Constants.TINKER_FILE, "/data/sales.tg"));

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> upload(IEngine.CATALOG_TYPE.DATABASE, checked, smssFile));
		assertEquals("The smss file Sales.smss is not the one that was checked for this upload", refused.getMessage());
	}

	@Test
	void aSaveCannotMoveAnEngineToAnH2FileWithCode() throws Exception {
		IEngine engine = engine(settings(Constants.RDBMS_TYPE, "H2_DB", Constants.CONNECTION_URL,
				"jdbc:h2:@BaseFolder@/db/@ENGINE@/database"));
		h2File(this.engineFolder.resolve("other"), CODE);

		try (Connection open = DriverManager.getConnection("jdbc:h2:" + this.engineFolder.resolve("database"))) {
			// the file the engine has open is locked, so it cannot be read again
			assertDoesNotThrow(() -> SmssFileSettingsGuard.requireUserCanSave(this.user, engine,
					settings(Constants.RDBMS_TYPE, "H2_DB", Constants.CONNECTION_URL,
							"jdbc:h2:nio:@BaseFolder@/db/@ENGINE@/database;MODE=MySQL")));
			assertThrows(IllegalArgumentException.class,
					() -> SmssFileSettingsGuard.requireUserCanSave(this.user, engine, settings(Constants.RDBMS_TYPE,
							"H2_DB", Constants.CONNECTION_URL, "jdbc:h2:@BaseFolder@/db/@ENGINE@/other")));
		}
	}

	/**
	 * Checks a setting that is refused for every user, in a new engine or a save.
	 */
	private void assertNoOneCanSave(Properties settings, String setting) {
		for (boolean admin : new boolean[] { false, true }) {
			this.admins.when(() -> SecurityAdminUtils.userIsAdmin(this.user)).thenReturn(admin);

			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> create(IEngine.CATALOG_TYPE.DATABASE, settings));
			assertEquals(MISPLACED + setting, refused.getMessage());
			refused = assertThrows(IllegalArgumentException.class,
					() -> SmssFileSettingsGuard.requireUserCanSave(this.user, engine(settings()), settings));
			assertEquals(MISPLACED + setting, refused.getMessage());
		}
	}

	/** Checks a setting that an admin can save in a new engine, and no one else. */
	private void assertOnlyAnAdminCanSave(IEngine.CATALOG_TYPE type, Properties settings, String setting) {
		this.admins.when(() -> SecurityAdminUtils.userIsAdmin(this.user)).thenReturn(false);
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, () -> create(type, settings));
		assertEquals(ADMIN_ONLY + setting, refused.getMessage());

		this.admins.when(() -> SecurityAdminUtils.userIsAdmin(this.user)).thenReturn(true);
		assertDoesNotThrow(() -> create(type, settings));
	}

	private void upload(IEngine.CATALOG_TYPE type, Properties settings, File smssFile) {
		SmssFileSettingsGuard.requireUserCanOpenUpload(this.user, type, settings, smssFile);
	}

	/** Writes the smss file of an upload. */
	private File smssFile(Properties settings) throws IOException {
		File file = this.tempDir.resolve("Sales.smss").toFile();
		try (Writer writer = Files.newBufferedWriter(file.toPath())) {
			settings.store(writer, null);
		}
		return file;
	}

	/** Runs SQL in an H2 file, which is made when it does not exist. */
	private static void h2File(Path path, String sql) throws SQLException {
		try (Connection connection = DriverManager.getConnection("jdbc:h2:" + path);
				Statement statement = connection.createStatement()) {
			statement.execute(sql);
		}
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
