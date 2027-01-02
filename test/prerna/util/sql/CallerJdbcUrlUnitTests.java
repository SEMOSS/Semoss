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
package prerna.util.sql;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mariadb.jdbc.Configuration;

class CallerJdbcUrlUnitTests {

	@TempDir
	Path tempDir;

	private Path folder;

	@BeforeEach
	void createTheFolder() throws IOException {
		this.folder = Files.createDirectories(this.tempDir.resolve("insight"));
	}

	@ParameterizedTest
	@NullSource
	@ValueSource(strings = { "", "jdbc:postgresql://db.example.com:5432/sales", "jdbc:sqlserver://db.example.com",
			"jdbc:h2:tcp://db.example.com/~/sales", "jdbc:h2:ssl://db.example.com/sales;MODE=MySQL",
			"jdbc:derby://db.example.com:1527/sales" })
	void aDatabaseServerIsAccepted(String url) {
		assertDoesNotThrow(() -> CallerJdbcUrl.requireDatabaseServer(url));
		assertDoesNotThrow(() -> CallerJdbcUrl.requireDatabaseServerOrFileIn(url, this.folder.toString()));
	}

	@ParameterizedTest
	@ValueSource(strings = { "jdbc:h2:/data/sales", "jdbc:h2:file:/data/sales", "jdbc:h2:nio:/data/sales",
			"jdbc:h2:zip:/data/sales.zip!/sales", "jdbc:h2:~/sales", "jdbc:h2:sales", "JDBC:H2:/data/sales",
			"jdbc:h2:mem:sales", "jdbc:h2:.", "jdbc:sqlite:/data/sales.db", "jdbc:sqlite:sales.db",
			"jdbc:sqlite::memory:", "jdbc:sqlite:", "jdbc:derby:/data/sales", "jdbc:derby:sales;create=true",
			"jdbc:derby:memory:sales" })
	void aDatabaseOnThisServerIsRefusedWhenOnlyAServerWillDo(String url) {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> CallerJdbcUrl.requireDatabaseServer(url));

		assertEquals("The connection has to be to a database server", refused.getMessage());
	}

	@ParameterizedTest
	@ValueSource(strings = { "jdbc:h2:%s/sales", "jdbc:h2:file:%s/sales;MODE=MySQL", "jdbc:h2:file:nio:%s/sales",
			"jdbc:sqlite:%s/sales.db", "jdbc:sqlite:%s/sales.db?date_class=TEXT", "jdbc:derby:%s/sales;create=true" })
	void aDatabaseFileInTheFolderIsAccepted(String url) {
		assertDoesNotThrow(
				() -> CallerJdbcUrl.requireDatabaseServerOrFileIn(url.formatted(this.folder), this.folder.toString()));
	}

	@ParameterizedTest
	@ValueSource(strings = { "jdbc:h2:%s/../sales", "jdbc:h2:%s", "jdbc:h2:%s-other/sales", "jdbc:h2:~/sales",
			"jdbc:h2:./sales", "jdbc:h2:zip:%s/sales.zip!/sales", "jdbc:h2:mem:sales", "jdbc:sqlite:%s/../sales.db",
			"jdbc:sqlite:sales.db", "jdbc:sqlite:%s/sales.db ", "jdbc:sqlite::memory:", "jdbc:derby:%s/../sales",
			"jdbc:derby:classpath:sales" })
	void aDatabaseOutsideTheFolderIsRefused(String url) {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> CallerJdbcUrl.requireDatabaseServerOrFileIn(url.formatted(this.folder), this.folder.toString()));

		assertEquals("The connection has to be to a database server or to a database file in its own folder",
				refused.getMessage());
	}

	@ParameterizedTest
	@CsvSource({ "jdbc:h2:%s/sales;INIT=SELECT 1, false", "jdbc:h2:%s/../sales;INIT=SELECT 1, true",
			"jdbc:sqlite:%s/sales.db?enable_load_extension=true, false", "jdbc:sqlite:file:%s/sales.db, true",
			"jdbc:derby:%s/sales;createFrom=/data/sales, false", "jdbc:derby:/data/sales;createFrom=/data/sales, true",
			"jdbc:h2:mem:sales, false", "jdbc:h2:tcp://db.example.com/sales, false",
			"jdbc:mariadb://db.example.com/sales?allowLocalInfile=true, false", ", false" })
	void theFolderOfAFileIsFoundWhateverTheSettingsAre(String url, boolean outside) {
		String fullUrl = url == null ? null : url.formatted(this.folder);

		assertEquals(outside, CallerJdbcUrl.opensFileOutside(fullUrl, this.folder.toString()));
	}

	@Test
	void aLinkOutOfTheFolderIsRefused() throws IOException {
		Path outside = Files.createDirectories(this.tempDir.resolve("outside"));
		Files.createSymbolicLink(this.folder.resolve("linked"), outside);
		// H2 opens the name in the URL with .mv.db added
		Files.createSymbolicLink(this.folder.resolve("sales.mv.db"), outside.resolve("sales.mv.db"));

		assertThrows(IllegalArgumentException.class, () -> CallerJdbcUrl
				.requireDatabaseServerOrFileIn("jdbc:h2:" + this.folder + "/linked/sales", this.folder.toString()));
		assertThrows(IllegalArgumentException.class, () -> CallerJdbcUrl
				.requireDatabaseServerOrFileIn("jdbc:h2:" + this.folder + "/sales", this.folder.toString()));
		assertThrows(IllegalArgumentException.class,
				() -> CallerJdbcUrl.requireDatabaseServerOrFileIn("jdbc:sqlite:" + this.folder + "/linked/sales.db",
						this.folder.toString()));
	}

	@ParameterizedTest
	@CsvSource({ "jdbc:h2:tcp://db.example.com/sales;INIT=SELECT 1, INIT",
			"jdbc:h2:tcp://db.example.com/sales;MODE=MySQL; init =SELECT 1, INIT",
			"jdbc:h2:tcp://db.example.com/sales;IN\\IT=SELECT 1, INIT",
			"jdbc:h2:mem:sales;DATABASE_EVENT_LISTENER=a.b.C, DATABASE_EVENT_LISTENER",
			"jdbc:h2:/data/sales;java_object_serializer=a.b.C, JAVA_OBJECT_SERIALIZER",
			"jdbc:h2:/data/sales;Default_Table_Engine=a.b.C, DEFAULT_TABLE_ENGINE",
			"jdbc:h2:/data/sales;RECOVER_TEST=1, RECOVER_TEST" })
	void anH2SettingThatRunsCodeIsRefused(String url, String setting) {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> CallerJdbcUrl.requireDatabaseServer(url));

		assertEquals("The H2 setting " + setting + " is not allowed in a connection URL", refused.getMessage());
	}

	@ParameterizedTest
	@ValueSource(strings = { "MODE=MySQL", "SCHEMA_SEARCH_PATH=SALES,PUBLIC", "DB_CLOSE_DELAY=-1",
			"query_timeout=180000;cache_size=32768", "NON_KEYWORDS=KEY,VALUE", "IFEXISTS=TRUE", "SCHEMA=\"Sales 2026\"",
			"SCHEMA_SEARCH_PATH=\"Sales 2026\",PUBLIC", "SCHEMA=MY$SCHEMA", "TIME ZONE=GMT+05:30",
			"USER=sa;PASSWORD=P@ss(w0rd)!", "password=", "PASSWORD=''" })
	void anH2SettingWithAPlainValueIsAccepted(String settings) {
		assertDoesNotThrow(() -> CallerJdbcUrl.requireDatabaseServer("jdbc:h2:tcp://db.example.com/sales;" + settings));
	}

	@ParameterizedTest
	@CsvSource(delimiter = '|', quoteCharacter = '`', value = {
			"SCHEMA=(CSVWRITE('/data/sales.csv', 'SELECT 1')) | SCHEMA",
			"cache_size=CSVWRITE('/data/sales.csv', 'SELECT 1') | CACHE_SIZE",
			"MODE=MySQL;LOCK_TIMEOUT=FILE_READ('/data/sales.csv') | LOCK_TIMEOUT", "SCHEMA='A'+'B' | SCHEMA",
			"SCHEMA=SALES\\;SELECT 1 | SCHEMA", "SCHEMA='SALES' COMMENT | SCHEMA",
			"SCHEMA=\"CSVWRITE\"('/data/sales.csv', 'SELECT 1') | SCHEMA",
			"USE\\R=CSVWRITE('/data/sales.csv') | USER" })
	void anH2SettingThatCanCallAFunctionIsRefused(String settings, String setting) {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> CallerJdbcUrl.requireDatabaseServer("jdbc:h2:tcp://db.example.com/sales;" + settings));

		assertEquals("The H2 setting " + setting + " can only have a plain value in a connection URL",
				refused.getMessage());
	}

	@ParameterizedTest
	@ValueSource(strings = { "jdbc:mariadb://db.example.com/sales?allowLocalInfile=true",
			"jdbc:mariadb://db.example.com/sales?useSsl=true&ALLOWLOCALINFILE",
			"jdbc:mariadb://db.example.com/sales?allowLocalInfile=false&allowLocalInfile=true",
			"jdbc:mysql://db.example.com/sales?allowLoadLocalInfile=true",
			"jdbc:mysql://db.example.com/sales?allowLoadLocal%49nfile=true",
			"jdbc:mysql://db.example.com/sales?allowLoadLocalInfileInPath=/data",
			"jdbc:snowflake://db.example.com/?enablePutGet=true",
			"jdbc:clickhouse://db.example.com/sales?localFile=true",
			"jdbc:snowflake://db.example.com/?client_config_file=/data/sales.json",
			"jdbc:redshift://db.example.com/sales?LogLevel=6&LogPath=/data",
			"jdbc:redshift://db.example.com/sales?IniFile=/data/sales.ini",
			"jdbc:athena://Region=us-east-1;LogLevel=TRACE;LogPath=/data",
			"jdbc:opensearch://db.example.com?logLevel=ALL&logOutput=/data/sales",
			"jdbc:es://db.example.com?debug=true&debug.output=/data/sales",
			"jdbc:databricks://db.example.com/default;VolumeOperationAllowedLocalPaths=/data" })
	void aSettingThatUsesFilesOfThisServerIsRefused(String url) {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> CallerJdbcUrl.requireDatabaseServer(url));

		assertEquals("A setting that reads or writes files of this server is not allowed in a connection URL",
				refused.getMessage());
	}

	@ParameterizedTest
	@ValueSource(strings = { "jdbc:mariadb://db.example.com/sales?useSsl=true",
			"jdbc:mariadb://db.example.com/sales?allowLocalInfile=false&useSsl=true",
			"jdbc:mariadb://db.example.com/sales?allowLocalInfile=0", "jdbc:redshift://db.example.com/sales?LogLevel=0",
			"jdbc:databricks://db.example.com/default;httpPath=/sql/1.0" })
	void aUrlThatUsesNoFilesOfThisServerIsAccepted(String url) {
		assertDoesNotThrow(() -> CallerJdbcUrl.requireDatabaseServer(url));
	}

	@ParameterizedTest
	@CsvSource({ "jdbc:mariadb://db.example.com, jdbc:mariadb://db.example.com?allowLocalInfile=false",
			"jdbc:mariadb://db.example.com/sales?useSsl=true, jdbc:mariadb://db.example.com/sales?useSsl=true&allowLocalInfile=false",
			"jdbc:mysql://db.example.com/sales, jdbc:mysql://db.example.com/sales?allowLocalInfile=false",
			"jdbc:snowflake://db.example.com/?db=SALES, jdbc:snowflake://db.example.com/?db=SALES&enablePutGet=false",
			// what an admin wrote stays
			"jdbc:mariadb://db.example.com?ALLOWLOCALINFILE=true, jdbc:mariadb://db.example.com?ALLOWLOCALINFILE=true",
			"jdbc:snowflake://db.example.com/?enablePutGet=true, jdbc:snowflake://db.example.com/?enablePutGet=true",
			"jdbc:postgresql://db.example.com/sales, jdbc:postgresql://db.example.com/sales" })
	void sqlCannotUseLocalFilesUnlessTheUrlAllowsIt(String url, String opened) {
		assertEquals(opened, CallerJdbcUrl.withLocalFilesOff(url));
	}

	@Test
	void theDriverOfMariaDbFollowsTheUrl() throws Exception {
		Properties settings = new Properties();
		settings.setProperty("allowLocalInfile", "true");

		assertFalse(
				Configuration.parse(CallerJdbcUrl.withLocalFilesOff("jdbc:mariadb://db.example.com/sales"), settings)
						.allowLocalInfile());
	}

	@ParameterizedTest
	@CsvSource({ "allowLocalInfile, true", "enablePutGet, true", "LogPath, true", "Enable_Load_Extension, true",
			"temp_store_directory, true", "init, true", "user, false", "cachePrepStmts, false", "sslMode, false" })
	void aDriverSettingFollowsTheRulesForAUrl(String name, boolean refused) {
		assertEquals(refused, CallerJdbcUrl.isRefusedSetting(name));
	}

	@ParameterizedTest
	@CsvSource({ "jdbc:h2:/data/sales, /data/sales.mv.db", "jdbc:h2:file:nio:/data/sales;MODE=MySQL, /data/sales.mv.db",
			"jdbc:h2:/data/sales;INIT=SELECT 1, /data/sales.mv.db", "jdbc:h2:tcp://db.example.com/sales,",
			"jdbc:h2:mem:sales,", "jdbc:sqlite:/data/sales.db,", "jdbc:derby:/data/sales,",
			"jdbc:postgresql://db.example.com/sales,", "," })
	void onlyAnH2UrlOfAFileOpensAnH2File(String url, File file) {
		assertEquals(file, CallerJdbcUrl.getH2File(url));
	}

	@ParameterizedTest
	@CsvSource({ "jdbc:h2:/data/sales, true", "jdbc:h2:file:/data/sales;MODE=MySQL, true",
			"jdbc:derby:/data/sales, true", "jdbc:sqlite:/data/sales.db, false",
			"jdbc:h2:tcp://db.example.com/sales, false", "jdbc:postgresql://db.example.com/sales, false" })
	void onlyTheFilesOfH2AndDerbyCanHoldCode(String url, boolean canHoldCode) {
		assertEquals(canHoldCode, CallerJdbcUrl.opensFileThatCanHoldCode(url));
	}

	@ParameterizedTest
	@ValueSource(strings = { "enable_load_extension=true", "Enable_Load_Extension=true", "temp_store_directory=/data",
			"temp_store_directory=..\\data" })
	void aSqliteSettingThatLoadsALibraryOrNamesAFolderIsRefused(String setting) {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> CallerJdbcUrl.requireDatabaseServerOrFileIn("jdbc:sqlite:" + this.folder + "/sales.db?" + setting,
						this.folder.toString()));

		assertEquals("A SQLite setting in the connection URL is not allowed", refused.getMessage());
	}

	@Test
	void theFormOfASqliteDateCanHaveSlashes() {
		assertDoesNotThrow(() -> CallerJdbcUrl.requireDatabaseServerOrFileIn(
				"jdbc:sqlite:" + this.folder + "/sales.db?date_class=TEXT&date_string_format=yyyy/MM/dd",
				this.folder.toString()));
	}

	@ParameterizedTest
	@ValueSource(strings = { "createFrom=/data/sales", "logDevice=..\\logs" })
	void aDerbySettingThatNamesAFolderIsRefused(String setting) {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> CallerJdbcUrl.requireDatabaseServerOrFileIn("jdbc:derby:" + this.folder + "/sales;" + setting,
						this.folder.toString()));

		assertEquals("A Derby setting in the connection URL is not allowed", refused.getMessage());
	}

	@ParameterizedTest
	@ValueSource(strings = { "jdbc:sqlite::resource:http://example.com/sales.db", "jdbc:sqlite:file:/data/sales.db" })
	void aSqliteDatabaseIsNamedByItsPath(String url) {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> CallerJdbcUrl.requireDatabaseServer(url));

		assertEquals("The connection URL has to name a SQLite database by its path", refused.getMessage());
	}

	@ParameterizedTest
	@CsvSource({ "jdbc:h2:/data/sales, jdbc:h2:/user/data/sales",
			"jdbc:h2:file:nio:/data/sales;MODE=MySQL, jdbc:h2:file:nio:/user/data/sales;MODE=MySQL",
			"jdbc:sqlite:/data/sales.db?date_class=TEXT, jdbc:sqlite:/user/data/sales.db?date_class=TEXT",
			"jdbc:derby:/data/sales, jdbc:derby:/user/data/sales" })
	void onlyThePathOfTheFileIsReplaced(String url, String replaced) {
		assertEquals(replaced, CallerJdbcUrl.withFile(url, file -> "/user" + file));
	}

	@Test
	void theFileOnTheDiskIsTheOneThatIsReplaced() {
		CallerJdbcUrl.withFile("jdbc:h2:/data/sales;MODE=MySQL", file -> {
			assertEquals("/data/sales.mv.db", file);
			return file;
		});
	}

	@ParameterizedTest
	@NullSource
	@ValueSource(strings = { "jdbc:postgresql://db.example.com/sales", "jdbc:h2:mem:sales", "jdbc:sqlite::memory:" })
	void aUrlWithoutAFileIsGivenBackAsItIs(String url) {
		assertEquals(url, CallerJdbcUrl.withFile(url, file -> "/user" + file));
	}
}
