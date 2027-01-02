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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;

class CallerDatabaseUnitTests {

	@TempDir
	Path server;

	private final User user = mock(User.class);
	private Path folder;
	private MockedStatic<SecurityAdminUtils> admins;

	@BeforeEach
	void aUserWhoIsNotAnAdmin() throws Exception {
		this.folder = Files.createDirectories(this.server.resolve("insight"));
		this.admins = mockStatic(SecurityAdminUtils.class);
	}

	@AfterEach
	void closeMocks() {
		this.admins.close();
	}

	@Test
	void aServerOrASqliteFileIsOpenedAsItIs() {
		for (String url : List.of("jdbc:postgresql://db.example.com/sales", "jdbc:h2:tcp://db.example.com/sales",
				"jdbc:sqlite:" + this.folder + "/sales.db")) {
			try (CallerDatabase database = open(url)) {
				assertEquals(url, database.url());
			}
		}
	}

	@Test
	void anH2FileIsOpenedFromACopyThatIsDeletedAfterwards() throws Exception {
		String url = h2File("CREATE TABLE SALES(ID INT)") + ";CACHE_SIZE=1000";
		Path copy;
		try (CallerDatabase database = open(url)) {
			assertNotEquals(url, database.url());
			assertTrue(database.url().endsWith(";CACHE_SIZE=1000"));
			copy = Path.of(database.url().replace("jdbc:h2:", "").replace(";CACHE_SIZE=1000", ".mv.db"));
			assertTrue(Files.exists(copy));
			assertFalse(copy.startsWith(this.folder));
			execute(database.url(), "DROP TABLE SALES");
		}

		assertFalse(Files.exists(copy.getParent()));
		try (Connection connection = DriverManager.getConnection(url, "sa", "");
				ResultSet tables = connection.getMetaData().getTables(null, "PUBLIC", "SALES", null)) {
			assertTrue(tables.next());
		}
	}

	@Test
	void anH2FileWithCodeIsOnlyForAnAdmin() throws Exception {
		String url = h2File("CREATE ALIAS TWICE AS 'int twice(int i) { return 2 * i; }'");
		assertThrows(IllegalArgumentException.class, () -> open(url));

		this.admins.when(() -> SecurityAdminUtils.userIsAdmin(this.user)).thenReturn(true);
		try (CallerDatabase database = open(url)) {
			assertEquals(url, database.url());
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "jdbc:derby:%s/sales", "jdbc:h2:%s/missing", "jdbc:h2:%s/../sales" })
	void aDerbyDatabaseAMissingFileAndAFileOutsideTheFolderAreRefused(String url) {
		assertThrows(IllegalArgumentException.class, () -> open(url.formatted(this.folder)));
	}

	private CallerDatabase open(String url) {
		return new CallerDatabase(this.user, this.folder.toString(), url);
	}

	/** Makes an H2 file in the folder of the insight and gives its URL. */
	private String h2File(String sql) throws Exception {
		String url = "jdbc:h2:" + this.folder.resolve("sales");
		execute(url, sql);
		return url;
	}

	private static void execute(String url, String sql) throws Exception {
		try (Connection connection = DriverManager.getConnection(url, "sa", "");
				Statement statement = connection.createStatement()) {
			statement.execute(sql);
		}
	}
}
