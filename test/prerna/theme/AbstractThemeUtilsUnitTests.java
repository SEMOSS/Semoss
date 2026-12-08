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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;

import org.javatuples.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.engine.api.IRDBMSEngine;
import prerna.util.JdbcTestDatabase;

class AbstractThemeUtilsUnitTests {

	@ParameterizedTest
	@ValueSource(booleans = { true, false })
	void initializerCreatesTheTablesTheOwlCreatorDeclares(boolean allowsIfExists) throws Exception {
		try (var db = new JdbcTestDatabase()) {
			var util = spy(db.engine.getQueryUtil());
			doReturn(allowsIfExists).when(util).allowsIfExistsTableSyntax();
			when(db.engine.getQueryUtil()).thenReturn(util);
			db.manual();
			initialize(db.engine);
			assertDeclaredColumns(db);
			assertEquals(0, db.count("ADMIN_THEME"));
			assertEquals(0, db.count("BLOCKS_TABLE"));
			// the tables and columns are made in one write
			verify(db.connection, times(1)).commit();

			// a second start finds every table and column it declares
			initialize(db.engine);
			assertDeclaredColumns(db);
		}
	}

	@Test
	void initializerAddsTheColumnsAnExistingTableLacks() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute("CREATE TABLE ADMIN_THEME (ID VARCHAR(255), THEME_NAME VARCHAR(255))",
					"INSERT INTO ADMIN_THEME (ID, THEME_NAME) VALUES ('dark', 'Dark')",
					"CREATE TABLE BLOCKS_TABLE (ID VARCHAR(255), NAME VARCHAR(255), SECTION VARCHAR(255))");
			initialize(db.engine);
			assertDeclaredColumns(db);
			assertEquals(1, db.count("ADMIN_THEME"));
			assertEquals("Dark", db.value("SELECT THEME_NAME FROM ADMIN_THEME WHERE ID = 'dark'"));
		}
	}

	@Test
	void aColumnThatCannotBeAddedRollsBackAndStopsTheInitializer() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute("CREATE TABLE ADMIN_THEME (ID VARCHAR(255))");
			var util = spy(db.engine.getQueryUtil());
			doReturn("ALTER TABLE NO_SUCH_TABLE ADD COLUMN THEME_NAME VARCHAR(255)").when(util)
					.alterTableAddColumn(anyString(), anyString(), anyString());
			when(db.engine.getQueryUtil()).thenReturn(util);
			db.manual();
			var failure = assertThrows(InvocationTargetException.class, () -> initialize(db.engine));
			assertTrue(failure.getCause() instanceof SQLException);
			verify(db.connection, times(1)).rollback();
			verify(db.connection, never()).commit();
		}
	}

	/**
	 * Runs the initializer with the schema {@link ThemeOwlCreator} declares.
	 *
	 * @param themeDb the test database
	 * @throws Exception the initializer's failure, wrapped by the reflective call
	 */
	private static void initialize(IRDBMSEngine themeDb) throws Exception {
		Method initialize = AbstractThemeUtils.class.getDeclaredMethod("initialize", IRDBMSEngine.class, List.class);
		initialize.setAccessible(true);
		initialize.invoke(null, themeDb, new ThemeOwlCreator(themeDb.getQueryUtil()).getDBSchema());
	}

	/**
	 * Asserts that each table {@link ThemeOwlCreator} declares has every column it
	 * declares.
	 *
	 * @param db the test database
	 */
	private static void assertDeclaredColumns(JdbcTestDatabase db) {
		var util = db.engine.getQueryUtil();
		for (Pair<String, List<Pair<String, String>>> table : new ThemeOwlCreator(util).getDBSchema()) {
			List<String> columns = util.getTableColumns(db.connection, table.getValue0(), null, null).stream()
					.map(column -> column.toUpperCase(Locale.ROOT)).toList();
			for (Pair<String, String> column : table.getValue1()) {
				assertTrue(columns.contains(column.getValue0()), table.getValue0() + " lacks " + column.getValue0());
			}
		}
	}
}
