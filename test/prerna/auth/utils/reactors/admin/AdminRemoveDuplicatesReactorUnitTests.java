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
package prerna.auth.utils.reactors.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.engine.api.IRDBMSEngine;
import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * An admin removes the repeated rows of a database table.
 */
class AdminRemoveDuplicatesReactorUnitTests {

	private AdminRemoveDuplicatesReactor reactor;
	private Insight insight;
	private User user;
	private NounStore ns;

	@BeforeEach
	void setup() {
		reactor = new AdminRemoveDuplicatesReactor();
		insight = mock(Insight.class);
		user = mock(User.class);
		ns = mock(NounStore.class);
		reactor.setInsight(insight);
		reactor.setNounStore(ns);
		when(insight.getUser()).thenReturn(user);
	}

	@Test
	void theReactorTakesADatabaseATableAndWhetherToDropTheOldOne() {
		assertEquals(3, reactor.keysToGet.length);
		assertEquals(ReactorKeysEnum.DATABASE.getKey(), reactor.keysToGet[0]);
		assertEquals(ReactorKeysEnum.TABLE.getKey(), reactor.keysToGet[1]);
		assertEquals("drop", reactor.keysToGet[2]);
	}

	@Test
	void aPersonWhoIsNotAnAdminIsRefused() {
		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class)) {
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(null);

			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, reactor::execute);
			assertEquals("User must be an admin to perform this function", e.getMessage());
		}
	}

	@Test
	void theOldTableIsNotDroppedWhenDropIsFalse() throws Exception {
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.TABLE.getKey(), "MY_TABLE");
		reactor.keyValue.put("drop", "false");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);

			IRDBMSEngine db = mock(IRDBMSEngine.class);
			AbstractSqlQueryUtil queryUtil = mock(AbstractSqlQueryUtil.class);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(db);

			util.when(() -> Utility.getRandomString(6)).thenReturn("ABC123");
			when(db.getQueryUtil()).thenReturn(queryUtil);
			when(queryUtil.alterTableName(anyString(), anyString())).thenReturn("ALTER TABLE X RENAME TO Y");
			when(queryUtil.dropTable(anyString())).thenReturn("DROP TABLE X");

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			assertEquals(PixelDataType.CONST_STRING, result.getNounType());
			assertTrue(((String) result.getValue()).contains("Time to complete the operation"));
			// 3 insertData calls: create temp, rename original, rename temp
			verify(db, times(3)).insertData(anyString());
		}
	}

	@Test
	void theOldTableIsDroppedWhenDropIsTrue() throws Exception {
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.TABLE.getKey(), "MY_TABLE");
		reactor.keyValue.put("drop", "true");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);

			IRDBMSEngine db = mock(IRDBMSEngine.class);
			AbstractSqlQueryUtil queryUtil = mock(AbstractSqlQueryUtil.class);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(db);

			util.when(() -> Utility.getRandomString(6)).thenReturn("ABC123");
			when(db.getQueryUtil()).thenReturn(queryUtil);
			when(queryUtil.alterTableName(anyString(), anyString())).thenReturn("ALTER TABLE X RENAME TO Y");
			when(queryUtil.dropTable(anyString())).thenReturn("DROP TABLE X");

			reactor.execute();

			// 4 insertData calls: create temp, rename original, rename temp, drop old
			verify(db, times(4)).insertData(anyString());
		}
	}

	@Test
	void aFailedDatabaseStatementIsReportedAsAnError() throws Exception {
		reactor.keyValue.put(ReactorKeysEnum.DATABASE.getKey(), "db123");
		reactor.keyValue.put(ReactorKeysEnum.TABLE.getKey(), "MY_TABLE");
		reactor.keyValue.put("drop", "false");

		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);

			IRDBMSEngine db = mock(IRDBMSEngine.class);
			AbstractSqlQueryUtil queryUtil = mock(AbstractSqlQueryUtil.class);
			util.when(() -> Utility.getDatabase("db123")).thenReturn(db);

			util.when(() -> Utility.getRandomString(6)).thenReturn("ABC123");
			when(db.getQueryUtil()).thenReturn(queryUtil);
			when(queryUtil.alterTableName(anyString(), anyString())).thenReturn("ALTER TABLE X RENAME TO Y");
			Mockito.doThrow(new RuntimeException("SQL error")).when(db).insertData(anyString());

			assertThrows(IllegalArgumentException.class, reactor::execute);
		}
	}
}
