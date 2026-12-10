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
package prerna.auth.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.auth.AuthProvider;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

/**
 * How rows that store a user id with no login type get one: the type of the
 * id's oldest login, and none for an id with no login. A background fill can
 * also mark each row it types.
 */
class RowsWithNoLoginTypeMigrationUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final String TABLE = "LOGIN_TYPE_FILL_TEST";
	private static final String NATIVE = AuthProvider.NATIVE.getLabel();
	private static final String MICROSOFT = AuthProvider.MICROSOFT.getLabel();
	private static final String GOOGLE = AuthProvider.GOOGLE.getLabel();

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();

	@BeforeEach
	void setup() throws Exception {
		this.securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(this.securityDb.getOwlFilePath().contains("junit"));
		QueryExecutionUtility.executeUpdate(this.securityDb,
				"CREATE TABLE " + TABLE
						+ " (ROW_ID VARCHAR(50), USER_ID VARCHAR(255), USER_TYPE VARCHAR(255), MARKED BOOLEAN)",
				QueryExecutionUtility.NO_PARAMETERS);
		// one login; two logins, Microsoft's first; the first admin; and no account
		addAccount("solo", NATIVE, "2020-01-01 00:00:00");
		addAccount("twin", NATIVE, "2022-01-01 00:00:00");
		addAccount("twin", MICROSOFT, "2021-01-01 00:00:00");
		assertTrue(SecurityUpdateUtils.registerInitialAdmin("firstadmin"));
	}

	@AfterEach
	void cleanup() throws Exception {
		QueryExecutionUtility.executeUpdate(this.securityDb, "DROP TABLE " + TABLE,
				QueryExecutionUtility.NO_PARAMETERS);
		this.tables = UnitTestSecurityAuthUtils.clearSecurityDB(this.securityDb, this.tables);
	}

	@Test
	void oldestLoginTypes_givesTheTypeOfEachIdsOldestLogin() {
		Map<String, String> types = RowsWithNoLoginTypeMigration
				.oldestLoginTypes(List.of("solo", "twin", "firstadmin", "ghost"));

		assertEquals(Map.of("solo", NATIVE, "twin", MICROSOFT), types);
	}

	@Test
	void fillBeforeServing_typesEachRowOfAnIdWithALogin() throws Exception {
		insertRows("solo", 1);
		insertRows("twin", 1);
		insertRows("firstadmin", 1);
		insertRows("ghost", 1);
		insertTypedRow("kept", "twin", GOOGLE);

		RowsWithNoLoginTypeMigration.Result result = RowsWithNoLoginTypeMigration.fillBeforeServing(this.securityDb,
				TABLE, "USER_ID", "USER_TYPE");

		assertEquals(new RowsWithNoLoginTypeMigration.Result(2, 2), result);
		assertEquals(List.of("firstadmin=null", "ghost=null", "solo=" + NATIVE, "twin=" + GOOGLE, "twin=" + MICROSOFT),
				rows());
	}

	@Test
	void fillWhileServing_typesAUsersRowsAPartAtATime() throws Exception {
		// more rows than one commit takes, twice over
		insertRows("solo", 1_201);
		insertRows("twin", 3);
		insertRows("ghost", 2);

		int filled = RowsWithNoLoginTypeMigration.fillWhileServing(this.securityDb, TABLE, "USER_ID", "USER_TYPE",
				"ROW_ID", null);

		assertEquals(1_204, filled);
		assertEquals(0, untypedRowsOf("solo"));
		assertEquals(0, untypedRowsOf("twin"));
		assertEquals(2, untypedRowsOf("ghost"));
	}

	@Test
	void fillWhileServing_typesAUsersRowsAtOnceWithNoKeyColumn() throws Exception {
		insertRows("solo", 3);
		insertRows("firstadmin", 1);

		int filled = RowsWithNoLoginTypeMigration.fillWhileServing(this.securityDb, TABLE, "USER_ID", "USER_TYPE", null,
				null);

		assertEquals(3, filled);
		assertEquals(0, untypedRowsOf("solo"));
		assertEquals(1, untypedRowsOf("firstadmin"));
		// a second run finds nothing more to type
		assertEquals(0, RowsWithNoLoginTypeMigration.fillWhileServing(this.securityDb, TABLE, "USER_ID", "USER_TYPE",
				null, null));
	}

	@Test
	void fillWhileServing_marksOnlyTheRowsItTypes() throws Exception {
		insertRows("solo", 2);
		insertRows("ghost", 1);
		insertTypedRow("kept", "twin", GOOGLE);

		int filled = RowsWithNoLoginTypeMigration.fillWhileServing(this.securityDb, TABLE, "USER_ID", "USER_TYPE",
				"ROW_ID", "MARKED");

		assertEquals(2, filled);
		// the row already typed and the row of an id with no login stay unmarked
		assertEquals(List.of("solo-0", "solo-1"), markedRows());
	}

	private void addAccount(String id, String type, String created) throws Exception {
		assertTrue(SecurityUpdateUtils.registerUser(null, id, id, id + "@test.com", "Test123!", type, null, null, null,
				false, false, false, null));
		QueryExecutionUtility.executeUpdate(this.securityDb, "UPDATE SMSS_USER SET DATECREATED=? WHERE ID=? AND TYPE=?",
				ps -> {
					ps.setTimestamp(1, Timestamp.valueOf(created));
					ps.setString(2, id);
					ps.setString(3, type);
				});
	}

	private void insertRows(String userId, int count) throws Exception {
		List<Integer> rows = new ArrayList<>();
		for (int row = 0; row < count; row++) {
			rows.add(row);
		}
		QueryExecutionUtility.executeBatch(this.securityDb, "INSERT INTO " + TABLE + " (ROW_ID, USER_ID) VALUES (?, ?)",
				rows, (ps, row) -> {
					ps.setString(1, userId + "-" + row);
					ps.setString(2, userId);
				});
	}

	private void insertTypedRow(String rowId, String userId, String type) throws Exception {
		QueryExecutionUtility.executeUpdate(this.securityDb,
				"INSERT INTO " + TABLE + " (ROW_ID, USER_ID, USER_TYPE) VALUES (?, ?, ?)", ps -> {
					ps.setString(1, rowId);
					ps.setString(2, userId);
					ps.setString(3, type);
				});
	}

	/** Each row as user id and login type, in order */
	private List<String> rows() throws Exception {
		return QueryExecutionUtility.queryList(this.securityDb,
				"SELECT USER_ID, USER_TYPE FROM " + TABLE + " ORDER BY USER_ID, USER_TYPE",
				QueryExecutionUtility.NO_PARAMETERS, rs -> rs.getString(1) + "=" + rs.getString(2));
	}

	/** The rows marked by a fill, in order */
	private List<String> markedRows() throws Exception {
		return QueryExecutionUtility.queryList(this.securityDb,
				"SELECT ROW_ID FROM " + TABLE + " WHERE MARKED = TRUE ORDER BY ROW_ID",
				QueryExecutionUtility.NO_PARAMETERS, rs -> rs.getString(1));
	}

	private int untypedRowsOf(String userId) throws Exception {
		Integer count = QueryExecutionUtility.queryOne(this.securityDb,
				"SELECT COUNT(*) FROM " + TABLE + " WHERE USER_ID = ? AND USER_TYPE IS NULL",
				ps -> ps.setString(1, userId), rs -> rs.getInt(1));
		return count;
	}
}
