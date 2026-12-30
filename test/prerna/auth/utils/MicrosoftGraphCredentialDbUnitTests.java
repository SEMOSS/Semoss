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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Timestamp;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import prerna.util.JdbcTestDatabase;

/**
 * How the credentials for Microsoft Graph are stored: one row for each person,
 * inserted, updated and renewed.
 */
class MicrosoftGraphCredentialDbUnitTests {

	@Test
	void schemaAndUpdatesKeepCredentialsSeparateAndPreserveCreationTime() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			var columns = new SecurityOwlCreator(db.engine.getQueryUtil()).getDBSchema().stream()
					.filter(table -> "MS_GRAPH_CREDENTIAL".equals(table.getValue0())).findFirst().orElseThrow()
					.getValue1();
			db.execute("CREATE TABLE MS_GRAPH_CREDENTIAL ("
					+ String.join(", ",
							columns.stream().map(column -> column.getValue0() + " " + column.getValue1()).toList())
					+ ")");
			db.execute("CREATE UNIQUE INDEX IX_MSGC_USER_UNIQUE ON MS_GRAPH_CREDENTIAL(USER_ID)");
			Timestamp expiry = Timestamp.valueOf("2026-10-12 12:00:00");
			SecurityExternalConnectorsUtils.upsertMicrosoftGraphCredential("one", "one@example.test", " old ",
					" old-refresh ", expiry);
			SecurityExternalConnectorsUtils.upsertMicrosoftGraphCredential("two", null, "other", "other-refresh", null);
			Object created = db.value("SELECT CREATED_ON FROM MS_GRAPH_CREDENTIAL WHERE USER_ID = 'one'");
			Timestamp shorterExpiry = Timestamp.valueOf("2026-10-12 11:00:00");
			SecurityExternalConnectorsUtils.upsertMicrosoftGraphCredential("one", "updated@example.test", " new ",
					" new-refresh ", shorterExpiry);
			var saved = SecurityExternalConnectorsUtils.getMicrosoftGraphCredential("one");
			assertEquals("updated@example.test", saved.get("userEmail"));
			assertEquals(" new ", saved.get("accessToken"));
			assertEquals(" new-refresh ", saved.get("refreshToken"));
			assertEquals(shorterExpiry, saved.get("tokenExpiration"));
			assertEquals(created, db.value("SELECT CREATED_ON FROM MS_GRAPH_CREDENTIAL WHERE USER_ID = 'one'"));
			assertEquals(2, db.count("MS_GRAPH_CREDENTIAL"));
			// each credential is a Microsoft login's, its id and login type
			assertEquals(2L, db.value("SELECT COUNT(*) FROM MS_GRAPH_CREDENTIAL WHERE USER_TYPE = 'MICROSOFT'"));
			assertEquals("MICROSOFT", saved.get("userType"));
			assertNull(SecurityExternalConnectorsUtils.getMicrosoftGraphCredential("' OR 1=1 --"));
			assertEquals("other",
					SecurityExternalConnectorsUtils.getMicrosoftGraphCredential("two").get("accessToken"));
		}
	}

	@Test
	void aCredentialAnotherSaveInsertsFirstIsUpdatedAndKeepsItsCreationTime() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute("CREATE TABLE MS_GRAPH_CREDENTIAL (USER_ID VARCHAR, USER_TYPE VARCHAR, USER_EMAIL VARCHAR, "
					+ "ACCESS_TOKEN CLOB, REFRESH_TOKEN CLOB, TOKEN_EXPIRATION TIMESTAMP, CREATED_ON TIMESTAMP, UPDATED_ON TIMESTAMP)",
					"CREATE UNIQUE INDEX IX_MSGC_USER_UNIQUE ON MS_GRAPH_CREDENTIAL(USER_ID)");
			String url = db.connection.getMetaData().getURL();
			AtomicBoolean raced = new AtomicBoolean();
			// another save inserts the login's row
			// between this save's update and its insert
			doAnswer(invocation -> {
				if (raced.compareAndSet(false, true)) {
					try (Connection other = DriverManager.getConnection(url); var statement = other.createStatement()) {
						statement.execute(
								"INSERT INTO MS_GRAPH_CREDENTIAL (USER_ID, USER_TYPE, ACCESS_TOKEN, REFRESH_TOKEN, CREATED_ON) "
										+ "VALUES ('one', 'MICROSOFT', 'first', 'first-refresh', TIMESTAMP '2026-12-01 00:00:00')");
					}
				}
				return invocation.callRealMethod();
			}).when(db.connection).prepareStatement(startsWith("INSERT INTO MS_GRAPH_CREDENTIAL"));

			SecurityExternalConnectorsUtils.upsertMicrosoftGraphCredential("one", "one@example.test", "second",
					"second-refresh", null);
			assertTrue(raced.get());
			assertEquals(1, db.count("MS_GRAPH_CREDENTIAL"));
			var saved = SecurityExternalConnectorsUtils.getMicrosoftGraphCredential("one");
			assertEquals("second", saved.get("accessToken"));
			assertEquals("second-refresh", saved.get("refreshToken"));
			assertEquals("one@example.test", saved.get("userEmail"));
			assertEquals(1L, db.value(
					"SELECT COUNT(*) FROM MS_GRAPH_CREDENTIAL WHERE CREATED_ON = TIMESTAMP '2026-12-01 00:00:00'"));
		}
	}

	@Test
	void renewalUpdatesOnlyAStoredCredentialAndNeverAddsOne() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(
					"CREATE TABLE MS_GRAPH_CREDENTIAL (USER_ID VARCHAR PRIMARY KEY, USER_TYPE VARCHAR, USER_EMAIL VARCHAR, "
							+ "ACCESS_TOKEN CLOB, REFRESH_TOKEN CLOB, TOKEN_EXPIRATION TIMESTAMP, CREATED_ON TIMESTAMP, UPDATED_ON TIMESTAMP)");
			assertFalse(SecurityExternalConnectorsUtils.updateMicrosoftGraphCredential("one", null, "access", "refresh",
					null));
			assertEquals(0, db.count("MS_GRAPH_CREDENTIAL"));

			SecurityExternalConnectorsUtils.upsertMicrosoftGraphCredential("one", "before@example.test", "old",
					"old-refresh", null);
			Object created = db.value("SELECT CREATED_ON FROM MS_GRAPH_CREDENTIAL WHERE USER_ID = 'one'");
			Timestamp expiry = Timestamp.valueOf("2026-10-12 12:00:00");
			assertTrue(SecurityExternalConnectorsUtils.updateMicrosoftGraphCredential("one", "after@example.test",
					"new", "new-refresh", expiry));
			var saved = SecurityExternalConnectorsUtils.getMicrosoftGraphCredential("one");
			assertEquals("after@example.test", saved.get("userEmail"));
			assertEquals("new", saved.get("accessToken"));
			assertEquals("new-refresh", saved.get("refreshToken"));
			assertEquals(expiry, saved.get("tokenExpiration"));
			assertEquals(created, db.value("SELECT CREATED_ON FROM MS_GRAPH_CREDENTIAL WHERE USER_ID = 'one'"));
			assertEquals(1, db.count("MS_GRAPH_CREDENTIAL"));
		}
	}

	@Test
	void credentialsSavedWithNoLoginTypeAreMicrosoftLogins() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(
					"CREATE TABLE MS_GRAPH_CREDENTIAL (USER_ID VARCHAR PRIMARY KEY, USER_TYPE VARCHAR, USER_EMAIL VARCHAR, "
							+ "ACCESS_TOKEN CLOB, REFRESH_TOKEN CLOB, TOKEN_EXPIRATION TIMESTAMP, CREATED_ON TIMESTAMP, UPDATED_ON TIMESTAMP)",
					"INSERT INTO MS_GRAPH_CREDENTIAL (USER_ID, ACCESS_TOKEN, REFRESH_TOKEN) VALUES ('one', 'access', 'refresh')");
			SecurityExternalConnectorsUtils.fillMicrosoftGraphCredentialLoginTypes();
			assertEquals("MICROSOFT", db.value("SELECT USER_TYPE FROM MS_GRAPH_CREDENTIAL WHERE USER_ID = 'one'"));
			// the row is the Microsoft login's now
			assertEquals("access",
					SecurityExternalConnectorsUtils.getMicrosoftGraphCredential("one").get("accessToken"));
			assertTrue(SecurityExternalConnectorsUtils.deleteMicrosoftGraphCredential("one"));
			assertEquals(0, db.count("MS_GRAPH_CREDENTIAL"));
		}
	}

	@Test
	void blanksAreRejectedBeforeAccessingDatabase() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			for (String blank : List.of("", " ")) {
				assertThrows(IllegalArgumentException.class, () -> SecurityExternalConnectorsUtils
						.upsertMicrosoftGraphCredential(blank, null, "access", "refresh", null));
				assertThrows(IllegalArgumentException.class, () -> SecurityExternalConnectorsUtils
						.upsertMicrosoftGraphCredential("one", null, blank, "refresh", null));
				assertThrows(IllegalArgumentException.class, () -> SecurityExternalConnectorsUtils
						.upsertMicrosoftGraphCredential("one", null, "access", blank, null));
				assertThrows(IllegalArgumentException.class, () -> SecurityExternalConnectorsUtils
						.updateMicrosoftGraphCredential(blank, null, "access", "refresh", null));
				assertThrows(IllegalArgumentException.class, () -> SecurityExternalConnectorsUtils
						.updateMicrosoftGraphCredential("one", null, blank, "refresh", null));
				assertThrows(IllegalArgumentException.class, () -> SecurityExternalConnectorsUtils
						.updateMicrosoftGraphCredential("one", null, "access", blank, null));
			}
			assertNull(SecurityExternalConnectorsUtils.getMicrosoftGraphCredential(null));
			verify(db.engine, never()).getConnection();
		}
	}

	@Test
	void failedUpdateRollsBackAndDoesNotExposeDatabasePayload() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(
					"CREATE TABLE MS_GRAPH_CREDENTIAL (USER_ID VARCHAR PRIMARY KEY, USER_TYPE VARCHAR, USER_EMAIL VARCHAR(8), "
							+ "ACCESS_TOKEN CLOB, REFRESH_TOKEN CLOB, TOKEN_EXPIRATION TIMESTAMP, CREATED_ON TIMESTAMP, UPDATED_ON TIMESTAMP)");
			SecurityExternalConnectorsUtils.upsertMicrosoftGraphCredential("one", "before", "access", "refresh", null);
			String testSecret = "test-only-payload-never-exposed";
			IllegalStateException failure = assertThrows(IllegalStateException.class,
					() -> SecurityExternalConnectorsUtils.upsertMicrosoftGraphCredential("one", testSecret, testSecret,
							testSecret, null));
			assertFalse(failure.toString().contains(testSecret));
			assertNull(failure.getCause());
			assertEquals("access",
					SecurityExternalConnectorsUtils.getMicrosoftGraphCredential("one").get("accessToken"));
			verify(db.connection).rollback();
		}
	}
}
