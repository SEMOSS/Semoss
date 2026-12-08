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
package prerna.usertracking;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.sql.SQLException;

import org.javatuples.Pair;
import org.junit.jupiter.api.Test;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.security.SessionIds;
import prerna.util.JdbcTestDatabase;
import prerna.util.Utility;

class UserTrackingUtilsUnitTests {

	@Test
	void emailTrackingPreservesNullEmptyAndExactLargeText() throws Exception {
		try (var db = new JdbcTestDatabase(); var utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			utility.when(Utility::isUserTrackingEnabled).thenReturn(true);
			db.execute(
					"CREATE TABLE EMAIL_TRACKING (ID VARCHAR, SENT_TIME TIMESTAMP, SUCCESSFUL BOOLEAN, E_FROM VARCHAR, E_TO CLOB, E_CC CLOB, E_BCC CLOB, E_SUBJECT VARCHAR, BODY CLOB, ATTACHMENTS CLOB, IS_HTML BOOLEAN)");
			String body = "  exact body  ".repeat(9000);
			UserTrackingUtils.trackEmail(new String[] { "a", "b" }, null, new String[0], "sender", " ", body, true,
					null, true);
			assertEquals("a, b", db.value("SELECT E_TO FROM EMAIL_TRACKING"));
			assertNull(db.value("SELECT E_CC FROM EMAIL_TRACKING"));
			assertEquals("", db.value("SELECT E_BCC FROM EMAIL_TRACKING"));
			assertEquals(body, db.value("SELECT BODY FROM EMAIL_TRACKING"));
			verify(db.engine, times(1)).getConnection();
		}
	}

	@Test
	void disabledTrackingDoesNotAcquireAndFailuresStillRollback() throws Exception {
		try (var db = new JdbcTestDatabase(); var utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			utility.when(Utility::isUserTrackingEnabled).thenReturn(false);
			UserTrackingUtils.deleteProject("project");
			verify(db.engine, never()).getConnection();
			utility.when(Utility::isUserTrackingEnabled).thenReturn(true);
			db.manual();
			assertDoesNotThrow(() -> UserTrackingUtils.deleteInsight("project", "insight"));
			verify(db.connection).rollback();
			verify(db.connection, never()).commit();
		}
	}

	@Test
	void queryTrackingWithoutUserStoresExactSqlWithoutBorrowingExtraConnections() throws Exception {
		try (var db = new JdbcTestDatabase(); var utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			utility.when(Utility::isUserTrackingEnabled).thenReturn(true);
			db.execute(
					"CREATE TABLE QUERY_TRACKING (ID VARCHAR, USERID VARCHAR, USERTYPE VARCHAR, DATABASEID VARCHAR, QUERY_EXECUTED CLOB, START_TIME TIMESTAMP, END_TIME TIMESTAMP, TOTAL_EXECUTION_TIME BIGINT, FAILED_EXECUTION BOOLEAN)");
			String query = "  SELECT 1  ";
			UserTrackingUtils.trackQueryExecution(null, "db", query, java.sql.Timestamp.valueOf("2026-01-01 00:00:00"),
					null, null, true);
			assertEquals(query, db.value("SELECT QUERY_EXECUTED FROM QUERY_TRACKING"));
			assertNull(db.value("SELECT USERID FROM QUERY_TRACKING"));
			assertNull(db.value("SELECT END_TIME FROM QUERY_TRACKING"));
			assertEquals(true, db.value("SELECT FAILED_EXECUTION FROM QUERY_TRACKING"));
			verify(db.engine).getConnection();
		}
	}

	@Test
	void trackingWritesAndDeletesKeepProjectAndInsightFilters() throws Exception {
		try (var db = new JdbcTestDatabase(); var utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			utility.when(Utility::isUserTrackingEnabled).thenReturn(true);
			db.execute("CREATE TABLE ENGINE_USES (ENGINEID VARCHAR, INSIGHTID VARCHAR, PROJECTID VARCHAR)",
					"INSERT INTO ENGINE_USES VALUES ('engine','i1','p1'),('engine','i2','p1'),('engine','i3','p2')",
					"CREATE TABLE ENGINE_VIEWS (ENGINEID VARCHAR)",
					"CREATE TABLE USER_CATALOG_VOTES (ENGINEID VARCHAR)",
					"CREATE TABLE INSIGHT_OPENS (INSIGHTID VARCHAR, USERID VARCHAR, TYPE VARCHAR, OPENED_ON TIMESTAMP, ORIGIN VARCHAR)");
			UserTrackingUtils.trackInsightOpen("i1", Pair.with("u", "NATIVE"), "origin");
			assertEquals(1, db.count("INSIGHT_OPENS"));
			// the open keeps who opened it, their id and login type
			assertEquals("NATIVE", db.value("SELECT TYPE FROM INSIGHT_OPENS WHERE USERID = 'u'"));
			UserTrackingUtils.deleteInsight("p1", "i1");
			assertEquals(2, db.count("ENGINE_USES"));
			UserTrackingUtils.deleteProject("p1");
			assertEquals(1, db.count("ENGINE_USES"));
			UserTrackingUtils.deleteEngine("engine");
			assertEquals(0, db.count("ENGINE_USES"));
		}
	}

	@Test
	void engineDeletionClearsEveryTrackingTableTogether() throws Exception {
		try (var db = new JdbcTestDatabase(); var utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			utility.when(Utility::isUserTrackingEnabled).thenReturn(true);
			db.execute("CREATE TABLE ENGINE_USES (ENGINEID VARCHAR)", "CREATE TABLE ENGINE_VIEWS (ENGINEID VARCHAR)",
					"CREATE TABLE USER_CATALOG_VOTES (ENGINEID VARCHAR PRIMARY KEY)",
					"CREATE TABLE VOTE_GUARD (ENGINEID VARCHAR REFERENCES USER_CATALOG_VOTES(ENGINEID))",
					"INSERT INTO ENGINE_USES VALUES ('engine')", "INSERT INTO ENGINE_VIEWS VALUES ('engine')",
					"INSERT INTO USER_CATALOG_VOTES VALUES ('engine')", "INSERT INTO VOTE_GUARD VALUES ('engine')");
			db.manual();
			assertDoesNotThrow(() -> UserTrackingUtils.deleteEngine("engine"));
			assertEquals(1, db.count("ENGINE_USES"));
			assertEquals(1, db.count("ENGINE_VIEWS"));
			assertEquals(1, db.count("USER_CATALOG_VOTES"));
			verify(db.connection).rollback();
			verify(db.connection, never()).commit();
			db.execute("DELETE FROM VOTE_GUARD");
			UserTrackingUtils.deleteEngine("engine");
			assertEquals(0, db.count("ENGINE_USES"));
			assertEquals(0, db.count("ENGINE_VIEWS"));
			assertEquals(0, db.count("USER_CATALOG_VOTES"));
			verify(db.connection, times(1)).commit();
			verify(db.engine, times(2)).getConnection();
		}
	}

	@Test
	void aSessionIsTrackedByItsHashAndItsLogoutFindsTheSameRow() {
		String sessionId = "3F2A9C1B7E6D5A4F8B0C1D2E3F4A5B6C";
		IUserTracking tracker = mock(IUserTracking.class);
		User user = mock(User.class);
		try (var utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				var factory = mockStatic(UserTrackingFactory.class)) {
			utility.when(Utility::isUserTrackingEnabled).thenReturn(true);
			utility.when(() -> Utility.getDIHelperProperty(SessionIds.SALT_PROPERTY)).thenReturn("pepper");
			factory.when(UserTrackingFactory::getUserTrackingConnector).thenReturn(tracker);
			String sessionHash = SessionIds.hash(sessionId);

			UserTrackingUtils.registerLogin(sessionId, "10.0.0.1", user, AuthProvider.NATIVE);
			UserTrackingUtils.registerLogout(sessionId);

			verify(tracker).registerLogin(sessionHash, "10.0.0.1", user, AuthProvider.NATIVE);
			verify(tracker).registerLogout(sessionHash);
			verify(tracker, never()).registerLogin(eq(sessionId), any(), any(), any());
		}
	}

	@Test
	void aUniqueKeyThatFailsHoldsBackNoPlainIndexAndTheNextStartCreatesIt() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute("CREATE TABLE ENGINE_VIEWS (ENGINEID VARCHAR, DATE DATE, VIEWS INT)",
					"CREATE TABLE INSIGHT_OPENS (USERID VARCHAR, TYPE VARCHAR)",
					"CREATE TABLE " + UserAuditTrailUtils.TABLE
							+ " (AUDIT_SEQUENCE BIGINT, EVENT_TIME TIMESTAMP, EVENT_ID VARCHAR, EVENT_TYPE VARCHAR, ACTOR_USER_ID VARCHAR, SUBJECT_USER_ID VARCHAR, TARGET_ID VARCHAR, PROJECT_ID VARCHAR, ENGINE_ID VARCHAR)",
					"INSERT INTO ENGINE_VIEWS VALUES ('engine', DATE '2026-12-01', 2), ('engine', DATE '2026-12-01', 3), (NULL, DATE '2026-12-01', 1)",
					"CREATE TABLE USER_CATALOG_VOTES (USERID VARCHAR, TYPE VARCHAR, ENGINEID VARCHAR, VOTE INT, LAST_MODIFIED TIMESTAMP)",
					"INSERT INTO USER_CATALOG_VOTES VALUES ('u', 'NATIVE', 'engine', 1, TIMESTAMP '2026-12-01 00:00:00'), ('u', 'NATIVE', 'engine', -1, TIMESTAMP '2026-12-02 00:00:00')");
			UserTrackingOwlCreator owlCreator = new UserTrackingOwlCreator(db.engine.getQueryUtil());
			// the database refuses the unique keys
			doThrow(new SQLException("refused")).when(db.connection)
					.prepareStatement(startsWith("CREATE UNIQUE INDEX"));

			assertDoesNotThrow(() -> UserTrackingUtils.syncIndexes(db.engine, owlCreator));
			// the plain indexes come first and the rows are cleared before the key
			assertEquals(9, indexCount(db,
					"INDEX_NAME = 'INSIGHT_OPENS_USER_INDEX' OR INDEX_NAME LIKE 'USER_AUDIT_EVENTS_%_INDEX'"));
			assertEquals(0, indexCount(db,
					"INDEX_NAME IN ('ENGINE_VIEWS_ENGINE_DATE_UNIQUE', 'USER_CATALOG_VOTES_USER_ENGINE_UNIQUE')"));
			assertEquals(1, db.count("ENGINE_VIEWS"));
			assertEquals(5, db.value("SELECT VIEWS FROM ENGINE_VIEWS"));
			assertEquals(1, db.count("USER_CATALOG_VOTES"));
			assertEquals(-1, db.value("SELECT VOTE FROM USER_CATALOG_VOTES"));

			// the next start creates the keys
			doCallRealMethod().when(db.connection).prepareStatement(startsWith("CREATE UNIQUE INDEX"));
			UserTrackingUtils.syncIndexes(db.engine, owlCreator);
			assertEquals(2, indexCount(db,
					"INDEX_NAME IN ('ENGINE_VIEWS_ENGINE_DATE_UNIQUE', 'USER_CATALOG_VOTES_USER_ENGINE_UNIQUE')"));
		}
	}

	private static int indexCount(JdbcTestDatabase db, String condition) throws Exception {
		return ((Number) db.value("SELECT COUNT(*) FROM INFORMATION_SCHEMA.INDEXES WHERE " + condition)).intValue();
	}
}
