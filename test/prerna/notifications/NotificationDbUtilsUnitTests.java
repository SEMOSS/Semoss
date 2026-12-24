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
package prerna.notifications;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.util.concurrent.atomic.AtomicBoolean;

import org.javatuples.Pair;
import org.junit.jupiter.api.Test;

import prerna.util.JdbcTestDatabase;

class NotificationDbUtilsUnitTests {

	private void schema(JdbcTestDatabase db) throws Exception {
		db.execute(
				"CREATE TABLE NOTIFICATION_EVENT (NOTIFICATION_ID VARCHAR PRIMARY KEY, TYPE VARCHAR, SCOPE_TYPE VARCHAR, SCOPE_ID VARCHAR, AUDIENCE_TYPE VARCHAR, AUDIENCE_ID VARCHAR, AUDIENCE_USER_TYPE VARCHAR, TITLE VARCHAR, MESSAGE CLOB, PRIORITY VARCHAR, DISPLAY_SURFACE VARCHAR, SOURCE_TYPE VARCHAR, SOURCE_ID VARCHAR, TARGET_TYPE VARCHAR, TARGET_ID VARCHAR, METADATA_JSON CLOB, CREATED_BY VARCHAR, CREATED_BY_TYPE VARCHAR, CREATED_AT TIMESTAMP)");
	}

	private String insert(String id, String message) {
		return NotificationDbUtils.insertNotificationEventIfAbsent(id, "TYPE", "SYSTEM", null, "USER", "u", "NATIVE",
				"Title", message, "NORMAL", "BELL", "USER", "sender", "NONE", null, "{\"x\":null}",
				Pair.with("sender", "NATIVE"));
	}

	@Test
	void insertionCommitsExactPayloadAndDuplicateReadEndsTransaction() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.manual();
			assertEquals("n", insert("n", "  "));
			db.connection.rollback();
			assertEquals("  ", db.value("SELECT MESSAGE FROM NOTIFICATION_EVENT"));
			assertEquals("n", insert("n", "replacement"));
			assertEquals(1, db.count("NOTIFICATION_EVENT"));
			assertEquals("  ", db.value("SELECT MESSAGE FROM NOTIFICATION_EVENT"));
			verify(db.connection, atLeastOnce()).commit();
		}
	}

	@Test
	void anIdAnotherSendSavesFirstReturnsThatNotification() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			String url = db.connection.getMetaData().getURL();
			AtomicBoolean raced = new AtomicBoolean();
			// another send of the id saves it between this send's lookup and its insert
			doAnswer(invocation -> {
				if (raced.compareAndSet(false, true)) {
					try (Connection other = DriverManager.getConnection(url);
							PreparedStatement statement = other.prepareStatement(
									"INSERT INTO NOTIFICATION_EVENT (NOTIFICATION_ID, MESSAGE) VALUES ('n', 'first')")) {
						statement.executeUpdate();
					}
				}
				return invocation.callRealMethod();
			}).when(db.connection).prepareStatement(startsWith("INSERT INTO NOTIFICATION_EVENT"));

			assertEquals("n", insert("n", "second"));
			assertTrue(raced.get());
			assertEquals(1, db.count("NOTIFICATION_EVENT"));
			assertEquals("first", db.value("SELECT MESSAGE FROM NOTIFICATION_EVENT"));
		}
	}

	@Test
	void insertionFailureRetainsErrorContractAfterRollback() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.execute("ALTER TABLE NOTIFICATION_EVENT ADD CHECK (TITLE <> 'Title')");
			db.manual();
			assertThrows(IllegalStateException.class, () -> insert("n", null));
			assertEquals(0, db.count("NOTIFICATION_EVENT"));
			verify(db.connection, atLeastOnce()).rollback();
			verify(db.connection, never()).commit();
		}
	}

	@Test
	void visibilityControlsStateUpsertAndUnreadCount() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.execute(
					"CREATE TABLE NOTIFICATION_USER_STATE (NOTIFICATION_ID VARCHAR, USER_ID VARCHAR, USER_TYPE VARCHAR, IS_READ BOOLEAN, READ_AT TIMESTAMP, IS_DISMISSED BOOLEAN, DISMISSED_AT TIMESTAMP)");
			insert("n", "message");
			assertEquals(1, NotificationDbUtils.fetchNewNotificationCount("u", "NATIVE"));
			var now = java.sql.Timestamp.from(java.time.Instant.now());
			assertEquals(0, NotificationDbUtils.markNotificationRead("n", now,
					java.util.List.of(org.javatuples.Pair.with("other", "NATIVE"))));
			assertEquals(0, db.count("NOTIFICATION_USER_STATE"));
			assertEquals(1, NotificationDbUtils.markNotificationRead("n", now,
					java.util.List.of(org.javatuples.Pair.with("u", "NATIVE"))));
			assertEquals(0, NotificationDbUtils.fetchNewNotificationCount("u", "NATIVE"));
			assertEquals(1, NotificationDbUtils.markNotificationRead("n", now,
					java.util.List.of(org.javatuples.Pair.with("u", "NATIVE"))));
			assertEquals(1, db.count("NOTIFICATION_USER_STATE"));
			assertEquals(1, NotificationDbUtils.deleteNotification("u", "NATIVE", "n"));
			assertEquals(true, db.value("SELECT IS_DISMISSED FROM NOTIFICATION_USER_STATE"));
			assertEquals(0, NotificationDbUtils.fetchNewNotificationCount("u", "NATIVE"));
		}
	}

	@Test
	void aStateAnotherSaveInsertsFirstIsUpdated() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			schema(db);
			db.execute(
					"CREATE TABLE NOTIFICATION_USER_STATE (NOTIFICATION_ID VARCHAR, USER_ID VARCHAR, USER_TYPE VARCHAR, IS_READ BOOLEAN, READ_AT TIMESTAMP, IS_DISMISSED BOOLEAN, DISMISSED_AT TIMESTAMP)",
					"CREATE UNIQUE INDEX NOTIFICATION_USER_STATE_NOTIFICATION_USER_UNIQUE ON NOTIFICATION_USER_STATE (NOTIFICATION_ID, USER_ID, USER_TYPE)");
			insert("n", "message");
			String url = db.connection.getMetaData().getURL();
			AtomicBoolean raced = new AtomicBoolean();
			// a read of the notification saves its state row between this dismiss's update
			// and its insert
			doAnswer(invocation -> {
				if (raced.compareAndSet(false, true)) {
					try (Connection other = DriverManager.getConnection(url);
							PreparedStatement statement = other.prepareStatement(
									"INSERT INTO NOTIFICATION_USER_STATE VALUES ('n', 'u', 'NATIVE', TRUE, CURRENT_TIMESTAMP, FALSE, NULL)")) {
						statement.executeUpdate();
					}
				}
				return invocation.callRealMethod();
			}).when(db.connection).prepareStatement(startsWith("INSERT INTO NOTIFICATION_USER_STATE"));

			assertEquals(1, NotificationDbUtils.deleteNotification("u", "NATIVE", "n"));
			assertTrue(raced.get());
			assertEquals(1, db.count("NOTIFICATION_USER_STATE"));
			assertEquals(true, db.value("SELECT IS_DISMISSED FROM NOTIFICATION_USER_STATE"));
		}
	}

	@Test
	void startingDeletesTheKeylessRowsKeepsTheFirstNotificationAndMergesTheStatesThenCreatesTheUniqueKeys()
			throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(
					"CREATE TABLE NOTIFICATION_EVENT (NOTIFICATION_ID VARCHAR, TYPE VARCHAR, SCOPE_TYPE VARCHAR, SCOPE_ID VARCHAR, AUDIENCE_TYPE VARCHAR, AUDIENCE_ID VARCHAR, AUDIENCE_USER_TYPE VARCHAR, TITLE VARCHAR, MESSAGE CLOB, PRIORITY VARCHAR, DISPLAY_SURFACE VARCHAR, SOURCE_TYPE VARCHAR, SOURCE_ID VARCHAR, TARGET_TYPE VARCHAR, TARGET_ID VARCHAR, METADATA_JSON CLOB, CREATED_BY VARCHAR, CREATED_BY_TYPE VARCHAR, CREATED_AT TIMESTAMP)",
					"CREATE TABLE NOTIFICATION_USER_STATE (NOTIFICATION_ID VARCHAR, USER_ID VARCHAR, USER_TYPE VARCHAR, IS_READ BOOLEAN, READ_AT TIMESTAMP, IS_DISMISSED BOOLEAN, DISMISSED_AT TIMESTAMP)",
					"CREATE INDEX NOTIFICATION_EVENT_NOTIFICATION_ID_INDEX ON NOTIFICATION_EVENT (NOTIFICATION_ID)",
					"CREATE INDEX NOTIFICATION_USER_STATE_NOTIFICATION_USER_INDEX ON NOTIFICATION_USER_STATE (NOTIFICATION_ID, USER_ID, USER_TYPE)",
					"INSERT INTO NOTIFICATION_EVENT (NOTIFICATION_ID, MESSAGE, CREATED_AT) VALUES ('n', 'later', TIMESTAMP '2026-12-02 00:00:00'), ('n', 'first', TIMESTAMP '2026-12-01 00:00:00'), ('n', 'no time', NULL), ('other', 'other', NULL), (NULL, 'no id', NULL), (NULL, 'no id', NULL)",
					"INSERT INTO NOTIFICATION_USER_STATE VALUES ('n', 'u', 'NATIVE', TRUE, TIMESTAMP '2026-12-03 00:00:00', FALSE, NULL), ('n', 'u', 'NATIVE', TRUE, TIMESTAMP '2026-12-04 00:00:00', TRUE, TIMESTAMP '2026-12-04 00:00:00'), ('n', 'v', 'NATIVE', TRUE, TIMESTAMP '2026-12-05 00:00:00', FALSE, NULL), ('n', 'u', NULL, TRUE, NULL, FALSE, NULL), ('n', 'u', NULL, TRUE, NULL, FALSE, NULL)");
			NotificationOwlCreator owlCreator = new NotificationOwlCreator(db.engine.getQueryUtil());
			NotificationDbUtils.syncUniqueKeys(db.engine, owlCreator);

			// the rows with no id or no login type are gone, and the first created
			// notification of the id is kept
			assertEquals(2, db.count("NOTIFICATION_EVENT"));
			assertEquals("first", db.value("SELECT MESSAGE FROM NOTIFICATION_EVENT WHERE NOTIFICATION_ID = 'n'"));
			// the two states of one login merge into one, read and dismissed at their
			// earliest times
			assertEquals(2, db.count("NOTIFICATION_USER_STATE"));
			assertEquals(1L, db.value(
					"SELECT COUNT(*) FROM NOTIFICATION_USER_STATE WHERE USER_ID = 'u' AND IS_READ AND READ_AT = TIMESTAMP '2026-12-03 00:00:00' AND IS_DISMISSED AND DISMISSED_AT = TIMESTAMP '2026-12-04 00:00:00'"));
			// the unique keys replace the plain indexes on their columns
			assertEquals(2, indexCount(db,
					"INDEX_NAME IN ('NOTIFICATION_EVENT_NOTIFICATION_ID_UNIQUE', 'NOTIFICATION_USER_STATE_NOTIFICATION_USER_UNIQUE')"));
			assertEquals(0, indexCount(db,
					"INDEX_NAME IN ('NOTIFICATION_EVENT_NOTIFICATION_ID_INDEX', 'NOTIFICATION_USER_STATE_NOTIFICATION_USER_INDEX')"));

			// a later start finds nothing to delete, remove or merge
			NotificationDbUtils.syncUniqueKeys(db.engine, owlCreator);
			assertEquals(2, db.count("NOTIFICATION_EVENT"));
			assertEquals(2, db.count("NOTIFICATION_USER_STATE"));
		}
	}

	@Test
	void listingAndBulkReadKeepRecipientScope() throws Exception {
		try (var db = new JdbcTestDatabase();
				var users = mockStatic(prerna.auth.User.class);
				var projects = mockStatic(prerna.auth.utils.SecurityProjectUtils.class);
				var names = mockStatic(prerna.auth.utils.SecurityUserUtils.class);
				var engines = mockStatic(prerna.auth.utils.SecurityEngineUtils.class)) {
			schema(db);
			db.execute(
					"CREATE TABLE NOTIFICATION_USER_STATE (NOTIFICATION_ID VARCHAR, USER_ID VARCHAR, USER_TYPE VARCHAR, IS_READ BOOLEAN, READ_AT TIMESTAMP, IS_DISMISSED BOOLEAN, DISMISSED_AT TIMESTAMP)");
			insert("n", "message");
			var user = mock(prerna.auth.User.class);
			users.when(() -> prerna.auth.User.getUserIdAndType(user))
					.thenReturn(java.util.List.of(org.javatuples.Pair.with("u", "NATIVE")));
			projects.when(
					() -> prerna.auth.utils.SecurityProjectUtils.getUserProjectIdList(user, null, true, false, true))
					.thenReturn(java.util.List.of());
			// The empty sender id avoids the unrelated security-database hydration query.
			db.execute("UPDATE NOTIFICATION_EVENT SET CREATED_BY = NULL");
			assertEquals(1, NotificationDbUtils.fetchNotifications(user, "ALL", null, "10", "0").size());
			assertEquals(1, NotificationDbUtils.markAllNotificationsRead(user, "ALL", null));
			assertEquals(0, NotificationDbUtils.markAllNotificationsRead(user, "ALL", null));
		}
	}

	@Test
	void markingAllReadSavesEveryStateOrNone() throws Exception {
		try (var db = new JdbcTestDatabase();
				var users = mockStatic(prerna.auth.User.class);
				var projects = mockStatic(prerna.auth.utils.SecurityProjectUtils.class)) {
			schema(db);
			db.execute(
					"CREATE TABLE NOTIFICATION_USER_STATE (NOTIFICATION_ID VARCHAR CHECK (NOTIFICATION_ID <> 'n2'), USER_ID VARCHAR, USER_TYPE VARCHAR, IS_READ BOOLEAN, READ_AT TIMESTAMP, IS_DISMISSED BOOLEAN, DISMISSED_AT TIMESTAMP)");
			insert("n1", "first");
			insert("n2", "second");
			var user = mock(prerna.auth.User.class);
			users.when(() -> prerna.auth.User.getUserIdAndType(user))
					.thenReturn(java.util.List.of(org.javatuples.Pair.with("u", "NATIVE")));
			projects.when(
					() -> prerna.auth.utils.SecurityProjectUtils.getUserProjectIdList(user, null, true, false, true))
					.thenReturn(java.util.List.of());

			// the second state is refused, so the first is rolled back with it
			db.manual();
			assertEquals(0, NotificationDbUtils.markAllNotificationsRead(user, "ALL", null));
			assertEquals(0, db.count("NOTIFICATION_USER_STATE"));
			assertEquals(2, NotificationDbUtils.fetchNewNotificationCount("u", "NATIVE"));
			verify(db.connection, atLeastOnce()).rollback();
			verify(db.connection, never()).commit();

			db.execute("DELETE FROM NOTIFICATION_EVENT WHERE NOTIFICATION_ID = 'n2'");
			// committed, since the read of the visible notifications rolls back an
			// unfinished transaction
			db.connection.commit();
			assertEquals(1, NotificationDbUtils.markAllNotificationsRead(user, "ALL", null));
			assertEquals(1, db.count("NOTIFICATION_USER_STATE"));
			assertEquals(0, NotificationDbUtils.fetchNewNotificationCount("u", "NATIVE"));
		}
	}

	@Test
	void accessRequestDeliveryNotifiesEveryRecipientOrNone() throws Exception {
		try (var db = new JdbcTestDatabase(); var engines = mockStatic(prerna.auth.utils.SecurityEngineUtils.class)) {
			schema(db);
			db.execute("ALTER TABLE NOTIFICATION_EVENT ADD CHECK (AUDIENCE_ID <> 'reject')");
			engines.when(() -> prerna.auth.utils.SecurityEngineUtils.getEngineAuthors("engine"))
					.thenReturn(java.util.List.of(java.util.Map.of("userId", "reject", "userType", "NATIVE")));
			var actor = mock(prerna.auth.User.class, RETURNS_DEEP_STUBS);
			when(actor.getLogins()).thenReturn(java.util.List.of(prerna.auth.AuthProvider.NATIVE));
			when(actor.getAccessToken(prerna.auth.AuthProvider.NATIVE).getId()).thenReturn("actor");
			db.manual();
			assertDoesNotThrow(() -> NotificationDbUtils.createNotification(actor, "affected", "NATIVE", "engine",
					"ACCESS_REQUEST", "ENGINE_CATALOG", "NORMAL", null, null, "BELL"));
			assertEquals(0, db.count("NOTIFICATION_EVENT"));
			verify(db.connection).rollback();
			verify(db.connection, never()).commit();

			engines.when(() -> prerna.auth.utils.SecurityEngineUtils.getEngineAuthors("engine"))
					.thenReturn(java.util.List.of(java.util.Map.of("userId", "author", "userType", "NATIVE")));
			NotificationDbUtils.createNotification(actor, "affected", "NATIVE", "engine", "ACCESS_REQUEST",
					"ENGINE_CATALOG", "NORMAL", null, null, "BELL");
			db.connection.rollback();
			assertEquals(2, db.count("NOTIFICATION_EVENT"));
			assertEquals(1L, db.value("SELECT COUNT(*) FROM NOTIFICATION_EVENT WHERE AUDIENCE_ID='author'"));
			verify(db.connection, times(1)).commit();
			verify(db.engine, times(2)).getConnection();
		}
	}

	@Test
	void aNotificationKeepsWhenTheAccessEnds() throws Exception {
		try (var db = new JdbcTestDatabase(); var engines = mockStatic(prerna.auth.utils.SecurityEngineUtils.class)) {
			schema(db);
			var actor = mock(prerna.auth.User.class, RETURNS_DEEP_STUBS);
			when(actor.getLogins()).thenReturn(java.util.List.of(prerna.auth.AuthProvider.NATIVE));
			when(actor.getAccessToken(prerna.auth.AuthProvider.NATIVE).getId()).thenReturn("actor");

			NotificationDbUtils.createNotification(actor, "affected", "NATIVE", "engine", "END_DATE_CHANGE",
					"ENGINE_CATALOG", "NORMAL", "EDIT", "EDIT", "2099-01-01T00:00Z", "BELL");
			String ending = String.valueOf(db.value("SELECT METADATA_JSON FROM NOTIFICATION_EVENT"));
			assertTrue(ending.contains("\"affectedUserEndDate\":\"2099-01-01T00:00Z\""), ending);

			// with nothing to say about an end date, it says nothing
			db.execute("DELETE FROM NOTIFICATION_EVENT");
			NotificationDbUtils.createNotification(actor, "affected", "NATIVE", "engine", "USER_REQUEST",
					"ENGINE_CATALOG", "NORMAL", null, "EDIT", "BELL");
			String request = String.valueOf(db.value("SELECT METADATA_JSON FROM NOTIFICATION_EVENT"));
			assertFalse(request.contains("affectedUserEndDate"), request);
		}
	}

	@Test
	void accessRequestDeliveryWithoutRecipientsAcquiresNoConnection() throws Exception {
		try (var db = new JdbcTestDatabase(); var engines = mockStatic(prerna.auth.utils.SecurityEngineUtils.class)) {
			engines.when(() -> prerna.auth.utils.SecurityEngineUtils.getEngineAuthors("engine")).thenReturn(null);
			var actor = mock(prerna.auth.User.class, RETURNS_DEEP_STUBS);
			when(actor.getLogins()).thenReturn(java.util.List.of(prerna.auth.AuthProvider.NATIVE));
			NotificationDbUtils.createNotification(actor, null, null, "engine", "ACCESS_REQUEST", "ENGINE_CATALOG",
					"NORMAL", null, null, "BELL");
			verify(db.engine, never()).getConnection();
		}
	}

	private static int indexCount(JdbcTestDatabase db, String condition) throws Exception {
		return ((Number) db.value("SELECT COUNT(*) FROM INFORMATION_SCHEMA.INDEXES WHERE " + condition)).intValue();
	}
}
