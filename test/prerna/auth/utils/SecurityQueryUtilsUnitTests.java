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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.SystemEngineRegistry;

class SecurityQueryUtilsUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private IRDBMSEngine securityDb;

	private String testUserId;
	private String testUsername;
	private String testEmail;
	private String testDisplayName;
	private String testProjectId;
	private String testInsightId;
	private String testInsightName;
	private Timestamp testLastLogin;
	private Timestamp testLastPasswordReset;
	private Timestamp testInsightLastModified;

	@BeforeEach
	void setUp() throws Exception {
		this.securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		assertNotNull(this.securityDb, "Security database should be initialized by AbstractSecurityUtilsUnitTests");
		seedTestData();
	}

	@org.junit.jupiter.api.AfterEach
	void cleanupTestData() throws Exception {
		if (this.securityDb == null) {
			return;
		}

		executeUpdate("DELETE FROM INSIGHT WHERE INSIGHTID = ?", testInsightId);
		executeUpdate("DELETE FROM PROJECT WHERE PROJECTID = ?", testProjectId);
		executeUpdate("DELETE FROM SMSS_USER WHERE ID = ?", testUserId);
		this.securityDb = null;
	}

	@Test
	void testGetInsightNameForIdMatchesDatabase() throws Exception {
		String actualName = SecurityQueryUtils.getInsightNameForId(testProjectId, testInsightId);
		assertEquals(testInsightName, actualName);
	}

	@Test
	void testGetApplicationUserCountMatchesDirectSql() throws Exception {
		int actual = SecurityQueryUtils.getApplicationUserCount();
		assertEquals(1, actual);
	}

	@Test
	void testUserIsPublisherIdentifiesPublisher() throws Exception {
		User user = buildTestUser();
		assertTrue(SecurityQueryUtils.userIsPublisher(user));
	}

	@Test
	void testUserIsExporterIdentifiesExporter() throws Exception {
		User user = buildTestUser();
		assertTrue(SecurityQueryUtils.userIsExporter(user));
	}

	@Test
	void testSearchForUserReturnsMatchingUser() throws Exception {
		List<Map<String, Object>> results = SecurityQueryUtils.searchForUser(testDisplayName);
		Map<String, Object> result = results.stream()
				.filter(entry -> testUserId.equalsIgnoreCase(Objects.toString(entry.get("id")))).findFirst()
				.orElseThrow();
		assertEquals("NATIVE", result.get("type"));
		assertEquals(testUsername, result.get("username"));
		assertEquals(testDisplayName, result.get("name"));
		assertEquals(testEmail, result.get("email"));
		assertTrue(SecurityQueryUtils.searchForUser(testUsername).stream()
				.anyMatch(entry -> testUserId.equalsIgnoreCase(Objects.toString(entry.get("id")))));
	}

	@Test
	void testLoginExists() throws Exception {
		assertTrue(SecurityQueryUtils.loginExists(testUserId, AuthProvider.NATIVE.getLabel()));
		assertTrue(SecurityQueryUtils.loginExists(testUserId, null));
		// the same id under another login type is another person
		assertFalse(SecurityQueryUtils.loginExists(testUserId, AuthProvider.MICROSOFT.getLabel()));
	}

	@Test
	void testCheckUserExistByCredentials() throws Exception {
		assertTrue(SecurityQueryUtils.checkUserExist(testUsername, testEmail));
	}

	@Test
	void testCheckUserEmailExist() throws Exception {
		assertTrue(SecurityQueryUtils.checkUserEmailExist(testEmail));
	}

	@Test
	void testCheckUsernameExist() throws Exception {
		assertTrue(SecurityQueryUtils.checkUsernameExist(testUsername));
	}

	@Test
	void testIsUserTypeMatchesDatabase() throws Exception {
		assertTrue(SecurityQueryUtils.isUserType(testUserId, AuthProvider.NATIVE));
	}

	@Test
	void testGetUserLockAndLastLoginAndLastPassResetReflectsDatabase() throws Exception {
		Object[] details = SecurityQueryUtils.getUserLockAndLastLoginAndLastPassReset(testUserId, AuthProvider.NATIVE);
		assertNotNull(details);
		assertEquals(false, toBoolean(details[0]));
		assertEquals(testLastLogin.toString().substring(0, testLastLogin.toString().lastIndexOf(".")),
				details[1].toString());
		assertEquals(testLastPasswordReset.toString().substring(0, testLastPasswordReset.toString().lastIndexOf(".")),
				details[2].toString());
	}

	@Test
	void testFindExistingUserIdsAndEmailsMatchesTheAccountsOfOneLoginType() throws Exception {
		String suffix = Long.toString(System.nanoTime());
		String microsoftId = "ms-" + suffix;
		String microsoftEmail = "ms_" + suffix + "@example.com";
		String awaitingEmail = "awaiting_" + suffix + "@example.com";
		String untypedEmail = "untyped_" + suffix + "@example.com";
		String nativeAwaitingEmail = "native_" + suffix + "@example.com";
		String insert = "INSERT INTO SMSS_USER (ID, NAME, EMAIL, TYPE, AWAITINGFIRSTLOGIN) VALUES (?, ?, ?, ?, ?)";
		executeUpdate(insert, microsoftId, "Microsoft", microsoftEmail, "MICROSOFT", Boolean.FALSE);
		executeUpdate(insert, awaitingEmail, "Awaiting", awaitingEmail, "MICROSOFT", Boolean.TRUE);
		executeUpdate(insert, untypedEmail, "Untyped", untypedEmail, "", Boolean.TRUE);
		executeUpdate(insert, nativeAwaitingEmail, "Native", nativeAwaitingEmail, "NATIVE", Boolean.TRUE);
		try {
			Set<String> found = SecurityQueryUtils.findExistingUserIdsAndEmails(List.of(microsoftId, testUserId),
					List.of(microsoftEmail, awaitingEmail, untypedEmail, nativeAwaitingEmail, testEmail),
					AuthProvider.MICROSOFT.getLabel());

			// a Microsoft login, and the accounts a first Microsoft sign in claims
			assertTrue(found.contains(microsoftId));
			assertTrue(found.contains(awaitingEmail));
			assertTrue(found.contains(untypedEmail));
			// another login type with the same id or email is another person
			assertFalse(found.contains(testUserId));
			assertFalse(found.contains(testEmail));
			assertFalse(found.contains(nativeAwaitingEmail));
			// an account's email column names no account to claim
			assertFalse(found.contains(microsoftEmail));
		} finally {
			executeUpdate("DELETE FROM SMSS_USER WHERE ID IN (?, ?, ?, ?)", microsoftId, awaitingEmail, untypedEmail,
					nativeAwaitingEmail);
		}
	}

	private void seedTestData() throws SQLException {
		String suffix = Long.toString(System.nanoTime());
		testUserId = "user-" + suffix;
		testUsername = "username_" + suffix;
		testEmail = "user_" + suffix + "@example.com";
		testDisplayName = "Test User " + suffix;
		testProjectId = "project-" + suffix;
		testInsightId = "insight-" + suffix;
		testInsightName = "Insight " + suffix;
		Instant baseInstant = Instant.parse("2024-01-01T00:00:00Z");
		testLastLogin = Timestamp.from(baseInstant);
		testLastPasswordReset = Timestamp.from(baseInstant.minusSeconds(3600));
		testInsightLastModified = Timestamp.from(baseInstant.plusSeconds(7200));

		executeUpdate(
				"INSERT INTO SMSS_USER (ID, NAME, USERNAME, EMAIL, TYPE, ADMIN, PUBLISHER, EXPORTER, PHONE, PHONEEXTENSION, COUNTRYCODE, LOCKED, LASTLOGIN, LASTPASSWORDRESET) "
						+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
				testUserId, testDisplayName, testUsername, testEmail, "NATIVE", Boolean.FALSE, Boolean.TRUE,
				Boolean.TRUE, "123-456-7890", "001", "US", Boolean.FALSE, testLastLogin, testLastPasswordReset);

		executeUpdate(
				"INSERT INTO PROJECT (PROJECTID, PROJECTNAME, GLOBAL, DISCOVERABLE, DATECREATED) VALUES (?, ?, ?, ?, ?)",
				testProjectId, "Project " + suffix, Boolean.FALSE, Boolean.TRUE, Timestamp.from(baseInstant));

		executeUpdate("INSERT INTO INSIGHT (INSIGHTID, PROJECTID, INSIGHTNAME, LASTMODIFIEDON) VALUES (?, ?, ?, ?)",
				testInsightId, testProjectId, testInsightName, testInsightLastModified);
	}

	private void executeUpdate(String sql, Object... params) throws SQLException {
		PreparedStatement statement = null;
		try {
			statement = securityDb.getPreparedStatement(sql);
			for (int i = 0; i < params.length; i++) {
				statement.setObject(i + 1, params[i]);
			}
			statement.executeUpdate();
			statement.getConnection().commit();
		} finally {
			if (statement != null) {
				statement.close();
			}
			if (statement != null && securityDb.isConnectionPooling()) {
				statement.getConnection().close();
			}
		}
	}

	private User buildTestUser() {
		AccessToken token = new AccessToken();
		token.setProvider(AuthProvider.NATIVE);
		token.setId(testUserId);
		token.setEmail(testEmail);
		token.setUsername(testUsername);
		token.init();

		User user = new User();
		user.setAccessToken(token);
		return user;
	}

	private boolean toBoolean(Object value) {
		if (value == null) {
			return false;
		}
		if (value instanceof Boolean) {
			return (Boolean) value;
		}
		if (value instanceof Number) {
			return ((Number) value).intValue() != 0;
		}
		return Boolean.parseBoolean(value.toString());
	}
}
