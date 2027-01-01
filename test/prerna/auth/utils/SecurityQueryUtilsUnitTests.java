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

/**
 * The lookups of people and insights by id, name and email.
 */
class SecurityQueryUtilsUnitTests extends AbstractClearedSecurityDbUnitTestsSetup {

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
	void addAUserAProjectAndAnInsight() throws Exception {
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

		execute("INSERT INTO SMSS_USER (ID, NAME, USERNAME, EMAIL, TYPE, ADMIN, PUBLISHER, EXPORTER, PHONE, PHONEEXTENSION, COUNTRYCODE, LOCKED, LASTLOGIN, LASTPASSWORDRESET) "
				+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", testUserId, testDisplayName, testUsername,
				testEmail, "NATIVE", Boolean.FALSE, Boolean.TRUE, Boolean.TRUE, "123-456-7890", "001", "US",
				Boolean.FALSE, testLastLogin, testLastPasswordReset);

		execute("INSERT INTO PROJECT (PROJECTID, PROJECTNAME, GLOBAL, DISCOVERABLE, DATECREATED) VALUES (?, ?, ?, ?, ?)",
				testProjectId, "Project " + suffix, Boolean.FALSE, Boolean.TRUE, Timestamp.from(baseInstant));

		execute("INSERT INTO INSIGHT (INSIGHTID, PROJECTID, INSIGHTNAME, LASTMODIFIEDON) VALUES (?, ?, ?, ?)",
				testInsightId, testProjectId, testInsightName, testInsightLastModified);
	}

	@Test
	void getInsightNameForId_returnsTheStoredName() throws Exception {
		String actualName = SecurityQueryUtils.getInsightNameForId(testProjectId, testInsightId);
		assertEquals(testInsightName, actualName);
	}

	@Test
	void getApplicationUserCount_isOneWithOneUserStored() throws Exception {
		int actual = SecurityQueryUtils.getApplicationUserCount();
		assertEquals(1, actual);
	}

	@Test
	void userIsPublisher_isTrueForAPublisher() throws Exception {
		User user = buildTestUser();
		assertTrue(SecurityQueryUtils.userIsPublisher(user));
	}

	@Test
	void userIsExporter_isTrueForAnExporter() throws Exception {
		User user = buildTestUser();
		assertTrue(SecurityQueryUtils.userIsExporter(user));
	}

	@Test
	void searchForUser_findsAPersonByNameOrUsername() throws Exception {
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
	void loginExists_matchesTheLoginTypeOrTheIdAloneWithNoType() throws Exception {
		assertTrue(SecurityQueryUtils.loginExists(testUserId, AuthProvider.NATIVE.getLabel()));
		assertTrue(SecurityQueryUtils.loginExists(testUserId, null));
		// the same id under another login type is another person
		assertFalse(SecurityQueryUtils.loginExists(testUserId, AuthProvider.MICROSOFT.getLabel()));
	}

	@Test
	void checkUsernameExist_isTrueForAUsernameInUse() throws Exception {
		assertTrue(SecurityQueryUtils.checkUsernameExist(testUsername));
	}

	@Test
	void isUserType_isTrueForAPersonsOwnLoginType() throws Exception {
		assertTrue(SecurityQueryUtils.isUserType(testUserId, AuthProvider.NATIVE));
	}

	@Test
	void getUserLockAndLastLoginAndLastPassReset_returnsTheStoredLockAndDates() throws Exception {
		Object[] details = SecurityQueryUtils.getUserLockAndLastLoginAndLastPassReset(testUserId, AuthProvider.NATIVE);
		assertNotNull(details);
		assertEquals(false, toBoolean(details[0]));
		assertEquals(testLastLogin.toString().substring(0, testLastLogin.toString().lastIndexOf(".")),
				details[1].toString());
		assertEquals(testLastPasswordReset.toString().substring(0, testLastPasswordReset.toString().lastIndexOf(".")),
				details[2].toString());
	}

	@Test
	void findExistingUserIdsAndEmails_findsOnlyAccountsTheLoginTypeHasOrCanClaim() throws Exception {
		String suffix = Long.toString(System.nanoTime());
		String microsoftId = "ms-" + suffix;
		String microsoftEmail = "ms_" + suffix + "@example.com";
		String awaitingEmail = "awaiting_" + suffix + "@example.com";
		String untypedEmail = "untyped_" + suffix + "@example.com";
		String nativeAwaitingEmail = "native_" + suffix + "@example.com";
		String insert = "INSERT INTO SMSS_USER (ID, NAME, EMAIL, TYPE, AWAITINGFIRSTLOGIN) VALUES (?, ?, ?, ?, ?)";
		execute(insert, microsoftId, "Microsoft", microsoftEmail, "MICROSOFT", Boolean.FALSE);
		execute(insert, awaitingEmail, "Awaiting", awaitingEmail, "MICROSOFT", Boolean.TRUE);
		execute(insert, untypedEmail, "Untyped", untypedEmail, "", Boolean.TRUE);
		execute(insert, nativeAwaitingEmail, "Native", nativeAwaitingEmail, "NATIVE", Boolean.TRUE);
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
