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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockStatic;

import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.google.gson.JsonObject;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.access.ModelUsageLimitRule;
import prerna.auth.access.ModelUsageLimitRule.Counts;
import prerna.auth.access.ModelUsageLimitRule.Metric;
import prerna.auth.access.ModelUsageLimitRule.Window;
import prerna.engine.api.IRDBMSEngine;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

public class SecurityUpdateUtilsUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private IRDBMSEngine securityDb;

	private List<String> tables = new ArrayList<>();

	@BeforeEach
	void setup() {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		assertNotNull(this.securityDb);
	}

	@AfterEach
	void cleanup() throws SQLException {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		// clear test database inside of temp directory
		// quicker than deleting and recreating
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	///
	/// addOAuthUser
	///

	@Test
	void testAddOAuthUser_newUserIdNull() {
		AccessToken at = new AccessToken();

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityUpdateUtils.addOAuthUser(at));
		assertEquals("User id for the token is null or empty. Must provide a valid id.", e.getMessage());
	}

	@Test
	void addOAuthUser_newUserEmpty() {
		AccessToken at = new AccessToken();
		at.setId("");

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityUpdateUtils.addOAuthUser(at));
		assertEquals("User id for the token is null or empty. Must provide a valid id.", e.getMessage());
	}

	@Test
	void addOAuthUser_UserAlreadyExists() {
		String userId = "admin1";
		String projectId = "project1";
		String projectName = "pname1";
		String engineId = "engine1";
		String engineName = "ename1";
		User user = UnitTestSecurityAuthUtils.createAdminAddedUser(userId, true);

		UnitTestSecurityAuthUtils.createProject(projectId, projectName, user);
		UnitTestSecurityAuthUtils.createEngine(engineId, engineName, user);

		AccessToken newAt = AccessToken.copyToken(user.getAccessToken(AuthProvider.NATIVE));
		newAt.setId("newId");

		assertFalse(SecurityUpdateUtils.addOAuthUser(newAt));

		// user still has old access token. Make sure it doesn't work anymore
		assertFalse(SecurityProjectUtils.userIsOwner(user, projectId));
		assertFalse(SecurityEngineUtils.userIsOwner(user, engineId));

		user.setAccessToken(newAt);

		assertTrue(SecurityProjectUtils.userIsOwner(user, projectId));
		assertTrue(SecurityEngineUtils.userIsOwner(user, engineId));
	}

	@Test
	void addOAuthUser_UserNotAddedByAdmin() {
		String userId = "admin1";
		AccessToken at = UnitTestSecurityAuthUtils.createAccessToken(userId);
		assertTrue(SecurityUpdateUtils.addOAuthUser(at));

		// assert user exists
		assertTrue(SecurityQueryUtils.loginExists("admin1id", AuthProvider.NATIVE.getLabel()));

		// verify user is not admin. Cannot add an admin via this way
		User user = new User();
		user.setAccessToken(at);
		assertNull(SecurityAdminUtils.getInstance(user));
	}

	///
	/// VALIDATE USER LOGIN
	///
	@Test
	void validateUserLogin_UsersNeverLoggedIn() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin1", true);
		AccessToken at = AccessToken.copyToken(user.getAccessToken(AuthProvider.NATIVE));

		Map<String, Collection<String>> map = new HashMap<>();
		map.put("meta", Arrays.asList("metavalue"));
		SecurityUserUtils.updateUserMetadata(at, map);

		SecurityUpdateUtils.validateUserLogin(at);

		// verify metadata got updated
		Map<String, Collection<String>> meta = at.getMeta();
		assertTrue(meta.containsKey("meta"));
		assertEquals("metavalue", meta.get("meta").stream().findFirst().get());

		// verify last logged in updated
		Object[] os = SecurityQueryUtils.getUserLockAndLastLoginAndLastPassReset("admin1id", AuthProvider.NATIVE);
		assertNotNull(os[1]);
	}

	@Test
	void validateUserLogin_SavesOnlyTheMetakeysTheLoginBrings() throws Exception {
		Map<String, Object> option = new HashMap<>();
		option.put("metakey", "department");
		option.put("single_multi", "single");
		option.put("display_order", 0);
		option.put("display_options", "select-box");
		assertTrue(SecurityUserUtils.updateMetakeyOptions(List.of(option)));

		User user = UnitTestSecurityAuthUtils.createUser("admin1", true);
		AccessToken at = AccessToken.copyToken(user.getAccessToken(AuthProvider.NATIVE));
		at.addMetaValue("department", "finance");
		at.addMetaValue("unlisted", "value");

		SecurityUpdateUtils.validateUserLogin(at);

		Map<String, Collection<String>> saved = SecurityUserUtils.getAggregateUserMetadata("admin1id",
				AuthProvider.NATIVE, null, true);
		assertEquals(List.of("finance"), saved.get("department"));
		assertFalse(saved.containsKey("unlisted"));
	}

	@Test
	void validateUserLogin_firstSignInGivesTheInitialAdminItsLoginType() throws Exception {
		assertTrue(SecurityUpdateUtils.registerInitialAdmin("first-admin"));
		// a grant kept with no login type, waiting for the first sign in
		QueryExecutionUtility.executeUpdate(securityDb,
				"INSERT INTO ENGINEPERMISSION (USERID, PERMISSION, ENGINEID) VALUES (?,?,?)", ps -> {
					ps.setString(1, "first-admin");
					ps.setInt(2, 1);
					ps.setString(3, "engine1");
				});

		SecurityUpdateUtils.validateUserLogin(login("first-admin", AuthProvider.MICROSOFT));

		assertEquals(List.of(AuthProvider.MICROSOFT.getLabel()), loginTypes("first-admin"));
		assertEquals(List.of(AuthProvider.MICROSOFT.getLabel()),
				QueryExecutionUtility.queryList(securityDb, "SELECT TYPE FROM ENGINEPERMISSION WHERE USERID=?",
						ps -> ps.setString(1, "first-admin"), rs -> rs.getString(1)));
		assertNotNull(
				SecurityQueryUtils.getUserLockAndLastLoginAndLastPassReset("first-admin", AuthProvider.MICROSOFT)[1]);

		// a later sign in with another login type is another person, and leaves the
		// account as it is
		SecurityUpdateUtils.validateUserLogin(login("first-admin", AuthProvider.GOOGLE));
		assertEquals(List.of(AuthProvider.MICROSOFT.getLabel()), loginTypes("first-admin"));
		assertFalse(SecurityQueryUtils.loginExists("first-admin", AuthProvider.GOOGLE.getLabel()));
	}

	@Test
	void validateUserLogin_leavesAnAccountWithALoginTypeAsItIs() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin1", true);

		SecurityUpdateUtils.validateUserLogin(AccessToken.copyToken(user.getAccessToken(AuthProvider.NATIVE)));

		assertEquals(List.of(AuthProvider.NATIVE.getLabel()), loginTypes("admin1id"));
	}

	///
	/// UpdateOAuthUser
	///
	@Test
	void updateOAuthUser_successful() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		AccessToken at = AccessToken.copyToken(user.getAccessToken(AuthProvider.NATIVE));
		at.setEmail("newemail@test.com");

		assertTrue(SecurityUpdateUtils.updateOAuthUser(at));

		// assert email was changed
		assertEquals("newemail@test.com", SecurityNativeUserUtils.getUserEmail("adminid"));
	}

	/**
	 * A blank value keeps what the account has, the email is saved in lower case,
	 * and with nothing but blanks there is no update.
	 */
	@Test
	void updateOAuthUser_blankValuesKeepWhatTheAccountHas() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		String name = SecurityNativeUserUtils.getNameUser("adminid");
		AccessToken at = AccessToken.copyToken(user.getAccessToken(AuthProvider.NATIVE));
		at.setName("  ");
		at.setUsername(null);
		at.setEmail(" NewEmail@Test.com ");

		assertTrue(SecurityUpdateUtils.updateOAuthUser(at));

		assertEquals("newemail@test.com", SecurityNativeUserUtils.getUserEmail("adminid"));
		assertEquals(name, SecurityNativeUserUtils.getNameUser("adminid"));

		at.setEmail("");
		assertFalse(SecurityUpdateUtils.updateOAuthUser(at));
	}

	///
	/// LockUserAccount
	///
	@Test
	void lockUserAccount_SuccessfulLock() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		AccessToken at = user.getAccessToken(AuthProvider.NATIVE);
		SecurityUpdateUtils.lockUserAccount(true, at.getId(), at.getProvider());

		Object[] os = SecurityQueryUtils.getUserLockAndLastLoginAndLastPassReset("adminid", AuthProvider.NATIVE);
		assertNotNull(os[0]);
		assertTrue(Boolean.parseBoolean(os[0].toString()));
	}

	///
	/// UpdateUserLastLogin
	///
	@Test
	void updateUserLastLogin_successful() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		AccessToken at = user.getAccessToken(AuthProvider.NATIVE);
		SecurityUpdateUtils.updateUserLastLogin(at.getId(), at.getProvider());

		Object[] os = SecurityQueryUtils.getUserLockAndLastLoginAndLastPassReset("adminid", AuthProvider.NATIVE);
		assertNotNull(os[1]);
	}

	///
	/// RegisterUser
	///
	@Test
	void registerUser_successful() {
		String prefix = "admin";

		AccessToken at = UnitTestSecurityAuthUtils.createAccessToken(prefix);

		SecurityUpdateUtils.registerUser(null, prefix + "id", prefix + "name", prefix + "@test.com", "Test123!",
				AuthProvider.NATIVE.getLabel(), "5555555555", "001", "US", true, false, false, null);

		// verify new user
		SecurityNativeUserUtils.userEmailExists("admin@test.com");
	}

	@Test
	void registerUser_anInsertThatFailsIsAnError() throws Exception {
		UnitTestFailingTrigger.install(securityDb, "TEST_REFUSE_SMSS_USER", "INSERT", "SMSS_USER");
		try {
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
					() -> SecurityUpdateUtils.registerUser(null, "failedid", "failedname", "failed@test.com",
							"Test123!", AuthProvider.NATIVE.getLabel(), null, null, null, false, false, false, null));
			assertEquals("An error occurred adding the user", e.getMessage());
		} finally {
			UnitTestFailingTrigger.drop(securityDb, "TEST_REFUSE_SMSS_USER");
		}
		assertFalse(SecurityQueryUtils.loginExists("failedid", AuthProvider.NATIVE.getLabel()));
	}

	@Test
	void registerUser_savesTheAllModelsDefault() {
		assertTrue(SecurityUpdateUtils.registerUser(null, "limitedid", "limitedname", "limited@test.com", "Test123!",
				AuthProvider.NATIVE.getLabel(), null, null, null, false, false, false, tokensADay(100)));

		ModelUsageLimit saved = SecurityModelUsageLimitUtils
				.getLimit(ModelUsageLimitKey.allModels("limitedid", AuthProvider.NATIVE.getLabel()));
		assertNotNull(saved);
		assertEquals(100L, saved.getRules().get(0).getAmount());
	}

	@Test
	void registerUser_needsALoginType() {
		for (String type : new String[] { null, "", " " }) {
			assertThrows(IllegalArgumentException.class, () -> SecurityUpdateUtils.registerUser(null, "typelessid",
					"typelessname", "typeless@test.com", null, type, null, null, null, false, false, false, null));
		}
		assertFalse(SecurityQueryUtils.loginExists("typelessid", null));
	}

	@Test
	void registerUser_needsAnInitialPasswordForANativeUser() {
		for (String password : new String[] { null, "", " " }) {
			assertThrows(IllegalArgumentException.class,
					() -> SecurityUpdateUtils.registerUser(null, "nativeid", "nativename", "native@test.com", password,
							AuthProvider.NATIVE.getLabel(), null, null, null, false, false, false, null));
		}
		assertThrows(IllegalArgumentException.class, () -> SecurityUpdateUtils.registerUser(null, "nativeid",
				"nativename", "native@test.com", null, "native", null, null, null, false, false, false, null));
		assertFalse(SecurityQueryUtils.loginExists("nativeid", null));

		// another login type signs in with its provider and keeps no password
		assertTrue(SecurityUpdateUtils.registerUser(null, "googleid", "googlename", "google@test.com", null,
				AuthProvider.GOOGLE.getLabel(), null, null, null, false, false, false, null));
	}

	@Test
	void registerInitialAdmin_keepsTheAccountWithNoLoginType() throws Exception {
		assertTrue(SecurityUpdateUtils.registerInitialAdmin("first-admin"));
		assertFalse(SecurityUpdateUtils.registerInitialAdmin("first-admin"));

		assertEquals("", QueryExecutionUtility.queryOne(securityDb, "SELECT TYPE FROM SMSS_USER WHERE ID=?",
				ps -> ps.setString(1, "first-admin"), rs -> rs.getString(1)));
		assertNotNull(SecurityAdminUtils.getInstance(signedIn("first-admin", AuthProvider.NATIVE)));
	}

	@Test
	void registerUser_limitNotValid() {
		// a person's own limit has no shared rules
		ModelUsageLimit shared = ModelUsageLimit
				.of(List.of(new ModelUsageLimitRule(Metric.TOKENS, 100L, Window.DAY, Counts.SHARED)));
		assertThrows(IllegalArgumentException.class,
				() -> SecurityUpdateUtils.registerUser(null, "limitedid", "limitedname", "limited@test.com", "Test123!",
						AuthProvider.NATIVE.getLabel(), null, null, null, false, false, false, shared));
		assertFalse(SecurityQueryUtils.loginExists("limitedid", null));
	}

	@Test
	void addOAuthUser_firstSignInKeepsTheLimitsAnAdminSet() throws Exception {
		// an admin adds the person by email, before they sign in
		assertTrue(SecurityUpdateUtils.registerUser(null, "jdoe@test.com", null, "jdoe@test.com", null,
				AuthProvider.GOOGLE.getLabel(), null, null, null, false, false, false, tokensADay(100)));
		QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(), connection -> {
			SecurityModelUsageLimitUtils.setLimit(connection, ModelUsageLimitKey.direct("model", "jdoe@test.com", null),
					tokensADay(50), null);
			return null;
		});

		AccessToken at = new AccessToken();
		at.setProvider(AuthProvider.GOOGLE);
		at.setId("jdoe-google-id");
		at.setName("Jane Doe");
		at.setEmail("jdoe@test.com");
		SecurityUpdateUtils.addOAuthUser(at);

		ModelUsageLimit allModels = SecurityModelUsageLimitUtils
				.getLimit(ModelUsageLimitKey.allModels("jdoe-google-id", AuthProvider.GOOGLE.toString()));
		assertNotNull(allModels);
		assertEquals(100L, allModels.getRules().get(0).getAmount());
		assertNull(SecurityModelUsageLimitUtils
				.getLimit(ModelUsageLimitKey.allModels("jdoe@test.com", AuthProvider.GOOGLE.getLabel())));
		ModelUsageLimit direct = SecurityModelUsageLimitUtils
				.getLimit(ModelUsageLimitKey.direct("model", "jdoe-google-id", null));
		assertNotNull(direct);
		assertEquals(50L, direct.getRules().get(0).getAmount());
		// the limit on the grant moves to the login type they sign in with
		assertTrue(SecurityModelUsageLimitUtils.getEngineLimits("model")
				.containsKey(ModelUsageLimitKey.direct("model", "jdoe-google-id", AuthProvider.GOOGLE.toString())));
		assertNull(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.direct("model", "jdoe@test.com", null)));
	}

	@Test
	void addOAuthUser_adminAddedUserKeepsTheRowWhenThePermissionMoveFails() throws Exception {
		// an admin adds the person by email, with access to an engine
		assertTrue(SecurityUpdateUtils.registerUser(null, "jdoe@test.com", null, "jdoe@test.com", null,
				AuthProvider.GOOGLE.getLabel(), null, null, null, false, false, false, null));
		QueryExecutionUtility.executeUpdate(securityDb,
				"INSERT INTO ENGINEPERMISSION (USERID, TYPE, PERMISSION, ENGINEID) VALUES (?,?,?,?)", ps -> {
					ps.setString(1, "jdoe@test.com");
					ps.setString(2, AuthProvider.GOOGLE.getLabel());
					ps.setInt(3, 3);
					ps.setString(4, "engine1");
				});
		UnitTestFailingTrigger.install(securityDb, "TEST_REFUSE_PERMISSION_MOVE", "UPDATE", "ENGINEPERMISSION");
		try {
			// the permissions move after the row takes the id they sign in with, in the
			// same transaction
			assertFalse(SecurityUpdateUtils.addOAuthUser(googleSignIn("jdoe-google-id", "jdoe@test.com")));
		} finally {
			UnitTestFailingTrigger.drop(securityDb, "TEST_REFUSE_PERMISSION_MOVE");
		}

		assertFalse(SecurityQueryUtils.loginExists("jdoe-google-id", AuthProvider.GOOGLE.getLabel()));
		assertEquals(Boolean.TRUE, account("jdoe@test.com", AuthProvider.GOOGLE).get("AWAITINGFIRSTLOGIN"));
		assertEquals(List.of("jdoe@test.com"),
				QueryExecutionUtility.queryList(securityDb, "SELECT USERID FROM ENGINEPERMISSION WHERE ENGINEID=?",
						ps -> ps.setString(1, "engine1"), rs -> rs.getString(1)));

		// with the move allowed, the row and the permissions move together
		assertFalse(SecurityUpdateUtils.addOAuthUser(googleSignIn("jdoe-google-id", "jdoe@test.com")));
		assertTrue(SecurityQueryUtils.loginExists("jdoe-google-id", AuthProvider.GOOGLE.getLabel()));
		assertFalse(SecurityQueryUtils.loginExists("jdoe@test.com", null));
		assertEquals(List.of("jdoe-google-id"),
				QueryExecutionUtility.queryList(securityDb, "SELECT USERID FROM ENGINEPERMISSION WHERE ENGINEID=?",
						ps -> ps.setString(1, "engine1"), rs -> rs.getString(1)));
	}

	@Test
	void addOAuthUser_insertFailureSavesNothing() throws Exception {
		UnitTestFailingTrigger.install(securityDb, "TEST_REFUSE_USER", "INSERT", "SMSS_USER");
		try {
			assertFalse(SecurityUpdateUtils.addOAuthUser(googleSignIn("jdoe-google-id", "jdoe@test.com")));
		} finally {
			UnitTestFailingTrigger.drop(securityDb, "TEST_REFUSE_USER");
		}

		assertFalse(SecurityQueryUtils.loginExists("jdoe-google-id", AuthProvider.GOOGLE.getLabel()));
	}

	/**
	 * A first sign in with Google.
	 */
	@Test
	void addOAuthUser_sameIdUnderAnotherLoginTypeGetsItsOwnAccount() throws Exception {
		assertTrue(SecurityUpdateUtils.addOAuthUser(googleSignIn("jdoe-id", "jdoe@gmail.test")));
		assertFalse(SecurityQueryUtils.loginExists("jdoe-id", AuthProvider.MICROSOFT.getLabel()));

		AccessToken microsoft = googleSignIn("jdoe-id", "jdoe@outlook.test");
		microsoft.setProvider(AuthProvider.MICROSOFT);
		assertTrue(SecurityUpdateUtils.addOAuthUser(microsoft));
		assertTrue(SecurityQueryUtils.loginExists("jdoe-id", AuthProvider.GOOGLE.getLabel()));
		assertTrue(SecurityQueryUtils.loginExists("jdoe-id", AuthProvider.MICROSOFT.getLabel()));

		// signing in again with either login adds nothing
		assertFalse(SecurityUpdateUtils.addOAuthUser(googleSignIn("jdoe-id", "jdoe@gmail.test")));
		int accounts = QueryExecutionUtility.queryOne(securityDb, "SELECT COUNT(*) FROM SMSS_USER WHERE ID=?",
				ps -> ps.setString(1, "jdoe-id"), rs -> rs.getInt(1));
		assertEquals(2, accounts);
	}

	@Test
	void registerUser_namesTheAdminAsCreatorAndAwaitsTheFirstSignIn() throws Exception {
		assertTrue(SecurityUpdateUtils.registerUser(signedIn("admin-id", AuthProvider.MICROSOFT), "jdoe@test.com", null,
				"jdoe@test.com", null, AuthProvider.GOOGLE.getLabel(), null, null, null, false, false, false, null));

		Map<String, Object> account = account("jdoe@test.com", AuthProvider.GOOGLE);
		assertEquals("admin-id", account.get("CREATEDBY"));
		assertEquals(AuthProvider.MICROSOFT.getLabel(), account.get("CREATEDBYTYPE"));
		assertEquals(Boolean.TRUE, account.get("AWAITINGFIRSTLOGIN"));
		assertNull(account.get("FIRSTLOGIN"));
		// a provider login gets its name and username from its first sign in
		assertNull(account.get("NAME"));
		assertNull(account.get("USERNAME"));
	}

	@Test
	void validateUserLogin_recordsTheFirstSignInOnce() throws Throwable {
		assertTrue(SecurityUpdateUtils.registerUser(signedIn("admin-id", AuthProvider.MICROSOFT), "jdoe-id", "Jane Doe",
				null, null, AuthProvider.GOOGLE.getLabel(), null, null, null, false, false, false, null));

		List<JsonObject> events = recordedAudit(() -> {
			SecurityUpdateUtils.validateUserLogin(login("jdoe-id", AuthProvider.GOOGLE));
			SecurityUpdateUtils.validateUserLogin(login("jdoe-id", AuthProvider.GOOGLE));
		});

		Map<String, Object> account = account("jdoe-id", AuthProvider.GOOGLE);
		assertEquals(Boolean.FALSE, account.get("AWAITINGFIRSTLOGIN"));
		assertNotNull(account.get("FIRSTLOGIN"));
		List<JsonObject> firstLogins = eventsOfType(events, "USER_FIRST_LOGIN");
		assertEquals(1, firstLogins.size());
		JsonObject firstLogin = firstLogins.get(0);
		assertEquals("jdoe-id", firstLogin.get("actorUserId").getAsString());
		assertEquals("jdoe-id", firstLogin.get("subjectUserId").getAsString());
		assertEquals(AuthProvider.GOOGLE.getLabel(), firstLogin.get("subjectUserType").getAsString());
		JsonObject details = firstLogin.get("detailsRaw").getAsJsonObject();
		assertEquals("admin-id", details.get("createdBy").getAsString());
		assertEquals(AuthProvider.MICROSOFT.getLabel(), details.get("createdByType").getAsString());
	}

	@Test
	void addOAuthUser_aPersonWhoSignsInMakesTheirOwnAccount() throws Exception {
		AccessToken signIn = googleSignIn("jdoe-google-id", "jdoe@test.com");
		assertTrue(SecurityUpdateUtils.addOAuthUser(signIn));
		SecurityUpdateUtils.validateUserLogin(signIn);

		Map<String, Object> account = account("jdoe-google-id", AuthProvider.GOOGLE);
		assertNull(account.get("CREATEDBY"));
		assertNull(account.get("CREATEDBYTYPE"));
		assertEquals(Boolean.FALSE, account.get("AWAITINGFIRSTLOGIN"));
		assertNotNull(account.get("FIRSTLOGIN"));
	}

	@Test
	void addOAuthUser_fromADirectoryNamesTheAdderAndAwaitsTheFirstSignIn() throws Exception {
		assertTrue(SecurityUpdateUtils.addOAuthUser(googleSignIn("jdoe-google-id", "jdoe@test.com"),
				signedIn("admin-id", AuthProvider.MICROSOFT)));

		Map<String, Object> account = account("jdoe-google-id", AuthProvider.GOOGLE);
		assertEquals("admin-id", account.get("CREATEDBY"));
		assertEquals(AuthProvider.MICROSOFT.getLabel(), account.get("CREATEDBYTYPE"));
		assertEquals(Boolean.TRUE, account.get("AWAITINGFIRSTLOGIN"));
		assertNull(
				SecurityQueryUtils.getUserLockAndLastLoginAndLastPassReset("jdoe-google-id", AuthProvider.GOOGLE)[1]);
	}

	@Test
	void addOAuthUser_claimsOnlyAnAccountOfItsOwnLoginType() throws Exception {
		assertTrue(SecurityUpdateUtils.registerUser(signedIn("admin-id", AuthProvider.MICROSOFT), "jdoe@test.com", null,
				"jdoe@test.com", null, AuthProvider.MICROSOFT.getLabel(), null, null, null, false, false, false, null));

		// a Google login with the same email is another person
		assertTrue(SecurityUpdateUtils.addOAuthUser(googleSignIn("jdoe-google-id", "jdoe@test.com")));

		assertTrue(SecurityQueryUtils.loginExists("jdoe-google-id", AuthProvider.GOOGLE.getLabel()));
		assertEquals(Boolean.TRUE, account("jdoe@test.com", AuthProvider.MICROSOFT).get("AWAITINGFIRSTLOGIN"));
	}

	@Test
	void addOAuthUser_claimsTheAccountAfterAnAdminEditsIt() throws Exception {
		assertTrue(SecurityUpdateUtils.registerUser(signedIn("admin-id", AuthProvider.MICROSOFT), "jdoe@test.com",
				"Jane", "jdoe@test.com", null, AuthProvider.GOOGLE.getLabel(), null, null, null, false, false, false,
				null));
		// an admin gives the account a username before the person signs in
		QueryExecutionUtility.executeUpdate(securityDb, "UPDATE SMSS_USER SET USERNAME=? WHERE ID=?", ps -> {
			ps.setString(1, "jane");
			ps.setString(2, "jdoe@test.com");
		});

		AccessToken signIn = googleSignIn("jdoe-google-id", "jdoe@test.com");
		signIn.setName(null);
		assertFalse(SecurityUpdateUtils.addOAuthUser(signIn));

		assertFalse(SecurityQueryUtils.loginExists("jdoe@test.com", AuthProvider.GOOGLE.getLabel()));
		Map<String, Object> account = account("jdoe-google-id", AuthProvider.GOOGLE);
		// the account keeps what the admin set where the login brings nothing
		assertEquals("Jane", account.get("NAME"));
		assertEquals("jane", account.get("USERNAME"));
		assertEquals("admin-id", account.get("CREATEDBY"));
	}

	@Test
	void addOAuthUser_aLoginThatSignedInClaimsNoOtherAccount() throws Exception {
		// the person signed in before an admin added them again under their email
		AccessToken signIn = googleSignIn("jdoe-google-id", "jdoe@test.com");
		assertTrue(SecurityUpdateUtils.addOAuthUser(signIn));
		SecurityUpdateUtils.validateUserLogin(signIn);
		assertTrue(SecurityUpdateUtils.registerUser(signedIn("admin-id", AuthProvider.MICROSOFT), "jdoe@test.com", null,
				"jdoe@test.com", null, AuthProvider.GOOGLE.getLabel(), null, null, null, false, false, false, null));

		assertFalse(SecurityUpdateUtils.addOAuthUser(googleSignIn("jdoe-google-id", "jdoe@test.com")));

		assertEquals(1, (int) QueryExecutionUtility.queryOne(securityDb, "SELECT COUNT(*) FROM SMSS_USER WHERE ID=?",
				ps -> ps.setString(1, "jdoe-google-id"), rs -> rs.getInt(1)));
		assertEquals(Boolean.TRUE, account("jdoe@test.com", AuthProvider.GOOGLE).get("AWAITINGFIRSTLOGIN"));
	}

	@Test
	void addOAuthUser_recordsTheIdTheClaimedAccountTakes() throws Throwable {
		assertTrue(SecurityUpdateUtils.registerUser(signedIn("admin-id", AuthProvider.MICROSOFT), "jdoe@test.com", null,
				"jdoe@test.com", null, AuthProvider.GOOGLE.getLabel(), null, null, null, false, false, false, null));

		List<JsonObject> events = recordedAudit(
				() -> assertFalse(SecurityUpdateUtils.addOAuthUser(googleSignIn("jdoe-google-id", "jdoe@test.com"))));

		List<JsonObject> updates = eventsOfType(events, "USER_UPDATE");
		assertEquals(1, updates.size());
		JsonObject update = updates.get(0);
		assertEquals("jdoe-google-id", update.get("actorUserId").getAsString());
		assertEquals("jdoe-google-id", update.get("subjectUserId").getAsString());
		assertEquals("jdoe@test.com", update.get("oldValueRaw").getAsJsonObject().get("id").getAsString());
		assertEquals("jdoe-google-id", update.get("newValueRaw").getAsJsonObject().get("id").getAsString());
		// the sign in check that follows records the first sign in
		assertEquals(Boolean.TRUE, account("jdoe-google-id", AuthProvider.GOOGLE).get("AWAITINGFIRSTLOGIN"));
	}

	@Test
	void fillAwaitingFirstLogin_marksWhichAccountsAwaitTheFirstSignIn() throws Exception {
		Timestamp made = Timestamp.valueOf("2026-01-01 00:00:00");
		Timestamp later = Timestamp.valueOf("2026-02-01 00:00:00");
		String google = AuthProvider.GOOGLE.getLabel();
		String nativeType = AuthProvider.NATIVE.getLabel();
		String placeholder = "ADMIN_ADDED_USER";
		insertAccount("never", google, "Jane", "jane", made, null);
		insertAccount("signed-in", google, "Jane", "jane", made, later);
		insertAccount("from-directory", google, "Jane", "jane", made, made);
		insertAccount("placeholder", google, placeholder, placeholder, made, later);
		insertAccount("native-placeholder", nativeType, placeholder, "native-placeholder", made, later);
		insertAccount("first-admin", "", placeholder, placeholder, made, null);
		insertAccount("decided", google, "Jane", "jane", made, null);
		QueryExecutionUtility.executeUpdate(securityDb, "UPDATE SMSS_USER SET AWAITINGFIRSTLOGIN=? WHERE ID=?", ps -> {
			ps.setBoolean(1, false);
			ps.setString(2, "decided");
		});

		SecurityUpdateUtils.fillAwaitingFirstLogin(securityDb);
		// a later startup changes nothing
		SecurityUpdateUtils.fillAwaitingFirstLogin(securityDb);

		assertEquals(Boolean.TRUE, account("never", google).get("AWAITINGFIRSTLOGIN"));
		assertEquals(Boolean.FALSE, account("signed-in", google).get("AWAITINGFIRSTLOGIN"));
		assertEquals(Boolean.TRUE, account("from-directory", google).get("AWAITINGFIRSTLOGIN"));
		assertEquals(Boolean.TRUE, account("placeholder", google).get("AWAITINGFIRSTLOGIN"));
		assertEquals(Boolean.FALSE, account("native-placeholder", nativeType).get("AWAITINGFIRSTLOGIN"));
		assertEquals(Boolean.TRUE, account("first-admin", "").get("AWAITINGFIRSTLOGIN"));
		assertEquals(Boolean.FALSE, account("decided", google).get("AWAITINGFIRSTLOGIN"));
		// the placeholder is cleared, and real names stay
		assertNull(account("placeholder", google).get("NAME"));
		assertNull(account("placeholder", google).get("USERNAME"));
		assertNull(account("native-placeholder", nativeType).get("NAME"));
		assertEquals("native-placeholder", account("native-placeholder", nativeType).get("USERNAME"));
		assertNull(account("first-admin", "").get("NAME"));
		assertEquals("Jane", account("signed-in", google).get("NAME"));
	}

	@Test
	void loginExists_accountWithNoLoginTypeHoldsForAnyLoginType() {
		assertTrue(SecurityUpdateUtils.registerInitialAdmin("first-admin"));
		assertTrue(SecurityQueryUtils.loginExists("first-admin", AuthProvider.MICROSOFT.getLabel()));
		assertTrue(SecurityQueryUtils.loginExists("first-admin", null));
		assertFalse(SecurityQueryUtils.loginExists("someone-else", AuthProvider.MICROSOFT.getLabel()));
	}

	/**
	 * A sign in with one login, with only an id.
	 */
	private static AccessToken login(String id, AuthProvider provider) {
		AccessToken token = new AccessToken();
		token.setProvider(provider);
		token.setId(id);
		return token;
	}

	/**
	 * A person signed in with one login, with only an id.
	 */
	private static User signedIn(String id, AuthProvider provider) {
		User user = new User();
		user.setAccessToken(login(id, provider));
		return user;
	}

	/**
	 * The login types of the accounts an id has, an account kept with no login type
	 * as empty text.
	 */
	private List<String> loginTypes(String id) throws Exception {
		return QueryExecutionUtility.queryList(securityDb, "SELECT TYPE FROM SMSS_USER WHERE ID=? ORDER BY TYPE",
				ps -> ps.setString(1, id), rs -> rs.getString(1));
	}

	/**
	 * The account of an id and login type: its name, username, creator, whether it
	 * awaits its first sign in, and when it was first signed in to.
	 */
	private Map<String, Object> account(String id, AuthProvider provider) throws Exception {
		return account(id, provider.getLabel());
	}

	/**
	 * The account of an id and login type, the type as stored.
	 */
	private Map<String, Object> account(String id, String type) throws Exception {
		return QueryExecutionUtility.queryOne(securityDb,
				"SELECT NAME, USERNAME, CREATEDBY, CREATEDBYTYPE, AWAITINGFIRSTLOGIN, FIRSTLOGIN FROM SMSS_USER "
						+ "WHERE ID=? AND TYPE=?",
				ps -> {
					ps.setString(1, id);
					ps.setString(2, type);
				}, rs -> {
					Map<String, Object> account = new HashMap<>();
					account.put("NAME", rs.getString(1));
					account.put("USERNAME", rs.getString(2));
					account.put("CREATEDBY", rs.getString(3));
					account.put("CREATEDBYTYPE", rs.getString(4));
					boolean awaiting = rs.getBoolean(5);
					account.put("AWAITINGFIRSTLOGIN", rs.wasNull() ? null : awaiting);
					account.put("FIRSTLOGIN", rs.getTimestamp(6));
					return account;
				});
	}

	/**
	 * Adds an account with no first sign in state, as accounts made before it was
	 * kept have.
	 */
	private void insertAccount(String id, String type, String name, String username, Timestamp made,
			Timestamp lastLogin) throws Exception {
		QueryExecutionUtility.executeUpdate(securityDb,
				"INSERT INTO SMSS_USER (ID, TYPE, NAME, USERNAME, DATECREATED, LASTLOGIN) VALUES (?,?,?,?,?,?)", ps -> {
					ps.setString(1, id);
					ps.setString(2, type);
					ps.setString(3, name);
					ps.setString(4, username);
					ps.setTimestamp(5, made);
					ps.setTimestamp(6, lastLogin);
				});
	}

	/**
	 * The audit events the work records, as the audit trail would serialize them.
	 */
	private static List<JsonObject> recordedAudit(Executable work) throws Throwable {
		List<JsonObject> events = new ArrayList<>();
		try (var audit = mockStatic(UserAuditTrailUtils.class)) {
			audit.when(() -> UserAuditTrailUtils.recordEvent(any())).thenAnswer(call -> {
				events.add(
						ProjectPermissionAuditUnitTests.AUDIT_JSON.toJsonTree(call.getArgument(0)).getAsJsonObject());
				return null;
			});
			work.execute();
		}
		return events;
	}

	/**
	 * The events of one type, in the order they were recorded.
	 */
	private static List<JsonObject> eventsOfType(List<JsonObject> events, String eventType) {
		return events.stream().filter(event -> eventType.equals(event.get("eventType").getAsString())).toList();
	}

	private static AccessToken googleSignIn(String id, String email) {
		AccessToken at = new AccessToken();
		at.setProvider(AuthProvider.GOOGLE);
		at.setId(id);
		at.setName("Jane Doe");
		at.setEmail(email);
		return at;
	}

	private static ModelUsageLimit tokensADay(long amount) {
		return ModelUsageLimit
				.of(List.of(new ModelUsageLimitRule(Metric.TOKENS, amount, Window.DAY, Counts.EACH_PERSON)));
	}

}
