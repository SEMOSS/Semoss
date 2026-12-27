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
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.PasswordRequirements;
import prerna.auth.User;
import prerna.engine.api.IRDBMSEngine;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

public class SecurityNativeUserUtilsUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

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
		// This is here to clean up after a specific test
		InternalUtility.setDIHelperProperty(Constants.MAX_USER_LIMIT, "1000");
	}

	///
	/// AddNativeUser
	///
	@Test
	void testAddNativeUser_Successful() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");

		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));

		assertEquals("testid", SecurityNativeUserUtils.getUserId("testid"));
	}

	@Test
	void testAddNativeUser_anIdWithANativeAccountAddsNothing() throws Exception {
		User user = UnitTestSecurityAuthUtils.doCreateUser("test", "Test Name", "test", "test@test.com", true);
		AccessToken newAt = AccessToken.copyToken(user.getAccessToken(AuthProvider.NATIVE));
		newAt.setEmail("newEmail@test.com");
		newAt.setUsername("newId");

		assertFalse(SecurityNativeUserUtils.addNativeUser(newAt, "Test123!"));

		assertEquals(1, (int) QueryExecutionUtility.queryOne(securityDb, "SELECT COUNT(*) FROM SMSS_USER WHERE ID=?",
				ps -> ps.setString(1, "test"), rs -> rs.getInt(1)));
		assertNull(SecurityNativeUserUtils.getUserId("newId"));
	}

	@Test
	void testAddNativeUser_OverLimitOfUsers() {
		InternalUtility.setDIHelperProperty(Constants.MAX_USER_LIMIT, "1");
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		SecurityNativeUserUtils.addNativeUser(newUser, "Test123!");
		AccessToken newUser2 = UnitTestSecurityAuthUtils.createAccessToken("test");

		SemossPixelException e = assertThrows(SemossPixelException.class,
				() -> SecurityNativeUserUtils.addNativeUser(newUser2, "Test123!"));

		assertEquals("User limit exceeded the max value of 1", e.getMessage());
	}

	@Test
	void testAddNativeUser_historyFailureSavesNoUser() throws Exception {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		UnitTestFailingTrigger.install(securityDb, "TEST_REFUSE_HISTORY", "INSERT", "PASSWORD_HISTORY");
		try {
			// the password history is saved after the user row, in the same transaction
			assertFalse(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));
		} finally {
			UnitTestFailingTrigger.drop(securityDb, "TEST_REFUSE_HISTORY");
		}

		assertFalse(SecurityQueryUtils.loginExists("testid", AuthProvider.NATIVE.getLabel()));
		assertTrue(storedPasswords("testid").isEmpty());
	}

	@Test
	void testAddNativeUser_takesOverAnAccountAnAdminAddedWithNoPassword() throws Exception {
		addAccountWithNoPasswordAndEngineAccess("jdoe@test.com", "engine1");

		assertTrue(SecurityNativeUserUtils.addNativeUser(signUp("jdoe", "jdoe@test.com"), "Test123!"));

		assertTrue(SecurityQueryUtils.loginExists("jdoe", AuthProvider.NATIVE.getLabel()));
		assertFalse(SecurityQueryUtils.loginExists("jdoe@test.com", null));
		assertEquals(List.of("jdoe"), engineUserIds("engine1"));
		assertEquals(1, storedPasswords("jdoe").size());
		// signing up is not signing in
		assertTrue(awaitsFirstLogin("jdoe"));
	}

	@Test
	void testAddNativeUser_leavesAnAccountAnAdminSetAPasswordFor() throws Exception {
		assertTrue(SecurityUpdateUtils.registerUser(null, "jdoe@test.com", null, null, "Initial123!",
				AuthProvider.NATIVE.getLabel(), null, null, null, false, false, false, null));
		grantEngineAccess("jdoe@test.com", "engine1");

		// the person signs in with the password the admin set; a sign up under
		// their email is another account
		assertTrue(SecurityNativeUserUtils.addNativeUser(signUp("jdoe", "jdoe@test.com"), "Test123!"));

		assertTrue(SecurityQueryUtils.loginExists("jdoe", AuthProvider.NATIVE.getLabel()));
		assertTrue(SecurityQueryUtils.loginExists("jdoe@test.com", AuthProvider.NATIVE.getLabel()));
		assertEquals(List.of("jdoe@test.com"), engineUserIds("engine1"));
		assertTrue(SecurityNativeUserUtils.logIn("jdoe@test.com", "Initial123!"));
	}

	@Test
	void testAddNativeUser_takesOverTheFirstAdminsAccount() throws Exception {
		assertTrue(SecurityUpdateUtils.registerInitialAdmin("jdoe@test.com"));

		assertTrue(SecurityNativeUserUtils.addNativeUser(signUp("jdoe", "jdoe@test.com"), "Test123!"));

		assertTrue(SecurityQueryUtils.loginExists("jdoe", AuthProvider.NATIVE.getLabel()));
		assertFalse(SecurityQueryUtils.loginExists("jdoe@test.com", null));
		boolean admin = QueryExecutionUtility.queryOne(securityDb, "SELECT ADMIN FROM SMSS_USER WHERE ID=? AND TYPE=?",
				ps -> {
					ps.setString(1, "jdoe");
					ps.setString(2, AuthProvider.NATIVE.getLabel());
				}, rs -> rs.getBoolean(1));
		assertTrue(admin);
	}

	@Test
	void testAddNativeUser_adminAddedUserKeepsTheRowAndPermissionsWhenTheHistoryFails() throws Exception {
		addAccountWithNoPasswordAndEngineAccess("jdoe@test.com", "engine1");
		UnitTestFailingTrigger.install(securityDb, "TEST_REFUSE_HISTORY", "INSERT", "PASSWORD_HISTORY");
		try {
			// the row and the permissions move before the password history is saved
			assertFalse(SecurityNativeUserUtils.addNativeUser(signUp("jdoe", "jdoe@test.com"), "Test123!"));
		} finally {
			UnitTestFailingTrigger.drop(securityDb, "TEST_REFUSE_HISTORY");
		}

		assertFalse(SecurityQueryUtils.loginExists("jdoe", AuthProvider.NATIVE.getLabel()));
		assertTrue(SecurityQueryUtils.loginExists("jdoe@test.com", AuthProvider.NATIVE.getLabel()));
		assertTrue(awaitsFirstLogin("jdoe@test.com"));
		assertEquals(List.of("jdoe@test.com"), engineUserIds("engine1"));
	}

	/**
	 * Adds a native account with no password that awaits its first sign in, with
	 * the person's email as the id, as an admin could add one before an initial
	 * password was required, with access to an engine.
	 */
	private void addAccountWithNoPasswordAndEngineAccess(String email, String engineId) throws Exception {
		QueryExecutionUtility.executeUpdate(securityDb,
				"INSERT INTO SMSS_USER (ID, USERNAME, TYPE, PASSWORD, SALT, AWAITINGFIRSTLOGIN) VALUES (?,?,?,?,?,?)",
				ps -> {
					ps.setString(1, email);
					ps.setString(2, email);
					ps.setString(3, AuthProvider.NATIVE.getLabel());
					ps.setString(4, "");
					ps.setString(5, "");
					ps.setBoolean(6, true);
				});
		grantEngineAccess(email, engineId);
	}

	/**
	 * Gives a native user access to an engine.
	 */
	private void grantEngineAccess(String userId, String engineId) throws Exception {
		QueryExecutionUtility.executeUpdate(securityDb,
				"INSERT INTO ENGINEPERMISSION (USERID, TYPE, PERMISSION, ENGINEID) VALUES (?,?,?,?)", ps -> {
					ps.setString(1, userId);
					ps.setString(2, AuthProvider.NATIVE.getLabel());
					ps.setInt(3, 3);
					ps.setString(4, engineId);
				});
	}

	/**
	 * Whether the native account of an id awaits its first sign in.
	 */
	private boolean awaitsFirstLogin(String id) throws Exception {
		return QueryExecutionUtility.queryOne(securityDb,
				"SELECT AWAITINGFIRSTLOGIN FROM SMSS_USER WHERE ID=? AND TYPE=?", ps -> {
					ps.setString(1, id);
					ps.setString(2, AuthProvider.NATIVE.getLabel());
				}, rs -> rs.getBoolean(1));
	}

	/**
	 * A native sign up with the email an admin added the person under.
	 */
	private static AccessToken signUp(String id, String email) {
		AccessToken token = new AccessToken();
		token.setProvider(AuthProvider.NATIVE);
		token.setId(id);
		token.setUsername(id);
		token.setName("Jane Doe");
		token.setEmail(email);
		return token;
	}

	/**
	 * @return the ids of the people with a row on the engine
	 */
	private List<String> engineUserIds(String engineId) throws Exception {
		return QueryExecutionUtility.queryList(securityDb, "SELECT USERID FROM ENGINEPERMISSION WHERE ENGINEID=?",
				ps -> ps.setString(1, engineId), rs -> rs.getString(1));
	}

	///
	/// storeUserPasswords
	///
	@Test
	void testStoreUserPasswords_Successful() throws Exception {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		SecurityNativeUserUtils.addNativeUser(newUser, "Test123!");

		Timestamp ts = Timestamp.valueOf(LocalDateTime.now());
		storePassword(newUser.getId(), newUser.getProvider().toString(), "hashed", "salt", ts);
	}

	@Test
	void testStoreUserPasswords_DeleteOldPasswords() throws Exception {
		PasswordRequirements requirements = PasswordRequirements.getInstance();
		int reuseCount = requirements.getPassReuseCount();
		requirements.setPassReuseCount(3);
		try {
			AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
			SecurityNativeUserUtils.addNativeUser(newUser, "Test123!");

			// each newer than the password the user was added with
			for (int i = 0; i < 5; i++) {
				Timestamp ts = Timestamp.valueOf(LocalDateTime.of(2100, 1, 1, 0, i));
				storePassword(newUser.getId(), newUser.getProvider().toString(), "hashed" + i, "salt", ts);
			}

			// the newest three are kept
			assertEquals(List.of("hashed2", "hashed3", "hashed4"), storedPasswords(newUser.getId()));
		} finally {
			requirements.setPassReuseCount(reuseCount);
		}
	}

	@Test
	void testStoreUserPasswords_pruneFailureRollsBackTheNewPassword() throws Exception {
		PasswordRequirements requirements = PasswordRequirements.getInstance();
		int reuseCount = requirements.getPassReuseCount();
		requirements.setPassReuseCount(1);
		try {
			AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
			assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));
			List<String> before = storedPasswords(newUser.getId());
			assertEquals(1, before.size());

			UnitTestFailingTrigger.install(securityDb, "TEST_REFUSE_HISTORY_DELETE", "DELETE", "PASSWORD_HISTORY");
			try {
				// the older password is deleted after the new one is stored
				assertThrows(SQLException.class, () -> storePassword(newUser.getId(), newUser.getProvider().toString(),
						"hashed", "salt", Timestamp.valueOf(LocalDateTime.of(2100, 1, 1, 0, 0))));
			} finally {
				UnitTestFailingTrigger.drop(securityDb, "TEST_REFUSE_HISTORY_DELETE");
			}

			assertEquals(before, storedPasswords(newUser.getId()));
		} finally {
			requirements.setPassReuseCount(reuseCount);
		}
	}

	/**
	 * Stores a password in the user's history in one write, with the password reuse
	 * rule read first, as a password change does.
	 *
	 * @param userId       the user id
	 * @param type         the user's login type
	 * @param hashPassword the hashed password
	 * @param salt         the password's salt
	 * @param timestamp    when the password was set
	 * @throws Exception when the history cannot be saved, in which case nothing is
	 *                   saved
	 */
	private void storePassword(String userId, String type, String hashPassword, String salt, Timestamp timestamp)
			throws Exception {
		int passReuseCount = PasswordRequirements.getInstance().getPassReuseCount();
		QueryExecutionUtility.write(securityDb, connection -> {
			SecurityNativeUserUtils.storeUserPassword(connection, userId, type, hashPassword, salt, timestamp,
					passReuseCount);
			return null;
		});
	}

	/**
	 * @return the user's stored passwords, oldest first
	 */
	private List<String> storedPasswords(String userId) throws Exception {
		return QueryExecutionUtility.queryList(securityDb,
				"SELECT PASSWORD FROM PASSWORD_HISTORY WHERE USERID=? ORDER BY DATE_ADDED",
				ps -> ps.setString(1, userId), rs -> rs.getString(1));
	}

	///
	/// valid information
	///
	@Test
	void testValidInformation_Successful() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		newUser.setPhone("5555555555");
		SecurityNativeUserUtils.validInformation(newUser, "Test123!", true);
	}

	@Test
	void testValidInformation_PhoneInvalid() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		newUser.setPhone("not a number");
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityNativeUserUtils.validInformation(newUser, "Test123!", true));
		assertEquals("Phone number not a number contains invalid characters. ", e.getMessage());
	}

	@Test
	void testValidInformation_passwordInvalid() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityNativeUserUtils.validInformation(newUser, "bad", true));
		assertEquals("Password must be at least 8 characters in length."
				+ "\nPassword must have atleast one uppercase character."
				+ "\nPassword must have atleast one special character among [!,@,#,$,%,^,&,*]", e.getMessage());
	}

	@Test
	void testValidInformation_emailInvalid() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		newUser.setEmail("not a email");
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityNativeUserUtils.validInformation(newUser, "Test123!", true));
		assertEquals("not a email is not a valid email address. ", e.getMessage());
	}

	@Test
	void testValidInformation_usernameInvalid() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		newUser.setUsername("");
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityNativeUserUtils.validInformation(newUser, "Test123!", true));
		assertEquals("Username cannot be empty. ", e.getMessage());
	}

	///
	/// log in
	///

	@Test
	void testLogin_successful() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));

		assertTrue(SecurityNativeUserUtils.logIn("testid", "Test123!"));
	}

	@Test
	void testLogin_failed() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));

		// wrong password
		assertFalse(SecurityNativeUserUtils.logIn("testid", "wrong"));
		// wrong username
		assertFalse(SecurityNativeUserUtils.logIn("wrong", "Test123!"));
		// wrong both
		assertFalse(SecurityNativeUserUtils.logIn("wrong", "wrong"));
	}

	///
	/// GetUsernameById
	///

	@Test
	void testGetUsernameByuserId_Successful() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));

		assertEquals("testname", SecurityNativeUserUtils.getUsernameByUserId(newUser.getId()));
	}

	@Test
	void testGetUsernameByuserId_Failed() {
		assertNull(SecurityNativeUserUtils.getUsernameByUserId("wrong"));
	}

	///
	/// GetUserId
	///

	@Test
	void testGetUserId_Successful() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));

		assertEquals("testid", SecurityNativeUserUtils.getUserId(newUser.getUsername()));
	}

	@Test
	void testGetUserId_Failed() {
		assertNull(SecurityNativeUserUtils.getUserId("wrong"));
	}

	///
	/// getUserEmail
	///

	@Test
	void testGetUserEmail_Successful() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));

		assertEquals("test@test.com", SecurityNativeUserUtils.getUserEmail(newUser.getUsername()));
	}

	@Test
	void testGetUserEmail_Failed() {
		assertNull(SecurityNativeUserUtils.getUserEmail("wrong"));
	}

	@Test
	void testGetUserEmail_isOfTheNativeUser() {
		assertTrue(
				SecurityNativeUserUtils.addNativeUser(UnitTestSecurityAuthUtils.createAccessToken("test"), "Test123!"));
		addMicrosoftUser("test");
		addMicrosoftUser("other");

		assertEquals("test@test.com", SecurityNativeUserUtils.getUserEmail("testid"));
		// a username only a Microsoft user has is not a native user's
		assertNull(SecurityNativeUserUtils.getUserEmail("otherid"));
	}

	///
	/// userEmailExists
	///

	@Test
	void testUserEmailExists_exists() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));
		assertTrue(SecurityNativeUserUtils.userEmailExists(newUser.getEmail()));
	}

	@Test
	void testUserEmailExists_notExists() {
		assertFalse(SecurityNativeUserUtils.userEmailExists("wrong@test.com"));
	}

	///
	/// getNameUser
	///
	@Test
	void testGetNameUser_getName() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));
		assertEquals("testname", SecurityNativeUserUtils.getNameUser(newUser.getUsername()));
	}

	@Test
	void testGetNameUser_isOfTheNativeUser() {
		assertTrue(
				SecurityNativeUserUtils.addNativeUser(UnitTestSecurityAuthUtils.createAccessToken("test"), "Test123!"));
		addMicrosoftUser("test");
		addMicrosoftUser("other");

		assertEquals("testname", SecurityNativeUserUtils.getNameUser("testid"));
		// a username only a Microsoft user has is not a native user's
		assertNull(SecurityNativeUserUtils.getNameUser("otherid"));
	}

	@Test
	void testGetNameUser_usernameNotFound() {
		assertNull(SecurityNativeUserUtils.getNameUser("wrong"));
	}

	///
	/// isCurrentPassword
	///

	@Test
	void testIsCurrentPassword_isCurrent() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));
		assertTrue(SecurityNativeUserUtils.isCurrentPassword(newUser.getId(), newUser.getProvider(), "Test123!"));
	}

	@Test
	void testIsCurrentPassword_notCurrent() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));
		assertFalse(SecurityNativeUserUtils.isCurrentPassword(newUser.getId(), newUser.getProvider(), "wrong"));
	}

	@Test
	void testIsCurrentPassword_noAccount() {
		assertFalse(SecurityNativeUserUtils.isCurrentPassword("nobody", AuthProvider.NATIVE, "Test123!"));
	}

	///
	/// isPreviousPassword
	///

	@Test
	void testIsPreviousPassword_isPrevious() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));

		assertTrue(SecurityNativeUserUtils.isPreviousPassword(newUser.getId(), newUser.getProvider(), "Test123!"));
	}

	@Test
	void testIsPreviousPassword_notPrevious() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));
		assertFalse(SecurityNativeUserUtils.isPreviousPassword(newUser.getId(), newUser.getProvider(), "wrong"));
	}

	@Test
	void testIsPreviousPassword_onlyTheNewestPasswordsCount() throws Exception {
		PasswordRequirements requirements = PasswordRequirements.getInstance();
		int reuseCount = requirements.getPassReuseCount();
		requirements.setPassReuseCount(2);
		try {
			AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
			assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));
			String salt = AbstractSecurityUtils.generateSalt();
			storePassword(newUser.getId(), newUser.getProvider().toString(),
					AbstractSecurityUtils.hash("Other123!", salt), salt,
					Timestamp.valueOf(LocalDateTime.of(2100, 1, 1, 0, 0)));

			// the history now holds more passwords than the rule covers
			requirements.setPassReuseCount(1);
			assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
				assertTrue(SecurityNativeUserUtils.isPreviousPassword(newUser.getId(), newUser.getProvider(),
						"Other123!"));
				assertFalse(
						SecurityNativeUserUtils.isPreviousPassword(newUser.getId(), newUser.getProvider(), "Test123!"));
			});
		} finally {
			requirements.setPassReuseCount(reuseCount);
		}
	}

	@Test
	void testIsPreviousPassword_reuseAllowed() throws Exception {
		PasswordRequirements requirements = PasswordRequirements.getInstance();
		int reuseCount = requirements.getPassReuseCount();
		requirements.setPassReuseCount(0);
		try {
			AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
			assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));
			assertTimeoutPreemptively(Duration.ofSeconds(10), () -> assertFalse(
					SecurityNativeUserUtils.isPreviousPassword(newUser.getId(), newUser.getProvider(), "Test123!")));
		} finally {
			requirements.setPassReuseCount(reuseCount);
		}
	}

	///
	/// performPasswordReset
	///

	@Test
	void testPerformResetPassword_Successful() throws Exception {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));

		assertEquals("testid", SecurityNativeUserUtils.performResetPassword(newUser.getId(), "NewTest123!"));

		assertTrue(SecurityNativeUserUtils.logIn(newUser.getUsername(), "NewTest123!"));
	}

	@Test
	void testPerformResetPassword_leavesTheSameIdOfAnotherLoginTypeAsItIs() throws Exception {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));
		addMicrosoftUser("test");

		SecurityNativeUserUtils.performResetPassword(newUser.getId(), "NewTest123!");

		assertTrue(SecurityNativeUserUtils.logIn(newUser.getUsername(), "NewTest123!"));
		// the Microsoft account has no password of its own, and still has none
		assertEquals(1, (int) QueryExecutionUtility.queryOne(securityDb,
				"SELECT COUNT(*) FROM SMSS_USER WHERE ID=? AND TYPE=? AND PASSWORD IS NULL AND SALT IS NULL", ps -> {
					ps.setString(1, newUser.getId());
					ps.setString(2, AuthProvider.MICROSOFT.getLabel());
				}, rs -> rs.getInt(1)));
	}

	@Test
	void testPerformResetPassword_notValid() {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityNativeUserUtils.performResetPassword(newUser.getId(), "Bad55555"));
		assertEquals("Password must have atleast one special character among [!,@,#,$,%,^,&,*]", e.getMessage());

		// old still works, because new was invalid
		assertTrue(SecurityNativeUserUtils.logIn(newUser.getUsername(), "Test123!"));

		// new does not work since not valid
		assertFalse(SecurityNativeUserUtils.logIn(newUser.getUsername(), "Bad55555"));
	}

	@Test
	void testPerformResetPassword_historyFailureKeepsTheOldPassword() throws Exception {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));
		UnitTestFailingTrigger.install(securityDb, "TEST_REFUSE_HISTORY", "INSERT", "PASSWORD_HISTORY");
		try {
			// the password history is saved after the new password, in the same
			// transaction
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
					() -> SecurityNativeUserUtils.performResetPassword(newUser.getId(), "NewTest123!"));
			assertEquals("Unable to reset the password", e.getMessage());
		} finally {
			UnitTestFailingTrigger.drop(securityDb, "TEST_REFUSE_HISTORY");
		}

		assertTrue(SecurityNativeUserUtils.logIn(newUser.getUsername(), "Test123!"));
		assertFalse(SecurityNativeUserUtils.logIn(newUser.getUsername(), "NewTest123!"));
		assertEquals(1, storedPasswords(newUser.getId()).size());
	}

	@Test
	void testPerformResetPassword_storesTheNewPasswordInTheHistory() throws Exception {
		AccessToken newUser = UnitTestSecurityAuthUtils.createAccessToken("test");
		assertTrue(SecurityNativeUserUtils.addNativeUser(newUser, "Test123!"));

		SecurityNativeUserUtils.performResetPassword(newUser.getId(), "NewTest123!");

		assertEquals(2, storedPasswords(newUser.getId()).size());
		assertTrue(SecurityNativeUserUtils.isPreviousPassword(newUser.getId(), AuthProvider.NATIVE, "NewTest123!"));
	}

	/**
	 * Adds a person who signs in with Microsoft and has the id and username
	 * {@link UnitTestSecurityAuthUtils#createAccessToken} gives the native user
	 * with the same prefix, with another name and email. A native user with that
	 * username is added first, since a native user cannot take a username someone
	 * already has.
	 *
	 * @param prefix the start of the id and username, such as {@code test}
	 */
	private static void addMicrosoftUser(String prefix) {
		AccessToken microsoft = UnitTestSecurityAuthUtils.createAccessToken(prefix);
		microsoft.setProvider(AuthProvider.MICROSOFT);
		microsoft.setName("Microsoft Name of " + prefix);
		microsoft.setEmail("microsoft." + prefix + "@test.com");
		assertTrue(SecurityUpdateUtils.addOAuthUser(microsoft));
	}
}
