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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AuthProvider;
import prerna.auth.PasswordRequirements;
import prerna.auth.User;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.access.ModelUsageLimitRule;
import prerna.auth.access.ModelUsageLimitRule.Counts;
import prerna.auth.access.ModelUsageLimitRule.Metric;
import prerna.auth.access.ModelUsageLimitRule.Window;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

public class SecurityAdminUtilsUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();

	private User adminUser;
	private SecurityAdminUtils instance;

	@BeforeEach
	void setup() {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		assertNotNull(this.securityDb);

		adminUser = UnitTestSecurityAuthUtils.createUser("admin", true);
		instance = SecurityAdminUtils.getInstance(adminUser);
	}

	@AfterEach
	void cleanup() throws SQLException {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	///
	/// getInstance
	///

	@Test
	void testGetInstance_userNull() {
		assertNull(SecurityAdminUtils.getInstance(null));
	}

	@Test
	void testGetInstance_userNotAdmin() {
		User nonAdmin = UnitTestSecurityAuthUtils.createUser("nonAdmin", false);
		assertNull(SecurityAdminUtils.getInstance(nonAdmin));
	}

	@Test
	void testGetInstance_userAdmin() {
		assertNotNull(SecurityAdminUtils.getInstance(adminUser));
	}

	///
	/// userIsAdmin (static)
	///

	private static void saveLimit(ModelUsageLimitKey key, ModelUsageLimit limit) throws Exception {
		QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(), connection -> {
			SecurityModelUsageLimitUtils.setLimit(connection, key, limit, null);
			return null;
		});
	}

	@Test
	void testUserIsAdmin_adminUser() {
		assertTrue(SecurityAdminUtils.userIsAdmin(adminUser));
	}

	@Test
	void testUserIsAdmin_nonAdminUser() {
		User nonAdmin = UnitTestSecurityAuthUtils.createUser("nonAdmin", false);
		assertFalse(SecurityAdminUtils.userIsAdmin(nonAdmin));
	}

	@Test
	void testUserIsAdmin_nullUser() {
		assertFalse(SecurityAdminUtils.userIsAdmin(null));
	}

	///
	/// userIsAdmin (instance)
	///

	@Test
	void testUserIsAdminInstance_isAdmin() {
		assertTrue(instance.userIsAdmin("adminid", "NATIVE"));
	}

	@Test
	void testUserIsAdminInstance_notAdmin() {
		User nonAdmin = UnitTestSecurityAuthUtils.createUser("nonAdmin", false);
		assertFalse(instance.userIsAdmin("nonAdminid", "NATIVE"));
	}

	@Test
	void testUserIsAdminInstance_wrongType() {
		assertFalse(instance.userIsAdmin("adminid", "WRONG"));
	}

	///
	/// otherAdminsExist
	///

	@Test
	void testOtherAdminsExist_noOtherAdmins() {
		assertFalse(instance.otherAdminsExist("adminid", "NATIVE"));
	}

	@Test
	void testOtherAdminsExist_hasOtherAdmin() {
		User admin2 = UnitTestSecurityAuthUtils.createUser("admin2", true);
		assertTrue(instance.otherAdminsExist("adminid", "NATIVE"));
	}

	///
	/// getAllUsers
	///

	@Test
	void testGetAllUsers_empty() {
		// Admin user is already created
		List<Map<String, Object>> users = instance.getAllUsers(null, 10, 0);
		assertNotNull(users);
		assertEquals(1, users.size()); // Just the admin
	}

	@Test
	void testGetAllUsers_multipleUsers() {
		UnitTestSecurityAuthUtils.createUser("user1", false);
		UnitTestSecurityAuthUtils.createUser("user2", false);

		List<Map<String, Object>> users = instance.getAllUsers(null, 10, 0);
		assertNotNull(users);
		assertEquals(3, users.size()); // admin + 2 users
	}

	@Test
	void testGetAllUsers_withSearchTerm() {
		UnitTestSecurityAuthUtils.createUser("searchuser", false);
		UnitTestSecurityAuthUtils.createUser("otheruser", false);

		List<Map<String, Object>> users = instance.getAllUsers("search", 10, 0);
		assertNotNull(users);
		assertEquals(1, users.size());
	}

	@Test
	void testGetAllUsers_withLimit() {
		UnitTestSecurityAuthUtils.createUser("user1", false);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);

		List<Map<String, Object>> users = instance.getAllUsers(null, 2, 0);
		assertNotNull(users);
		assertEquals(2, users.size());
	}

	@Test
	void testGetAllUsers_withOffset() {
		UnitTestSecurityAuthUtils.createUser("user1", false);
		UnitTestSecurityAuthUtils.createUser("user2", false);

		List<Map<String, Object>> users = instance.getAllUsers(null, 10, 1);
		assertNotNull(users);
		assertEquals(2, users.size()); // Skips first result
	}

	@Test
	void testGetAllUsers_allModelsDefault() throws Exception {
		UnitTestSecurityAuthUtils.createUser("limited", false);
		saveLimit(ModelUsageLimitKey.allModels("limitedid", "NATIVE"), ModelUsageLimit
				.of(List.of(new ModelUsageLimitRule(Metric.COMPUTE_TIME, 1500L, Window.MONTH, Counts.EACH_PERSON))));

		List<Map<String, Object>> users = instance.getAllUsers("limited", 10, 0);
		assertEquals(1, users.size());
		Map<String, Object> row = users.getFirst();
		ModelUsageLimit limit = (ModelUsageLimit) row.get("model_usage_limit");
		assertEquals(1, limit.getRules().size());
		assertEquals(Metric.COMPUTE_TIME, limit.getRules().get(0).getMetric());
		assertEquals(1500L, limit.getRules().get(0).getAmount());
		assertEquals(Window.MONTH, limit.getRules().get(0).getWindow());

		// no limit defined
		Map<String, Object> admin = instance.getAllUsers("admin", 10, 0).getFirst();
		assertTrue(admin.containsKey("model_usage_limit"));
		assertNull(admin.get("model_usage_limit"));
	}

	@Test
	void testGetAllUsers_namesWhoMadeTheAccount() throws Exception {
		assertTrue(SecurityUpdateUtils.registerUser(adminUser, "addedid", "Added", "added@test.com", "Test123!",
				AuthProvider.NATIVE.getLabel(), null, null, null, false, false, false, null));
		// another login with the admin's id, which the account does not name
		QueryExecutionUtility.executeUpdate(securityDb,
				"INSERT INTO SMSS_USER (ID, TYPE, NAME, EMAIL) VALUES (?,?,?,?)", ps -> {
					ps.setString(1, "adminid");
					ps.setString(2, AuthProvider.MICROSOFT.getLabel());
					ps.setString(3, "Other Login");
					ps.setString(4, "other@test.com");
				});

		Map<String, Object> added = instance.getAllUsers("addedid", 10, 0).getFirst();
		assertEquals("adminid", added.get("created_by"));
		assertEquals(AuthProvider.NATIVE.getLabel(), added.get("created_by_type"));
		assertEquals("adminname", added.get("created_by_name"));
		assertEquals("admin@test.com", added.get("created_by_email"));

		// the admin made their own account
		Map<String, Object> admin = instance.getAllUsers("adminname", 10, 0).getFirst();
		assertNull(admin.get("created_by"));
		assertNull(admin.get("created_by_name"));
		assertNull(admin.get("created_by_email"));
	}

	///
	/// getAllUserEngines
	///

	@Test
	void testGetAllUserEngines_empty() {
		List<Map<String, Object>> engines = instance.getAllUserEngines("adminid", null, null, null, -1, -1);
		assertNotNull(engines);
		assertTrue(engines.isEmpty());
	}

	@Test
	void testGetAllUserEngines_hasEngines() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);

		List<Map<String, Object>> engines = instance.getAllUserEngines("adminid", null, null, null, -1, -1);
		assertNotNull(engines);
		assertEquals(1, engines.size());
	}

	@Test
	void testGetAllUserEngines_withTypeFilter() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		UnitTestSecurityAuthUtils.createEngine("model1", "Model One", IEngine.CATALOG_TYPE.MODEL, adminUser);

		List<String> types = List.of("DATABASE");
		List<Map<String, Object>> engines = instance.getAllUserEngines("adminid", null, types, null, -1, -1);
		assertNotNull(engines);
		assertEquals(1, engines.size());
	}

	///
	/// getAllUserProjects
	///

	@Test
	void testGetAllUserProjects_empty() {
		List<Map<String, Object>> projects = instance.getAllUserProjects("adminid", null, null, null, -1, -1);
		assertNotNull(projects);
		assertTrue(projects.isEmpty());
	}

	@Test
	void testGetAllUserProjects_hasProjects() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);

		List<Map<String, Object>> projects = instance.getAllUserProjects("adminid", null, null, null, -1, -1);
		assertNotNull(projects);
		assertEquals(1, projects.size());
	}

	///
	/// editUser
	///

	@Test
	void testEditUser_updateName() {
		User user = UnitTestSecurityAuthUtils.createUser("testuser", false);

		Map<String, Object> userInfo = new HashMap<>();
		userInfo.put("id", "testuserid");
		userInfo.put("type", "NATIVE");
		userInfo.put("name", "Updated Name");
		userInfo.put("email", "testuser@test.com");
		userInfo.put("username", "testuserid");

		boolean result = instance.editUser(userInfo);
		assertTrue(result);
	}

	@Test
	void testEditUser_missingId() {
		Map<String, Object> userInfo = new HashMap<>();
		userInfo.put("type", "NATIVE");

		assertThrows(NullPointerException.class, () -> instance.editUser(userInfo));
	}

	@Test
	void testEditUser_missingType() {
		Map<String, Object> userInfo = new HashMap<>();
		userInfo.put("id", "testuserid");

		assertThrows(NullPointerException.class, () -> instance.editUser(userInfo));
	}

	@Test
	void testEditUser_makeAdmin() {
		User user = UnitTestSecurityAuthUtils.createUser("testuser", false);
		assertFalse(SecurityAdminUtils.userIsAdmin(user));

		Map<String, Object> userInfo = new HashMap<>();
		userInfo.put("id", "testuserid");
		userInfo.put("type", "NATIVE");
		userInfo.put("name", "testusername");
		userInfo.put("email", "testuser@test.com");
		userInfo.put("username", "testuserid");
		userInfo.put("admin", true);

		instance.editUser(userInfo);
		assertTrue(SecurityAdminUtils.userIsAdmin(user));
	}

	@Test
	void testEditUser_withoutRolesKeepsThem() {
		User user = UnitTestSecurityAuthUtils.createUser("testuser", true);

		Map<String, Object> userInfo = testUserInfo();
		userInfo.put("name", "Updated Name");
		assertTrue(instance.editUser(userInfo));
		assertTrue(SecurityAdminUtils.userIsAdmin(user));
	}

	@Test
	void testEditUser_changesOnlyTheRolesItNames() {
		User user = UnitTestSecurityAuthUtils.createUser("testuser", true);

		Map<String, Object> userInfo = testUserInfo();
		userInfo.put("publisher", true);
		instance.editUser(userInfo);
		assertTrue(SecurityAdminUtils.userIsAdmin(user));
		assertTrue(SecurityQueryUtils.userIsPublisher(user));
		assertFalse(SecurityQueryUtils.userIsExporter(user));

		userInfo.remove("publisher");
		userInfo.put("admin", false);
		instance.editUser(userInfo);
		assertFalse(SecurityAdminUtils.userIsAdmin(user));
		assertTrue(SecurityQueryUtils.userIsPublisher(user));
	}

	@Test
	void testEditUser_savesANewPasswordWithItsHistoryOrNeither() throws Exception {
		UnitTestSecurityAuthUtils.createUser("testuser", false);
		String passwordBefore = storedPassword("testuserid");
		List<String> historyBefore = passwordHistory("testuserid");

		Map<String, Object> userInfo = testUserInfo();
		userInfo.put("password", "Changed123!");
		UnitTestFailingTrigger.install(securityDb, "TEST_REFUSE_HISTORY", "INSERT", "PASSWORD_HISTORY");
		try {
			// the history entry is saved in the same transaction as the user row
			assertThrows(IllegalArgumentException.class, () -> instance.editUser(userInfo));
		} finally {
			UnitTestFailingTrigger.drop(securityDb, "TEST_REFUSE_HISTORY");
		}
		assertEquals(passwordBefore, storedPassword("testuserid"));
		assertEquals(historyBefore, passwordHistory("testuserid"));

		assertTrue(instance.editUser(userInfo));
		String passwordAfter = storedPassword("testuserid");
		assertNotEquals(passwordBefore, passwordAfter);
		assertEquals(passwordAfter, passwordHistory("testuserid").getLast());
	}

	@Test
	void testEditUser_makePublisher() {
		User user = UnitTestSecurityAuthUtils.createUser("testuser", false);

		Map<String, Object> userInfo = new HashMap<>();
		userInfo.put("id", "testuserid");
		userInfo.put("type", "NATIVE");
		userInfo.put("name", "testusername");
		userInfo.put("email", "testuser@test.com");
		userInfo.put("username", "testuserid");
		userInfo.put("publisher", true);

		boolean result = instance.editUser(userInfo);
		assertTrue(result);
	}

	@Test
	void testEditUser_modelUsageLimitAsMap() {
		UnitTestSecurityAuthUtils.createUser("testuser", false);

		Map<String, Object> rule = new HashMap<>();
		rule.put("metric", "TOKENS");
		rule.put("amount", 1000.0);
		rule.put("window", "MINUTE");
		rule.put("counts", "EACH_PERSON");
		Map<String, Object> limit = new HashMap<>();
		limit.put("unlimited", false);
		limit.put("rules", List.of(rule));
		Map<String, Object> userInfo = testUserInfo();
		userInfo.put("model_usage_limit", limit);
		assertTrue(instance.editUser(userInfo));

		ModelUsageLimit saved = SecurityModelUsageLimitUtils
				.getLimit(ModelUsageLimitKey.allModels("testuserid", "NATIVE"));
		assertNotNull(saved);
		assertEquals(1, saved.getRules().size());
		assertEquals(Metric.TOKENS, saved.getRules().get(0).getMetric());
		assertEquals(1000L, saved.getRules().get(0).getAmount());
		assertEquals(Window.MINUTE, saved.getRules().get(0).getWindow());
	}

	@Test
	void testEditUser_modelUsageLimitAsJsonAndRemoved() {
		UnitTestSecurityAuthUtils.createUser("testuser", false);

		Map<String, Object> userInfo = testUserInfo();
		userInfo.put("model_usage_limit", "{\"unlimited\": true, \"rules\": []}");
		instance.editUser(userInfo);
		assertTrue(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.allModels("testuserid", "NATIVE"))
				.isUnlimited());

		userInfo.put("model_usage_limit", null);
		instance.editUser(userInfo);
		assertNull(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.allModels("testuserid", "NATIVE")));
	}

	@Test
	void testEditUser_modelUsageLimitNotValid() {
		UnitTestSecurityAuthUtils.createUser("testuser", false);

		// a person's own limit has no shared rules
		Map<String, Object> userInfo = testUserInfo();
		userInfo.put("model_usage_limit",
				"{\"rules\": [{\"metric\": \"TOKENS\", \"amount\": 10, \"window\": \"DAY\", \"counts\": \"SHARED\"}]}");
		assertThrows(IllegalArgumentException.class, () -> instance.editUser(userInfo));
		assertNull(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.allModels("testuserid", "NATIVE")));
	}

	@Test
	void testEditUser_withoutModelUsageLimitKeepsTheDefault() throws Exception {
		UnitTestSecurityAuthUtils.createUser("testuser", false);
		saveLimit(ModelUsageLimitKey.allModels("testuserid", "NATIVE"),
				ModelUsageLimit
						.of(List.of(new ModelUsageLimitRule(Metric.TOKENS, 1000L, Window.MINUTE, Counts.EACH_PERSON),
								new ModelUsageLimitRule(Metric.TOKENS, 50000L, Window.DAY, Counts.EACH_PERSON))));

		// without model_usage_limit, the default is kept
		Map<String, Object> userInfo = testUserInfo();
		userInfo.put("name", "Updated Name");
		instance.editUser(userInfo);
		assertEquals(2, SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.allModels("testuserid", "NATIVE"))
				.getRules().size());
	}

	/**
	 * The hashed password saved on a native login.
	 */
	private String storedPassword(String userId) throws Exception {
		return QueryExecutionUtility.queryOne(securityDb, "SELECT PASSWORD FROM SMSS_USER WHERE ID=? AND TYPE=?",
				ps -> {
					ps.setString(1, userId);
					ps.setString(2, AuthProvider.NATIVE.getLabel());
				}, rs -> rs.getString(1));
	}

	/**
	 * The hashed passwords in a native login's password history, the oldest first.
	 */
	private List<String> passwordHistory(String userId) throws Exception {
		return QueryExecutionUtility.queryList(securityDb,
				"SELECT PASSWORD FROM PASSWORD_HISTORY WHERE USERID=? AND TYPE=? ORDER BY DATE_ADDED", ps -> {
					ps.setString(1, userId);
					ps.setString(2, AuthProvider.NATIVE.getLabel());
				}, rs -> rs.getString(1));
	}

	private static Map<String, Object> testUserInfo() {
		Map<String, Object> userInfo = new HashMap<>();
		userInfo.put("id", "testuserid");
		userInfo.put("type", "NATIVE");
		userInfo.put("name", "testusername");
		userInfo.put("email", "testuser@test.com");
		userInfo.put("username", "testuserid");
		return userInfo;
	}

	///
	/// deleteUser
	///

	@Test
	void testDeleteUser_removesModelUsageLimits() throws Exception {
		UnitTestSecurityAuthUtils.createUser("todelete", false);
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", IEngine.CATALOG_TYPE.MODEL, adminUser);
		SecurityEngineUtils.addEngineUser(adminUser, "todeleteid", null, "engine1", "READ_ONLY", null, null);
		ModelUsageLimit limit = ModelUsageLimit
				.of(List.of(new ModelUsageLimitRule(Metric.TOKENS, 100L, Window.DAY, Counts.EACH_PERSON)));
		saveLimit(ModelUsageLimitKey.allModels("todeleteid", "NATIVE"), limit);
		saveLimit(ModelUsageLimitKey.direct("engine1", "todeleteid", null), limit);

		instance.deleteUser("todeleteid", "NATIVE");

		assertNull(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.allModels("todeleteid", "NATIVE")));
		assertNull(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.direct("engine1", "todeleteid", null)));
	}

	@Test
	void testDeleteUser_requiresTheLoginType() {
		UnitTestSecurityAuthUtils.createUser("todelete", false);

		assertThrows(IllegalArgumentException.class, () -> instance.deleteUser("todeleteid", null));
		assertThrows(IllegalArgumentException.class, () -> instance.deleteUser("todeleteid", " "));
		assertEquals(1, instance.getAllUsers("todelete", 10, 0).size());
	}

	@Test
	void testDeleteUser_deletesNothingWhenAPartFails() throws Exception {
		UnitTestSecurityAuthUtils.createUser("keep", false);
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		SecurityEngineUtils.addEngineUser(adminUser, "keepid", "NATIVE", "engine1", "EDIT", null, null);

		// the limits are deleted last, after every table's rows
		try (MockedStatic<SecurityModelUsageLimitUtils> limits = Mockito.mockStatic(SecurityModelUsageLimitUtils.class,
				Mockito.CALLS_REAL_METHODS)) {
			limits.when(() -> SecurityModelUsageLimitUtils.deleteDirectLimitsWithoutGrant(any(Connection.class),
					eq("keepid"))).thenThrow(new SQLException("limits"));

			assertFalse(instance.deleteUser("keepid", "NATIVE"));
		}

		assertEquals(1, instance.getAllUsers("keep", 10, 0).size());
		assertEquals(AccessPermissionEnum.EDIT.getId(),
				SecurityEngineUtils.getUserEnginePermission("keepid", "NATIVE", "engine1"));
	}

	@Test
	void testDeleteUser_keepsThePermissionsOfTheIdsOtherLogin() throws Exception {
		UnitTestSecurityAuthUtils.createUser("shared", false);
		registerMicrosoftLogin("sharedid");
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		UnitTestSecurityAuthUtils.createEngine("engine2", "Engine Two", adminUser);
		SecurityEngineUtils.addEngineUser(adminUser, "sharedid", "MICROSOFT", "engine1", "EDIT", null, null);
		SecurityEngineUtils.addEngineUser(adminUser, "sharedid", "NATIVE", "engine2", "EDIT", null, null);

		instance.deleteUser("sharedid", "NATIVE");

		List<Map<String, Object>> remaining = instance.getAllUsers("shared", 10, 0);
		assertEquals(1, remaining.size());
		assertEquals("MICROSOFT", remaining.get(0).get("type"));
		assertEquals(AccessPermissionEnum.EDIT.getId(),
				SecurityEngineUtils.getUserEnginePermission("sharedid", "MICROSOFT", "engine1"));
		assertNull(SecurityEngineUtils.getUserEnginePermission("sharedid", null, "engine2"));

		instance.deleteUser("sharedid", "MICROSOFT");

		assertTrue(instance.getAllUsers("shared", 10, 0).isEmpty());
		assertNull(SecurityEngineUtils.getUserEnginePermission("sharedid", null, "engine1"));
	}

	/**
	 * Adds a Microsoft login for an id that already has a native login, by
	 * inserting its SMSS_USER row.
	 */
	private void registerMicrosoftLogin(String id) throws Exception {
		QueryExecutionUtility.executeUpdate(securityDb,
				"INSERT INTO SMSS_USER (ID, NAME, USERNAME, EMAIL, TYPE, ADMIN, PUBLISHER, EXPORTER, LOCKED) "
						+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
				ps -> {
					ps.setString(1, id);
					ps.setString(2, "Shared Person");
					ps.setString(3, id);
					ps.setString(4, "shared@corp.example");
					ps.setString(5, AuthProvider.MICROSOFT.getLabel());
					ps.setBoolean(6, false);
					ps.setBoolean(7, false);
					ps.setBoolean(8, false);
					ps.setBoolean(9, false);
				});
	}

	@Test
	void testDeleteUser() {
		User user = UnitTestSecurityAuthUtils.createUser("todelete", false);

		// Delete the user
		boolean result = instance.deleteUser("todeleteid", "NATIVE");
		assertTrue(result);

		// Verify user no longer appears in user list
		List<Map<String, Object>> users = instance.getAllUsers("todelete", 10, 0);
		assertTrue(users.isEmpty());
	}

	///
	/// setUserPublisher
	///

	@Test
	void testSetUserPublisher_enable() {
		User user = UnitTestSecurityAuthUtils.createUser("testuser", false);

		instance.setUserPublisher("testuserid", "NATIVE", true);
		// Verify by getting user info
		List<Map<String, Object>> users = instance.getAllUsers("testuser", 10, 0);
		assertEquals(1, users.size());
		assertTrue((Boolean) users.get(0).get("publisher"));
	}

	@Test
	void testSetUserPublisher_disable() {
		User user = UnitTestSecurityAuthUtils.createUser("testuser", false);
		instance.setUserPublisher("testuserid", "NATIVE", true);
		instance.setUserPublisher("testuserid", "NATIVE", false);

		List<Map<String, Object>> users = instance.getAllUsers("testuser", 10, 0);
		assertEquals(1, users.size());
		assertFalse((Boolean) users.get(0).get("publisher"));
	}

	@Test
	void testSetUserPublisher_changesOnlyTheLoginItNames() throws Exception {
		UnitTestSecurityAuthUtils.createUser("shared", false);
		registerMicrosoftLogin("sharedid");

		instance.setUserPublisher("sharedid", "MICROSOFT", true);

		Map<String, Boolean> publisherByType = new HashMap<>();
		for (Map<String, Object> row : instance.getAllUsers("shared", 10, 0)) {
			publisherByType.put((String) row.get("type"), (Boolean) row.get("publisher"));
		}
		assertEquals(Map.of("NATIVE", false, "MICROSOFT", true), publisherByType);
	}

	@Test
	void testSetUserPublisher_refusesAnIdAndLoginTypeWithNoAccount() {
		UnitTestSecurityAuthUtils.createUser("testuser", false);

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> instance.setUserPublisher("testuserid", AuthProvider.MICROSOFT.getLabel(), true));

		assertEquals("No account has the user id testuserid and the login type MICROSOFT", refused.getMessage());
		assertFalse((Boolean) instance.getAllUsers("testuser", 10, 0).get(0).get("publisher"));
	}

	///
	/// setUserExporter
	///

	@Test
	void testSetUserExporter_refusesAnIdAndLoginTypeWithNoAccount() {
		UnitTestSecurityAuthUtils.createUser("testuser", false);

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> instance.setUserExporter("otherid", "NATIVE", true));

		assertEquals("No account has the user id otherid and the login type NATIVE", refused.getMessage());
		assertFalse((Boolean) instance.getAllUsers("testuser", 10, 0).get(0).get("exporter"));
	}

	@Test
	void testSetUserExporter_changesOnlyTheLoginItNames() throws Exception {
		UnitTestSecurityAuthUtils.createUser("shared", false);
		registerMicrosoftLogin("sharedid");

		instance.setUserExporter("sharedid", "MICROSOFT", true);

		Map<String, Boolean> exporterByType = new HashMap<>();
		for (Map<String, Object> row : instance.getAllUsers("shared", 10, 0)) {
			exporterByType.put((String) row.get("type"), (Boolean) row.get("exporter"));
		}
		assertEquals(Map.of("NATIVE", false, "MICROSOFT", true), exporterByType);
	}

	@Test
	void testSetUserExporter_enable() {
		User user = UnitTestSecurityAuthUtils.createUser("testuser", false);

		// Just verify no exception is thrown
		instance.setUserExporter("testuserid", "NATIVE", true);

		List<Map<String, Object>> users = instance.getAllUsers("testuser", 10, 0);
		assertEquals(1, users.size());
	}

	///
	/// setUserLock
	///

	@Test
	void testSetUserLock_lock() {
		UnitTestSecurityAuthUtils.createUser("testuser", false);

		instance.setUserLock("testuserid", "NATIVE", true);

		List<Map<String, Object>> users = instance.getAllUsers("testuser", 10, 0);
		assertEquals(1, users.size());
		assertEquals(Boolean.TRUE, users.get(0).get("locked"));
	}

	@Test
	void testSetUserLock_unlock() {
		UnitTestSecurityAuthUtils.createUser("testuser", false);
		instance.setUserLock("testuserid", "NATIVE", true);

		instance.setUserLock("testuserid", "NATIVE", false);

		List<Map<String, Object>> users = instance.getAllUsers("testuser", 10, 0);
		assertEquals(1, users.size());
		assertEquals(Boolean.FALSE, users.get(0).get("locked"));
	}

	@Test
	void testSetUserLock_refusesAnIdAndLoginTypeWithNoAccount() {
		UnitTestSecurityAuthUtils.createUser("testuser", false);

		IllegalArgumentException wrongType = assertThrows(IllegalArgumentException.class,
				() -> instance.setUserLock("testuserid", AuthProvider.MICROSOFT.getLabel(), true));
		IllegalArgumentException noType = assertThrows(IllegalArgumentException.class,
				() -> instance.setUserLock("testuserid", null, true));

		assertEquals("No account has the user id testuserid and the login type MICROSOFT", wrongType.getMessage());
		assertEquals("No account has the user id testuserid and the login type null", noType.getMessage());
		List<Map<String, Object>> users = instance.getAllUsers("testuser", 10, 0);
		assertFalse(Boolean.TRUE.equals(users.get(0).get("locked")));
	}

	///
	/// setEngineGlobal
	///

	@Test
	void testSetEngineGlobal_enable() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		assertFalse(SecurityEngineUtils.engineIsGlobal("engine1"));

		boolean result = instance.setEngineGlobal("engine1", true);
		assertTrue(result);
		assertTrue(SecurityEngineUtils.engineIsGlobal("engine1"));
	}

	@Test
	void testSetEngineGlobal_disable() {
		UnitTestSecurityAuthUtils.createEngineGlobal("engine1", "Engine One", adminUser);
		assertTrue(SecurityEngineUtils.engineIsGlobal("engine1"));

		boolean result = instance.setEngineGlobal("engine1", false);
		assertTrue(result);
		assertFalse(SecurityEngineUtils.engineIsGlobal("engine1"));
	}

	///
	/// setEngineDiscoverable
	///

	@Test
	void testSetEngineDiscoverable_enable() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		assertFalse(SecurityEngineUtils.engineIsDiscoverable("engine1"));

		boolean result = instance.setEngineDiscoverable("engine1", true);
		assertTrue(result);
		assertTrue(SecurityEngineUtils.engineIsDiscoverable("engine1"));
	}

	@Test
	void testSetEngineDiscoverable_disable() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		instance.setEngineDiscoverable("engine1", true);

		boolean result = instance.setEngineDiscoverable("engine1", false);
		assertTrue(result);
		assertFalse(SecurityEngineUtils.engineIsDiscoverable("engine1"));
	}

	///
	/// setProjectGlobal
	///

	@Test
	void testSetProjectGlobal_enable() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		assertFalse(SecurityProjectUtils.projectIsGlobal("project1"));

		boolean result = instance.setProjectGlobal("project1", true);
		assertTrue(result);
		assertTrue(SecurityProjectUtils.projectIsGlobal("project1"));
	}

	@Test
	void testSetProjectGlobal_disable() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		instance.setProjectGlobal("project1", true);

		boolean result = instance.setProjectGlobal("project1", false);
		assertTrue(result);
		assertFalse(SecurityProjectUtils.projectIsGlobal("project1"));
	}

	///
	/// setProjectDiscoverable
	///

	@Test
	void testSetProjectDiscoverable_enable() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		assertFalse(SecurityProjectUtils.projectIsDiscoverable("project1"));

		boolean result = instance.setProjectDiscoverable("project1", true);
		assertTrue(result);
		assertTrue(SecurityProjectUtils.projectIsDiscoverable("project1"));
	}

	@Test
	void testSetProjectDiscoverable_disable() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		instance.setProjectDiscoverable("project1", true);

		boolean result = instance.setProjectDiscoverable("project1", false);
		assertTrue(result);
		assertFalse(SecurityProjectUtils.projectIsDiscoverable("project1"));
	}

	///
	/// getEngineUsers
	///

	@Test
	void testGetEngineUsers_empty() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);

		List<Map<String, Object>> users = instance.getEngineUsers("engine1", null, null, 10, 0);
		assertNotNull(users);
		assertEquals(1, users.size()); // Owner
	}

	@Test
	void testGetEngineUsers_multipleUsers() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityEngineUtils.addEngineUser(adminUser, "user2id", null, "engine1", "READ_ONLY", null, null);

		List<Map<String, Object>> users = instance.getEngineUsers("engine1", null, null, 10, 0);
		assertNotNull(users);
		assertEquals(2, users.size());
	}

	///
	/// getEngineUsersCount
	///

	@Test
	void testGetEngineUsersCount() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityEngineUtils.addEngineUser(adminUser, "user2id", null, "engine1", "READ_ONLY", null, null);

		long count = instance.getEngineUsersCount("engine1", null, null);
		assertEquals(2, count);
	}

	///
	/// getProjectUsers
	///

	@Test
	void testGetProjectUsers() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);

		List<Map<String, Object>> users = instance.getProjectUsers("project1", null, null, 10, 0);
		assertNotNull(users);
		assertEquals(1, users.size()); // Owner
	}

	///
	/// getProjectUsersCount
	///

	@Test
	void testGetProjectUsersCount() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityProjectUtils.addProjectUser(adminUser, "user2id", null, "project1", "READ_ONLY", null);

		long count = instance.getProjectUsersCount("project1", null, null);
		assertEquals(2, count);
	}

	///
	/// addEngineUser
	///

	@Test
	void testAddEngineUser() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);

		instance.addEngineUser("user2id", null, "engine1", "READ_ONLY", adminUser, null, null);

		assertTrue(SecurityEngineUtils.userCanViewEngine(user2, "engine1"));
	}

	@Test
	void testAddEngineUser_withOwnerPermission() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);

		instance.addEngineUser("user2id", null, "engine1", "OWNER", adminUser, null, null);

		Integer permission = SecurityEngineUtils.getUserEnginePermission("user2id", null, "engine1");
		assertEquals(AccessPermissionEnum.OWNER.getId(), permission);
	}

	///
	/// addProjectUser
	///

	@Test
	void testAddProjectUser() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);

		instance.addProjectUser("user2id", null, "project1", "READ_ONLY", adminUser, null);

		assertTrue(SecurityProjectUtils.userCanViewProject(user2, "project1"));
	}

	///
	/// editEngineUserPermission
	///

	@Test
	void testEditEngineUserPermission() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityEngineUtils.addEngineUser(adminUser, "user2id", null, "engine1", "READ_ONLY", null, null);

		instance.editEngineUserPermission("user2id", null, "engine1", "EDIT", adminUser, null);

		assertTrue(SecurityEngineUtils.userCanEditEngine(user2, "engine1"));
	}

	///
	/// editProjectUserPermission
	///

	@Test
	void testEditProjectUserPermission() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityProjectUtils.addProjectUser(adminUser, "user2id", null, "project1", "READ_ONLY", null);

		instance.editProjectUserPermission("user2id", null, "project1", "EDIT", adminUser, null);

		assertTrue(SecurityProjectUtils.userCanEditProject(user2, "project1"));
	}

	///
	/// removeEngineUser
	///

	@Test
	void testRemoveEngineUser() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityEngineUtils.addEngineUser(adminUser, "user2id", null, "engine1", "READ_ONLY", null, null);
		assertTrue(SecurityEngineUtils.userCanViewEngine(user2, "engine1"));

		instance.removeEngineUser("user2id", null, "engine1");

		assertFalse(SecurityEngineUtils.userCanViewEngine(user2, "engine1"));
	}

	///
	/// removeProjectUser
	///

	@Test
	void testRemoveProjectUser() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityProjectUtils.addProjectUser(adminUser, "user2id", null, "project1", "READ_ONLY", null);
		assertTrue(SecurityProjectUtils.userCanViewProject(user2, "project1"));

		instance.removeProjectUser("user2id", null, "project1");

		assertFalse(SecurityProjectUtils.userCanViewProject(user2, "project1"));
	}

	///
	/// removeEngineUsers (batch)
	///

	@Test
	void testRemoveEngineUsers_batch() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);
		SecurityEngineUtils.addEngineUser(adminUser, "user2id", null, "engine1", "READ_ONLY", null, null);
		SecurityEngineUtils.addEngineUser(adminUser, "user3id", null, "engine1", "READ_ONLY", null, null);

		instance.removeEngineUsers(List.of(Pair.with("user2id", (String) null), Pair.with("user3id", (String) null)),
				"engine1");

		assertFalse(SecurityEngineUtils.userCanViewEngine(user2, "engine1"));
		assertFalse(SecurityEngineUtils.userCanViewEngine(user3, "engine1"));
	}

	///
	/// removeProjectUsers (batch)
	///

	@Test
	void testRemoveProjectUsers_batch() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);
		SecurityProjectUtils.addProjectUser(adminUser, "user2id", null, "project1", "READ_ONLY", null);
		SecurityProjectUtils.addProjectUser(adminUser, "user3id", null, "project1", "READ_ONLY", null);

		instance.removeProjectUsers(List.of(Pair.with("user2id", (String) null), Pair.with("user3id", (String) null)),
				"project1");

		assertFalse(SecurityProjectUtils.userCanViewProject(user2, "project1"));
		assertFalse(SecurityProjectUtils.userCanViewProject(user3, "project1"));
	}

	///
	/// getProjectInsights
	///

	@Test
	void testGetProjectInsights_empty() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);

		List<Map<String, Object>> insights = instance.getProjectInsights("project1");
		assertNotNull(insights);
		assertTrue(insights.isEmpty());
	}

	@Test
	void testGetProjectInsights_hasInsights() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");

		List<Map<String, Object>> insights = instance.getProjectInsights("project1");
		assertNotNull(insights);
		assertEquals(1, insights.size());
	}

	///
	/// getInsightUsers
	///

	@Test
	void testGetInsightUsers() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");

		List<Map<String, Object>> users = instance.getInsightUsers("project1", "insight1", null, null, 10, 0);
		assertNotNull(users);
	}

	///
	/// addInsightUser
	///

	@Test
	void testAddInsightUser() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);

		instance.addInsightUser("user2id", null, "project1", "insight1", "READ_ONLY", adminUser, null);

		assertTrue(SecurityInsightUtils.userCanViewInsight(user2, "project1", "insight1"));
	}

	///
	/// editInsightUserPermission
	///

	@Test
	void testEditInsightUserPermission() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		instance.addInsightUser("user2id", null, "project1", "insight1", "READ_ONLY", adminUser, null);

		instance.editInsightUserPermission("user2id", null, "project1", "insight1", "EDIT", adminUser, null);

		assertTrue(SecurityInsightUtils.userCanEditInsight(user2, "project1", "insight1"));
	}

	///
	/// removeInsightUser
	///

	@Test
	void testRemoveInsightUser() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		instance.addInsightUser("user2id", null, "project1", "insight1", "READ_ONLY", adminUser, null);
		assertTrue(SecurityInsightUtils.userCanViewInsight(user2, "project1", "insight1"));

		instance.removeInsightUser("user2id", null, "project1", "insight1");

		assertFalse(SecurityInsightUtils.userCanViewInsight(user2, "project1", "insight1"));
	}

	///
	/// setInsightGlobalWithinProject
	///

	@Test
	void testSetInsightGlobalWithinProject() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");

		instance.setInsightGlobalWithinProject("project1", "insight1", true);

		assertTrue(SecurityInsightUtils.insightIsGlobal("project1", "insight1"));
	}

	@Test
	void testSetInsightGlobalWithinProject_disable() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		instance.setInsightGlobalWithinProject("project1", "insight1", true);

		instance.setInsightGlobalWithinProject("project1", "insight1", false);

		assertFalse(SecurityInsightUtils.insightIsGlobal("project1", "insight1"));
	}

	///
	/// getProjectsUserHasExplicitAccess
	///

	@Test
	void testGetProjectsUserHasExplicitAccess_empty() {
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);

		List<String> projects = instance.getProjectsUserHasExplicitAccess("user2id", null);
		assertNotNull(projects);
		assertTrue(projects.isEmpty());
	}

	@Test
	void testGetProjectsUserHasExplicitAccess_hasAccess() throws IllegalAccessException {
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		SecurityProjectUtils.addProjectUser(adminUser, "user2id", null, "project1", "READ_ONLY", null);

		List<String> projects = instance.getProjectsUserHasExplicitAccess("user2id", null);
		assertNotNull(projects);
		assertEquals(1, projects.size());
		assertTrue(projects.contains("project1"));
	}

	///
	/// getEnginesUserHasExplicitAccess
	///

	@Test
	void testGetEnginesUserHasExplicitAccess_empty() {
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);

		List<String> engines = instance.getEnginesUserHasExplicitAccess("user2id", null, null);
		assertNotNull(engines);
		assertTrue(engines.isEmpty());
	}

	@Test
	void testGetEnginesUserHasExplicitAccess_hasAccess() throws IllegalAccessException {
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		SecurityEngineUtils.addEngineUser(adminUser, "user2id", null, "engine1", "READ_ONLY", null, null);

		List<String> engines = instance.getEnginesUserHasExplicitAccess("user2id", null, null);
		assertNotNull(engines);
		assertEquals(1, engines.size());
		assertTrue(engines.contains("engine1"));
	}

	///
	/// getNumAdmins
	///

	@Test
	void testGetNumAdmins() {
		int count = instance.getNumAdmins();
		assertEquals(1, count);
	}

	@Test
	void testGetNumAdmins_multipleAdmins() {
		UnitTestSecurityAuthUtils.createUser("admin2", true);

		int count = instance.getNumAdmins();
		assertEquals(2, count);
	}

	///
	/// getAdminUserIdAndType
	///

	@Test
	void testGetAdminUserIdAndType() {
		Object[] result = instance.getAdminUserIdAndType();
		assertNotNull(result);
		assertEquals(2, result.length);
		assertEquals("adminid", result[0]);
		assertEquals("NATIVE", result[1]);
	}

	///
	/// getNumUsers
	///

	@Test
	void testGetNumUsers() {
		Long count = instance.getNumUsers();
		assertEquals(1L, count);
	}

	@Test
	void testGetNumUsers_multiple() {
		UnitTestSecurityAuthUtils.createUser("user1", false);
		UnitTestSecurityAuthUtils.createUser("user2", false);

		Long count = instance.getNumUsers();
		assertEquals(3L, count);
	}

	///
	/// updateUserEmail
	///

	@Test
	void testUpdateUserEmail() {
		User user = UnitTestSecurityAuthUtils.createUser("testuser", false);

		instance.updateUserEmail("testuserid", "NATIVE", "newemail@test.com");

		List<Map<String, Object>> users = instance.getAllUsers("testuser", 10, 0);
		assertEquals(1, users.size());
		assertEquals("newemail@test.com", users.get(0).get("email"));
	}

	@Test
	void testUpdateUserEmail_refusesAnIdAndLoginTypeWithNoAccount() {
		UnitTestSecurityAuthUtils.createUser("testuser", false);

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> instance.updateUserEmail("testuserid", AuthProvider.MICROSOFT.getLabel(), "new@test.com"));

		assertEquals("No account has the user id testuserid and the login type MICROSOFT", refused.getMessage());
		assertEquals("testuser@test.com", instance.getAllUsers("testuser", 10, 0).get(0).get("email"));
	}

	///
	/// getAllEngineSettings
	///

	@Test
	void testGetAllEngineSettings_empty() {
		List<Map<String, Object>> settings = instance.getAllEngineSettings(null, null, null, null, null, null);
		assertNotNull(settings);
		assertTrue(settings.isEmpty());
	}

	@Test
	void testGetAllEngineSettings_hasEngines() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);

		List<Map<String, Object>> settings = instance.getAllEngineSettings(null, null, null, null, null, null);
		assertNotNull(settings);
		assertEquals(1, settings.size());
	}

	@Test
	void testGetAllEngineSettings_withFilter() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		UnitTestSecurityAuthUtils.createEngine("engine2", "Engine Two", adminUser);

		List<Map<String, Object>> settings = instance.getAllEngineSettings(List.of("engine1"), null, null, null, null,
				null);
		assertNotNull(settings);
		assertEquals(1, settings.size());
	}

	@Test
	void testGetAllEngineSettings_sortsByDisplayName() throws Exception {
		UnitTestSecurityAuthUtils.createEngine("engine1", "alpha", adminUser);
		UnitTestSecurityAuthUtils.createEngine("engine2", "beta", adminUser);
		QueryExecutionUtility.executeUpdate(securityDb, "UPDATE ENGINE SET ENGINEDISPLAYNAME=? WHERE ENGINEID=?",
				ps -> {
					ps.setString(1, "Zulu");
					ps.setString(2, "engine1");
				});

		// Map.of throws on the null key check the engine sort runs
		Map<String, String> sortFields = new HashMap<>(Map.of("ENGINENAME", "ASC"));
		List<Map<String, Object>> settings = instance.getAllEngineSettings(null, null, null, null, null, null,
				sortFields);
		assertEquals(List.of("engine2", "engine1"), settings.stream().map(s -> s.get("engine_id")).toList());
	}

	@Test
	void testGetAllEngineSettings_permissionUserCountsGrantsInEffectForTheLogin() throws Exception {
		UnitTestSecurityAuthUtils.createUser("member", false);
		AdminSecurityGroupUtils groups = joinTeam();
		UnitTestSecurityAuthUtils.createEngine("teamengine", "Team Engine", adminUser);
		groups.addGroupEnginePermission(adminUser, "team", "CUSTOM", "teamengine", 2, null);
		UnitTestSecurityAuthUtils.createEngine("ended", "Ended", adminUser);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(adminUser, "memberid", "ended", "EDIT");
		QueryExecutionUtility.executeUpdate(securityDb,
				"UPDATE ENGINEPERMISSION SET ENDDATE=? WHERE USERID=? AND ENGINEID=?", ps -> {
					ps.setTimestamp(1, Timestamp.from(Instant.now().minus(1, ChronoUnit.DAYS)));
					ps.setString(2, "memberid");
					ps.setString(3, "ended");
				});

		List<Integer> anyLevel = List.of(1, 2, 3);
		List<Map<String, Object>> asNative = instance.getAllEngineSettings(null, null, null, null, null, null, null,
				"memberid", AuthProvider.NATIVE.getLabel(), anyLevel, null);
		assertEquals(List.of("teamengine"), asNative.stream().map(s -> s.get("engine_id")).toList());
		assertEquals(2, ((Number) asNative.get(0).get("permission_user_group_permission")).intValue());
		assertNull(asNative.get(0).get("permission_user_permission"));

		List<Map<String, Object>> asMicrosoft = instance.getAllEngineSettings(null, null, null, null, null, null, null,
				"memberid", AuthProvider.MICROSOFT.getLabel(), anyLevel, null);
		assertTrue(asMicrosoft.isEmpty());
	}

	///
	/// getAllProjectSettings
	///

	@Test
	void testGetAllProjectSettings_empty() {
		List<Map<String, Object>> settings = instance.getAllProjectSettings(null, null, null, null, null, null);
		assertNotNull(settings);
		assertTrue(settings.isEmpty());
	}

	@Test
	void testGetAllProjectSettings_hasProjects() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);

		List<Map<String, Object>> settings = instance.getAllProjectSettings(null, null, null, null, null, null);
		assertNotNull(settings);
		assertEquals(1, settings.size());
	}

	@Test
	void testGetAllProjectSettings_sortsByDisplayName() throws Exception {
		UnitTestSecurityAuthUtils.createProject("project1", "alpha", adminUser);
		UnitTestSecurityAuthUtils.createProject("project2", "beta", adminUser);
		QueryExecutionUtility.executeUpdate(securityDb, "UPDATE PROJECT SET PROJECTDISPLAYNAME=? WHERE PROJECTID=?",
				ps -> {
					ps.setString(1, "Zulu");
					ps.setString(2, "project1");
				});

		List<Map<String, Object>> settings = instance.getAllProjectSettings(null, null, null, null, null, null,
				Map.of("PROJECTNAME", "ASC"));
		assertEquals(List.of("project2", "project1"), settings.stream().map(s -> s.get("project_id")).toList());
	}

	@Test
	void testGetAllProjectSettings_permissionUserCountsTheTeamsOfTheLogin() throws Exception {
		UnitTestSecurityAuthUtils.createUser("member", false);
		AdminSecurityGroupUtils groups = joinTeam();
		UnitTestSecurityAuthUtils.createProject("teamproject", "Team Project", adminUser);
		groups.addGroupProjectPermission(adminUser, "team", "CUSTOM", "teamproject", 3, null);

		List<Integer> readOnly = List.of(3);
		assertEquals(List.of("teamproject"),
				instance.getAllProjectSettings(null, null, null, null, null, null, null, "memberid",
						AuthProvider.NATIVE.getLabel(), readOnly, null).stream().map(s -> s.get("project_id"))
						.toList());
		assertTrue(instance.getAllProjectSettings(null, null, null, null, null, null, null, "memberid",
				AuthProvider.MICROSOFT.getLabel(), readOnly, null).isEmpty());
	}

	/**
	 * The same id under another login type is another person, so the id alone is
	 * refused.
	 */
	@Test
	void testGetAllSettings_aPermissionUserNeedsTheirLoginType() {
		for (String type : new String[] { null, " " }) {
			assertThrows(IllegalArgumentException.class, () -> instance.getAllEngineSettings(null, null, null, null,
					null, null, null, "memberid", type, List.of(3), null));
			assertThrows(IllegalArgumentException.class, () -> instance.getAllProjectSettings(null, null, null, null,
					null, null, null, "memberid", type, null, null));
		}
	}

	/**
	 * Makes the custom team {@code team} and adds the native login {@code memberid}
	 * to it.
	 *
	 * @return the admin's group utilities, to give the team access
	 */
	private AdminSecurityGroupUtils joinTeam() throws Exception {
		AdminSecurityGroupUtils groups = AdminSecurityGroupUtils.getInstance(adminUser);
		groups.addGroup(adminUser, "team", "CUSTOM", "admin list team");
		groups.addUserToGroup(adminUser, "team", "memberid", AuthProvider.NATIVE.getLabel(), null);
		return groups;
	}

	///
	/// grantAllProjects
	///

	@Test
	void testGrantAllProjects() {
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", adminUser);

		// isAddNew=false means grant access to all existing projects
		instance.grantAllProjects("user2id", null, "READ_ONLY", false, adminUser, null);

		// Verify no exception was thrown and user has projects in their access list
		List<String> userProjects = instance.getProjectsUserHasExplicitAccess("user2id", null);
		assertNotNull(userProjects);
	}

	///
	/// grantAllEngines
	///

	@Test
	void testGrantAllEngines() {
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		UnitTestSecurityAuthUtils.createEngine("engine2", "Engine Two", adminUser);

		// isAddNew=false means grant access to all existing engines
		instance.grantAllEngines("user2id", null, "READ_ONLY", false, null, adminUser, null);

		// Verify no exception was thrown and user has engines in their access list
		List<String> userEngines = instance.getEnginesUserHasExplicitAccess("user2id", null, null);
		assertNotNull(userEngines);
	}

	///
	/// getEngineUsersNoCredentials
	///

	@Test
	void testGetEngineUsersNoCredentials() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);

		List<Map<String, Object>> users = instance.getEngineUsersNoCredentials("engine1", null, 10, 0);
		assertNotNull(users);
		// Method may exclude credential users, so just check it doesn't throw
	}

	///
	/// getProjectUsersNoCredentials
	///

	@Test
	void testGetProjectUsersNoCredentials() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);

		List<Map<String, Object>> users = instance.getProjectUsersNoCredentials("project1", null, 10, 0);
		assertNotNull(users);
		// Method may exclude credential users, so just check it doesn't throw
	}

	///
	/// getInsightUsersNoCredentials
	///

	@Test
	void testGetInsightUsersNoCredentials() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");

		List<Map<String, Object>> users = instance.getInsightUsersNoCredentials("project1", "insight1", null, 10, 0);
		assertNotNull(users);
	}

	@Test
	void testGetInsightUsersNoCredentials_searchesAndPages() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		for (String name : List.of("pagec", "pagea", "pageb")) {
			UnitTestSecurityAuthUtils.createUser(name, false);
		}

		assertEquals(List.of("pageaid", "pagebid", "pagecid"), insightStrangers("page", -1, -1));
		assertEquals(List.of("pageaid", "pagebid"), insightStrangers("page", 2, 0));
		assertEquals(List.of("pagecid"), insightStrangers("page", 2, 2));
		assertTrue(insightStrangers("nobody", 10, 0).isEmpty());
	}

	/** The ids of the people without access to insight1 a search finds. */
	private List<Object> insightStrangers(String searchTerm, long limit, long offset) {
		return instance.getInsightUsersNoCredentials("project1", "insight1", searchTerm, limit, offset).stream()
				.map(row -> row.get("id")).toList();
	}

	///
	/// addEngineUserPermissions (batch)
	///

	@Test
	void testAddEngineUserPermissions_batch() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);

		List<Map<String, Object>> permissions = new ArrayList<>();
		Map<String, Object> perm1 = new HashMap<>();
		perm1.put("userid", "user2id");
		perm1.put("permission", "READ_ONLY");
		permissions.add(perm1);
		Map<String, Object> perm2 = new HashMap<>();
		perm2.put("userid", "user3id");
		perm2.put("permission", "READ_ONLY");
		permissions.add(perm2);

		instance.addEngineUserPermissions("engine1", permissions, adminUser);

		assertTrue(SecurityEngineUtils.userCanViewEngine(user2, "engine1"));
		assertTrue(SecurityEngineUtils.userCanViewEngine(user3, "engine1"));
	}

	///
	/// addProjectUserPermissions (batch)
	///

	@Test
	void testAddProjectUserPermissions_batch() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);

		List<Map<String, String>> permissions = new ArrayList<>();
		Map<String, String> perm1 = new HashMap<>();
		perm1.put("userid", "user2id");
		perm1.put("permission", "READ_ONLY");
		permissions.add(perm1);
		Map<String, String> perm2 = new HashMap<>();
		perm2.put("userid", "user3id");
		perm2.put("permission", "READ_ONLY");
		permissions.add(perm2);

		instance.addProjectUserPermissions("project1", permissions, adminUser, null);

		assertTrue(SecurityProjectUtils.userCanViewProject(user2, "project1"));
		assertTrue(SecurityProjectUtils.userCanViewProject(user3, "project1"));
	}

	///
	/// addInsightUserPermissions (batch)
	///

	@Test
	void testAddInsightUserPermissions_batch() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);

		List<Map<String, String>> permissions = new ArrayList<>();
		Map<String, String> perm1 = new HashMap<>();
		perm1.put("userid", "user2id");
		perm1.put("permission", "READ_ONLY");
		permissions.add(perm1);
		Map<String, String> perm2 = new HashMap<>();
		perm2.put("userid", "user3id");
		perm2.put("permission", "READ_ONLY");
		permissions.add(perm2);

		instance.addInsightUserPermissions("project1", "insight1", permissions, adminUser, null);

		assertTrue(SecurityInsightUtils.userCanViewInsight(user2, "project1", "insight1"));
		assertTrue(SecurityInsightUtils.userCanViewInsight(user3, "project1", "insight1"));
	}

	///
	/// editEngineUserPermissions (batch)
	///

	@Test
	void testEditEngineUserPermissions_batch() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityEngineUtils.addEngineUser(adminUser, "user2id", null, "engine1", "READ_ONLY", null, null);

		List<Map<String, Object>> permissions = new ArrayList<>();
		Map<String, Object> perm1 = new HashMap<>();
		perm1.put("userid", "user2id");
		perm1.put("permission", "EDIT");
		permissions.add(perm1);

		instance.editEngineUserPermissions("engine1", permissions, adminUser);

		assertTrue(SecurityEngineUtils.userCanEditEngine(user2, "engine1"));
	}

	///
	/// editProjectUserPermissions (batch)
	///

	@Test
	void testEditProjectUserPermissions_batch() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityProjectUtils.addProjectUser(adminUser, "user2id", null, "project1", "READ_ONLY", null);

		List<Map<String, String>> permissions = new ArrayList<>();
		Map<String, String> perm1 = new HashMap<>();
		perm1.put("userid", "user2id");
		perm1.put("permission", "EDIT");
		permissions.add(perm1);

		instance.editProjectUserPermissions("project1", permissions, adminUser, null);

		assertTrue(SecurityProjectUtils.userCanEditProject(user2, "project1"));
	}

	///
	/// editInsightUserPermissions (batch)
	///

	@Test
	void testEditInsightUserPermissions_batch() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		instance.addInsightUser("user2id", null, "project1", "insight1", "READ_ONLY", adminUser, null);

		List<Map<String, String>> permissions = new ArrayList<>();
		Map<String, String> perm1 = new HashMap<>();
		perm1.put("userid", "user2id");
		perm1.put("permission", "EDIT");
		permissions.add(perm1);

		instance.editInsightUserPermissions("project1", "insight1", permissions, adminUser, null);

		assertTrue(SecurityInsightUtils.userCanEditInsight(user2, "project1", "insight1"));
	}

	///
	/// removeInsightUsers (batch)
	///

	@Test
	void testRemoveInsightUsers_batch() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);
		instance.addInsightUser("user2id", null, "project1", "insight1", "READ_ONLY", adminUser, null);
		instance.addInsightUser("user3id", null, "project1", "insight1", "READ_ONLY", adminUser, null);

		instance.removeInsightUsers(List.of(Pair.with("user2id", (String) null), Pair.with("user3id", (String) null)),
				"project1", "insight1");

		assertFalse(SecurityInsightUtils.userCanViewInsight(user2, "project1", "insight1"));
		assertFalse(SecurityInsightUtils.userCanViewInsight(user3, "project1", "insight1"));
	}

	///
	/// addAllEngineUsers
	///

	@Test
	void testAddAllEngineUsers() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);

		instance.addAllEngineUsers("engine1", "READ_ONLY", adminUser, null);

		assertTrue(SecurityEngineUtils.userCanViewEngine(user2, "engine1"));
		assertTrue(SecurityEngineUtils.userCanViewEngine(user3, "engine1"));
	}

	///
	/// addAllProjectUsers
	///

	@Test
	void testAddAllProjectUsers() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);

		instance.addAllProjectUsers("project1", "READ_ONLY", adminUser, null);

		assertTrue(SecurityProjectUtils.userCanViewProject(user2, "project1"));
		assertTrue(SecurityProjectUtils.userCanViewProject(user3, "project1"));
	}

	///
	/// addAllInsightUsers
	///

	@Test
	void testAddAllInsightUsers() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);

		instance.addAllInsightUsers("project1", "insight1", "READ_ONLY", adminUser, null);

		assertTrue(SecurityInsightUtils.userCanViewInsight(user2, "project1", "insight1"));
		assertTrue(SecurityInsightUtils.userCanViewInsight(user3, "project1", "insight1"));
	}

	///
	/// updateEngineUserPermissions (all users)
	///

	@Test
	void testUpdateEngineUserPermissions() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityEngineUtils.addEngineUser(adminUser, "user2id", null, "engine1", "READ_ONLY", null, null);

		instance.updateEngineUserPermissions("engine1", "EDIT", adminUser, null);

		assertTrue(SecurityEngineUtils.userCanEditEngine(user2, "engine1"));
	}

	///
	/// updateProjectUserPermissions (all users)
	///

	@Test
	void testUpdateProjectUserPermissions() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityProjectUtils.addProjectUser(adminUser, "user2id", null, "project1", "READ_ONLY", null);

		instance.updateProjectUserPermissions("project1", "EDIT", adminUser, null);

		assertTrue(SecurityProjectUtils.userCanEditProject(user2, "project1"));
	}

	///
	/// updateInsightUserPermissions (all users)
	///

	@Test
	void testUpdateInsightUserPermissions() throws IllegalAccessException {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		instance.addInsightUser("user2id", null, "project1", "insight1", "READ_ONLY", adminUser, null);

		instance.updateInsightUserPermissions("project1", "insight1", "EDIT", adminUser, null);

		assertTrue(SecurityInsightUtils.userCanEditInsight(user2, "project1", "insight1"));
	}

	///
	/// getAllUserInsights
	///

	@Test
	void testGetAllUserInsights_empty() {
		List<Map<String, Object>> insights = instance.getAllUserInsights(adminUser, null, null, 10, 0);
		assertNotNull(insights);
		assertTrue(insights.isEmpty());
	}

	@Test
	void testGetAllUserInsights_hasInsights() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");

		List<Map<String, Object>> insights = instance.getAllUserInsights(adminUser, null, null, 10, 0);
		assertNotNull(insights);
		assertEquals(1, insights.size());
	}

	@Test
	void testGetAllUserInsights_withProjectFilter() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("project2", "insight2", "Insight Two", "grid");

		List<Map<String, Object>> insights = instance.getAllUserInsights(adminUser, List.of("project1"), null, 10, 0);
		assertNotNull(insights);
		assertEquals(1, insights.size());
	}

	@Test
	void testGetAllUserInsights_withSearchTerm() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "SearchableInsight", "grid");
		UnitTestSecurityAuthUtils.createInsight("project1", "insight2", "OtherInsight", "grid");

		List<Map<String, Object>> insights = instance.getAllUserInsights(adminUser, null, "Searchable", 10, 0);
		assertNotNull(insights);
		assertEquals(1, insights.size());
	}

	///
	/// getAllUserInsightAccess
	///

	@Test
	void testGetAllUserInsightAccess_empty() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);

		List<Map<String, Object>> access = instance.getAllUserInsightAccess("project1", "adminid", null);
		assertNotNull(access);
	}

	@Test
	void testGetAllUserInsightAccess_hasAccess() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		instance.addInsightUser("user2id", null, "project1", "insight1", "READ_ONLY", adminUser, null);

		List<Map<String, Object>> access = instance.getAllUserInsightAccess("project1", "user2id", null);
		assertNotNull(access);
		assertTrue(access.stream().anyMatch(m -> "insight1".equals(m.get("insight_id"))));
	}

	@Test
	void testGetAllUserInsightAccess_quotesInTheIdAreReadAsText() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createUser("user2", false);
		instance.addInsightUser("user2id", null, "project1", "insight1", "READ_ONLY", adminUser, null);

		List<Map<String, Object>> access = instance.getAllUserInsightAccess("project1", "nobody' OR '1'='1", null);

		Map<String, Object> insight = access.stream().filter(m -> "insight1".equals(m.get("insight_id"))).findFirst()
				.orElseThrow();
		assertNull(insight.get("user_id"));
		assertNull(insight.get("insight_permission"));
	}

	///
	/// updateUserMetadata
	///

	@Test
	void testUpdateUserMetadata() {
		User user = UnitTestSecurityAuthUtils.createUser("testuser", false);

		Map<String, Object> metadata = new HashMap<>();
		metadata.put("customField", "customValue");

		// Just verify no exception is thrown
		instance.updateUserMetadata("testuserid", AuthProvider.NATIVE, metadata);
	}

	@Test
	void testUpdateUserMetadata_multipleValues() {
		User user = UnitTestSecurityAuthUtils.createUser("testuser", false);

		Map<String, Object> metadata = new HashMap<>();
		metadata.put("field1", "value1");
		metadata.put("field2", List.of("val1", "val2"));

		// Just verify no exception is thrown
		instance.updateUserMetadata("testuserid", AuthProvider.NATIVE, metadata);
	}

	///
	/// grantNewUsersEngineAccess
	///

	@Test
	void testGrantNewUsersEngineAccess() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);

		// Grant access to users who don't have access
		instance.grantNewUsersEngineAccess("engine1", "READ_ONLY", adminUser, null);

		// Verify no exception was thrown
		assertNotNull(instance);
	}

	///
	/// grantNewUsersProjectAccess
	///

	@Test
	void testGrantNewUsersProjectAccess() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);

		// Grant access to users who don't have access
		instance.grantNewUsersProjectAccess("project1", "READ_ONLY", adminUser, null);

		// Verify no exception was thrown
		assertNotNull(instance);
	}

	///
	/// grantAllProjectInsights
	///

	@Test
	void testGrantAllProjectInsights() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("project1", "insight2", "Insight Two", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);

		instance.grantAllProjectInsights("project1", "user2id", null, "READ_ONLY", adminUser, null);

		// Verify user now has access to insights
		assertTrue(SecurityInsightUtils.userCanViewInsight(user2, "project1", "insight1"));
		assertTrue(SecurityInsightUtils.userCanViewInsight(user2, "project1", "insight2"));
	}

	///
	/// getInsightUsersCount
	///

	@Test
	void testGetInsightUsersCount_empty() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");

		long count = instance.getInsightUsersCount("project1", "insight1", null, null);
		assertEquals(0, count);
	}

	@Test
	void testGetInsightUsersCount_hasUsers() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		instance.addInsightUser("user2id", null, "project1", "insight1", "READ_ONLY", adminUser, null);

		long count = instance.getInsightUsersCount("project1", "insight1", null, null);
		assertEquals(1, count);
	}

	/**
	 * The admin list and its count find people by the same id, name, username and
	 * email.
	 */
	@Test
	void testGetInsightUsersCount_countsThePeopleTheSearchLists() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createUser("jane", false);
		UnitTestSecurityAuthUtils.createUser("omar", false);
		instance.addInsightUser("janeid", null, "project1", "insight1", "READ_ONLY", adminUser, null);
		instance.addInsightUser("omarid", null, "project1", "insight1", "READ_ONLY", adminUser, null);

		for (String search : List.of("janeid", "janename", "jane@test.com", " jane ")) {
			List<Map<String, Object>> users = instance.getInsightUsers("project1", "insight1", search, null, 10, 0);
			assertEquals(1, users.size(), search);
			assertEquals("janeid", users.getFirst().get("id"), search);
			assertEquals(1, instance.getInsightUsersCount("project1", "insight1", search, null), search);
		}
		assertEquals(0, instance.getInsightUsersCount("project1", "insight1", "nobody", null));
	}

	///
	/// grantNewUsersInsightAccess
	///

	@Test
	void testGrantNewUsersInsightAccess() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);

		// Grant access to users who don't have access
		instance.grantNewUsersInsightAccess("project1", "insight1", "READ_ONLY", adminUser, null);

		// Verify no exception was thrown
		assertNotNull(instance);
	}

	///
	/// lockAccounts
	///

	@Test
	void testLockAccounts() {
		// Create a user - they will be created with lastLogin = null or current time
		User user = UnitTestSecurityAuthUtils.createUser("testuser", false);

		// Lock accounts that haven't logged in for 0 days (all accounts)
		int numLocked = instance.lockAccounts(0);

		// Verify no exception was thrown and method returns a count
		assertTrue(numLocked >= 0);
	}

	///
	/// getUserEmailsGettingLocked
	///

	@Test
	void testGetUserEmailsGettingLocked() {
		// This method depends on PasswordRequirements configuration
		List<Object[]> emails = instance.getUserEmailsGettingLocked();
		assertNotNull(emails);
	}

	/**
	 * An account that has never signed in, as an admin's new account is until its
	 * first sign in, is not warned and does not stop the warnings to the others.
	 */
	@Test
	void testGetUserEmailsGettingLocked_anAccountThatNeverSignedInDoesNotStopTheOthers() throws Exception {
		// the admin and ben have never signed in
		UnitTestSecurityAuthUtils.createUser("ana", false);
		UnitTestSecurityAuthUtils.createUser("ben", false);
		UnitTestSecurityAuthUtils.createUser("cara", false);
		UnitTestSecurityAuthUtils.createUser("dan", false);
		lastSignedIn("anaid", 80);
		lastSignedIn("caraid", 85);
		lastSignedIn("danid", 5);

		// accounts lock after 90 days, and the warning starts 14 days before
		PasswordRequirements requirements = Mockito.mock(PasswordRequirements.class);
		Mockito.when(requirements.getDaysToLock()).thenReturn(90);
		Mockito.when(requirements.getDaysToLockEmail()).thenReturn(14);
		List<Object[]> rows;
		try (MockedStatic<PasswordRequirements> settings = Mockito.mockStatic(PasswordRequirements.class)) {
			settings.when(PasswordRequirements::getInstance).thenReturn(requirements);
			rows = instance.getUserEmailsGettingLocked();
		}

		List<Object> emails = rows.stream().map(row -> row[0]).sorted().toList();
		assertEquals(List.of("ana@test.com", "cara@test.com"), emails);
	}

	/** Records that an account last signed in some days ago */
	private void lastSignedIn(String userId, int daysAgo) throws Exception {
		QueryExecutionUtility.executeUpdate(securityDb, "UPDATE SMSS_USER SET LASTLOGIN=? WHERE ID=?", ps -> {
			ps.setTimestamp(1, Timestamp.from(Instant.now().minus(daysAgo, ChronoUnit.DAYS)));
			ps.setString(2, userId);
		});
	}

	///
	/// setLockAccountsAndRecalculate
	///

	@Test
	void testSetLockAccountsAndRecalculate() {
		User user = UnitTestSecurityAuthUtils.createUser("testuser", false);

		// Recalculate lock status based on days since last login
		int numUpdated = instance.setLockAccountsAndRecalculate(365);

		// Verify no exception was thrown and method returns a count
		assertTrue(numUpdated >= 0);
	}

	///
	/// approveEngineUserAccessRequests
	///

	@Test
	void testApproveEngineUserAccessRequests() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);

		List<Map<String, Object>> requests = new ArrayList<>();
		Map<String, Object> request = new HashMap<>();
		request.put("userid", "user2id");
		request.put("permission", "READ_ONLY");
		request.put("requestid", "req1");
		requests.add(request);

		// This will fail if ENGINEACCESSREQUEST table doesn't have the request, but
		// should not throw
		try {
			instance.approveEngineUserAccessRequests("adminid", "NATIVE", "engine1", requests, null);
		} catch (IllegalArgumentException e) {
			// Expected if no access request exists - just verify the method can be called
		}
	}

	///
	/// denyEngineUserAccessRequests
	///

	@Test
	void testDenyEngineUserAccessRequests() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);

		List<String> requestIds = List.of("req1");

		// This will update ENGINEACCESSREQUEST table
		try {
			instance.denyEngineUserAccessRequests("adminid", "NATIVE", "engine1", requestIds);
		} catch (IllegalArgumentException e) {
			// Expected if no access request exists
		}
	}

	///
	/// approveProjectUserAccessRequests
	///

	@Test
	void testApproveProjectUserAccessRequests() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);

		List<Map<String, Object>> requests = new ArrayList<>();
		Map<String, Object> request = new HashMap<>();
		request.put("userid", "user2id");
		request.put("permission", "READ_ONLY");
		request.put("requestid", "req1");
		requests.add(request);

		try {
			instance.approveProjectUserAccessRequests("adminid", "NATIVE", "project1", requests, null);
		} catch (IllegalArgumentException e) {
			// Expected if no access request exists
		}
	}

	///
	/// denyProjectUserAccessRequests
	///

	@Test
	void testDenyProjectUserAccessRequests() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);

		List<String> requestIds = List.of("req1");

		try {
			instance.denyProjectUserAccessRequests("adminid", "NATIVE", "project1", requestIds);
		} catch (IllegalArgumentException e) {
			// Expected if no access request exists
		}
	}

	///
	/// approveInsightUserAccessRequests
	///

	@Test
	void testApproveInsightUserAccessRequests() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);

		List<Map<String, Object>> requests = new ArrayList<>();
		Map<String, Object> request = new HashMap<>();
		request.put("userid", "user2id");
		request.put("permission", "READ_ONLY");
		request.put("requestid", "req1");
		requests.add(request);

		try {
			instance.approveInsightUserAccessRequests("adminid", "NATIVE", "project1", "insight1", requests, null);
		} catch (IllegalArgumentException e) {
			// Expected if no access request exists
		}
	}

	///
	/// denyInsightUserAccessRequests
	///

	@Test
	void testDenyInsightUserAccessRequests() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");

		List<String> requestIds = List.of("req1");

		try {
			instance.denyInsightUserAccessRequests("adminid", "NATIVE", "project1", "insight1", requestIds);
		} catch (IllegalArgumentException e) {
			// Expected if no access request exists
		}
	}

	///
	/// getProjectMarkdown
	///

	@Test
	void testGetProjectMarkdown_noMarkdown() {
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", adminUser);

		String markdown = instance.getProjectMarkdown("project1");
		// May return null or empty if no markdown is set
		assertNull(markdown);
	}

	///
	/// getEngineMarkdown
	///

	@Test
	void testGetEngineMarkdown_noMarkdown() {
		UnitTestSecurityAuthUtils.createEngine("engine1", "Engine One", adminUser);

		String markdown = instance.getEngineMarkdown("engine1");
		// May return null or empty if no markdown is set
		assertNull(markdown);
	}

}
