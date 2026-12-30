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

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.util.QueryExecutionUtility;

/**
 * A person's own access to an insight, and what each level lets them do.
 */
class SecurityUserInsightUtilsUnitTests extends AbstractClearedSecurityDbUnitTestsSetup {

	///
	/// getActualUserInsightPermission
	///

	@Test
	void getActualUserInsightPermission_isOwnerForTheProjectsOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		// Project owner should have OWNER permission on all insights
		String permission = SecurityUserInsightUtils.getActualUserInsightPermission(user, "pid1", "iid1");
		assertEquals("OWNER", permission);
	}

	@Test
	void getActualUserInsightPermission_isNullForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);

		String permission = SecurityUserInsightUtils.getActualUserInsightPermission(user2, "pid1", "iid1");
		assertNull(permission);
	}

	@Test
	void getActualUserInsightPermission_isTheLevelThePersonWasGiven() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();

		// Give user2 EDIT permission
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "EDIT"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		String permission = SecurityUserInsightUtils.getActualUserInsightPermission(user2, "pid1", "iid1");
		assertEquals("EDIT", permission);
	}

	@Test
	void aGrantGivesNothingFromItsEndDateOnWhileItsRowIsStillThere() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1",
				List.of(Map.of("userid", user2Id, "permission", "EDIT")), null);
		assertTrue(SecurityUserInsightUtils.userCanEditInsight(user2, "pid1", "iid1"));

		UnitTestSecurityAuthUtils.endGrantYesterday("USERINSIGHTPERMISSION", "INSIGHTID", "iid1", user2Id);

		assertFalse(SecurityUserInsightUtils.userCanEditInsight(user2, "pid1", "iid1"));
		assertFalse(SecurityUserInsightUtils.userCanViewInsight(user2, "pid1", "iid1"));
		assertNull(SecurityUserInsightUtils.getActualUserInsightPermission(user2, "pid1", "iid1"));
	}

	///
	/// userCanViewInsight
	///

	@Test
	void userCanViewInsight_isTrueForSomeoneWithReadOnlyAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();

		// Give user2 READ_ONLY permission
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "READ_ONLY"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		assertTrue(SecurityUserInsightUtils.userCanViewInsight(user2, "pid1", "iid1"));
	}

	@Test
	void userCanViewInsight_isFalseForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);

		assertFalse(SecurityUserInsightUtils.userCanViewInsight(user2, "pid1", "iid1"));
	}

	@Test
	void userCanViewInsight_isTrueForAnOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();

		// Give user2 OWNER permission
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "OWNER"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		assertTrue(SecurityUserInsightUtils.userCanViewInsight(user2, "pid1", "iid1"));
	}

	///
	/// userCanEditInsight
	///

	@Test
	void userCanEditInsight_isTrueForAnOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();

		// Give user2 OWNER permission
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "OWNER"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		assertTrue(SecurityUserInsightUtils.userCanEditInsight(user2, "pid1", "iid1"));
	}

	@Test
	void userCanEditInsight_isTrueForAnEditor() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();

		// Give user2 EDIT permission
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "EDIT"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		assertTrue(SecurityUserInsightUtils.userCanEditInsight(user2, "pid1", "iid1"));
	}

	@Test
	void userCanEditInsight_isFalseForSomeoneWithReadOnlyAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();

		// Give user2 READ_ONLY permission
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "READ_ONLY"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		assertFalse(SecurityUserInsightUtils.userCanEditInsight(user2, "pid1", "iid1"));
	}

	@Test
	void userCanEditInsight_isFalseForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);

		assertFalse(SecurityUserInsightUtils.userCanEditInsight(user2, "pid1", "iid1"));
	}

	///
	/// userIsInsightOwner
	///

	@Test
	void userIsInsightOwner_isTrueForAnOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();

		// Give user2 OWNER permission
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "OWNER"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		assertTrue(SecurityUserInsightUtils.userIsInsightOwner(user2, "pid1", "iid1"));
	}

	@Test
	void userIsInsightOwner_isFalseForAnEditor() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();

		// Give user2 EDIT permission
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "EDIT"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		assertFalse(SecurityUserInsightUtils.userIsInsightOwner(user2, "pid1", "iid1"));
	}

	@Test
	void userIsInsightOwner_isFalseForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);

		assertFalse(SecurityUserInsightUtils.userIsInsightOwner(user2, "pid1", "iid1"));
	}

	///
	/// getInsightUsers
	///

	@Test
	void getInsightUsers_refusesSomeoneWhoCannotViewTheInsight() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);

		IllegalAccessException e = assertThrows(IllegalAccessException.class,
				() -> SecurityUserInsightUtils.getInsightUsers(user2, "pid1", "iid1", null, null, -1, -1));
		assertEquals("The user does not have access to view this insight", e.getMessage());
	}

	@Test
	void getInsightUsers_listsOneRowForTheOnePersonGivenAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("editor", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "EDIT"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		// user (project owner) can view the insight
		List<Map<String, Object>> users = SecurityUserInsightUtils.getInsightUsers(user, "pid1", "iid1", null, null, -1,
				-1);
		assertNotNull(users);
		assertEquals(1, users.size()); // Only user2 has direct insight permission
	}

	@Test
	void getInsightUsers_searchTermNarrowsTwoPeopleToOne() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("editor", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "EDIT"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		User user3 = UnitTestSecurityAuthUtils.createUser("reader", false);
		String user3Id = user3.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions2 = List.of(Map.of("userid", user3Id, "permission", "READ_ONLY"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions2, null);

		List<Map<String, Object>> users = SecurityUserInsightUtils.getInsightUsers(user, "pid1", "iid1", "editor", null,
				-1, -1);
		assertNotNull(users);
		assertEquals(1, users.size());
	}

	@Test
	void getInsightUsers_levelFilterNarrowsTwoPeopleToOne() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("editor", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "EDIT"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		User user3 = UnitTestSecurityAuthUtils.createUser("reader", false);
		String user3Id = user3.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions2 = List.of(Map.of("userid", user3Id, "permission", "READ_ONLY"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions2, null);

		List<Map<String, Object>> users = SecurityUserInsightUtils.getInsightUsers(user, "pid1", "iid1", null, "EDIT",
				-1, -1);
		assertNotNull(users);
		assertEquals(1, users.size());
	}

	@Test
	void getInsightUsers_limitOfOneListsOnePersonOfTwo() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("editor", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "EDIT"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		User user3 = UnitTestSecurityAuthUtils.createUser("reader", false);
		String user3Id = user3.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions2 = List.of(Map.of("userid", user3Id, "permission", "READ_ONLY"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions2, null);

		List<Map<String, Object>> users = SecurityUserInsightUtils.getInsightUsers(user, "pid1", "iid1", null, null, 1,
				0);
		assertNotNull(users);
		assertEquals(1, users.size());
	}

	///
	/// getInsightUsersCount
	///

	@Test
	void getInsightUsersCount_refusesSomeoneWhoCannotViewTheInsight() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);

		IllegalAccessException e = assertThrows(IllegalAccessException.class,
				() -> SecurityUserInsightUtils.getInsightUsersCount(user2, "pid1", "iid1", null, null));
		assertEquals("The user does not have access to view this insight", e.getMessage());
	}

	@Test
	void getInsightUsersCount_countsEveryoneGivenAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("editor", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "EDIT"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		User user3 = UnitTestSecurityAuthUtils.createUser("reader", false);
		String user3Id = user3.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions2 = List.of(Map.of("userid", user3Id, "permission", "READ_ONLY"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions2, null);

		long count = SecurityUserInsightUtils.getInsightUsersCount(user, "pid1", "iid1", null, null);
		assertEquals(2, count);
	}

	@Test
	void getInsightUsersCount_levelFilterCountsOneOfTwoPeople() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("editor", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "EDIT"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		User user3 = UnitTestSecurityAuthUtils.createUser("reader", false);
		String user3Id = user3.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions2 = List.of(Map.of("userid", user3Id, "permission", "READ_ONLY"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions2, null);

		long count = SecurityUserInsightUtils.getInsightUsersCount(user, "pid1", "iid1", null, "EDIT");
		assertEquals(1, count);
	}

	/**
	 * The list and its count find people by the same id, name, username and email,
	 * so the total is of the people the list shows.
	 */
	@Test
	void getInsightUsersCount_countsThePeopleTheSearchLists() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");
		UnitTestSecurityAuthUtils.createUser("jane", false);
		UnitTestSecurityAuthUtils.createUser("omar", false);
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1",
				List.of(Map.of("userid", "janeid", "permission", "EDIT"),
						Map.of("userid", "omarid", "permission", "READ_ONLY")),
				null);

		for (String search : List.of("janeid", "janename", "jane@test.com", " jane ")) {
			List<Map<String, Object>> users = SecurityUserInsightUtils.getInsightUsers(user, "pid1", "iid1", search,
					null, -1, -1);
			assertEquals(1, users.size(), search);
			assertEquals("janeid", users.getFirst().get("id"), search);
			assertEquals(1, SecurityUserInsightUtils.getInsightUsersCount(user, "pid1", "iid1", search, null), search);
		}
		assertEquals(0, SecurityUserInsightUtils.getInsightUsersCount(user, "pid1", "iid1", "nobody", null));
	}

	///
	/// setInsightFavorite
	///

	@Test
	void setInsightFavorite_refusesSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);

		IllegalAccessException e = assertThrows(IllegalAccessException.class,
				() -> SecurityUserInsightUtils.setInsightFavorite(user2, "pid1", "iid1", true));
		assertEquals("The user doesn't have the permission to modify this insight", e.getMessage());
	}

	@Test
	void setInsightFavorite_savesAFavoriteForSomeoneWithReadOnlyAccess() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		User user2 = UnitTestSecurityAuthUtils.createUser("viewer", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "READ_ONLY"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		SecurityUserInsightUtils.setInsightFavorite(user2, "pid1", "iid1", true);

		assertEquals(1, favoriteRows("pid1", "iid1"));
	}

	@Test
	void setInsightFavorite_savesEveryLoginOrNone() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");
		AccessToken github = new AccessToken();
		github.setId("admingithub");
		github.setName("adminname");
		github.setProvider(AuthProvider.GITHUB);
		user.setAccessToken(github);

		// the second login's row fails after the first login's was written
		QueryExecutionUtility.executeUpdate(securityDb,
				"ALTER TABLE USERINSIGHTPREFERENCE ADD CONSTRAINT FAVORITE_FAIL CHECK (TYPE <> 'GITHUB')",
				QueryExecutionUtility.NO_PARAMETERS);
		try {
			assertThrows(Exception.class,
					() -> SecurityUserInsightUtils.setInsightFavorite(user, "pid1", "iid1", true));
		} finally {
			QueryExecutionUtility.executeUpdate(securityDb,
					"ALTER TABLE USERINSIGHTPREFERENCE DROP CONSTRAINT FAVORITE_FAIL",
					QueryExecutionUtility.NO_PARAMETERS);
		}
		assertEquals(0L, favoriteRows("pid1", "iid1"));

		SecurityUserInsightUtils.setInsightFavorite(user, "pid1", "iid1", true);
		assertEquals(2L, favoriteRows("pid1", "iid1"));
	}

	private long favoriteRows(String projectId, String insightId) throws Exception {
		return count("SELECT COUNT(*) FROM USERINSIGHTPREFERENCE WHERE PROJECTID=? AND INSIGHTID=? AND FAVORITE=TRUE",
				projectId, insightId);
	}

	///
	/// deleteInsight
	///

	@Test
	void deleteInsight_takesAwayAPersonsAccessToIt() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);
		UnitTestSecurityAuthUtils.createInsight("pid1", "iid1", "insight1", "grid");

		// Give user permission so we can verify via user permission
		User user2 = UnitTestSecurityAuthUtils.createUser("viewer", false);
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		List<Map<String, String>> permissions = List.of(Map.of("userid", user2Id, "permission", "READ_ONLY"));
		SecurityInsightUtils.addInsightUserPermissions(user, "pid1", "iid1", permissions, null);

		// Verify user has permission before deletion
		assertTrue(SecurityUserInsightUtils.userCanViewInsight(user2, "pid1", "iid1"));

		SecurityUserInsightUtils.deleteInsight("pid1", "iid1");

		// Verify user no longer has permission after deletion
		assertFalse(SecurityUserInsightUtils.userCanViewInsight(user2, "pid1", "iid1"));
	}
}
