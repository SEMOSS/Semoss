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

import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.auth.AuthProvider;
import prerna.auth.User;

/**
 * The access a team has to an engine, and what it gives the members of the
 * team.
 */
class SecurityGroupEngineUtilsUnitTests extends AbstractClearedSecurityDbUnitTestsSetup {

	@Test
	void userGroupCanViewEngine_isFalseForSomeoneInNoTeam() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		assertFalse(SecurityGroupEngineUtils.userGroupCanViewEngine(user, "eid1"));
	}

	@Test
	void userGroupCanViewEngine_isFalseWhenTheTeamHasNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		assertFalse(SecurityGroupEngineUtils.userGroupCanViewEngine(user, "eid1"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "OWNER", "EDIT", "READ_ONLY" })
	void userGroupCanViewEngine_isTrueForEveryLevelTheTeamCanHave(String permissionType) throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		// an Author's access has no end date
		String endDate = "OWNER".equals(permissionType) ? null : ZonedDateTime.now().plusDays(2).toString();
		SecurityGroupEngineUtils.addEngineGroupPermission(user, "groupId1", "CUSTOM", "eid1", permissionType, endDate);

		assertTrue(SecurityGroupEngineUtils.userGroupCanViewEngine(user, "eid1"));
	}

	@Test
	void userGroupCanViewEngine_isFalseAfterEndedTeamAccessIsRemoved() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		SecurityGroupEngineUtils.addEngineGroupPermission(user, "groupId1", "CUSTOM", "eid1", "READ_ONLY", null);
		UnitTestSecurityAuthUtils.endTeamGrantYesterday("GROUPENGINEPERMISSION", "ENGINEID", "eid1", "groupId1");

		ExpiredAccessRemoval.removeAllEndedAccess();

		assertFalse(SecurityGroupEngineUtils.userGroupCanViewEngine(user, "eid1"));
		assertNull(SecurityGroupEngineUtils.getGroupDatabasePermission("groupId1", "CUSTOM", "eid1"));
	}

	/**
	 * An ended grant gives no access while its row is still in the table, before
	 * {@link ExpiredAccessRemoval} runs.
	 */
	@Test
	void userGroupCanViewEngine_anEndedGrantStillInTheTableDoesNotCount() throws Exception {
		User owner = UnitTestSecurityAuthUtils.createUser("admin", true);
		User member = UnitTestSecurityAuthUtils.createUser("member", false);
		UnitTestSecurityAuthUtils.createGroup(owner, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserToGroup(owner, "groupId1", "memberid", AuthProvider.NATIVE.getLabel());
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", owner);
		SecurityGroupEngineUtils.addEngineGroupPermission(owner, "groupId1", "CUSTOM", "eid1", "READ_ONLY", null);
		assertTrue(SecurityEngineUtils.userCanViewEngine(member, "eid1"));

		UnitTestSecurityAuthUtils.endTeamGrantYesterday("GROUPENGINEPERMISSION", "ENGINEID", "eid1", "groupId1");

		assertFalse(SecurityGroupEngineUtils.userGroupCanViewEngine(member, "eid1"));
		assertFalse(SecurityEngineUtils.userCanViewEngine(member, "eid1"));
	}

	@Test
	void addEngineGroupPermission_refusesSomeoneWhoIsNotAnOwner() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user2, "groupId1", "CUSTOM");
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		String user2Type = user2.getPrimaryLogin().getLabel();
		UnitTestSecurityAuthUtils.addUserToGroup(user, "groupId1", user2Id, user2Type);

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		IllegalAccessException e = assertThrows(IllegalAccessException.class, () -> SecurityGroupEngineUtils
				.addEngineGroupPermission(user2, "groupId1", "CUSTOM", "eid1", "READ_ONLY", endDate));
		assertEquals("Only this engine's owners can change which teams have access to it.", e.getMessage());
	}

	@Test
	void addEngineGroupPermission_refusesATeamThatAlreadyHasAccess() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		SecurityGroupEngineUtils.addEngineGroupPermission(user, "groupId1", "CUSTOM", "eid1", "OWNER", null);

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SecurityGroupEngineUtils
				.addEngineGroupPermission(user, "groupId1", "CUSTOM", "eid1", "OWNER", null));
		assertEquals("This group already has access to this engine. Please edit the existing permission level.",
				e.getMessage());
	}

	@Test
	void getGroupDatabasePermission_givesTheLevelOfTheTeam() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		SecurityGroupEngineUtils.addEngineGroupPermission(user, "groupId1", "CUSTOM", "eid1", "OWNER", null);

		assertEquals(1, SecurityGroupEngineUtils.getGroupDatabasePermission("groupId1", "CUSTOM", "eid1").intValue());
	}

	@Test
	void getGroupDatabasePermission_isNullForATeamWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		assertNull(SecurityGroupEngineUtils.getGroupDatabasePermission("groupId1", "CUSTOM", "eid1"));
	}

	@Test
	void editDatabaseGroupPermission_refusesAPersonWithNoAccessToTheEngine() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user2, "groupId1", "CUSTOM");
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		String user2Type = user2.getPrimaryLogin().getLabel();
		UnitTestSecurityAuthUtils.addUserToGroup(user, "groupId1", user2Id, user2Type);

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		IllegalAccessException e = assertThrows(IllegalAccessException.class, () -> SecurityGroupEngineUtils
				.editDatabaseGroupPermission(user2, "groupId1", "CUSTOM", "eid1", "READ_ONLY", endDate));
		assertEquals("Only this engine's owners can change which teams have access to it.", e.getMessage());
	}

	@Test
	void editDatabaseGroupPermission_refusesATeamWithNoAccessToTheEngine() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SecurityGroupEngineUtils
				.editDatabaseGroupPermission(user, "groupId1", "CUSTOM", "eid1", "OWNER", endDate));
		assertEquals(
				"Attempting to modify database permission for a group who does not currently have access to the database",
				e.getMessage());
	}

	@Test
	void editDatabaseGroupPermission_refusesAnEditorWhoIsNotAnOwner() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user2, "groupId1", "CUSTOM");
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		String user2Type = user2.getPrimaryLogin().getLabel();
		UnitTestSecurityAuthUtils.addUserToGroup(user, "groupId1", user2Id, user2Type);

		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(user, user2Id, "eid1", "EDIT");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		SecurityGroupEngineUtils.addEngineGroupPermission(user, "groupId1", "CUSTOM", "eid1", "EDIT", endDate);

		IllegalAccessException e = assertThrows(IllegalAccessException.class, () -> SecurityGroupEngineUtils
				.editDatabaseGroupPermission(user2, "groupId1", "CUSTOM", "eid1", "OWNER", endDate));
		assertEquals("Only this engine's owners can change which teams have access to it.", e.getMessage());
	}

	@Test
	void editDatabaseGroupPermission_letsAnOwnerChangeTheLevelOfATeam() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user2, "groupId1", "CUSTOM");
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		String user2Type = user2.getPrimaryLogin().getLabel();
		UnitTestSecurityAuthUtils.addUserToGroup(user, "groupId1", user2Id, user2Type);

		// only an owner changes which teams have access
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(user, user2Id, "eid1", "OWNER");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		SecurityGroupEngineUtils.addEngineGroupPermission(user, "groupId1", "CUSTOM", "eid1", "EDIT", endDate);

		SecurityGroupEngineUtils.editDatabaseGroupPermission(user2, "groupId1", "CUSTOM", "eid1", "READ_ONLY", endDate);

		Integer perm = SecurityGroupEngineUtils.getGroupDatabasePermission("groupId1", "CUSTOM", "eid1");
		assertEquals(3, perm);
	}

	@Test
	void removeDatabaseGroupPermission_refusesSomeoneWhoIsNotAnOwner() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user2, "groupId1", "CUSTOM");
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		String user2Type = user2.getPrimaryLogin().getLabel();
		UnitTestSecurityAuthUtils.addUserToGroup(user, "groupId1", user2Id, user2Type);

		IllegalAccessException e = assertThrows(IllegalAccessException.class,
				() -> SecurityGroupEngineUtils.removeDatabaseGroupPermission(user2, "groupId1", "CUSTOM", "eid1"));
		assertEquals("Only this engine's owners can change which teams have access to it.", e.getMessage());
	}

	@Test
	void removeDatabaseGroupPermission_refusesATeamWithNoAccessToTheEngine() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityGroupEngineUtils.removeDatabaseGroupPermission(user, "groupId1", "CUSTOM", "eid1"));
		assertEquals(
				"Attempting to modify group permission for a user who does not currently have access to the database",
				e.getMessage());
	}

	@Test
	void removeDatabaseGroupPermission_letsAnOwnerTakeAwayTheAccessOfATeam() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user2, "groupId1", "CUSTOM");
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		String user2Type = user2.getPrimaryLogin().getLabel();
		UnitTestSecurityAuthUtils.addUserToGroup(user, "groupId1", user2Id, user2Type);

		// only an owner changes which teams have access
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(user, user2Id, "eid1", "OWNER");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		SecurityGroupEngineUtils.addEngineGroupPermission(user, "groupId1", "CUSTOM", "eid1", "EDIT", endDate);

		SecurityGroupEngineUtils.removeDatabaseGroupPermission(user2, "groupId1", "CUSTOM", "eid1");

		assertNull(SecurityGroupEngineUtils.getGroupDatabasePermission("groupId1", "CUSTOM", "eid1"));
	}

	@Test
	void getGroupsWithAccessToEngine_refusesANullEngineId() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityGroupEngineUtils.getGroupsWithAccessToEngine(user, null, 0, 0));
		assertEquals("Input engineId must not be null or blank", e.getMessage());
	}

	@Test
	void getGroupsWithAccessToEngine_refusesABlankEngineId() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityGroupEngineUtils.getGroupsWithAccessToEngine(user, "   ", 0, 0));
		assertEquals("Input engineId must not be null or blank", e.getMessage());
	}

	@Test
	void getGroupsWithAccessToEngine_refusesSomeoneWhoCannotViewTheEngine() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);

		IllegalAccessException e = assertThrows(IllegalAccessException.class,
				() -> SecurityGroupEngineUtils.getGroupsWithAccessToEngine(user2, "eid1", 0, 0));
		assertEquals("The user does not have access to view this engine", e.getMessage());
	}

	@Test
	void getGroupsWithAccessToEngine_givesTheIdTypeAndLevelOfATeam() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		SecurityGroupEngineUtils.addEngineGroupPermission(user, "groupId1", "CUSTOM", "eid1", "EDIT", endDate);

		List<Map<String, Object>> groups = SecurityGroupEngineUtils.getGroupsWithAccessToEngine(user, "eid1", 0, 0);
		assertEquals(1, groups.size());
		assertEquals("groupId1", groups.get(0).get("ID"));
		assertEquals("CUSTOM", groups.get(0).get("TYPE"));
		assertEquals(2, groups.get(0).get("PERMISSION"));
	}

	@Test
	void getGroupsWithAccessToEngine_pagesTheTeamsInIdOrder() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupA", "CUSTOM");
		UnitTestSecurityAuthUtils.createGroup(user, "groupB", "CUSTOM");
		UnitTestSecurityAuthUtils.createGroup(user, "groupC", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupA", "CUSTOM");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", user);

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		SecurityGroupEngineUtils.addEngineGroupPermission(user, "groupA", "CUSTOM", "eid1", "EDIT", endDate);
		SecurityGroupEngineUtils.addEngineGroupPermission(user, "groupB", "CUSTOM", "eid1", "READ_ONLY", endDate);
		SecurityGroupEngineUtils.addEngineGroupPermission(user, "groupC", "CUSTOM", "eid1", "OWNER", null);

		List<Map<String, Object>> groups = SecurityGroupEngineUtils.getGroupsWithAccessToEngine(user, "eid1", 2, 0);
		assertEquals(List.of("groupA", "groupB"), groups.stream().map(row -> row.get("ID")).toList());

		groups = SecurityGroupEngineUtils.getGroupsWithAccessToEngine(user, "eid1", 2, 1);
		assertEquals(List.of("groupB", "groupC"), groups.stream().map(row -> row.get("ID")).toList());
	}
}
