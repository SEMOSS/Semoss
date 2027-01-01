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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.auth.AuthProvider;
import prerna.auth.User;

/**
 * The access a team has to a project, and what it gives the members of the
 * team.
 */
class SecurityGroupProjectUtilsUnitTests extends AbstractClearedSecurityDbUnitTestsSetup {

	@Test
	void userGroupCanViewProject_isFalseForSomeoneInNoTeam() {
		// create test user
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);

		// create project as user
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		// check to see if user can view project
		assertFalse(SecurityGroupProjectUtils.userGroupCanViewProject(user, "pid1"));
	}

	@Test
	void userGroupCanViewProject_isFalseWhenTheTeamHasNoAccess() {
		// create test user
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);

		// create Group
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");

		// Set user token to group
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");

		// create project as user
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		// check to see if user can view project
		assertFalse(SecurityGroupProjectUtils.userGroupCanViewProject(user, "pid1"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "OWNER", "EDIT", "READ_ONLY" })
	void userGroupCanViewProject_isTrueForATeamWithAnyLevel(String permissionType) throws IllegalAccessException {
		// create test user
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);

		// create Group
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");

		// Set user token to group
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");

		// create project as user
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		// end date within reason; an Author's access has none
		String endDate = "OWNER".equals(permissionType) ? null : ZonedDateTime.now().plusDays(2).toString();

		// assign permsission
		SecurityGroupProjectUtils.addProjectGroupPermission(user, "groupId1", "CUSTOM", "pid1", permissionType,
				endDate);

		// check to see if user can view project
		assertTrue(SecurityGroupProjectUtils.userGroupCanViewProject(user, "pid1"));
	}

	@Test
	void userGroupCanViewProject_isFalseOnceEndedTeamAccessIsRemoved() throws Exception {
		// create test user
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);

		// create Group
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");

		// Set user token to group
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");

		// create project as user
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		// assign permission, which has since ended
		SecurityGroupProjectUtils.addProjectGroupPermission(user, "groupId1", "CUSTOM", "pid1", "READ_ONLY", null);
		UnitTestSecurityAuthUtils.endTeamGrantYesterday("GROUPPROJECTPERMISSION", "PROJECTID", "pid1", "groupId1");

		ExpiredAccessRemoval.removeAllEndedAccess();

		// check to see if user can view project
		assertFalse(SecurityGroupProjectUtils.userGroupCanViewProject(user, "pid1"));
		assertNull(SecurityGroupProjectUtils.getGroupProjectPermission("groupId1", "CUSTOM", "pid1"));
	}

	/**
	 * An ended grant gives no access while its row is still in the table, before
	 * {@link ExpiredAccessRemoval} runs.
	 */
	@Test
	void userGroupCanViewProject_ignoresEndedTeamAccessStillInTheTable() throws Exception {
		User owner = UnitTestSecurityAuthUtils.createUser("admin", true);
		User member = UnitTestSecurityAuthUtils.createUser("member", false);
		UnitTestSecurityAuthUtils.createGroup(owner, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserToGroup(owner, "groupId1", "memberid", AuthProvider.NATIVE.getLabel());
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", owner);
		SecurityGroupProjectUtils.addProjectGroupPermission(owner, "groupId1", "CUSTOM", "pid1", "READ_ONLY", null);
		assertTrue(SecurityProjectUtils.userCanViewProject(member, "pid1"));

		UnitTestSecurityAuthUtils.endTeamGrantYesterday("GROUPPROJECTPERMISSION", "PROJECTID", "pid1", "groupId1");

		assertFalse(SecurityGroupProjectUtils.userGroupCanViewProject(member, "pid1"));
		assertFalse(SecurityProjectUtils.userCanViewProject(member, "pid1"));
	}

	@Test
	void addProjectGroupPermission_refusesSomeoneWhoDoesNotOwnTheProject() throws Exception {
		// create user, group, and project
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		// create second user and add user to group
		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user2, "groupId1", "CUSTOM");
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		String user2Type = user2.getPrimaryLogin().getLabel();
		UnitTestSecurityAuthUtils.addUserToGroup(user, "groupId1", user2Id, user2Type);

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		// try to give user2 permissions as user2. Not allowed
		IllegalAccessException e = assertThrows(IllegalAccessException.class, () -> SecurityGroupProjectUtils
				.addProjectGroupPermission(user2, "groupId1", "CUSTOM", "pid1", "READ_ONLY", endDate));
		assertEquals("Only this project's owners can change which teams have access to it.", e.getMessage());
	}

	@Test
	void addProjectGroupPermission_refusesATeamThatAlreadyHasAccess() throws Exception {
		// create user, group, and project
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		SecurityGroupProjectUtils.addProjectGroupPermission(user, "groupId1", "CUSTOM", "pid1", "OWNER", null);

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SecurityGroupProjectUtils
				.addProjectGroupPermission(user, "groupId1", "CUSTOM", "pid1", "OWNER", null));
		assertEquals("This group already has access to this project. Please edit the existing permission level.",
				e.getMessage());
	}

	@Test
	void getGroupProjectPermission_returnsTheTeamsLevel() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		SecurityGroupProjectUtils.addProjectGroupPermission(user, "groupId1", "CUSTOM", "pid1", "OWNER", null);

		assertEquals(1, SecurityGroupProjectUtils.getGroupProjectPermission("groupId1", "CUSTOM", "pid1").intValue());
	}

	@Test
	void getGroupProjectPermission_isNullForATeamWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		assertNull(SecurityGroupProjectUtils.getGroupProjectPermission("groupId1", "CUSTOM", "pid1"));
	}

	@Test
	void editProjectGroupPermission_refusesSomeoneWithNoAccessOfTheirOwn() throws Exception {
		// create user, group, and project
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		// create second user and add user to group
		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user2, "groupId1", "CUSTOM");
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		String user2Type = user2.getPrimaryLogin().getLabel();
		UnitTestSecurityAuthUtils.addUserToGroup(user, "groupId1", user2Id, user2Type);

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		// try to give user2 permissions as user2. Not allowed
		IllegalAccessException e = assertThrows(IllegalAccessException.class, () -> SecurityGroupProjectUtils
				.editProjectGroupPermission(user2, "groupId1", "CUSTOM", "pid1", "READ_ONLY", endDate));
		assertEquals("Only this project's owners can change which teams have access to it.", e.getMessage());
	}

	@Test
	void editProjectGroupPermission_refusesATeamWithNoAccess() {
		// create user, group, and project
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SecurityGroupProjectUtils
				.editProjectGroupPermission(user, "groupId1", "CUSTOM", "pid1", "OWNER", endDate));
		assertEquals(
				"Attempting to modify group project permission for a group who does not currently have access to the project",
				e.getMessage());
	}

	@Test
	void editProjectGroupPermission_refusesAnEditor() throws Exception {
		// create user, group, and project
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		// create second user and add user to group
		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user2, "groupId1", "CUSTOM");
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		String user2Type = user2.getPrimaryLogin().getLabel();
		UnitTestSecurityAuthUtils.addUserToGroup(user, "groupId1", user2Id, user2Type);

		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(user, "pid1", user2Id, "EDIT");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		SecurityGroupProjectUtils.addProjectGroupPermission(user, "groupId1", "CUSTOM", "pid1", "EDIT", endDate);

		// an editor cannot change which teams have access, only an owner can
		IllegalAccessException e = assertThrows(IllegalAccessException.class, () -> SecurityGroupProjectUtils
				.editProjectGroupPermission(user2, "groupId1", "CUSTOM", "pid1", "OWNER", endDate));
		assertEquals("Only this project's owners can change which teams have access to it.", e.getMessage());
	}

	@Test
	void editProjectGroupPermission_letsAnOwnerChangeTheTeamsLevel() throws Exception {
		// create user, group, and project
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		// create second user and add user to group
		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user2, "groupId1", "CUSTOM");
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		String user2Type = user2.getPrimaryLogin().getLabel();
		UnitTestSecurityAuthUtils.addUserToGroup(user, "groupId1", user2Id, user2Type);

		// only an owner changes which teams have access
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(user, "pid1", user2Id, "OWNER");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		SecurityGroupProjectUtils.addProjectGroupPermission(user, "groupId1", "CUSTOM", "pid1", "EDIT", endDate);

		// set to read only
		SecurityGroupProjectUtils.editProjectGroupPermission(user2, "groupId1", "CUSTOM", "pid1", "READ_ONLY", endDate);

		// verify read only
		Integer perm = SecurityGroupProjectUtils.getGroupProjectPermission("groupId1", "CUSTOM", "pid1");
		assertEquals(3, perm);
	}

	@Test
	void removeProjectGroupPermission_refusesSomeoneWhoDoesNotOwnTheProject() throws Exception {
		// create user, group, and project
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		// create second user and add user to group
		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user2, "groupId1", "CUSTOM");
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		String user2Type = user2.getPrimaryLogin().getLabel();
		UnitTestSecurityAuthUtils.addUserToGroup(user, "groupId1", user2Id, user2Type);

		// try to give user2 permissions as user2. Not allowed
		IllegalAccessException e = assertThrows(IllegalAccessException.class,
				() -> SecurityGroupProjectUtils.removeProjectGroupPermission(user2, "groupId1", "CUSTOM", "pid1"));
		assertEquals("Only this project's owners can change which teams have access to it.", e.getMessage());
	}

	@Test
	void removeProjectGroupPermission_refusesATeamWithNoAccess() {
		// create user, group, and project
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityGroupProjectUtils.removeProjectGroupPermission(user, "groupId1", "CUSTOM", "pid1"));
		assertEquals(
				"Attempting to modify group permission for a user who does not currently have access to the project",
				e.getMessage());
	}

	@Test
	void removeProjectGroupPermission_letsAnOwnerRemoveTheTeamsAccess() throws Exception {
		// create user, group, and project
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user, "groupId1", "CUSTOM");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", user);

		// create second user and add user to group
		User user2 = UnitTestSecurityAuthUtils.createUser("notadmin", false);
		UnitTestSecurityAuthUtils.addUserTokenToGroup(user2, "groupId1", "CUSTOM");
		String user2Id = user2.getAccessToken(AuthProvider.NATIVE).getId();
		String user2Type = user2.getPrimaryLogin().getLabel();
		UnitTestSecurityAuthUtils.addUserToGroup(user, "groupId1", user2Id, user2Type);

		// only an owner changes which teams have access
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(user, "pid1", user2Id, "OWNER");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		SecurityGroupProjectUtils.addProjectGroupPermission(user, "groupId1", "CUSTOM", "pid1", "EDIT", endDate);

		SecurityGroupProjectUtils.removeProjectGroupPermission(user2, "groupId1", "CUSTOM", "pid1");

		// verify permissions removed
		assertNull(SecurityGroupProjectUtils.getGroupProjectPermission("groupId1", "CUSTOM", "pid1"));
	}

}
