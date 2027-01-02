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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.InsightAdministrator;
import prerna.engine.impl.pipeline.PlatformOperation;
import prerna.notifications.NotificationDbUtils;
import prerna.om.ThreadStore;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.util.Constants;
import prerna.util.DIHelperTestUtils;
import prerna.util.EmailUtility;
import prerna.util.InsightsRDBMSUtils;
import prerna.util.InternalUtility;
import prerna.util.NotificationConstants;
import prerna.util.QueryExecutionUtility;
import prerna.util.Utility;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * Projects in the security database: adding, changing and deleting them, who
 * can see and change them, and access requests.
 */
class SecurityProjectUtilsUnitTests extends AbstractClearedSecurityDbUnitTestsSetup {

	/** The projects a test put in DIHelper, taken out again after it */
	private List<String> stagedProjects = new ArrayList<>();

	@AfterEach
	void cleanup() throws Exception {
		for (String projectId : stagedProjects) {
			DIHelperTestUtils.removeLoadedProject(projectId);
			DIHelperTestUtils.removeProjectSmssPath(projectId);
		}
		stagedProjects.clear();
		ThreadStore.remove();
	}

	///
	/// projectExists
	///

	@Test
	void projectExists_isFalseForAnUnknownId() {
		boolean exists = SecurityProjectUtils.projectExists("nonExistentProjectId");
		assertFalse(exists);
	}

	@Test
	void projectExists_isTrueForAProjectThatWasAdded() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean exists = SecurityProjectUtils.projectExists("testProjectId");
		assertTrue(exists);
	}

	///
	/// projectIsGlobal
	///

	@Test
	void projectIsGlobal_isFalseForANewProject() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean isGlobal = SecurityProjectUtils.projectIsGlobal("testProjectId");
		assertFalse(isGlobal);
	}

	@Test
	void projectIsGlobal_isTrueOnceTheProjectIsMadeGlobal() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectGlobal(user, "testProjectId", true);

		boolean isGlobal = SecurityProjectUtils.projectIsGlobal("testProjectId");
		assertTrue(isGlobal);
	}

	///
	/// projectIsDiscoverable
	///

	@Test
	void projectIsDiscoverable_isFalseForANewProject() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean discoverable = SecurityProjectUtils.projectIsDiscoverable("testProjectId");
		assertFalse(discoverable);
	}

	@Test
	void projectIsDiscoverable_isTrueOnceTheProjectIsMadeDiscoverable() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", true);

		boolean discoverable = SecurityProjectUtils.projectIsDiscoverable("testProjectId");
		assertTrue(discoverable);
	}

	///
	/// userIsOwner
	///

	@Test
	void userIsOwner_isTrueForTheCreatorOfTheProject() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean isOwner = SecurityProjectUtils.userIsOwner(user, "testProjectId");
		assertTrue(isOwner);
	}

	@Test
	void userIsOwner_isFalseForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean isOwner = SecurityProjectUtils.userIsOwner(user2, "testProjectId");
		assertFalse(isOwner);
	}

	///
	/// userCanViewProject
	///

	@Test
	void userCanViewProject_isTrueForTheOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean canView = SecurityProjectUtils.userCanViewProject(user, "testProjectId");
		assertTrue(canView);
	}

	@Test
	void userCanViewProject_isFalseForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean canView = SecurityProjectUtils.userCanViewProject(user2, "testProjectId");
		assertFalse(canView);
	}

	@Test
	void userCanViewProject_isTrueForAnyoneWhenTheProjectIsGlobal() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectGlobal(user, "testProjectId", true);

		boolean canView = SecurityProjectUtils.userCanViewProject(user2, "testProjectId");
		assertTrue(canView);
	}

	@Test
	void userCanViewProject_isTrueForSomeoneWithReadOnlyAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		assertTrue(SecurityProjectUtils.userCanViewProject(user2, "testProjectId"));
	}

	///
	/// userCanEditProject
	///

	@Test
	void userCanEditProject_isTrueForTheOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean canEdit = SecurityProjectUtils.userCanEditProject(user, "testProjectId");
		assertTrue(canEdit);
	}

	@Test
	void userCanEditProject_isFalseForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean canEdit = SecurityProjectUtils.userCanEditProject(user2, "testProjectId");
		assertFalse(canEdit);
	}

	@Test
	void userCanEditProject_isTrueForAnEditor() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null);

		boolean canEdit = SecurityProjectUtils.userCanEditProject(user2, "testProjectId");
		assertTrue(canEdit);
	}

	@Test
	void userCanEditProject_isFalseForSomeoneWithReadOnlyAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		assertFalse(SecurityProjectUtils.userCanEditProject(user2, "testProjectId"));
	}

	///
	/// getProjectAliasForId
	///

	@Test
	void getProjectAliasForId_isNullForAnUnknownId() {
		String alias = SecurityProjectUtils.getProjectAliasForId("nonExistentId");
		assertNull(alias);
	}

	@Test
	void getProjectAliasForId_returnsTheProjectName() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		String alias = SecurityProjectUtils.getProjectAliasForId("testProjectId");
		assertEquals("testProjectName", alias);
	}

	///
	/// getAllProjectIds
	///

	@Test
	void getAllProjectIds_isEmptyWithNoProjects() {
		List<String> ids = SecurityProjectUtils.getAllProjectIds();
		assertNotNull(ids);
		assertTrue(ids.isEmpty());
	}

	@Test
	void getAllProjectIds_returnsEveryProject() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);

		List<String> ids = SecurityProjectUtils.getAllProjectIds();
		assertNotNull(ids);
		assertEquals(2, ids.size());
		assertTrue(ids.contains("project1"));
		assertTrue(ids.contains("project2"));
	}

	///
	/// getAllProjectIds(List<String> projectTypes)
	///

	@Test
	void getAllProjectIds_keepsOnlyTheTypesGiven() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		SecurityProjectUtils.addProject("agent1", "Agent One", "WORKSPACE", null, false, user);
		SecurityProjectUtils.addProject("blocks1", "Blocks One", "BLOCKS", null, false, user);
		SecurityProjectUtils.addProject("code1", "Code One", "CODE", null, false, user);

		assertEquals(List.of("agent1"), SecurityProjectUtils.getAllProjectIds(List.of("WORKSPACE")));

		List<String> agentsAndBlocks = SecurityProjectUtils.getAllProjectIds(List.of("WORKSPACE", "BLOCKS"));
		assertEquals(2, agentsAndBlocks.size());
		assertTrue(agentsAndBlocks.contains("agent1"));
		assertTrue(agentsAndBlocks.contains("blocks1"));

		assertEquals(3, SecurityProjectUtils.getAllProjectIds(List.of()).size());
		assertTrue(SecurityProjectUtils.getAllProjectIds(List.of("AUTOMATION")).isEmpty());
	}

	///
	/// getGlobalProjectIds
	///

	@Test
	void getGlobalProjectIds_isEmptyWhenNoProjectIsGlobal() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		Set<String> globalIds = SecurityProjectUtils.getGlobalProjectIds();
		assertNotNull(globalIds);
		assertTrue(globalIds.isEmpty());
	}

	@Test
	void getGlobalProjectIds_returnsOnlyTheGlobalProject() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);
		SecurityProjectUtils.setProjectGlobal(user, "project1", true);

		Set<String> globalIds = SecurityProjectUtils.getGlobalProjectIds();
		assertNotNull(globalIds);
		assertEquals(1, globalIds.size());
		assertTrue(globalIds.contains("project1"));
	}

	///
	/// getUserProjectPermission
	///

	@Test
	void getUserProjectPermission_isNullForAnUnknownPerson() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		Integer permission = SecurityProjectUtils.getUserProjectPermission("nonExistentUserId", null, "testProjectId");
		assertNull(permission);
	}

	@Test
	void getUserProjectPermission_isOwnerForTheCreatorOfTheProject() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		Integer permission = SecurityProjectUtils.getUserProjectPermission("adminid", null, "testProjectId");
		assertNotNull(permission);
		assertEquals(AccessPermissionEnum.OWNER.getId(), permission);
	}

	///
	/// getUserProjectPermissions
	///

	@Test
	void getUserProjectPermissions_isEmptyForUnknownPeople() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		List<Pair<String, String>> userIds = List.of(Pair.with("nonExistent1", "NATIVE"),
				Pair.with("nonExistent2", "NATIVE"));
		Map<Pair<String, String>, Integer> permissions = SecurityProjectUtils.getUserProjectPermissions(userIds,
				"testProjectId");
		assertNotNull(permissions);
		assertTrue(permissions.isEmpty());
	}

	@Test
	void getUserProjectPermissions_returnsTheLevelOfEachPerson() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null);
		SecurityProjectUtils.addProjectUser(user, "user3id", null, "testProjectId", "READ_ONLY", null);

		List<Pair<String, String>> userIds = List.of(Pair.with("user2id", "NATIVE"), Pair.with("user3id", "NATIVE"));
		Map<Pair<String, String>, Integer> permissions = SecurityProjectUtils.getUserProjectPermissions(userIds,
				"testProjectId");
		assertNotNull(permissions);
		assertEquals(2, permissions.size());
		assertEquals(AccessPermissionEnum.EDIT.getId(), permissions.get(Pair.with("user2id", "NATIVE")));
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(), permissions.get(Pair.with("user3id", "NATIVE")));
	}

	///
	/// getUserProjectPermissionsWrapper
	///

	@Test
	void getUserProjectPermissionsWrapper_hasARowForAPersonWithAccess() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		List<Pair<String, String>> userIds = List.of(Pair.with("user2id", "NATIVE"));
		try (IRawSelectWrapper wrapper = SecurityProjectUtils.getUserProjectPermissionsWrapper(userIds,
				"testProjectId")) {
			assertNotNull(wrapper);
			assertTrue(wrapper.hasNext());
		}
	}

	///
	/// getCurrentUserProjectLevel
	///

	@Test
	void getCurrentUserProjectLevel_isOwnerForTheCreatorOfTheProject() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertEquals(AccessPermissionEnum.OWNER,
				SecurityProjectUtils.getCurrentUserProjectLevel(user, "testProjectId"));
	}

	@Test
	void getCurrentUserProjectLevel_isNullForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertNull(SecurityProjectUtils.getCurrentUserProjectLevel(user2, "testProjectId"));
	}

	@Test
	void getCurrentUserProjectLevel_isEditForAnEditor() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null);

		assertEquals(AccessPermissionEnum.EDIT,
				SecurityProjectUtils.getCurrentUserProjectLevel(user2, "testProjectId"));
	}

	@Test
	void getCurrentUserProjectLevel_isTheHigherOfOwnAndTeamAccess() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		AdminSecurityGroupUtils teams = AdminSecurityGroupUtils.getInstance(user);
		teams.addGroup(user, "team", "CUSTOM", "a team");
		teams.addUserToGroup(user, "team", "user2id", "NATIVE", null);
		teams.addGroupProjectPermission(user, "team", "CUSTOM", "testProjectId", AccessPermissionEnum.OWNER.getId(),
				null);

		assertEquals(AccessPermissionEnum.OWNER,
				SecurityProjectUtils.getCurrentUserProjectLevel(user2, "testProjectId"));
	}

	///
	/// getCurrentProjectLevelOfPerson
	///

	/**
	 * A person's level comes from their own grant or a custom team, and a public
	 * project gives a person no level of their own.
	 */
	@Test
	void getCurrentProjectLevelOfPerson_countsOwnAndTeamAccessButNotGlobal() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertEquals(AccessPermissionEnum.OWNER,
				SecurityProjectUtils.getCurrentProjectLevelOfPerson("adminid", "NATIVE", "testProjectId"));
		assertNull(SecurityProjectUtils.getCurrentProjectLevelOfPerson("user2id", "NATIVE", "testProjectId"));

		AdminSecurityGroupUtils teams = AdminSecurityGroupUtils.getInstance(user);
		teams.addGroup(user, "team", "CUSTOM", "a team");
		teams.addUserToGroup(user, "team", "user2id", "NATIVE", null);
		teams.addGroupProjectPermission(user, "team", "CUSTOM", "testProjectId", AccessPermissionEnum.EDIT.getId(),
				null);

		assertEquals(AccessPermissionEnum.EDIT,
				SecurityProjectUtils.getCurrentProjectLevelOfPerson("user2id", "NATIVE", "testProjectId"));
		SecurityProjectUtils.setProjectGlobal(user, "testProjectId", true);
		assertNull(SecurityProjectUtils.getCurrentProjectLevelOfPerson("nobodyid", "NATIVE", "testProjectId"));
	}

	///
	/// addProjectUser
	///

	@Test
	void addProjectUser_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.addProjectUser(user2, "user3id", null, "testProjectId", "READ_ONLY", null));
		assertEquals("Insufficient privileges to modify this project's permissions.", ex.getMessage());
	}

	@Test
	void addProjectUser_letsTheAddedPersonViewTheProject() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		assertTrue(SecurityProjectUtils.userCanViewProject(user2, "testProjectId"));
	}

	///
	/// editProjectUserPermission
	///

	@Test
	void editProjectUserPermission_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class, () -> SecurityProjectUtils
				.editProjectUserPermission(user2, "user3id", "NATIVE", "testProjectId", "EDIT", null));
		assertEquals("Insufficient privileges to modify this project's permissions.", ex.getMessage());
	}

	@Test
	void editProjectUserPermission_makesAReadOnlyPersonAnEditor() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		assertFalse(SecurityProjectUtils.userCanEditProject(user2, "testProjectId"));

		SecurityProjectUtils.editProjectUserPermission(user, "user2id", "NATIVE", "testProjectId", "EDIT", null);

		assertTrue(SecurityProjectUtils.userCanEditProject(user2, "testProjectId"));
	}

	///
	/// editProjectUserPermissions (batch)
	///

	@Test
	void editProjectUserPermissions_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		List<Map<String, String>> requests = List.of(Map.of("userid", "user3id", "permission", "EDIT"));

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.editProjectUserPermissions(user2, "testProjectId", requests, null));
		assertEquals("Insufficient privileges to modify this project's permissions.", ex.getMessage());
	}

	@Test
	void editProjectUserPermissions_makesEachReadOnlyPersonAnEditor() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);
		SecurityProjectUtils.addProjectUser(user, "user3id", null, "testProjectId", "READ_ONLY", null);

		Map<String, String> perm1 = new HashMap<>();
		perm1.put("userid", "user2id");
		perm1.put("permission", "EDIT");

		Map<String, String> perm2 = new HashMap<>();
		perm2.put("userid", "user3id");
		perm2.put("permission", "EDIT");

		List<Map<String, String>> requests = List.of(perm1, perm2);
		SecurityProjectUtils.editProjectUserPermissions(user, "testProjectId", requests, null);

		assertTrue(SecurityProjectUtils.userCanEditProject(user2, "testProjectId"));
		assertTrue(SecurityProjectUtils.userCanEditProject(user3, "testProjectId"));
	}

	///
	/// removeProjectUser
	///

	@Test
	void removeProjectUser_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.removeProjectUser(user2, "user3id", null, "testProjectId"));
		assertEquals("Insufficient privileges to modify this project's permissions.", ex.getMessage());
	}

	@Test
	void removeProjectUser_takesThePersonsAccessAway() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		assertTrue(SecurityProjectUtils.userCanViewProject(user2, "testProjectId"));

		SecurityProjectUtils.removeProjectUser(user, "user2id", null, "testProjectId");

		assertFalse(SecurityProjectUtils.userCanViewProject(user2, "testProjectId"));
	}

	///
	/// removeProjectUsers (batch)
	///

	@Test
	void removeProjectUsers_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class, () -> SecurityProjectUtils
				.removeProjectUsers(user2, List.of(Pair.with("user3id", (String) null)), "testProjectId"));
		assertEquals("Insufficient privileges to modify this project's permissions.", ex.getMessage());
	}

	@Test
	void removeProjectUsers_takesEachPersonsAccessAway() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);
		SecurityProjectUtils.addProjectUser(user, "user3id", null, "testProjectId", "EDIT", null);

		assertTrue(SecurityProjectUtils.userCanViewProject(user2, "testProjectId"));
		assertTrue(SecurityProjectUtils.userCanEditProject(user3, "testProjectId"));

		SecurityProjectUtils.removeProjectUsers(user,
				List.of(Pair.with("user2id", (String) null), Pair.with("user3id", (String) null)), "testProjectId");

		assertFalse(SecurityProjectUtils.userCanViewProject(user2, "testProjectId"));
		assertFalse(SecurityProjectUtils.userCanViewProject(user3, "testProjectId"));
	}

	///
	/// addProjectUserPermissions (batch)
	///

	@Test
	void addProjectUserPermissions_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		List<Map<String, String>> permissions = List.of(Map.of("userid", "user3id", "permission", "READ_ONLY"));

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.addProjectUserPermissions(user2, "testProjectId", permissions, null));
		assertEquals("Insufficient privileges to modify this project's permissions.", ex.getMessage());
	}

	@Test
	void addProjectUserPermissions_givesEachPersonTheirAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		Map<String, String> perm1 = new HashMap<>();
		perm1.put("userid", "user2id");
		perm1.put("permission", "READ_ONLY");

		Map<String, String> perm2 = new HashMap<>();
		perm2.put("userid", "user3id");
		perm2.put("permission", "EDIT");

		List<Map<String, String>> permissions = List.of(perm1, perm2);
		SecurityProjectUtils.addProjectUserPermissions(user, "testProjectId", permissions, null);

		assertTrue(SecurityProjectUtils.userCanViewProject(user2, "testProjectId"));
		assertTrue(SecurityProjectUtils.userCanEditProject(user3, "testProjectId"));
	}

	///
	/// setProjectGlobal
	///

	@Test
	void setProjectGlobal_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.setProjectGlobal(user2, "testProjectId", true));
		assertEquals(
				"The user doesn't have the permission to set this project as global. Only the owner or an admin can perform this action.",
				ex.getMessage());
	}

	@Test
	void setProjectGlobal_makesTheProjectGlobal() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertFalse(SecurityProjectUtils.projectIsGlobal("testProjectId"));

		SecurityProjectUtils.setProjectGlobal(user, "testProjectId", true);

		assertTrue(SecurityProjectUtils.projectIsGlobal("testProjectId"));
	}

	///
	/// setProjectDiscoverable
	///

	@Test
	void setProjectDiscoverable_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.setProjectDiscoverable(user2, "testProjectId", true));
		assertEquals(
				"The user doesn't have the permission to set this project as discoverable. Only the owner or an admin can perform this action.",
				ex.getMessage());
	}

	@Test
	void setProjectDiscoverable_makesTheProjectDiscoverable() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertFalse(SecurityProjectUtils.projectIsDiscoverable("testProjectId"));

		SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", true);

		assertTrue(SecurityProjectUtils.projectIsDiscoverable("testProjectId"));
	}

	///
	/// setProjectName
	///

	@Test
	void setProjectName_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.setProjectName(user2, "testProjectId", "newName"));
		assertEquals(
				"The user doesn't have the permission to change the project name. Only the owner or an admin can perform this action.",
				ex.getMessage());
	}

	@Test
	void setProjectName_renamesTheProject() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertEquals("testProjectName", SecurityProjectUtils.getProjectAliasForId("testProjectId"));

		SecurityProjectUtils.setProjectName(user, "testProjectId", "newProjectName");

		assertEquals("newProjectName", SecurityProjectUtils.getProjectAliasForId("testProjectId"));
	}

	///
	/// getProjectOwners
	///

	@Test
	void getProjectOwners_isEmptyForAnUnknownProject() {
		List<String> owners = SecurityProjectUtils.getProjectOwners("nonExistentProject");
		assertNotNull(owners);
		assertTrue(owners.isEmpty());
	}

	@Test
	void getProjectOwners_returnsTheEmailOfTheOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		List<String> owners = SecurityProjectUtils.getProjectOwners("testProjectId");
		assertNotNull(owners);
		assertEquals(1, owners.size());
		assertEquals("admin@test.com", owners.getFirst());
	}

	@Test
	void getProjectOwners_leavesOutAnOwnerWithNoEmail() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(user, "testProjectId", "user2id", "OWNER");
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(user, "testProjectId", "user3id", "OWNER");
		securityDb.insertData("UPDATE SMSS_USER SET EMAIL=NULL WHERE ID='adminid'");
		securityDb.insertData("UPDATE SMSS_USER SET EMAIL=' ' WHERE ID='user2id'");

		assertEquals(List.of("user3@test.com"), SecurityProjectUtils.getProjectOwners("testProjectId"));
	}

	///
	/// getProjectUsers
	///

	@Test
	void getProjectUsers_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.getProjectUsers(user2, "testProjectId", null, null, 10, 0));
		assertEquals("The user does not have access to view this project", ex.getMessage());
	}

	@Test
	void getProjectUsers_hasARowForEachPersonWithAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		List<Map<String, Object>> users = SecurityProjectUtils.getProjectUsers(user, "testProjectId", null, null, 10,
				0);
		assertNotNull(users);
		assertEquals(2, users.size()); // owner + user2
	}

	///
	/// getProjectUsersCount
	///

	@Test
	void getProjectUsersCount_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.getProjectUsersCount(user2, "testProjectId", null, null));
		assertEquals("The user does not have access to view this project", ex.getMessage());
	}

	@Test
	void getProjectUsersCount_countsEachPersonWithAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		long count = SecurityProjectUtils.getProjectUsersCount(user, "testProjectId", null, null);
		assertEquals(2, count); // owner + user2
	}

	///
	/// getProjectUsersNoCredentials
	///

	@Test
	void getProjectUsersNoCredentials_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.getProjectUsersNoCredentials(user2, "testProjectId", null, 10, 0));
		assertEquals("The user does not have access to view this project", ex.getMessage());
	}

	@Test
	void getProjectUsersNoCredentials_listsOnlyThePeopleWithNoAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createUser("user2", false);

		List<Map<String, Object>> users = SecurityProjectUtils.getProjectUsersNoCredentials(user, "testProjectId", null,
				10, 0);

		assertEquals(List.of("user2id"), users.stream().map(row -> row.get("id")).toList());
	}

	///
	/// getUserProjectList
	///

	@Test
	void getUserProjectList_isEmptyForSomeoneWithNoProjects() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);

		List<Map<String, Object>> projects = SecurityProjectUtils.getUserProjectList(user, null);
		assertNotNull(projects);
		assertTrue(projects.isEmpty());
	}

	@Test
	void getUserProjectList_hasARowForEachProjectThePersonOwns() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);

		List<Map<String, Object>> projects = SecurityProjectUtils.getUserProjectList(user, null);
		assertNotNull(projects);
		assertEquals(2, projects.size());
	}

	///
	/// getUserProjectIdList
	///

	@Test
	void getUserProjectIdList_isEmptyForSomeoneWithNoProjects() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);

		// Use includeExplicitUser=true to get only projects where user has explicit
		// permission
		List<String> ids = SecurityProjectUtils.getUserProjectIdList(user, null, false, false, true);
		assertNotNull(ids);
		assertTrue(ids.isEmpty());
	}

	@Test
	void getUserProjectIdList_hasAnIdForEachProjectThePersonOwns() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);

		List<String> ids = SecurityProjectUtils.getUserProjectIdList(user, null, false, false, true);
		assertNotNull(ids);
		assertEquals(2, ids.size());
	}

	///
	/// getFullUserProjectIds
	///

	@Test
	void getFullUserProjectIds_isEmptyForSomeoneWithNoProjects() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);

		List<String> ids = SecurityProjectUtils.getFullUserProjectIds(user);
		assertNotNull(ids);
		assertTrue(ids.isEmpty());
	}

	@Test
	void getFullUserProjectIds_returnsTheProjectThePersonOwns() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);

		List<String> ids = SecurityProjectUtils.getFullUserProjectIds(user);
		assertNotNull(ids);
		assertEquals(1, ids.size());
		assertTrue(ids.contains("project1"));
	}

	///
	/// deleteProject
	///

	@Test
	void deleteProject_removesTheProject() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertTrue(SecurityProjectUtils.projectExists("testProjectId"));

		SecurityProjectUtils.deleteProject(user, "testProjectId");

		assertFalse(SecurityProjectUtils.projectExists("testProjectId"));
	}

	/**
	 * The teams given the project, its insights' people, teams, metadata, frames
	 * and access requests, people's favorites and the GitHub link go with the
	 * project, and another project keeps its own.
	 */
	@Test
	void deleteProject_removesEveryRowOfThatProjectOnly() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User requester = UnitTestSecurityAuthUtils.createUser("requester", false);
		for (String projectId : List.of("testProjectId", "otherProjectId")) {
			String insightId = projectId + "Insight";
			UnitTestSecurityAuthUtils.createProject(projectId, projectId + "Name", user);
			UnitTestSecurityAuthUtils.createInsight(projectId, insightId, "insightName", "grid");
			addProjectRow("INSERT INTO GROUPPROJECTPERMISSION (ID, TYPE, PROJECTID, PERMISSION) VALUES (?,?,?,?)",
					"data", "CUSTOM", projectId, AccessPermissionEnum.READ_ONLY.getId());
			addProjectRow(
					"INSERT INTO USERINSIGHTPERMISSION (USERID, PROJECTID, INSIGHTID, PERMISSION) VALUES (?,?,?,?)",
					"adminid", projectId, insightId, AccessPermissionEnum.OWNER.getId());
			addProjectRow(
					"INSERT INTO GROUPINSIGHTPERMISSION (ID, TYPE, PROJECTID, INSIGHTID, PERMISSION) VALUES (?,?,?,?,?)",
					"data", "CUSTOM", projectId, insightId, AccessPermissionEnum.READ_ONLY.getId());
			addProjectRow(
					"INSERT INTO INSIGHTMETA (PROJECTID, INSIGHTID, METAKEY, METAVALUE, METAORDER) VALUES (?,?,?,?,?)",
					projectId, insightId, "description", "an insight", 0);
			addProjectRow(
					"INSERT INTO INSIGHTFRAMES (PROJECTID, INSIGHTID, TABLENAME, TABLETYPE, COLUMNNAME, COLUMNTYPE) VALUES (?,?,?,?,?,?)",
					projectId, insightId, "FRAME", "GRID", "COLUMN", "STRING");
			addProjectRow(
					"INSERT INTO USERINSIGHTPREFERENCE (USERID, TYPE, PROJECTID, INSIGHTID, FAVORITE, VISIBILITY) VALUES (?,?,?,?,?,?)",
					"adminid", "NATIVE", projectId, insightId, true, true);
			addProjectRow("INSERT INTO GITHUB_PROJECT_LINK (PROJECT_ID, APP_ID, REPO_FULL_NAME) VALUES (?,?,?)",
					projectId, 1L, "owner/" + projectId);
			SecurityInsightUtils.setUserAccessRequest("requesterid", "NATIVE", projectId, "to read it", insightId,
					AccessPermissionEnum.READ_ONLY.getId(), requester);
			SecurityProjectUtils.setProjectFavorite(user, projectId, true);
		}
		Map<String, Long> otherRowsBefore = rowsOfProject("otherProjectId");

		SecurityProjectUtils.deleteProject(user, "testProjectId");

		rowsOfProject("testProjectId").forEach((table, rows) -> assertEquals(0L, rows, table));
		assertEquals(otherRowsBefore, rowsOfProject("otherProjectId"));
		otherRowsBefore.forEach((table, rows) -> assertTrue(rows > 0, table));
	}

	private void addProjectRow(String sql, Object... values) throws Exception {
		QueryExecutionUtility.executeUpdate(securityDb, sql, ps -> {
			for (int i = 0; i < values.length; i++) {
				ps.setObject(i + 1, values[i]);
			}
		});
	}

	/**
	 * Counts a project's rows in each table its delete clears beyond the project's
	 * own row, by the table's name.
	 */
	private Map<String, Long> rowsOfProject(String projectId) throws Exception {
		Map<String, String> projectColumnByTable = new LinkedHashMap<>();
		for (String table : List.of("PROJECTPERMISSION", "GROUPPROJECTPERMISSION", "INSIGHT", "USERINSIGHTPERMISSION",
				"GROUPINSIGHTPERMISSION", "USERPROJECTPREFERENCE", "USERINSIGHTPREFERENCE", "INSIGHTMETA",
				"INSIGHTFRAMES", "INSIGHTACCESSREQUEST")) {
			projectColumnByTable.put(table, "PROJECTID");
		}
		projectColumnByTable.put("GITHUB_PROJECT_LINK", "PROJECT_ID");
		Map<String, Long> rows = new LinkedHashMap<>();
		for (Map.Entry<String, String> entry : projectColumnByTable.entrySet()) {
			rows.put(entry.getKey(),
					count("SELECT COUNT(*) FROM " + entry.getKey() + " WHERE " + entry.getValue() + "=?", projectId));
		}
		return rows;
	}

	///
	/// setProjectFavorite
	///

	@Test
	void setProjectFavorite_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.setProjectFavorite(user2, "testProjectId", true));
		assertEquals("The user doesn't have the permission to favorite this project.", ex.getMessage());
	}

	@Test
	void setProjectFavorite_addsTheProjectToTheFavoritesAndTakesItOut() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);

		SecurityProjectUtils.setProjectFavorite(user, "project1", true);
		assertEquals(List.of("project1"), favorites(user).stream().map(row -> row.get("project_id")).toList());

		SecurityProjectUtils.setProjectFavorite(user, "project1", false);
		assertTrue(favorites(user).isEmpty());
	}

	private static List<Map<String, Object>> favorites(User user) {
		return SecurityProjectUtils.getUserProjectList(user, null, null, true, null, null, null, null, null);
	}

	@Test
	void setProjectFavorite_onAGlobalProjectNeedsAndAddsNoAccess() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectGlobal(user, "testProjectId", true);

		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		String user2Id = user2.getPrimaryLoginToken().getId();
		SecurityProjectUtils.setProjectFavorite(user2, "testProjectId", true);

		List<Map<String, Object>> favorites = SecurityProjectUtils.getUserProjectList(user2, null, null, true, null,
				null, null, null, null);
		assertEquals(1, favorites.size());
		assertEquals("1", favorites.getFirst().get("project_favorite").toString());
		assertEquals("1", SecurityProjectUtils.getUserProjectList(user2, "testProjectId").getFirst()
				.get("project_favorite").toString());
		// the favorite is kept apart from the permissions, so no access row is added
		assertEquals(0L, count("SELECT COUNT(*) FROM PROJECTPERMISSION WHERE USERID=? AND PROJECTID=?", user2Id,
				"testProjectId"));

		SecurityProjectUtils.setProjectFavorite(user2, "testProjectId", false);
		assertTrue(SecurityProjectUtils.getUserProjectList(user2, null, null, true, null, null, null, null, null)
				.isEmpty());
		assertEquals("0", SecurityProjectUtils.getUserProjectList(user2, "testProjectId").getFirst()
				.get("project_favorite").toString());
	}

	///
	/// setProjectVisibility
	///

	@Test
	void setProjectVisibility_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.setProjectVisibility(user2, "testProjectId", true));
		assertEquals("The user doesn't have the permission to show or hide this project.", ex.getMessage());
	}

	@Test
	void setProjectVisibility_hidesAndShowsOnlyThatProject() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createProject("testProjectId2", "testProjectName2", user);

		SecurityProjectUtils.setProjectVisibility(user, "testProjectId", false);

		List<Map<String, Object>> projects = SecurityProjectUtils.getUserProjectList(user, null, null, false, null,
				null, null, null, null);
		assertEquals(1, projects.size());
		assertEquals("testProjectId2", projects.getFirst().get("project_id"));

		SecurityProjectUtils.setProjectVisibility(user, "testProjectId", true);
		assertEquals(2,
				SecurityProjectUtils.getUserProjectList(user, null, null, false, null, null, null, null, null).size());
	}

	///
	/// getAllMetakeys
	///

	@Test
	void getAllMetakeys_listsEveryKeySaved() {
		SecurityProjectUtils.updateMetakeyOptions(List.of(metakey("description", 1), metakey("domain", 2)));

		assertEquals(Set.of("description", "domain"), Set.copyOf(SecurityProjectUtils.getAllMetakeys()));
	}

	/** A metadata key as the front end sends it. */
	private static Map<String, Object> metakey(String name, int order) {
		return Map.of("metakey", name, "singlemulti", "single", "order", order, "displayoptions", "input");
	}

	/** Reads a list of values and how often each is used into one map. */
	private static Map<Object, Long> counts(List<Map<String, Object>> rows, String column) {
		return rows.stream()
				.collect(Collectors.toMap(row -> row.get(column), row -> ((Number) row.get("count")).longValue()));
	}

	///
	/// getMetakeyOptions
	///

	@Test
	void getMetakeyOptions_returnsOnlyTheKeyAskedFor() {
		SecurityProjectUtils.updateMetakeyOptions(List.of(metakey("description", 1), metakey("domain", 2)));

		List<Map<String, Object>> options = SecurityProjectUtils.getMetakeyOptions("description");

		assertEquals(1, options.size());
		assertEquals("description", options.getFirst().get("metakey"));
		assertEquals("single", options.getFirst().get("single_multi"));
		assertEquals("input", options.getFirst().get("display_options"));
	}

	///
	/// updateMetakeyOptions
	///

	@Test
	void updateMetakeyOptions_savesTheKeyGiven() {
		Map<String, Object> option1 = new HashMap<>();
		option1.put("metakey", "description");
		option1.put("singlemulti", "single");
		option1.put("order", 1);
		option1.put("displayoptions", "text");

		List<Map<String, Object>> metaoptions = List.of(option1);

		boolean result = SecurityProjectUtils.updateMetakeyOptions(metaoptions);
		assertTrue(result);

		List<String> metakeys = SecurityProjectUtils.getAllMetakeys();
		assertTrue(metakeys.contains("description"));
	}

	///
	/// getAvailableMetaValues
	///

	@Test
	void getAvailableMetaValues_countsTheProjectsWithEachValue() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);
		SecurityProjectUtils.updateProjectMetadata(user, "project1", Map.of("domain", "Sales"));
		SecurityProjectUtils.updateProjectMetadata(user, "project2", Map.of("domain", List.of("Sales", "Finance")));

		List<String> keys = List.of("domain");
		assertEquals(Map.of("Sales", 2L, "Finance", 1L),
				counts(SecurityProjectUtils.getAvailableMetaValues(null, keys), "METAVALUE"));
		assertEquals(Map.of("Sales", 1L),
				counts(SecurityProjectUtils.getAvailableMetaValues(List.of("project1"), keys), "METAVALUE"));
	}

	///
	/// updateProjectMetadata
	///

	@Test
	void updateProjectMetadata_replacesOnlyTheKeysGiven() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.updateProjectMetadata(user, "testProjectId",
				Map.of("description", "First description", "domain", "Sales"));

		SecurityProjectUtils.updateProjectMetadata(user, "testProjectId", Map.of("description", "Second description"));

		assertEquals(Map.of("description", "Second description", "domain", "Sales"), SecurityProjectUtils
				.getAggregateProjectMetadata("testProjectId", List.of("description", "domain"), false));
	}

	///
	/// getProjectMetadataWrapper
	///

	@Test
	void getProjectMetadataWrapper_readsOnlyTheKeysAskedFor() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.updateProjectMetadata(user, "testProjectId",
				Map.of("description", "Test description", "domain", "Sales"));

		try (IRawSelectWrapper wrapper = SecurityProjectUtils.getProjectMetadataWrapper(List.of("testProjectId"),
				List.of("description"), false)) {
			assertTrue(wrapper.hasNext());
			Object[] row = wrapper.next().getValues();
			assertEquals(List.of("testProjectId", "description", "Test description"), List.of(row[0], row[1], row[2]));
			assertFalse(wrapper.hasNext());
		}
	}

	///
	/// getAggregateProjectMetadata
	///

	/**
	 * Values come back by their saved order, not by the order of the rows.
	 */
	@Test
	void getAggregateProjectMetadata_returnsValuesInTheirSavedOrder() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.updateProjectMetadata(user, "testProjectId", Map.of("tag", List.of("a", "b", "c")));
		// the rows stay where they are and their order is turned around
		QueryExecutionUtility.executeUpdate(securityDb,
				"UPDATE PROJECTMETA SET METAORDER = 10 - METAORDER WHERE PROJECTID=?",
				ps -> ps.setString(1, "testProjectId"));

		assertEquals(List.of("c", "b", "a"),
				SecurityProjectUtils.getAggregateProjectMetadata("testProjectId", List.of("tag"), true).get("tag"));
	}

	@Test
	void getAggregateProjectMetadata_isEmptyForAProjectWithNoMetadata() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertTrue(SecurityProjectUtils.getAggregateProjectMetadata("testProjectId", List.of("description"), false)
				.isEmpty());
	}

	///
	/// checkUserHasAccessToProject
	///

	@Test
	void checkUserHasAccessToProject_isFalseForAnUnknownPerson() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean hasAccess = SecurityProjectUtils.checkUserHasAccessToProject("testProjectId", "nonExistentUserId",
				null);
		assertFalse(hasAccess);
	}

	@Test
	void checkUserHasAccessToProject_isTrueForTheOwner() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean hasAccess = SecurityProjectUtils.checkUserHasAccessToProject("testProjectId", "adminid", null);
		assertTrue(hasAccess);
	}

	///
	/// getProjectsUserHasExplicitAccess
	///

	@Test
	void getProjectsUserHasExplicitAccess_isEmptyForSomeoneWithNoProjects() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);

		Set<String> projects = SecurityProjectUtils.getProjectsUserHasExplicitAccess(user);
		assertNotNull(projects);
		assertTrue(projects.isEmpty());
	}

	@Test
	void getProjectsUserHasExplicitAccess_returnsTheProjectThePersonOwns() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		Set<String> projects = SecurityProjectUtils.getProjectsUserHasExplicitAccess(user);
		assertNotNull(projects);
		assertEquals(1, projects.size());
		assertTrue(projects.contains("testProjectId"));
	}

	///
	/// userHasExplicitAccess
	///

	@Test
	void userHasExplicitAccess_isFalseForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean hasAccess = SecurityProjectUtils.userHasExplicitAccess(user2, "testProjectId");
		assertFalse(hasAccess);
	}

	@Test
	void userHasExplicitAccess_isTrueForTheOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean hasAccess = SecurityProjectUtils.userHasExplicitAccess(user, "testProjectId");
		assertTrue(hasAccess);
	}

	///
	/// canRequestProject
	///

	@Test
	void canRequestProject_isFalseWhenTheProjectIsNotDiscoverable() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		boolean canRequest = SecurityProjectUtils.canRequestProject("testProjectId");
		assertFalse(canRequest);
	}

	@Test
	void canRequestProject_isTrueWhenTheProjectIsDiscoverable() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", true);

		boolean canRequest = SecurityProjectUtils.canRequestProject("testProjectId");
		assertTrue(canRequest);
	}

	///
	/// setUserAccessRequest
	///

	@Test
	void setUserAccessRequest_addsARequestToTheProject() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		SecurityProjectUtils.setUserAccessRequest("user2id", "NATIVE", "testProjectId", "I need access", 3, user2);

		List<Map<String, Object>> requests = SecurityProjectUtils.getUserAccessRequestsByProject("testProjectId");
		assertNotNull(requests);
		assertEquals(1, requests.size());
	}

	///
	/// getUserPendingAccessRequest
	///

	@Test
	void getUserPendingAccessRequest_isMinusOneWithNoRequest() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		int pending = SecurityProjectUtils.getUserPendingAccessRequest(user, "testProjectId");
		assertEquals(-1, pending);
	}

	@Test
	void getUserPendingAccessRequest_aWithdrawnRequestNoLongerWaits() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User secondUser = UnitTestSecurityAuthUtils.createUser("second", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setUserAccessRequest("secondid", "NATIVE", "testProjectId", "reason",
				AccessPermissionEnum.EDIT.getId(), secondUser);
		assertEquals(AccessPermissionEnum.EDIT.getId(),
				SecurityProjectUtils.getUserPendingAccessRequest(secondUser, "testProjectId"));

		assertTrue(OwnAccessRequests.withdraw(OwnAccessRequests.PROJECT, "testProjectId", secondUser));

		assertEquals(-1, SecurityProjectUtils.getUserPendingAccessRequest(secondUser, "testProjectId"));
	}

	///
	/// getUserAccessRequestsByProject
	///

	@Test
	void getUserAccessRequestsByProject_isEmptyWithNoRequests() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		List<Map<String, Object>> requests = SecurityProjectUtils.getUserAccessRequestsByProject("testProjectId");
		assertNotNull(requests);
		assertTrue(requests.isEmpty());
	}

	///
	/// getUserAccessRequestProjectPermission
	///

	@Test
	void getUserAccessRequestProjectPermission_isNullWithNoRequest() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		Integer permission = SecurityProjectUtils.getUserAccessRequestProjectPermission("nonExistentUser", "NATIVE",
				"testProjectId");
		assertNull(permission);
	}

	/**
	 * The same id under another login type is another person, with no request, and
	 * no login type matches the id alone.
	 */
	@Test
	void getUserAccessRequestProjectPermission_matchesTheLoginTypeWhenOneIsGiven() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		SecurityProjectUtils.setUserAccessRequest("user2id", "NATIVE", "testProjectId", "to read it",
				AccessPermissionEnum.READ_ONLY.getId(), user2);

		assertNull(SecurityProjectUtils.getUserAccessRequestProjectPermission("user2id", "GOOGLE", "testProjectId"));
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(),
				SecurityProjectUtils.getUserAccessRequestProjectPermission("user2id", "NATIVE", "testProjectId"));
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(),
				SecurityProjectUtils.getUserAccessRequestProjectPermission("user2id", null, "testProjectId"));
	}

	///
	/// getDiscoverableProjectList
	///

	@Test
	void getDiscoverableProjectList_isEmptyWhenNoProjectIsDiscoverable() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		List<Map<String, Object>> projects = SecurityProjectUtils.getDiscoverableProjectList(null, null);
		assertNotNull(projects);
		assertTrue(projects.isEmpty());
	}

	@Test
	void getDiscoverableProjectList_listsADiscoverableProject() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", true);

		List<Map<String, Object>> projects = SecurityProjectUtils.getDiscoverableProjectList(null, null);
		assertNotNull(projects);
		assertEquals(1, projects.size());
	}

	///
	/// setProjectGlobal and setProjectDiscoverable, when the save fails
	///

	@Test
	void aFailedSaveOfGlobalOrDiscoverableIsAnErrorAndChangesNothing() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectGlobal(user, "testProjectId", false);
		SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", false);

		UnitTestFailingTrigger.install(securityDb, "TEST_REFUSE_PROJECT", "UPDATE", "PROJECT");
		try {
			assertThrows(IllegalArgumentException.class,
					() -> SecurityProjectUtils.setProjectGlobal(user, "testProjectId", true));
			assertThrows(IllegalArgumentException.class,
					() -> SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", true));
		} finally {
			UnitTestFailingTrigger.drop(securityDb, "TEST_REFUSE_PROJECT");
		}

		assertFalse(SecurityProjectUtils.projectIsGlobal("testProjectId"));
		assertFalse(SecurityProjectUtils.projectIsDiscoverable("testProjectId"));
	}

	///
	/// getProjectMarkdown
	///

	@Test
	void getProjectMarkdown_isNullForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityProjectUtils.updateProjectMetadata(user, "testProjectId", Map.of(Constants.MARKDOWN, "# Title"));

		assertNull(SecurityProjectUtils.getProjectMarkdown(user2, "testProjectId"));
	}

	/**
	 * A private project's markdown is read by the people in a team with access and,
	 * once the project is public or discoverable, by everyone.
	 */
	@Test
	void getProjectMarkdown_isGivenThroughATeamOrWhenGlobalOrDiscoverable() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", false);
		SecurityProjectUtils.updateProjectMetadata(user, "testProjectId", Map.of(Constants.MARKDOWN, "# Title"));
		assertEquals("# Title", SecurityProjectUtils.getProjectMarkdown(user, "testProjectId"));
		assertNull(SecurityProjectUtils.getProjectMarkdown(user2, "testProjectId"));

		joinTeamWithProjectAccess(user, "user2id", "testProjectId");
		assertEquals("# Title", SecurityProjectUtils.getProjectMarkdown(user2, "testProjectId"));
		assertNull(SecurityProjectUtils.getProjectMarkdown(user3, "testProjectId"));

		SecurityProjectUtils.setProjectGlobal(user, "testProjectId", true);
		assertEquals("# Title", SecurityProjectUtils.getProjectMarkdown(user3, "testProjectId"));

		SecurityProjectUtils.setProjectGlobal(user, "testProjectId", false);
		SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", true);
		assertEquals("# Title", SecurityProjectUtils.getProjectMarkdown(user3, "testProjectId"));
	}

	/**
	 * Makes a custom team with Read-Only access to a project and puts a native user
	 * in it.
	 */
	private static void joinTeamWithProjectAccess(User admin, String userId, String projectId) throws Exception {
		AdminSecurityGroupUtils teams = AdminSecurityGroupUtils.getInstance(admin);
		teams.addGroup(admin, "team", "CUSTOM", "a team");
		teams.addUserToGroup(admin, "team", userId, "NATIVE", null);
		teams.addGroupProjectPermission(admin, "team", "CUSTOM", projectId, AccessPermissionEnum.READ_ONLY.getId(),
				null);
	}

	@Test
	void getProjectMarkdown_returnsTheMarkdownOnceItIsSaved() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertNull(SecurityProjectUtils.getProjectMarkdown(user, "testProjectId"));

		SecurityProjectUtils.updateProjectMetadata(user, "testProjectId", Map.of(Constants.MARKDOWN, "# Title"));
		assertEquals("# Title", SecurityProjectUtils.getProjectMarkdown(user, "testProjectId"));
	}

	///
	/// addProjectUser - additional edge cases
	///

	@Test
	void addProjectUser_refusesSomeoneWhoAlreadyHasAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		// Try to add the same user again
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null));
		assertEquals("This user already has access to this project. Please edit the existing permission level.",
				ex.getMessage());
	}

	@Test
	void addProjectUser_refusesAnEditorWhoAddsAnOwner() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null);

		// Editor (user2) tries to grant OWNER to user3
		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.addProjectUser(user2, "user3id", null, "testProjectId", "OWNER", null));
		assertEquals("Cannot give owner level access to this project since you are not currently an owner.",
				ex.getMessage());
	}

	@Test
	void addProjectUser_givesTheLevelWhenTheEndDateIsInTheFuture() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		// Add user with an end date (must use ISO format with timezone)
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY",
				"2099-12-31T00:00:00Z");

		Integer permission = SecurityProjectUtils.getUserProjectPermission("user2id", null, "testProjectId");
		assertNotNull(permission);
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(), permission);
	}

	@Test
	void addProjectUser_letsAnEditorGiveReadOnlyAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null);

		// Editor (user2) grants READ_ONLY to user3 - should succeed
		SecurityProjectUtils.addProjectUser(user2, "user3id", null, "testProjectId", "READ_ONLY", null);

		assertTrue(SecurityProjectUtils.userCanViewProject(user3, "testProjectId"));
	}

	///
	/// editProjectUserPermission - additional edge cases
	///

	@Test
	void editProjectUserPermission_refusesToChangeSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class, () -> SecurityProjectUtils
				.editProjectUserPermission(user, "nonExistentUser", "NATIVE", "testProjectId", "EDIT", null));
		assertEquals(
				"Attempting to modify project permission for a user who does not currently have access to the project",
				ex.getMessage());
	}

	@Test
	void editProjectUserPermission_refusesAnEditorWhoChangesAnOwner() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null);

		// Editor (user2) tries to edit owner's (admin) permission
		IllegalAccessException ex = assertThrows(IllegalAccessException.class, () -> SecurityProjectUtils
				.editProjectUserPermission(user2, "adminid", "NATIVE", "testProjectId", "EDIT", null));
		assertEquals("The user doesn't have the high enough permissions to modify this users project permission.",
				ex.getMessage());
	}

	@Test
	void editProjectUserPermission_refusesAnEditorWhoMakesAnOwner() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null);
		SecurityProjectUtils.addProjectUser(user, "user3id", null, "testProjectId", "READ_ONLY", null);

		// Editor (user2) tries to grant OWNER to user3
		IllegalAccessException ex = assertThrows(IllegalAccessException.class, () -> SecurityProjectUtils
				.editProjectUserPermission(user2, "user3id", "NATIVE", "testProjectId", "OWNER", null));
		assertEquals("Cannot give owner level access to this project since you are not currently an owner.",
				ex.getMessage());
	}

	@Test
	void editProjectUserPermission_givesTheLevelWhenTheEndDateIsInTheFuture() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		SecurityProjectUtils.editProjectUserPermission(user, "user2id", "NATIVE", "testProjectId", "EDIT",
				"2099-12-31T00:00:00Z");

		assertTrue(SecurityProjectUtils.userCanEditProject(user2, "testProjectId"));
	}

	///
	/// editProjectUserPermissions (batch) - additional edge cases
	///

	@Test
	void editProjectUserPermissions_refusesToChangeSomeoneWithNoAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		Map<String, String> perm = new HashMap<>();
		perm.put("userid", "user2id");
		perm.put("permission", "EDIT");

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.editProjectUserPermissions(user, "testProjectId", List.of(perm), null));
		assertTrue(ex.getMessage().contains("do not currently have access to the project"));
	}

	@Test
	void editProjectUserPermissions_refusesAnEditorWhoChangesAnOwner() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null);

		Map<String, String> perm = new HashMap<>();
		perm.put("userid", "adminid");
		perm.put("permission", "EDIT");

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.editProjectUserPermissions(user2, "testProjectId", List.of(perm), null));
		assertEquals("As a non-owner, you cannot edit access of an owner.", ex.getMessage());
	}

	@Test
	void editProjectUserPermissions_refusesAnEditorWhoMakesAnOwner() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null);
		SecurityProjectUtils.addProjectUser(user, "user3id", null, "testProjectId", "READ_ONLY", null);

		Map<String, String> perm = new HashMap<>();
		perm.put("userid", "user3id");
		perm.put("permission", "OWNER");

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.editProjectUserPermissions(user2, "testProjectId", List.of(perm), null));
		assertEquals("As a non-owner, you cannot give a user access as an owner.", ex.getMessage());
	}

	///
	/// removeProjectUser - additional edge cases
	///

	@Test
	void removeProjectUser_refusesToRemoveSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.removeProjectUser(user, "nonExistentUser", null, "testProjectId"));
		assertEquals(
				"Attempting to modify user permission for a user who does not currently have access to the project",
				ex.getMessage());
	}

	@Test
	void removeProjectUser_refusesAnEditorWhoRemovesAnOwner() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.removeProjectUser(user2, "adminid", null, "testProjectId"));
		assertEquals("The user doesn't have the high enough permissions to modify this users project permission.",
				ex.getMessage());
	}

	@Test
	void removeProjectUser_letsAPersonRemoveThemselves() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		assertTrue(SecurityProjectUtils.userCanViewProject(user2, "testProjectId"));

		// User removes themselves
		SecurityProjectUtils.removeProjectUser(user2, "user2id", null, "testProjectId");

		assertFalse(SecurityProjectUtils.userCanViewProject(user2, "testProjectId"));
	}

	///
	/// addProjectUserPermissions (batch) - additional edge cases
	///

	@Test
	void addProjectUserPermissions_refusesSomeoneWhoAlreadyHasAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		Map<String, String> perm = new HashMap<>();
		perm.put("userid", "user2id");
		perm.put("permission", "EDIT");

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.addProjectUserPermissions(user, "testProjectId", List.of(perm), null));
		assertTrue(ex.getMessage().contains("already have access"));
	}

	@Test
	void addProjectUserPermissions_refusesAnEditorWhoAddsAnOwner() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null);

		Map<String, String> perm = new HashMap<>();
		perm.put("userid", "user3id");
		perm.put("permission", "OWNER");

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.addProjectUserPermissions(user2, "testProjectId", List.of(perm), null));
		assertEquals("As a non-owner, you cannot add owner user access.", ex.getMessage());
	}

	///
	/// updateProject
	///

	@Test
	void updateProject_changesTheName() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		SecurityProjectUtils.updateProject("testProjectId", "updatedName", "APP", null, false);

		assertEquals("updatedName", SecurityProjectUtils.getProjectAliasForId("testProjectId"));
	}

	@Test
	void updateProject_makesTheProjectGlobal() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertFalse(SecurityProjectUtils.projectIsGlobal("testProjectId"));

		SecurityProjectUtils.updateProject("testProjectId", "testProjectName", "APP", null, true);

		assertTrue(SecurityProjectUtils.projectIsGlobal("testProjectId"));
	}

	///
	/// updateProjectLastEditedDate
	///

	@Test
	void updateProjectLastEditedDate_setsTheDateToNow() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		Timestamp longAgo = Timestamp.valueOf("2020-01-01 00:00:00");
		execute("UPDATE PROJECT SET DATELASTEDITED=? WHERE PROJECTID=?", longAgo, "testProjectId");

		SecurityProjectUtils.updateProjectLastEditedDate("testProjectId");

		Object lastEdited = queryValue("SELECT DATELASTEDITED FROM PROJECT WHERE PROJECTID=?", "testProjectId");
		Timestamp yesterday = Timestamp.valueOf(LocalDateTime.now(ZoneOffset.UTC).minusDays(1));
		assertTrue(((Timestamp) lastEdited).after(yesterday), String.valueOf(lastEdited));
	}

	///
	/// setProjectCompletelyGlobal
	///

	@Test
	void setProjectCompletelyGlobal_needsAPlatformOperation() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertFalse(SecurityProjectUtils.projectIsGlobal("testProjectId"));

		// Only the platform's own work can make a project completely public, so the
		// call is refused until a platform operation is open
		assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.setProjectCompletelyGlobal("testProjectId"));
		try (PlatformOperation operation = PlatformOperation.begin("test seeding")) {
			SecurityProjectUtils.setProjectCompletelyGlobal("testProjectId");
		}

		assertTrue(SecurityProjectUtils.projectIsGlobal("testProjectId"));
	}

	///
	/// getPortalPublishedTimestamp & setPortalPublish
	///

	@Test
	void setPortalPublish_recordsATimestamp() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		// Verify no timestamp before publish
		assertNull(SecurityProjectUtils.getPortalPublishedTimestamp("testProjectId"));

		SecurityProjectUtils.setPortalPublish(user, "testProjectId");

		// Verify timestamp is now set
		LocalDateTime timestamp = SecurityProjectUtils.getPortalPublishedTimestamp("testProjectId");
		assertNotNull(timestamp);
	}

	@Test
	void getPortalPublishedTimestamp_isNullBeforeThePortalIsPublished() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		LocalDateTime timestamp = SecurityProjectUtils.getPortalPublishedTimestamp("testProjectId");
		assertNull(timestamp);
	}

	@Test
	void initPortalPublishedTimestamp_recordsATimestampWhenThereIsNone() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertNull(SecurityProjectUtils.getPortalPublishedTimestamp("testProjectId"));

		assertTrue(SecurityProjectUtils.initPortalPublishedTimestamp("testProjectId"));

		assertNotNull(SecurityProjectUtils.getPortalPublishedTimestamp("testProjectId"));
	}

	@Test
	void initPortalPublishedTimestamp_keepsATimestampAlreadyRecorded() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		SecurityProjectUtils.setPortalPublish(user, "testProjectId");
		LocalDateTime reported = SecurityProjectUtils.getPortalPublishedTimestamp("testProjectId");
		assertNotNull(reported);

		// the IS NULL guard leaves an already recorded timestamp alone, so a container
		// initializing one cannot move a change that another container reported
		assertTrue(SecurityProjectUtils.initPortalPublishedTimestamp("testProjectId"));

		assertEquals(reported, SecurityProjectUtils.getPortalPublishedTimestamp("testProjectId"));
	}

	///
	/// getReactorCompilationTimestamp & setReactorCompilation
	///

	@Test
	void setReactorCompilation_recordsATimestamp() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		// Verify no timestamp before compilation
		assertNull(SecurityProjectUtils.getReactorCompilationTimestamp("testProjectId"));

		SecurityProjectUtils.setReactorCompilation(user, "testProjectId");

		// Verify timestamp is now set
		LocalDateTime timestamp = SecurityProjectUtils.getReactorCompilationTimestamp("testProjectId");
		assertNotNull(timestamp);
	}

	@Test
	void getReactorCompilationTimestamp_isNullBeforeTheReactorsAreCompiled() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		LocalDateTime timestamp = SecurityProjectUtils.getReactorCompilationTimestamp("testProjectId");
		assertNull(timestamp);
	}

	///
	/// approveProjectUserAccessRequests & denyProjectUserAccessRequests
	///

	@Test
	void approveProjectUserAccessRequests_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		List<Map<String, String>> requests = List.of(Map.of("requestid", "someId"));

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.approveProjectUserAccessRequests(user2, "testProjectId", requests, null));
		assertNotNull(ex.getMessage());
	}

	@Test
	void denyProjectUserAccessRequests_refusesACallerWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityProjectUtils.denyProjectUserAccessRequests(user2, "testProjectId", List.of("someId")));
		assertNotNull(ex.getMessage());
	}

	///
	/// getUserProjectList with filter
	///

	@Test
	void getUserProjectList_returnsOneRowForOneProjectId() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Alpha Project", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Beta Project", user);

		// The filter parameter is actually a projectId filter, not a search term
		List<Map<String, Object>> projects = SecurityProjectUtils.getUserProjectList(user, "project1");
		assertNotNull(projects);
		assertEquals(1, projects.size());
	}

	///
	/// giveAccessToDependencies
	///

	@Test
	void giveAccessToDependencies_givesNothingWhenThereAreNoDependencies() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createUser("user2", false);

		Map<String, Object> result = SecurityCatalogDependencyUtils.giveAccessToDependencies(user, "testProjectId",
				"user2id", "NATIVE", "READ_ONLY", null);

		for (String outcome : List.of("alreadyHaveAccess", "accessGranted", "newRequestAdded", "couldNotAddRequest")) {
			assertTrue(((Collection<?>) result.get(outcome)).isEmpty(), outcome);
		}
	}

	@Test
	void giveAccessToDependencies_leavesAnAdminOnlyDependencyToAdmins() {
		User owner = UnitTestSecurityAuthUtils.createUser("owner", false);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		Map<String, Object> result = propagateToAModelWhoseAddsAreAdminOnly(owner);

		assertEquals(List.of("model1"), result.get("couldNotAddRequest"));
		assertNull(SecurityEngineUtils.getUserEnginePermission("user2id", null, "model1"));
	}

	@Test
	void giveAccessToDependencies_letsAnAdminGrantAnAdminOnlyDependency() {
		User admin = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		Map<String, Object> result = propagateToAModelWhoseAddsAreAdminOnly(admin);

		assertEquals(List.of("model1"), result.get("accessGranted"));
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(),
				SecurityEngineUtils.getUserEnginePermission("user2id", null, "model1"));
	}

	/**
	 * Propagates Read-Only access on a project that depends on one model, owned by
	 * the requester, while only admins can give people access to models.
	 */
	private static Map<String, Object> propagateToAModelWhoseAddsAreAdminOnly(User requester) {
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", requester);
		UnitTestSecurityAuthUtils.createEngine("model1", "Model One", IEngine.CATALOG_TYPE.MODEL, requester);
		SecurityCatalogDependencyUtils.setManualDependencies(requester, "testProjectId", "INSIGHTS",
				List.of(new SecurityCatalogDependencyUtils.Dependency("model1", IEngine.CATALOG_TYPE.MODEL.name())));
		// The admin only settings are static, so the ones in place are put back
		// after the call
		CatalogAdminSettings.Loaded adminOnlyBefore = CatalogAdminSettings.loaded;
		CatalogAdminSettings.load(Map.of("ADMIN_ONLY_MODEL_ADD_ACCESS", "true")::get);
		try {
			return SecurityCatalogDependencyUtils.giveAccessToDependencies(requester, "testProjectId", "user2id",
					"NATIVE", "READ_ONLY", null);
		} finally {
			CatalogAdminSettings.loaded = adminOnlyBefore;
		}
	}

	///
	/// getDependencies & getDependencyDetails
	///

	@Test
	void getDependencies_isEmptyForAProjectWithNoDependencies() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		List<Map<String, Object>> deps = SecurityCatalogDependencyUtils.getDependencies("testProjectId", true);
		assertNotNull(deps);
		assertTrue(deps.isEmpty());
	}

	@Test
	void getDependencyDetails_isEmptyForAProjectWithNoDependencies() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		List<Map<String, Object>> deps = SecurityCatalogDependencyUtils.getDependencyDetails("testProjectId", false);
		assertNotNull(deps);
		assertTrue(deps.isEmpty());
	}

	///
	/// getUserDiscoverableProjectList
	///

	@Test
	void getUserDiscoverableProjectList_leavesOutAProjectThatIsNotDiscoverable() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);

		assertTrue(SecurityProjectUtils.getUserDiscoverableProjectList(user2, null, null, null, null, null, null)
				.isEmpty());
	}

	@Test
	void getUserDiscoverableProjectList_listsADiscoverableProject() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", true);

		List<Map<String, Object>> projects = SecurityProjectUtils.getUserDiscoverableProjectList(user2, null, null,
				null, null, null, null);
		assertNotNull(projects);
		assertEquals(1, projects.size());
	}

	/**
	 * A project a custom team gives access to is not one to ask for, and it is
	 * again once the team's access has ended.
	 */
	@Test
	void getUserDiscoverableProjectList_leavesOutAProjectWhileATeamGivesAccess() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", true);
		joinTeamWithProjectAccess(user, "user2id", "testProjectId");

		assertTrue(SecurityProjectUtils.getUserDiscoverableProjectList(user2, null, null, null, null, null, null)
				.isEmpty());

		QueryExecutionUtility.executeUpdate(securityDb, "UPDATE GROUPPROJECTPERMISSION SET ENDDATE=? WHERE PROJECTID=?",
				ps -> {
					ps.setTimestamp(1, Timestamp.valueOf(LocalDateTime.now().minusDays(2)));
					ps.setString(2, "testProjectId");
				});
		assertEquals(1,
				SecurityProjectUtils.getUserDiscoverableProjectList(user2, null, null, null, null, null, null).size());
	}

	///
	/// getUserProjectList with multiple parameters
	///

	@Test
	void getUserProjectList_keepsOnlyTheTypesGivenAndPages() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);
		UnitTestSecurityAuthUtils.createProjectOfType("project3", "Project Three", "CODE", user);

		List<String> types = List.of("APP");
		List<Map<String, Object>> projects = SecurityProjectUtils.getUserProjectList(user, types, null, false, null,
				null, null, "10", "0");
		assertEquals(Set.of("project1", "project2"),
				projects.stream().map(row -> row.get("project_id")).collect(Collectors.toSet()));

		assertEquals(1,
				SecurityProjectUtils.getUserProjectList(user, types, null, false, null, null, null, "10", "1").size());
	}

	@Test
	void getUserProjectList_favoritesOnlyIsEmptyWhenNoProjectIsAFavorite() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertTrue(favorites(user).isEmpty());
	}

	///
	/// getUserProjectIdList - additional cases
	///

	@Test
	void getUserProjectIdList_includesAGlobalProjectWhenAsked() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectGlobal(user, "testProjectId", true);

		List<String> ids = SecurityProjectUtils.getUserProjectIdList(user2, null, true, true, true);
		assertNotNull(ids);
		assertTrue(ids.contains("testProjectId"));
	}

	@Test
	void getUserProjectIdList_includesADiscoverableProjectWhenAsked() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", true);

		List<String> ids = SecurityProjectUtils.getUserProjectIdList(user2, null, false, true, false);
		assertNotNull(ids);
		assertTrue(ids.contains("testProjectId"));
	}

	///
	/// getProjectUsers with search/filter
	///

	@Test
	void getProjectUsers_searchKeepsOnlyThePeopleItMatches() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createUser("searchuser", false);
		SecurityProjectUtils.addProjectUser(user, "searchuserid", null, "testProjectId", "READ_ONLY", null);

		List<Map<String, Object>> users = SecurityProjectUtils.getProjectUsers(user, "testProjectId", "search", null,
				10, 0);

		assertEquals(List.of("searchuserid"), users.stream().map(row -> row.get("id")).toList());
	}

	@Test
	void getProjectUsers_returnsOneRowForALevelOnePersonHolds() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "READ_ONLY", null);

		List<Map<String, Object>> users = SecurityProjectUtils.getProjectUsers(user, "testProjectId", null, "READ_ONLY",
				10, 0);
		assertNotNull(users);
		assertEquals(1, users.size());
	}

	///
	/// setProjectGlobal - toggle back to false
	///

	@Test
	void setProjectGlobal_turnsGlobalOff() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectGlobal(user, "testProjectId", true);

		assertTrue(SecurityProjectUtils.projectIsGlobal("testProjectId"));

		SecurityProjectUtils.setProjectGlobal(user, "testProjectId", false);

		assertFalse(SecurityProjectUtils.projectIsGlobal("testProjectId"));
	}

	///
	/// setProjectDiscoverable - toggle back to false
	///

	@Test
	void setProjectDiscoverable_turnsDiscoverableOff() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", true);

		assertTrue(SecurityProjectUtils.projectIsDiscoverable("testProjectId"));

		SecurityProjectUtils.setProjectDiscoverable(user, "testProjectId", false);

		assertFalse(SecurityProjectUtils.projectIsDiscoverable("testProjectId"));
	}

	///
	/// addProject: the project's row, then its insights
	///

	@Test
	void addProject_registersTheProjectWithItsInsights() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		ThreadStore.setUser(user);
		stageProject("newProject", false, "first", "second");

		SecurityProjectUtils.addProject("newProject", false, user);

		assertTrue(SecurityProjectUtils.projectExists("newProject"));
		assertEquals(2L, count("SELECT COUNT(*) FROM INSIGHT WHERE PROJECTID=?", "newProject"));
		assertEquals(2L, count("SELECT COUNT(*) FROM INSIGHTMETA WHERE PROJECTID=?", "newProject"));
	}

	@Test
	void addProject_aTypeWithoutInsightsOpensNoInsightsDatabase() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		stageUnloadedProject("blocksProject", IProject.PROJECT_TYPE.BLOCKS);

		// The mocked ProjectHelper records any attempt to open an insights
		// database, so the test can check that none is made
		try (MockedStatic<ProjectHelper> projectHelper = mockStatic(ProjectHelper.class)) {
			SecurityProjectUtils.addProject("blocksProject", false, user);
			projectHelper.verify(() -> ProjectHelper.loadInsightsEngine(any(), any()), never());
		}

		assertTrue(SecurityProjectUtils.projectExists("blocksProject"));
		assertEquals("BLOCKS", SecurityProjectUtils.getProjectTypeForId("blocksProject"));
		assertEquals(0L, count("SELECT COUNT(*) FROM INSIGHT WHERE PROJECTID=?", "blocksProject"));
	}

	@Test
	void addProject_aFailedInsightCopyKeepsTheProjectRegistered() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		ThreadStore.setUser(user);
		stageProject("newProject", false, "first", "reject");

		// the second insight fails after the first insight was written
		addCheck("ADD_PROJECT_FAIL", "INSIGHT", "INSIGHTNAME <> 'reject'");
		try {
			assertDoesNotThrow(() -> SecurityProjectUtils.addProject("newProject", false, user));
		} finally {
			dropCheck("ADD_PROJECT_FAIL", "INSIGHT");
		}

		// the project's row was committed before the insights, which are all rolled
		// back
		assertTrue(SecurityProjectUtils.projectExists("newProject"));
		assertEquals(0L, count("SELECT COUNT(*) FROM INSIGHT WHERE PROJECTID=?", "newProject"));
		assertEquals(0L, count("SELECT COUNT(*) FROM INSIGHTMETA WHERE PROJECTID=?", "newProject"));
	}

	@Test
	void addProject_aFailedProjectRowCopiesNoInsights() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		ThreadStore.setUser(user);
		stageProject("newProject", false, "first", "second");

		addCheck("ADD_PROJECT_ROW_FAIL", "PROJECT", "PROJECTID <> 'newProject'");
		try {
			assertDoesNotThrow(() -> SecurityProjectUtils.addProject("newProject", false, user));
		} finally {
			dropCheck("ADD_PROJECT_ROW_FAIL", "PROJECT");
		}

		assertFalse(SecurityProjectUtils.projectExists("newProject"));
		assertEquals(0L, count("SELECT COUNT(*) FROM INSIGHT WHERE PROJECTID=?", "newProject"));
	}

	@Test
	void addProject_aReloadDropsTheInsightThatIsGoneAndItsPermissions() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		ThreadStore.setUser(user);
		UnitTestSecurityAuthUtils.createUser("second", false);
		stageRegisteredProject(user);
		Path smss = stageProject("reloaded", true, "kept");

		SecurityProjectUtils.addProject("reloaded", true, user);

		assertTrue(SecurityProjectUtils.projectIsGlobal("reloaded"));
		assertEquals(1L, count("SELECT COUNT(*) FROM INSIGHT WHERE PROJECTID=?", "reloaded"));
		assertEquals(1L, count("SELECT COUNT(*) FROM USERINSIGHTPERMISSION WHERE PROJECTID=? AND INSIGHTID=?",
				"reloaded", "keptId"));
		assertEquals(0L, count("SELECT COUNT(*) FROM USERINSIGHTPERMISSION WHERE PROJECTID=? AND INSIGHTID=?",
				"reloaded", "goneId"));
		assertEquals("false", Utility.loadProperties(smss.toString()).getProperty(Constants.RELOAD_INSIGHTS));
	}

	@Test
	void addProject_aReloadDropsTheTeamGrantsOfAnInsightThatIsGone() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		ThreadStore.setUser(user);
		UnitTestSecurityAuthUtils.createUser("second", false);
		stageRegisteredProject(user);
		UnitTestSecurityAuthUtils.createGroup(user, "readers", "CUSTOM");
		// "teamOnly" is shared with a team and with no one directly
		UnitTestSecurityAuthUtils.createInsight("reloaded", "teamOnlyId", "teamOnly", "grid");
		for (String insightId : List.of("keptId", "goneId", "teamOnlyId")) {
			SecurityGroupInsightsUtils.addInsightGroupPermission(user, "readers", "CUSTOM", "reloaded", insightId,
					"READ_ONLY", null);
		}
		stageProject("reloaded", true, "kept");

		SecurityProjectUtils.addProject("reloaded", true, user);

		String teamGrants = "SELECT COUNT(*) FROM GROUPINSIGHTPERMISSION WHERE PROJECTID=? AND INSIGHTID=?";
		assertEquals(1L, count(teamGrants, "reloaded", "keptId"));
		assertEquals(0L, count(teamGrants, "reloaded", "goneId"));
		assertEquals(0L, count(teamGrants, "reloaded", "teamOnlyId"));
	}

	@Test
	void addProject_aFailedReloadKeepsTheInsightsAndTheirPermissions() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		ThreadStore.setUser(user);
		UnitTestSecurityAuthUtils.createUser("second", false);
		stageRegisteredProject(user);
		Path smss = stageProject("reloaded", true, "kept", "reject");

		addCheck("RELOAD_FAIL", "INSIGHT", "INSIGHTNAME <> 'reject'");
		try {
			assertDoesNotThrow(() -> SecurityProjectUtils.addProject("reloaded", true, user));
		} finally {
			dropCheck("RELOAD_FAIL", "INSIGHT");
		}

		// the project's row was updated before the insights; its insights and the
		// permissions of the insight that is gone are as they were
		assertTrue(SecurityProjectUtils.projectIsGlobal("reloaded"));
		assertEquals(2L, count("SELECT COUNT(*) FROM INSIGHT WHERE PROJECTID=?", "reloaded"));
		assertEquals(1L, count("SELECT COUNT(*) FROM USERINSIGHTPERMISSION WHERE PROJECTID=? AND INSIGHTID=?",
				"reloaded", "goneId"));
		// the reload is not asked for again
		assertEquals("false", Utility.loadProperties(smss.toString()).getProperty(Constants.RELOAD_INSIGHTS));
	}

	/**
	 * Registers the project "reloaded" with the insights "kept" and "gone", each
	 * shared with the second user.
	 */
	private void stageRegisteredProject(User user) throws Exception {
		UnitTestSecurityAuthUtils.createProject("reloaded", "reloadedName", user);
		for (String insightId : List.of("keptId", "goneId")) {
			UnitTestSecurityAuthUtils.createInsight("reloaded", insightId, insightId.replace("Id", ""), "grid");
			SecurityInsightUtils.addInsightUser(user, "secondid", null, "reloaded", insightId, "READ_ONLY", null);
		}
	}

	///
	/// createInsightsDatabase: the security rows read in one transaction
	///

	@Test
	void createInsightsDatabase_copiesTheInsightsAndTheirMetadata() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		ThreadStore.setUser(user);
		UnitTestSecurityAuthUtils.createProject("exported", "exportedName", user);
		SecurityInsightUtils.addInsight(user, "exported", "insightId", "insightName", true, "grid", false, -1, null,
				null, false, List.of("AddPanel(0);"), null);
		SecurityInsightUtils.updateInsightTags(user, "exported", "insightId", List.of("tagged"));
		stageLoadedProject("exported");
		Path folder = Files.createDirectories(dbDir.resolve("exported_" + UUID.randomUUID()));

		File databaseFile = SecurityProjectUtils.createInsightsDatabase(user, "exported", folder.toString());

		assertTrue(databaseFile.isFile());
		try (IRDBMSEngine exported = InsightsRDBMSUtils.generateInsightsDatabase("exported", RdbmsTypeEnum.H2_DB,
				folder.toString())) {
			assertEquals(List.of("insightId:insightName"),
					QueryExecutionUtility.queryList(exported, "SELECT ID, QUESTION_NAME FROM QUESTION_ID",
							QueryExecutionUtility.NO_PARAMETERS, rs -> rs.getString(1) + ":" + rs.getString(2)));
			assertEquals(List.of("tagged"),
					QueryExecutionUtility.queryList(exported, "SELECT METAVALUE FROM INSIGHTMETA WHERE INSIGHTID=?",
							ps -> ps.setString(1, "insightId"), rs -> rs.getString(1)));
		}
	}

	@Test
	void createInsightsDatabase_aFailureLeavesNoFile() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		ThreadStore.setUser(user);
		UnitTestSecurityAuthUtils.createProject("exported", "exportedName", user);
		SecurityInsightUtils.addInsight(user, "exported", "insightId", "insightName", true, "grid", false, -1, null,
				null, false, List.of("AddPanel(0);"), null);
		// A recipe that cannot be read makes the copy fail
		QueryExecutionUtility.executeUpdate(securityDb, "UPDATE INSIGHT SET RECIPE=? WHERE INSIGHTID=?", ps -> {
			ps.setString(1, "{not a recipe");
			ps.setString(2, "insightId");
		});
		stageLoadedProject("exported");
		Path folder = Files.createDirectories(dbDir.resolve("exported_" + UUID.randomUUID()));

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> SecurityProjectUtils.createInsightsDatabase(user, "exported", folder.toString()));
		assertEquals("Error occurred creating the insights database", e.getMessage());
		assertFalse(new File(folder.toFile(), "insights_database.mv.db").exists());
	}

	/**
	 * Puts a loaded project in DIHelper whose insights database is H2, as
	 * createInsightsDatabase reads it.
	 */
	private void stageLoadedProject(String projectId) {
		IRDBMSEngine insightsDb = mock(IRDBMSEngine.class);
		when(insightsDb.getQueryUtil()).thenReturn(SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB));
		InternalUtility.setLoadedProject(projectId, loadedProject(projectId, insightsDb));
		stagedProjects.add(projectId);
	}

	/**
	 * A loaded project with its smss properties and the insights database given, as
	 * Utility.getProject reads it.
	 */
	private static IProject loadedProject(String projectId, IRDBMSEngine insightsDb) {
		IProject project = mock(IProject.class);
		when(project.getEngineId()).thenReturn(projectId);
		when(project.getCatalogType()).thenReturn(IEngine.CATALOG_TYPE.PROJECT);
		when(project.getSmssProp()).thenReturn(new Properties());
		when(project.getInsightDatabase()).thenReturn(insightsDb);
		return project;
	}

	/**
	 * Writes the smss file of a project of the given type that is not loaded, and
	 * points DIHelper at it, as addProject reads it. The smss names no insights
	 * database.
	 */
	private void stageUnloadedProject(String projectId, IProject.PROJECT_TYPE projectType) throws Exception {
		Path folder = Files.createDirectories(dbDir.resolve(projectId + "_" + UUID.randomUUID()));
		Properties props = new Properties();
		props.setProperty(Constants.PROJECT, projectId);
		props.setProperty(Constants.PROJECT_ALIAS, projectId + "Name");
		props.setProperty(Constants.PROJECT_ENUM_TYPE, projectType.name());
		Path smss = UnitTestSecurityAuthUtils.createSmssFileFromProps(props, folder, projectId + ".smss");
		InternalUtility.setProjectSmssPath(projectId, smss.toString());
		stagedProjects.add(projectId);
	}

	/**
	 * Writes a project's smss file, and puts the project in DIHelper as loaded,
	 * with an insights database that has the insights named, each with a tag, as
	 * addProject reads them. Each insight's id is its name and "Id".
	 *
	 * @return the smss file
	 */
	private Path stageProject(String projectId, boolean reloadInsights, String... insightNames) throws Exception {
		Path folder = Files.createDirectories(dbDir.resolve(projectId + "_" + UUID.randomUUID()));
		IRDBMSEngine insightsDb = InsightsRDBMSUtils.generateInsightsDatabase(projectId, RdbmsTypeEnum.H2_DB,
				folder.toString());
		InsightAdministrator admin = new InsightAdministrator(insightsDb);
		for (String insightName : insightNames) {
			String insightId = insightName + "Id";
			admin.addInsight(insightId, insightName, "grid", new String[] { "AddPanel(0);" }, true, false, -1, null,
					null, false, null);
			admin.updateInsightTags(insightId, List.of(insightName + "Tag"));
		}
		InternalUtility.setLoadedProject(projectId, loadedProject(projectId, insightsDb));
		stagedProjects.add(projectId);

		Properties props = new Properties();
		props.setProperty(Constants.PROJECT, projectId);
		props.setProperty(Constants.PROJECT_ALIAS, projectId + "Name");
		props.setProperty(Constants.RELOAD_INSIGHTS, String.valueOf(reloadInsights));
		Path smss = UnitTestSecurityAuthUtils.createSmssFileFromProps(props, folder, projectId + ".smss");
		InternalUtility.setProjectSmssPath(projectId, smss.toString());
		return smss;
	}

	///
	/// access request decisions and permission changes: one transaction, then
	/// notifications
	///

	@Test
	void approveProjectUserAccessRequests_notifiesOnlyAfterTheApprovalIsSaved() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User secondUser = UnitTestSecurityAuthUtils.createUser("second", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setUserAccessRequest("secondid", "NATIVE", "testProjectId", "reason", 2, secondUser);
		List<Map<String, String>> requests = List.of(Map.of("requestid", pendingRequestId("testProjectId"), "userid",
				"secondid", "type", "NATIVE", "permission", "EDIT"));

		// Utility runs as usual except that the notification database reads as
		// enabled; notifications and emails are mocked so the test sees whether and
		// when they are sent
		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				MockedStatic<NotificationDbUtils> notifications = mockStatic(NotificationDbUtils.class);
				MockedStatic<EmailUtility> emails = mockStatic(EmailUtility.class)) {
			utility.when(Utility::isNotificationDatabaseEnabled).thenReturn(true);
			notifications.when(() -> NotificationDbUtils.createNotification(any(), any(), any(), any(), any(), any(),
					any(), any(), any(), any(), any())).thenAnswer(invocation -> {
						// the save has committed: no transaction holds the connection, and
						// a read sees the grant and the approval
						assertFalse(insideSecurityTransaction());
						assertEquals(AccessPermissionEnum.EDIT.getId(),
								SecurityProjectUtils.getUserProjectPermission("secondid", null, "testProjectId"));
						assertTrue(SecurityProjectUtils.getUserAccessRequestsByProject("testProjectId").isEmpty());
						return null;
					});

			SecurityProjectUtils.approveProjectUserAccessRequests(user, "testProjectId", requests, null);

			notifications.verify(
					() -> NotificationDbUtils.createNotification(eq(user), eq("secondid"), eq("NATIVE"),
							eq("testProjectId"), eq(NotificationConstants.Type.REQUEST_APPROVAL),
							eq(NotificationConstants.APP_CATALOG), any(), isNull(), eq("EDIT"), isNull(), any()),
					times(1));
			emails.verify(() -> EmailUtility.sendAccessRequestApprovalEmailNotification(user, "secondid", "NATIVE",
					"testProjectId", "EDIT", null, EmailUtility.RESOURCE_TYPE.PROJECT), times(1));
		}
	}

	@Test
	void approveProjectUserAccessRequests_aFailedApprovalSavesNothingAndTellsNoOne() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User secondUser = UnitTestSecurityAuthUtils.createUser("second", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setUserAccessRequest("secondid", "NATIVE", "testProjectId", "reason", 2, secondUser);
		List<Map<String, String>> requests = List.of(Map.of("requestid", pendingRequestId("testProjectId"), "userid",
				"secondid", "type", "NATIVE", "permission", "EDIT"));

		// marking the request approved fails after the grant was written
		addCheck("APPROVE_FAIL", "PROJECTACCESSREQUEST", "APPROVER_DECISION <> 'APPROVED'");
		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				MockedStatic<NotificationDbUtils> notifications = mockStatic(NotificationDbUtils.class);
				MockedStatic<EmailUtility> emails = mockStatic(EmailUtility.class)) {
			utility.when(Utility::isNotificationDatabaseEnabled).thenReturn(true);

			IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
					() -> SecurityProjectUtils.approveProjectUserAccessRequests(user, "testProjectId", requests, null));
			assertEquals("An error occurred while approving the access requests", e.getMessage());
			notifications.verifyNoInteractions();
			emails.verifyNoInteractions();
		} finally {
			dropCheck("APPROVE_FAIL", "PROJECTACCESSREQUEST");
		}

		assertNull(SecurityProjectUtils.getUserProjectPermission("secondid", null, "testProjectId"));
		assertEquals(1, SecurityProjectUtils.getUserAccessRequestsByProject("testProjectId").size());
	}

	@Test
	void denyProjectUserAccessRequests_tellsTheProjectsRequestersOnlyAfterTheDenialIsSaved() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User secondUser = UnitTestSecurityAuthUtils.createUser("second", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createProject("otherProjectId", "otherProjectName", user);
		SecurityProjectUtils.setUserAccessRequest("secondid", "NATIVE", "testProjectId", "reason", 2, secondUser);
		SecurityProjectUtils.setUserAccessRequest("secondid", "NATIVE", "otherProjectId", "reason", 3, secondUser);
		String requestId = pendingRequestId("testProjectId");
		String otherRequestId = pendingRequestId("otherProjectId");

		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				MockedStatic<NotificationDbUtils> notifications = mockStatic(NotificationDbUtils.class)) {
			utility.when(Utility::isNotificationDatabaseEnabled).thenReturn(true);
			notifications.when(() -> NotificationDbUtils.createNotification(any(), any(), any(), any(), any(), any(),
					any(), any(), any(), any())).thenAnswer(invocation -> {
						// the denial has committed: no transaction holds the connection,
						// and a read sees it
						assertFalse(insideSecurityTransaction());
						assertTrue(SecurityProjectUtils.getUserAccessRequestsByProject("testProjectId").isEmpty());
						return null;
					});

			// a request of another project is neither denied nor told
			SecurityProjectUtils.denyProjectUserAccessRequests(user, "testProjectId",
					List.of(requestId, otherRequestId));

			notifications.verify(() -> NotificationDbUtils.createNotification(eq(user), eq("secondid"), eq("NATIVE"),
					eq("testProjectId"), eq(NotificationConstants.Type.REQUEST_DENIAL),
					eq(NotificationConstants.APP_CATALOG), any(), isNull(), eq("EDIT"), any()), times(1));
			notifications.verify(() -> NotificationDbUtils.createNotification(any(), any(), any(), eq("otherProjectId"),
					any(), any(), any(), any(), any(), any()), never());
		}

		assertEquals(1, SecurityProjectUtils.getUserAccessRequestsByProject("otherProjectId").size());
	}

	@Test
	void denyProjectUserAccessRequests_aFailedDenialDeniesNoneAndTellsNoOne() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User secondUser = UnitTestSecurityAuthUtils.createUser("second", true);
		User thirdUser = UnitTestSecurityAuthUtils.createUser("third", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.setUserAccessRequest("secondid", "NATIVE", "testProjectId", "reason", 2, secondUser);
		SecurityProjectUtils.setUserAccessRequest("thirdid", "NATIVE", "testProjectId", "reason", 3, thirdUser);
		List<String> requestIds = new ArrayList<>();
		for (Map<String, Object> request : SecurityProjectUtils.getUserAccessRequestsByProject("testProjectId")) {
			requestIds.add(request.get("ID").toString());
		}

		// the third person's request cannot be denied, so neither is
		addCheck("DENY_FAIL", "PROJECTACCESSREQUEST", "REQUEST_USERID <> 'thirdid' OR APPROVER_DECISION <> 'DENIED'");
		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				MockedStatic<NotificationDbUtils> notifications = mockStatic(NotificationDbUtils.class)) {
			utility.when(Utility::isNotificationDatabaseEnabled).thenReturn(true);

			IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
					() -> SecurityProjectUtils.denyProjectUserAccessRequests(user, "testProjectId", requestIds));
			assertEquals("An error occurred while updating user access request", e.getMessage());
			notifications.verifyNoInteractions();
		} finally {
			dropCheck("DENY_FAIL", "PROJECTACCESSREQUEST");
		}

		assertEquals(2, SecurityProjectUtils.getUserAccessRequestsByProject("testProjectId").size());
	}

	@Test
	void addProjectUserPermissions_notifiesOnlyAfterEveryoneIsSaved() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("second", false);
		UnitTestSecurityAuthUtils.createUser("third", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		List<Map<String, String>> permissions = List.of(Map.of("userid", "secondid", "permission", "READ_ONLY"),
				Map.of("userid", "thirdid", "permission", "EDIT"));

		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				MockedStatic<NotificationDbUtils> notifications = mockStatic(NotificationDbUtils.class)) {
			utility.when(Utility::isNotificationDatabaseEnabled).thenReturn(true);
			notifications.when(() -> NotificationDbUtils.createNotification(any(), any(), any(), any(), any(), any(),
					any(), any(), any(), any(), any())).thenAnswer(invocation -> {
						// the save has committed: no transaction holds the connection, and
						// a read sees everyone it added
						assertFalse(insideSecurityTransaction());
						assertEquals(AccessPermissionEnum.READ_ONLY.getId(),
								SecurityProjectUtils.getUserProjectPermission("secondid", null, "testProjectId"));
						assertEquals(AccessPermissionEnum.EDIT.getId(),
								SecurityProjectUtils.getUserProjectPermission("thirdid", null, "testProjectId"));
						return null;
					});

			SecurityProjectUtils.addProjectUserPermissions(user, "testProjectId", permissions, null);

			notifications.verify(() -> NotificationDbUtils.createNotification(any(), any(), any(), eq("testProjectId"),
					eq(NotificationConstants.Type.USER_ADDITION), eq(NotificationConstants.APP_CATALOG), any(), any(),
					any(), isNull(), any()), times(2));
		}
	}

	@Test
	void addProjectUserPermissions_aFailedSaveAddsNoOneAndTellsNoOne() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("second", false);
		UnitTestSecurityAuthUtils.createUser("third", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		List<Map<String, String>> permissions = List.of(Map.of("userid", "secondid", "permission", "READ_ONLY"),
				Map.of("userid", "thirdid", "permission", "EDIT"));

		// the second grant fails after the first was written
		addCheck("ADD_FAIL", "PROJECTPERMISSION", "USERID <> 'thirdid'");
		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				MockedStatic<NotificationDbUtils> notifications = mockStatic(NotificationDbUtils.class)) {
			utility.when(Utility::isNotificationDatabaseEnabled).thenReturn(true);

			IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
					() -> SecurityProjectUtils.addProjectUserPermissions(user, "testProjectId", permissions, null));
			assertEquals("An error occurred adding user permissions for this project", e.getMessage());
			notifications.verifyNoInteractions();
		} finally {
			dropCheck("ADD_FAIL", "PROJECTPERMISSION");
		}

		assertNull(SecurityProjectUtils.getUserProjectPermission("secondid", null, "testProjectId"));
		assertNull(SecurityProjectUtils.getUserProjectPermission("thirdid", null, "testProjectId"));
	}

	@Test
	void editProjectUserPermissions_notifiesOnlyAfterTheChangeIsSaved() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("second", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		SecurityProjectUtils.addProjectUser(user, "secondid", null, "testProjectId", "READ_ONLY", null);
		List<Map<String, String>> requests = List
				.of(Map.of("userid", "secondid", "type", "NATIVE", "permission", "EDIT"));

		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				MockedStatic<NotificationDbUtils> notifications = mockStatic(NotificationDbUtils.class)) {
			utility.when(Utility::isNotificationDatabaseEnabled).thenReturn(true);
			notifications.when(() -> NotificationDbUtils.createNotification(any(), any(), any(), any(), any(), any(),
					any(), any(), any(), any(), any())).thenAnswer(invocation -> {
						// the save has committed: no transaction holds the connection, and
						// a read sees the change
						assertFalse(insideSecurityTransaction());
						assertEquals(AccessPermissionEnum.EDIT.getId(),
								SecurityProjectUtils.getUserProjectPermission("secondid", null, "testProjectId"));
						return null;
					});

			SecurityProjectUtils.editProjectUserPermissions(user, "testProjectId", requests, null);

			notifications.verify(() -> NotificationDbUtils.createNotification(eq(user), eq("secondid"), any(),
					eq("testProjectId"), eq(NotificationConstants.Type.PERMISSION_CHANGE),
					eq(NotificationConstants.APP_CATALOG), any(), eq("READ_ONLY"), eq("EDIT"), isNull(), any()),
					times(1));
		}
	}

	///
	/// setProjectVisibility: every login or none
	///

	@Test
	void setProjectVisibility_savesEveryLoginOrNone() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		// A second login, so the visibility is saved as one row per login
		AccessToken github = new AccessToken();
		github.setId("admingithub");
		github.setName("adminname");
		github.setProvider(AuthProvider.GITHUB);
		user.setAccessToken(github);

		// the second login's row fails after the first login's was written
		addCheck("VISIBILITY_FAIL", "USERPROJECTPREFERENCE", "TYPE <> 'GITHUB'");
		try {
			assertThrows(Exception.class,
					() -> SecurityProjectUtils.setProjectVisibility(user, "testProjectId", false));
		} finally {
			dropCheck("VISIBILITY_FAIL", "USERPROJECTPREFERENCE");
		}
		assertEquals(0L, count("SELECT COUNT(*) FROM USERPROJECTPREFERENCE WHERE PROJECTID=? AND VISIBILITY=FALSE",
				"testProjectId"));

		SecurityProjectUtils.setProjectVisibility(user, "testProjectId", false);
		assertEquals(2L, count("SELECT COUNT(*) FROM USERPROJECTPREFERENCE WHERE PROJECTID=? AND VISIBILITY=FALSE",
				"testProjectId"));
	}

	///
	/// getProjectDisplayNamesByIds
	///

	@Test
	void projectNamesAreReadForMoreIdsThanOneListOfValuesHolds() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("first", "First", user);
		UnitTestSecurityAuthUtils.createProject("middle", "Middle", user);
		UnitTestSecurityAuthUtils.createProject("last", "Last", user);
		List<String> ids = new ArrayList<>();
		for (int i = 0; i < 1200; i++) {
			ids.add("missing" + i);
		}
		ids.set(0, "first");
		ids.set(600, "middle");
		ids.set(1199, "last");

		try (MockedStatic<QueryExecutionUtility> queries = mockStatic(QueryExecutionUtility.class,
				CALLS_REAL_METHODS)) {
			assertEquals(Map.of("first", "First", "middle", "Middle", "last", "Last"),
					SecurityProjectUtils.getProjectDisplayNamesByIds(ids));
			// the ids are read in parts that stay under every database's limit on the
			// values of one IN list
			queries.verify(
					() -> QueryExecutionUtility.flushRsToMap(any(IDatabaseEngine.class), any(SelectQueryStruct.class)),
					times(3));
		}
		assertEquals(Map.of(), SecurityProjectUtils.getProjectDisplayNamesByIds(List.of()));
	}

	private static String pendingRequestId(String projectId) {
		List<Map<String, Object>> pending = SecurityProjectUtils.getUserAccessRequestsByProject(projectId);
		assertEquals(1, pending.size());
		return pending.getFirst().get("ID").toString();
	}

}
