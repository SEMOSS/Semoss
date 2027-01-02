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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.javatuples.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.algorithm.api.DataFrameTypeEnum;
import prerna.algorithm.api.ITableDataFrame;
import prerna.algorithm.api.SemossDataType;
import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.ds.OwlTemporalEngineMeta;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.pipeline.PlatformOperation;
import prerna.util.QueryExecutionUtility;

/**
 * Insights in the security database: adding, changing and deleting them, who
 * can see and change them, and access requests.
 */
class SecurityInsightUtilsUnitTests extends AbstractClearedSecurityDbUnitTestsSetup {

	///
	/// getInsight
	///

	@Test
	void getInsight_refusesAnInsightThatDoesNotExist() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertThrows(IllegalArgumentException.class,
				() -> SecurityInsightUtils.getInsight("testProjectId", "nonExistentId"));
	}

	///
	/// getUserInsightIdList
	///

	@Test
	void getUserInsightIdList_isEmptyWhenTheProjectHasNoInsights() {
		User user = UnitTestSecurityAuthUtils.createUser("user1", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		List<String> insightIds = SecurityInsightUtils.getUserInsightIdList(user, true, true);
		assertNotNull(insightIds);
		assertTrue(insightIds.isEmpty());
	}

	@Test
	void getUserInsightIdList_listsTheInsightsOfAProjectThePersonOwns() throws IllegalAccessException {
		User user1 = UnitTestSecurityAuthUtils.createUser("user1", false);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user1);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight2", "Insight Two", "grid");

		// user2 owns the project too
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(user1, "testProjectId", "user2id", "OWNER");

		List<String> insightIds = SecurityInsightUtils.getUserInsightIdList(user2, true, true);
		assertNotNull(insightIds);
		assertFalse(insightIds.isEmpty());
		assertTrue(insightIds.contains("insight1") && insightIds.contains("insight2"));
	}

	@Test
	void getUserInsightIdList_listsAPublicInsightOfAPublicProjectOnlyWhenAsked() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("user1", false);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user2);
		UnitTestSecurityAuthUtils.createInsight("project2", "insight2", "Insight Two", "grid");
		SecurityProjectUtils.setProjectGlobal(user2, "project2", true);
		SecurityInsightUtils.setInsightGlobalWithinProject(user2, "project2", "insight2", true);

		assertEquals(List.of("insight1"), SecurityInsightUtils.getUserInsightIdList(user, false, true));
		assertEquals(Set.of("insight1", "insight2"),
				Set.copyOf(SecurityInsightUtils.getUserInsightIdList(user, true, true)));
	}

	///
	/// insightNameExists
	///

	@Test
	void insightNameExists_isNullForANameNoInsightHas() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		String insightId = SecurityInsightUtils.insightNameExists("testProjectId", "NonExistentInsight");
		assertNull(insightId);
	}

	@Test
	void insightNameExists_returnsTheIdOfTheInsightWithTheName() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		String insightId = SecurityInsightUtils.insightNameExists("testProjectId", "TestInsightName");
		assertEquals("testInsightId", insightId);
	}

	@Test
	void insightNameExists_ignoresCase() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		String insightId = SecurityInsightUtils.insightNameExists("testProjectId", "testinsightname");
		assertEquals("testInsightId", insightId);
	}

	///
	/// insightNameExistsMinusId
	///

	@Test
	void insightNameExistsMinusId_isFalseForANameNoInsightHas() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		boolean exists = SecurityInsightUtils.insightNameExistsMinusId("testProjectId", "OtherInsightName",
				"testInsightId");
		assertFalse(exists);
	}

	@Test
	void insightNameExistsMinusId_isTrueWhenAnotherInsightHasTheName() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId2", "OtherInsightName", "grid");

		boolean exists = SecurityInsightUtils.insightNameExistsMinusId("testProjectId", "OtherInsightName",
				"testInsightId");
		assertTrue(exists);
	}

	@Test
	void insightNameExistsMinusId_isFalseForTheInsightsOwnName() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		boolean exists = SecurityInsightUtils.insightNameExistsMinusId("testProjectId", "TestInsightName",
				"testInsightId");
		assertFalse(exists);
	}

	///
	/// getUserEditableInsights
	///

	@Test
	void getUserEditableInsights_isEmptyForSomeoneWithNoProjectAccess() {
		User owner = UnitTestSecurityAuthUtils.createUser("owner", false);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", owner);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight1", "Insight One", "grid");

		List<Map<String, Object>> insights = SecurityInsightUtils.getUserEditableInsights(user2, "testProjectId");
		assertNotNull(insights);
		assertTrue(insights.isEmpty());
	}

	@Test
	void getUserEditableInsights_listsEveryInsightForAProjectOwner() {
		User owner = UnitTestSecurityAuthUtils.createUser("owner", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", owner);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight2", "Insight Two", "grid");

		List<Map<String, Object>> insights = SecurityInsightUtils.getUserEditableInsights(owner, "testProjectId");
		assertNotNull(insights);
		assertEquals(2, insights.size());
	}

	@Test
	void getUserEditableInsights_listsOnlyTheInsightsAProjectEditorWasGiven() throws IllegalAccessException {
		User owner = UnitTestSecurityAuthUtils.createUser("owner", false);
		User editor = UnitTestSecurityAuthUtils.createUser("editor", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", owner);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight2", "Insight Two", "grid");
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(owner, "testProjectId", "editorid", "EDIT");
		assertTrue(SecurityInsightUtils.getUserEditableInsights(editor, "testProjectId").isEmpty());

		SecurityInsightUtils.addInsightUser(owner, "editorid", "NATIVE", "testProjectId", "insight2", "EDIT", null);

		assertEquals(List.of("insight2"),
				insightIds(SecurityInsightUtils.getUserEditableInsights(editor, "testProjectId")));
	}

	private static List<Object> insightIds(List<Map<String, Object>> rows) {
		return rows.stream().map(row -> row.get("project_insight_id")).toList();
	}

	///
	/// insightIsGlobal
	///

	@Test
	void insightIsGlobal_isFalseForAPrivateInsight() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		boolean isGlobal = SecurityInsightUtils.insightIsGlobal("testProjectId", "testInsightId");
		assertFalse(isGlobal);
	}

	@Test
	void setInsightGlobalWithinProject_aFailedSaveIsAnError() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		addCheck("TEST_REFUSE_GLOBAL", "INSIGHT", "GLOBAL = FALSE");
		try {
			IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> SecurityInsightUtils
					.setInsightGlobalWithinProject(user, "testProjectId", "testInsightId", true));
			assertEquals("An error occurred saving whether the insight is public", ex.getMessage());
		} finally {
			dropCheck("TEST_REFUSE_GLOBAL", "INSIGHT");
		}
		assertFalse(SecurityInsightUtils.insightIsGlobal("testProjectId", "testInsightId"));
	}

	///
	/// userCanViewInsight
	///

	@Test
	void userCanViewInsight_isTrueForAProjectOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		boolean canView = SecurityInsightUtils.userCanViewInsight(user, "testProjectId", "testInsightId");
		assertTrue(canView);
	}

	@Test
	void userCanViewInsight_isFalseForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		boolean canView = SecurityInsightUtils.userCanViewInsight(user2, "testProjectId", "testInsightId");
		assertFalse(canView);
	}

	@Test
	void userCanViewInsight_letsSomeoneWithNoAccessViewAGlobalInsight() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		SecurityInsightUtils.setInsightGlobalWithinProject(user, "testProjectId", "testInsightId", true);

		boolean canView = SecurityInsightUtils.userCanViewInsight(user2, "testProjectId", "testInsightId");
		assertTrue(canView);
	}

	@Test
	void userCanViewInsight_isTrueForSomeoneWithReadOnlyAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "READ_ONLY", null);

		assertTrue(SecurityInsightUtils.userCanViewInsight(user2, "testProjectId", "testInsightId"));
	}

	///
	/// userCanEditInsight
	///

	@Test
	void userCanEditInsight_isTrueForAProjectOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		boolean canEdit = SecurityInsightUtils.userCanEditInsight(user, "testProjectId", "testInsightId");
		assertTrue(canEdit);
	}

	@Test
	void userCanEditInsight_isFalseForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		boolean canEdit = SecurityInsightUtils.userCanEditInsight(user2, "testProjectId", "testInsightId");
		assertFalse(canEdit);
	}

	@Test
	void userCanEditInsight_isTrueForAnEditor() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "EDIT", null);

		assertTrue(SecurityInsightUtils.userCanEditInsight(user2, "testProjectId", "testInsightId"));
	}

	@Test
	void userCanEditInsight_isFalseForSomeoneWithReadOnlyAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "READ_ONLY", null);

		assertFalse(SecurityInsightUtils.userCanEditInsight(user2, "testProjectId", "testInsightId"));
	}

	///
	/// userIsInsightOwner
	///

	@Test
	void userIsInsightOwner_isTrueForAProjectOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		boolean isOwner = SecurityInsightUtils.userIsInsightOwner(user, "testProjectId", "testInsightId");
		assertTrue(isOwner);
	}

	@Test
	void userIsInsightOwner_isFalseForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		boolean isOwner = SecurityInsightUtils.userIsInsightOwner(user2, "testProjectId", "testInsightId");
		assertFalse(isOwner);
	}

	@Test
	void userIsInsightOwner_isTrueForSomeoneGivenOwnerOnTheInsight() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "OWNER", null);

		assertTrue(SecurityInsightUtils.userIsInsightOwner(user2, "testProjectId", "testInsightId"));
	}

	@Test
	void userIsInsightOwner_isFalseForAnEditor() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "EDIT", null);

		assertFalse(SecurityInsightUtils.userIsInsightOwner(user2, "testProjectId", "testInsightId"));
	}

	///
	/// setInsightGlobalWithinProject
	///

	@Test
	void setInsightGlobalWithinProject_refusesSomeoneWhoIsNotAnOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		IllegalAccessException ex = assertThrows(IllegalAccessException.class, () -> SecurityInsightUtils
				.setInsightGlobalWithinProject(user2, "testProjectId", "testInsightId", true));
		assertEquals(
				"The user doesn't have the permission to set this insight as global. Only the owner or an admin can perform this action.",
				ex.getMessage());
	}

	@Test
	void setInsightGlobalWithinProject_makesAPrivateInsightGlobal() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		assertFalse(SecurityInsightUtils.insightIsGlobal("testProjectId", "testInsightId"));

		SecurityInsightUtils.setInsightGlobalWithinProject(user, "testProjectId", "testInsightId", true);

		assertTrue(SecurityInsightUtils.insightIsGlobal("testProjectId", "testInsightId"));
	}

	///
	/// setInsightFavorite
	///

	@Test
	void setInsightFavorite_refusesSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityInsightUtils.setInsightFavorite(user2, "testProjectId", "testInsightId", true));
		assertEquals("The user doesn't have the permission to modify this insight", ex.getMessage());
	}

	@Test
	void setInsightFavorite_addsTheInsightToTheFavoritesAndTakesItOut() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight2", "Insight Two", "grid");

		SecurityInsightUtils.setInsightFavorite(user, "testProjectId", "insight1", true);

		List<Map<String, Object>> favorites = SecurityInsightUtils.searchUserInsights(user, null, null, true, null,
				null, null, null);
		assertEquals(1, favorites.size());
		assertEquals("insight1", favorites.getFirst().get("project_insight_id"));
		assertEquals("1", favorites.getFirst().get("insight_favorite").toString());

		SecurityInsightUtils.setInsightFavorite(user, "testProjectId", "insight1", false);
		assertTrue(SecurityInsightUtils.searchUserInsights(user, null, null, true, null, null, null, null).isEmpty());
	}

	@Test
	void setInsightFavorite_givesNoAccess() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityProjectUtils.setProjectGlobal(user, "testProjectId", true);

		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		SecurityInsightUtils.setInsightFavorite(user2, "testProjectId", "testInsightId", true);

		// the favorite is kept apart from the permissions, so the private insight
		// stays private
		assertFalse(SecurityInsightUtils.userCanViewInsight(user2, "testProjectId", "testInsightId"));
		assertEquals(0L, count("SELECT COUNT(*) FROM USERINSIGHTPERMISSION WHERE USERID=? AND INSIGHTID=?",
				user2.getPrimaryLoginToken().getId(), "testInsightId"));
	}

	///
	/// setInsightVisibility
	///

	@Test
	void setInsightVisibility_refusesSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityInsightUtils.setInsightVisibility(user2, "testProjectId", "testInsightId", false));
		assertEquals("The user doesn't have the permission to modify this insight", ex.getMessage());
	}

	@Test
	void setInsightVisibility_hidesAndShowsOnlyThatInsight() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight2", "Insight Two", "grid");

		SecurityInsightUtils.setInsightVisibility(user, "testProjectId", "insight1", false);

		List<Map<String, Object>> insights = SecurityInsightUtils.searchUserInsights(user, null, null, false, null,
				null, null, null);
		assertEquals(1, insights.size());
		assertEquals("insight2", insights.getFirst().get("project_insight_id"));

		SecurityInsightUtils.setInsightVisibility(user, "testProjectId", "insight1", true);
		assertEquals(2,
				SecurityInsightUtils.searchUserInsights(user, null, null, false, null, null, null, null).size());
	}

	///
	/// addInsight
	///

	@Test
	void addInsight_savesTheInsightUnderItsName() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertNull(SecurityInsightUtils.insightNameExists("testProjectId", "NewInsight"));

		SecurityInsightUtils.addInsight(user, "testProjectId", "newInsightId", "NewInsight", false, "grid", false, 0,
				null, null, false, null, null);

		String insightId = SecurityInsightUtils.insightNameExists("testProjectId", "NewInsight");
		assertEquals("newInsightId", insightId);
	}

	///
	/// addUserInsightCreator
	///

	@Test
	void addUserInsightCreator_makesTheCreatorAnOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		// Verify no permission initially
		Integer permission = SecurityInsightUtils.getUserInsightPermission("adminid", null, "testProjectId",
				"testInsightId");
		assertNull(permission);

		// Add user as creator (owner)
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");

		// Verify owner permission was added
		permission = SecurityInsightUtils.getUserInsightPermission("adminid", null, "testProjectId", "testInsightId");
		assertNotNull(permission);
		assertEquals(1, permission); // OWNER permission
	}

	///
	/// updateInsight
	///

	@Test
	void updateInsight_changesTheNameAndMakesTheInsightGlobal() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "OriginalName", "grid");

		assertEquals("testInsightId", SecurityInsightUtils.insightNameExists("testProjectId", "OriginalName"));
		assertFalse(SecurityInsightUtils.insightIsGlobal("testProjectId", "testInsightId"));

		// Update the insight name and make it global
		SecurityInsightUtils.updateInsight(user, "testProjectId", "testInsightId", "UpdatedName", true, "grid", false,
				0, null, null, false, null, null);

		assertNull(SecurityInsightUtils.insightNameExists("testProjectId", "OriginalName"));
		assertEquals("testInsightId", SecurityInsightUtils.insightNameExists("testProjectId", "UpdatedName"));
		assertTrue(SecurityInsightUtils.insightIsGlobal("testProjectId", "testInsightId"));
	}

	///
	/// updateInsightName
	///

	@Test
	void updateInsightName_replacesTheOldName() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "OriginalName", "grid");

		assertEquals("testInsightId", SecurityInsightUtils.insightNameExists("testProjectId", "OriginalName"));

		SecurityInsightUtils.updateInsightName(user, "testProjectId", "testInsightId", "UpdatedName");

		assertNull(SecurityInsightUtils.insightNameExists("testProjectId", "OriginalName"));
		assertEquals("testInsightId", SecurityInsightUtils.insightNameExists("testProjectId", "UpdatedName"));
	}

	///
	/// updateInsightCache
	///

	@Test
	void updateInsightCache_savesTheCacheSettings() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		SecurityInsightUtils.updateInsightCache(user, "testProjectId", "testInsightId", true, 60, "0 0 * * *", null,
				true);

		Map<String, Object> details = SecurityInsightUtils.getSpecificInsightCacheDetails("testProjectId",
				"testInsightId");
		assertEquals(true, details.get("cacheable"));
		assertEquals(60, ((Number) details.get("cacheMinutes")).intValue());
		assertEquals("0 0 * * *", details.get("cacheCron"));
		assertNull(details.get("cacheOn"));
		assertEquals(true, details.get("cacheEncrypt"));
	}

	///
	/// updateInsightCachedOn
	///

	@Test
	void updateInsightCachedOn_savesTheTimeInUtcAndNoTimeRemovesIt() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		String cachedOn = "SELECT CACHEDON FROM INSIGHT WHERE INSIGHTID=?";

		SecurityInsightUtils.updateInsightCachedOn("testProjectId", "testInsightId",
				ZonedDateTime.parse("2026-05-04T10:00:00-04:00"));
		assertEquals(Timestamp.valueOf("2026-05-04 14:00:00"), queryValue(cachedOn, "testInsightId"));

		SecurityInsightUtils.updateInsightCachedOn("testProjectId", "testInsightId", null);
		assertNull(queryValue(cachedOn, "testInsightId"));
	}

	///
	/// updateInsightMetadata
	///

	@Test
	void updateInsightMetadata_replacesOnlyTheKeysGiven() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.updateInsightMetadata(user, "testProjectId", "testInsightId",
				Map.of("description", "First description", "domain", "Sales"));

		SecurityInsightUtils.updateInsightMetadata(user, "testProjectId", "testInsightId",
				Map.of("description", "Second description"));

		assertEquals(Map.of("description", "Second description", "domain", "Sales"), SecurityInsightUtils
				.getSpecificInsightMetadata("testProjectId", "testInsightId", List.of("description", "domain")));
	}

	///
	/// deleteInsights
	///

	@Test
	void deleteInsights_removesTheInsight(@TempDir Path versionFolder) throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		assertNotNull(SecurityInsightUtils.insightNameExists("testProjectId", "TestInsightName"));

		withProjectFolder("testProjectId", versionFolder,
				() -> SecurityInsightUtils.deleteInsights(user, "testProjectId", List.of("testInsightId")));

		assertNull(SecurityInsightUtils.insightNameExists("testProjectId", "TestInsightName"));
	}

	///
	/// addInsightUser
	///

	@Test
	void addInsightUser_refusesSomeoneWithNoAccessToTheInsight() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createUser("user3", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> SecurityInsightUtils
				.addInsightUser(user2, "user3id", null, "testProjectId", "testInsightId", "OWNER", null));
		assertEquals("Insufficient privileges to modify this insight's permissions.", ex.getMessage());
	}

	@Test
	void addInsightUser_readOnlyLetsThePersonViewTheInsight() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");

		assertFalse(SecurityInsightUtils.userCanViewInsight(user2, "testProjectId", "testInsightId"));

		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "READ_ONLY", null);

		assertTrue(SecurityInsightUtils.userCanViewInsight(user2, "testProjectId", "testInsightId"));
	}

	@Test
	void addInsightUserWithProjectAccess_givesTheInsightAndReadOnlyProjectAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		createInsightOf(user);

		SecurityInsightUtils.addInsightUserWithProjectAccess(user, "user2id", null, "testProjectId", "testInsightId",
				"EDIT", null);

		assertEquals(AccessPermissionEnum.READ_ONLY.getId(),
				SecurityProjectUtils.getUserProjectPermission("user2id", null, "testProjectId"));
		assertTrue(SecurityInsightUtils.userCanEditInsight(user2, "testProjectId", "testInsightId"));
	}

	@Test
	void addInsightUserWithProjectAccess_keepsTheProjectAccessAPersonHas() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		createInsightOf(user);
		SecurityProjectUtils.addProjectUser(user, "user2id", null, "testProjectId", "EDIT", null);

		SecurityInsightUtils.addInsightUserWithProjectAccess(user, "user2id", null, "testProjectId", "testInsightId",
				"READ_ONLY", null);

		assertEquals(AccessPermissionEnum.EDIT.getId(),
				SecurityProjectUtils.getUserProjectPermission("user2id", null, "testProjectId"));
	}

	@Test
	void addInsightUserWithProjectAccess_refusesSomeoneWhoCannotGiveProjectAccess() throws IllegalAccessException {
		User owner = UnitTestSecurityAuthUtils.createUser("admin", true);
		User insightOwner = UnitTestSecurityAuthUtils.createUser("reader", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);
		createInsightOf(owner);
		SecurityProjectUtils.addProjectUser(owner, "readerid", null, "testProjectId", "READ_ONLY", null);
		try (PlatformOperation operation = PlatformOperation.begin("test setup")) {
			SecurityInsightUtils.addUserInsightCreator(insightOwner, "testProjectId", "testInsightId");
		}

		IllegalAccessException e = assertThrows(IllegalAccessException.class,
				() -> SecurityInsightUtils.addInsightUserWithProjectAccess(insightOwner, "user3id", null,
						"testProjectId", "testInsightId", "READ_ONLY", null));
		assertEquals("Insufficient privileges to modify this project's permissions.", e.getMessage());
		assertNull(SecurityProjectUtils.getUserProjectPermission("user3id", null, "testProjectId"));
		assertNull(SecurityInsightUtils.getUserInsightPermission("user3id", null, "testProjectId", "testInsightId"));
	}

	@Test
	void addInsightUserWithProjectAccess_givesNoProjectAccessWhenTheInsightAddIsRefused() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		createInsightOf(user);
		// insight access without project access, so the insight add is refused after
		// the project add is planned
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "READ_ONLY", null);

		assertThrows(IllegalArgumentException.class, () -> SecurityInsightUtils.addInsightUserWithProjectAccess(user,
				"user2id", null, "testProjectId", "testInsightId", "EDIT", null));
		assertNull(SecurityProjectUtils.getUserProjectPermission("user2id", null, "testProjectId"));
	}

	@Test
	void addUserInsightCreator_refusesAnInsightThatAlreadyHasOwners() throws IllegalAccessException {
		User owner = UnitTestSecurityAuthUtils.createUser("admin", true);
		User editor = UnitTestSecurityAuthUtils.createUser("editor", false);
		createInsightOf(owner);
		SecurityProjectUtils.addProjectUser(owner, "editorid", null, "testProjectId", "EDIT", null);

		assertThrows(IllegalArgumentException.class,
				() -> SecurityInsightUtils.addUserInsightCreator(editor, "testProjectId", "testInsightId"));
		assertFalse(SecurityInsightUtils.userIsInsightOwner(editor, "testProjectId", "testInsightId"));
	}

	@Test
	void updateInsightName_refusesAUserWhoCannotEditTheInsight() {
		User owner = UnitTestSecurityAuthUtils.createUser("admin", true);
		User other = UnitTestSecurityAuthUtils.createUser("other", false);
		createInsightOf(owner);

		assertThrows(IllegalArgumentException.class,
				() -> SecurityInsightUtils.updateInsightName(other, "testProjectId", "testInsightId", "Renamed"));
		assertNotNull(SecurityInsightUtils.insightNameExists("testProjectId", "TestInsightName"));
	}

	private static void createInsightOf(User owner) {
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", owner);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(owner, "testProjectId", "testInsightId");
	}

	///
	/// editInsightUserPermission
	///

	@Test
	void editInsightUserPermission_refusesSomeoneWithNoAccessToTheInsight() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createUser("user3", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		IllegalAccessException ex = assertThrows(IllegalAccessException.class, () -> SecurityInsightUtils
				.editInsightUserPermission(user2, "user3id", null, "testProjectId", "testInsightId", "OWNER", null));
		assertEquals("Insufficient privileges to modify this insight's permissions.", ex.getMessage());
	}

	@Test
	void editInsightUserPermission_letsAReadOnlyPersonEditOnceTheyAreAnEditor() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "READ_ONLY", null);

		assertTrue(SecurityInsightUtils.userCanViewInsight(user2, "testProjectId", "testInsightId"));
		assertFalse(SecurityInsightUtils.userCanEditInsight(user2, "testProjectId", "testInsightId"));

		SecurityInsightUtils.editInsightUserPermission(user, "user2id", null, "testProjectId", "testInsightId", "EDIT",
				null);

		assertTrue(SecurityInsightUtils.userCanEditInsight(user2, "testProjectId", "testInsightId"));
	}

	///
	/// removeInsightUser
	///

	@Test
	void removeInsightUser_refusesSomeoneWithNoAccessToTheInsight() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createUser("user3", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityInsightUtils.removeInsightUser(user2, "user3id", null, "testProjectId", "testInsightId"));
		assertEquals("Insufficient privileges to modify this insight's permissions.", ex.getMessage());
	}

	@Test
	void removeInsightUser_takesAwayThePersonsAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "READ_ONLY", null);

		assertTrue(SecurityInsightUtils.userCanViewInsight(user2, "testProjectId", "testInsightId"));

		SecurityInsightUtils.removeInsightUser(user, "user2id", null, "testProjectId", "testInsightId");

		assertFalse(SecurityInsightUtils.userCanViewInsight(user2, "testProjectId", "testInsightId"));
	}

	///
	/// searchUserInsights
	///

	@Test
	void searchUserInsights_isEmptyWhenThereAreNoInsights() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		assertTrue(SecurityInsightUtils.searchUserInsights(user, null, null, false, null, null, null, null).isEmpty());
	}

	@Test
	void searchUserInsights_searchKeepsOnlyTheInsightsItMatches() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight1", "MyInsight", "grid");
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "insight2", "OtherInsight", "grid");

		assertEquals(List.of("insight1"), insightIds(
				SecurityInsightUtils.searchUserInsights(user, null, "MyInsight", false, null, null, null, null)));
	}

	@Test
	void searchUserInsights_projectFilterLeavesOutOtherProjects() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("project2", "insight2", "Insight Two", "grid");

		assertEquals(List.of("insight1"), insightIds(SecurityInsightUtils.searchUserInsights(user, List.of("project1"),
				null, false, null, null, null, null)));
	}

	///
	/// getInsightAliasForId
	///

	@Test
	void getInsightAliasForId_isNullForAnInsightThatDoesNotExist() {
		assertNull(SecurityInsightUtils.getInsightAliasForId("testProjectId", "nonExistentId"));
	}

	@Test
	void getInsightAliasForId_isNullForAnInsightWithoutAName() throws Exception {
		addRowInEveryInsightTable("testProjectId", "testInsightId");

		assertNull(SecurityInsightUtils.getInsightAliasForId("testProjectId", "testInsightId"));
	}

	@Test
	void getInsightAliasForId_isTheNameOfTheInsight() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		String alias = SecurityInsightUtils.getInsightAliasForId("testProjectId", "testInsightId");
		assertEquals("TestInsightName", alias);
	}

	///
	/// getAllMetakeys
	///

	///
	/// getInsightSchemaName
	///

	@Test
	void getInsightSchemaName_isNullForAnInsightThatDoesNotExist() {
		assertNull(SecurityInsightUtils.getInsightSchemaName("nonExistentProject", "nonExistentInsight"));
	}

	@Test
	void getInsightSchemaName_isNullForAnInsightWithNoSchemaName() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		String schemaName = SecurityInsightUtils.getInsightSchemaName("testProjectId", "testInsightId");
		assertNull(schemaName);
	}

	///
	/// makeInsightSchemaNameUnique
	///

	@Test
	void makeInsightSchemaNameUnique_isNullWhenNoNameIsGiven() {
		assertNull(SecurityInsightUtils.makeInsightSchemaNameUnique("testProjectId", null));
	}

	@Test
	void makeInsightSchemaNameUnique_keepsANameNoInsightHas() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		String schemaName = SecurityInsightUtils.makeInsightSchemaNameUnique("testProjectId", "MySchema");
		assertEquals("MySchema", schemaName);
	}

	@Test
	void makeInsightSchemaNameUnique_turnsSpacesIntoUnderscores() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		String schemaName = SecurityInsightUtils.makeInsightSchemaNameUnique("testProjectId", "My Schema Name");
		assertEquals("My_Schema_Name", schemaName);
	}

	@Test
	void makeInsightSchemaNameUnique_removesSpecialCharacters() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);

		String schemaName = SecurityInsightUtils.makeInsightSchemaNameUnique("testProjectId", "My-Schema@Name!");
		assertEquals("MySchemaName", schemaName);
	}

	/**
	 * The names in use cannot be read while the INSIGHT table is away, which ends
	 * the search for a free name with an error.
	 */
	@Test
	void makeInsightSchemaNameUnique_aQueryThatFailsIsAnError() throws Exception {
		securityDb.insertData("ALTER TABLE INSIGHT RENAME TO INSIGHT_AWAY");
		try {
			assertTimeoutPreemptively(Duration.ofSeconds(10), () -> assertThrows(IllegalArgumentException.class,
					() -> SecurityInsightUtils.makeInsightSchemaNameUnique("testProjectId", "MySchema")));
		} finally {
			securityDb.insertData("ALTER TABLE INSIGHT_AWAY RENAME TO INSIGHT");
		}
	}

	///
	/// getUserInsightPermission
	///

	@Test
	void getUserInsightPermission_isNullForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");

		Integer permission = SecurityInsightUtils.getUserInsightPermission("user2id", null, "testProjectId",
				"testInsightId");
		assertNull(permission);
	}

	@Test
	void getUserInsightPermission_isEditForAnEditor() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "EDIT", null);

		Integer permission = SecurityInsightUtils.getUserInsightPermission("user2id", null, "testProjectId",
				"testInsightId");
		assertNotNull(permission);
		assertEquals(2, permission); // EDIT permission
	}

	///
	/// getUserInsightPermissions
	///

	@Test
	void getUserInsightPermissions_isEmptyWhenNoneOfThePeopleHaveAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");

		List<Pair<String, String>> userIds = List.of(Pair.with("user2id", "NATIVE"), Pair.with("user3id", "NATIVE"));
		Map<Pair<String, String>, Integer> permissions = SecurityInsightUtils.getUserInsightPermissions(userIds,
				"testProjectId", "testInsightId");
		assertNotNull(permissions);
		assertTrue(permissions.isEmpty());
	}

	@Test
	void getUserInsightPermissions_givesTheLevelOfEachPerson() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createUser("user3", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "EDIT", null);
		SecurityInsightUtils.addInsightUser(user, "user3id", null, "testProjectId", "testInsightId", "READ_ONLY", null);

		List<Pair<String, String>> userIds = List.of(Pair.with("user2id", "NATIVE"), Pair.with("user3id", "NATIVE"));
		Map<Pair<String, String>, Integer> permissions = SecurityInsightUtils.getUserInsightPermissions(userIds,
				"testProjectId", "testInsightId");
		assertNotNull(permissions);
		assertEquals(2, permissions.size());
		assertEquals(2, permissions.get(Pair.with("user2id", "NATIVE"))); // EDIT
		assertEquals(3, permissions.get(Pair.with("user3id", "NATIVE"))); // READ_ONLY
	}

	///
	/// getUserInsightPermissionsWrapper
	///

	@Test
	void getUserInsightPermissionsWrapper_hasNoRowForSomeoneWithNoAccess() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");

		List<Pair<String, String>> userIds = List.of(Pair.with("user2id", "NATIVE"));
		try (IRawSelectWrapper wrapper = SecurityInsightUtils.getUserInsightPermissionsWrapper(userIds, "testProjectId",
				"testInsightId")) {
			assertNotNull(wrapper);
			assertFalse(wrapper.hasNext());
		}
	}

	@Test
	void getUserInsightPermissionsWrapper_hasARowForSomeoneWithAccess() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "EDIT", null);

		List<Pair<String, String>> userIds = List.of(Pair.with("user2id", "NATIVE"));
		try (IRawSelectWrapper wrapper = SecurityInsightUtils.getUserInsightPermissionsWrapper(userIds, "testProjectId",
				"testInsightId")) {
			assertNotNull(wrapper);
			assertTrue(wrapper.hasNext());
		}
	}

	///
	/// getInsightUsers
	///

	@Test
	void getInsightUsers_refusesSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityInsightUtils.getInsightUsers(user2, "testProjectId", "testInsightId", null, null, 0, 0));
		assertEquals("The user does not have access to view this insight", ex.getMessage());
	}

	@Test
	void getInsightUsers_listsTheOwnerOfTheInsight() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");

		List<Map<String, Object>> users = SecurityInsightUtils.getInsightUsers(user, "testProjectId", "testInsightId",
				null, null, 0, 0);
		assertEquals(1, users.size());
		assertEquals("adminid", users.get(0).get("id").toString());
	}

	///
	/// getInsightUsersCount
	///

	@Test
	void getInsightUsersCount_refusesSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityInsightUtils.getInsightUsersCount(user2, "testProjectId", "testInsightId", null, null));
		assertEquals("The user does not have access to view this insight", ex.getMessage());
	}

	@Test
	void getInsightUsersCount_isOneWhenOnlyTheOwnerHasAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");

		long count = SecurityInsightUtils.getInsightUsersCount(user, "testProjectId", "testInsightId", null, null);
		assertEquals(1, count);
	}

	///
	/// updateInsightDescription
	///

	@Test
	void updateInsightDescription_savesTheDescription() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		SecurityInsightUtils.updateInsightDescription(user, "testProjectId", "testInsightId",
				"This is a test description");

		assertEquals(Map.of("description", "This is a test description"), SecurityInsightUtils
				.getSpecificInsightMetadata("testProjectId", "testInsightId", List.of("description")));
	}

	///
	/// updateInsightTags
	///

	@Test
	void updateInsightTags_replacesTheTagsSavedBefore() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.updateInsightTags(user, "testProjectId", "testInsightId", List.of("old"));

		SecurityInsightUtils.updateInsightTags(user, "testProjectId", "testInsightId", List.of("tag1", "tag2", "tag3"));

		assertEquals(Map.of("tags", List.of("tag1", "tag2", "tag3")),
				SecurityInsightUtils.getSpecificInsightMetadata("testProjectId", "testInsightId", List.of("tag")));
	}

	///
	/// updateInsightFrames
	///

	@Test
	void updateInsightFrames_replacesTheFramesSavedBefore() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		SecurityInsightUtils.updateInsightFrames(user, "testProjectId", "testInsightId",
				Set.of(frame("sales", "amount")));
		SecurityInsightUtils.updateInsightFrames(user, "testProjectId", "testInsightId",
				Set.of(frame("people", "name")));
		assertEquals(List.of("people"), frameNames(null));

		SecurityInsightUtils.updateInsightFrames(user, "testProjectId", "testInsightId", Set.of());
		assertTrue(frameNames(null).isEmpty());
	}

	///
	/// updateExecutionCount
	///

	@Test
	void updateExecutionCountAsync_addsOneToTheCount() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		String executions = "SELECT EXECUTIONCOUNT FROM INSIGHT WHERE INSIGHTID=?";
		assertEquals(0L, queryValue(executions, "testInsightId"));

		SecurityInsightUtils.updateExecutionCountAsync("testProjectId", "testInsightId");

		// the count is saved on another thread
		long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
		while (queryValue(executions, "testInsightId").equals(0L) && System.nanoTime() < deadline) {
			Thread.sleep(10);
		}
		assertEquals(1L, queryValue(executions, "testInsightId"));
	}

	///
	/// addInsightUserPermissions
	///

	@Test
	void addInsightUserPermissions_refusesSomeoneWithNoAccessToTheInsight() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createUser("user3", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		List<Map<String, String>> permissions = List.of(Map.of("userid", "user3id", "permission", "READ_ONLY"));

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> SecurityInsightUtils
				.addInsightUserPermissions(user2, "testProjectId", "testInsightId", permissions, null));
		assertEquals("Insufficient privileges to modify this insight's permissions.", ex.getMessage());
	}

	@Test
	void addInsightUserPermissions_letsAReadOnlyPersonViewAndAnEditorEdit() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");

		Map<String, String> perm1 = new HashMap<>();
		perm1.put("userid", "user2id");
		perm1.put("permission", "READ_ONLY");
		perm1.put("endDate", null);

		Map<String, String> perm2 = new HashMap<>();
		perm2.put("userid", "user3id");
		perm2.put("permission", "EDIT");
		perm2.put("endDate", null);

		List<Map<String, String>> permissions = List.of(perm1, perm2);

		SecurityInsightUtils.addInsightUserPermissions(user, "testProjectId", "testInsightId", permissions, null);

		assertTrue(SecurityInsightUtils.userCanViewInsight(user2, "testProjectId", "testInsightId"));
		assertTrue(SecurityInsightUtils.userCanEditInsight(user3, "testProjectId", "testInsightId"));
	}

	///
	/// editInsightUserPermissions
	///

	@Test
	void editInsightUserPermissions_refusesSomeoneWithNoAccessToTheInsight() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createUser("user3", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		List<Map<String, String>> permissions = List.of(Map.of("userid", "user3id", "permission", "EDIT"));

		IllegalAccessException ex = assertThrows(IllegalAccessException.class, () -> SecurityInsightUtils
				.editInsightUserPermissions(user2, "testProjectId", "testInsightId", permissions, null));
		assertEquals("Insufficient privileges to modify insight permissions.", ex.getMessage());
	}

	@Test
	void editInsightUserPermissions_letsAReadOnlyPersonEditOnceTheyAreAnEditor() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "READ_ONLY", null);

		Map<String, String> perm = new HashMap<>();
		perm.put("userid", "user2id");
		perm.put("permission", "EDIT");
		perm.put("endDate", null);

		List<Map<String, String>> permissions = List.of(perm);

		SecurityInsightUtils.editInsightUserPermissions(user, "testProjectId", "testInsightId", permissions, null);

		assertTrue(SecurityInsightUtils.userCanEditInsight(user2, "testProjectId", "testInsightId"));
	}

	///
	/// removeInsightUsers
	///

	@Test
	void removeInsightUsers_refusesSomeoneWithNoAccessToTheInsight() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createUser("user3", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		IllegalAccessException ex = assertThrows(IllegalAccessException.class,
				() -> SecurityInsightUtils.removeInsightUsers(user2, List.of(Pair.with("user3id", (String) null)),
						"testProjectId", "testInsightId"));
		assertEquals("Insufficient privileges to modify this insight's permissions.", ex.getMessage());
	}

	@Test
	void removeInsightUsers_takesAwayTheAccessOfEveryPersonGiven() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		User user3 = UnitTestSecurityAuthUtils.createUser("user3", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "READ_ONLY", null);
		SecurityInsightUtils.addInsightUser(user, "user3id", null, "testProjectId", "testInsightId", "EDIT", null);

		assertTrue(SecurityInsightUtils.userCanViewInsight(user2, "testProjectId", "testInsightId"));
		assertTrue(SecurityInsightUtils.userCanEditInsight(user3, "testProjectId", "testInsightId"));

		SecurityInsightUtils.removeInsightUsers(user,
				List.of(Pair.with("user2id", (String) null), Pair.with("user3id", (String) null)), "testProjectId",
				"testInsightId");

		assertFalse(SecurityInsightUtils.userCanViewInsight(user2, "testProjectId", "testInsightId"));
		assertFalse(SecurityInsightUtils.userCanViewInsight(user3, "testProjectId", "testInsightId"));
	}

	///
	/// getInsightOwners
	///

	@Test
	void getInsightOwners_isEmptyWhenOnlyTheProjectHasAnOwner() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		List<String> owners = SecurityInsightUtils.getInsightOwners("testProjectId", "testInsightId");
		assertEquals(0, owners.size());
	}

	@Test
	void getInsightOwners_listsTheEmailOfTheOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");

		List<String> owners = SecurityInsightUtils.getInsightOwners("testProjectId", "testInsightId");
		assertEquals(1, owners.size());
		assertEquals("admin@test.com", owners.get(0));
	}

	@Test
	void getInsightOwners_leavesOutAnOwnerWithNoEmail() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createUser("user3", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "OWNER", null);
		SecurityInsightUtils.addInsightUser(user, "user3id", null, "testProjectId", "testInsightId", "OWNER", null);
		securityDb.insertData("UPDATE SMSS_USER SET EMAIL=NULL WHERE ID='adminid'");
		securityDb.insertData("UPDATE SMSS_USER SET EMAIL=' ' WHERE ID='user2id'");

		assertEquals(List.of("user3@test.com"),
				SecurityInsightUtils.getInsightOwners("testProjectId", "testInsightId"));
	}

	///
	/// getActualUserInsightPermission
	///

	@Test
	void getActualUserInsightPermission_isOwnerForAnOwner() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");

		String permission = SecurityInsightUtils.getActualUserInsightPermission(user, "testProjectId", "testInsightId");
		assertEquals("OWNER", permission);
	}

	@Test
	void getActualUserInsightPermission_isNullForSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");

		String permission = SecurityInsightUtils.getActualUserInsightPermission(user2, "testProjectId",
				"testInsightId");
		assertNull(permission);
	}

	@Test
	void getActualUserInsightPermission_isEditForAnEditor() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "EDIT", null);

		String permission = SecurityInsightUtils.getActualUserInsightPermission(user2, "testProjectId",
				"testInsightId");
		assertEquals("EDIT", permission);
	}

	@Test
	void getActualUserInsightPermission_isReadOnlyForAReadOnlyPerson() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");
		SecurityInsightUtils.addInsightUser(user, "user2id", null, "testProjectId", "testInsightId", "READ_ONLY", null);

		String permission = SecurityInsightUtils.getActualUserInsightPermission(user2, "testProjectId",
				"testInsightId");
		assertEquals("READ_ONLY", permission);
	}

	///
	/// getMetakeyOptions
	///

	@Test
	void getMetakeyOptions_returnsEveryKeyWhenNoneIsGiven() {
		SecurityInsightUtils.updateMetakeyOptions(List.of(metakey("description", 1), metakey("domain", 2)));

		assertEquals(Set.of("description", "domain"), SecurityInsightUtils.getMetakeyOptions(null).stream()
				.map(row -> row.get("metakey")).collect(Collectors.toSet()));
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

	@Test
	void getMetakeyOptions_returnsOnlyTheKeyAskedFor() {
		SecurityInsightUtils.updateMetakeyOptions(List.of(metakey("description", 1), metakey("domain", 2)));

		List<Map<String, Object>> options = SecurityInsightUtils.getMetakeyOptions("description");

		assertEquals(1, options.size());
		assertEquals("description", options.getFirst().get("metakey"));
		assertEquals("single", options.getFirst().get("single_multi"));
		assertEquals("input", options.getFirst().get("display_options"));
	}

	///
	/// getSpecificInsightMetadata
	///

	@Test
	void getSpecificInsightMetadata_returnsOnlyTheKeysAskedFor() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.updateInsightMetadata(user, "testProjectId", "testInsightId",
				Map.of("description", "About the insight", "domain", "Sales"));

		assertEquals(Map.of("description", "About the insight"), SecurityInsightUtils
				.getSpecificInsightMetadata("testProjectId", "testInsightId", List.of("description", "tag")));
	}

	/**
	 * Tags come back by their saved order, not by the order of the rows.
	 */
	@Test
	void getSpecificInsightMetadata_listsTagsInTheirSavedOrder() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.updateInsightTags(user, "testProjectId", "testInsightId", List.of("a", "b", "c"));
		// the rows stay where they are and their order is turned around
		QueryExecutionUtility.executeUpdate(securityDb,
				"UPDATE INSIGHTMETA SET METAORDER = 10 - METAORDER WHERE INSIGHTID=?",
				ps -> ps.setString(1, "testInsightId"));

		assertEquals(List.of("c", "b", "a"), SecurityInsightUtils
				.getSpecificInsightMetadata("testProjectId", "testInsightId", List.of("tag")).get("tags"));
	}

	///
	/// getSpecificInsightCacheDetails
	///

	@Test
	void getSpecificInsightCacheDetails_isEmptyForAnInsightThatDoesNotExist() {
		Map<String, Object> cacheDetails = SecurityInsightUtils.getSpecificInsightCacheDetails("nonExistentProject",
				"nonExistentInsight");
		assertNotNull(cacheDetails);
		assertTrue(cacheDetails.isEmpty());
	}

	///
	/// getAvailableInsightTagsAndCounts
	///

	@Test
	void getAvailableInsightTagsAndCounts_countsTheInsightsWithEachTag() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("project2", "insight2", "Insight Two", "grid");
		SecurityInsightUtils.updateInsightTags(user, "project1", "insight1", List.of("sales", "finance"));
		SecurityInsightUtils.updateInsightTags(user, "project2", "insight2", List.of("sales"));

		assertEquals(Map.of("sales", 2L, "finance", 1L),
				counts(SecurityInsightUtils.getAvailableInsightTagsAndCounts(null), "tag"));
	}

	@Test
	void getAvailableInsightTagsAndCounts_countsOnlyTheProjectsGiven() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("project2", "insight2", "Insight Two", "grid");
		SecurityInsightUtils.updateInsightTags(user, "project1", "insight1", List.of("sales", "finance"));
		SecurityInsightUtils.updateInsightTags(user, "project2", "insight2", List.of("sales"));

		assertEquals(Map.of("sales", 1L),
				counts(SecurityInsightUtils.getAvailableInsightTagsAndCounts(List.of("project2")), "tag"));
	}

	///
	/// getInsightFrames
	///

	@Test
	void getInsightFrames_returnsTheColumnsOfEachFrame() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.updateInsightFrames(user, "testProjectId", "testInsightId",
				Set.of(frame("sales", "amount")));

		List<Object[]> frames = SecurityInsightUtils.getInsightFrames("testProjectId", "testInsightId");

		assertEquals(1, frames.size());
		assertEquals(List.of("testInsightId", "testProjectId", "sales", "GRID", "amount", "STRING"),
				Arrays.asList(frames.getFirst()).subList(0, 6));
	}

	@Test
	void getInsightFrames_aPatternKeepsOnlyTheFramesItMatches() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		SecurityInsightUtils.updateInsightFrames(user, "testProjectId", "testInsightId",
				Set.of(frame("sales", "amount"), frame("people", "name")));

		assertEquals(List.of("sales"), frameNames("sal"));
	}

	/** A frame with one text column. */
	private static ITableDataFrame frame(String name, String column) {
		OwlTemporalEngineMeta columns = mock(OwlTemporalEngineMeta.class);
		when(columns.getHeaderToTypeMap()).thenReturn(Map.of(name + "__" + column, SemossDataType.STRING));
		when(columns.getHeaderToAdtlTypeMap()).thenReturn(Map.of());
		ITableDataFrame frame = mock(ITableDataFrame.class);
		when(frame.getOriginalName()).thenReturn(name);
		when(frame.getFrameType()).thenReturn(DataFrameTypeEnum.GRID);
		when(frame.getMetaData()).thenReturn(columns);
		return frame;
	}

	private static List<Object> frameNames(String pattern) {
		return SecurityInsightUtils.getInsightFrames("testProjectId", "testInsightId", pattern).stream()
				.map(row -> row[2]).toList();
	}

	///
	/// getInsightUsersNoCredentials
	///

	@Test
	void getInsightUsersNoCredentials_listsOnlyThePeopleWithNoAccess() throws IllegalAccessException {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		UnitTestSecurityAuthUtils.createUser("user2", true);
		SecurityInsightUtils.addUserInsightCreator(user, "testProjectId", "testInsightId");

		List<Map<String, Object>> users = SecurityInsightUtils.getInsightUsersNoCredentials(user, "testProjectId",
				"testInsightId", null, 10, 0);

		assertEquals(List.of("user2id"), users.stream().map(row -> row.get("id")).toList());
	}

	@Test
	void getInsightUsersNoCredentials_refusesSomeoneWithNoAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		IllegalAccessException ex = assertThrows(IllegalAccessException.class, () -> SecurityInsightUtils
				.getInsightUsersNoCredentials(user2, "testProjectId", "testInsightId", null, 10, 0));
		assertEquals("The user does not have access to view this insight", ex.getMessage());
	}

	///
	/// getUserAccessRequestInsightPermission
	///

	@Test
	void getUserAccessRequestInsightPermission_isNullForSomeoneWithNoRequest() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		Integer permission = SecurityInsightUtils.getUserAccessRequestInsightPermission("nonExistentUserId", "NATIVE",
				"testProjectId", "testInsightId");
		assertNull(permission);
	}

	/**
	 * Asking again replaces the request that waited, and a request that was denied
	 * no longer waits.
	 */
	@Test
	void getUserAccessRequestInsightPermission_readsTheRequestThatWaits() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		SecurityInsightUtils.setUserAccessRequest("user2id", "NATIVE", "testProjectId", "to read it", "testInsightId",
				AccessPermissionEnum.READ_ONLY.getId(), user2);
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(), SecurityInsightUtils
				.getUserAccessRequestInsightPermission("user2id", "NATIVE", "testProjectId", "testInsightId"));

		SecurityInsightUtils.setUserAccessRequest("user2id", "NATIVE", "testProjectId", "to change it", "testInsightId",
				AccessPermissionEnum.EDIT.getId(), user2);
		assertEquals(AccessPermissionEnum.EDIT.getId(), SecurityInsightUtils
				.getUserAccessRequestInsightPermission("user2id", "NATIVE", "testProjectId", "testInsightId"));

		SecurityInsightUtils.denyInsightUserAccessRequests(user, "testProjectId", "testInsightId",
				List.of(pendingRequestId("testInsightId")));
		assertNull(SecurityInsightUtils.getUserAccessRequestInsightPermission("user2id", "NATIVE", "testProjectId",
				"testInsightId"));
	}

	/**
	 * The same id under another login type is another person, with no request, and
	 * no login type matches the id alone.
	 */
	@Test
	void getUserAccessRequestInsightPermission_isOfTheLoginTypeAsked() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		SecurityInsightUtils.setUserAccessRequest("user2id", "NATIVE", "testProjectId", "to read it", "testInsightId",
				AccessPermissionEnum.READ_ONLY.getId(), user2);

		assertNull(SecurityInsightUtils.getUserAccessRequestInsightPermission("user2id", "GOOGLE", "testProjectId",
				"testInsightId"));
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(), SecurityInsightUtils
				.getUserAccessRequestInsightPermission("user2id", "NATIVE", "testProjectId", "testInsightId"));
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(), SecurityInsightUtils
				.getUserAccessRequestInsightPermission("user2id", null, "testProjectId", "testInsightId"));
	}

	/**
	 * A request for another insight of the project is not this insight's.
	 */
	@Test
	void getUserAccessRequestInsightPermission_isForTheInsightAsked() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "otherInsightId", "OtherInsightName", "grid");

		SecurityInsightUtils.setUserAccessRequest("user2id", "NATIVE", "testProjectId", "to read it", "otherInsightId",
				AccessPermissionEnum.READ_ONLY.getId(), user2);

		assertNull(SecurityInsightUtils.getUserAccessRequestInsightPermission("user2id", "NATIVE", "testProjectId",
				"testInsightId"));
	}

	///
	/// getUserAccessRequestsByInsight
	///

	@Test
	void getUserAccessRequestsByInsight_isEmptyWhenNobodyAskedForAccess() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		List<Map<String, Object>> requests = SecurityInsightUtils.getUserAccessRequestsByInsight("testProjectId",
				"testInsightId");
		assertNotNull(requests);
		assertTrue(requests.isEmpty());
	}

	///
	/// getAvailableMetaValues
	///

	@Test
	void getAvailableMetaValues_countsTheInsightsWithEachValue() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("project2", "insight2", "Insight Two", "grid");
		SecurityInsightUtils.updateInsightMetadata(user, "project1", "insight1", Map.of("domain", "Sales"));
		SecurityInsightUtils.updateInsightMetadata(user, "project2", "insight2",
				Map.of("domain", List.of("Sales", "Finance"), "description", "About the insight"));

		assertEquals(Map.of("Sales", 2L, "Finance", 1L),
				counts(SecurityInsightUtils.getAvailableMetaValues(null, List.of("domain")), "METAVALUE"));
	}

	@Test
	void getAvailableMetaValues_countsOnlyTheInsightsGiven() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("project2", "insight2", "Insight Two", "grid");
		SecurityInsightUtils.updateInsightMetadata(user, "project1", "insight1", Map.of("domain", "Sales"));
		SecurityInsightUtils.updateInsightMetadata(user, "project2", "insight2",
				Map.of("domain", List.of("Sales", "Finance"), "description", "About the insight"));

		assertEquals(Map.of("Sales", 1L), counts(
				SecurityInsightUtils.getAvailableMetaValues(List.of("insight1"), List.of("domain")), "METAVALUE"));
	}

	///
	/// getInsightMetadataWrapper
	///

	@Test
	void getInsightMetadataWrapper_readsOnlyTheInsightsAndKeysAskedFor() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("project2", "insight2", "Insight Two", "grid");
		SecurityInsightUtils.updateInsightMetadata(user, "project1", "insight1", Map.of("domain", "Sales"));
		SecurityInsightUtils.updateInsightMetadata(user, "project2", "insight2",
				Map.of("domain", List.of("Sales", "Finance"), "description", "About the insight"));

		try (IRawSelectWrapper wrapper = SecurityInsightUtils.getInsightMetadataWrapper("project2", List.of("insight2"),
				List.of("description"))) {
			assertEquals(Set.of(List.of("project2", "insight2", "description", "About the insight")),
					metadataRows(wrapper));
		}
	}

	/** Reads the project, insight, key and value of each row. */
	private static Set<List<Object>> metadataRows(IRawSelectWrapper wrapper) throws Exception {
		Set<List<Object>> rows = new HashSet<>();
		while (wrapper.hasNext()) {
			rows.add(Arrays.asList(wrapper.next().getValues()).subList(0, 4));
		}
		return rows;
	}

	@Test
	void getInsightMetadataWrapper_readsTheInsightsOfEveryProjectGiven() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("project1", "Project One", user);
		UnitTestSecurityAuthUtils.createProject("project2", "Project Two", user);
		UnitTestSecurityAuthUtils.createInsight("project1", "insight1", "Insight One", "grid");
		UnitTestSecurityAuthUtils.createInsight("project2", "insight2", "Insight Two", "grid");
		SecurityInsightUtils.updateInsightMetadata(user, "project1", "insight1", Map.of("domain", "Sales"));
		SecurityInsightUtils.updateInsightMetadata(user, "project2", "insight2",
				Map.of("domain", List.of("Sales", "Finance"), "description", "About the insight"));

		try (IRawSelectWrapper wrapper = SecurityInsightUtils.getInsightMetadataWrapper(
				Map.of("project1", List.of("insight1"), "project2", List.of("insight2")), List.of("domain"))) {
			assertEquals(Set.of(List.of("project1", "insight1", "domain", "Sales"),
					List.of("project2", "insight2", "domain", "Sales"),
					List.of("project2", "insight2", "domain", "Finance")), metadataRows(wrapper));
		}
	}

	///
	/// updateMetakeyOptions
	///

	@Test
	void updateMetakeyOptions_savesTheMetakeysGiven() {
		Map<String, Object> option1 = new HashMap<>();
		option1.put("metakey", "description");
		option1.put("singlemulti", "single");
		option1.put("order", 1);
		option1.put("displayoptions", "text");

		Map<String, Object> option2 = new HashMap<>();
		option2.put("metakey", "tag");
		option2.put("singlemulti", "multi");
		option2.put("order", 2);
		option2.put("displayoptions", "tag");

		List<Map<String, Object>> metaoptions = List.of(option1, option2);

		boolean result = SecurityInsightUtils.updateMetakeyOptions(metaoptions);
		assertTrue(result);

		// Verify the metakeys were added
		List<String> metakeys = SecurityInsightUtils.getAllMetakeys();
		assertNotNull(metakeys);
		assertEquals(2, metakeys.size());
		assertTrue(metakeys.contains("description"));
		assertTrue(metakeys.contains("tag"));
	}

	/**
	 * The default values are the choices a key offers. Saving the definitions keeps
	 * them for a key given without them, and replaces them for one given with them.
	 */
	@Test
	void updateMetakeyOptions_keepsTheDisplayValuesNotGiven() {
		Map<String, Object> classification = new HashMap<>();
		classification.put("metakey", "data classification");
		classification.put("singlemulti", "multi");
		classification.put("order", 1);
		classification.put("displayoptions", "select-box");
		classification.put("displayvalues", "Public,Restricted");
		assertTrue(SecurityInsightUtils.updateMetakeyOptions(List.of(classification)));

		classification.remove("displayvalues");
		classification.put("order", 2);
		assertTrue(SecurityInsightUtils.updateMetakeyOptions(List.of(classification)));
		Map<String, Object> saved = SecurityInsightUtils.getMetakeyOptions("data classification").getFirst();
		assertEquals("Public,Restricted", saved.get("display_values"));
		assertEquals(2, ((Number) saved.get("display_order")).intValue());

		classification.put("displayvalues", "Internal Only");
		assertTrue(SecurityInsightUtils.updateMetakeyOptions(List.of(classification)));
		saved = SecurityInsightUtils.getMetakeyOptions("data classification").getFirst();
		assertEquals("Internal Only", saved.get("display_values"));

		classification.put("displayvalues", null);
		assertTrue(SecurityInsightUtils.updateMetakeyOptions(List.of(classification)));
		saved = SecurityInsightUtils.getMetakeyOptions("data classification").getFirst();
		assertNull(saved.get("display_values"));
	}

	@Test
	void updateMetakeyOptions_anEmptyListRemovesEveryMetakey() {
		List<Map<String, Object>> metaoptions = List.of();

		boolean result = SecurityInsightUtils.updateMetakeyOptions(metaoptions);
		assertTrue(result);

		// Verify metakeys table is now empty
		List<String> metakeys = SecurityInsightUtils.getAllMetakeys();
		assertNotNull(metakeys);
		assertTrue(metakeys.isEmpty());
	}

	@Test
	void updateMetakeyOptions_replacesTheMetakeysSavedBefore() {
		// First insert some options
		Map<String, Object> option1 = new HashMap<>();
		option1.put("metakey", "oldkey");
		option1.put("singlemulti", "single");
		option1.put("order", 1);
		option1.put("displayoptions", "text");
		SecurityInsightUtils.updateMetakeyOptions(List.of(option1));

		// Now replace with new options
		Map<String, Object> option2 = new HashMap<>();
		option2.put("metakey", "newkey");
		option2.put("singlemulti", "multi");
		option2.put("order", 1);
		option2.put("displayoptions", "dropdown");

		boolean result = SecurityInsightUtils.updateMetakeyOptions(List.of(option2));
		assertTrue(result);

		// Verify old key is gone and new key exists
		List<String> metakeys = SecurityInsightUtils.getAllMetakeys();
		assertEquals(1, metakeys.size());
		assertTrue(metakeys.contains("newkey"));
		assertFalse(metakeys.contains("oldkey"));
	}

	///
	/// setUserAccessRequest
	///

	@Test
	void setUserAccessRequest_savesOneRequestForTheInsight() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		// User2 requests access to the insight
		SecurityInsightUtils.setUserAccessRequest("user2id", "NATIVE", "testProjectId", "I need access to this insight",
				"testInsightId", 3, user2); // 3 = READ_ONLY

		// Verify the request was created by checking getUserAccessRequestsByInsight
		List<Map<String, Object>> requests = SecurityInsightUtils.getUserAccessRequestsByInsight("testProjectId",
				"testInsightId");
		assertEquals(1, requests.size());
		assertEquals("user2id", requests.getFirst().get("REQUEST_USERID"));
		assertEquals(3, ((Number) requests.getFirst().get("PERMISSION")).intValue());
	}

	@Test
	void setUserAccessRequest_aSecondRequestTakesThePlaceOfTheFirst() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User user2 = UnitTestSecurityAuthUtils.createUser("user2", true);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "TestInsightName", "grid");

		// First request for READ_ONLY
		SecurityInsightUtils.setUserAccessRequest("user2id", "NATIVE", "testProjectId", "First request",
				"testInsightId", 3, user2);

		// Second request for EDIT - should mark first as 'OLD' and create new
		SecurityInsightUtils.setUserAccessRequest("user2id", "NATIVE", "testProjectId", "Second request - need edit",
				"testInsightId", 2, user2);

		// Verify only the latest request appears (old one is marked as 'OLD')
		List<Map<String, Object>> requests = SecurityInsightUtils.getUserAccessRequestsByInsight("testProjectId",
				"testInsightId");
		assertEquals(1, requests.size());
		assertEquals(2, ((Number) requests.getFirst().get("PERMISSION")).intValue());
	}

	///
	/// approveInsightUserAccessRequests and denyInsightUserAccessRequests: one
	/// transaction, for the insight's own requests
	///

	@Test
	void approveInsightUserAccessRequests_aFailedApprovalSavesNothing() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User secondUser = UnitTestSecurityAuthUtils.createUser("second", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "testInsightName", "grid");
		SecurityInsightUtils.setUserAccessRequest("secondid", "NATIVE", "testProjectId", "reason", "testInsightId", 2,
				secondUser);
		String requestId = pendingRequestId("testInsightId");
		List<Map<String, String>> requests = List
				.of(Map.of("requestid", requestId, "userid", "secondid", "type", "NATIVE", "permission", "EDIT"));

		// marking the request approved fails after the grant was written
		addCheck("APPROVE_FAIL", "INSIGHTACCESSREQUEST", "APPROVER_DECISION <> 'APPROVED'");
		try {
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SecurityInsightUtils
					.approveInsightUserAccessRequests(user, "testProjectId", "testInsightId", requests, null));
			assertEquals("An error occurred while approving the access requests", e.getMessage());
		} finally {
			dropCheck("APPROVE_FAIL", "INSIGHTACCESSREQUEST");
		}

		assertTrue(SecurityInsightUtils.getUserInsightPermissions(List.of(Pair.with("secondid", (String) null)),
				"testProjectId", "testInsightId").isEmpty());
		assertEquals("NEW_REQUEST", requestDecision(requestId));
	}

	@Test
	void approvingAndDenyingLeaveAnotherInsightsRequestsAsTheyAre() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		User secondUser = UnitTestSecurityAuthUtils.createUser("second", false);
		UnitTestSecurityAuthUtils.createProject("testProjectId", "testProjectName", user);
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "testInsightId", "testInsightName", "grid");
		UnitTestSecurityAuthUtils.createInsight("testProjectId", "otherInsightId", "otherInsightName", "grid");
		SecurityInsightUtils.setUserAccessRequest("secondid", "NATIVE", "testProjectId", "reason", "otherInsightId", 3,
				secondUser);
		String otherRequestId = pendingRequestId("otherInsightId");

		SecurityInsightUtils.approveInsightUserAccessRequests(user, "testProjectId", "testInsightId", List.of(
				Map.of("requestid", otherRequestId, "userid", "secondid", "type", "NATIVE", "permission", "READ_ONLY")),
				null);
		SecurityInsightUtils.denyInsightUserAccessRequests(user, "testProjectId", "testInsightId",
				List.of(otherRequestId));

		// the person gets the access the batch gives, but the other insight's request
		// is neither approved nor denied
		assertEquals(3, SecurityInsightUtils.getUserInsightPermissions(List.of(Pair.with("secondid", (String) null)),
				"testProjectId", "testInsightId").get(Pair.with("secondid", (String) null)));
		assertEquals("NEW_REQUEST", requestDecision(otherRequestId));
	}

	private String pendingRequestId(String insightId) throws Exception {
		return String.valueOf(queryValue(
				"SELECT ID FROM INSIGHTACCESSREQUEST WHERE INSIGHTID = ? AND APPROVER_DECISION = 'NEW_REQUEST'",
				insightId));
	}

	private Object requestDecision(String requestId) throws Exception {
		return queryValue("SELECT APPROVER_DECISION FROM INSIGHTACCESSREQUEST WHERE ID = ?", requestId);
	}

}
