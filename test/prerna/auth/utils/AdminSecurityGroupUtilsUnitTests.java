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
import static prerna.auth.utils.UnitTestUsageLimits.saveLimit;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.access.ModelUsageLimitRule;
import prerna.auth.access.ModelUsageLimitRule.Counts;
import prerna.auth.access.ModelUsageLimitRule.Metric;
import prerna.auth.access.ModelUsageLimitRule.Window;

/**
 * What an admin does with teams: making, changing and deleting them, their
 * members, and the access they have to projects, engines and insights.
 */
class AdminSecurityGroupUtilsUnitTests extends AbstractClearedSecurityDbUnitTestsSetup {

	private User adminUser;
	private AdminSecurityGroupUtils instance;

	@BeforeEach
	void setup() {
		adminUser = UnitTestSecurityAuthUtils.createUser("admin", true);
		instance = AdminSecurityGroupUtils.getInstance(adminUser);
	}

	///
	/// getInstance
	///

	@Test
	void getInstance_isNullWithoutAUser() {
		assertNull(AdminSecurityGroupUtils.getInstance(null));
	}

	@Test
	void getInstance_isNullForSomeoneWhoIsNotAnAdmin() {
		User nonAdmin = UnitTestSecurityAuthUtils.createUser("nonAdmin", false);
		assertNull(AdminSecurityGroupUtils.getInstance(nonAdmin));
	}

	@Test
	void getInstance_isGivenToAnAdmin() {
		assertNotNull(AdminSecurityGroupUtils.getInstance(adminUser));
	}

	///
	/// getMatchingGroupsByType
	///
	@Test
	void getMatchingGroupsByType_leavesOutATeamOfAnotherType() throws Exception {
		instance.addGroup(adminUser, "gid", "gtype", "desc");

		Collection<String> groupIds = new ArrayList<>();
		groupIds.add("gid");
		Set<String> rets = AdminSecurityGroupUtils.getMatchingGroupsByType(groupIds, "wrong");
		assertTrue(rets.isEmpty());
	}

	@Test
	void getMatchingGroupsByType_leavesOutAnIdThatIsNotATeam() throws Exception {
		instance.addGroup(adminUser, "gid", "gtype", "desc");

		Collection<String> groupIds = new ArrayList<>();
		groupIds.add("wrong");
		Set<String> rets = AdminSecurityGroupUtils.getMatchingGroupsByType(groupIds, "gtype");
		assertTrue(rets.isEmpty());
	}

	///
	/// addGroup
	///
	@Test
	void addGroup_savesTheTeamUnderItsIdAndType() throws Exception {
		instance.addGroup(adminUser, "gid", "gtype", "desc");

		Collection<String> groupIds = new ArrayList<>();
		groupIds.add("gid");
		Set<String> rets = AdminSecurityGroupUtils.getMatchingGroupsByType(groupIds, "gtype");
		assertEquals(1, rets.size());
		assertTrue(rets.stream().findFirst().isPresent());
		assertEquals("gid", rets.stream().findFirst().get());
	}

	@Test
	void addGroup_refusesATeamThatAlreadyExists() throws Exception {
		instance.addGroup(adminUser, "gid", "gtype", "desc");

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> {
			instance.addGroup(adminUser, "gid", "gtype", "desc");
		});

		assertEquals("Group gid with type gtype already exists", ex.getMessage());
	}

	///
	/// deleteGroupAndPropogate
	///
	@Test
	void deleteGroupAndPropagate_refusesATeamThatDoesNotExist() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> {
			instance.deleteGroupAndPropagate("wrong", "wrong");
		});
		assertEquals("Group wrong does not exist", e.getMessage());
	}

	@Test
	void deleteGroupAndPropagate_removesACustomTeamWithItsAccessAndMembers() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.addUserToGroup(adminUser, "gid", "adminid", AuthProvider.NATIVE.getLabel());

		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", adminUser);
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", adminUser);

		// add group permissions
		String endDate = ZonedDateTime.now().plusDays(2).toString();
		SecurityGroupProjectUtils.addProjectGroupPermission(adminUser, "gid", "CUSTOM", "pid1", "EDIT", endDate);
		SecurityGroupEngineUtils.addEngineGroupPermission(adminUser, "gid", "CUSTOM", "eid1", "EDIT", endDate);

		// delete all
		instance.deleteGroupAndPropagate("gid", "CUSTOM");

		assertFalse(instance.groupExists("gid", "CUSTOM"));
		assertNull(SecurityGroupEngineUtils.getGroupDatabasePermission("gid", "CUSTOM", "eid1"));
		assertNull(SecurityGroupProjectUtils.getGroupProjectPermission("gid", "CUSTOM", "pid1"));

		List<String> userCustomGroups = AdminSecurityGroupUtils
				.getUserCustomGroups(adminUser.getAccessToken(AuthProvider.NATIVE));
		assertEquals(0, userCustomGroups.size());
	}

	@Test
	void deleteGroupAndPropagate_removesANonCustomTeamWithItsAccess() throws Exception {
		instance.addGroup(adminUser, "gid", "reg", "desc");

		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", adminUser);
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", adminUser);

		// add group permissions
		String endDate = ZonedDateTime.now().plusDays(2).toString();
		SecurityGroupProjectUtils.addProjectGroupPermission(adminUser, "gid", "reg", "pid1", "EDIT", endDate);
		SecurityGroupEngineUtils.addEngineGroupPermission(adminUser, "gid", "reg", "eid1", "EDIT", endDate);

		// delete all
		instance.deleteGroupAndPropagate("gid", "reg");

		assertFalse(instance.groupExists("gid", "reg"));
		assertNull(SecurityGroupEngineUtils.getGroupDatabasePermission("gid", "reg", "eid1"));
		assertNull(SecurityGroupProjectUtils.getGroupProjectPermission("gid", "reg", "pid1"));
	}

	@Test
	void deleteGroupAndPropagate_removesOnlyThatTeamsModelUsageLimits() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		instance.addGroup(adminUser, "other", "CUSTOM", "desc");
		saveLimit(ModelUsageLimitKey.team("eid1", "gid", "CUSTOM"), ModelUsageLimit.unlimited());
		saveLimit(ModelUsageLimitKey.teamTotal("gid", "CUSTOM"), sharedTokensADay(1000));
		saveLimit(ModelUsageLimitKey.team("eid1", "other", "CUSTOM"), ModelUsageLimit.unlimited());

		instance.deleteGroupAndPropagate("gid", "CUSTOM");

		assertNull(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.team("eid1", "gid", "CUSTOM")));
		assertNull(SecurityModelUsageLimitUtils.getTeamTotal("gid", "CUSTOM"));
		assertNotNull(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.team("eid1", "other", "CUSTOM")));
	}

	///
	/// editGroupDetailsAndPropagate
	///

	@Test
	void editGroupDetailsAndPropagate_refusesATeamThatDoesNotExist() {
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> {
			instance.editGroupDetailsAndPropagate(adminUser, "cur", "type", "new", "newDesc");
		});

		assertEquals("Group cur does not exist", ex.getMessage());
	}

	@Test
	void editGroupDetailsAndPropagate_refusesAnIdAnotherTeamHas() throws Exception {
		instance.addGroup(adminUser, "cur", "CUSTOM", "desc");
		instance.addGroup(adminUser, "new", "CUSTOM", "desc");

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> instance.editGroupDetailsAndPropagate(adminUser, "cur", "CUSTOM", "new", "newDesc"));

		assertEquals("Group new of type CUSTOM already exist", ex.getMessage());
	}

	@Test
	void editGroupDetailsAndPropagate_movesMembersAndAccessToTheNewId() throws Exception {
		instance.addGroup(adminUser, "oldGroupId", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.addUserToGroup(adminUser, "oldGroupId", "adminid", AuthProvider.NATIVE.getLabel());

		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", adminUser);
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", adminUser);

		// add group permissions
		String endDate = ZonedDateTime.now().plusDays(2).toString();
		SecurityGroupProjectUtils.addProjectGroupPermission(adminUser, "oldGroupId", "CUSTOM", "pid1", "EDIT", endDate);
		SecurityGroupEngineUtils.addEngineGroupPermission(adminUser, "oldGroupId", "CUSTOM", "eid1", "EDIT", endDate);

		// edit
		instance.editGroupDetailsAndPropagate(adminUser, "oldGroupId", "CUSTOM", "newGroupId", "newDesc");

		// assert old doesnt work
		assertFalse(instance.groupExists("oldGroupId", "CUSTOM"));
		assertNull(SecurityGroupEngineUtils.getGroupDatabasePermission("oldGroupId", "CUSTOM", "eid1"));
		assertNull(SecurityGroupProjectUtils.getGroupProjectPermission("oldGroupId", "CUSTOM", "pid1"));

		// assert new does
		assertTrue(instance.groupExists("newGroupId", "CUSTOM"));
		assertEquals(2, SecurityGroupEngineUtils.getGroupDatabasePermission("newGroupId", "CUSTOM", "eid1"));
		assertEquals(2, SecurityGroupProjectUtils.getGroupProjectPermission("newGroupId", "CUSTOM", "pid1"));

		List<String> userCustomGroups = AdminSecurityGroupUtils
				.getUserCustomGroups(adminUser.getAccessToken(AuthProvider.NATIVE));
		assertEquals(1, userCustomGroups.size());
		assertEquals("newGroupId", userCustomGroups.getFirst());
	}

	@Test
	void editGroupDetailsAndPropagate_movesModelUsageLimitsToTheNewId() throws Exception {
		instance.addGroup(adminUser, "oldGroupId", "CUSTOM", "desc");
		saveLimit(ModelUsageLimitKey.team("eid1", "oldGroupId", "CUSTOM"), ModelUsageLimit.unlimited());
		saveLimit(ModelUsageLimitKey.teamTotal("oldGroupId", "CUSTOM"), sharedTokensADay(1000));

		instance.editGroupDetailsAndPropagate(adminUser, "oldGroupId", "CUSTOM", "newGroupId", "newDesc");

		assertNull(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.team("eid1", "oldGroupId", "CUSTOM")));
		assertNull(SecurityModelUsageLimitUtils.getTeamTotal("oldGroupId", "CUSTOM"));
		assertTrue(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.team("eid1", "newGroupId", "CUSTOM"))
				.isUnlimited());
		assertNotNull(SecurityModelUsageLimitUtils.getTeamTotal("newGroupId", "CUSTOM"));
	}

	private static ModelUsageLimit sharedTokensADay(long amount) {
		return ModelUsageLimit.of(List.of(new ModelUsageLimitRule(Metric.TOKENS, amount, Window.DAY, Counts.SHARED)));
	}

	///
	/// addUserToGroup
	///

	@Test
	void addUserToGroup_refusesATeamThatDoesNotExist() {
		String endDate = ZonedDateTime.now().plusDays(2).toString();
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> instance.addUserToGroup(adminUser, "gid", "adminid", "NATIVE", endDate));
		assertEquals("Group gid does not exist", ex.getMessage());
	}

	@Test
	void addUserToGroup_refusesSomeoneAlreadyInTheTeam() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		instance.addUserToGroup(adminUser, "gid", "adminid", "NATIVE", endDate);

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> instance.addUserToGroup(adminUser, "gid", "adminid", "NATIVE", endDate));
		assertEquals("User adminid already has access to group gid", ex.getMessage());
	}

	@Test
	void addUserToGroup_refusesSomeoneWhoDoesNotExist() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		String endDate = ZonedDateTime.now().plusDays(2).toString();

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> instance.addUserToGroup(adminUser, "gid", "wrong", "NATIVE", endDate));
		assertEquals("User wrong does not exist", ex.getMessage());
	}

	@Test
	void addUserToGroup_savesTheMemberWithTheirEndDate() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		instance.addUserToGroup(adminUser, "gid", "adminid", "NATIVE", endDate);

		List<Map<String, Object>> groupMembers = instance.getGroupMembers("gid", null, 0, 0);
		assertEquals(1, groupMembers.size());
		Map<String, Object> groupMember = groupMembers.get(0);
		assertEquals("adminname", groupMember.get("name"));

		Object ed = queryValue("SELECT ENDDATE FROM CUSTOMGROUPASSIGNMENT WHERE GROUPID=? AND USERID=?", "gid",
				"adminid");
		LocalDateTime eldt = ed instanceof Timestamp ? ((Timestamp) ed).toLocalDateTime() : (LocalDateTime) ed;

		// assert end date is 2 days later as specified
		assertTrue(LocalDateTime.now().plusDays(1).isBefore(eldt));
		assertTrue(LocalDateTime.now().plusDays(3).isAfter(eldt));
	}

	@Test
	void addUserToGroup_savesTheMemberWithNoEndDateWhenNoneIsGiven() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		instance.addUserToGroup(adminUser, "gid", "adminid", "NATIVE", null);

		List<Map<String, Object>> groupMembers = instance.getGroupMembers("gid", null, 0, 0);
		assertEquals(1, groupMembers.size());
		Map<String, Object> groupMember = groupMembers.get(0);
		assertEquals("adminname", groupMember.get("name"));

		assertNull(groupMember.get("enddate"));
	}

	///
	/// removeUserFromGroup
	///

	@Test
	void removeUserFromGroup_refusesATeamThatDoesNotExist() {
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> instance.removeUserFromGroup("gid", "adminid", "NATIVE"));
		assertEquals("Group gid does not exist", ex.getMessage());
	}

	@Test
	void removeUserFromGroup_refusesSomeoneWhoIsNotInTheTeam() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> instance.removeUserFromGroup("gid", "adminid", "NATIVE"));
		assertEquals("User adminid does not have access to group gid", ex.getMessage());
	}

	@Test
	void removeUserFromGroup_removesTheMember() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		instance.addUserToGroup(adminUser, "gid", "adminid", "NATIVE", endDate);

		List<Map<String, Object>> groupMembers = instance.getGroupMembers("gid", null, 0, 0);
		assertEquals(1, groupMembers.size());

		instance.removeUserFromGroup("gid", "adminid", "NATIVE");

		groupMembers = instance.getGroupMembers("gid", null, 0, 0);
		assertEquals(0, groupMembers.size());
	}

	///
	/// getGroups
	///

	@Test
	void getGroups_searchesAndPagesTheTeams() throws Exception {
		instance.addGroup(adminUser, "foo1", "CUSTOM", "desc");
		instance.addGroup(adminUser, "foo2", "CUSTOM", "desc");
		instance.addGroup(adminUser, "bar1", "CUSTOM", "desc");
		instance.addGroup(adminUser, "bar2", "CUSTOM", "desc");

		List<Map<String, Object>> groups = instance.getGroups("foo", 1, 1);
		assertEquals(1, groups.size());
		assertEquals("foo2", groups.getFirst().get("id"));
	}

	///
	/// getGroupMembers
	///

	@Test
	void getGroupMembers_refusesATeamThatDoesNotExist() {
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> instance.getGroupMembers("gid", null, 0, 0));
		assertEquals("Group gid with type custom does not exist", ex.getMessage());
	}

	@Test
	void getGroupMembers_appliesTheLimitAndTheOffset() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		instance.addUserToGroup(adminUser, "gid", "adminid", "NATIVE", endDate);

		UnitTestSecurityAuthUtils.createUser("b2", false);
		UnitTestSecurityAuthUtils.createUser("c3", false);
		UnitTestSecurityAuthUtils.createUser("d4", false);

		instance.addUserToGroup(adminUser, "gid", "b2id", "NATIVE", endDate);
		instance.addUserToGroup(adminUser, "gid", "c3id", "NATIVE", endDate);
		instance.addUserToGroup(adminUser, "gid", "d4id", "NATIVE", endDate);

		List<Map<String, Object>> groupMembers = instance.getGroupMembers("gid", "id", 2, 2);

		assertEquals(2, groupMembers.size());
		assertEquals("c3id", groupMembers.getFirst().get("userid"));
		assertEquals("d4id", groupMembers.getLast().get("userid"));
	}

	@Test
	void getGroupMembers_searchesByEmail() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		instance.addUserToGroup(adminUser, "gid", "adminid", "NATIVE", endDate);

		UnitTestSecurityAuthUtils.createUser("b2", false);
		UnitTestSecurityAuthUtils.createUser("c3", false);
		UnitTestSecurityAuthUtils.createUser("d4", false);

		instance.addUserToGroup(adminUser, "gid", "b2id", "NATIVE", endDate);
		instance.addUserToGroup(adminUser, "gid", "c3id", "NATIVE", endDate);
		instance.addUserToGroup(adminUser, "gid", "d4id", "NATIVE", endDate);

		// testing the like functionality on email
		List<Map<String, Object>> groupMembers = instance.getGroupMembers("gid", "2@test.com", 0, 0);

		assertEquals(1, groupMembers.size());
		assertEquals("b2id", groupMembers.getFirst().get("userid"));
	}

	///
	/// getNumMembersInGroup
	///

	@Test
	void getNumMembersInGroup_refusesATeamThatDoesNotExist() {
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> instance.getNumMembersInGroup("gid", null));
		assertEquals("Group gid with type custom does not exist", ex.getMessage());
	}

	@Test
	void getNumMembersInGroup_countsEveryMemberWithNoSearch() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		instance.addUserToGroup(adminUser, "gid", "adminid", "NATIVE", endDate);

		UnitTestSecurityAuthUtils.createUser("b2", false);
		UnitTestSecurityAuthUtils.createUser("c3", false);
		UnitTestSecurityAuthUtils.createUser("d4", false);

		instance.addUserToGroup(adminUser, "gid", "b2id", "NATIVE", endDate);
		instance.addUserToGroup(adminUser, "gid", "c3id", "NATIVE", endDate);
		instance.addUserToGroup(adminUser, "gid", "d4id", "NATIVE", endDate);

		Long num = instance.getNumMembersInGroup("gid", null);
		assertEquals(4, num.intValue());
	}

	@Test
	void getNumMembersInGroup_countsOnlyTheMembersTheSearchFinds() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		instance.addUserToGroup(adminUser, "gid", "adminid", "NATIVE", endDate);

		UnitTestSecurityAuthUtils.createUser("b2", false);
		UnitTestSecurityAuthUtils.createUser("c3", false);
		UnitTestSecurityAuthUtils.createUser("d4", false);

		instance.addUserToGroup(adminUser, "gid", "b2id", "NATIVE", endDate);
		instance.addUserToGroup(adminUser, "gid", "c3id", "NATIVE", endDate);
		instance.addUserToGroup(adminUser, "gid", "d4id", "NATIVE", endDate);

		Long num = instance.getNumMembersInGroup("gid", "c3");
		assertEquals(1, num.intValue());
	}

	///
	/// GetNonGroupMembers
	///

	@Test
	void getNonGroupMembers_refusesATeamThatDoesNotExist() {
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
				() -> instance.getNonGroupMembers("gid", null, 0, 0));
		assertEquals("Group gid with type custom does not exist", ex.getMessage());
	}

	@Test
	void getNonGroupMembers_listsThePeopleWhoAreNotInTheTeam() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		instance.addUserToGroup(adminUser, "gid", "adminid", "NATIVE", endDate);

		UnitTestSecurityAuthUtils.createUser("b2", false);
		UnitTestSecurityAuthUtils.createUser("c3", false);
		UnitTestSecurityAuthUtils.createUser("d4", false);

		List<Map<String, Object>> nonGroupMembers = instance.getNonGroupMembers("gid", null, 0, 0);

		assertEquals(3, nonGroupMembers.size());
		assertEquals(0, nonGroupMembers.stream().map(s -> s.get("id")).filter(s -> s.equals("adminid")).count());

	}

	@Test
	void getNonGroupMembers_listsOnlyThePeopleTheSearchFinds() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		String endDate = ZonedDateTime.now().plusDays(2).toString();
		instance.addUserToGroup(adminUser, "gid", "adminid", "NATIVE", endDate);

		UnitTestSecurityAuthUtils.createUser("b2", false);
		UnitTestSecurityAuthUtils.createUser("c3", false);
		UnitTestSecurityAuthUtils.createUser("d4", false);

		List<Map<String, Object>> nonGroupMembers = instance.getNonGroupMembers("gid", "b2", 0, 0);

		assertEquals(1, nonGroupMembers.size());
		assertEquals("b2id", nonGroupMembers.get(0).get("id"));
	}

	///
	/// addGroupProjectPermission
	///

	@Test
	void addGroupProjectPermission_refusesATeamThatDoesNotExist() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.addGroupProjectPermission(adminUser, "nope", "CUSTOM", "pid1", 1, null));
		assertEquals("Group nope with type CUSTOM does not exist", e.getMessage());
	}

	@Test
	void addGroupProjectPermission_refusesATeamThatAlreadyHasAccess() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", adminUser);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null);

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null));
		assertEquals("Group gid already has access to project pid1 with permission = OWNER", e.getMessage());
	}

	@Test
	void addGroupProjectPermission_givesTheTeamTheLevel() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", adminUser);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null);

		assertEquals(1, instance.groupProjectPermission("gid", "CUSTOM", "pid1"));
	}

	///
	/// editGroupProjectPermission
	///

	@Test
	void editGroupProjectPermission_refusesATeamWithNoAccessToTheProject() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.editGroupProjectPermission(adminUser, "nope", "CUSTOM", "pid1", 1, null));
		assertEquals("Group nope does not currently have access to project pid1 to edit", e.getMessage());
	}

	@Test
	void editGroupProjectPermission_refusesTheLevelTheTeamAlreadyHas() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", adminUser);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null);

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.editGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null));
		assertEquals("Group gid already has permission level OWNER to project pid1", e.getMessage());
	}

	@Test
	void editGroupProjectPermission_changesTheTeamsLevel() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", adminUser);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 2, null);
		assertEquals(2, instance.groupProjectPermission("gid", "CUSTOM", "pid1"));

		instance.editGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null);
		assertEquals(1, instance.groupProjectPermission("gid", "CUSTOM", "pid1"));
	}

	///
	/// removeGroupProjectPermission
	///

	@Test
	void removeGroupProjectPermission_refusesATeamWithNoAccessToTheProject() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.removeGroupProjectPermission(adminUser, "nope", "CUSTOM", "pid1"));
		assertEquals("Group nope does not currently have access to project pid1 to remove", e.getMessage());
	}

	@Test
	void removeGroupProjectPermission_removesTheTeamsAccess() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", adminUser);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null);

		instance.removeGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1");
		assertEquals(-1, instance.groupProjectPermission("gid", "CUSTOM", "pid1"));
	}

	///
	/// getProjectsForGroup
	///

	@Test
	void getProjectsForGroup_refusesATeamThatDoesNotExist() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.getProjectsForGroup("nope", "CUSTOM", null, 0, 0, null));
		assertEquals("Group nope with type CUSTOM does not exist", e.getMessage());
	}

	@Test
	void getProjectsForGroup_searchesAndPagesTheTeamsProjects() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		instance.addGroup(adminUser, "gid2", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createProject("pid", "pname", adminUser);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", adminUser);
		UnitTestSecurityAuthUtils.createProject("projectid1", "projectname1", adminUser);
		UnitTestSecurityAuthUtils.createProject("pid2", "pname2", adminUser);
		UnitTestSecurityAuthUtils.createProject("pid3", "pname3", adminUser);

		instance.addGroupProjectPermission(adminUser, "gid2", "CUSTOM", "pid", 1, null);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "projectid1", 1, null);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid2", 1, null);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid3", 1, null);

		List<Map<String, Object>> values = instance.getProjectsForGroup("gid", "CUSTOM", "pid", 1, 1, null);

		// make sure that the only value we get back is the one for the group id, that
		// starts with pid,
		// that is offset by 1
		assertEquals(1, values.size());
		Map<String, Object> map = values.getFirst();
		assertEquals("pid2", map.get("project_id"));
	}

	@Test
	void getProjectsForGroup_listsOnlyTheGivenProjectTypes() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createProjectOfType("pid1", "pname1", "CODE", adminUser);
		UnitTestSecurityAuthUtils.createProjectOfType("pid2", "pname2", "BLOCKS", adminUser);

		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid2", 1, null);

		List<Map<String, Object>> values = instance.getProjectsForGroup("gid", "CUSTOM", null, 0, 0, List.of("CODE"));
		assertEquals(1, values.size());
		assertEquals("pid1", values.getFirst().get("project_id"));

		assertEquals(2, instance.getProjectsForGroup("gid", "CUSTOM", null, 0, 0, null).size());
	}

	///
	/// getNumProjectsFOrGroup
	///

	@Test
	void getNumProjectsForGroup_refusesATeamThatDoesNotExist() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.getNumProjectsForGroup("nope", "CUSTOM", null, null));
		assertEquals("Group nope with type CUSTOM does not exist", e.getMessage());
	}

	@Test
	void getNumProjectsForGroup_countsOnlyTheTeamsProjectsTheSearchFinds() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		instance.addGroup(adminUser, "gid2", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createProject("pid", "pname", adminUser);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", adminUser);
		UnitTestSecurityAuthUtils.createProject("projectid1", "projectname1", adminUser);
		UnitTestSecurityAuthUtils.createProject("pid2", "pname2", adminUser);
		UnitTestSecurityAuthUtils.createProject("pid3", "pname3", adminUser);

		instance.addGroupProjectPermission(adminUser, "gid2", "CUSTOM", "pid", 1, null);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "projectid1", 1, null);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid2", 1, null);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid3", 1, null);

		long count = instance.getNumProjectsForGroup("gid", "CUSTOM", "pid", null);

		// make sure its 3, pid1, pid2, pid3 are correct
		assertEquals(3, count);
	}

	@Test
	void getNumProjectsForGroup_countsOnlyTheGivenProjectTypes() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createProjectOfType("pid1", "pname1", "CODE", adminUser);
		UnitTestSecurityAuthUtils.createProjectOfType("pid2", "pname2", "BLOCKS", adminUser);

		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid2", 1, null);

		assertEquals(1, instance.getNumProjectsForGroup("gid", "CUSTOM", null, List.of("BLOCKS")));
		assertEquals(2, instance.getNumProjectsForGroup("gid", "CUSTOM", null, null));
	}

	///
	/// getAvailableProjectsForGroup
	///
	@Test
	void getAvailableProjectsForGroup_refusesATeamThatDoesNotExist() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.getAvailableProjectsForGroup("nope", "CUSTOM", null, 0, 0, null));
		assertEquals("Group nope with type CUSTOM does not exist", e.getMessage());
	}

	@Test
	void getAvailableProjectsForGroup_searchesAndPagesProjectsWithoutTheTeam() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		instance.addGroup(adminUser, "gid2", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createProject("pid", "pname", adminUser);
		UnitTestSecurityAuthUtils.createProject("pid1", "pname1", adminUser);
		UnitTestSecurityAuthUtils.createProject("projectid1", "projectname1", adminUser);
		UnitTestSecurityAuthUtils.createProject("pid2", "pname2", adminUser);
		UnitTestSecurityAuthUtils.createProject("pid3", "pname3", adminUser);

		instance.addGroupProjectPermission(adminUser, "gid2", "CUSTOM", "pid", 1, null);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null);

		List<Map<String, Object>> values = instance.getAvailableProjectsForGroup("gid", "CUSTOM", "pid", 0, 0, null);

		// the team has pid1, and the search does not match projectid1
		assertEquals(3, values.size());
		Map<String, Object> map = values.getFirst();
		assertEquals("pid", map.get("project_id"));
		Map<String, Object> map2 = values.get(1);
		assertEquals("pid2", map2.get("project_id"));
		Map<String, Object> map3 = values.get(2);
		assertEquals("pid3", map3.get("project_id"));

		// limit and offset check
		values = instance.getAvailableProjectsForGroup("gid", "CUSTOM", "pid", 1, 1, null);
		assertEquals(1, values.size());
		map = values.getFirst();
		assertEquals("pid2", map.get("project_id"));
	}

	@Test
	void getAvailableProjectsForGroup_listsOnlyTheGivenProjectTypes() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createProjectOfType("pid1", "pname1", "CODE", adminUser);
		UnitTestSecurityAuthUtils.createProjectOfType("pid2", "pname2", "CODE", adminUser);
		UnitTestSecurityAuthUtils.createProjectOfType("pid3", "pname3", "BLOCKS", adminUser);
		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "pid1", 1, null);

		List<Map<String, Object>> values = instance.getAvailableProjectsForGroup("gid", "CUSTOM", null, 0, 0,
				List.of("BLOCKS"));
		assertEquals(1, values.size());
		assertEquals("pid3", values.getFirst().get("project_id"));

		assertEquals(2, instance.getAvailableProjectsForGroup("gid", "CUSTOM", null, 0, 0, null).size());
	}

	///
	/// addGroupEnginePermission
	///

	@Test
	void addGroupEnginePermission_refusesATeamThatDoesNotExist() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.addGroupEnginePermission(adminUser, "nope", "CUSTOM", "pid1", 1, null));
		assertEquals("Group nope with type CUSTOM does not exist", e.getMessage());
	}

	@Test
	void addGroupEnginePermission_refusesATeamThatAlreadyHasAccess() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", adminUser);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid1", 1, null);

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid1", 1, null));
		assertEquals("Group gid already has access to engine eid1 with permission = OWNER", e.getMessage());
	}

	@Test
	void addGroupEnginePermission_givesTheTeamTheLevel() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", adminUser);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid1", 1, null);

		assertEquals(1, instance.groupEnginePermission("gid", "CUSTOM", "eid1"));
	}

	///
	/// editGroupEnginePermission
	///

	@Test
	void editGroupEnginePermission_refusesATeamWithNoAccessToTheEngine() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.editGroupEnginePermission(adminUser, "nope", "CUSTOM", "eid1", 1, null));
		assertEquals("Group nope does not currently have access to engine eid1 to edit", e.getMessage());
	}

	@Test
	void editGroupEnginePermission_refusesTheLevelTheTeamAlreadyHas() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", adminUser);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid1", 1, null);

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.editGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid1", 1, null));
		assertEquals("Group gid already has permission level OWNER to engine eid1", e.getMessage());
	}

	@Test
	void editGroupEnginePermission_changesTheTeamsLevel() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", adminUser);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid1", 2, null);
		assertEquals(2, instance.groupEnginePermission("gid", "CUSTOM", "eid1"));

		instance.editGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid1", 1, null);
		assertEquals(1, instance.groupEnginePermission("gid", "CUSTOM", "eid1"));
	}

	///
	/// removeGroupEnginePermission
	///

	@Test
	void removeGroupEnginePermission_refusesATeamWithNoAccessToTheEngine() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.removeGroupEnginePermission(adminUser, "nope", "CUSTOM", "eid1"));
		assertEquals("Group nope does not currently have access to engine eid1 to remove", e.getMessage());
	}

	@Test
	void removeGroupEnginePermission_removesTheTeamsAccess() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", adminUser);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid1", 1, null);

		instance.removeGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid1");
		assertEquals(-1, instance.groupEnginePermission("gid", "CUSTOM", "eid1"));
	}

	///
	/// getEnginesForGroup
	///

	@Test
	void getEnginesForGroup_refusesATeamThatDoesNotExist() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.getEnginesForGroup("nope", "CUSTOM", null, 0, 0));
		assertEquals("Group nope with type CUSTOM does not exist", e.getMessage());
	}

	@Test
	void getEnginesForGroup_searchesAndPagesTheTeamsEngines() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		instance.addGroup(adminUser, "gid2", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createEngine("eid", "ename", adminUser);
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", adminUser);
		UnitTestSecurityAuthUtils.createEngine("foobar", "foobarname", adminUser);
		UnitTestSecurityAuthUtils.createEngine("eid2", "ename2", adminUser);
		UnitTestSecurityAuthUtils.createEngine("eid3", "ename3", adminUser);

		instance.addGroupEnginePermission(adminUser, "gid2", "CUSTOM", "eid", 1, null);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid1", 1, null);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "foobar", 1, null);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid2", 1, null);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid3", 1, null);

		List<Map<String, Object>> values = instance.getEnginesForGroup("gid", "CUSTOM", "eid", 0, 0);

		// only the engines of this team that the search matches
		assertEquals(3, values.size());
		Map<String, Object> map = values.getFirst();
		assertEquals("eid1", map.get("engine_id"));
		Map<String, Object> map2 = values.get(1);
		assertEquals("eid2", map2.get("engine_id"));
		Map<String, Object> map3 = values.get(2);
		assertEquals("eid3", map3.get("engine_id"));

		// use limit and offset
		values = instance.getEnginesForGroup("gid", "CUSTOM", "eid", 1, 1);
		assertEquals(1, values.size());
		map = values.getFirst();
		assertEquals("eid2", map.get("engine_id"));
	}

	///
	/// getNumEnginesForGroup
	///

	@Test
	void getNumEnginesForGroup_refusesATeamThatDoesNotExist() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.getNumEnginesForGroup("nope", "CUSTOM", null));
		assertEquals("Group nope with type CUSTOM does not exist", e.getMessage());
	}

	@Test
	void getNumEnginesForGroup_countsOnlyTheTeamsEnginesTheSearchFinds() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		instance.addGroup(adminUser, "gid2", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createEngine("eid", "ename", adminUser);
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", adminUser);
		UnitTestSecurityAuthUtils.createEngine("foobar", "foobarname1", adminUser);
		UnitTestSecurityAuthUtils.createEngine("eid2", "ename2", adminUser);
		UnitTestSecurityAuthUtils.createEngine("eid3", "ename3", adminUser);

		instance.addGroupEnginePermission(adminUser, "gid2", "CUSTOM", "eid", 1, null);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid1", 1, null);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "foobar", 1, null);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid2", 1, null);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid3", 1, null);

		long count = instance.getNumEnginesForGroup("gid", "CUSTOM", "eid");

		// make sure its 3, pid1, pid2, pid3 are correct
		assertEquals(3, count);
	}

	///
	/// getAvailableEnginesForGroup
	///
	@Test
	void getAvailableEnginesForGroup_refusesATeamThatDoesNotExist() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> instance.getAvailableEnginesForGroup("nope", "CUSTOM", null, 0, 0));
		assertEquals("Group nope with type CUSTOM does not exist", e.getMessage());
	}

	@Test
	void getAvailableEnginesForGroup_searchesAndPagesEnginesWithoutTheTeam() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		instance.addGroup(adminUser, "gid2", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createEngine("eid", "ename", adminUser);
		UnitTestSecurityAuthUtils.createEngine("eid1", "ename1", adminUser);
		UnitTestSecurityAuthUtils.createEngine("foobar", "foobarname1", adminUser);
		UnitTestSecurityAuthUtils.createEngine("eid2", "ename2", adminUser);
		UnitTestSecurityAuthUtils.createEngine("eid3", "ename3", adminUser);

		instance.addGroupEnginePermission(adminUser, "gid2", "CUSTOM", "eid", 1, null);
		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "eid1", 1, null);

		List<Map<String, Object>> values = instance.getAvailableEnginesForGroup("gid", "CUSTOM", "eid", 0, 0);

		// the team has eid1, and the search does not match foobar
		assertEquals(3, values.size());
		Map<String, Object> map = values.getFirst();
		assertEquals("eid", map.get("engine_id"));
		Map<String, Object> map2 = values.get(1);
		assertEquals("eid2", map2.get("engine_id"));
		Map<String, Object> map3 = values.get(2);
		assertEquals("eid3", map3.get("engine_id"));

		// limit and offset check
		values = instance.getAvailableEnginesForGroup("gid", "CUSTOM", "eid", 1, 1);
		assertEquals(1, values.size());
		map = values.getFirst();
		assertEquals("eid2", map.get("engine_id"));
	}

	///
	/// getUserCustomGroups
	///

	@Test
	void getUserCustomGroups_listsOnlyTheTeamsThePersonIsIn() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		instance.addGroup(adminUser, "gid2", "CUSTOM", "desc");
		instance.addGroup(adminUser, "gid3", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.addUserToGroupAsUser(adminUser, "gid");
		UnitTestSecurityAuthUtils.addUserToGroupAsUser(adminUser, "gid2");

		List<String> userCustomGroups = AdminSecurityGroupUtils.getUserCustomGroups(adminUser.getPrimaryLoginToken());

		assertEquals(2, userCustomGroups.size());
		assertEquals("gid", userCustomGroups.getFirst());
		assertEquals("gid2", userCustomGroups.get(1));
	}

	///
	/// groupExists
	///

	@Test
	void groupExists_isFalseForATeamThatDoesNotExist() {
		assertFalse(instance.groupExists("gid", "CUSTOM"));
	}

	@Test
	void groupExists_isTrueForATeamThatExists() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		assertTrue(instance.groupExists("gid", "CUSTOM"));
	}

	///
	/// isCustomGroup
	///

	@Test
	void isCustomGroup_isFalseForATeamOfAnotherType() throws Exception {
		instance.addGroup(adminUser, "gid", "not", "desc");
		assertFalse(instance.isCustomGroup("gid"));
	}

	@Test
	void isCustomGroup_isTrueForACustomTeam() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");
		assertTrue(instance.isCustomGroup("gid"));
	}

	///
	/// userExists
	///

	@Test
	void userExists_isFalseForSomeoneWithNoAccount() {
		assertFalse(instance.userExists("foo", "bar"));
	}

	@Test
	void userExists_isTrueForSomeoneWithAnAccount() {
		assertTrue(
				instance.userExists(adminUser.getPrimaryLoginToken().getId(), adminUser.getPrimaryLogin().getLabel()));
	}

	///
	/// getGroupProjectPermission
	///

	@Test
	void groupProjectPermission_givesTheReadOnlyLevelOfATeam() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createProject("foobar", "foobarname1", adminUser);

		instance.addGroupProjectPermission(adminUser, "gid", "CUSTOM", "foobar", 3, null);

		assertEquals(3, instance.groupProjectPermission("gid", "CUSTOM", "foobar"));
	}

	@Test
	void groupProjectPermission_isMinusOneForATeamWithNoAccess() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createProject("foobar", "foobarname1", adminUser);

		assertEquals(-1, instance.groupProjectPermission("gid", "CUSTOM", "foobar"));
	}

	///
	/// getGroupEnginePermission
	///

	@Test
	void groupEnginePermission_givesTheReadOnlyLevelOfATeam() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createEngine("foobar", "foobarname1", adminUser);

		instance.addGroupEnginePermission(adminUser, "gid", "CUSTOM", "foobar", 3, null);

		assertEquals(3, instance.groupEnginePermission("gid", "CUSTOM", "foobar"));
	}

	@Test
	void groupEnginePermission_isMinusOneForATeamWithNoAccess() throws Exception {
		instance.addGroup(adminUser, "gid", "CUSTOM", "desc");

		UnitTestSecurityAuthUtils.createEngine("foobar", "foobarname1", adminUser);

		assertEquals(-1, instance.groupEnginePermission("gid", "CUSTOM", "foobar"));
	}
}
