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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.stream.Stream;

import org.javatuples.Pair;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import prerna.util.QueryExecutionUtility;

/**
 * What access that has ended counts as. It is no access, though its row stays
 * in the table until {@link ExpiredAccessRemoval} removes it, up to a minute
 * later. Each way to give, edit and remove access meets such a row.
 */
class EndedAccessUnitTests extends AbstractAccessEditUnitTestsSetup {

	///
	/// editing access that has ended
	///

	@ParameterizedTest
	@MethodSource("edits")
	void anEditThatSetsOrRemovesTheEndDateGivesEndedAccessAgain(AccessWay way) throws Exception {
		for (EditCase edit : EDITS_THAT_RENEW) {
			setAccess(way.row(), READ_ONLY, edit.current());

			assertDoesNotThrow(() -> make(way, edit.level(), edit.endDate()), edit.name());

			assertEquals(List.of(edit.after()), read(way.row()), edit.name());
		}
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditGivesEndedAccessAgainWhenItsRowIsRemovedDuringTheSave(AccessWay way) throws Exception {
		for (EditCase edit : EDITS_THAT_RENEW) {
			restoreAccess(way.row());
			setAccess(way.row(), READ_ONLY, edit.current());

			makeWhile(() -> make(way, edit.level(), edit.endDate()),
					() -> assertEquals(1, ExpiredAccessRemoval.removeAllEndedAccess()));

			assertEquals(List.of(edit.after()), read(way.row()), edit.name());
		}
	}

	@ParameterizedTest
	@MethodSource("editsOfPeopleAndTeams")
	void aLevelAloneDoesNotGiveEndedAccessAgain(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, ENDED);

		// the end date it would keep is past, so the access would still be over; that
		// it would make them an Author, who keeps none, does not change it
		assertRefused(way, "EDIT", null);
		assertRefused(way, "OWNER", null);

		assertEquals(List.of(new Access(READ_ONLY, ENDED)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("editsOfAppsAndEngines")
	void aLevelAloneGivesAnAppOrEngineItsEndedAccessAgainForGood(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, ENDED);

		make(way, "EDIT", null);

		assertEquals(List.of(new Access(EDIT, null)), read(way.row()));
		assertGivenJustNow(way.row());
	}

	///
	/// giving access
	///

	static Stream<Named<AccessWay>> addsAndEditsOfAppsAndEngines() {
		return Stream.concat(adds(), editsOfAppsAndEngines());
	}

	@ParameterizedTest
	@MethodSource("addsAndEditsOfAppsAndEngines")
	void givingAccessOverAccessThatHasEndedStartsItOver(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, ENDED);
		make(way, "EDIT", null);

		// one row, given just now, and not the one that ended beside a new one
		assertEquals(List.of(new Access(EDIT, null)), read(way.row()));
		assertGivenJustNow(way.row());
	}

	@ParameterizedTest
	@MethodSource("adds")
	void givingAccessOverAccessThatHasEndedTakesTheNewEndDate(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, ENDED);

		make(way, "EDIT", END_DATE);

		assertEquals(List.of(new Access(EDIT, STORED_END_DATE)), read(way.row()));
		assertGivenJustNow(way.row());
	}

	@ParameterizedTest
	@MethodSource("addsAndEditsOfAppsAndEngines")
	void givingAccessOverAccessThatHasEndedLeavesOneRowWhenItIsRemovedDuringTheSave(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, ENDED);

		makeWhile(() -> make(way, "EDIT", null), () -> assertEquals(1, ExpiredAccessRemoval.removeAllEndedAccess()));

		assertEquals(List.of(new Access(EDIT, null)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("addsAndEditsOfAppsAndEngines")
	void givingAccessOverARowWithNoLevelLeavesOneRow(AccessWay way) throws Exception {
		setAccess(way.row(), null, null);

		make(way, "EDIT", END_DATE);

		assertEquals(List.of(new Access(EDIT, STORED_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("addsAndEditsOfAppsAndEngines")
	void givingAccessOverAccessThatHasEndedLeavesEveryOtherRowAsItIs(AccessWay way) throws Exception {
		giveNeighborsAccess();
		List<String> others = readOtherRows(way.row());
		setAccess(way.row(), READ_ONLY, ENDED);

		make(way, "EDIT", null);

		assertEquals(others, readOtherRows(way.row()));
	}

	@ParameterizedTest
	@MethodSource("adds")
	void givingAccessToSomeoneWhoHasItIsRefused(AccessWay way) throws Exception {
		for (Timestamp endDate : new Timestamp[] { null, CURRENT_END_DATE }) {
			setAccess(way.row(), READ_ONLY, endDate);

			assertRefused(way, "EDIT", END_DATE);

			assertEquals(List.of(new Access(READ_ONLY, endDate)), read(way.row()));
		}
	}

	@Test
	void givingProjectAccessOverAccessThatHasEndedKeepsThePersonsInsightAccess() throws Exception {
		setAccess(PERSON_ON_PROJECT, READ_ONLY, ENDED);
		setAccess(PERSON_ON_INSIGHT, READ_ONLY, CURRENT_END_DATE);

		SecurityProjectUtils.addProjectUser(owner, PERSON_ID, NATIVE, PROJECT_ID, "EDIT", null);

		assertEquals(List.of(new Access(READ_ONLY, CURRENT_END_DATE)), read(PERSON_ON_INSIGHT));
	}

	///
	/// removing access
	///

	/** The ways to remove access. */
	static Stream<Named<AccessWay>> removals() {
		List<Pair<String, String>> people = List.of(Pair.with(PERSON_ID, NATIVE));
		return Stream.of(
				byOwner("a person from a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.removeProjectUser(user, PERSON_ID, NATIVE,
								PROJECT_ID)),
				byOwner("a person from an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.removeEngineUser(user, PERSON_ID, NATIVE,
								ENGINE_ID)),
				byOwner("a person from an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityInsightUtils.removeInsightUser(user, PERSON_ID, NATIVE,
								PROJECT_ID, INSIGHT_ID)),
				byOwner("a list of people from a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.removeProjectUsers(user, people, PROJECT_ID)),
				byOwner("a list of people from an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.removeEngineUsers(user, people, ENGINE_ID)),
				byOwner("a list of people from an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityInsightUtils.removeInsightUsers(user, people, PROJECT_ID,
								INSIGHT_ID)),
				byAdmin("a person from a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user).removeProjectUser(PERSON_ID,
								NATIVE, PROJECT_ID)),
				byAdmin("a person from an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user).removeEngineUser(PERSON_ID,
								NATIVE, ENGINE_ID)),
				byAdmin("a person from an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user).removeInsightUser(PERSON_ID,
								NATIVE, PROJECT_ID, INSIGHT_ID)),
				byOwner("a team from a project", TEAM_ON_PROJECT,
						(user, level, endDate) -> SecurityGroupProjectUtils.removeProjectGroupPermission(user, TEAM_ID,
								CUSTOM, PROJECT_ID)),
				byOwner("a team from an engine", TEAM_ON_ENGINE,
						(user, level, endDate) -> SecurityGroupEngineUtils.removeDatabaseGroupPermission(user, TEAM_ID,
								CUSTOM, ENGINE_ID)),
				byOwner("a team from an insight", TEAM_ON_INSIGHT,
						(user, level, endDate) -> SecurityGroupInsightsUtils.removeInsightGroupPermission(user, TEAM_ID,
								CUSTOM, PROJECT_ID, INSIGHT_ID)),
				byAdmin("a team from a project", TEAM_ON_PROJECT,
						(user, level, endDate) -> AdminSecurityGroupUtils.getInstance(user)
								.removeGroupProjectPermission(user, TEAM_ID, CUSTOM, PROJECT_ID)),
				byAdmin("a team from an engine", TEAM_ON_ENGINE,
						(user, level, endDate) -> AdminSecurityGroupUtils.getInstance(user)
								.removeGroupEnginePermission(user, TEAM_ID, CUSTOM, ENGINE_ID)),
				byOwner("an app from a project", APP_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.removeProjectDelegatedPermission(user, APP_ID,
								APP, PROJECT_ID)),
				byOwner("an app from an engine", APP_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.removeEngineDelegatedPermission(user, APP_ID, APP,
								ENGINE_ID)),
				byAdmin("an app from a project", APP_ON_PROJECT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.removeProjectDelegatedPermission(APP_ID, APP, PROJECT_ID, user)),
				byAdmin("an app from an engine", APP_ON_ENGINE, (user, level, endDate) -> SecurityAdminUtils
						.getInstance(user).removeEngineDelegatedPermission(APP_ID, APP, ENGINE_ID, user)));
	}

	@ParameterizedTest
	@MethodSource("removals")
	void accessIsRemovedWhetherOrNotItHasEnded(AccessWay way) throws Exception {
		giveNeighborsAccess();
		List<String> others = readOtherRows(way.row());

		for (Timestamp endDate : new Timestamp[] { null, CURRENT_END_DATE, ENDED }) {
			restoreAccess(way.row());
			setAccess(way.row(), READ_ONLY, endDate);

			make(way, null, null);

			assertEquals(List.of(), read(way.row()));
		}
		assertEquals(others, readOtherRows(way.row()));
	}

	///
	/// who and what can still be given access
	///

	@Test
	void aTeamIsOfferedToAProjectAnEngineAndAnInsightOnceItsAccessThereHasEnded() throws Exception {
		assertFalse(isTeamOfferedToTheProject());
		assertFalse(isTeamOfferedToTheEngine());
		assertFalse(isTeamOfferedToTheInsight());

		setAccess(TEAM_ON_PROJECT, READ_ONLY, CURRENT_END_DATE);
		assertFalse(isTeamOfferedToTheProject());

		setAccess(TEAM_ON_PROJECT, READ_ONLY, ENDED);
		setAccess(TEAM_ON_ENGINE, READ_ONLY, ENDED);
		setAccess(TEAM_ON_INSIGHT, READ_ONLY, ENDED);
		assertTrue(isTeamOfferedToTheProject());
		assertTrue(isTeamOfferedToTheEngine());
		assertTrue(isTeamOfferedToTheInsight());
	}

	@Test
	void aTeamIsOfferedAProjectAndAnEngineOnceItsAccessToThemHasEnded() throws Exception {
		AdminSecurityGroupUtils groups = AdminSecurityGroupUtils.getInstance(admin);
		assertFalse(names(groups.getAvailableProjectsForGroup(TEAM_ID, CUSTOM, null, -1, -1, null), PROJECT_ID));
		assertFalse(names(groups.getAvailableEnginesForGroup(TEAM_ID, CUSTOM, null, -1, -1), ENGINE_ID));

		setAccess(TEAM_ON_PROJECT, READ_ONLY, ENDED);
		setAccess(TEAM_ON_ENGINE, READ_ONLY, ENDED);

		assertTrue(names(groups.getAvailableProjectsForGroup(TEAM_ID, CUSTOM, null, -1, -1, null), PROJECT_ID));
		assertTrue(names(groups.getAvailableEnginesForGroup(TEAM_ID, CUSTOM, null, -1, -1), ENGINE_ID));
	}

	///
	/// members of a team
	///

	@Test
	void aMembershipThatHasEndedIsReplacedWhenThePersonIsAddedAgain() throws Exception {
		AdminSecurityGroupUtils groups = AdminSecurityGroupUtils.getInstance(admin);
		groups.addUserToGroup(admin, TEAM_ID, PERSON_ID, NATIVE, null);
		assertThrows(IllegalArgumentException.class,
				() -> groups.addUserToGroup(admin, TEAM_ID, PERSON_ID, NATIVE, END_DATE));
		assertFalse(names(groups.getNonGroupMembers(TEAM_ID, null, -1, -1), PERSON_ID));

		setMembership(ENDED);
		assertTrue(names(groups.getNonGroupMembers(TEAM_ID, null, -1, -1), PERSON_ID));
		groups.addUserToGroup(admin, TEAM_ID, PERSON_ID, NATIVE, END_DATE);

		List<Timestamp[]> memberships = readMemberships();
		assertEquals(1, memberships.size());
		assertEquals(STORED_END_DATE, memberships.get(0)[0]);
		assertTrue(memberships.get(0)[1].after(GIVEN));
	}

	@Test
	void aNewEndDateOrABlankOneGivesAMembershipThatHasEndedAgain() throws Exception {
		AdminSecurityGroupUtils groups = AdminSecurityGroupUtils.getInstance(admin);
		groups.addUserToGroup(admin, TEAM_ID, PERSON_ID, NATIVE, null);

		setMembership(ENDED);
		SecurityGroupManagerUtils.editGroupMemberEndDate(groups, admin, TEAM_ID, PERSON_ID, NATIVE, END_DATE);
		assertEquals(STORED_END_DATE, readMemberships().get(0)[0]);

		setMembership(ENDED);
		SecurityGroupManagerUtils.editGroupMemberEndDate(groups, admin, TEAM_ID, PERSON_ID, NATIVE, "");
		assertEquals(1, readMemberships().size());
		assertEquals(null, readMemberships().get(0)[0]);
	}

	@Test
	void aMembershipIsGivenAgainWhenItsEndedRowIsRemovedDuringTheSave() throws Exception {
		AdminSecurityGroupUtils groups = AdminSecurityGroupUtils.getInstance(admin);
		Executable sweep = () -> assertEquals(1, ExpiredAccessRemoval.removeAllEndedAccess());
		groups.addUserToGroup(admin, TEAM_ID, PERSON_ID, NATIVE, null);

		setMembership(ENDED);
		makeWhile(() -> SecurityGroupManagerUtils.editGroupMemberEndDate(groups, admin, TEAM_ID, PERSON_ID, NATIVE,
				END_DATE), sweep);
		assertEquals(1, readMemberships().size());
		assertEquals(STORED_END_DATE, readMemberships().get(0)[0]);

		setMembership(ENDED);
		makeWhile(() -> groups.addUserToGroup(admin, TEAM_ID, PERSON_ID, NATIVE, null), sweep);
		assertEquals(1, readMemberships().size());
		assertEquals(null, readMemberships().get(0)[0]);
	}

	@Test
	void aMembershipThatHasEndedCanStillBeRemoved() throws Exception {
		AdminSecurityGroupUtils groups = AdminSecurityGroupUtils.getInstance(admin);
		groups.addUserToGroup(admin, TEAM_ID, PERSON_ID, NATIVE, null);
		setMembership(ENDED);

		groups.removeUserFromGroup(TEAM_ID, PERSON_ID, NATIVE);

		assertEquals(0, readMemberships().size());
	}

	///
	/// helpers
	///

	private void assertGivenJustNow(AccessRow row) throws Exception {
		List<Timestamp> given = QueryExecutionUtility.queryList(securityDb,
				"SELECT DATEADDED FROM " + row.table() + row.where(), ps -> row.bind(ps, 1), rs -> rs.getTimestamp(1));
		Timestamp anHourAgo = Timestamp.valueOf(LocalDateTime.now(ZoneOffset.UTC).minusHours(1));

		assertEquals(1, given.size());
		assertTrue(given.get(0).after(anHourAgo), String.valueOf(given.get(0)));
	}

	private void setMembership(Timestamp endDate) throws Exception {
		QueryExecutionUtility.executeUpdate(securityDb,
				"UPDATE CUSTOMGROUPASSIGNMENT SET ENDDATE=?, DATEADDED=? WHERE GROUPID=? AND USERID=?", ps -> {
					ps.setTimestamp(1, endDate);
					ps.setTimestamp(2, GIVEN);
					ps.setString(3, TEAM_ID);
					ps.setString(4, PERSON_ID);
				});
		// what the person could do is cached, so it has to be read again
		AccessChangeVersion.markChanged();
	}

	/** Reads when each of the person's memberships ends and when it was added. */
	private List<Timestamp[]> readMemberships() throws Exception {
		return QueryExecutionUtility.queryList(securityDb,
				"SELECT ENDDATE, DATEADDED FROM CUSTOMGROUPASSIGNMENT WHERE GROUPID=? AND USERID=?", ps -> {
					ps.setString(1, TEAM_ID);
					ps.setString(2, PERSON_ID);
				}, rs -> new Timestamp[] { rs.getTimestamp(1), rs.getTimestamp(2) });
	}

	private boolean isTeamOfferedToTheProject() throws Exception {
		return names(SecurityGroupProjectUtils.getAvailableGroupsForProject(owner, PROJECT_ID, null, -1, -1), TEAM_ID);
	}

	private boolean isTeamOfferedToTheEngine() throws Exception {
		return names(SecurityGroupEngineUtils.getAvailableGroupsForEngine(owner, ENGINE_ID, null, -1, -1), TEAM_ID);
	}

	private boolean isTeamOfferedToTheInsight() throws Exception {
		return names(
				SecurityGroupInsightsUtils.getAvailableGroupsForInsight(owner, PROJECT_ID, INSIGHT_ID, null, -1, -1),
				TEAM_ID);
	}
}
