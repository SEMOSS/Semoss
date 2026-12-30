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
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.access.ModelUsageLimitRule;
import prerna.auth.access.PermissionSubject;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

/**
 * What an edit of access changes and what it leaves as it is, and what access
 * that has ended counts as, in every way there is to give, edit and remove
 * access: for a person, a team, an app and an engine, on a project, an engine
 * and an insight, one at a time or in a list, by an owner and by an admin.
 *
 * <p>
 * An edit sends a level, an end date or both, and keeps what it does not send:
 * a null end date keeps the one there is and a blank one removes it. Access
 * that has ended is no access, though its row stays in the table until
 * {@link ExpiredAccessRemoval} removes it, up to a minute later. An end date
 * that has passed is refused, and an Author's access never ends. Every way is
 * checked against the same cases, so a new way to edit access belongs in
 * {@link #editsOfPeopleAndTeams()} or {@link #editsOfAppsAndEngines()}, a new
 * way to give it in {@link #adds()} and a new way to remove it in
 * {@link #removals()}.
 * </p>
 */
class AccessEditAndEndDateUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final String PROJECT_ID = "editedproject";
	private static final String ENGINE_ID = "editedengine";
	private static final String INSIGHT_ID = "editedinsight";
	private static final String MODEL_ID = "editedmodel";
	private static final String PERSON_ID = "strangerid";
	private static final String TEAM_ID = "editedteam";
	private static final String APP_ID = "grantedapp";
	private static final String VECTOR_ID = "grantedvectors";

	private static final String NATIVE = AuthProvider.NATIVE.getLabel();
	private static final String CUSTOM = SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE;
	private static final String APP = PermissionSubject.PROJECT_TYPE;
	private static final String VECTOR = IEngine.CATALOG_TYPE.VECTOR.name();

	private static final int OWNER = AccessPermissionEnum.OWNER.getId();
	private static final int EDIT = AccessPermissionEnum.EDIT.getId();
	private static final int READ_ONLY = AccessPermissionEnum.READ_ONLY.getId();

	/** An end date far off, and the same moment as the tables store it, in UTC */
	private static final String END_DATE = "2099-01-01T05:00:00+05:00";
	private static final Timestamp STORED_END_DATE = Timestamp.valueOf("2099-01-01 00:00:00");
	/** The end date access has before an edit */
	private static final Timestamp CURRENT_END_DATE = Timestamp.valueOf("2098-06-30 12:00:00");
	/** An end date that has passed, as a request sends it */
	private static final String PASSED_END_DATE = "2021-01-01T00:00:00Z";
	/** The end date of access that has ended and is not removed yet */
	private static final Timestamp ENDED = Timestamp.valueOf("2021-01-01 00:00:00");
	/** When the access was given, long before any edit */
	private static final Timestamp GIVEN = Timestamp.valueOf("2020-01-01 00:00:00");

	private static final AccessRow PERSON_ON_PROJECT = new AccessRow("PROJECTPERMISSION", "USERID", PERSON_ID,
			"PROJECTID", PROJECT_ID);
	private static final AccessRow PERSON_ON_ENGINE = new AccessRow("ENGINEPERMISSION", "USERID", PERSON_ID, "ENGINEID",
			ENGINE_ID);
	private static final AccessRow PERSON_ON_INSIGHT = new AccessRow("USERINSIGHTPERMISSION", "USERID", PERSON_ID,
			"INSIGHTID", INSIGHT_ID);
	private static final AccessRow PERSON_ON_MODEL = new AccessRow("ENGINEPERMISSION", "USERID", PERSON_ID, "ENGINEID",
			MODEL_ID);
	private static final AccessRow TEAM_ON_PROJECT = new AccessRow("GROUPPROJECTPERMISSION", "ID", TEAM_ID, "PROJECTID",
			PROJECT_ID);
	private static final AccessRow TEAM_ON_ENGINE = new AccessRow("GROUPENGINEPERMISSION", "ID", TEAM_ID, "ENGINEID",
			ENGINE_ID);
	private static final AccessRow TEAM_ON_INSIGHT = new AccessRow("GROUPINSIGHTPERMISSION", "ID", TEAM_ID, "INSIGHTID",
			INSIGHT_ID);
	private static final AccessRow TEAM_ON_MODEL = new AccessRow("GROUPENGINEPERMISSION", "ID", TEAM_ID, "ENGINEID",
			MODEL_ID);
	private static final AccessRow APP_ON_PROJECT = new AccessRow("ENGINE2ENGINEPERMISSION", "GRANTEEENGINEID", APP_ID,
			"ENGINEID", PROJECT_ID);
	private static final AccessRow APP_ON_ENGINE = new AccessRow("ENGINE2ENGINEPERMISSION", "GRANTEEENGINEID", APP_ID,
			"ENGINEID", ENGINE_ID);
	private static final AccessRow APP_ON_MODEL = new AccessRow("ENGINE2ENGINEPERMISSION", "GRANTEEENGINEID", APP_ID,
			"ENGINEID", MODEL_ID);
	private static final AccessRow VECTORS_ON_ENGINE = new AccessRow("ENGINE2ENGINEPERMISSION", "GRANTEEENGINEID",
			VECTOR_ID, "ENGINEID", ENGINE_ID);

	/** What each edit sends, and what it leaves of Read-Only access */
	private static final List<EditCase> EDITS = List.of(
			new EditCase("an end date alone", null, END_DATE, CURRENT_END_DATE, new Access(READ_ONLY, STORED_END_DATE)),
			new EditCase("an end date beside a blank level", " ", END_DATE, CURRENT_END_DATE,
					new Access(READ_ONLY, STORED_END_DATE)),
			new EditCase("the first end date, alone", null, END_DATE, null, new Access(READ_ONLY, STORED_END_DATE)),
			new EditCase("a blank end date alone", null, "", CURRENT_END_DATE, new Access(READ_ONLY, null)),
			new EditCase("a level alone", "EDIT", null, CURRENT_END_DATE, new Access(EDIT, CURRENT_END_DATE)),
			new EditCase("a level alone, on access that never ends", "EDIT", null, null, new Access(EDIT, null)),
			new EditCase("a level and an end date", "EDIT", END_DATE, CURRENT_END_DATE,
					new Access(EDIT, STORED_END_DATE)),
			new EditCase("a level and a blank end date", "EDIT", "", CURRENT_END_DATE, new Access(EDIT, null)),
			new EditCase("the level there is and an end date", "READ_ONLY", END_DATE, CURRENT_END_DATE,
					new Access(READ_ONLY, STORED_END_DATE)));

	/** The edits that give access that has ended again, and what they leave */
	private static final List<EditCase> EDITS_THAT_RENEW = List.of(
			new EditCase("an end date alone", null, END_DATE, ENDED, new Access(READ_ONLY, STORED_END_DATE)),
			new EditCase("a blank end date alone", null, "", ENDED, new Access(READ_ONLY, null)),
			new EditCase("a level and an end date", "EDIT", END_DATE, ENDED, new Access(EDIT, STORED_END_DATE)),
			new EditCase("a level and a blank end date", "EDIT", "", ENDED, new Access(EDIT, null)));

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();

	private User admin;
	private User owner;

	/**
	 * The row that holds the access of one person, team, app or engine to one
	 * project, engine or insight.
	 */
	private record AccessRow(String table, String subjectColumn, String subjectId, String targetColumn,
			String targetId) {

		private String where() {
			return " WHERE " + subjectColumn + "=? AND " + targetColumn + "=?";
		}

		private int bind(PreparedStatement ps, int index) throws SQLException {
			ps.setString(index, subjectId);
			ps.setString(index + 1, targetId);
			return index + 2;
		}
	}

	/** The level and the end date a row holds, null for access that never ends */
	private record Access(int level, Timestamp endDate) {
	}

	/**
	 * What an edit sends, and what the access is after it.
	 *
	 * @param name    what the edit sends, for the message of a failure
	 * @param level   the level it sends, or null for none
	 * @param endDate the end date it sends, blank for never, or null for none
	 * @param current the end date the Read-Only access has before it
	 * @param after   the access it leaves
	 */
	private record EditCase(String name, String level, String endDate, Timestamp current, Access after) {
	}

	/** Gives, edits or removes the access one row holds. */
	@FunctionalInterface
	private interface AccessCall {
		void make(User user, String level, String endDate) throws Exception;
	}

	/**
	 * One way to give, edit or remove access.
	 *
	 * @param row       the row it writes
	 * @param isByAdmin whether an admin makes the call, rather than the owner
	 * @param call      the call
	 */
	private record AccessWay(AccessRow row, boolean isByAdmin, AccessCall call) {
	}

	@BeforeEach
	void setup() throws Exception {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));

		admin = UnitTestSecurityAuthUtils.createUser("admin", true);
		owner = UnitTestSecurityAuthUtils.createUser("owner", false);
		UnitTestSecurityAuthUtils.createUser("stranger", false);
		UnitTestSecurityAuthUtils.createGroup(admin, TEAM_ID, CUSTOM);
		UnitTestSecurityAuthUtils.createProject(APP_ID, "granted app", owner);
		UnitTestSecurityAuthUtils.createEngine(VECTOR_ID, "granted vectors", IEngine.CATALOG_TYPE.VECTOR, owner);
		createTargets(PROJECT_ID, ENGINE_ID, INSIGHT_ID);
		giveReadOnly(PERSON_ID, TEAM_ID, APP_ID, PROJECT_ID, ENGINE_ID, INSIGHT_ID);
		SecurityEngineUtils.setEngineDelegatedPermission(owner, VECTOR_ID, VECTOR, ENGINE_ID, "READ_ONLY", null);
	}

	@AfterEach
	void cleanup() throws Exception {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	///
	/// the ways to edit access
	///

	/** The ways to edit the access of a person or a team, who must have it. */
	static Stream<Named<AccessWay>> editsOfPeopleAndTeams() {
		return Stream.of(
				byOwner("a person on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.editProjectUserPermission(user, PERSON_ID,
								NATIVE, PROJECT_ID, level, endDate)),
				byOwner("a person on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.editEngineUserPermission(user, PERSON_ID, NATIVE,
								ENGINE_ID, level, endDate)),
				byOwner("a person on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityInsightUtils.editInsightUserPermission(user, PERSON_ID,
								NATIVE, PROJECT_ID, INSIGHT_ID, level, endDate)),
				byOwner("a list of people on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.editProjectUserPermissions(user, PROJECT_ID,
								personRows(level), endDate)),
				byOwner("a list of people on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.editEngineUserPermissions(user, ENGINE_ID,
								personEngineRows(level, endDate))),
				byOwner("a list of people on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityInsightUtils.editInsightUserPermissions(user, PROJECT_ID,
								INSIGHT_ID, personRows(level), endDate)),
				byAdmin("a person on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.editProjectUserPermission(PERSON_ID, NATIVE, PROJECT_ID, level, user, endDate)),
				byAdmin("a person on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.editEngineUserPermission(PERSON_ID, NATIVE, ENGINE_ID, level, user, endDate)),
				byAdmin("a person on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user).editInsightUserPermission(
								PERSON_ID, NATIVE, PROJECT_ID, INSIGHT_ID, level, user, endDate)),
				byAdmin("a list of people on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.editProjectUserPermissions(PROJECT_ID, personRows(level), user, endDate)),
				byAdmin("a list of people on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.editEngineUserPermissions(ENGINE_ID, personEngineRows(level, endDate), user)),
				byAdmin("a list of people on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.editInsightUserPermissions(PROJECT_ID, INSIGHT_ID, personRows(level), user, endDate)),
				byOwner("a team on a project", TEAM_ON_PROJECT,
						(user, level, endDate) -> SecurityGroupProjectUtils.editProjectGroupPermission(user, TEAM_ID,
								CUSTOM, PROJECT_ID, level, endDate)),
				byOwner("a team on an engine", TEAM_ON_ENGINE,
						(user, level, endDate) -> SecurityGroupEngineUtils.editDatabaseGroupPermission(user, TEAM_ID,
								CUSTOM, ENGINE_ID, level, endDate)),
				byOwner("a team on an insight", TEAM_ON_INSIGHT,
						(user, level, endDate) -> SecurityGroupInsightsUtils.editInsightGroupPermission(user, TEAM_ID,
								CUSTOM, PROJECT_ID, INSIGHT_ID, level, endDate)),
				byAdmin("a team on a project", TEAM_ON_PROJECT,
						(user, level, endDate) -> AdminSecurityGroupUtils.getInstance(user).editGroupProjectPermission(
								user, TEAM_ID, CUSTOM, PROJECT_ID, levelIdOrNull(level), endDate)),
				byAdmin("a team on an engine", TEAM_ON_ENGINE,
						(user, level, endDate) -> AdminSecurityGroupUtils.getInstance(user).editGroupEnginePermission(
								user, TEAM_ID, CUSTOM, ENGINE_ID, levelIdOrNull(level), endDate)));
	}

	/**
	 * The ways to set the access an app or an engine is given, which edit the
	 * access it has and give it access it does not have.
	 */
	static Stream<Named<AccessWay>> editsOfAppsAndEngines() {
		return Stream.of(
				byOwner("an app on a project", APP_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.setProjectDelegatedPermission(user, APP_ID, APP,
								PROJECT_ID, level, endDate)),
				byOwner("an app on an engine", APP_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.setEngineDelegatedPermission(user, APP_ID, APP,
								ENGINE_ID, level, endDate)),
				byOwner("an engine on an engine", VECTORS_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.setEngineDelegatedPermission(user, VECTOR_ID,
								VECTOR, ENGINE_ID, level, endDate)),
				byAdmin("an app on a project", APP_ON_PROJECT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.setProjectDelegatedPermission(APP_ID, APP, PROJECT_ID, level, user, endDate)),
				byAdmin("an app on an engine", APP_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.setEngineDelegatedPermission(APP_ID, APP, ENGINE_ID, level, user, endDate)),
				byAdmin("an engine on an engine", VECTORS_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.setEngineDelegatedPermission(VECTOR_ID, VECTOR, ENGINE_ID, level, user, endDate)));
	}

	static Stream<Named<AccessWay>> edits() {
		return Stream.concat(editsOfPeopleAndTeams(), editsOfAppsAndEngines());
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditChangesWhatItSendsAndKeepsTheRest(AccessWay way) throws Exception {
		for (EditCase edit : EDITS) {
			setAccess(way.row(), READ_ONLY, edit.current());

			assertDoesNotThrow(() -> make(way, edit.level(), edit.endDate()), edit.name());

			assertEquals(List.of(edit.after()), read(way.row()), edit.name());
		}
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditLeavesEveryOtherRowAsItIs(AccessWay way) throws Exception {
		giveNeighborsAccess();
		List<String> others = readOtherRows(way.row());
		assertTrue(others.size() > 1, "no other rows to compare");

		for (EditCase edit : EDITS) {
			setAccess(way.row(), READ_ONLY, edit.current());

			make(way, edit.level(), edit.endDate());

			assertEquals(others, readOtherRows(way.row()), edit.name());
		}
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditThatSendsNothingIsRefused(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, CURRENT_END_DATE);

		for (String noLevel : new String[] { null, "", " " }) {
			IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
					() -> make(way, noLevel, null));

			assertTrue(
					refusal.getMessage()
							.contains("does not say what to change. Send a permission, an end date or both."),
					refusal.getMessage());
		}
		assertEquals(List.of(new Access(READ_ONLY, CURRENT_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditWithAnEndDateThatCannotBeReadSavesNothing(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, CURRENT_END_DATE);

		for (String level : new String[] { null, "EDIT" }) {
			// a date with no time and no zone does not say when the access ends
			for (String endDate : List.of("soon", "2099-01-01")) {
				IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
						() -> make(way, level, endDate));

				// a list of people on an engine names the person after the date
				assertTrue(refusal.getMessage().contains("The end date " + endDate), refusal.getMessage());
				assertTrue(refusal.getMessage().endsWith("is not a valid date"), refusal.getMessage());
			}
		}
		assertEquals(List.of(new Access(READ_ONLY, CURRENT_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditOfAnEndDateKeepsTheLevelAnotherSaveGivesMeanwhile(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, CURRENT_END_DATE);

		makeWhile(() -> make(way, null, END_DATE), () -> setAccess(way.row(), EDIT, CURRENT_END_DATE));

		assertEquals(List.of(new Access(EDIT, STORED_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditOfALevelKeepsTheEndDateAnotherSaveGivesMeanwhile(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, null);

		makeWhile(() -> make(way, "EDIT", null), () -> setAccess(way.row(), READ_ONLY, CURRENT_END_DATE));

		assertEquals(List.of(new Access(EDIT, CURRENT_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditDoesNotBringBackAccessTakenAwayMeanwhile(AccessWay way) throws Exception {
		for (EditCase edit : EDITS) {
			restoreAccess(way.row());
			setAccess(way.row(), READ_ONLY, edit.current());

			makeWhile(() -> make(way, edit.level(), edit.endDate()), () -> deleteAccess(way.row()));

			assertEquals(List.of(), read(way.row()), edit.name());
		}
	}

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
	/// end dates that have passed
	///

	@ParameterizedTest
	@MethodSource("edits")
	void anEditWithAnEndDateThatHasPassedSavesNothing(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, CURRENT_END_DATE);

		for (String level : new String[] { null, "EDIT" }) {
			assertPassedEndDateRefused(way, level);
		}

		assertEquals(List.of(new Access(READ_ONLY, CURRENT_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("adds")
	void accessIsNotGivenWithAnEndDateThatHasPassed(AccessWay way) throws Exception {
		deleteAccess(way.row());

		assertPassedEndDateRefused(way, "EDIT");

		assertEquals(List.of(), read(way.row()));
	}

	private void assertPassedEndDateRefused(AccessWay way, String level) {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> make(way, level, PASSED_END_DATE));

		assertTrue(refusal.getMessage().contains("The end date " + PASSED_END_DATE), refusal.getMessage());
		assertTrue(refusal.getMessage().endsWith("has already passed. Choose a later one."), refusal.getMessage());
	}

	///
	/// an Author's access never ends
	///

	@ParameterizedTest
	@MethodSource("editsOfPeopleAndTeams")
	void anEditThatMakesAnAuthorRemovesTheEndDate(AccessWay way) throws Exception {
		for (String endDate : new String[] { null, "" }) {
			setAccess(way.row(), READ_ONLY, CURRENT_END_DATE);

			make(way, "OWNER", endDate);

			assertEquals(List.of(new Access(OWNER, null)), read(way.row()));
		}
	}

	@ParameterizedTest
	@MethodSource("editsOfPeopleAndTeams")
	void anEditDoesNotGiveAnAuthorAnEndDate(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, CURRENT_END_DATE);
		assertAuthorEndDateRefused(way, "OWNER");
		assertEquals(List.of(new Access(READ_ONLY, CURRENT_END_DATE)), read(way.row()));

		// an Author already, whether or not the edit says so
		setAccess(way.row(), OWNER, null);
		assertAuthorEndDateRefused(way, "OWNER");
		assertAuthorEndDateRefused(way, null);
		assertEquals(List.of(new Access(OWNER, null)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("editsOfPeopleAndTeams")
	void anAuthorWithAnEndDateKeepsItUntilABlankOneRemovesIt(AccessWay way) throws Exception {
		setAccess(way.row(), OWNER, CURRENT_END_DATE);

		assertAuthorEndDateRefused(way, null);
		assertEquals(List.of(new Access(OWNER, CURRENT_END_DATE)), read(way.row()));

		make(way, null, "");
		assertEquals(List.of(new Access(OWNER, null)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("editsOfPeopleAndTeams")
	void anAuthorCanBeGivenALowerLevelWithAnEndDate(AccessWay way) throws Exception {
		setAccess(way.row(), OWNER, null);

		make(way, "EDIT", END_DATE);

		assertEquals(List.of(new Access(EDIT, STORED_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("adds")
	void authorAccessIsGivenOnlyWithNoEndDate(AccessWay way) throws Exception {
		deleteAccess(way.row());

		assertAuthorEndDateRefused(way, "OWNER");
		assertEquals(List.of(), read(way.row()));

		make(way, "OWNER", null);
		assertEquals(List.of(new Access(OWNER, null)), read(way.row()));
	}

	private void assertAuthorEndDateRefused(AccessWay way, String level) {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> make(way, level, END_DATE));

		assertTrue(refusal.getMessage().contains("An Author's access never ends"), refusal.getMessage());
	}

	///
	/// editing access that is not there
	///

	@ParameterizedTest
	@MethodSource("editsOfPeopleAndTeams")
	void anEditOfAPersonOrTeamWithNoAccessIsRefused(AccessWay way) throws Exception {
		deleteAccess(way.row());

		for (EditCase edit : EDITS) {
			assertRefused(way, edit.level(), edit.endDate());
		}

		assertEquals(List.of(), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("editsOfAppsAndEngines")
	void anAppOrEngineWithNoAccessIsGivenItOnlyWithALevel(AccessWay way) throws Exception {
		deleteAccess(way.row());

		assertRefused(way, null, END_DATE);
		assertRefused(way, null, "");
		assertEquals(List.of(), read(way.row()));

		make(way, "EDIT", END_DATE);
		assertEquals(List.of(new Access(EDIT, STORED_END_DATE)), read(way.row()));
	}

	///
	/// giving access
	///

	/** The ways to give a person or a team access they do not have. */
	static Stream<Named<AccessWay>> adds() {
		return Stream.of(
				byOwner("a person on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.addProjectUser(user, PERSON_ID, NATIVE,
								PROJECT_ID, level, endDate)),
				byOwner("a person on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.addEngineUser(user, PERSON_ID, NATIVE, ENGINE_ID,
								level, endDate, null)),
				byOwner("a person on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityInsightUtils.addInsightUser(user, PERSON_ID, NATIVE,
								PROJECT_ID, INSIGHT_ID, level, endDate)),
				byOwner("a list of people on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityProjectUtils.addProjectUserPermissions(user, PROJECT_ID,
								personRows(level), endDate)),
				byOwner("a list of people on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityEngineUtils.addEngineUserPermissions(user, ENGINE_ID,
								personEngineRows(level, endDate))),
				byOwner("a list of people on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityInsightUtils.addInsightUserPermissions(user, PROJECT_ID,
								INSIGHT_ID, personRows(level), endDate)),
				byAdmin("a person on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user).addProjectUser(PERSON_ID, NATIVE,
								PROJECT_ID, level, user, endDate)),
				byAdmin("a person on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user).addEngineUser(PERSON_ID, NATIVE,
								ENGINE_ID, level, user, endDate, null)),
				byAdmin("a person on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user).addInsightUser(PERSON_ID, NATIVE,
								PROJECT_ID, INSIGHT_ID, level, user, endDate)),
				byAdmin("a list of people on a project", PERSON_ON_PROJECT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.addProjectUserPermissions(PROJECT_ID, personRows(level), user, endDate)),
				byAdmin("a list of people on an engine", PERSON_ON_ENGINE,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.addEngineUserPermissions(ENGINE_ID, personEngineRows(level, endDate), user)),
				byAdmin("a list of people on an insight", PERSON_ON_INSIGHT,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.addInsightUserPermissions(PROJECT_ID, INSIGHT_ID, personRows(level), user, endDate)),
				byOwner("a team on a project", TEAM_ON_PROJECT,
						(user, level, endDate) -> SecurityGroupProjectUtils.addProjectGroupPermission(user, TEAM_ID,
								CUSTOM, PROJECT_ID, level, endDate)),
				byOwner("a team on an engine", TEAM_ON_ENGINE,
						(user, level, endDate) -> SecurityGroupEngineUtils.addEngineGroupPermission(user, TEAM_ID,
								CUSTOM, ENGINE_ID, level, endDate)),
				byOwner("a team on an insight", TEAM_ON_INSIGHT,
						(user, level, endDate) -> SecurityGroupInsightsUtils.addInsightGroupPermission(user, TEAM_ID,
								CUSTOM, PROJECT_ID, INSIGHT_ID, level, endDate)),
				byAdmin("a team on a project", TEAM_ON_PROJECT,
						(user, level, endDate) -> AdminSecurityGroupUtils.getInstance(user).addGroupProjectPermission(
								user, TEAM_ID, CUSTOM, PROJECT_ID, levelIdOrNull(level), endDate)),
				byAdmin("a team on an engine", TEAM_ON_ENGINE,
						(user, level, endDate) -> AdminSecurityGroupUtils.getInstance(user).addGroupEnginePermission(
								user, TEAM_ID, CUSTOM, ENGINE_ID, levelIdOrNull(level), endDate)));
	}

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
	/// the usage limit on a grant to a model
	///

	/** The ways to edit access to a model that has a usage limit. */
	static Stream<Named<AccessWay>> editsOnAModel() {
		return Stream.of(
				byOwner("a person", PERSON_ON_MODEL,
						(user, level, endDate) -> SecurityEngineUtils.editEngineUserPermission(user, PERSON_ID, NATIVE,
								MODEL_ID, level, endDate)),
				byOwner("a list of people", PERSON_ON_MODEL,
						(user, level, endDate) -> SecurityEngineUtils.editEngineUserPermissions(user, MODEL_ID,
								personEngineRows(level, endDate))),
				byAdmin("a person", PERSON_ON_MODEL,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.editEngineUserPermission(PERSON_ID, NATIVE, MODEL_ID, level, user, endDate)),
				byAdmin("a list of people", PERSON_ON_MODEL,
						(user, level, endDate) -> SecurityAdminUtils.getInstance(user)
								.editEngineUserPermissions(MODEL_ID, personEngineRows(level, endDate), user)),
				byOwner("a team", TEAM_ON_MODEL,
						(user, level, endDate) -> SecurityGroupEngineUtils.editDatabaseGroupPermission(user, TEAM_ID,
								CUSTOM, MODEL_ID, level, endDate)),
				byAdmin("a team", TEAM_ON_MODEL,
						(user, level, endDate) -> AdminSecurityGroupUtils.getInstance(user).editGroupEnginePermission(
								user, TEAM_ID, CUSTOM, MODEL_ID, levelIdOrNull(level), endDate)),
				byOwner("an app", APP_ON_MODEL,
						(user, level, endDate) -> SecurityEngineUtils.setEngineDelegatedPermission(user, APP_ID, APP,
								MODEL_ID, level, endDate)),
				byAdmin("an app", APP_ON_MODEL, (user, level, endDate) -> SecurityAdminUtils.getInstance(user)
						.setEngineDelegatedPermission(APP_ID, APP, MODEL_ID, level, user, endDate)));
	}

	@ParameterizedTest
	@MethodSource("editsOnAModel")
	void anEditKeepsTheUsageLimit(AccessWay way) throws Exception {
		giveLimitedAccessToTheModel();
		List<EditCase> edits = Stream.concat(EDITS.stream(), EDITS_THAT_RENEW.stream()).toList();

		for (EditCase edit : edits) {
			setAccess(way.row(), READ_ONLY, edit.current());

			make(way, edit.level(), edit.endDate());

			assertEquals(List.of(edit.after()), read(way.row()), edit.name());
			assertEquals(500L, usageLimitOf(way.row()), edit.name());
		}
	}

	@ParameterizedTest
	@MethodSource("editsOnAModel")
	void anEditKeepsTheUsageLimitWhenTheEndedRowIsRemovedDuringTheSave(AccessWay way) throws Exception {
		giveLimitedAccessToTheModel();
		setAccess(way.row(), READ_ONLY, ENDED);

		// the limit is removed with the row it is on, so without it the access would
		// come back with no limit defined
		makeWhile(() -> make(way, null, END_DATE), () -> {
			assertEquals(1, ExpiredAccessRemoval.removeAllEndedAccess());
			assertEquals(null, usageLimitOf(way.row()));
		});

		assertEquals(List.of(new Access(READ_ONLY, STORED_END_DATE)), read(way.row()));
		assertEquals(500L, usageLimitOf(way.row()));
	}

	@Test
	void anApprovalKeepsTheUsageLimitWhenTheEndedRowIsRemovedDuringTheSave() throws Exception {
		giveLimitedAccessToTheModel();
		setAccess(PERSON_ON_MODEL, READ_ONLY, ENDED);

		makeWhile(
				() -> SecurityEngineUtils
						.approveEngineUserAccessRequests(owner, MODEL_ID,
								List.of(Map.of("requestid", "request", "userid", PERSON_ID, "type", NATIVE,
										"permission", "EDIT")),
								null),
				() -> assertEquals(1, ExpiredAccessRemoval.removeAllEndedAccess()));

		assertEquals(List.of(new Access(EDIT, null)), read(PERSON_ON_MODEL));
		assertEquals(500L, usageLimitOf(PERSON_ON_MODEL));
	}

	@Test
	void givingAccessAgainWithTheSameUsageLimitSavesItWhenTheEndedRowIsRemovedDuringTheSave() throws Exception {
		giveLimitedAccessToTheModel();
		setAccess(PERSON_ON_MODEL, READ_ONLY, ENDED);

		makeWhile(() -> SecurityEngineUtils.addEngineUser(owner, PERSON_ID, NATIVE, MODEL_ID, "EDIT", null,
				tokensADay(500)), () -> assertEquals(1, ExpiredAccessRemoval.removeAllEndedAccess()));

		assertEquals(List.of(new Access(EDIT, null)), read(PERSON_ON_MODEL));
		assertEquals(500L, usageLimitOf(PERSON_ON_MODEL));
	}

	@Test
	void aUsageLimitIsChangedAloneAndKeepsTheLevelAndTheEndDate() throws Exception {
		giveLimitedAccessToTheModel();
		setAccess(PERSON_ON_MODEL, EDIT, CURRENT_END_DATE);

		SecurityEngineUtils.editEngineUserPermission(owner, PERSON_ID, NATIVE, MODEL_ID, null, null, tokensADay(900));

		assertEquals(List.of(new Access(EDIT, CURRENT_END_DATE)), read(PERSON_ON_MODEL));
		assertEquals(900L, usageLimitOf(PERSON_ON_MODEL));
	}

	///
	/// helpers
	///

	private static Named<AccessWay> byOwner(String what, AccessRow row, AccessCall call) {
		return Named.of(what + ", by an owner", new AccessWay(row, false, call));
	}

	private static Named<AccessWay> byAdmin(String what, AccessRow row, AccessCall call) {
		return Named.of(what + ", by an admin", new AccessWay(row, true, call));
	}

	private void make(AccessWay way, String level, String endDate) throws Exception {
		way.call().make(way.isByAdmin() ? admin : owner, level, endDate);
	}

	/**
	 * Checks that a call is refused. Which exception and message depends on the
	 * call, and the tests of each call check them.
	 */
	private void assertRefused(AccessWay way, String level, String endDate) {
		Exception refusal = assertThrows(Exception.class, () -> make(way, level, endDate));

		assertTrue(refusal instanceof IllegalArgumentException || refusal instanceof IllegalAccessException,
				String.valueOf(refusal));
	}

	/**
	 * Saves a change while something else happens between the save's check of the
	 * access and its write.
	 *
	 * @param save      the save
	 * @param meanwhile what happens during it, once
	 */
	private static void makeWhile(Executable save, Executable meanwhile) {
		List<Executable> toHappen = new ArrayList<>(List.of(meanwhile));
		try (var utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			// a save first asks for the time after its check and before its write; what
			// happens meanwhile may ask for it too
			utility.when(Utility::getCurrentSqlTimestampUTC).thenAnswer(call -> {
				if (!toHappen.isEmpty()) {
					toHappen.remove(0).execute();
				}
				return call.callRealMethod();
			});
			assertDoesNotThrow(save);
		}
		assertTrue(toHappen.isEmpty(), "Nothing happened during the save");
	}

	/** Makes a project, an engine and an insight in the project, owned by owner. */
	private void createTargets(String projectId, String engineId, String insightId) {
		UnitTestSecurityAuthUtils.createProject(projectId, projectId, owner);
		UnitTestSecurityAuthUtils.createEngine(engineId, engineId, owner);
		UnitTestSecurityAuthUtils.createInsight(projectId, insightId, insightId, "grid");
		SecurityInsightUtils.addUserInsightCreator(owner, projectId, insightId);
	}

	/**
	 * Gives a person, a team and an app Read-Only access that never ends to a
	 * project and an engine, and the person and the team to an insight.
	 */
	private void giveReadOnly(String userId, String groupId, String appId, String projectId, String engineId,
			String insightId) throws Exception {
		SecurityProjectUtils.addProjectUser(owner, userId, NATIVE, projectId, "READ_ONLY", null);
		SecurityEngineUtils.addEngineUser(owner, userId, NATIVE, engineId, "READ_ONLY", null, null);
		SecurityInsightUtils.addInsightUser(owner, userId, NATIVE, projectId, insightId, "READ_ONLY", null);
		SecurityGroupProjectUtils.addProjectGroupPermission(owner, groupId, CUSTOM, projectId, "READ_ONLY", null);
		SecurityGroupEngineUtils.addEngineGroupPermission(owner, groupId, CUSTOM, engineId, "READ_ONLY", null);
		SecurityGroupInsightsUtils.addInsightGroupPermission(owner, groupId, CUSTOM, projectId, insightId, "READ_ONLY",
				null);
		SecurityProjectUtils.setProjectDelegatedPermission(owner, appId, APP, projectId, "READ_ONLY", null);
		SecurityEngineUtils.setEngineDelegatedPermission(owner, appId, APP, engineId, "READ_ONLY", null);
	}

	/**
	 * Gives another person, team and app the same access, and the same person, team
	 * and app access to another project, engine and insight, so a call that writes
	 * too many rows is seen.
	 */
	private void giveNeighborsAccess() throws Exception {
		UnitTestSecurityAuthUtils.createUser("neighbor", false);
		UnitTestSecurityAuthUtils.createGroup(admin, "otherteam", CUSTOM);
		UnitTestSecurityAuthUtils.createProject("otherapp", "other app", owner);
		createTargets("otherproject", "otherengine", "otherinsight");
		giveReadOnly("neighborid", "otherteam", "otherapp", PROJECT_ID, ENGINE_ID, INSIGHT_ID);
		giveReadOnly(PERSON_ID, TEAM_ID, APP_ID, "otherproject", "otherengine", "otherinsight");
	}

	/**
	 * Makes a model, owned by owner, with a person, a team and an app who have
	 * Read-Only access to it and a limit of 500 tokens a day.
	 */
	private void giveLimitedAccessToTheModel() throws Exception {
		UnitTestSecurityAuthUtils.createEngine(MODEL_ID, "edited model", IEngine.CATALOG_TYPE.MODEL, owner);
		SecurityEngineUtils.addEngineUser(owner, PERSON_ID, NATIVE, MODEL_ID, "READ_ONLY", null, tokensADay(500));
		SecurityGroupEngineUtils.addEngineGroupPermission(owner, TEAM_ID, CUSTOM, MODEL_ID, "READ_ONLY", null,
				tokensADay(500));
		SecurityEngineUtils.setEngineDelegatedPermission(owner, APP_ID, APP, MODEL_ID, "READ_ONLY", null,
				tokensADay(500));
	}

	/** Writes what a row holds, given long ago, without going through a save. */
	private void setAccess(AccessRow row, Integer level, Timestamp endDate) throws Exception {
		int written = QueryExecutionUtility.executeUpdate(securityDb,
				"UPDATE " + row.table() + " SET PERMISSION=?, ENDDATE=?, DATEADDED=?" + row.where(), ps -> {
					ps.setObject(1, level, Types.INTEGER);
					ps.setTimestamp(2, endDate);
					ps.setTimestamp(3, GIVEN);
					row.bind(ps, 4);
				});
		assertEquals(1, written, row.toString());
	}

	private void deleteAccess(AccessRow row) throws Exception {
		assertEquals(1, QueryExecutionUtility.executeUpdate(securityDb, "DELETE FROM " + row.table() + row.where(),
				ps -> row.bind(ps, 1)), row.toString());
	}

	/** Adds the row again when it is not there, for {@link #setAccess} to write. */
	private void restoreAccess(AccessRow row) throws Exception {
		if (!read(row).isEmpty()) {
			return;
		}
		// each table names its subject's type and, for an insight, its project too
		Map<String, String> more = switch (row.table()) {
		case "GROUPPROJECTPERMISSION", "GROUPENGINEPERMISSION" -> Map.of("TYPE", CUSTOM);
		case "GROUPINSIGHTPERMISSION" -> Map.of("TYPE", CUSTOM, "PROJECTID", PROJECT_ID);
		case "USERINSIGHTPERMISSION" -> Map.of("TYPE", NATIVE, "PROJECTID", PROJECT_ID);
		case "ENGINE2ENGINEPERMISSION" ->
			Map.of("GRANTEEENGINETYPE", row.subjectId().equals(APP_ID) ? APP : VECTOR, "ENGINETYPE",
					row.targetId().equals(PROJECT_ID) ? APP : SecurityEngineUtils.getEngineType(ENGINE_ID).toString());
		default -> Map.of("TYPE", NATIVE);
		};
		List<String> columns = new ArrayList<>(more.keySet());
		QueryExecutionUtility
				.executeUpdate(securityDb,
						"INSERT INTO " + row.table() + " (" + row.subjectColumn() + ", " + row.targetColumn() + ", "
								+ String.join(", ", columns) + ") VALUES (?, ?" + ", ?".repeat(columns.size()) + ")",
						ps -> {
							int index = row.bind(ps, 1);
							for (String column : columns) {
								ps.setString(index++, more.get(column));
							}
						});
	}

	/** Reads what each of the subject's rows holds; one row is expected. */
	private List<Access> read(AccessRow row) throws Exception {
		return QueryExecutionUtility.queryList(securityDb,
				"SELECT PERMISSION, ENDDATE FROM " + row.table() + row.where(), ps -> row.bind(ps, 1),
				rs -> new Access(rs.getInt(1), rs.getTimestamp(2)));
	}

	/** Reads every column of the table's other rows, in a fixed order. */
	private List<String> readOtherRows(AccessRow row) throws Exception {
		return QueryExecutionUtility.queryList(securityDb, "SELECT * FROM " + row.table() + " WHERE NOT ("
				+ row.subjectColumn() + "=? AND " + row.targetColumn() + "=?)", ps -> row.bind(ps, 1), rs -> {
					List<String> values = new ArrayList<>();
					for (int column = 1; column <= rs.getMetaData().getColumnCount(); column++) {
						values.add(rs.getString(column));
					}
					return values.toString();
				}).stream().sorted().toList();
	}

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

	/** Whether one of the rows has the id in one of its columns */
	private static boolean names(List<Map<String, Object>> rows, String id) {
		return rows.stream().anyMatch(row -> row.containsValue(id));
	}

	/**
	 * Makes a list with the person's row, which has a level only when one is sent.
	 */
	private static List<Map<String, String>> personRows(String level) {
		Map<String, String> row = new HashMap<>(Map.of("userid", PERSON_ID));
		if (level != null) {
			row.put("permission", level);
		}
		return List.of(row);
	}

	/**
	 * Makes a list with the person's row for an engine, which has a level and an
	 * end date only when they are sent.
	 */
	private static List<Map<String, Object>> personEngineRows(String level, String endDate) {
		Map<String, Object> row = new HashMap<>(personRows(level).get(0));
		if (endDate != null) {
			row.put("endDate", endDate);
		}
		return List.of(row);
	}

	/**
	 * The id of a level, as the admin methods for teams take it, or null for none
	 */
	private static Integer levelIdOrNull(String level) {
		return level == null || level.isBlank() ? null : AccessPermissionEnum.getLevelIdByNameOrReadOnly(level);
	}

	/** Reads the tokens a day the limit on a grant to the model allows, or null. */
	private static Long usageLimitOf(AccessRow row) {
		ModelUsageLimitKey key = switch (row.table()) {
		case "ENGINEPERMISSION" -> ModelUsageLimitKey.direct(MODEL_ID, PERSON_ID, NATIVE);
		case "GROUPENGINEPERMISSION" -> ModelUsageLimitKey.team(MODEL_ID, TEAM_ID, CUSTOM);
		default -> ModelUsageLimitKey.grantee(MODEL_ID, APP_ID, APP);
		};
		ModelUsageLimit limit = SecurityModelUsageLimitUtils.getLimit(key);
		return limit == null ? null : Long.valueOf(limit.getRules().get(0).getAmount());
	}

	private static ModelUsageLimit tokensADay(long amount) {
		return ModelUsageLimit.of(List.of(new ModelUsageLimitRule(ModelUsageLimitRule.Metric.TOKENS, amount,
				ModelUsageLimitRule.Window.DAY, ModelUsageLimitRule.Counts.EACH_PERSON)));
	}
}
