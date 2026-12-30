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
import static prerna.auth.utils.UnitTestUsageLimits.tokensADay;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.engine.api.IEngine;

/**
 * What an edit of access to a model does to the usage limit on it: the limit
 * stays as it is, unless the edit sends another.
 */
class AccessEditUsageLimitUnitTests extends AbstractAccessEditUnitTestsSetup {

	private static final String MODEL_ID = "editedmodel";

	private static final AccessRow PERSON_ON_MODEL = new AccessRow("ENGINEPERMISSION", "USERID", PERSON_ID, "ENGINEID",
			MODEL_ID);
	private static final AccessRow TEAM_ON_MODEL = new AccessRow("GROUPENGINEPERMISSION", "ID", TEAM_ID, "ENGINEID",
			MODEL_ID);
	private static final AccessRow APP_ON_MODEL = new AccessRow("ENGINE2ENGINEPERMISSION", "GRANTEEENGINEID", APP_ID,
			"ENGINEID", MODEL_ID);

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
}
