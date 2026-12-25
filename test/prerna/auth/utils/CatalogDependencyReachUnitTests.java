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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mockStatic;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.CatalogDependencyReach.ReachedLink;
import prerna.auth.utils.CatalogDependencyReach.Start;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.model.usage.ModelUsageCost;
import prerna.util.SystemEngineRegistry;

/**
 * Which links a person gets through, walked from where they start, against a
 * disposable security database: an app calls a model, the model runs a
 * guardrail, and the guardrail asks a judge model. The member can read the app,
 * and each test gives them, the app or the engines the access it is about.
 */
public class CatalogDependencyReachUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final String MEMBER_ID = "memberid";
	private static final String APP = "app1";
	private static final String MODEL = "model1";
	private static final String GUARDRAIL = "guardrail1";
	private static final String JUDGE = "judge1";
	private static final String APP_TYPE = "CODE";
	private static final String MODEL_TYPE = "MODEL";
	private static final String GUARDRAIL_TYPE = "GUARDRAIL";
	private static final String PROJECT_GRANTEE = "PROJECT";
	private static final String READ_ONLY = "READ_ONLY";
	private static final String APP_TO_MODEL = "app1|model1|CODE_REFERENCE";
	private static final String MODEL_TO_GUARDRAIL = "model1|guardrail1|GUARDRAIL";
	private static final String GUARDRAIL_TO_JUDGE = "guardrail1|judge1|JUDGE_MODEL";

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();
	private User admin;

	@BeforeEach
	void setup() throws Exception {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		admin = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createUser("member", false);
		UnitTestSecurityAuthUtils.createEngine(MODEL, "Model", IEngine.CATALOG_TYPE.MODEL, admin);
		UnitTestSecurityAuthUtils.createEngine(GUARDRAIL, "Guardrail", IEngine.CATALOG_TYPE.GUARDRAIL, admin);
		UnitTestSecurityAuthUtils.createEngine(JUDGE, "Judge", IEngine.CATALOG_TYPE.MODEL, admin);
		UnitTestSecurityAuthUtils.createProjectOfType(APP, "App", APP_TYPE, admin);
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, APP, MEMBER_ID, READ_ONLY);
		uses(APP, APP_TYPE, MODEL, MODEL_TYPE, CatalogDependencyRole.CODE_REFERENCE);
		uses(MODEL, MODEL_TYPE, GUARDRAIL, GUARDRAIL_TYPE, CatalogDependencyRole.GUARDRAIL);
		uses(GUARDRAIL, GUARDRAIL_TYPE, JUDGE, MODEL_TYPE, CatalogDependencyRole.JUDGE_MODEL);
		AccessChangeVersion.markChanged();
	}

	@AfterEach
	void cleanup() throws Exception {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	@Test
	void aChainIsFollowedThroughEachDelegatedPermissionAndStopsAtTheFirstLinkNothingCovers() throws Exception {
		gives(MODEL, APP, PROJECT_GRANTEE);
		gives(GUARDRAIL, MODEL, MODEL_TYPE);

		CatalogDependencyReach reach = CatalogDependencyReach.fromEverythingUsable(memberPermissions());

		assertEquals(Map.of(APP_TO_MODEL, "DELEGATED [app1]", MODEL_TO_GUARDRAIL, "DELEGATED [model1]",
				GUARDRAIL_TO_JUDGE, "GAP []"), describe(reach));
		assertEquals(Set.of(MODEL, GUARDRAIL), reach.reachedThroughDelegatedPermission());
	}

	@Test
	void thePermissionOfTheAppBehindAChainOfEnginesCoversEveryEngineItsCallsReach() throws Exception {
		gives(MODEL, APP, PROJECT_GRANTEE);
		gives(GUARDRAIL, APP, PROJECT_GRANTEE);
		gives(JUDGE, APP, PROJECT_GRANTEE);

		CatalogDependencyReach reach = CatalogDependencyReach.fromEverythingUsable(memberPermissions());

		assertEquals(Map.of(APP_TO_MODEL, "DELEGATED [app1]", MODEL_TO_GUARDRAIL, "DELEGATED [app1]",
				GUARDRAIL_TO_JUDGE, "DELEGATED [app1]"), describe(reach));
		assertEquals(Set.of(MODEL, GUARDRAIL, JUDGE), reach.reachedThroughDelegatedPermission());
	}

	@Test
	void aLinkIsAGapWhenOnePathToItIsNotCoveredEvenWhenAnotherIs() throws Exception {
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, MEMBER_ID, MODEL, READ_ONLY);
		gives(GUARDRAIL, APP, PROJECT_GRANTEE);
		gives(JUDGE, GUARDRAIL, GUARDRAIL_TYPE);

		Map<String, String> fromEverything = describe(CatalogDependencyReach.fromEverythingUsable(memberPermissions()));
		assertEquals(Map.of(APP_TO_MODEL, "OWN []", MODEL_TO_GUARDRAIL, "GAP [app1]", GUARDRAIL_TO_JUDGE,
				"DELEGATED [guardrail1]"), fromEverything);

		Map<String, String> fromTheApp = describe(
				CatalogDependencyReach.walk(memberPermissions(), List.of(Start.of(APP, APP_TYPE))));
		assertEquals("DELEGATED [app1]", fromTheApp.get(MODEL_TO_GUARDRAIL));

		Map<String, String> fromTheModel = describe(
				CatalogDependencyReach.walk(memberPermissions(), List.of(Start.of(MODEL, MODEL_TYPE))));
		assertEquals(Map.of(MODEL_TO_GUARDRAIL, "GAP []"), fromTheModel);
	}

	@Test
	void aCycleIsWalkedOnceAndNothingIsReachedFromWhatThePersonCannotUse() throws Exception {
		uses(JUDGE, MODEL_TYPE, MODEL, MODEL_TYPE, CatalogDependencyRole.ROUTER_FALLBACK);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, MEMBER_ID, MODEL, READ_ONLY);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, MEMBER_ID, GUARDRAIL, READ_ONLY);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, MEMBER_ID, JUDGE, READ_ONLY);

		assertEquals(
				Map.of(APP_TO_MODEL, "OWN []", MODEL_TO_GUARDRAIL, "OWN []", GUARDRAIL_TO_JUDGE, "OWN []",
						"judge1|model1|ROUTER_FALLBACK", "OWN []"),
				describe(CatalogDependencyReach.fromEverythingUsable(memberPermissions())));

		assertEquals(Map.of(), describe(
				CatalogDependencyReach.fromEverythingUsable(UserCatalogPermissions.readAllFor("nobody", null))));
	}

	/**
	 * The member's permissions, read by their id alone.
	 *
	 * @return their permissions
	 */
	private static UserCatalogPermissions memberPermissions() {
		return UserCatalogPermissions.readAllFor(MEMBER_ID, null);
	}

	/**
	 * Each link a walk reached, as its access and the holders of the delegated
	 * permissions that cover it.
	 *
	 * @param reach the walk
	 * @return such as {@code DELEGATED [app1]}, by the link's edge id
	 */
	private static Map<String, String> describe(CatalogDependencyReach reach) {
		Map<String, String> described = new LinkedHashMap<>();
		for (ReachedLink reached : reach.links()) {
			described.put(reached.link().edgeId(), reached.access().name() + " " + reached.delegatedTo());
		}
		return described;
	}

	/**
	 * Records that one item uses another, as a save of its configuration does.
	 *
	 * @param source     the item that has the dependency
	 * @param sourceType its type
	 * @param target     the item it depends on
	 * @param targetType that one's type
	 * @param role       why
	 */
	private void uses(String source, String sourceType, String target, String targetType, CatalogDependencyRole role) {
		SecurityCatalogDependencyUtils.addAutomaticDependencies(admin, source, sourceType,
				List.of(new Dependency(target, targetType, true, role, null, null)));
	}

	/**
	 * Gives an app or an engine a read only delegated permission on an engine.
	 *
	 * @param engineId    the engine that gives it
	 * @param granteeId   the app or engine that gets it
	 * @param granteeType PROJECT for an app, or the engine's type
	 */
	private void gives(String engineId, String granteeId, String granteeType) throws Exception {
		try (MockedStatic<ModelUsageCost> prices = mockStatic(ModelUsageCost.class)) {
			prices.when(() -> ModelUsageCost.hasKnownPrices(anyString())).thenReturn(false);
			prices.when(() -> ModelUsageCost.priceEntry(anyString())).thenReturn(null);
			SecurityEngineUtils.setEngineDelegatedPermission(admin, granteeId, granteeType, engineId, READ_ONLY, null);
		}
	}
}
