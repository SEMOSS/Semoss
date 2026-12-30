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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mockStatic;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.model.usage.ModelUsageCost;
import prerna.util.SystemEngineRegistry;
import prerna.util.ValueUtils;

/**
 * Whether a signed in user has everything an item needs, against a disposable
 * security database: an agent uses a vector database, which uses a model. The
 * member can read the agent, and each test gives them, or the agent, the access
 * it is about.
 */
public class UserCatalogDependencyAccessUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final String MEMBER_ID = "memberid";
	private static final String AGENT = "agent1";
	private static final String VECTOR = "vector1";
	private static final String MODEL = "model1";
	private static final String AGENT_TYPE = "WORKSPACE";
	private static final String VECTOR_TYPE = "VECTOR";
	private static final String MODEL_TYPE = "MODEL";
	private static final String PROJECT_GRANTEE = "PROJECT";
	private static final String READ_ONLY = "READ_ONLY";

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();
	private User admin;
	private User member;

	@BeforeEach
	void setup() throws Exception {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		admin = UnitTestSecurityAuthUtils.createUser("admin", true);
		member = UnitTestSecurityAuthUtils.createUser("member", false);
		UnitTestSecurityAuthUtils.createEngine(MODEL, "Model", IEngine.CATALOG_TYPE.MODEL, admin);
		UnitTestSecurityAuthUtils.createEngine(VECTOR, "Vector", IEngine.CATALOG_TYPE.VECTOR, admin);
		UnitTestSecurityAuthUtils.createProjectOfType(AGENT, "Agent", AGENT_TYPE, admin);
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, AGENT, MEMBER_ID, READ_ONLY);
		uses(AGENT, AGENT_TYPE, VECTOR, VECTOR_TYPE, CatalogDependencyRole.KNOWLEDGE);
		uses(VECTOR, VECTOR_TYPE, MODEL, MODEL_TYPE, CatalogDependencyRole.EMBEDDER);
		SecurityModelUsageLimitUtils.markChanged();
	}

	@AfterEach
	void cleanup() throws Exception {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	@Test
	void aUserWhoCanUseEveryDependencyIsReady() {
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, MEMBER_ID, VECTOR, READ_ONLY);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, MEMBER_ID, MODEL, READ_ONLY);

		Map<String, Object> access = UserCatalogDependencyAccess.check(member, AGENT, AGENT_TYPE);

		assertEquals(true, access.get("ready"));
		assertEquals(List.of(), access.get("missing"));
		assertEquals(List.of(), access.get("delegated"));
	}

	@Test
	void aDependencyTheUserCannotUseIsMissingAndNothingBelowItIsChecked() throws Exception {
		Map<String, Object> access = UserCatalogDependencyAccess.check(member, AGENT, AGENT_TYPE);

		assertEquals(false, access.get("ready"));
		assertEquals(List.of(), access.get("delegated"));
		assertEquals(List.of(Map.of("id", VECTOR, "kind", "ENGINE", "type", VECTOR_TYPE, "isPrivate", true,
				"dependentId", AGENT, "role", "KNOWLEDGE")), rows(access.get("missing")));
		assertFalse(access.toString().contains(MODEL));

		SecurityEngineUtils.setEngineDiscoverable(admin, VECTOR, true);

		Map<String, Object> vector = rows(UserCatalogDependencyAccess.check(member, AGENT, AGENT_TYPE).get("missing"))
				.get(0);
		assertEquals(false, vector.get("isPrivate"));
		assertEquals("Vector", vector.get("name"));
	}

	@Test
	void aDelegatedPermissionCoversADependencyAndWhatItUsesIsCheckedInTurn() throws Exception {
		gives(VECTOR, AGENT, PROJECT_GRANTEE);

		Map<String, Object> access = UserCatalogDependencyAccess.check(member, AGENT, AGENT_TYPE);

		assertEquals(false, access.get("ready"));
		assertEquals(List.of(Map.of("id", VECTOR, "kind", "ENGINE", "type", VECTOR_TYPE, "isPrivate", true,
				"dependentId", AGENT, "role", "KNOWLEDGE", "delegatedTo", List.of(AGENT))), rows(access.get("delegated")));
		assertEquals(List.of(Map.of("id", MODEL, "kind", "ENGINE", "type", MODEL_TYPE, "isPrivate", true, "dependentId",
				VECTOR, "role", "EMBEDDER")), rows(access.get("missing")));

		gives(MODEL, VECTOR, VECTOR_TYPE);

		access = UserCatalogDependencyAccess.check(member, AGENT, AGENT_TYPE);
		assertEquals(true, access.get("ready"));
		assertEquals(List.of(), access.get("missing"));
		List<Map<String, Object>> delegated = rows(access.get("delegated"));
		assertEquals(List.of(VECTOR, MODEL), List.of(delegated.get(0).get("id"), delegated.get(1).get("id")));
		assertEquals(List.of(VECTOR), delegated.get(1).get("delegatedTo"));
	}

	@Test
	void aPermissionGivenToTheAgentBehindAChainOfEnginesCoversTheChain() throws Exception {
		gives(VECTOR, AGENT, PROJECT_GRANTEE);
		gives(MODEL, AGENT, PROJECT_GRANTEE);

		Map<String, Object> access = UserCatalogDependencyAccess.check(member, AGENT, AGENT_TYPE);

		assertEquals(true, access.get("ready"));
		List<Map<String, Object>> delegated = rows(access.get("delegated"));
		assertEquals(2, delegated.size());
		assertEquals(MODEL, delegated.get(1).get("id"));
		assertEquals(VECTOR, delegated.get(1).get("dependentId"));
		assertEquals(List.of(AGENT), delegated.get(1).get("delegatedTo"));
	}

	@Test
	void aLinkWhoseCallsRunAsTheUserIsNotCoveredByADelegatedPermission() throws Exception {
		UnitTestSecurityAuthUtils.createProjectOfType("blocks1", "Blocks", "BLOCKS", admin);
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, "blocks1", MEMBER_ID, READ_ONLY);
		uses("blocks1", "BLOCKS", MODEL, MODEL_TYPE, CatalogDependencyRole.BLOCK_ENGINE);
		gives(MODEL, "blocks1", PROJECT_GRANTEE);

		Map<String, Object> access = UserCatalogDependencyAccess.check(member, "blocks1", "BLOCKS");

		assertEquals(false, access.get("ready"));
		assertEquals(List.of(), access.get("delegated"));
		assertEquals(List.of(Map.of("id", MODEL, "kind", "ENGINE", "type", MODEL_TYPE, "isPrivate", true, "dependentId",
				"blocks1", "role", "BLOCK_ENGINE")), rows(access.get("missing")));
	}

	@Test
	void anAppIsNotBehindTheEnginesItsBlocksCall() throws Exception {
		UnitTestSecurityAuthUtils.createProjectOfType("blocks1", "Blocks", "BLOCKS", admin);
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, "blocks1", MEMBER_ID, READ_ONLY);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, MEMBER_ID, VECTOR, READ_ONLY);
		uses("blocks1", "BLOCKS", VECTOR, VECTOR_TYPE, CatalogDependencyRole.BLOCK_ENGINE);
		gives(MODEL, "blocks1", PROJECT_GRANTEE);

		Map<String, Object> access = UserCatalogDependencyAccess.check(member, "blocks1", "BLOCKS");

		assertEquals(false, access.get("ready"));
		assertEquals(List.of(), access.get("delegated"));
		List<Map<String, Object>> missing = rows(access.get("missing"));
		assertEquals(1, missing.size());
		assertEquals(MODEL, missing.get(0).get("id"));
		assertEquals(VECTOR, missing.get(0).get("dependentId"));
	}

	@Test
	void aDependencyIsMissingWhenOnePathToItIsNotCoveredEvenWhenAnotherIs() throws Exception {
		UnitTestSecurityAuthUtils.createProjectOfType("agent2", "Helper", AGENT_TYPE, admin);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, MEMBER_ID, VECTOR, READ_ONLY);
		uses(AGENT, AGENT_TYPE, "agent2", AGENT_TYPE, CatalogDependencyRole.SUBAGENT);
		uses("agent2", AGENT_TYPE, VECTOR, VECTOR_TYPE, CatalogDependencyRole.KNOWLEDGE);
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, "agent2", MEMBER_ID, READ_ONLY);
		gives(MODEL, AGENT, PROJECT_GRANTEE);

		Map<String, Object> access = UserCatalogDependencyAccess.check(member, AGENT, AGENT_TYPE);

		assertEquals(false, access.get("ready"));
		assertEquals(List.of(Map.of("id", MODEL, "kind", "ENGINE", "type", MODEL_TYPE, "isPrivate", true, "dependentId",
				VECTOR, "role", "EMBEDDER")), rows(access.get("missing")));

		gives(MODEL, "agent2", PROJECT_GRANTEE);

		access = UserCatalogDependencyAccess.check(member, AGENT, AGENT_TYPE);
		assertEquals(true, access.get("ready"));
		Map<String, Object> model = rows(access.get("delegated")).stream()
				.filter(row -> MODEL.equals(row.get("id"))).findFirst().orElseThrow();
		assertEquals(List.of(AGENT, "agent2"), model.get("delegatedTo"));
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
	 * Gives an app, an agent or an engine a read only delegated permission on an
	 * engine.
	 *
	 * @param engineId    the engine that gives it
	 * @param granteeId   the app, agent or engine that gets it
	 * @param granteeType PROJECT for an app or agent, or the engine's type
	 */
	private void gives(String engineId, String granteeId, String granteeType) throws Exception {
		try (MockedStatic<ModelUsageCost> prices = mockStatic(ModelUsageCost.class)) {
			prices.when(() -> ModelUsageCost.hasKnownPrices(anyString())).thenReturn(false);
			prices.when(() -> ModelUsageCost.priceEntry(anyString())).thenReturn(null);
			SecurityEngineUtils.setEngineGranteePermission(admin, granteeId, granteeType, engineId, READ_ONLY, null);
		}
	}

	private static List<Map<String, Object>> rows(Object value) {
		assertTrue(value instanceof List<?>);
		List<Map<String, Object>> rows = new ArrayList<>();
		for (Object row : (List<?>) value) {
			Map<String, Object> map = ValueUtils.toStringKeyMap(row);
			assertNotNull(map);
			rows.add(map);
		}
		return rows;
	}
}
