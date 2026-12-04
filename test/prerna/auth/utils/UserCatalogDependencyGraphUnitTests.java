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

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.model.usage.ModelUsageCost;
import prerna.util.SystemEngineRegistry;
import prerna.util.ValueUtils;

/**
 * The dependency graph around an item as a signed in user may see it, against a
 * disposable security database: an agent uses a vector database, which uses a
 * model. Each test gives the member the access it is about.
 */
public class UserCatalogDependencyGraphUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final String NATIVE = AuthProvider.NATIVE.getLabel();
	private static final String MEMBER_ID = "memberid";
	private static final String AGENT = "agent1";
	private static final String VECTOR = "vector1";
	private static final String MODEL = "model1";
	private static final String AGENT_TYPE = "WORKSPACE";
	private static final String VECTOR_TYPE = "VECTOR";
	private static final String MODEL_TYPE = "MODEL";
	private static final String READ_ONLY = "READ_ONLY";

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();
	private User admin;
	private User member;

	@BeforeEach
	void setup() {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		admin = UnitTestSecurityAuthUtils.createUser("admin", true);
		member = UnitTestSecurityAuthUtils.createUser("member", false);
		UnitTestSecurityAuthUtils.createEngine(MODEL, "Model", IEngine.CATALOG_TYPE.MODEL, admin);
		UnitTestSecurityAuthUtils.createEngine(VECTOR, "Vector", IEngine.CATALOG_TYPE.VECTOR, admin);
		UnitTestSecurityAuthUtils.createProjectOfType(AGENT, "Agent", AGENT_TYPE, admin);
		uses(AGENT, AGENT_TYPE, VECTOR, VECTOR_TYPE, CatalogDependencyRole.KNOWLEDGE, null);
		uses(VECTOR, VECTOR_TYPE, MODEL, MODEL_TYPE, CatalogDependencyRole.EMBEDDER, "Embeds");
		SecurityModelUsageLimitUtils.markChanged();
	}

	@AfterEach
	void cleanup() throws Exception {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	@Test
	void eachNodeHasItsSideItsDepthAndTheUsersOwnAccess() throws Exception {
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, AGENT, MEMBER_ID, READ_ONLY);
		AdminSecurityGroupUtils teams = AdminSecurityGroupUtils.getInstance(admin);
		teams.addGroup(admin, "team", "CUSTOM", "the member's team");
		teams.addUserToGroup(admin, "team", MEMBER_ID, NATIVE, null);
		teams.addGroupEnginePermission(admin, "team", "CUSTOM", VECTOR, 1, null);
		SecurityEngineUtils.setEngineGlobal(admin, MODEL, true);
		SecurityEngineUtils.updateEngineMetadata(admin, MODEL, Map.of("description", "A model"));

		Map<String, Object> graph = UserCatalogDependencyGraph.read(member, VECTOR, VECTOR_TYPE,
				CatalogDependencyDirection.BOTH, null);

		assertEquals(VECTOR, graph.get("root"));
		assertEquals(0, graph.get("hiddenCount"));
		Map<String, Map<String, Object>> nodes = byId(graph.get("nodes"));
		assertEquals(List.of(VECTOR, MODEL, AGENT), new ArrayList<>(nodes.keySet()));

		Map<String, Object> vector = nodes.get(VECTOR);
		assertEquals("ROOT", vector.get("side"));
		assertEquals(0, vector.get("depth"));
		assertEquals("ENGINE", vector.get("kind"));
		assertEquals(VECTOR_TYPE, vector.get("type"));
		assertEquals("Vector", vector.get("name"));
		assertEquals(false, vector.get("isPrivate"));
		assertEquals(AccessPermissionEnum.OWNER.getId(), vector.get("permission"));
		assertEquals("TEAM", vector.get("accessSource"));

		Map<String, Object> model = nodes.get(MODEL);
		assertEquals("DEPENDENCIES", model.get("side"));
		assertEquals(1, model.get("depth"));
		assertEquals("A model", model.get("description"));
		assertEquals(true, model.get("global"));
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(), model.get("permission"));
		assertEquals("PUBLIC", model.get("accessSource"));
		assertTrue(model.get("dateCreated") instanceof String);

		Map<String, Object> agent = nodes.get(AGENT);
		assertEquals("DEPENDENTS", agent.get("side"));
		assertEquals(1, agent.get("depth"));
		assertEquals("PROJECT", agent.get("kind"));
		assertEquals(AGENT_TYPE, agent.get("type"));
		assertNull(agent.get("subtype"));
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(), agent.get("permission"));
		assertEquals("DIRECT", agent.get("accessSource"));

		Map<String, Map<String, Object>> edges = byId(graph.get("edges"));
		assertEquals(Set.of("vector1|model1|EMBEDDER", "agent1|vector1|KNOWLEDGE"), edges.keySet());
		Map<String, Object> embedder = edges.get("vector1|model1|EMBEDDER");
		assertEquals(VECTOR, embedder.get("source"));
		assertEquals(MODEL, embedder.get("target"));
		assertEquals("EMBEDDER", embedder.get("role"));
		assertEquals(true, embedder.get("isAutomatic"));
		assertEquals("Embeds", embedder.get("description"));
		assertEquals(false, embedder.get("isDelegated"));
		assertNull(embedder.get("delegatedPermission"));
		assertEquals("OWN", embedder.get("access"));
		assertEquals("OWN", edges.get("agent1|vector1|KNOWLEDGE").get("access"));
	}

	@Test
	void anItemPrivateToTheUserHasOnlyItsIdAndTypeAndNothingBelowItIsRead() throws Exception {
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, AGENT, MEMBER_ID, READ_ONLY);

		Map<String, Object> graph = UserCatalogDependencyGraph.read(member, AGENT, AGENT_TYPE,
				CatalogDependencyDirection.BOTH, null);

		Map<String, Map<String, Object>> nodes = byId(graph.get("nodes"));
		assertEquals(List.of(AGENT, VECTOR), new ArrayList<>(nodes.keySet()));
		Map<String, Object> vector = nodes.get(VECTOR);
		assertEquals(Set.of("id", "kind", "type", "side", "depth", "isPrivate"), vector.keySet());
		assertEquals(true, vector.get("isPrivate"));
		assertEquals("ENGINE", vector.get("kind"));
		assertEquals(VECTOR_TYPE, vector.get("type"));
		assertEquals("DEPENDENCIES", vector.get("side"));
		assertEquals(1, vector.get("depth"));
		Map<String, Map<String, Object>> edges = byId(graph.get("edges"));
		assertEquals(Set.of("agent1|vector1|KNOWLEDGE"), edges.keySet());
		assertEquals("GAP", edges.get("agent1|vector1|KNOWLEDGE").get("access"));
		assertFalse(graph.toString().contains(MODEL));
	}

	@Test
	void aDiscoverableItemTheUserCannotUseSaysWhatItIsAndAnyRequestThatWaits() throws Exception {
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, AGENT, MEMBER_ID, READ_ONLY);
		SecurityEngineUtils.setEngineDiscoverable(admin, VECTOR, true);

		Map<String, Map<String, Object>> nodes = byId(UserCatalogDependencyGraph
				.read(member, AGENT, AGENT_TYPE, CatalogDependencyDirection.BOTH, null).get("nodes"));
		assertEquals(List.of(AGENT, VECTOR), new ArrayList<>(nodes.keySet()));
		Map<String, Object> vector = nodes.get(VECTOR);
		assertEquals(false, vector.get("isPrivate"));
		assertEquals("Vector", vector.get("name"));
		assertEquals(true, vector.get("discoverable"));
		assertNull(vector.get("permission"));
		assertNull(vector.get("accessSource"));
		assertNull(vector.get("requestedPermission"));

		SecurityEngineUtils.setUserAccessRequest(MEMBER_ID, NATIVE, VECTOR, "to read it",
				AccessPermissionEnum.READ_ONLY.getId(), member);

		nodes = byId(UserCatalogDependencyGraph.read(member, AGENT, AGENT_TYPE, CatalogDependencyDirection.BOTH, null)
				.get("nodes"));
		assertEquals(AccessPermissionEnum.READ_ONLY.getId(), nodes.get(VECTOR).get("requestedPermission"));
	}

	@Test
	void theDependentsTheUserCannotViewAreCountedAndStandBehindOneNode() throws Exception {
		UnitTestSecurityAuthUtils.createProjectOfType("agent2", "Other Agent", AGENT_TYPE, admin);
		uses("agent2", AGENT_TYPE, MODEL, MODEL_TYPE, CatalogDependencyRole.AGENT_MODEL, null);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, MEMBER_ID, MODEL, READ_ONLY);
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, AGENT, MEMBER_ID, READ_ONLY);

		Map<String, Object> graph = UserCatalogDependencyGraph.read(member, MODEL, MODEL_TYPE,
				CatalogDependencyDirection.DEPENDENTS, null);

		assertEquals(2, graph.get("hiddenCount"));
		Map<String, Map<String, Object>> nodes = byId(graph.get("nodes"));
		assertEquals(List.of(MODEL, AGENT, UserCatalogDependencyGraph.HIDDEN_DEPENDENTS_ID),
				new ArrayList<>(nodes.keySet()));
		assertEquals("DEPENDENTS", nodes.get(AGENT).get("side"));
		assertEquals(2, nodes.get(AGENT).get("depth"));
		Map<String, Object> hidden = nodes.get(UserCatalogDependencyGraph.HIDDEN_DEPENDENTS_ID);
		assertEquals(Set.of("id", "side", "depth", "hiddenCount"), hidden.keySet());
		assertEquals("DEPENDENTS", hidden.get("side"));
		assertEquals(1, hidden.get("depth"));
		assertEquals(2, hidden.get("hiddenCount"));

		Map<String, Map<String, Object>> edges = byId(graph.get("edges"));
		assertEquals(Set.of("agent1|hidden-dependents|KNOWLEDGE", "hidden-dependents|model1|HIDDEN"), edges.keySet());
		Map<String, Object> throughHidden = edges.get("agent1|hidden-dependents|KNOWLEDGE");
		assertEquals(AGENT, throughHidden.get("source"));
		assertEquals(UserCatalogDependencyGraph.HIDDEN_DEPENDENTS_ID, throughHidden.get("target"));
		assertEquals(false, throughHidden.get("isDelegated"));
		assertNull(throughHidden.get("access"));
		Map<String, Object> fromHidden = edges.get("hidden-dependents|model1|HIDDEN");
		assertNull(fromHidden.get("access"));
		assertEquals(UserCatalogDependencyGraph.HIDDEN_DEPENDENTS_ID, fromHidden.get("source"));
		assertEquals(MODEL, fromHidden.get("target"));
		assertEquals(UserCatalogDependencyGraph.HIDDEN_ROLE, fromHidden.get("role"));
		assertFalse(graph.toString().contains(VECTOR));
		assertFalse(graph.toString().contains("agent2"));
	}

	@Test
	void anEdgeSaysItsTargetGivesItsSourceAPermissionAndItsLevelOnlyToTheSourcesEditors() throws Exception {
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, AGENT, MEMBER_ID, READ_ONLY);
		try (MockedStatic<ModelUsageCost> prices = mockStatic(ModelUsageCost.class)) {
			prices.when(() -> ModelUsageCost.hasKnownPrices(anyString())).thenReturn(false);
			prices.when(() -> ModelUsageCost.priceEntry(anyString())).thenReturn(null);
			SecurityEngineUtils.setEngineGranteePermission(admin, AGENT, "PROJECT", VECTOR, "EDIT", null);
		}

		Map<String, Object> asReader = byId(UserCatalogDependencyGraph
				.read(member, AGENT, AGENT_TYPE, CatalogDependencyDirection.DEPENDENCIES, null).get("edges"))
				.get("agent1|vector1|KNOWLEDGE");
		assertEquals(true, asReader.get("isDelegated"));
		assertNull(asReader.get("delegatedPermission"));
		assertEquals("DELEGATED", asReader.get("access"));

		Map<String, Map<String, Object>> asOwner = byId(UserCatalogDependencyGraph
				.read(admin, AGENT, AGENT_TYPE, CatalogDependencyDirection.DEPENDENCIES, null).get("edges"));
		assertEquals(true, asOwner.get("agent1|vector1|KNOWLEDGE").get("isDelegated"));
		assertEquals(AccessPermissionEnum.EDIT.getId(),
				asOwner.get("agent1|vector1|KNOWLEDGE").get("delegatedPermission"));
		assertEquals(false, asOwner.get("vector1|model1|EMBEDDER").get("isDelegated"));
	}

	@Test
	void aLinkThePermissionOfTheAgentBehindItCoversIsAGapWhereItsItemIsUsedOnItsOwn() throws Exception {
		UnitTestSecurityAuthUtils.addPermissionsToUserForProject(admin, AGENT, MEMBER_ID, READ_ONLY);
		UnitTestSecurityAuthUtils.addPermissionsToUserForEngine(admin, MEMBER_ID, VECTOR, READ_ONLY);
		try (MockedStatic<ModelUsageCost> prices = mockStatic(ModelUsageCost.class)) {
			prices.when(() -> ModelUsageCost.hasKnownPrices(anyString())).thenReturn(false);
			prices.when(() -> ModelUsageCost.priceEntry(anyString())).thenReturn(null);
			SecurityEngineUtils.setEngineGranteePermission(admin, AGENT, "PROJECT", MODEL, READ_ONLY, null);
		}

		Map<String, Map<String, Object>> fromTheAgent = byId(UserCatalogDependencyGraph
				.read(member, AGENT, AGENT_TYPE, CatalogDependencyDirection.DEPENDENCIES, null).get("edges"));
		assertEquals("OWN", fromTheAgent.get("agent1|vector1|KNOWLEDGE").get("access"));
		assertEquals("DELEGATED", fromTheAgent.get("vector1|model1|EMBEDDER").get("access"));
		assertEquals(false, fromTheAgent.get("vector1|model1|EMBEDDER").get("isDelegated"));

		Map<String, Map<String, Object>> fromTheVector = byId(UserCatalogDependencyGraph
				.read(member, VECTOR, VECTOR_TYPE, CatalogDependencyDirection.BOTH, null).get("edges"));
		assertEquals("GAP", fromTheVector.get("vector1|model1|EMBEDDER").get("access"));
		assertEquals("OWN", fromTheVector.get("agent1|vector1|KNOWLEDGE").get("access"));
	}

	@Test
	void theDirectionAndTheDepthLimitTheWalk() {
		assertEquals(List.of(AGENT, VECTOR),
				idsOf(admin, AGENT, AGENT_TYPE, CatalogDependencyDirection.DEPENDENCIES, 1));
		assertEquals(List.of(AGENT, VECTOR, MODEL),
				idsOf(admin, AGENT, AGENT_TYPE, CatalogDependencyDirection.DEPENDENCIES, null));
		assertEquals(List.of(VECTOR, MODEL),
				idsOf(admin, VECTOR, VECTOR_TYPE, CatalogDependencyDirection.DEPENDENCIES, null));
		assertEquals(List.of(VECTOR, AGENT),
				idsOf(admin, VECTOR, VECTOR_TYPE, CatalogDependencyDirection.DEPENDENTS, null));
		assertEquals(List.of(MODEL, VECTOR), idsOf(admin, MODEL, MODEL_TYPE, CatalogDependencyDirection.DEPENDENTS, 1));
		assertEquals(List.of(MODEL, VECTOR, AGENT),
				idsOf(admin, MODEL, MODEL_TYPE, CatalogDependencyDirection.BOTH, null));
		assertEquals(List.of(MODEL), idsOf(admin, MODEL, MODEL_TYPE, CatalogDependencyDirection.BOTH, 0));
	}

	@Test
	void aCycleEndsWithEachItemOnce() {
		UnitTestSecurityAuthUtils.createProjectOfType("agent2", "Other Agent", AGENT_TYPE, admin);
		uses(AGENT, AGENT_TYPE, "agent2", AGENT_TYPE, CatalogDependencyRole.SUBAGENT, null);
		uses("agent2", AGENT_TYPE, AGENT, AGENT_TYPE, CatalogDependencyRole.SUBAGENT, null);

		Map<String, Object> graph = UserCatalogDependencyGraph.read(admin, AGENT, AGENT_TYPE,
				CatalogDependencyDirection.BOTH, null);

		assertEquals(List.of(AGENT, "agent2", VECTOR, MODEL), new ArrayList<>(byId(graph.get("nodes")).keySet()));
		assertEquals(Set.of("agent1|agent2|SUBAGENT", "agent2|agent1|SUBAGENT", "agent1|vector1|KNOWLEDGE",
				"vector1|model1|EMBEDDER"), byId(graph.get("edges")).keySet());
		assertEquals(0, graph.get("hiddenCount"));
	}

	/**
	 * Records that one item uses another, as a save of its configuration does.
	 *
	 * @param source      the item that has the dependency
	 * @param sourceType  its type
	 * @param target      the item it depends on
	 * @param targetType  that one's type
	 * @param role        why
	 * @param description what the link is for, or null
	 */
	private void uses(String source, String sourceType, String target, String targetType, CatalogDependencyRole role,
			String description) {
		SecurityCatalogDependencyUtils.addAutomaticDependencies(admin, source, sourceType,
				List.of(new Dependency(target, targetType, true, role, null, description)));
	}

	/**
	 * Reads a graph and returns its nodes' ids, in the order sent.
	 *
	 * @param user        the signed in user
	 * @param catalogId   the root
	 * @param catalogType its type
	 * @param direction   which way to walk
	 * @param depth       how far, or null
	 * @return the ids
	 */
	private static List<String> idsOf(User user, String catalogId, String catalogType,
			CatalogDependencyDirection direction, Integer depth) {
		return new ArrayList<>(
				byId(UserCatalogDependencyGraph.read(user, catalogId, catalogType, direction, depth).get("nodes"))
						.keySet());
	}

	private static Map<String, Map<String, Object>> byId(Object rows) {
		assertTrue(rows instanceof List<?>);
		Map<String, Map<String, Object>> byId = new LinkedHashMap<>();
		for (Object row : (List<?>) rows) {
			Map<String, Object> map = ValueUtils.toStringKeyMap(row);
			assertNotNull(map);
			byId.put(String.valueOf(map.get("id")), map);
		}
		return byId;
	}
}
