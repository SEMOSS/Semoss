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
package prerna.reactor.security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.util.ValueUtils;

/**
 * The admin dependency map's graph as a reactor: open to admins and to no one
 * else, the whole platform with no catalog id, and with one what it reaches in
 * the direction and up to the depth sent.
 */
class AdminGetCatalogDependencyGraphReactorUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String OWNER_ID = "ownerid";
	private static final String LOGIN_TYPE = "NATIVE";

	@Test
	void anAdminReadsTheWholePlatformWithNoCatalogId() {
		theProjectUsesTheEngine();

		Map<String, Object> graph = graphOf(anAdminWhoHoldsNothing(), Map.of());

		assertEquals(Set.of(ENGINE, PROJECT), idsOf(graph.get("nodes")));
		Map<String, Object> engine = ValueUtils.toStringKeyMap(((List<?>) graph.get("nodes")).get(0));
		assertEquals(ENGINE, engine.get("id"));
		assertEquals(OWNER_ID, engine.get("createdBy"));
		assertEquals(LOGIN_TYPE, engine.get("createdByType"));
		List<?> edges = (List<?>) graph.get("edges");
		assertEquals(1, edges.size());
		Map<String, Object> edge = ValueUtils.toStringKeyMap(edges.get(0));
		assertEquals(PROJECT, edge.get("source"));
		assertEquals(ENGINE, edge.get("target"));
		assertEquals(OWNER_ID, edge.get("addedBy"));
		assertEquals(LOGIN_TYPE, edge.get("addedByType"));
	}

	@Test
	void withACatalogIdTheDirectionAndTheDepthAreRead() {
		theProjectUsesTheEngine();
		User admin = anAdminWhoHoldsNothing();

		assertEquals(Set.of(ENGINE, PROJECT), idsOf(graphOf(admin, Map.of("catalogId", ENGINE)).get("nodes")));
		assertEquals(Set.of(ENGINE),
				idsOf(graphOf(admin, Map.of("catalogId", ENGINE, "direction", "DEPENDENCIES")).get("nodes")));
		assertEquals(Set.of(PROJECT), idsOf(graphOf(admin, Map.of("catalogId", PROJECT, "depth", "0")).get("nodes")));
		assertEquals(Set.of(ENGINE, PROJECT),
				idsOf(graphOf(admin, Map.of("catalogId", PROJECT, "depth", "1")).get("nodes")));

		IllegalArgumentException notWhole = assertThrows(IllegalArgumentException.class,
				() -> graphOf(admin, Map.of("catalogId", PROJECT, "depth", "two")));
		assertTrue(notWhole.getMessage().contains("whole number"));
		assertThrows(IllegalArgumentException.class, () -> graphOf(admin, Map.of("catalogId", PROJECT, "depth", "-1")));
		assertThrows(IllegalArgumentException.class,
				() -> graphOf(admin, Map.of("catalogId", PROJECT, "direction", "SIDEWAYS")));
		IllegalArgumentException noSuchId = assertThrows(IllegalArgumentException.class,
				() -> graphOf(admin, Map.of("catalogId", "no-such-id")));
		assertTrue(noSuchId.getMessage().contains("no-such-id"));
	}

	@Test
	void aUserWhoIsNotAnAdminIsRefused() {
		for (User user : List.of(anOwnerWhoIsNotAnAdmin(), anEditorWhoIsNotAnAdmin(), this.requester)) {
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> graphOf(user, Map.of("catalogId", ENGINE)));
			assertTrue(refused.getMessage().contains("User is not an admin"));
		}
	}

	private void theProjectUsesTheEngine() {
		SecurityCatalogDependencyUtils.setManualDependencies(this.owner, PROJECT, CatalogTypes.readTypeOf(PROJECT),
				List.of(new Dependency(ENGINE, CatalogTypes.readTypeOf(ENGINE))));
	}

	/**
	 * Reads the graph as a user.
	 *
	 * @param user      the signed in user
	 * @param arguments the reactor's keys
	 * @return the graph
	 */
	private Map<String, Object> graphOf(User user, Map<String, Object> arguments) {
		return ValueUtils.toStringKeyMap(run(new AdminGetCatalogDependencyGraphReactor(), user, arguments).getValue());
	}

	/**
	 * The ids of the rows of a reply.
	 *
	 * @param rows the nodes or the edges
	 * @return their ids
	 */
	private static Set<String> idsOf(Object rows) {
		Set<String> ids = new LinkedHashSet<>();
		for (Object row : (List<?>) rows) {
			ids.add(String.valueOf(ValueUtils.toStringKeyMap(row).get("id")));
		}
		return ids;
	}
}
