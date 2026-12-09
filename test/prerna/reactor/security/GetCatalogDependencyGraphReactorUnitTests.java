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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.util.ValueUtils;

/**
 * The graph around an item for the signed in user, as a reactor: what it uses
 * and what uses it. It is open to anyone who can view the item, and to everyone
 * when it is discoverable.
 */
class GetCatalogDependencyGraphReactorUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String CANNOT_VIEW = "does not have access to view";

	@Test
	void theGraphIsReadAroundTheItemAskedFor() {
		theProjectUsesTheEngine();

		Map<String, Object> graph = graphOf(anEditorWhoIsNotAnAdmin(), Map.of("catalogId", ENGINE));

		assertEquals(ENGINE, graph.get("root"));
		List<?> nodes = (List<?>) graph.get("nodes");
		assertEquals(2, nodes.size());
		Map<String, Object> project = ValueUtils.toStringKeyMap(nodes.get(1));
		assertEquals(PROJECT, project.get("id"));
		assertEquals("DEPENDENTS", project.get("side"));
		assertEquals(2, project.get("permission"));
		assertEquals(1, ((List<?>) graph.get("edges")).size());
	}

	@Test
	void theDirectionAndTheDepthAreRead() {
		theProjectUsesTheEngine();
		User owner = anOwnerWhoIsNotAnAdmin();

		assertEquals(1,
				((List<?>) graphOf(owner, Map.of("catalogId", ENGINE, "direction", "DEPENDENCIES")).get("nodes"))
						.size());
		assertEquals(1, ((List<?>) graphOf(owner, Map.of("catalogId", PROJECT, "depth", "0")).get("nodes")).size());
		assertEquals(2, ((List<?>) graphOf(owner, Map.of("catalogId", PROJECT, "depth", "1")).get("nodes")).size());

		IllegalArgumentException notWhole = assertThrows(IllegalArgumentException.class,
				() -> graphOf(owner, Map.of("catalogId", PROJECT, "depth", "two")));
		assertTrue(notWhole.getMessage().contains("whole number"));
		assertThrows(IllegalArgumentException.class, () -> graphOf(owner, Map.of("catalogId", PROJECT, "depth", "-1")));
	}

	@Test
	void aUserWhoCannotViewTheItemIsRefusedTheGraph() {
		IllegalArgumentException graph = assertThrows(IllegalArgumentException.class,
				() -> graphOf(this.requester, Map.of("catalogId", ENGINE)));
		assertTrue(graph.getMessage().contains(CANNOT_VIEW));
	}

	@Test
	void aDiscoverableItemIsReadByAUserWhoCannotViewIt() throws Exception {
		theProjectUsesTheEngine();
		SecurityEngineUtils.setEngineDiscoverable(this.owner, ENGINE, true);

		Map<String, Object> graph = graphOf(this.requester, Map.of("catalogId", ENGINE));

		assertEquals(ENGINE, graph.get("root"));
		List<?> nodes = (List<?>) graph.get("nodes");
		Map<String, Object> root = ValueUtils.toStringKeyMap(nodes.get(0));
		assertEquals("ROOT", root.get("side"));
		assertEquals(false, root.get("isPrivate"));
		assertEquals(ENGINE, root.get("name"));
		assertNull(root.get("permission"));
		// The project uses the engine, and the requester cannot view it
		assertEquals(1, graph.get("hiddenCount"));
	}

	@Test
	void anIdThatDoesNotExistIsAnsweredAsOneTheUserCannotView() {
		IllegalArgumentException cannotView = assertThrows(IllegalArgumentException.class,
				() -> graphOf(this.requester, Map.of("catalogId", ENGINE)));
		IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
				() -> graphOf(this.requester, Map.of("catalogId", "no-such-id")));

		assertEquals(cannotView.getMessage().replace(ENGINE, "no-such-id"), missing.getMessage());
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
		return ValueUtils.toStringKeyMap(run(new GetCatalogDependencyGraphReactor(), user, arguments).getValue());
	}
}
