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

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.util.ValueUtils;

/**
 * The two reads of an item's dependencies for the signed in user, as reactors:
 * the graph around it, and whether the user has everything it needs. Each is
 * open to anyone who can view the item, and to no one else.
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
		assertEquals("USED_BY", project.get("side"));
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
	void aUserWhoCannotViewTheItemIsRefusedBothReads() {
		IllegalArgumentException graph = assertThrows(IllegalArgumentException.class,
				() -> graphOf(this.requester, Map.of("catalogId", ENGINE)));
		assertTrue(graph.getMessage().contains(CANNOT_VIEW));

		IllegalArgumentException access = assertThrows(IllegalArgumentException.class,
				() -> run(new GetCatalogDependencyAccessReactor(), this.requester, Map.of("catalogId", PROJECT)));
		assertTrue(access.getMessage().contains(CANNOT_VIEW));
	}

	@Test
	void anIdThatDoesNotExistIsAnsweredAsOneTheUserCannotView() {
		IllegalArgumentException cannotView = assertThrows(IllegalArgumentException.class,
				() -> graphOf(this.requester, Map.of("catalogId", ENGINE)));
		IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
				() -> graphOf(this.requester, Map.of("catalogId", "no-such-id")));

		assertEquals(cannotView.getMessage().replace(ENGINE, "no-such-id"), missing.getMessage());
	}

	@Test
	void theAccessCheckListsWhatTheUserCannotUse() throws Exception {
		theProjectUsesTheEngine();
		SecurityProjectUtils.setProjectGlobal(this.owner, PROJECT, true);

		Map<String, Object> asOwner = ValueUtils.toStringKeyMap(
				run(new GetCatalogDependencyAccessReactor(), anOwnerWhoIsNotAnAdmin(), Map.of("catalogId", PROJECT))
						.getValue());
		assertEquals(true, asOwner.get("ready"));

		Map<String, Object> asRequester = ValueUtils.toStringKeyMap(
				run(new GetCatalogDependencyAccessReactor(), this.requester, Map.of("catalogId", PROJECT)).getValue());
		assertEquals(false, asRequester.get("ready"));
		List<?> missing = (List<?>) asRequester.get("missing");
		assertEquals(1, missing.size());
		assertEquals(ENGINE, ValueUtils.toStringKeyMap(missing.get(0)).get("id"));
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
