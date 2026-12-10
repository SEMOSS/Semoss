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
import prerna.auth.utils.SecurityProjectUtils;
import prerna.util.ValueUtils;

/**
 * Reading what an engine or a project depends on, as a reactor: open to anyone
 * who can view it, and to everyone when it is discoverable.
 */
class GetCatalogDependenciesReactorUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String CANNOT_VIEW = "does not have access to view";

	@Test
	void theDependenciesAreReadWithTheUsersOwnAccessToEach() {
		SecurityCatalogDependencyUtils.setManualDependencies(this.owner, PROJECT, CatalogTypes.readTypeOf(PROJECT),
				List.of(new Dependency(ENGINE, CatalogTypes.readTypeOf(ENGINE))));

		Map<String, Object> read = dependenciesOf(anEditorWhoIsNotAnAdmin(), PROJECT);

		assertEquals(List.of(ENGINE), read.get("dependencyIds"));
		List<?> dependencies = (List<?>) read.get("dependencies");
		assertEquals(1, dependencies.size());
		Map<String, Object> engine = ValueUtils.toStringKeyMap(dependencies.get(0));
		assertEquals(ENGINE, engine.get("catalog_id"));
		assertEquals(false, engine.get("is_private"));
		assertEquals("EDIT", engine.get("permission_name"));
		List<?> links = (List<?>) read.get("links");
		assertEquals(1, links.size());
		Map<String, Object> link = ValueUtils.toStringKeyMap(links.get(0));
		assertEquals(PROJECT, link.get("parent_id"));
		assertEquals(ENGINE, link.get("catalog_id"));
		assertEquals("MANUAL", link.get("role"));
	}

	@Test
	void anItemWithNoDependenciesAnswersWithNone() {
		Map<String, Object> read = dependenciesOf(anOwnerWhoIsNotAnAdmin(), ENGINE);

		assertEquals(List.of(), read.get("dependencies"));
		assertEquals(List.of(), read.get("dependencyIds"));
		assertEquals(List.of(), read.get("links"));
	}

	@Test
	void aUserWhoCannotViewTheItemIsRefused() {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> dependenciesOf(this.requester, PROJECT));
		assertTrue(refused.getMessage().contains(CANNOT_VIEW));
	}

	@Test
	void aDiscoverableItemIsReadByAUserWhoCannotViewIt() throws Exception {
		SecurityCatalogDependencyUtils.setManualDependencies(this.owner, PROJECT, CatalogTypes.readTypeOf(PROJECT),
				List.of(new Dependency(ENGINE, CatalogTypes.readTypeOf(ENGINE))));
		SecurityProjectUtils.setProjectDiscoverable(this.owner, PROJECT, true);

		Map<String, Object> read = dependenciesOf(this.requester, PROJECT);

		assertEquals(List.of(ENGINE), read.get("dependencyIds"));
		List<?> dependencies = (List<?>) read.get("dependencies");
		assertEquals(1, dependencies.size());
		Map<String, Object> engine = ValueUtils.toStringKeyMap(dependencies.get(0));
		// The engine is neither the requester's nor discoverable, so only its id and
		// type are sent
		assertEquals(ENGINE, engine.get("catalog_id"));
		assertEquals(true, engine.get("is_private"));
		assertEquals(false, engine.get("can_view_dependencies"));
		assertEquals(1, ((List<?>) read.get("links")).size());
	}

	@Test
	void aDiscoverableDependencyOfADiscoverableItemSaysWhatItIs() throws Exception {
		SecurityCatalogDependencyUtils.setManualDependencies(this.owner, PROJECT, CatalogTypes.readTypeOf(PROJECT),
				List.of(new Dependency(ENGINE, CatalogTypes.readTypeOf(ENGINE))));
		SecurityProjectUtils.setProjectDiscoverable(this.owner, PROJECT, true);
		SecurityEngineUtils.setEngineDiscoverable(this.owner, ENGINE, true);

		Map<String, Object> engine = ValueUtils
				.toStringKeyMap(((List<?>) dependenciesOf(this.requester, PROJECT).get("dependencies")).get(0));

		assertEquals(false, engine.get("is_private"));
		assertEquals(true, engine.get("catalog_discoverable"));
		assertEquals(ENGINE, engine.get("catalog_name"));
		assertNull(engine.get("permission_name"));
	}

	@Test
	void anIdThatDoesNotExistIsAnsweredAsOneTheUserCannotView() {
		IllegalArgumentException cannotView = assertThrows(IllegalArgumentException.class,
				() -> dependenciesOf(this.requester, PROJECT));
		IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
				() -> dependenciesOf(this.requester, "no-such-id"));

		assertEquals(cannotView.getMessage().replace(PROJECT, "no-such-id"), missing.getMessage());
	}

	/**
	 * Reads what a catalog item depends on, as a user.
	 *
	 * @param user      the signed in user
	 * @param catalogId the engine or project
	 * @return dependencies, dependencyIds and links
	 */
	private Map<String, Object> dependenciesOf(User user, String catalogId) {
		return ValueUtils.toStringKeyMap(
				run(new GetCatalogDependenciesReactor(), user, Map.of("catalogId", catalogId)).getValue());
	}
}
