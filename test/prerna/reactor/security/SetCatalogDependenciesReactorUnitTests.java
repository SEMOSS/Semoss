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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IEngine;

/**
 * Setting the manual dependencies of a catalog item, the engines and projects a
 * user sets for it to depend on, as a reactor: each is saved with the type the
 * security database has for it, each one the user can view or one the item
 * already has, and the first entry that is wrong is the one refused.
 */
class SetCatalogDependenciesReactorUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String CANNOT_EDIT = "does not have access to edit";
	/** An engine the owner owns and the editor holds nothing on */
	private static final String PRIVATE_ENGINE = "engine-private";
	/** A public engine the owner owns and the editor holds nothing on */
	private static final String PUBLIC_ENGINE = "engine-public";

	@Test
	void theDependenciesGivenAreSavedWithTheirNames() {
		set(anEditorWhoIsNotAnAdmin(), PROJECT, List.of(Map.of("id", ENGINE, "type", "database", "name", "salesDb")));

		List<Map<String, Object>> dependencies = SecurityCatalogDependencyUtils.getDependencies(PROJECT);
		assertEquals(1, dependencies.size());
		assertEquals(ENGINE, dependencies.get(0).get("catalog_id"));
		assertEquals("DATABASE", dependencies.get(0).get("catalog_type"));
		assertEquals(Map.of("salesDb", ENGINE), SecurityCatalogDependencyUtils.getNamedDependencies(PROJECT));
	}

	@Test
	void anEngineCanDependOnAProject() {
		set(anOwnerWhoIsNotAnAdmin(), ENGINE, List.of(Map.of("id", PROJECT, "type", "INSIGHTS")));

		List<Map<String, Object>> dependencies = SecurityCatalogDependencyUtils.getDependencies(ENGINE);
		assertEquals(1, dependencies.size());
		assertEquals(PROJECT, dependencies.get(0).get("catalog_id"));
		assertEquals("INSIGHTS", dependencies.get(0).get("catalog_type"));
	}

	@Test
	void anEmptyListRemovesEveryManualDependency() {
		set(anEditorWhoIsNotAnAdmin(), PROJECT, List.of(Map.of("id", ENGINE, "type", "DATABASE")));

		set(anEditorWhoIsNotAnAdmin(), PROJECT, List.of());

		assertEquals(List.of(), SecurityCatalogDependencyUtils.getDependencies(PROJECT));
	}

	@Test
	void aDependencyGivenWithATypeItIsNotIsRefused() {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> set(anEditorWhoIsNotAnAdmin(), PROJECT, List.of(Map.of("id", ENGINE, "type", "MODEL"))));

		assertEquals("'" + ENGINE + "' is a DATABASE, not a MODEL", refused.getMessage());
		assertEquals(List.of(), SecurityCatalogDependencyUtils.getDependencies(PROJECT));
	}

	@Test
	void anIdNoEngineOrProjectHasIsRefused() {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> set(anEditorWhoIsNotAnAdmin(), PROJECT, List.of(Map.of("id", "no-such-id", "type", "MODEL"))));

		assertEquals(doesNotExistOrCannotView("no-such-id"), refused.getMessage());
	}

	@Test
	void anEngineTheUserCannotViewIsRefusedAsAnIdThatDoesNotExist() {
		createEngine(PRIVATE_ENGINE, false);

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, () -> set(
				anEditorWhoIsNotAnAdmin(), PROJECT, List.of(Map.of("id", PRIVATE_ENGINE, "type", "MODEL"))));

		assertEquals(doesNotExistOrCannotView(PRIVATE_ENGINE), refused.getMessage());
		assertEquals(List.of(), SecurityCatalogDependencyUtils.getDependencies(PROJECT));
	}

	@Test
	void aPublicEngineTheUserHoldsNothingOnCanBeSet() {
		createEngine(PUBLIC_ENGINE, true);

		set(anEditorWhoIsNotAnAdmin(), PROJECT, List.of(Map.of("id", PUBLIC_ENGINE, "type", "DATABASE")));

		List<Map<String, Object>> dependencies = SecurityCatalogDependencyUtils.getDependencies(PROJECT);
		assertEquals(1, dependencies.size());
		assertEquals(PUBLIC_ENGINE, dependencies.get(0).get("catalog_id"));
	}

	@Test
	void anEditorKeepsADependencyAnotherEditorSetThatTheyCannotView() {
		createEngine(PRIVATE_ENGINE, false);
		set(anOwnerWhoIsNotAnAdmin(), PROJECT, List.of(Map.of("id", PRIVATE_ENGINE, "type", "DATABASE")));

		set(anEditorWhoIsNotAnAdmin(), PROJECT, List.of(Map.of("id", PRIVATE_ENGINE, "type", "DATABASE"),
				Map.of("id", ENGINE, "type", "DATABASE", "name", "salesDb")));

		assertEquals(2, SecurityCatalogDependencyUtils.getDependencies(PROJECT).size());
		assertEquals(Map.of("salesDb", ENGINE), SecurityCatalogDependencyUtils.getNamedDependencies(PROJECT));
	}

	@Test
	void theFirstEntryThatIsWrongIsTheOneRefused() {
		Map<String, Object> missing = Map.of("id", "no-such-id", "type", "MODEL");
		Map<String, Object> notAType = Map.of("id", ENGINE, "type", "NOT_A_TYPE");

		IllegalArgumentException missingFirst = assertThrows(IllegalArgumentException.class,
				() -> set(anEditorWhoIsNotAnAdmin(), PROJECT, List.of(missing, notAType)));
		IllegalArgumentException notATypeFirst = assertThrows(IllegalArgumentException.class,
				() -> set(anEditorWhoIsNotAnAdmin(), PROJECT, List.of(notAType, missing)));

		assertEquals(doesNotExistOrCannotView("no-such-id"), missingFirst.getMessage());
		assertTrue(notATypeFirst.getMessage().startsWith("Unknown catalog type 'NOT_A_TYPE'"),
				notATypeFirst.getMessage());
	}

	@Test
	void aCatalogItemCannotDependOnItself() {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> set(anEditorWhoIsNotAnAdmin(), PROJECT, List.of(Map.of("id", PROJECT, "type", "INSIGHTS"))));

		assertEquals("An engine or project cannot depend on itself", refused.getMessage());
	}

	@Test
	void aUserWhoCannotEditTheItemIsRefused() {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> set(this.requester, PROJECT, List.of(Map.of("id", ENGINE, "type", "DATABASE"))));

		assertTrue(refused.getMessage().contains(CANNOT_EDIT), refused.getMessage());
	}

	/**
	 * Sets the manual dependencies of a catalog item, as a user.
	 *
	 * @param user         the signed in user
	 * @param catalogId    the engine or project
	 * @param dependencies each as id and type, with a name and a description when
	 *                     it has them
	 */
	private void set(User user, String catalogId, List<Map<String, Object>> dependencies) {
		run(new SetCatalogDependenciesReactor(), user, Map.of("catalogId", catalogId, "dependencies", dependencies));
	}

	/**
	 * Creates a database the owner owns and the editor holds nothing on, checked
	 * to be one the editor can view only when it is public.
	 *
	 * @param engineId the engine id
	 * @param global   whether it is public
	 */
	private void createEngine(String engineId, boolean global) {
		SecurityEngineUtils.addEngine(engineId, engineId, IEngine.CATALOG_TYPE.DATABASE, null, null, global,
				this.owner);
		SecurityEngineUtils.addEngineOwner(this.owner, engineId);
		if (global) {
			assertTrue(SecurityEngineUtils.userCanViewEngine(this.editor, engineId));
		} else {
			assertFalse(SecurityEngineUtils.userCanViewEngine(this.editor, engineId));
		}
	}

	/**
	 * The refusal of an id that does not exist or that the user cannot view, the
	 * same for both.
	 *
	 * @param dependencyId the id asked for
	 * @return the message
	 */
	private static String doesNotExistOrCannotView(String dependencyId) {
		return "Engine or project " + dependencyId + " does not exist or user does not have access to view it";
	}
}
