package prerna.reactor.security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.SecurityCatalogDependencyUtils;

/**
 * Setting the manual dependencies of a catalog item, the engines and projects a
 * user sets for it to depend on, as a reactor: each is saved with the type the
 * security database has for it, and the first entry that is wrong is the one
 * refused.
 */
class SetCatalogDependenciesReactorUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String CANNOT_EDIT = "does not have access to edit";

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

		assertEquals("No engine or project has the id 'no-such-id'", refused.getMessage());
	}

	@Test
	void theFirstEntryThatIsWrongIsTheOneRefused() {
		Map<String, Object> missing = Map.of("id", "no-such-id", "type", "MODEL");
		Map<String, Object> notAType = Map.of("id", ENGINE, "type", "NOT_A_TYPE");

		IllegalArgumentException missingFirst = assertThrows(IllegalArgumentException.class,
				() -> set(anEditorWhoIsNotAnAdmin(), PROJECT, List.of(missing, notAType)));
		IllegalArgumentException notATypeFirst = assertThrows(IllegalArgumentException.class,
				() -> set(anEditorWhoIsNotAnAdmin(), PROJECT, List.of(notAType, missing)));

		assertEquals("No engine or project has the id 'no-such-id'", missingFirst.getMessage());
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
}
