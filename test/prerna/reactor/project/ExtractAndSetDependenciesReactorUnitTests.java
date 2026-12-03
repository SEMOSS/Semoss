package prerna.reactor.project;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.CatalogDependencyRole;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IEngine;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.EngineUtility;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * ExtractAndSetDependencies records the engines and projects whose ids are in
 * an app's files as its CODE_REFERENCE dependencies, and answers with what it
 * found. The scan and the security writes are static mocks.
 */
class ExtractAndSetDependenciesReactorUnitTests {

	private static final String APP = "app1";

	@TempDir
	Path assets;

	private final User user = mock(User.class);
	private MockedStatic<SecurityProjectUtils> security;
	private MockedStatic<SecurityCatalogDependencyUtils> dependencies;
	private MockedStatic<Utility> utility;
	private MockedStatic<EngineUtility> folders;
	private MockedStatic<ProjectHelper> files;

	@BeforeEach
	void setup() {
		IProject project = mock(IProject.class);
		when(project.getProjectId()).thenReturn(APP);
		when(project.getProjectName()).thenReturn("Code");

		security = mockStatic(SecurityProjectUtils.class);
		dependencies = mockStatic(SecurityCatalogDependencyUtils.class);
		dependencies.when(() -> SecurityCatalogDependencyUtils.resolveCatalogType(APP)).thenReturn("CODE");
		utility = mockStatic(Utility.class);
		utility.when(() -> Utility.getProject(APP)).thenReturn(project);
		folders = mockStatic(EngineUtility.class);
		folders.when(() -> EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.PROJECT, APP, "Code"))
				.thenReturn(assets.toString());
		files = mockStatic(ProjectHelper.class);
	}

	@AfterEach
	void cleanup() {
		files.close();
		folders.close();
		utility.close();
		dependencies.close();
		security.close();
	}

	@Test
	void recordsTheIdsFoundAndAnswersWithTheScan() {
		security.when(() -> SecurityProjectUtils.userCanEditProject(user, APP)).thenReturn(true);
		Map<String, Object> found = Map.of("success",
				Map.of("model1", Map.of("engineType", "MODEL", "engineName", "Model"), "app2",
						Map.of("engineType", "CODE", "engineName", "Other app")),
				"failed", Map.of("11111111-2222-3333-4444-555555555555", Map.of("files", List.of())));
		files.when(() -> ProjectHelper.extractEngineIdsFromProjectFolder(new File(assets.toString())))
				.thenReturn(found);

		NounMetadata answer = extract().execute();

		ArgumentCaptor<Collection<Dependency>> written = ArgumentCaptor.captor();
		dependencies.verify(() -> SecurityCatalogDependencyUtils.syncAutomaticDependencies(eq(user), eq(APP),
				eq("CODE"), eq(List.of(CatalogDependencyRole.CODE_REFERENCE)), written.capture()), times(1));
		assertEquals(Set.of("model1 MODEL", "app2 CODE"), written.getValue().stream()
				.map(dependency -> dependency.id() + " " + dependency.type()).collect(Collectors.toSet()));
		assertTrue(written.getValue().stream()
				.allMatch(dependency -> dependency.role() == CatalogDependencyRole.CODE_REFERENCE
						&& "Engine or project referenced in this app's files".equals(dependency.description())));
		assertEquals(found, ValueUtils.toStringKeyMap(answer.getValue()).get("engineIds"));
	}

	@Test
	void anAppWithNoIdInItsFilesHasItsCodeReferencesCleared() {
		security.when(() -> SecurityProjectUtils.userCanEditProject(user, APP)).thenReturn(true);
		files.when(() -> ProjectHelper.extractEngineIdsFromProjectFolder(any()))
				.thenReturn(Map.of("success", Map.of(), "failed", Map.of()));

		extract().execute();

		dependencies.verify(() -> SecurityCatalogDependencyUtils.syncAutomaticDependencies(user, APP, "CODE",
				List.of(CatalogDependencyRole.CODE_REFERENCE), List.of()), times(1));
	}

	@Test
	void refusesAUserWhoCannotEditTheApp() {
		assertThrows(IllegalArgumentException.class, () -> extract().execute());

		files.verifyNoInteractions();
		dependencies.verifyNoInteractions();
	}

	/**
	 * A call of the reactor for the app, with no file path.
	 *
	 * @return the reactor, ready to run
	 */
	private ExtractAndSetDependenciesReactor extract() {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		NounStore store = new NounStore("extract-dependencies-test");
		store.makeNoun(ReactorKeysEnum.PROJECT.getKey()).addLiteral(APP);
		ExtractAndSetDependenciesReactor reactor = new ExtractAndSetDependenciesReactor();
		reactor.setInsight(insight);
		reactor.setNounStore(store);
		return reactor;
	}
}
