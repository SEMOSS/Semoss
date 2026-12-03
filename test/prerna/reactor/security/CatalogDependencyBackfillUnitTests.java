package prerna.reactor.security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.util.EngineUtility;
import prerna.util.InternalUtility;
import prerna.util.Utility;

/**
 * How the admin backfill reads one item and what it leaves on the server. An
 * open item is read as it is open. Any other item is read from its files and
 * never opened. On a cluster node, an item not open is pulled first, and one
 * whose files were not on the node is removed again after the read, even when
 * the read fails. An item whose files cannot be found is not read, so its
 * dependencies are not cleared.
 */
class CatalogDependencyBackfillUnitTests {

	private static final String ENGINE_ID = "engine-1";
	private static final String ENGINE_NAME = "Sales";
	private static final String PROJECT_ID = "project-1";
	private static final String PROJECT_NAME = "Planner";

	@TempDir
	Path directory;

	private final User user = mock(User.class);
	private Path engines;
	private Path projects;
	private MockedStatic<Utility> loaded;
	private MockedStatic<SecurityEngineUtils> engineSecurity;
	private MockedStatic<SecurityProjectUtils> projectSecurity;
	private MockedStatic<EngineUtility> folders;
	private MockedStatic<ClusterUtil> cluster;
	private MockedStatic<InternalUtility> removals;
	private MockedStatic<CatalogDependencyResync> resync;

	@BeforeEach
	void setup() throws IOException {
		this.engines = Files.createDirectories(this.directory.resolve("model"));
		this.projects = Files.createDirectories(this.directory.resolve("project"));
		this.loaded = mockStatic(Utility.class, CALLS_REAL_METHODS);
		this.loaded.when(() -> Utility.isEngineLoaded(anyString())).thenReturn(false);
		this.loaded.when(() -> Utility.projectLoaded(anyString())).thenReturn(false);
		this.engineSecurity = mockStatic(SecurityEngineUtils.class);
		this.engineSecurity.when(() -> SecurityEngineUtils.getEngineAliasForId(ENGINE_ID)).thenReturn(ENGINE_NAME);
		this.projectSecurity = mockStatic(SecurityProjectUtils.class);
		this.projectSecurity.when(() -> SecurityProjectUtils.getProjectAliasForId(PROJECT_ID)).thenReturn(PROJECT_NAME);
		this.folders = mockStatic(EngineUtility.class);
		this.folders.when(() -> EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.MODEL))
				.thenReturn(this.engines.toString());
		this.folders.when(() -> EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT))
				.thenReturn(this.projects.toString());
		this.cluster = mockStatic(ClusterUtil.class);
		this.removals = mockStatic(InternalUtility.class);
		this.resync = mockStatic(CatalogDependencyResync.class);
	}

	@AfterEach
	void cleanup() {
		this.resync.close();
		this.removals.close();
		this.cluster.close();
		this.folders.close();
		this.projectSecurity.close();
		this.engineSecurity.close();
		this.loaded.close();
	}

	@Test
	void anOpenEngineIsReadAsItIsOpen() throws Exception {
		this.loaded.when(() -> Utility.isEngineLoaded(ENGINE_ID)).thenReturn(true);

		new CatalogDependencyBackfill(true).resync(this.user, ENGINE_ID, "MODEL");

		this.resync.verify(() -> CatalogDependencyResync.resyncEngine(this.user, ENGINE_ID));
		this.cluster.verifyNoInteractions();
		this.removals.verifyNoInteractions();
	}

	@Test
	void anEngineOnThisServerIsReadFromItsFilesWithoutOpeningIt() throws Exception {
		engineFilesOnThisServer();

		new CatalogDependencyBackfill(false).resync(this.user, ENGINE_ID, "MODEL");

		ArgumentCaptor<Properties> smss = ArgumentCaptor.forClass(Properties.class);
		this.resync.verify(() -> CatalogDependencyResync.resyncEngineFromFiles(eq(this.user), eq(ENGINE_ID),
				eq(ENGINE_NAME), eq(IEngine.CATALOG_TYPE.MODEL), smss.capture()));
		assertEquals(ENGINE_ID, smss.getValue().getProperty("ENGINE"));
		this.resync.verify(() -> CatalogDependencyResync.resyncEngine(any(User.class), anyString()), never());
		assertTrue(Files.isRegularFile(engineSmss()));
		this.cluster.verifyNoInteractions();
		this.removals.verifyNoInteractions();
	}

	@Test
	void offAClusterAnEngineWithoutFilesIsNotRead() {
		assertThrows(IllegalStateException.class,
				() -> new CatalogDependencyBackfill(false).resync(this.user, ENGINE_ID, "MODEL"));

		this.resync.verifyNoInteractions();
	}

	@Test
	void onAClusterAnEngineNotOnTheNodeIsPulledReadAndRemoved() throws Exception {
		this.cluster.when(() -> ClusterUtil.pullEngine(ENGINE_ID, IEngine.CATALOG_TYPE.MODEL))
				.thenAnswer(invocation -> engineFilesOnThisServer());

		new CatalogDependencyBackfill(true).resync(this.user, ENGINE_ID, "MODEL");

		this.resync.verify(() -> CatalogDependencyResync.resyncEngineFromFiles(eq(this.user), eq(ENGINE_ID),
				eq(ENGINE_NAME), eq(IEngine.CATALOG_TYPE.MODEL), any(Properties.class)));
		verifyEngineRemoved();
	}

	@Test
	void aPulledEngineIsRemovedEvenWhenItsReadFails() {
		this.cluster.when(() -> ClusterUtil.pullEngine(ENGINE_ID, IEngine.CATALOG_TYPE.MODEL))
				.thenAnswer(invocation -> engineFilesOnThisServer());
		this.resync.when(() -> CatalogDependencyResync.resyncEngineFromFiles(any(), any(), any(), any(), any()))
				.thenThrow(new IllegalStateException("The router configuration of engine " + ENGINE_ID + " is empty"));

		assertThrows(IllegalStateException.class,
				() -> new CatalogDependencyBackfill(true).resync(this.user, ENGINE_ID, "MODEL"));

		verifyEngineRemoved();
	}

	/**
	 * An engine whose files were on the node is pulled again, since only an open
	 * engine's files are kept current, and stays on the node.
	 */
	@Test
	void onAClusterAnEngineAlreadyOnTheNodeIsPulledAgainAndKept() throws Exception {
		engineFilesOnThisServer();

		new CatalogDependencyBackfill(true).resync(this.user, ENGINE_ID, "MODEL");

		this.cluster.verify(() -> ClusterUtil.pullEngine(ENGINE_ID, IEngine.CATALOG_TYPE.MODEL));
		this.resync.verify(() -> CatalogDependencyResync.resyncEngineFromFiles(eq(this.user), eq(ENGINE_ID),
				eq(ENGINE_NAME), eq(IEngine.CATALOG_TYPE.MODEL), any(Properties.class)));
		assertTrue(Files.isRegularFile(engineSmss()));
		assertTrue(Files.isDirectory(engineFolder()));
		this.removals.verifyNoInteractions();
	}

	/**
	 * A pull that brings no smss leaves nothing to read, and reading nothing would
	 * clear the engine's dependencies, so it is not read.
	 */
	@Test
	void aPullThatBringsNoFilesReadsNothing() {
		assertThrows(IllegalStateException.class,
				() -> new CatalogDependencyBackfill(true).resync(this.user, ENGINE_ID, "MODEL"));

		this.resync.verifyNoInteractions();
		verifyEngineRemoved();
	}

	@Test
	void onAClusterAProjectNotOnTheNodeIsPulledReadAndRemoved() throws Exception {
		this.cluster.when(() -> ClusterUtil.pullProject(PROJECT_ID))
				.thenAnswer(invocation -> projectFilesOnThisServer());

		new CatalogDependencyBackfill(true).resync(this.user, PROJECT_ID, "CODE");

		this.resync.verify(() -> CatalogDependencyResync.resyncProjectFromFiles(this.user, PROJECT_ID, PROJECT_NAME,
				IProject.PROJECT_TYPE.CODE));
		this.resync.verify(() -> CatalogDependencyResync.resync(any(), any(), any()), never());
		this.removals.verify(() -> InternalUtility.removeProjectLocally(PROJECT_ID, projectFolder().toFile(),
				projectSmss().toFile()));
	}

	@Test
	void aProjectOnThisServerIsReadFromItsFilesWithoutOpeningIt() throws Exception {
		projectFilesOnThisServer();

		new CatalogDependencyBackfill(false).resync(this.user, PROJECT_ID, "AUTOMATION");

		this.resync.verify(() -> CatalogDependencyResync.resyncProjectFromFiles(this.user, PROJECT_ID, PROJECT_NAME,
				IProject.PROJECT_TYPE.AUTOMATION));
		assertTrue(Files.isRegularFile(projectSmss()));
		this.cluster.verifyNoInteractions();
		this.removals.verifyNoInteractions();
	}

	@Test
	void anOpenProjectIsReadAsItIsOpen() throws Exception {
		this.loaded.when(() -> Utility.projectLoaded(PROJECT_ID)).thenReturn(true);

		new CatalogDependencyBackfill(true).resync(this.user, PROJECT_ID, "BLOCKS");

		this.resync.verify(() -> CatalogDependencyResync.resync(this.user, PROJECT_ID, "BLOCKS"));
		this.cluster.verifyNoInteractions();
		this.removals.verifyNoInteractions();
	}

	@Test
	void anAgentIsReadFromItsRowsWithoutPullingOrOpening() throws Exception {
		new CatalogDependencyBackfill(true).resync(this.user, PROJECT_ID, "WORKSPACE");

		this.resync.verify(() -> CatalogDependencyResync.resync(this.user, PROJECT_ID, "WORKSPACE"));
		this.cluster.verifyNoInteractions();
		this.removals.verifyNoInteractions();
	}

	/**
	 * Checks that the engine was removed from this server, from the folder and smss
	 * the pull brought
	 */
	private void verifyEngineRemoved() {
		this.removals.verify(
				() -> InternalUtility.removeEngineLocally(ENGINE_ID, engineFolder().toFile(), engineSmss().toFile()));
	}

	/** Writes the engine's smss and a file in its folder, as a pull leaves them */
	private Object engineFilesOnThisServer() throws IOException {
		Files.createDirectories(engineFolder());
		Files.writeString(engineFolder().resolve("router.json"), "{}");
		Files.writeString(engineSmss(), "ENGINE " + ENGINE_ID + "\n");
		return null;
	}

	/** Writes the project's smss and a file in its folder, as a pull leaves them */
	private Object projectFilesOnThisServer() throws IOException {
		Files.createDirectories(projectFolder());
		Files.writeString(projectFolder().resolve("app.py"), "print('hi')");
		Files.writeString(projectSmss(), "PROJECT " + PROJECT_ID + "\n");
		return null;
	}

	private Path engineFolder() {
		return this.engines.resolve(ENGINE_NAME + "__" + ENGINE_ID);
	}

	private Path engineSmss() {
		return this.engines.resolve(ENGINE_NAME + "__" + ENGINE_ID + ".smss");
	}

	private Path projectFolder() {
		return this.projects.resolve(PROJECT_NAME + "__" + PROJECT_ID);
	}

	private Path projectSmss() {
		return this.projects.resolve(PROJECT_NAME + "__" + PROJECT_ID + ".smss");
	}
}
