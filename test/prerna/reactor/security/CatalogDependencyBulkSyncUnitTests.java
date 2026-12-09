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
 * How an admin sync of many items reads one item and what it leaves on the
 * server. An open item is read as it is open. Any other item is read from its
 * files and never opened. On a cluster node, an item not open is pulled first,
 * and one whose files were not on the node is removed again after the read,
 * even when the read fails. An item whose files cannot be found is not read, so
 * its dependencies are not cleared.
 */
class CatalogDependencyBulkSyncUnitTests {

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
	private MockedStatic<CatalogDependencySync> sync;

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
		this.sync = mockStatic(CatalogDependencySync.class);
	}

	@AfterEach
	void cleanup() {
		this.sync.close();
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

		new CatalogDependencyBulkSync(true).sync(this.user, ENGINE_ID, "MODEL");

		this.sync.verify(() -> CatalogDependencySync.syncEngine(this.user, ENGINE_ID));
		this.cluster.verifyNoInteractions();
		this.removals.verifyNoInteractions();
	}

	@Test
	void anEngineOnThisServerIsReadFromItsFilesWithoutOpeningIt() throws Exception {
		engineFilesOnThisServer();

		new CatalogDependencyBulkSync(false).sync(this.user, ENGINE_ID, "MODEL");

		ArgumentCaptor<Properties> smss = ArgumentCaptor.forClass(Properties.class);
		this.sync.verify(() -> CatalogDependencySync.syncEngineFromFiles(eq(this.user), eq(ENGINE_ID), eq(ENGINE_NAME),
				eq(IEngine.CATALOG_TYPE.MODEL), smss.capture()));
		assertEquals(ENGINE_ID, smss.getValue().getProperty("ENGINE"));
		this.sync.verify(() -> CatalogDependencySync.syncEngine(any(User.class), anyString()), never());
		assertTrue(Files.isRegularFile(engineSmss()));
		this.cluster.verifyNoInteractions();
		this.removals.verifyNoInteractions();
	}

	@Test
	void offAClusterAnEngineWithoutFilesIsNotRead() {
		assertThrows(IllegalStateException.class,
				() -> new CatalogDependencyBulkSync(false).sync(this.user, ENGINE_ID, "MODEL"));

		this.sync.verifyNoInteractions();
	}

	@Test
	void onAClusterAnEngineNotOnTheNodeIsPulledReadAndRemoved() throws Exception {
		this.cluster.when(() -> ClusterUtil.pullEngine(ENGINE_ID, IEngine.CATALOG_TYPE.MODEL))
				.thenAnswer(invocation -> engineFilesOnThisServer());

		new CatalogDependencyBulkSync(true).sync(this.user, ENGINE_ID, "MODEL");

		this.sync.verify(() -> CatalogDependencySync.syncEngineFromFiles(eq(this.user), eq(ENGINE_ID), eq(ENGINE_NAME),
				eq(IEngine.CATALOG_TYPE.MODEL), any(Properties.class)));
		verifyEngineRemoved();
	}

	@Test
	void aPulledEngineIsRemovedEvenWhenItsReadFails() {
		this.cluster.when(() -> ClusterUtil.pullEngine(ENGINE_ID, IEngine.CATALOG_TYPE.MODEL))
				.thenAnswer(invocation -> engineFilesOnThisServer());
		this.sync.when(() -> CatalogDependencySync.syncEngineFromFiles(any(), any(), any(), any(), any()))
				.thenThrow(new IllegalStateException("The router configuration of engine " + ENGINE_ID + " is empty"));

		assertThrows(IllegalStateException.class,
				() -> new CatalogDependencyBulkSync(true).sync(this.user, ENGINE_ID, "MODEL"));

		verifyEngineRemoved();
	}

	/**
	 * An engine whose files were on the node is pulled again, since only an open
	 * engine's files are kept current, and stays on the node.
	 */
	@Test
	void onAClusterAnEngineAlreadyOnTheNodeIsPulledAgainAndKept() throws Exception {
		engineFilesOnThisServer();

		new CatalogDependencyBulkSync(true).sync(this.user, ENGINE_ID, "MODEL");

		this.cluster.verify(() -> ClusterUtil.pullEngine(ENGINE_ID, IEngine.CATALOG_TYPE.MODEL));
		this.sync.verify(() -> CatalogDependencySync.syncEngineFromFiles(eq(this.user), eq(ENGINE_ID), eq(ENGINE_NAME),
				eq(IEngine.CATALOG_TYPE.MODEL), any(Properties.class)));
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
				() -> new CatalogDependencyBulkSync(true).sync(this.user, ENGINE_ID, "MODEL"));

		this.sync.verifyNoInteractions();
		verifyEngineRemoved();
	}

	@Test
	void onAClusterAProjectNotOnTheNodeIsPulledReadAndRemoved() throws Exception {
		this.cluster.when(() -> ClusterUtil.pullProject(PROJECT_ID))
				.thenAnswer(invocation -> projectFilesOnThisServer());

		new CatalogDependencyBulkSync(true).sync(this.user, PROJECT_ID, "CODE");

		this.sync.verify(() -> CatalogDependencySync.syncProjectFromFiles(this.user, PROJECT_ID, PROJECT_NAME,
				IProject.PROJECT_TYPE.CODE));
		this.sync.verify(() -> CatalogDependencySync.sync(any(), any(), any()), never());
		this.removals.verify(() -> InternalUtility.removeProjectLocally(PROJECT_ID, projectFolder().toFile(),
				projectSmss().toFile()));
	}

	@Test
	void aProjectOnThisServerIsReadFromItsFilesWithoutOpeningIt() throws Exception {
		projectFilesOnThisServer();

		new CatalogDependencyBulkSync(false).sync(this.user, PROJECT_ID, "AUTOMATION");

		this.sync.verify(() -> CatalogDependencySync.syncProjectFromFiles(this.user, PROJECT_ID, PROJECT_NAME,
				IProject.PROJECT_TYPE.AUTOMATION));
		assertTrue(Files.isRegularFile(projectSmss()));
		this.cluster.verifyNoInteractions();
		this.removals.verifyNoInteractions();
	}

	@Test
	void anOpenProjectIsReadAsItIsOpen() throws Exception {
		this.loaded.when(() -> Utility.projectLoaded(PROJECT_ID)).thenReturn(true);

		new CatalogDependencyBulkSync(true).sync(this.user, PROJECT_ID, "BLOCKS");

		this.sync.verify(() -> CatalogDependencySync.sync(this.user, PROJECT_ID, "BLOCKS"));
		this.cluster.verifyNoInteractions();
		this.removals.verifyNoInteractions();
	}

	@Test
	void anAgentIsReadFromItsRowsWithoutPullingOrOpening() throws Exception {
		new CatalogDependencyBulkSync(true).sync(this.user, PROJECT_ID, "WORKSPACE");

		this.sync.verify(() -> CatalogDependencySync.sync(this.user, PROJECT_ID, "WORKSPACE"));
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
