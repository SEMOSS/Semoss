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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.UserAssetUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.api.IModelEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.pipeline.EngineProxyFactory;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.engine.impl.storage.LocalFileSystemStorageEngine;
import prerna.engine.impl.vector.PGVectorDatabaseEngine;
import prerna.masterdatabase.AddToMasterDB;
import prerna.masterdatabase.DeleteFromMasterDB;
import prerna.masterdatabase.utility.MasterDatabaseUtility;
import prerna.project.api.IProject;
import prerna.project.impl.Project;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.SecretRedactor;
import prerna.tcp.PayloadStruct;
import prerna.tcp.SocketServerHandler;
import prerna.tcp.workers.EngineSocketWrapper;
import prerna.usertracking.AuditSanitizer;
import sun.misc.Unsafe;

/**
 * What InternalUtility does to this server's registrations, settings and files.
 * Every test reads and writes a DIHelper of its own, set up the way the
 * singleton is, so nothing it registers reaches another test. The security
 * database is never called: its utilities are mocked, and the tests check what
 * they were asked to record. {@code getCP} is not covered, since it reads the
 * class loader of a web application, which a unit test does not run in.
 */
class InternalUtilityUnitTests {

	private static final String ENGINE_ID = "engine-1";
	private static final String OTHER_ENGINE_ID = "other-engine";
	private static final String PROJECT_ID = "project-1";
	private static final String OTHER_PROJECT_ID = "other-project";
	private static final String STORAGE_ENGINE_CLASS = LocalFileSystemStorageEngine.class.getName();
	private static final String DATABASE_ENGINE_CLASS = RDBMSNativeEngine.class.getName();
	private static final String VECTOR_ENGINE_CLASS = PGVectorDatabaseEngine.class.getName();
	private static final String PROJECT_CLASS = Project.class.getName();
	private static final String MISSING_CLASS = "prerna.engine.impl.MissingEngine";
	private static final String OWL = "<rdf:RDF/>";
	private static final Set<PosixFilePermission> OWNER_AND_GROUP = PosixFilePermissions.fromString("rwxrwx---");

	@TempDir
	Path directory;

	private DIHelper helper;
	private MockedStatic<DIHelper> diHelper;
	private MockedStatic<SecurityEngineUtils> securityEngines;
	private MockedStatic<SecurityProjectUtils> securityProjects;
	private File folder;
	private File smss;

	@BeforeEach
	void setup() throws ReflectiveOperationException {
		this.helper = newHelper();
		this.helper.putProperty(Constants.BASE_FOLDER, this.directory.toString());
		this.diHelper = mockStatic(DIHelper.class, Mockito.CALLS_REAL_METHODS);
		this.diHelper.when(DIHelper::getInstance).thenReturn(this.helper);
		this.securityEngines = mockStatic(SecurityEngineUtils.class);
		this.securityProjects = mockStatic(SecurityProjectUtils.class);
	}

	@AfterEach
	void cleanup() {
		this.securityProjects.close();
		this.securityEngines.close();
		this.diHelper.close();
	}

	@Test
	void getCorePropIsTheSettingsObjectItself() {
		Properties settings = new Properties();
		InternalUtility.setCoreProp(settings);
		settings.setProperty("SOME_SETTING", "on");

		assertSame(settings, InternalUtility.getCoreProp());
		assertEquals("on", Utility.getDIHelperProperty("SOME_SETTING"));
	}

	@Test
	void setDIHelperPropertyChangesOneSettingInMemoryOnly() throws IOException {
		Path rdfMap = writeFile("RDF_Map.prop", "SOME_SETTING\toff");
		InternalUtility.loadCoreProp(rdfMap.toString());

		InternalUtility.setDIHelperProperty("SOME_SETTING", "on");

		assertEquals("on", Utility.getDIHelperProperty("SOME_SETTING"));
		assertEquals(List.of("SOME_SETTING\toff"), Files.readAllLines(rdfMap));
	}

	@Test
	void loadCorePropReadsTheSettingsAndRemembersTheirFile() throws IOException {
		Path rdfMap = writeFile("RDF_Map.prop", "BaseFolder\t/semoss", "SOME_SETTING\ton");

		InternalUtility.loadCoreProp(rdfMap.toString());

		assertEquals(rdfMap.toString(), InternalUtility.getRDFMapFileLocation());
		assertEquals("/semoss", Utility.getDIHelperProperty(Constants.BASE_FOLDER));
		assertEquals("on", Utility.getDIHelperProperty("SOME_SETTING"));
	}

	@Test
	void loadCorePropRecordsTheSecretsOfTheFile() throws IOException {
		Path rdfMap = writeFile("RDF_Map.prop", "REDIS_PASSWORD\tzq9xwv7kplm2", "REDIS_HOST\tredis-host-1");
		try {
			InternalUtility.loadCoreProp(rdfMap.toString());

			assertEquals("redis-host-1 refused " + AuditSanitizer.REDACTED,
					SecretRedactor.redactError("redis-host-1 refused zq9xwv7kplm2"));
		} finally {
			SecretRedactor.forgetSecrets(rdfMap.toString());
		}
	}

	@Test
	void getRDFMapFileLocationIsNullForSettingsNotReadFromAFile() {
		assertNull(InternalUtility.getRDFMapFileLocation());
	}

	@Test
	void getConcealedRDFMapContentsMasksTheSecretValuesOnly() throws IOException {
		Path rdfMap = writeFile("RDF_Map.prop", "# the settings", "BaseFolder\t/semoss", "SMTP_PASSWORD\thunter2");
		InternalUtility.loadCoreProp(rdfMap.toString());

		String contents = InternalUtility.getConcealedRDFMapContents().toString();

		assertTrue(contents.contains("# the settings"));
		assertTrue(contents.contains("BaseFolder\t/semoss"));
		assertTrue(contents.contains("SMTP_PASSWORD\t" + Constants.SENSITIVE_INFO_MASK));
		assertFalse(contents.contains("hunter2"));
		assertEquals(List.of("# the settings", "BaseFolder\t/semoss", "SMTP_PASSWORD\thunter2"),
				Files.readAllLines(rdfMap));
	}

	@Test
	void aLocalPropertyIsKeptUntilItIsRemoved() {
		Object frame = new Object();

		InternalUtility.setLocalProperty("MAIN_FRAME", frame);
		assertSame(frame, InternalUtility.getLocalProperty("MAIN_FRAME"));

		InternalUtility.removeLocalProperty("MAIN_FRAME");
		assertNull(InternalUtility.getLocalProperty("MAIN_FRAME"));
	}

	@Test
	void getLocalPropertyIsNullWhenDIHelperIsNotLoaded() {
		this.diHelper.when(DIHelper::getInstance).thenReturn(null);

		assertNull(InternalUtility.getLocalProperty("MAIN_FRAME"));
	}

	@Test
	void anEngineSmssPathIsKeptForItsId() {
		assertNull(InternalUtility.getEngineSmssPath(ENGINE_ID));

		InternalUtility.setEngineSmssPath(ENGINE_ID, "/semoss/db/Sales__engine-1.smss");

		assertEquals("/semoss/db/Sales__engine-1.smss", InternalUtility.getEngineSmssPath(ENGINE_ID));
		assertNull(InternalUtility.getEngineSmssPath(OTHER_ENGINE_ID));
	}

	@Test
	void theEngineIdsAreReplacedAsAWhole() {
		assertNull(InternalUtility.getEngineIds());

		InternalUtility.setEngineIds(OTHER_ENGINE_ID + ";" + ENGINE_ID);

		assertEquals(OTHER_ENGINE_ID + ";" + ENGINE_ID, InternalUtility.getEngineIds());
	}

	@Test
	void addEngineIdListsAnIdOnce() {
		assertTrue(InternalUtility.addEngineId(OTHER_ENGINE_ID));
		assertEquals(OTHER_ENGINE_ID, InternalUtility.getEngineIds());

		assertTrue(InternalUtility.addEngineId(ENGINE_ID));
		assertFalse(InternalUtility.addEngineId(ENGINE_ID));

		assertEquals(OTHER_ENGINE_ID + ";" + ENGINE_ID, InternalUtility.getEngineIds());
	}

	@Test
	void addEngineIdListsAnIdThatOnlyBeginsAListedOne() {
		InternalUtility.setEngineIds("engine-10;engine-2");

		assertTrue(InternalUtility.addEngineId(ENGINE_ID));

		assertEquals("engine-10;engine-2;engine-1", InternalUtility.getEngineIds());
	}

	@Test
	void getLoadedEngineIsTheEngineObjectOnly() {
		assertNull(InternalUtility.getLoadedEngine(ENGINE_ID));

		this.helper.setEngineProperty(ENGINE_ID, "not an engine");
		assertNull(InternalUtility.getLoadedEngine(ENGINE_ID));

		IEngine engine = mock(IEngine.class);
		DIHelperTestUtils.setLoadedEngine(ENGINE_ID, engine);
		assertSame(engine, InternalUtility.getLoadedEngine(ENGINE_ID));
	}

	@Test
	void removeLoadedEngineKeepsTheSmssPathAndTheId() {
		InternalUtility.setEngineSmssPath(ENGINE_ID, "/semoss/db/Sales__engine-1.smss");
		InternalUtility.addEngineId(ENGINE_ID);
		DIHelperTestUtils.setLoadedEngine(ENGINE_ID, mock(IEngine.class));

		InternalUtility.removeLoadedEngine(ENGINE_ID);

		assertNull(InternalUtility.getLoadedEngine(ENGINE_ID));
		assertEquals("/semoss/db/Sales__engine-1.smss", InternalUtility.getEngineSmssPath(ENGINE_ID));
		assertEquals(ENGINE_ID, InternalUtility.getEngineIds());
	}

	@Test
	void removeEngineLocallyRemovesAnEngineThisServerDidNotLoad() throws IOException {
		registerEngineOnDisk();

		InternalUtility.removeEngineLocally(ENGINE_ID, this.folder, this.smss);

		assertEngineForgotten();
		assertItemFilesDeleted();
	}

	/**
	 * A loaded engine may hold a connection or a file open, so it is closed while
	 * its files and its registration are still there.
	 */
	@Test
	void removeEngineLocallyClosesALoadedEngineBeforeItsRegistrationAndFilesGo() throws IOException {
		registerEngineOnDisk();
		IEngine engine = mock(IEngine.class);
		DIHelperTestUtils.setLoadedEngine(ENGINE_ID, engine);
		doAnswer(invocation -> {
			assertTrue(this.smss.isFile());
			assertTrue(this.folder.isDirectory());
			assertSame(engine, InternalUtility.getLoadedEngine(ENGINE_ID));
			assertEquals(this.smss.toString(), InternalUtility.getEngineSmssPath(ENGINE_ID));
			return null;
		}).when(engine).close();

		InternalUtility.removeEngineLocally(ENGINE_ID, this.folder, this.smss);

		verify(engine).close();
		assertEngineForgotten();
		assertItemFilesDeleted();
	}

	@Test
	void removeEngineLocallyRemovesAnEngineWhoseCloseFails() throws IOException {
		registerEngineOnDisk();
		IEngine engine = mock(IEngine.class);
		DIHelperTestUtils.setLoadedEngine(ENGINE_ID, engine);
		doThrow(new IOException("The connection is already closed")).when(engine).close();

		InternalUtility.removeEngineLocally(ENGINE_ID, this.folder, this.smss);

		assertEngineForgotten();
		assertItemFilesDeleted();
	}

	@Test
	void removeEngineLocallyDeletesTheFilesOfAnEngineWhoseUnregisterFails() throws IOException {
		registerEngineOnDisk();
		try (MockedStatic<UploadUtilities> uploads = mockStatic(UploadUtilities.class)) {
			uploads.when(() -> UploadUtilities.removeEngineFromDIHelper(ENGINE_ID))
					.thenThrow(new IllegalStateException("The engine ids are being rewritten"));

			InternalUtility.removeEngineLocally(ENGINE_ID, this.folder, this.smss);
		}

		assertItemFilesDeleted();
	}

	@Test
	void removeEngineLocallyUnregistersAnEngineWhoseFilesAreNotThere() throws IOException {
		registerEngineOnDisk();
		Files.delete(this.smss.toPath());
		File missingFolder = this.directory.resolve("Missing__" + ENGINE_ID).toFile();

		InternalUtility.removeEngineLocally(ENGINE_ID, missingFolder, this.smss);

		assertEngineForgotten();
		assertTrue(this.folder.isDirectory());
	}

	@Test
	void aProjectSmssPathIsKeptForItsId() {
		assertNull(InternalUtility.getProjectSmssPath(PROJECT_ID));

		InternalUtility.setProjectSmssPath(PROJECT_ID, "/semoss/project/Sales__project-1.smss");

		assertEquals("/semoss/project/Sales__project-1.smss", InternalUtility.getProjectSmssPath(PROJECT_ID));
		assertNull(InternalUtility.getProjectSmssPath(OTHER_PROJECT_ID));
	}

	@Test
	void theProjectIdsAreReplacedAsAWholeAndListAnIdOnce() {
		assertNull(InternalUtility.getProjectIds());

		InternalUtility.setProjectIds(OTHER_PROJECT_ID);
		assertTrue(InternalUtility.addProjectId(PROJECT_ID));
		assertFalse(InternalUtility.addProjectId(PROJECT_ID));
		assertFalse(InternalUtility.addProjectId(OTHER_PROJECT_ID));

		assertEquals(OTHER_PROJECT_ID + ";" + PROJECT_ID, InternalUtility.getProjectIds());
	}

	@Test
	void registerNewProjectRegistersItsSmssPathItsObjectAndItsIdOnce() {
		IProject project = mock(IProject.class);
		InternalUtility.setProjectIds(OTHER_PROJECT_ID);

		InternalUtility.registerNewProject(PROJECT_ID, project, "/semoss/project/Sales__project-1.temp");
		InternalUtility.registerNewProject(PROJECT_ID, project, "/semoss/project/Sales__project-1.smss");

		assertEquals("/semoss/project/Sales__project-1.smss", InternalUtility.getProjectSmssPath(PROJECT_ID));
		assertSame(project, this.helper.getProjectProperty(PROJECT_ID));
		assertEquals(OTHER_PROJECT_ID + ";" + PROJECT_ID, InternalUtility.getProjectIds());
	}

	@Test
	void setLoadedProjectRegistersTheProjectObjectAlone() {
		IProject project = mock(IProject.class);

		InternalUtility.setLoadedProject(PROJECT_ID, project);

		assertSame(project, this.helper.getProjectProperty(PROJECT_ID));
		assertTrue(InternalUtility.isLoadedProject(PROJECT_ID, project));
		assertFalse(InternalUtility.isLoadedProject(PROJECT_ID, mock(IProject.class)));
		assertFalse(InternalUtility.isLoadedProject(OTHER_PROJECT_ID, project));
		assertNull(InternalUtility.getProjectSmssPath(PROJECT_ID));
		assertNull(InternalUtility.getProjectIds());
	}

	@Test
	void removeProjectLocallyRemovesAProjectThisServerDidNotLoad() throws IOException {
		registerProjectOnDisk();

		InternalUtility.removeProjectLocally(PROJECT_ID, this.folder, this.smss);

		assertProjectForgotten();
		assertItemFilesDeleted();
	}

	@Test
	void removeProjectLocallyClosesALoadedProjectBeforeItsRegistrationAndFilesGo() throws IOException {
		registerProjectOnDisk();
		IProject project = mock(IProject.class);
		InternalUtility.setLoadedProject(PROJECT_ID, project);
		doAnswer(invocation -> {
			assertTrue(this.smss.isFile());
			assertTrue(this.folder.isDirectory());
			assertSame(project, this.helper.getProjectProperty(PROJECT_ID));
			assertEquals(this.smss.toString(), InternalUtility.getProjectSmssPath(PROJECT_ID));
			return null;
		}).when(project).close();

		InternalUtility.removeProjectLocally(PROJECT_ID, this.folder, this.smss);

		verify(project).close();
		assertProjectForgotten();
		assertItemFilesDeleted();
	}

	@Test
	void removeProjectLocallyRemovesAProjectWhoseCloseFails() throws IOException {
		registerProjectOnDisk();
		IProject project = mock(IProject.class);
		InternalUtility.setLoadedProject(PROJECT_ID, project);
		doThrow(new IllegalStateException("The project's insight database is already closed")).when(project).close();

		InternalUtility.removeProjectLocally(PROJECT_ID, this.folder, this.smss);

		assertProjectForgotten();
		assertItemFilesDeleted();
	}

	@Test
	void removeProjectLocallyDeletesTheFilesOfAProjectWhoseUnregisterFails() throws IOException {
		registerProjectOnDisk();
		try (MockedStatic<UploadUtilities> uploads = mockStatic(UploadUtilities.class)) {
			uploads.when(() -> UploadUtilities.removeProjectFromDIHelper(PROJECT_ID))
					.thenThrow(new IllegalStateException("The project ids are being rewritten"));

			InternalUtility.removeProjectLocally(PROJECT_ID, this.folder, this.smss);
		}

		assertItemFilesDeleted();
	}

	@Test
	void loadProjectReturnsTheProjectAlreadyLoaded() {
		IProject loaded = mock(IProject.class);
		InternalUtility.setProjectIds(OTHER_PROJECT_ID + ";" + PROJECT_ID);
		InternalUtility.setLoadedProject(PROJECT_ID, loaded);

		try (MockedConstruction<Project> created = mockConstruction(Project.class)) {
			assertSame(loaded, InternalUtility.loadProject("/semoss/project/Sales__project-1.smss",
					projectSmss(PROJECT_ID, PROJECT_CLASS)));
			assertTrue(created.constructed().isEmpty());
		}
	}

	@Test
	void loadProjectOpensTheProjectAndRegistersIt() throws Exception {
		InternalUtility.setProjectIds(OTHER_PROJECT_ID);
		Properties smssProp = projectSmss(" " + PROJECT_ID + " ", PROJECT_CLASS + " ");
		String smssPath = "/semoss/project/Sales__project-1.smss";

		try (MockedConstruction<Project> created = mockConstruction(Project.class)) {
			IProject project = InternalUtility.loadProject(smssPath, smssProp);

			assertSame(created.constructed().get(0), project);
			verify(project).setProjectId(PROJECT_ID);
			verify(project).open(smssPath);
			assertSame(project, this.helper.getProjectProperty(PROJECT_ID));
		}
		assertEquals(PROJECT_ID, smssProp.getProperty(Constants.PROJECT));
		assertEquals(smssPath, InternalUtility.getProjectSmssPath(PROJECT_ID));
		assertEquals(OTHER_PROJECT_ID + ";" + PROJECT_ID, InternalUtility.getProjectIds());
		this.securityProjects.verify(() -> SecurityProjectUtils.addProject(PROJECT_ID, null));
	}

	@Test
	void loadProjectLeavesAnAssetProjectOutOfTheSecurityDatabase() {
		InternalUtility.setProjectIds(OTHER_PROJECT_ID);

		try (MockedConstruction<Project> created = mockConstruction(Project.class,
				(project, context) -> when(project.isAsset()).thenReturn(true))) {
			IProject project = InternalUtility.loadProject("/semoss/user/Asset__project-1.smss",
					projectSmss(PROJECT_ID, PROJECT_CLASS));

			assertSame(created.constructed().get(0), project);
		}
		this.securityProjects.verifyNoInteractions();
	}

	@Test
	void loadProjectIsNullForAnSmssThatNamesNoProjectOrNoProjectClass() {
		InternalUtility.setProjectIds(OTHER_PROJECT_ID);
		String smssPath = "/semoss/user/Asset__project-1.smss";

		try (MockedConstruction<Project> created = mockConstruction(Project.class)) {
			assertNull(InternalUtility.loadProject(smssPath, new Properties()));
			assertNull(InternalUtility.loadProject(smssPath, projectSmss(" ", PROJECT_CLASS)));
			assertNull(InternalUtility.loadProject(smssPath, projectSmss(PROJECT_ID, " ")));
			assertTrue(created.constructed().isEmpty());
		}

		assertNull(this.helper.getProjectProperty(PROJECT_ID));
		assertNull(InternalUtility.getProjectSmssPath(PROJECT_ID));
		assertEquals(OTHER_PROJECT_ID, InternalUtility.getProjectIds());
		this.securityProjects.verifyNoInteractions();
	}

	@Test
	void loadProjectIsNullForAProjectClassThatDoesNotExist() {
		InternalUtility.setProjectIds(OTHER_PROJECT_ID);

		assertNull(InternalUtility.loadProject("/semoss/project/Sales__project-1.smss",
				projectSmss(PROJECT_ID, MISSING_CLASS)));

		assertNull(this.helper.getProjectProperty(PROJECT_ID));
		assertEquals(OTHER_PROJECT_ID, InternalUtility.getProjectIds());
		this.securityProjects.verifyNoInteractions();
	}

	@Test
	void loadEngineRefusesASystemEngine() {
		try (MockedConstruction<LocalFileSystemStorageEngine> created = mockStorageEngines()) {
			assertNull(InternalUtility.loadEngine("/semoss/db/security.smss",
					engineSmss(Constants.SECURITY_DB, STORAGE_ENGINE_CLASS)));
			assertTrue(created.constructed().isEmpty());
		}
		assertNull(InternalUtility.getEngineSmssPath(Constants.SECURITY_DB));
	}

	@Test
	void loadEngineReturnsTheEngineAlreadyLoaded() {
		IEngine loaded = mock(IEngine.class);
		InternalUtility.setEngineIds(OTHER_ENGINE_ID + ";" + ENGINE_ID);
		DIHelperTestUtils.setLoadedEngine(ENGINE_ID, loaded);

		try (MockedConstruction<LocalFileSystemStorageEngine> created = mockStorageEngines()) {
			assertSame(loaded, InternalUtility.loadEngine("/semoss/storage/Files__engine-1.smss",
					engineSmss(ENGINE_ID, STORAGE_ENGINE_CLASS)));
			assertTrue(created.constructed().isEmpty());
		}
	}

	@Test
	void loadEngineOpensTheEngineFromItsSmssFileAndRegistersIt() throws Exception {
		InternalUtility.setEngineIds(OTHER_ENGINE_ID);
		String smssPath = "/semoss/storage/Files__engine-1.smss";

		try (MockedConstruction<LocalFileSystemStorageEngine> created = mockStorageEngines()) {
			IEngine engine = InternalUtility.loadEngine(smssPath, engineSmss(ENGINE_ID, STORAGE_ENGINE_CLASS));

			assertSame(created.constructed().get(0), engine);
			verify(engine).setEngineId(ENGINE_ID);
			verify(engine).open(smssPath);
			assertSame(engine, InternalUtility.getLoadedEngine(ENGINE_ID));
		}
		assertEquals(smssPath, InternalUtility.getEngineSmssPath(ENGINE_ID));
		assertEquals(OTHER_ENGINE_ID + ";" + ENGINE_ID, InternalUtility.getEngineIds());
		this.securityEngines.verify(() -> SecurityEngineUtils.addEngine(ENGINE_ID, null));
	}

	@Test
	void loadEngineOpensAnEngineFromItsPropertiesWhenItHasNoSmssFile() throws Exception {
		Properties smssProp = engineSmss(ENGINE_ID, STORAGE_ENGINE_CLASS);

		try (MockedConstruction<LocalFileSystemStorageEngine> created = mockStorageEngines()) {
			IEngine engine = InternalUtility.loadEngine(null, smssProp);

			verify(engine).open(smssProp);
			assertSame(engine, InternalUtility.getLoadedEngine(ENGINE_ID));
		}
		assertNull(InternalUtility.getEngineSmssPath(ENGINE_ID));
	}

	@Test
	void loadEngineLeavesTheSecurityDatabaseAloneOutsideTheCore() {
		InternalUtility.setLocalProperty("core", "false");

		try (MockedConstruction<LocalFileSystemStorageEngine> created = mockStorageEngines()) {
			IEngine engine = InternalUtility.loadEngine("/semoss/storage/Files__engine-1.smss",
					engineSmss(ENGINE_ID, STORAGE_ENGINE_CLASS));

			assertSame(engine, InternalUtility.getLoadedEngine(ENGINE_ID));
		}
		this.securityEngines.verifyNoInteractions();
	}

	@Test
	void loadEngineIsNullForAnEngineClassThatDoesNotExist() {
		InternalUtility.setEngineIds(OTHER_ENGINE_ID);

		assertNull(InternalUtility.loadEngine("/semoss/storage/Files__engine-1.smss",
				engineSmss(ENGINE_ID, MISSING_CLASS)));

		assertNull(InternalUtility.getLoadedEngine(ENGINE_ID));
		assertEquals(OTHER_ENGINE_ID, InternalUtility.getEngineIds());
		this.securityEngines.verifyNoInteractions();
	}

	@Test
	void getUserAssetProjectReturnsTheProjectAlreadyLoaded() {
		IProject loaded = mock(IProject.class);
		InternalUtility.setLoadedProject(PROJECT_ID, loaded);

		assertSame(loaded, InternalUtility.getUserAssetProject(PROJECT_ID));
	}

	@Test
	void getUserAssetProjectIsNullForAProjectWithNoSmssFileThatIsNotListedAsAnAssetProject() {
		try (MockedStatic<UserAssetUtils> assets = mockStatic(UserAssetUtils.class)) {
			assertNull(InternalUtility.getUserAssetProject(PROJECT_ID));
		}

		assertNull(this.helper.getProjectProperty(PROJECT_ID));
		assertFalse(Files.exists(userAssetSmss()));
	}

	@Test
	void getUserAssetProjectWritesTheSmssFileAgainWhenItNamesNoProject() throws Exception {
		// an smss file cut short while it was written
		writeFile(Constants.USER_FOLDER + "/Asset__" + PROJECT_ID + ".smss", "");
		InternalUtility.setProjectIds(OTHER_PROJECT_ID);

		try (MockedStatic<UserAssetUtils> assets = mockStatic(UserAssetUtils.class);
				MockedConstruction<Project> created = mockConstruction(Project.class,
						(project, context) -> when(project.isAsset()).thenReturn(true))) {
			assets.when(() -> UserAssetUtils.isAssetProject(PROJECT_ID)).thenReturn(true);

			IProject project = InternalUtility.getUserAssetProject(PROJECT_ID);

			assertSame(created.constructed().get(0), project);
			verify(project).open(this.directory + "/" + Constants.USER_FOLDER + "/Asset__" + PROJECT_ID + ".smss");
			assertSame(project, this.helper.getProjectProperty(PROJECT_ID));
		}
		Properties smssProp = Utility.loadProperties(userAssetSmss().toFile());
		assertEquals(PROJECT_ID, smssProp.getProperty(Constants.PROJECT));
		assertEquals(PROJECT_CLASS, smssProp.getProperty(Constants.PROJECT_TYPE));
		assertEquals(UserAssetUtils.ASSET_APP_NAME, smssProp.getProperty(Constants.PROJECT_ALIAS));
		assertEquals("true", smssProp.getProperty(Constants.IS_ASSET_APP));
		assertFalse(Files.exists(this.directory.resolve(Constants.USER_FOLDER + "/Asset__" + PROJECT_ID + ".temp")));
	}

	@Test
	void getUserAssetProjectWritesTheSmssFileOfAListedAssetProjectThatHasNone() {
		InternalUtility.setProjectIds(OTHER_PROJECT_ID);

		try (MockedStatic<UserAssetUtils> assets = mockStatic(UserAssetUtils.class);
				MockedConstruction<Project> created = mockConstruction(Project.class,
						(project, context) -> when(project.isAsset()).thenReturn(true))) {
			assets.when(() -> UserAssetUtils.isAssetProject(PROJECT_ID)).thenReturn(true);

			IProject project = InternalUtility.getUserAssetProject(PROJECT_ID);

			assertSame(created.constructed().get(0), project);
		}
		assertEquals(PROJECT_ID, Utility.loadProperties(userAssetSmss().toFile()).getProperty(Constants.PROJECT));
	}

	@Test
	void getUserAssetProjectLeavesAnSmssFileThatNamesNoProjectWhenTheProjectIsNotListedAsAnAssetProject()
			throws Exception {
		writeFile(Constants.USER_FOLDER + "/Asset__" + PROJECT_ID + ".smss", "");

		try (MockedStatic<UserAssetUtils> assets = mockStatic(UserAssetUtils.class);
				MockedConstruction<Project> created = mockConstruction(Project.class)) {
			assertNull(InternalUtility.getUserAssetProject(PROJECT_ID));
			assertTrue(created.constructed().isEmpty());
		}

		assertNull(this.helper.getProjectProperty(PROJECT_ID));
		assertTrue(Utility.loadProperties(userAssetSmss().toFile()).isEmpty());
	}

	@Test
	void getUserAssetProjectWritesNoSmssFileWhenThePullFails() throws Exception {
		setInCluster(true);
		try (MockedStatic<UserAssetUtils> assets = mockStatic(UserAssetUtils.class);
				MockedStatic<ClusterUtil> cluster = mockStatic(ClusterUtil.class);
				MockedConstruction<Project> created = mockConstruction(Project.class)) {
			assets.when(() -> UserAssetUtils.isAssetProject(PROJECT_ID)).thenReturn(true);
			cluster.when(() -> ClusterUtil.pullUserAsset(PROJECT_ID, false))
					.thenThrow(new SemossPixelException("Failed to pull user asset project"));

			assertThrows(SemossPixelException.class, () -> InternalUtility.getUserAssetProject(PROJECT_ID));

			cluster.verify(() -> ClusterUtil.pushUserAssetSmss(PROJECT_ID), never());
			assertTrue(created.constructed().isEmpty());
		} finally {
			setInCluster(false);
		}
		assertNull(this.helper.getProjectProperty(PROJECT_ID));
		assertFalse(Files.exists(userAssetSmss()));
	}

	@Test
	void getUserAssetProjectWritesNoSmssFileWhenTheStoredCopyOfAnUnreadableOneCannotBePulled() throws Exception {
		writeFile(Constants.USER_FOLDER + "/Asset__" + PROJECT_ID + ".smss", "");
		setInCluster(true);
		try (MockedStatic<UserAssetUtils> assets = mockStatic(UserAssetUtils.class);
				MockedStatic<ClusterUtil> cluster = mockStatic(ClusterUtil.class);
				MockedConstruction<Project> created = mockConstruction(Project.class)) {
			assets.when(() -> UserAssetUtils.isAssetProject(PROJECT_ID)).thenReturn(true);
			// the first pull leaves the unreadable file, the one for its stored copy fails
			cluster.when(() -> ClusterUtil.pullUserAsset(PROJECT_ID, false)).thenAnswer(call -> null)
					.thenThrow(new SemossPixelException("Failed to pull user asset project"));

			assertThrows(SemossPixelException.class, () -> InternalUtility.getUserAssetProject(PROJECT_ID));

			cluster.verify(() -> ClusterUtil.pushUserAssetSmss(PROJECT_ID), never());
			assertTrue(created.constructed().isEmpty());
		} finally {
			setInCluster(false);
		}
		assertFalse(Files.exists(userAssetSmss()));
	}

	@Test
	void getUserAssetProjectLoadsTheProjectFromItsSmssFile() throws Exception {
		writeFile(Constants.USER_FOLDER + "/Asset__" + PROJECT_ID + ".smss", "PROJECT\t" + PROJECT_ID,
				"PROJECT_TYPE\t" + PROJECT_CLASS);
		InternalUtility.setProjectIds(OTHER_PROJECT_ID);

		try (MockedConstruction<Project> created = mockConstruction(Project.class,
				(project, context) -> when(project.isAsset()).thenReturn(true))) {
			IProject project = InternalUtility.getUserAssetProject(PROJECT_ID);

			assertSame(created.constructed().get(0), project);
			verify(project).open(this.directory + "/" + Constants.USER_FOLDER + "/Asset__" + PROJECT_ID + ".smss");
			assertSame(project, this.helper.getProjectProperty(PROJECT_ID));
		}
	}

	@Test
	void getPlatformModelWrapsTheModelForThePlatformsOwnCalls() {
		IModelEngine model = mock(IModelEngine.class);
		IModelEngine platformModel = mock(IModelEngine.class);
		DIHelperTestUtils.setLoadedEngine(ENGINE_ID, model);

		try (MockedStatic<EngineProxyFactory> proxies = mockStatic(EngineProxyFactory.class)) {
			proxies.when(() -> EngineProxyFactory.createPlatformModelEngine(model)).thenReturn(platformModel);

			assertSame(platformModel, InternalUtility.getPlatformModel(ENGINE_ID));
		}
	}

	@Test
	void baseGetEngineReturnsTheEngineAlreadyLoaded() {
		IEngine loaded = mock(IEngine.class);
		DIHelperTestUtils.setLoadedEngine(ENGINE_ID, loaded);

		assertSame(loaded, InternalUtility.baseGetEngine(ENGINE_ID, true));
	}

	@Test
	void baseGetEngineIsNullForAnEngineWithNoSmssFile() {
		assertNull(InternalUtility.baseGetEngine(ENGINE_ID, true));
		assertNull(InternalUtility.getLoadedEngine(ENGINE_ID));
	}

	@Test
	void baseGetEngineLoadsAnEngineFromItsRegisteredSmssFile() throws Exception {
		Path smssFile = writeFile("storage/Files__engine-1.smss", "ENGINE\t" + ENGINE_ID, "ENGINE_ALIAS\tFiles",
				"ENGINE_TYPE\t" + STORAGE_ENGINE_CLASS);
		InternalUtility.setEngineSmssPath(ENGINE_ID, smssFile.toString());
		InternalUtility.setEngineIds(OTHER_ENGINE_ID);

		try (MockedConstruction<LocalFileSystemStorageEngine> created = mockStorageEngines()) {
			IEngine engine = InternalUtility.baseGetEngine(ENGINE_ID, false);

			assertSame(created.constructed().get(0), engine);
			verify(engine).open(smssFile.toString());
			assertSame(engine, InternalUtility.getLoadedEngine(ENGINE_ID));
		}
	}

	@Test
	void baseGetEngineOnTheSocketSideWrapsAnEngineItCannotRead() {
		InternalUtility.setLocalProperty("core", "false");

		assertInstanceOf(EngineSocketWrapper.class, InternalUtility.baseGetEngine(ENGINE_ID, false));
		assertNull(InternalUtility.getLoadedEngine(ENGINE_ID));
	}

	@Test
	void changePropertiesFileValueRewritesTheLineForTheKeyOnly() throws IOException {
		Path file = writeFile("engine.smss", "ENGINE\tengine-1", "ENGINE_TYPE\tprerna.Engine", "OWL db/old.owl");

		InternalUtility.changePropertiesFileValue(file.toString(), "OWL", "Sales.owl");
		InternalUtility.changePropertiesFileValue(file.toString(), "ENGINE", "engine-2");

		assertEquals(List.of("ENGINE\tengine-2", "ENGINE_TYPE\tprerna.Engine", "OWL\tSales.owl"),
				Files.readAllLines(file));
	}

	@Test
	void changePropertiesFileValueAddsAKeyNoLineStartsWith() throws IOException {
		Path file = writeFile("engine.smss", "ENGINE\tengine-1", "  OWL  db/old.owl");

		InternalUtility.changePropertiesFileValue(file.toString(), "OWL", "Sales.owl", false);

		assertEquals(List.of("ENGINE\tengine-1", "  OWL  db/old.owl", "OWL\tSales.owl"), Files.readAllLines(file));
	}

	@Test
	void changePropertiesFileValueByContainsRewritesAnyLineWithTheKey() throws IOException {
		Path file = writeFile("engine.smss", "ENGINE\tengine-1", "  OWL  db/old.owl");

		InternalUtility.changePropertiesFileValue(file.toString(), "OWL", "Sales.owl", true);

		assertEquals(List.of("ENGINE\tengine-1", "OWL\tSales.owl"), Files.readAllLines(file));
	}

	@Test
	void changePropertiesFileValueChangesSeveralKeysAtOnce() throws IOException {
		Path file = writeFile("engine.smss", "ENGINE\tengine-1", "ENGINE_ALIAS\tSales", "OWL\told.owl");
		Map<String, String> values = new LinkedHashMap<>();
		values.put("ENGINE_ALIAS", "Revenue");
		values.put("OWL", "Revenue.owl");

		InternalUtility.changePropertiesFileValue(file.toString(), values, false);

		assertEquals(List.of("ENGINE\tengine-1", "ENGINE_ALIAS\tRevenue", "OWL\tRevenue.owl"),
				Files.readAllLines(file));
	}

	@Test
	void changePropertiesFileValueWritesAValueThatReadsBackExactlyAndAddsNoKey() throws IOException {
		Path file = writeFile("engine.smss", "ENGINE\tengine-1", "ENGINE_DISPLAY_NAME\tSales",
				"CONNECTION_URL\tjdbc:h2:mem:sales");
		// A name that tries to end its line and set the connection of its own
		String displayName = "Caf\u00e9 \\ Sales\nCONNECTION_URL\tjdbc:h2:mem:other";

		InternalUtility.changePropertiesFileValue(file.toString(), "ENGINE_DISPLAY_NAME", displayName);

		Properties read = Utility.loadProperties(file.toFile());
		assertEquals(displayName, read.getProperty("ENGINE_DISPLAY_NAME"));
		assertEquals("jdbc:h2:mem:sales", read.getProperty("CONNECTION_URL"));
		assertEquals(3, read.size());
		assertEquals(3, Files.readAllLines(file).size());
	}

	@Test
	void addKeysAtLocationIntoPropertiesFileWritesAValueThatReadsBackExactly() throws IOException {
		Path file = writeFile("engine.smss", "ENGINE\tengine-1");
		String owl = "C:\\semoss\\db\\Sales.owl\nENGINE\tengine-2";

		InternalUtility.addKeysAtLocationIntoPropertiesFile(file.toString(), "ENGINE", Map.of("OWL", owl));

		Properties read = Utility.loadProperties(file.toFile());
		assertEquals(owl, read.getProperty("OWL"));
		assertEquals("engine-1", read.getProperty("ENGINE"));
		assertEquals(2, read.size());
	}

	@Test
	void changePropertiesFileValueThrowsForAFileThatIsNotThere() {
		Path missing = this.directory.resolve("missing.smss");

		assertThrows(IOException.class,
				() -> InternalUtility.changePropertiesFileValue(missing.toString(), "OWL", "Sales.owl"));
		assertFalse(Files.exists(missing));
	}

	@Test
	void addKeysAtLocationIntoPropertiesFileAddsTheKeysAfterTheLineForAKey() throws IOException {
		Path file = writeFile("engine.smss", "ENGINE\tengine-1", "ENGINE_ALIAS\tSales", "ENGINE_TYPE\tprerna.Engine");

		InternalUtility.addKeysAtLocationIntoPropertiesFile(file.toString(), "ENGINE_ALIAS",
				Map.of("OWL", "Sales.owl"));

		assertEquals(List.of("ENGINE\tengine-1", "ENGINE_ALIAS\tSales", "OWL\tSales.owl", "ENGINE_TYPE\tprerna.Engine"),
				Files.readAllLines(file));
	}

	@Test
	void addKeysAtLocationIntoPropertiesFileAddsTheKeysAtTheEndWhenNoLineHasTheKey() throws IOException {
		Path file = writeFile("engine.smss", "ENGINE\tengine-1", "ENGINE_ALIAS\tSales");

		InternalUtility.addKeysAtLocationIntoPropertiesFile(file.toString(), null, Map.of("OWL", "Sales.owl"));

		assertEquals(List.of("ENGINE\tengine-1", "ENGINE_ALIAS\tSales", "", "OWL\tSales.owl"),
				Files.readAllLines(file));
	}

	@Test
	void changePropertiesFileValueLeavesOnlyTheFileInItsFolder() throws IOException {
		Path file = writeFile("props/engine.smss", "ENGINE\tengine-1", "OWL\told.owl");

		InternalUtility.changePropertiesFileValue(file.toString(), "OWL", "Sales.owl");

		try (Stream<Path> files = Files.list(file.getParent())) {
			assertEquals(List.of(file), files.toList());
		}
	}

	@Test
	void changePropertiesFileValueKeepsTheFilePermissions() throws IOException {
		assumeTrue(isUnixLike());
		Path file = writeFile("engine.smss", "ENGINE\tengine-1", "OWL\told.owl");
		Set<PosixFilePermission> ownerWriteGroupRead = PosixFilePermissions.fromString("rw-r-----");
		Files.setPosixFilePermissions(file, ownerWriteGroupRead);

		InternalUtility.changePropertiesFileValue(file.toString(), "OWL", "Sales.owl");

		assertEquals(ownerWriteGroupRead, Files.getPosixFilePermissions(file));
	}

	@Test
	void changePropertiesFileValueThroughASymbolicLinkChangesTheFileItPointsTo() throws IOException {
		assumeTrue(isUnixLike());
		Path file = writeFile("engine.smss", "ENGINE\tengine-1", "OWL\told.owl");
		Path link = Files.createSymbolicLink(this.directory.resolve("link.smss"), file);

		InternalUtility.changePropertiesFileValue(link.toString(), "OWL", "Sales.owl");

		assertTrue(Files.isSymbolicLink(link));
		assertEquals(List.of("ENGINE\tengine-1", "OWL\tSales.owl"), Files.readAllLines(file));
	}

	@Test
	void changePropertiesFileValueLeavesTheFileAsItWasWhenItCannotBeReplaced() throws IOException {
		assumeTrue(isUnixLike());
		Path file = writeFile("props/engine.smss", "ENGINE\tengine-1", "OWL\told.owl");
		Path folder = file.getParent();
		// A folder that takes no new files stops the replacement
		Files.setPosixFilePermissions(folder, PosixFilePermissions.fromString("r-x------"));
		try {
			// A user that ignores permissions, such as root, can still write there
			assumeTrue(!Files.isWritable(folder));

			assertThrows(IOException.class,
					() -> InternalUtility.changePropertiesFileValue(file.toString(), "OWL", "Sales.owl"));
			assertEquals(List.of("ENGINE\tengine-1", "OWL\told.owl"), Files.readAllLines(file));
		} finally {
			Files.setPosixFilePermissions(folder, PosixFilePermissions.fromString("rwx------"));
		}
	}

	@Test
	void catalogEngineRegistersAnEngineFromItsSmssFileWithoutLoadingIt() throws IOException {
		writeFile("storage/Files__engine-1.smss", "ENGINE\t" + ENGINE_ID, "ENGINE_ALIAS\tFiles",
				"ENGINE_TYPE\t" + STORAGE_ENGINE_CLASS);
		InternalUtility.setEngineIds(OTHER_ENGINE_ID);
		String watched = this.directory.resolve("storage").toString();

		try (MockedStatic<MasterDatabaseUtility> master = mockStatic(MasterDatabaseUtility.class)) {
			assertEquals(ENGINE_ID, InternalUtility.catalogEngine("Files__engine-1.smss", watched));
			master.verifyNoInteractions();
		}
		assertEquals(watched + "/Files__engine-1.smss", InternalUtility.getEngineSmssPath(ENGINE_ID));
		assertEquals(IEngine.CATALOG_TYPE.STORAGE, this.helper.getEngineProperty(ENGINE_ID + "_" + Constants.TYPE));
		assertEquals(OTHER_ENGINE_ID + ";" + ENGINE_ID, InternalUtility.getEngineIds());
		assertNull(InternalUtility.getLoadedEngine(ENGINE_ID));
		this.securityEngines.verify(() -> SecurityEngineUtils.addEngine(ENGINE_ID, null));
	}

	@Test
	void catalogEngineAddsADatabaseToTheLocalMasterDatabase() throws IOException {
		Path smssFile = writeSalesDatabaseSmss(DATABASE_ENGINE_CLASS, "OWL\tSales.owl");
		writeSalesOwl();
		InternalUtility.setEngineIds(OTHER_ENGINE_ID);

		try (MockedStatic<MasterDatabaseUtility> master = mockStatic(MasterDatabaseUtility.class);
				MockedConstruction<AddToMasterDB> adders = mockConstruction(AddToMasterDB.class);
				MockedStatic<EngineSyncUtility> caches = mockStatic(EngineSyncUtility.class)) {
			InternalUtility.catalogEngine(smssFile.getFileName().toString(), smssFile.getParent().toString());

			verify(adders.constructed().get(0)).registerEngineLocal(eq(smssFile.toString()), any(Properties.class));
		}
		assertEquals(IEngine.CATALOG_TYPE.DATABASE, this.helper.getEngineProperty(ENGINE_ID + "_" + Constants.TYPE));
		this.securityEngines.verify(() -> SecurityEngineUtils.addEngine(ENGINE_ID, null));
	}

	@Test
	void catalogEngineLeavesAVectorDatabaseOutOfTheLocalMasterDatabase() throws IOException {
		Path smssFile = writeSalesDatabaseSmss(VECTOR_ENGINE_CLASS, "OWL\tSales.owl");
		writeSalesOwl();
		InternalUtility.setEngineIds(OTHER_ENGINE_ID);

		try (MockedStatic<MasterDatabaseUtility> master = mockStatic(MasterDatabaseUtility.class);
				MockedConstruction<AddToMasterDB> adders = mockConstruction(AddToMasterDB.class)) {
			InternalUtility.catalogEngine(smssFile.getFileName().toString(), smssFile.getParent().toString());

			master.verifyNoInteractions();
			assertTrue(adders.constructed().isEmpty());
		}
		assertEquals(IEngine.CATALOG_TYPE.VECTOR, this.helper.getEngineProperty(ENGINE_ID + "_" + Constants.TYPE));
		this.securityEngines.verify(() -> SecurityEngineUtils.addEngine(ENGINE_ID, null));
	}

	@Test
	void catalogEngineLeavesAnEngineAlreadyListedAsItIs() throws IOException {
		writeFile("storage/Files__engine-1.smss", "ENGINE\t" + ENGINE_ID, "ENGINE_ALIAS\tFiles",
				"ENGINE_TYPE\t" + STORAGE_ENGINE_CLASS);
		InternalUtility.setEngineIds(OTHER_ENGINE_ID + ";" + ENGINE_ID);

		assertEquals(ENGINE_ID,
				InternalUtility.catalogEngine("Files__engine-1.smss", this.directory.resolve("storage").toString()));

		assertNull(InternalUtility.getEngineSmssPath(ENGINE_ID));
		assertEquals(OTHER_ENGINE_ID + ";" + ENGINE_ID, InternalUtility.getEngineIds());
		this.securityEngines.verifyNoInteractions();
	}

	@Test
	void catalogEngineIsNullForAnSmssFileItCannotRead() {
		assertNull(InternalUtility.catalogEngine("Missing__engine-1.smss", this.directory.toString()));

		this.securityEngines.verifyNoInteractions();
	}

	@Test
	void catalogEngineByTypeLeavesAnEngineOfAClassThatDoesNotExistUncataloged() {
		InternalUtility.setEngineIds(OTHER_ENGINE_ID);

		InternalUtility.catalogEngineByType("/semoss/storage/Files__engine-1.smss",
				engineSmss(ENGINE_ID, MISSING_CLASS), ENGINE_ID);

		assertNull(this.helper.getEngineProperty(ENGINE_ID + "_" + Constants.TYPE));
		assertEquals(OTHER_ENGINE_ID, InternalUtility.getEngineIds());
		this.securityEngines.verifyNoInteractions();
	}

	@Test
	void catalogProjectRegistersAPrivateProjectFromItsSmssFileWithoutLoadingIt() throws IOException {
		writeFile("project/Sales__project-1.smss", "PROJECT\t" + PROJECT_ID, "PROJECT_TYPE\t" + PROJECT_CLASS);
		InternalUtility.setProjectIds(OTHER_PROJECT_ID);
		String watched = this.directory.resolve("project").toString();

		assertEquals(PROJECT_ID, InternalUtility.catalogProject("Sales__project-1.smss", watched));

		assertEquals(watched + "/Sales__project-1.smss", InternalUtility.getProjectSmssPath(PROJECT_ID));
		assertEquals(OTHER_PROJECT_ID + ";" + PROJECT_ID, InternalUtility.getProjectIds());
		assertNull(this.helper.getProjectProperty(PROJECT_ID));
		this.securityProjects.verify(() -> SecurityProjectUtils.addProject(PROJECT_ID, false, null));
	}

	@Test
	void catalogProjectRegistersAPublicProject() throws IOException {
		writeFile("project/Sales__project-1.smss", "PROJECT\t" + PROJECT_ID, "PROJECT_TYPE\t" + PROJECT_CLASS);
		InternalUtility.setProjectIds(OTHER_PROJECT_ID);

		InternalUtility.catalogProject("Sales__project-1.smss", this.directory.resolve("project").toString(), true);

		this.securityProjects.verify(() -> SecurityProjectUtils.addProject(PROJECT_ID, true, null));
	}

	@Test
	void catalogProjectLeavesAProjectAlreadyListedAsItIs() throws IOException {
		writeFile("project/Sales__project-1.smss", "PROJECT\t" + PROJECT_ID, "PROJECT_TYPE\t" + PROJECT_CLASS);
		InternalUtility.setProjectIds(OTHER_PROJECT_ID + ";" + PROJECT_ID);

		assertEquals(PROJECT_ID,
				InternalUtility.catalogProject("Sales__project-1.smss", this.directory.resolve("project").toString()));

		assertNull(InternalUtility.getProjectSmssPath(PROJECT_ID));
		assertEquals(OTHER_PROJECT_ID + ";" + PROJECT_ID, InternalUtility.getProjectIds());
		this.securityProjects.verifyNoInteractions();
	}

	@Test
	void catalogProjectIsNullForAnSmssFileItCannotRead() {
		assertNull(InternalUtility.catalogProject("Missing__project-1.smss", this.directory.toString()));

		this.securityProjects.verifyNoInteractions();
	}

	@ParameterizedTest
	@ValueSource(strings = { "prerna.engine.impl.app.AppEngine", "prerna.engine.impl.remote.RemoteSemossEngine" })
	void synchronizeEngineMetadataSkipsAnEngineWithNoMetadataToCatalog(String engineClass) throws IOException {
		writeSalesDatabaseSmss(engineClass, "OWL\tSales.owl");
		writeSalesOwl();

		try (MockedStatic<MasterDatabaseUtility> master = mockStatic(MasterDatabaseUtility.class);
				MockedConstruction<AddToMasterDB> adders = mockConstruction(AddToMasterDB.class)) {
			InternalUtility.synchronizeEngineMetadata(ENGINE_ID);

			master.verifyNoInteractions();
			assertTrue(adders.constructed().isEmpty());
		}
	}

	@Test
	void synchronizeEngineMetadataSkipsADatabaseWithNoOwlFile() throws IOException {
		writeSalesDatabaseSmss(DATABASE_ENGINE_CLASS);

		try (MockedStatic<MasterDatabaseUtility> master = mockStatic(MasterDatabaseUtility.class);
				MockedConstruction<AddToMasterDB> adders = mockConstruction(AddToMasterDB.class);
				MockedStatic<EngineSyncUtility> caches = mockStatic(EngineSyncUtility.class)) {
			InternalUtility.synchronizeEngineMetadata(ENGINE_ID);

			assertTrue(adders.constructed().isEmpty());
			caches.verifyNoInteractions();
		}
	}

	@Test
	void synchronizeEngineMetadataAddsADatabaseTheLocalMasterDatabaseDoesNotHave() throws IOException {
		Path smssFile = writeSalesDatabaseSmss(DATABASE_ENGINE_CLASS, "OWL\tSales.owl");
		writeSalesOwl();

		try (MockedStatic<MasterDatabaseUtility> master = mockStatic(MasterDatabaseUtility.class);
				MockedConstruction<AddToMasterDB> adders = mockConstruction(AddToMasterDB.class);
				MockedConstruction<DeleteFromMasterDB> removers = mockConstruction(DeleteFromMasterDB.class);
				MockedStatic<EngineSyncUtility> caches = mockStatic(EngineSyncUtility.class)) {
			InternalUtility.synchronizeEngineMetadata(ENGINE_ID);

			verify(adders.constructed().get(0)).registerEngineLocal(eq(smssFile.toString()), any(Properties.class));
			assertTrue(removers.constructed().isEmpty());
			caches.verify(() -> EngineSyncUtility.clearEngineCache(ENGINE_ID));
		}
	}

	@Test
	void synchronizeEngineMetadataReplacesADatabaseWhoseOwlFileChanged() throws IOException {
		Path smssFile = writeSalesDatabaseSmss(DATABASE_ENGINE_CLASS, "OWL\tSales.owl");
		File owl = writeSalesOwl();

		try (MockedStatic<MasterDatabaseUtility> master = mockStatic(MasterDatabaseUtility.class);
				MockedConstruction<AddToMasterDB> adders = mockConstruction(AddToMasterDB.class);
				MockedConstruction<DeleteFromMasterDB> removers = mockConstruction(DeleteFromMasterDB.class);
				MockedStatic<EngineSyncUtility> caches = mockStatic(EngineSyncUtility.class)) {
			master.when(() -> MasterDatabaseUtility.getEngineDate(ENGINE_ID))
					.thenReturn(new Date(owl.lastModified() - 60_000));

			InternalUtility.synchronizeEngineMetadata(ENGINE_ID);

			verify(removers.constructed().get(0)).deleteEngineRDBMS(ENGINE_ID);
			verify(adders.constructed().get(0)).registerEngineLocal(eq(smssFile.toString()), any(Properties.class));
			caches.verify(() -> EngineSyncUtility.clearEngineCache(ENGINE_ID));
		}
	}

	@Test
	void synchronizeEngineMetadataLeavesADatabaseTheLocalMasterDatabaseHasUpToDate() throws IOException {
		writeSalesDatabaseSmss(DATABASE_ENGINE_CLASS, "OWL\tSales.owl");
		File owl = writeSalesOwl();

		try (MockedStatic<MasterDatabaseUtility> master = mockStatic(MasterDatabaseUtility.class);
				MockedConstruction<AddToMasterDB> adders = mockConstruction(AddToMasterDB.class);
				MockedConstruction<DeleteFromMasterDB> removers = mockConstruction(DeleteFromMasterDB.class);
				MockedStatic<EngineSyncUtility> caches = mockStatic(EngineSyncUtility.class)) {
			master.when(() -> MasterDatabaseUtility.getEngineDate(ENGINE_ID)).thenReturn(new Date(owl.lastModified()));

			InternalUtility.synchronizeEngineMetadata(ENGINE_ID);

			assertTrue(adders.constructed().isEmpty());
			assertTrue(removers.constructed().isEmpty());
			caches.verify(() -> EngineSyncUtility.clearEngineCache(ENGINE_ID));
		}
	}

	@Test
	void getEngineDetailsIsNullWithNoSocketServer() {
		assertNull(InternalUtility.getEngineDetails(ENGINE_ID));
	}

	@Test
	void getEngineDetailsReadsTheSmssValuesThroughTheSocketServer() {
		CaseInsensitiveProperties smssProp = new CaseInsensitiveProperties();
		smssProp.setProperty(Constants.ENGINE, ENGINE_ID);
		smssProp.setProperty(Constants.OWL, "Sales.owl");
		SocketServerHandler server = socketServer(smssProp);
		InternalUtility.setLocalProperty("SSH", server);

		Properties details = InternalUtility.getEngineDetails(ENGINE_ID);

		assertSame(smssProp, details);
		assertEquals("Sales.owl", details.getProperty(Constants.OWL));
		assertFalse(Files.exists(this.directory.resolve("engines")));
		ArgumentCaptor<PayloadStruct> requests = ArgumentCaptor.forClass(PayloadStruct.class);
		verify(server, times(2)).writeResponse(requests.capture());
		assertEquals(List.of("getOrigProp", "getOwl"),
				requests.getAllValues().stream().map(request -> request.methodName).toList());
		assertEquals(List.of(ENGINE_ID, ENGINE_ID),
				requests.getAllValues().stream().map(request -> request.objId).toList());
	}

	@Test
	void getEngineDetailsWritesTheOwlOfAnEngineTheSocketLoads() throws IOException {
		CaseInsensitiveProperties smssProp = new CaseInsensitiveProperties();
		smssProp.setProperty(Constants.ENGINE, ENGINE_ID);
		smssProp.setProperty(Constants.OWL, "Sales.owl");
		smssProp.setProperty(Settings.LOAD_DB_ON_SOCKET, "true");
		InternalUtility.setLocalProperty("SSH", socketServer(smssProp));

		Properties details = InternalUtility.getEngineDetails(ENGINE_ID);

		Path owl = Path.of(details.getProperty(Constants.OWL));
		assertTrue(owl.endsWith(Path.of("engines", ENGINE_ID, ENGINE_ID + ".owl")));
		assertEquals(OWL, Files.readString(owl));
	}

	@Test
	void compileJavaCompilesTheJavaFolderIntoTheClassesFolder() throws IOException {
		writeFile("project/java/demo/Greeting.java", "package demo;", "public class Greeting {",
				"\tpublic String text() {", "\t\treturn \"hello\";", "\t}", "}");

		assertEquals(0, InternalUtility.compileJava(this.directory.resolve("project").toString(), ""));

		assertTrue(Files.isRegularFile(this.directory.resolve("project/classes/demo/Greeting.class")));
	}

	@Test
	void compileJavaSkipsTheSourcesInHiddenFolders() throws IOException {
		writeFile("project/java/demo/Greeting.java", "package demo;", "public class Greeting {", "}");
		writeFile("project/java/.backup/Broken.java", "public class Broken {");

		assertEquals(0, InternalUtility.compileJava(this.directory.resolve("project").toString(), ""));

		assertTrue(Files.isRegularFile(this.directory.resolve("project/classes/demo/Greeting.class")));
		assertFalse(Files.exists(this.directory.resolve("project/classes/Broken.class")));
	}

	@Test
	void compileJavaHasNothingToCompileWithoutJavaFiles() throws IOException {
		assertEquals(-1, InternalUtility.compileJava(this.directory.resolve("project").toString(), ""));

		writeFile("project/java/README.md", "Sources go here");
		assertEquals(-1, InternalUtility.compileJava(this.directory.resolve("project").toString(), ""));

		assertFalse(Files.exists(this.directory.resolve("project/classes")));
	}

	@Test
	void compileJavaWritesTheErrorsOfASourceThatDoesNotCompile() throws IOException {
		writeFile("project/java/demo/Broken.java", "package demo;", "public class Broken {", "\tpublic int count() {",
				"\t\treturn \"many\";", "\t}", "}");

		assertEquals(-1, InternalUtility.compileJava(this.directory.resolve("project").toString(), ""));

		String errors = Files.readString(this.directory.resolve("project/classes/compileerror.out"));
		assertTrue(errors.contains("[ERROR]"));
		assertTrue(errors.contains("Broken.java"));
	}

	@Test
	void copyURLtoFileCopiesTheTextAtAUrlLineByLine() throws IOException {
		Path source = writeFile("source.csv", "name,age", "Ada,36");
		Path target = this.directory.resolve("copy.csv");

		InternalUtility.copyURLtoFile(source.toUri().toString(), target.toString());

		assertEquals(List.of("name,age", "Ada,36"), Files.readAllLines(target));
	}

	@Test
	void copyURLtoFileWritesNothingForATextItCannotRead() throws IOException {
		Path target = this.directory.resolve("copy.csv");

		InternalUtility.copyURLtoFile("not a url", target.toString());

		assertEquals(0, Files.size(target));
	}

	@Test
	void setOwnerAndGroupPermissionsRecursivelyGivesTheOwnerAndGroupFullAccess() throws Exception {
		assumeTrue(isUnixLike());
		Path schema = this.directory.resolve("schema");
		Path tables = Files.createDirectories(schema.resolve("tables"));
		Path table = Files.writeString(tables.resolve("table.json"), "{}");
		Files.setPosixFilePermissions(table, PosixFilePermissions.fromString("rw-------"));
		Files.setPosixFilePermissions(tables, PosixFilePermissions.fromString("rwx------"));

		InternalUtility.setOwnerAndGroupPermissionsRecursively(schema.toFile());

		assertEquals(OWNER_AND_GROUP, Files.getPosixFilePermissions(schema));
		assertEquals(OWNER_AND_GROUP, Files.getPosixFilePermissions(tables));
		assertEquals(OWNER_AND_GROUP, Files.getPosixFilePermissions(table));
	}

	@Test
	void setOwnerAndGroupPermissionsRecursivelyRefusesAnythingButAFolder() throws IOException {
		assumeTrue(isUnixLike());
		File file = writeFile("table.json", "{}").toFile();
		File missing = this.directory.resolve("missing").toFile();

		assertThrows(IllegalArgumentException.class,
				() -> InternalUtility.setOwnerAndGroupPermissionsRecursively(null));
		assertThrows(IllegalArgumentException.class,
				() -> InternalUtility.setOwnerAndGroupPermissionsRecursively(missing));
		assertThrows(IllegalArgumentException.class,
				() -> InternalUtility.setOwnerAndGroupPermissionsRecursively(file));
	}

	/**
	 * A DIHelper set up the way the singleton is, but not the singleton, so a test
	 * changes nothing another test reads.
	 */
	private static DIHelper newHelper() throws ReflectiveOperationException {
		Constructor<DIHelper> constructor = DIHelper.class.getDeclaredConstructor();
		constructor.setAccessible(true);
		DIHelper helper = constructor.newInstance();
		helper.setCoreProp(new Properties());
		for (String name : List.of("engineProp", "projectProp")) {
			Field field = DIHelper.class.getDeclaredField(name);
			field.setAccessible(true);
			field.set(helper, new Properties());
		}
		return helper;
	}

	/**
	 * Writes a file under the test's folder, one line per value, creating the
	 * folders it is in.
	 */
	/**
	 * Where the smss file of the user asset project is on this server.
	 */
	/**
	 * Sets whether this server is part of a cluster, which it reads once from its
	 * settings.
	 *
	 * @param inCluster true for a server that is part of a cluster
	 */
	private static void setInCluster(boolean inCluster) throws ReflectiveOperationException {
		// loading the class reads the setting, so it has to be done before the change
		MethodHandles.lookup().ensureInitialized(ClusterUtil.class);
		Field unsafeField = Unsafe.class.getDeclaredField("theUnsafe");
		unsafeField.setAccessible(true);
		Unsafe unsafe = (Unsafe) unsafeField.get(null);
		Field setting = ClusterUtil.class.getDeclaredField("IS_CLUSTER");
		unsafe.putBoolean(unsafe.staticFieldBase(setting), unsafe.staticFieldOffset(setting), inCluster);
	}

	private Path userAssetSmss() {
		return this.directory.resolve(Constants.USER_FOLDER + "/Asset__" + PROJECT_ID + ".smss");
	}

	private Path writeFile(String name, String... lines) throws IOException {
		Path file = this.directory.resolve(name);
		Files.createDirectories(file.getParent());
		return Files.writeString(file, String.join("\n", lines) + "\n");
	}

	/**
	 * Gives an engine a folder and an smss file on disk, and registers it after
	 * another engine, the way this server registers an engine it pulled.
	 */
	private void registerEngineOnDisk() throws IOException {
		writeItemFiles(ENGINE_ID);
		InternalUtility.setEngineSmssPath(ENGINE_ID, this.smss.toString());
		InternalUtility.setEngineIds(OTHER_ENGINE_ID);
		InternalUtility.addEngineId(ENGINE_ID);
	}

	/**
	 * Gives a project a folder and an smss file on disk, and registers it after
	 * another project, the way this server registers a project it pulled.
	 */
	private void registerProjectOnDisk() throws IOException {
		writeItemFiles(PROJECT_ID);
		InternalUtility.setProjectSmssPath(PROJECT_ID, this.smss.toString());
		InternalUtility.setProjectIds(OTHER_PROJECT_ID);
		InternalUtility.addProjectId(PROJECT_ID);
	}

	private void writeItemFiles(String itemId) throws IOException {
		this.folder = Files.createDirectories(this.directory.resolve("items/Sales__" + itemId)).toFile();
		Files.writeString(this.folder.toPath().resolve("router.json"), "{}");
		this.smss = writeFile("items/Sales__" + itemId + ".smss", "ENGINE\t" + itemId).toFile();
	}

	private void assertEngineForgotten() {
		assertNull(InternalUtility.getLoadedEngine(ENGINE_ID));
		assertNull(InternalUtility.getEngineSmssPath(ENGINE_ID));
		assertEquals(OTHER_ENGINE_ID, InternalUtility.getEngineIds());
	}

	private void assertProjectForgotten() {
		assertNull(this.helper.getProjectProperty(PROJECT_ID));
		assertNull(InternalUtility.getProjectSmssPath(PROJECT_ID));
		assertEquals(OTHER_PROJECT_ID, InternalUtility.getProjectIds());
	}

	private void assertItemFilesDeleted() {
		assertFalse(this.folder.exists());
		assertFalse(this.smss.exists());
	}

	/**
	 * Writes the smss of a database named Sales in the database folder, and
	 * registers its path.
	 */
	private Path writeSalesDatabaseSmss(String engineClass, String... moreLines) throws IOException {
		List<String> lines = new ArrayList<>(
				List.of("ENGINE\t" + ENGINE_ID, "ENGINE_ALIAS\tSales", "ENGINE_TYPE\t" + engineClass));
		lines.addAll(List.of(moreLines));
		Path smssFile = writeFile(Constants.DATABASE_FOLDER + "/Sales__" + ENGINE_ID + ".smss",
				lines.toArray(String[]::new));
		InternalUtility.setEngineSmssPath(ENGINE_ID, smssFile.toString());
		return smssFile;
	}

	/** Writes the OWL file of the Sales database in its assets folder. */
	private static File writeSalesOwl() throws IOException {
		Path owl = Path.of(
				EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.DATABASE, ENGINE_ID, "Sales"),
				"Sales.owl");
		Files.createDirectories(owl.getParent());
		return Files.writeString(owl, OWL).toFile();
	}

	private static Properties engineSmss(String engineId, String engineClass) {
		Properties smssProp = new Properties();
		smssProp.setProperty(Constants.ENGINE, engineId);
		smssProp.setProperty(Constants.ENGINE_ALIAS, "Files");
		smssProp.setProperty(Constants.ENGINE_TYPE, engineClass);
		return smssProp;
	}

	private static Properties projectSmss(String projectId, String projectClass) {
		Properties smssProp = new Properties();
		smssProp.setProperty(Constants.PROJECT, projectId);
		smssProp.setProperty(Constants.PROJECT_TYPE, projectClass);
		return smssProp;
	}

	/**
	 * Creates storage engines whose open does nothing, each saying it is a storage
	 * engine.
	 */
	private static MockedConstruction<LocalFileSystemStorageEngine> mockStorageEngines() {
		return mockConstruction(LocalFileSystemStorageEngine.class,
				(engine, context) -> when(engine.getCatalogType()).thenReturn(IEngine.CATALOG_TYPE.STORAGE));
	}

	/**
	 * A socket server that answers a request for an engine's smss values with the
	 * given ones, and a request for its OWL with {@link #OWL}.
	 */
	private static SocketServerHandler socketServer(Properties smssProp) {
		SocketServerHandler server = mock(SocketServerHandler.class);
		when(server.writeResponse(any(PayloadStruct.class))).thenAnswer(invocation -> {
			PayloadStruct request = invocation.getArgument(0);
			PayloadStruct response = new PayloadStruct();
			response.payload = new Object[] { "getOrigProp".equals(request.methodName) ? smssProp : OWL };
			return response;
		});
		return server;
	}

	private static boolean isUnixLike() {
		String osName = System.getProperty("os.name").toLowerCase(Locale.ROOT);
		return osName.contains("nix") || osName.contains("nux") || osName.contains("mac");
	}
}
