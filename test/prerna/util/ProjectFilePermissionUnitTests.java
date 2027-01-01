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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.objectweb.asm.Opcodes;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.auth.access.EngineGrantee;
import prerna.auth.utils.SecurityCachedAccessUtils;
import prerna.engine.impl.pipeline.AgentRunOperation;
import prerna.om.Insight;
import prerna.om.InsightStore;
import prerna.om.ThreadStore;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Who can read and write a file of a project through
 * {@link UploadInputUtility}: the user signed in on the thread, and an agent's
 * run or an app's custom code with the permission the project gives the agent
 * or the app. Each test of custom code loads a class through the project
 * sandbox, as a custom reactor is loaded.
 */
class ProjectFilePermissionUnitTests {

	private static final String PROJECT = "project-1";
	private static final String AGENT = "agent-1";
	private static final String APP = "app-1";
	private static final String FILE = "data/sales.csv";
	private static final boolean READS = false;
	private static final boolean WRITES = true;

	@TempDir
	Path classes;
	@TempDir
	Path projectFolder;

	private Path sales;
	private Insight insight;
	private final User user = new User();
	private MockedStatic<SecurityCachedAccessUtils> access;
	private final List<MockedStatic<?>> mocks = new ArrayList<>();

	@BeforeEach
	void aProjectTheUserCannotView() throws Exception {
		Path assets = this.projectFolder.resolve("version/assets");
		this.sales = Files.createDirectories(assets.resolve("data")).resolve("sales.csv");
		Files.writeString(this.sales, "id");

		IProject project = mock(IProject.class);
		when(project.getProjectId()).thenReturn(PROJECT);
		when(project.getProjectName()).thenReturn("Sales");
		opened(mockStatic(Utility.class, call -> switch (call.getMethod().getName()) {
		case "getDIHelperProperty" -> null;
		case "getProject" -> project;
		default -> call.callRealMethod();
		}));
		opened(mockStatic(AssetUtility.class,
				call -> "getProjectAppRootFolder".equals(call.getMethod().getName()) ? this.projectFolder.toString()
						: call.callRealMethod()));
		opened(mockStatic(EngineUtility.class))
				.when(() -> EngineUtility.getSpecificEngineAssetsFolder(any(), eq(PROJECT), any()))
				.thenReturn(assets.toString());
		this.access = opened(mockStatic(SecurityCachedAccessUtils.class));
		this.access.when(SecurityCachedAccessUtils::isSecurityDatabaseLoaded).thenReturn(true);

		this.insight = mock(Insight.class);
		when(this.insight.getUser()).thenReturn(this.user);
		ThreadStore.setUser(this.user);
		SandboxProbe.heldObject = this.insight;
	}

	@AfterEach
	void clear() {
		this.mocks.reversed().forEach(MockedStatic::close);
		ThreadStore.remove();
		SandboxProbe.heldObject = null;
	}

	@Test
	void anAgentReadsAProjectThatGivesItReadPermission() throws Exception {
		projectGives(AGENT, AccessPermissionEnum.READ_ONLY);

		assertRefused(() -> filePath(READS));
		try (AgentRunOperation run = AgentRunOperation.begin(AGENT)) {
			assertIsTheFile(filePath(READS));
		}
	}

	@Test
	void anAgentNeedsEditPermissionToWrite() throws Exception {
		try (AgentRunOperation run = AgentRunOperation.begin(AGENT)) {
			projectGives(AGENT, AccessPermissionEnum.READ_ONLY);
			assertRefused(() -> filePath(WRITES));

			projectGives(AGENT, AccessPermissionEnum.EDIT);
			assertIsTheFile(filePath(WRITES));
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = { READS, WRITES })
	void anAgentTheProjectGivesNothingIsRefused(boolean writes) {
		projectGives("agent-2", AccessPermissionEnum.EDIT);

		try (AgentRunOperation run = AgentRunOperation.begin(AGENT)) {
			assertRefused(() -> filePath(writes));
		}
	}

	@Test
	void customCodeReadsAProjectThatGivesItsAppReadPermission() throws Throwable {
		assertRefused(() -> filePathFromCustomCodeOf(APP, READS));

		projectGives(APP, AccessPermissionEnum.READ_ONLY);
		assertIsTheFile(filePathFromCustomCodeOf(APP, READS));
	}

	@Test
	void customCodeNeedsEditPermissionToWrite() throws Throwable {
		projectGives(APP, AccessPermissionEnum.READ_ONLY);
		assertRefused(() -> filePathFromCustomCodeOf(APP, WRITES));

		projectGives(APP, AccessPermissionEnum.EDIT);
		assertIsTheFile(filePathFromCustomCodeOf(APP, WRITES));
	}

	@ParameterizedTest
	@ValueSource(booleans = { READS, WRITES })
	void customCodeReadsAndWritesItsOwnProject(boolean writes) throws Throwable {
		assertIsTheFile(filePathFromCustomCodeOf(PROJECT, writes));
	}

	@Test
	void customCodeInsideAnAgentsRunDoesNotUseTheAgentsPermission() {
		projectGives(AGENT, AccessPermissionEnum.EDIT);

		try (AgentRunOperation run = AgentRunOperation.begin(AGENT)) {
			assertRefused(() -> filePathFromCustomCodeOf(APP, READS));
		}
	}

	@Test
	void customCodeWithNoSignedInUserIsRefused() {
		projectGives(APP, AccessPermissionEnum.EDIT);
		ThreadStore.remove();

		assertRefused(() -> filePathFromCustomCodeOf(APP, READS));
	}

	@Test
	void aPlatformReactorThatCustomCodeRunsIsCheckedAsTheUser() throws Exception {
		projectGives(APP, AccessPermissionEnum.EDIT);
		Runnable runsAReactor = () -> new ReadsAProjectFile(this.insight).execute();
		SandboxProbe.heldObject = runsAReactor;
		Class<?> customCode = SandboxProbe.load(this.classes, new SandboxProbe().method("run", mv -> {
			mv.visitFieldInsn(Opcodes.GETSTATIC, "prerna/util/SandboxProbe", "heldObject", "Ljava/lang/Object;");
			mv.visitTypeInsn(Opcodes.CHECKCAST, "java/lang/Runnable");
			mv.visitMethodInsn(Opcodes.INVOKEINTERFACE, "java/lang/Runnable", "run", "()V", true);
			mv.visitInsn(Opcodes.ACONST_NULL);
		}).bytes(), APP);

		assertRefused(() -> SandboxProbe.run(customCode, "run"));
	}

	@Test
	void aUserReadsAProjectTheyCanViewAndNeedsEditPermissionToWrite() throws Exception {
		userHolds(this.user, AccessPermissionEnum.READ_ONLY);
		assertIsTheFile(filePath(READS));
		assertRefused(() -> filePath(WRITES));

		userHolds(this.user, AccessPermissionEnum.EDIT);
		assertIsTheFile(filePath(WRITES));
	}

	@Test
	void theUserIsTheOneSignedInOnTheThreadAndNotTheOneOfTheInsight() {
		User someoneElse = new User();
		userHolds(someoneElse, AccessPermissionEnum.OWNER);
		when(this.insight.getUser()).thenReturn(someoneElse);

		assertRefused(() -> filePath(READS));
		assertRefused(() -> filePathFromCustomCodeOf(APP, READS));
	}

	@Test
	void aPooledThreadReadsForTheUserOfTheInsightItNames() throws Exception {
		userHolds(this.user, AccessPermissionEnum.READ_ONLY);
		ThreadStore.remove();
		assertRefused(() -> filePath(READS));

		when(this.insight.getInsightId()).thenReturn("insight-1");
		InsightStore.getInstance().put(this.insight);
		ThreadStore.setInsightId("insight-1");
		try {
			assertIsTheFile(filePath(READS));
			assertRefused(() -> filePathFromCustomCodeOf(APP, READS));
		} finally {
			InsightStore.getInstance().remove("insight-1");
		}
	}

	@Test
	void theJavaWorkerReadsAProjectTheServerGaveItWithoutASecurityDatabase() throws Throwable {
		this.access.when(SecurityCachedAccessUtils::isSecurityDatabaseLoaded).thenReturn(false);

		assertIsTheFile(filePathFromCustomCodeOf(PROJECT, READS));
		this.access.verify(() -> SecurityCachedAccessUtils.getUserPermission(any(), anyString(), anyBoolean()),
				never());
	}

	/** Gives a user a permission of their own on the project. */
	private void userHolds(User holder, AccessPermissionEnum level) {
		this.access.when(() -> SecurityCachedAccessUtils.getUserPermission(holder, PROJECT, true)).thenReturn(level);
	}

	/** Gives an app or an agent a permission of its own on the project. */
	private void projectGives(String grantee, AccessPermissionEnum level) {
		this.access.when(
				() -> SecurityCachedAccessUtils.getDelegatedPermission(EngineGrantee.ofProject(grantee), PROJECT, true))
				.thenReturn(level);
	}

	/** Finds the file as a reactor of the platform does. */
	private String filePath(boolean writes) {
		return UploadInputUtility.getFilePath(this.insight, FILE, PROJECT, writes);
	}

	/** Finds the file as a custom reactor of an app does. */
	private Object filePathFromCustomCodeOf(String appId, boolean writes) throws Throwable {
		Class<?> customCode = SandboxProbe.load(this.classes, new SandboxProbe().method("run", mv -> {
			mv.visitFieldInsn(Opcodes.GETSTATIC, "prerna/util/SandboxProbe", "heldObject", "Ljava/lang/Object;");
			mv.visitTypeInsn(Opcodes.CHECKCAST, "prerna/om/Insight");
			mv.visitLdcInsn(FILE);
			mv.visitLdcInsn(PROJECT);
			mv.visitInsn(writes ? Opcodes.ICONST_1 : Opcodes.ICONST_0);
			mv.visitMethodInsn(Opcodes.INVOKESTATIC, "prerna/util/UploadInputUtility", "getFilePath",
					"(Lprerna/om/Insight;Ljava/lang/String;Ljava/lang/String;Z)Ljava/lang/String;", false);
		}).bytes(), appId);
		return SandboxProbe.run(customCode, "run");
	}

	private void assertIsTheFile(Object path) throws Exception {
		assertEquals(this.sales.toRealPath(), Path.of((String) path).toRealPath());
	}

	private static void assertRefused(Executable call) {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, call);
		assertEquals("User does not have permission for this project", refused.getMessage());
	}

	/** Keeps a static mock to close after the test. */
	private <T> MockedStatic<T> opened(MockedStatic<T> mock) {
		this.mocks.add(mock);
		return mock;
	}

	/** A reactor of the platform that reads a file of the project. */
	private static final class ReadsAProjectFile extends AbstractReactor {

		private ReadsAProjectFile(Insight insight) {
			setInsight(insight);
		}

		@Override
		public NounMetadata execute() {
			return new NounMetadata(UploadInputUtility.getFilePath(this.insight, FILE, PROJECT, READS),
					PixelDataType.CONST_STRING);
		}

	}

}
