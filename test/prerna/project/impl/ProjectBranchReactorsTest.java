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
package prerna.project.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.commons.io.FileUtils;
import org.eclipse.jgit.api.Git;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.reactor.IReactor;
import prerna.reactor.ProjectCustomReactorCompilator;
import prerna.reactor.project.CompileAppReactorsReactor;
import prerna.reactor.project.git.ProjectGitTarget;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Utility;
import prerna.util.git.GitBranchWorkspace;
import prerna.util.git.ProjectSpace;

/** Custom Java reactors on a branch that is not the app's default. */
class ProjectBranchReactorsTest {

	private static final String BRANCH = "feature/java";
	private static final String JAVA_FILE = "assets/java/src/reactors/HelloReactor.java";

	@TempDir
	Path temp;

	private File main;
	private IProject project;
	private ProjectBranchReactors reactors;
	private boolean canEdit = true;
	private MockedStatic<Utility> utility;
	private MockedStatic<AssetUtility> assets;
	private MockedStatic<SecurityProjectUtils> security;

	@BeforeEach
	void setUp() throws Exception {
		this.main = this.temp.resolve("app_root/version").toFile();
		Git.init().setDirectory(this.main).setInitialBranch("main").call().close();
		write(this.main, JAVA_FILE, hello("live"));
		commit(this.main);
		GitBranchWorkspace.createBranch(this.main, BRANCH, "HEAD");

		this.project = mock(IProject.class);
		when(this.project.getProjectId()).thenReturn("p1");
		when(this.project.getProjectName()).thenReturn("app");
		when(this.project.getEngineName()).thenReturn("app");
		this.utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
		this.utility.when(() -> Utility.getProject("p1")).thenReturn(this.project);
		this.utility.when(() -> Utility.getDIHelperProperty(anyString())).thenReturn(null);
		this.assets = mockStatic(AssetUtility.class);
		this.assets.when(() -> AssetUtility.getProjectAppRootFolder("app", "p1"))
				.thenReturn(this.temp.resolve("app_root").toString());
		this.assets.when(() -> AssetUtility.getProjectVersionFolder("app", "p1")).thenReturn(this.main.toString());
		this.security = mockStatic(SecurityProjectUtils.class);
		this.security.when(() -> SecurityProjectUtils.userCanViewProject(any(), anyString())).thenReturn(true);
		this.security.when(() -> SecurityProjectUtils.userCanEditProject(any(), anyString()))
				.thenAnswer(call -> this.canEdit);
		this.reactors = new ProjectBranchReactors(this.project, BRANCH, () -> System.getProperty("java.class.path"));
	}

	@AfterEach
	void tearDown() {
		this.reactors.close();
		this.security.close();
		this.assets.close();
		this.utility.close();
		ProjectCustomReactorCompilator.reset("p1");
	}

	@Test
	void aBranchRunsItsOwnJavaAndABuildIsNoChangeToCommit() throws Exception {
		assertEquals("live", run("Hello"));
		File branch = branchFolder();
		write(branch, JAVA_FILE, hello("draft"));
		assertEquals("live", run("Hello"), "saved Java waits for a compile, as it does in the live app");

		this.reactors.compile();

		assertEquals("draft", run("Hello"));
		assertEquals(Set.of("HELLO"), this.reactors.names());
		assertNull(this.reactors.newReactor("Other"));
		assertFalse(new File(this.main, "assets/classes").exists(), "the live app is not built");
		commit(branch);
		assertFalse(GitBranchWorkspace.hasUncommittedChanges(branch));
	}

	@Test
	void aCompileErrorIsReportedAndTheReactorIsGone() throws Exception {
		assertEquals("live", run("Hello"));
		write(branchFolder(), JAVA_FILE, hello("draft").replace("return", "retur"));

		String output = this.reactors.compile();

		assertTrue(output.contains("[ERROR]") && output.contains("HelloReactor.java"), output);
		assertNull(this.reactors.newReactor("Hello"));
	}

	@Test
	void aBranchWithoutJavaHasNoReactors() throws Exception {
		this.reactors.names();
		FileUtils.deleteDirectory(new File(branchFolder(), "assets/java"));

		assertNull(this.reactors.compile());
		assertTrue(this.reactors.names().isEmpty());
	}

	@Test
	void aRemovedBranchFolderIsBuiltAgain() throws Exception {
		assertEquals("live", run("Hello"));
		File branch = branchFolder();
		write(branch, JAVA_FILE, hello("draft"));
		commit(branch);
		GitBranchWorkspace.publishBack(this.main, branch, BRANCH);

		FileUtils.deleteDirectory(branch.getParentFile());

		assertEquals("draft", run("Hello"));
	}

	@Test
	void anOpenBranchNeverFallsBackToTheLiveReactor() {
		IReactor live = mock(IReactor.class);
		IReactor draft = mock(IReactor.class);
		when(this.project.getReactor("Hello")).thenReturn(live);
		when(this.project.getReactor("OnlyLive")).thenReturn(live);
		when(this.project.getBranchReactor("Hello", BRANCH)).thenReturn(draft);
		Insight insight = new Insight();
		insight.setProjectId("p1");
		insight.setContextProjectId("p1");
		assertEquals(live, insight.getReactor("Hello"));

		insight.setContextProjectBranch(BRANCH);

		assertEquals(draft, insight.getReactor("Hello"));
		assertNull(insight.getReactor("OnlyLive"));
	}

	@Test
	void compilingWithABranchOpenLeavesTheLiveAppAlone() {
		when(this.project.compileBranchReactors(BRANCH)).thenReturn("branch output");
		Insight insight = new Insight();
		insight.setProjectId("p1");
		insight.setContextProjectId("p1");
		insight.setContextProjectBranch(BRANCH);

		assertTrue(compile(insight, null, false).contains("branch output"));
		assertTrue(compile(new Insight(), "p1::" + BRANCH, false).contains("branch output"));

		assertTrue(assertThrows(IllegalArgumentException.class, () -> compile(insight, null, true)).getMessage()
				.contains("cannot be published"));
		this.canEdit = false;
		assertThrows(IllegalArgumentException.class, () -> compile(new Insight(), "p1::" + BRANCH, false));
		verify(this.project, never()).compileReactors();
		verify(this.project, never()).clearClassCache();
	}

	@Test
	void aNewDefaultBranchIsCompiledAndItsErrorsAreReturned() throws Exception {
		when(this.project.getCompileOutput()).thenReturn("[ERROR] broken");
		assertEquals(Map.of(), ProjectGitTarget.INSTANCE.afterCheckout("p1", "main"));
		verify(this.project).clearClassCache();
		verify(this.project).compileReactors();

		ProjectCustomReactorCompilator.setFailed("p1");
		assertEquals(Map.of("compileErrors", "[ERROR] broken"),
				ProjectGitTarget.INSTANCE.afterCheckout("p1", "main"));

		// classes built from the previous branch are not loaded for one without Java
		write(this.main, "assets/classes/compileerror.out", "");
		FileUtils.deleteDirectory(new File(this.main, "assets/java"));
		ProjectGitTarget.INSTANCE.afterCheckout("p1", "main");
		assertFalse(new File(this.main, "assets/classes").exists());
	}

	@Test
	void aCommittedBuildDoesNotBlockChangingTheDefaultBranch() throws Exception {
		String built = "assets/classes/reactors/HelloReactor.class";
		String output = "assets/classes/compileerror.out";
		write(this.main, built, "main build");
		write(this.main, output, "");
		commit(this.main);
		File branch = branchFolder();
		write(branch, built, "branch build");
		write(branch, "assets/classes/reactors/New.class", "branch build");
		write(branch, output, "");
		commit(branch);
		GitBranchWorkspace.publishBack(this.main, branch, BRANCH);
		write(this.main, built, "built again");
		write(this.main, "assets/classes/reactors/New.class", "built again");

		new ProjectSpace("p1", BRANCH).prepareToBecomeDefault();
		try (Git git = Git.open(this.main)) {
			git.checkout().setName(BRANCH).call();
		}

		assertEquals(BRANCH, GitBranchWorkspace.currentBranch(this.main));
	}

	@Test
	void theDefaultBranchIsReadFromHeadWithAndWithoutABranch() throws Exception {
		assertEquals("main", GitBranchWorkspace.currentBranch(this.main));
		try (Git git = Git.open(this.main)) {
			git.checkout().setName(BRANCH).call();
			assertEquals(BRANCH, GitBranchWorkspace.currentBranch(this.main));
			String commit = git.getRepository().resolve("HEAD").getName();
			git.checkout().setName(commit).call();
			assertEquals(commit, GitBranchWorkspace.currentBranch(this.main));
		}
	}

	private String run(String name) {
		IReactor reactor = this.reactors.newReactor(name);
		assertNotNull(reactor);
		return reactor.execute().getValue().toString();
	}

	private static List<?> compile(Insight insight, String id, boolean release) {
		insight.setUser(mock(User.class));
		CompileAppReactorsReactor reactor = new CompileAppReactorsReactor();
		reactor.setInsight(insight);
		reactor.setNounStore(new NounStore("all"));
		if (id != null) {
			reactor.getNounStore().makeNoun("project").addLiteral(id);
		}
		reactor.getNounStore().makeNoun("release").addLiteral(String.valueOf(release));
		NounMetadata result = reactor.execute();
		return (List<?>) result.getValue();
	}

	private File branchFolder() {
		return new File(new ProjectSpace("p1", BRANCH).versionFolder());
	}

	private static String hello(String word) {
		return """
				package reactors;

				public class HelloReactor extends prerna.reactor.AbstractReactor {
					@Override
					public prerna.sablecc2.om.nounmeta.NounMetadata execute() {
						return new prerna.sablecc2.om.nounmeta.NounMetadata("%s",
								prerna.sablecc2.om.PixelDataType.CONST_STRING);
					}
				}
				""".formatted(word);
	}

	private static void write(File folder, String path, String text) throws Exception {
		Path file = new File(folder, path).toPath();
		Files.createDirectories(file.getParent());
		Files.writeString(file, text);
	}

	private static void commit(File folder) throws Exception {
		try (Git git = Git.open(folder)) {
			git.add().addFilepattern(".").call();
			git.commit().setMessage("change").setAuthor("a", "a@example.com").setCommitter("a", "a@example.com")
					.setSign(false).call();
		}
	}
}
