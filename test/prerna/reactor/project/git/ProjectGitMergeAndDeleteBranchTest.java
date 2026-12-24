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
package prerna.reactor.project.git;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.revwalk.RevCommit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityExternalConnectorsUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.util.AssetUtility;
import prerna.util.Utility;
import prerna.util.git.GitBranchWorkspace;
import prerna.util.git.ProjectSpace;

/** Merging a branch into an app's live folder, and deleting one. */
class ProjectGitMergeAndDeleteBranchTest {

	private static final String CODE = "assets/py/smss_driver.py";
	private static final String PAGE = "assets/portals/index.html";
	private static final String SETTINGS = "assets/.admin/social.properties";
	private static final String LOOK = "feature/look";
	private static final String LINES = "one\ntwo\nthree\nfour\nfive\n";

	@TempDir
	Path temp;

	private File main;
	private Insight insight;
	private IProject project;
	private MockedStatic<Utility> utility;
	private MockedStatic<AssetUtility> assets;
	private MockedStatic<SecurityProjectUtils> security;
	private MockedStatic<ClusterUtil> cluster;
	private MockedStatic<SecurityExternalConnectorsUtils> connectors;

	@BeforeEach
	void setUp() throws Exception {
		this.main = this.temp.resolve("app_root/version").toFile();
		Git.init().setDirectory(this.main).setInitialBranch("main").call().close();
		write(this.main, CODE, LINES);
		write(this.main, PAGE, "page");
		write(this.main, SETTINGS, "# template");
		commit(this.main, "first");
		GitBranchWorkspace.createBranch(this.main, LOOK, "HEAD");

		this.project = mock(IProject.class);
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
		this.security.when(() -> SecurityProjectUtils.userCanEditProject(any(), anyString())).thenReturn(true);
		this.cluster = mockStatic(ClusterUtil.class);
		this.connectors = mockStatic(SecurityExternalConnectorsUtils.class);
		this.connectors.when(() -> SecurityExternalConnectorsUtils.getGitHubProjectLink("p1")).thenReturn(null);

		AccessToken token = new AccessToken();
		token.setProvider(AuthProvider.NATIVE);
		token.setId("dana");
		token.setName("Dana");
		token.setEmail("dana@example.com");
		User user = new User();
		user.setAccessToken(token);
		this.insight = mock(Insight.class);
		when(this.insight.getUser()).thenReturn(user);
	}

	@AfterEach
	void tearDown() {
		this.connectors.close();
		this.cluster.close();
		this.security.close();
		this.assets.close();
		this.utility.close();
	}

	@Test
	void bothSidesOfAMergeAreKeptAndTheJavaIsLoaded() throws Exception {
		write(work(), CODE, LINES.replace("one", "one on the branch"));
		write(this.main, CODE, LINES.replace("five", "five on main"));

		Map<String, Object> result = merge(LOOK, false);

		assertEquals(true, result.get("changed"));
		assertEquals("main", result.get("into"));
		assertNull(result.get("needsBuild"));
		assertEquals("one on the branch\ntwo\nthree\nfour\nfive on main\n", read(this.main, CODE));
		RevCommit commit = tip("main");
		assertEquals(result.get("head"), commit.name());
		assertEquals("Merge branch 'feature/look' into main", commit.getFullMessage());
		assertEquals(2, commit.getParentCount());
		assertEquals("Dana", commit.getAuthorIdent().getName());
		assertEquals("main", GitBranchWorkspace.currentBranch(this.main));
		assertFalse(GitBranchWorkspace.hasUncommittedChanges(this.main));
		verify(this.project).compileReactors();
		this.cluster.verify(() -> ClusterUtil.pushProject("p1"));

		assertEquals(false, merge(LOOK, false).get("changed"));
		verify(this.project, times(1)).compileReactors();
	}

	@Test
	void aClashChangesNothingUntilThePersonChooses() throws Exception {
		write(work(), CODE, LINES.replace("one", "branch").replace("five", "five on the branch"));
		write(this.main, CODE, LINES.replace("one", "main"));
		write(this.main, SETTINGS, "secret=1");

		Map<String, Object> clash = merge(LOOK, false);

		assertEquals(false, clash.get("success"));
		assertEquals(List.of(CODE), clash.get("conflicts"));
		assertEquals(LINES.replace("one", "main"), read(this.main, CODE));
		assertEquals("secret=1", read(this.main, SETTINGS));
		verify(this.project, never()).compileReactors();
		this.cluster.verify(() -> ClusterUtil.pushProject("p1"), never());

		assertEquals(true, merge(LOOK, true).get("changed"));
		assertEquals(LINES.replace("one", "branch").replace("five", "five on the branch"), read(this.main, CODE));
		assertEquals("secret=1", read(this.main, SETTINGS));
	}

	@Test
	void aFileDeletedOnOneSideAndChangedOnTheOtherIsAClashToo() throws Exception {
		assertTrue(new File(work(), CODE).delete());
		write(work(), "assets/py/kept.py", "kept");
		write(this.main, CODE, "changed");

		assertEquals(List.of(CODE), merge(LOOK, false).get("conflicts"));
		assertEquals("changed", read(this.main, CODE));
		assertEquals(true, merge(LOOK, true).get("changed"));
		assertFalse(new File(this.main, CODE).exists());
		assertEquals("kept", read(this.main, "assets/py/kept.py"));
	}

	@Test
	void pagesBuiltOnBothSidesAreNoClashButNeedABuild() throws Exception {
		write(this.main, "assets/client/package.json", "{}");
		write(work(), PAGE, "built on the branch");
		write(this.main, PAGE, "built on main");

		Map<String, Object> result = merge(LOOK, false);

		assertEquals(true, result.get("changed"));
		assertEquals(true, result.get("needsBuild"));
		assertEquals("built on the branch", read(this.main, PAGE));
	}

	@Test
	void uncommittedSettingsThatTheMergeWouldReplaceStopIt() throws Exception {
		write(work(), SETTINGS, "from the branch");
		commit(work(), "settings");
		write(this.main, SETTINGS, "secret=1");

		SemossPixelException refused = assertThrows(SemossPixelException.class, () -> merge(LOOK, false));

		assertTrue(refused.getMessage().contains("not committed: " + SETTINGS + ". Commit or"), refused.getMessage());
		assertEquals("secret=1", read(this.main, SETTINGS));
	}

	@Test
	void anAppLinkedToGitHubMergesThere() throws Exception {
		this.connectors.when(() -> SecurityExternalConnectorsUtils.getGitHubProjectLink("p1"))
				.thenReturn(Map.of("repoFullName", "team/app"));
		write(work(), PAGE, "look");
		SemossPixelException refused = assertThrows(SemossPixelException.class, () -> merge(LOOK, false));
		assertTrue(refused.getMessage().contains("merged on GitHub"), refused.getMessage());
		assertEquals("page", read(this.main, PAGE));
	}

	@Test
	void aBranchWithItsOwnWorkIsOnlyDeletedOnPurpose() throws Exception {
		write(work(), PAGE, "committed");
		commit(work(), "look");
		write(work(), "assets/new.js", "not committed");

		Map<String, Object> kept = delete(LOOK, false);

		assertEquals(false, kept.get("success"));
		assertEquals(1, kept.get("commits"));
		assertEquals(Set.of("assets/new.js"), kept.get("files"));
		assertTrue(GitBranchWorkspace.hasBranch(this.main, LOOK));
		assertEquals("not committed", read(work(), "assets/new.js"));

		File folder = work().getParentFile();
		RevCommit last = tip(LOOK);
		assertEquals(last.name(), delete(LOOK, true).get("head"));
		assertFalse(GitBranchWorkspace.hasBranch(this.main, LOOK));
		assertFalse(folder.exists());
		assertEquals("page", read(this.main, PAGE));

		// the same name starts clean, and the old commit can be brought back
		GitBranchWorkspace.createBranch(this.main, LOOK, "HEAD");
		assertEquals("page", read(work(), PAGE));
		GitBranchWorkspace.createBranch(this.main, "restored", last.name());
		assertEquals("committed", read(new File(new ProjectSpace("p1", "restored").versionFolder()), PAGE));
	}

	@Test
	void aMergedBranchIsDeletedWithoutAsking() throws Exception {
		write(work(), PAGE, "look");
		merge(LOOK, false);
		assertEquals(true, delete(LOOK, false).get("success"));
		assertEquals("look", read(this.main, PAGE));
	}

	@Test
	void theDefaultBranchAndMissingOnesAreRefused() {
		for (String branch : List.of("main", "no/such", "../out")) {
			assertThrows(SemossPixelException.class, () -> merge(branch, true), branch);
			assertThrows(SemossPixelException.class, () -> delete(branch, true), branch);
		}
	}

	@Test
	void onlyEditorsMergeAndDelete() throws Exception {
		write(work(), PAGE, "look");
		this.security.when(() -> SecurityProjectUtils.userCanEditProject(any(), anyString())).thenReturn(false);
		assertThrows(SemossPixelException.class, () -> merge(LOOK, true));
		assertThrows(SemossPixelException.class, () -> delete(LOOK, true));
		assertTrue(GitBranchWorkspace.hasBranch(this.main, LOOK));
		assertEquals("page", read(this.main, PAGE));
	}

	private Map<String, Object> merge(String branch, boolean useBranch) {
		return run(new ProjectGitMergeBranchReactor(), branch, "useBranch", useBranch);
	}

	private Map<String, Object> delete(String branch, boolean force) {
		return run(new ProjectGitDeleteBranchReactor(), branch, "force", force);
	}

	@SuppressWarnings("unchecked")
	private Map<String, Object> run(AbstractReactor reactor, String branch, String flag, boolean value) {
		reactor.setInsight(this.insight);
		reactor.setNounStore(new NounStore("all"));
		reactor.getNounStore().makeNoun("project").addLiteral("p1");
		reactor.getNounStore().makeNoun("branch").addLiteral(branch);
		reactor.getNounStore().makeNoun(flag).addBoolean(value);
		return (Map<String, Object>) reactor.execute().getValue();
	}

	private static File work() {
		return new File(new ProjectSpace("p1", LOOK).versionFolder());
	}

	private RevCommit tip(String branch) throws Exception {
		try (Git git = Git.open(this.main)) {
			return git.getRepository().parseCommit(git.getRepository().resolve("refs/heads/" + branch));
		}
	}

	private static void write(File folder, String path, String text) throws Exception {
		Path file = folder.toPath().resolve(path);
		Files.createDirectories(file.getParent());
		Files.writeString(file, text);
	}

	private static String read(File folder, String path) throws Exception {
		return Files.readString(folder.toPath().resolve(path));
	}

	private static void commit(File folder, String message) throws Exception {
		try (Git git = Git.open(folder)) {
			git.add().addFilepattern(".").call();
			git.commit().setMessage(message).setAuthor("a", "a@example.com").setSign(false).call();
		}
	}
}
