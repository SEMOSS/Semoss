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
import static org.mockito.Mockito.clearInvocations;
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

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.transport.UsernamePasswordCredentialsProvider;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.io.connector.github.GitHubProjectSync;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.util.AssetUtility;
import prerna.util.Utility;
import prerna.util.git.GitBranchWorkspace;
import prerna.util.git.GitRemoteSync;
import prerna.util.git.ProjectSpace;

/** An app linked to a Git server, which is a bare repository on disk here. */
class ProjectGitRemoteTest {

	private static final String PAGE = "assets/portals/index.html";
	private static final String LOOK = "feature/look";

	@TempDir
	Path temp;

	private File main;
	private File server;
	private File laptop;
	private User user;
	private IProject project;
	private ProjectGitRemote remote;
	private MockedStatic<Utility> utility;
	private MockedStatic<AssetUtility> assets;
	private MockedStatic<SecurityProjectUtils> security;
	private MockedStatic<ClusterUtil> cluster;

	@BeforeEach
	void setUp() throws Exception {
		this.main = this.temp.resolve("app_root/version").toFile();
		this.server = this.temp.resolve("server.git").toFile();
		this.laptop = this.temp.resolve("laptop").toFile();
		Git.init().setDirectory(this.main).setInitialBranch("main").call().close();
		Git.init().setDirectory(this.server).setBare(true).setInitialBranch("main").call().close();
		write(this.main, PAGE, "one");
		write(this.main, "assets/client/main.js", "source");
		commit(this.main, "first");
		GitBranchWorkspace.createBranch(this.main, LOOK, "HEAD");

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
		this.cluster = mockStatic(ClusterUtil.class);

		AccessToken token = new AccessToken();
		token.setProvider(AuthProvider.NATIVE);
		token.setId("dana");
		token.setName("Dana");
		token.setEmail("dana@example.com");
		this.user = new User();
		this.user.setAccessToken(token);
		this.remote = remote(null, null);
		this.remote.push(this.user, space(null), null);
		Git.cloneRepository().setURI(this.server.toURI().toString()).setDirectory(this.laptop).call().close();
	}

	@AfterEach
	void tearDown() {
		this.cluster.close();
		this.security.close();
		this.assets.close();
		this.utility.close();
	}

	@Test
	void theOpenBranchIsPushedUnderTheNameOfThePersonWhoChangedIt() throws Exception {
		write(work(), PAGE, "new look");
		write(work(), "assets/portals/extra.js", "extra");
		assertTrue(new File(work(), "assets/client/main.js").delete());

		Map<String, Object> result = this.remote.push(this.user, space(LOOK), "A new look");

		assertEquals(LOOK, result.get("branch"));
		assertEquals(true, result.get("changed"));
		assertEquals("new look", onServer(LOOK, PAGE));
		assertEquals("extra", onServer(LOOK, "assets/portals/extra.js"));
		assertNull(onServer(LOOK, "assets/client/main.js"));
		assertEquals("one", onServer("main", PAGE));
		RevCommit commit = tip(this.server, LOOK);
		assertEquals("A new look", commit.getFullMessage());
		assertEquals("dana@example.com", commit.getAuthorIdent().getEmailAddress());
		assertEquals("Dana", commit.getAuthorIdent().getName());
		assertEquals(commit, tip(this.main, LOOK));
		assertEquals("one", read(this.main, PAGE));
		assertEquals(false, this.remote.push(this.user, space(LOOK), null).get("changed"));
	}

	@Test
	void settingsAndBuiltClassesAreNeverPushed() throws Exception {
		write(this.main, "assets/.admin/settings.json", "secret");
		write(this.main, "assets/classes/Hello.class", "built");
		write(this.main, PAGE, "two");
		this.remote.push(this.user, space(null), null);

		assertEquals("two", onServer("main", PAGE));
		assertNull(onServer("main", "assets/.admin/settings.json"));
		assertNull(onServer("main", "assets/classes/Hello.class"));

		commit(this.main, "everything");
		SemossPixelException refused = assertThrows(SemossPixelException.class,
				() -> this.remote.push(this.user, space(null), null));
		assertTrue(refused.getMessage().contains("assets/.admin/settings.json"), refused.getMessage());
		assertNull(onServer("main", "assets/.admin/settings.json"));

		// taken out again, but still in the history that would be sent
		assertTrue(new File(this.main, "assets/.admin/settings.json").delete());
		commitAll(this.main, "removed");
		assertThrows(SemossPixelException.class, () -> this.remote.push(this.user, space(null), null));
	}

	@Test
	void theSettingsTemplateEveryAppStartsWithDoesNotBlockAPush() throws Exception {
		write(this.main, "assets/.admin/social.properties", "# google_login\n\n#secret=\n");
		commit(this.main, "template");
		assertEquals(true, this.remote.push(this.user, space(null), null).get("changed"));
	}

	@Test
	void theAddressAndSignInAreNotLeftInTheRepository() throws Exception {
		String config = read(this.main, ".git/config");
		assertFalse(config.contains("s3cret"), config);
	}

	@Test
	void newerCommitsOnTheServerArePulledBeforeAPush() throws Exception {
		fromLaptop("main", "assets/portals/other.js", "from the laptop");
		write(this.main, PAGE, "from the app");

		SemossPixelException refused = assertThrows(SemossPixelException.class,
				() -> this.remote.push(this.user, space(null), null));
		assertTrue(refused.getMessage().contains("Pull them first"), refused.getMessage());
		Map<String, Object> status = this.remote.status(space(null));
		assertEquals(1, status.get("ahead"));
		assertEquals(1, status.get("behind"));

		assertEquals(true, this.remote.pull(this.user, space(null)).get("changed"));
		assertEquals("from the laptop", read(this.main, "assets/portals/other.js"));
		assertEquals("from the app", read(this.main, PAGE));
		assertEquals(2, tip(this.main, "main").getParentCount());
		assertEquals("Dana", tip(this.main, "main").getAuthorIdent().getName());
		this.remote.push(this.user, space(null), null);
		assertEquals("from the app", onServer("main", PAGE));
		assertEquals(0, this.remote.status(space(null)).get("ahead"));
	}

	@Test
	void aPullOnABranchLeavesTheLiveAppAlone() throws Exception {
		this.remote.push(this.user, space(LOOK), null);
		fromLaptop(LOOK, PAGE, "look from the laptop");
		clearInvocations(this.project);

		this.remote.pull(this.user, space(LOOK));

		assertEquals("look from the laptop", read(work(), PAGE));
		assertEquals(tip(this.server, LOOK), tip(this.main, LOOK));
		assertEquals("one", read(this.main, PAGE));
		assertEquals("main", GitBranchWorkspace.currentBranch(this.main));
		verify(this.project, never()).compileReactors();
	}

	@Test
	void aPullOnTheDefaultBranchLoadsItsJava() throws Exception {
		fromLaptop("main", "assets/java/src/Hello.java", "class Hello {}");
		this.remote.pull(this.user, space(null));
		verify(this.project, times(1)).compileReactors();
		this.remote.pull(this.user, space(null));
		verify(this.project, times(1)).compileReactors();
	}

	@Test
	void aPullThatCannotBeCombinedChangesNothing() throws Exception {
		fromLaptop("main", PAGE, "from the laptop");
		write(this.main, PAGE, "from the app");
		SemossPixelException dirty = assertThrows(SemossPixelException.class,
				() -> this.remote.pull(this.user, space(null)));
		assertTrue(dirty.getMessage().contains("not committed: " + PAGE), dirty.getMessage());

		commit(this.main, "app");
		RevCommit before = tip(this.main, "main");
		Map<String, Object> conflict = this.remote.pull(this.user, space(null));
		assertEquals(false, conflict.get("success"));
		assertEquals(List.of(PAGE), conflict.get("conflicts"));
		assertEquals(before, tip(this.main, "main"));
		assertEquals("from the app", read(this.main, PAGE));
		assertFalse(GitBranchWorkspace.hasUncommittedChanges(this.main));
	}

	@Test
	void aBranchThatIsOnlyOnTheServerCanBeOpened() throws Exception {
		fromLaptop("fix/typo", PAGE, "typo fixed");
		assertEquals(true, this.remote.pull(this.user, space("fix/typo")).get("added"));

		assertEquals("typo fixed", read(new File(space("fix/typo").versionFolder()), PAGE));
		assertEquals("one", read(this.main, PAGE));
		SemossPixelException missing = assertThrows(SemossPixelException.class,
				() -> this.remote.pull(this.user, space("no/such")));
		assertTrue(missing.getMessage().contains("no/such"), missing.getMessage());
	}

	@Test
	void theServersVersionCanBeTakenAndTheDefaultBranchStays() throws Exception {
		fromLaptop("main", PAGE, "from the laptop");
		write(this.main, PAGE, "from the app");

		String saved = (String) this.remote.pullServerVersion(this.user, space(null)).get("savedBranch");

		assertEquals("from the laptop", read(this.main, PAGE));
		assertEquals("Dana", tip(this.main, saved).getAuthorIdent().getName());
		fromLaptop("release", PAGE, "released");
		assertEquals(true, this.remote.pullServerVersion(this.user, space("release")).get("added"));
		assertEquals("main", GitBranchWorkspace.currentBranch(this.main));
	}

	@Test
	void anUpdateFromTheServerKeepsTheChosenDefaultBranch() throws Exception {
		try (Git git = Git.open(this.main)) {
			git.checkout().setName(LOOK).call();
		}
		write(this.main, PAGE, "being worked on");
		fromLaptop("main", PAGE, "from the laptop");

		this.remote.mirror(null, space("main"));

		assertEquals(LOOK, GitBranchWorkspace.currentBranch(this.main));
		assertEquals("being worked on", read(this.main, PAGE));
		assertEquals(tip(this.server, "main"), tip(this.main, "main"));
		verify(this.project, never()).compileReactors();
	}

	@Test
	void workTheServerDoesNotHaveIsKeptOnItsOwnBranch() throws Exception {
		write(this.main, "assets/.admin/settings.json", "secret");
		write(this.main, PAGE, "saved in the app");
		write(this.main, "assets/new.js", "new in the app");
		fromLaptop("main", PAGE, "from the laptop");

		String saved = (String) this.remote.mirror(null, space("main")).get("savedBranch");

		assertTrue(saved.startsWith("unpushed/main-"), saved);
		assertEquals("from the laptop", read(this.main, PAGE));
		assertFalse(new File(this.main, "assets/new.js").exists());
		assertEquals("secret", read(this.main, "assets/.admin/settings.json"));
		File kept = new File(space(saved).versionFolder());
		assertEquals("saved in the app", read(kept, PAGE));
		assertEquals("new in the app", read(kept, "assets/new.js"));
		verify(this.project).compileReactors();
	}

	@Test
	void anOpenBranchFolderFollowsAnUpdateAndKeepsItsWork() throws Exception {
		this.remote.push(this.user, space(LOOK), null);
		write(work(), PAGE, "saved on the branch");
		fromLaptop(LOOK, PAGE, "from the laptop");

		String saved = (String) this.remote.mirror(null, space(LOOK)).get("savedBranch");

		assertEquals("from the laptop", read(work(), PAGE));
		assertEquals("saved on the branch", read(new File(space(saved).versionFolder()), PAGE));
		assertEquals("one", read(this.main, PAGE));
	}

	@Test
	void anUpdateChangesNothingWhenTheAppIsOnlyAhead() throws Exception {
		write(this.main, PAGE, "two");
		commit(this.main, "ahead");
		RevCommit before = tip(this.main, "main");
		Map<String, Object> result = this.remote.mirror(null, space("main"));
		assertEquals(false, result.get("changed"));
		assertNull(result.get("savedBranch"));
		assertEquals(before, tip(this.main, "main"));
	}

	@Test
	void aNewLinkStartsTheAppFromTheRepository() throws Exception {
		fromLaptop("release", PAGE, "the released page");
		this.remote.mirror(null, space("release"));
		assertEquals("release", GitBranchWorkspace.currentBranch(this.main));
		assertEquals("the released page", read(this.main, PAGE));
	}

	@Test
	void theWebhookFollowsTheTrackedBranchOnly() throws Exception {
		fromLaptop("main", PAGE, "from the laptop");
		try (MockedStatic<ProjectGitRemote> links = mockStatic(ProjectGitRemote.class, CALLS_REAL_METHODS)) {
			links.when(() -> ProjectGitRemote.find("p1")).thenReturn(remote("main", null));
			assertNull(GitHubProjectSync.syncProjectFromGitHub("p1", LOOK));
			assertEquals("one", read(this.main, PAGE));
			assertEquals(tip(this.server, "main").name(), GitHubProjectSync.syncProjectFromGitHub("p1", "main"));
			assertEquals("from the laptop", read(this.main, PAGE));
		}
	}

	@Test
	void aFolderOfASharedRepositoryReplacesTheAssetsAndKeepsTheSettings() throws Exception {
		fromLaptop("main", "apps/mine/portals/index.html", "shared");
		write(this.main, "assets/.admin/settings.json", "secret");
		write(this.main, PAGE, "saved in the app");
		ProjectGitRemote shared = remote("main", "apps/mine");
		try (MockedStatic<ProjectGitRemote> links = mockStatic(ProjectGitRemote.class, CALLS_REAL_METHODS)) {
			links.when(() -> ProjectGitRemote.find("p1")).thenReturn(shared);
			GitHubProjectSync.syncProjectFromGitHub("p1", "main");
		}
		assertEquals("shared", read(this.main, PAGE));
		assertFalse(new File(this.main, "assets/client").exists());
		assertEquals("secret", read(this.main, "assets/.admin/settings.json"));
		assertTrue(tip(this.main, "main").getFullMessage().startsWith("sync: team/app/main/apps/mine @ "));
		assertEquals("Saved before an update from the Git server",
				parent(this.main, "main").getFullMessage());
		assertThrows(SemossPixelException.class, () -> shared.push(this.user, space(null), null));
		assertThrows(SemossPixelException.class, () -> shared.pull(this.user, space(null)));
	}

	@Test
	void onlyEditorsReachTheServer() {
		this.security.when(() -> SecurityProjectUtils.userCanEditProject(any(), anyString())).thenReturn(false);
		for (AbstractReactor reactor : List.of(new ProjectGitPushReactor(), new ProjectGitPullReactor(),
				new ProjectGitRemoteReactor())) {
			reactor.setInsight(mock(Insight.class));
			reactor.setNounStore(new NounStore("all"));
			reactor.getNounStore().makeNoun("project").addLiteral("p1::" + LOOK);
			assertThrows(SemossPixelException.class, reactor::execute);
		}
	}

	private ProjectGitRemote remote(String tracked, String subdir) {
		return new ProjectGitRemote("p1", "GITHUB", "team/app", this.server.toURI().toString(), tracked, subdir,
				() -> new UsernamePasswordCredentialsProvider("bot", "s3cret"));
	}

	private static ProjectSpace space(String branch) {
		return new ProjectSpace("p1", branch);
	}

	private File work() {
		return new File(space(LOOK).versionFolder());
	}

	private void fromLaptop(String branch, String path, String text) throws Exception {
		try (Git git = Git.open(this.laptop)) {
			git.fetch().call();
			boolean there = git.getRepository().resolve("origin/" + branch) != null;
			git.checkout().setCreateBranch(git.getRepository().exactRef("refs/heads/" + branch) == null).setName(branch)
					.setStartPoint(there ? "origin/" + branch : "HEAD").call();
			write(this.laptop, path, text);
			commit(this.laptop, "laptop");
			git.push().add("refs/heads/" + branch).call();
		}
	}

	private static RevCommit tip(File repo, String branch) throws Exception {
		try (Git git = Git.open(repo)) {
			return git.getRepository().parseCommit(git.getRepository().resolve("refs/heads/" + branch));
		}
	}

	private static RevCommit parent(File repo, String branch) throws Exception {
		try (Git git = Git.open(repo)) {
			return git.getRepository().parseCommit(git.getRepository().resolve("refs/heads/" + branch + "~1"));
		}
	}

	private String onServer(String branch, String path) throws Exception {
		try (Git git = Git.open(this.server)) {
			Repository repo = git.getRepository();
			try (TreeWalk walk = TreeWalk.forPath(repo, path, tip(this.server, branch).getTree())) {
				return walk == null ? null : new String(repo.open(walk.getObjectId(0)).getBytes());
			}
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

	private static void commitAll(File folder, String message) throws Exception {
		try (Git git = Git.open(folder)) {
			git.commit().setAll(true).setMessage(message).setAuthor("a", "a@example.com").setSign(false).call();
		}
	}

	private static void commit(File folder, String message) throws Exception {
		try (Git git = Git.open(folder)) {
			git.add().addFilepattern(".").call();
			git.commit().setMessage(message).setAuthor("a", "a@example.com").setSign(false).call();
		}
	}
}
