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
package prerna.io.connector.github;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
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

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.transport.UsernamePasswordCredentialsProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.project.api.IProject;
import prerna.util.AssetUtility;
import prerna.util.Utility;
import prerna.util.git.GitBranchWorkspace;
import prerna.util.git.GitRemoteSync.Remote;
import prerna.util.git.LocalGitServer;
import prerna.util.git.ProjectSpace;

/** An app linked to a repository, which a git server on this machine has. */
class GitHubProjectSyncTest {

	private static final String PAGE = "assets/portals/index.html";
	private static final String LOOK = "feature/look";

	@TempDir
	Path temp;

	private File main;
	private File server;
	private LocalGitServer host;
	private File laptop;
	private IProject project;
	private MockedStatic<Utility> utility;
	private MockedStatic<AssetUtility> assets;
	private MockedStatic<SecurityProjectUtils> security;
	private MockedStatic<ClusterUtil> cluster;
	private MockedStatic<GitHubProjectSync> links;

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

		try (Git git = Git.open(this.main)) {
			git.push().setRemote(this.server.toURI().toString()).add("refs/heads/main").call();
		}
		Git.cloneRepository().setURI(this.server.toURI().toString()).setDirectory(this.laptop).call().close();
		this.host = new LocalGitServer(this.server.toPath());
		this.links = mockStatic(GitHubProjectSync.class, CALLS_REAL_METHODS);
		linkTo(null, null);
	}

	@AfterEach
	void tearDown() {
		this.links.close();
		this.host.close();
		this.cluster.close();
		this.security.close();
		this.assets.close();
		this.utility.close();
	}

	@Test
	void anUpdateFromTheServerKeepsTheChosenDefaultBranch() throws Exception {
		try (Git git = Git.open(this.main)) {
			git.checkout().setName(LOOK).call();
		}
		write(this.main, PAGE, "being worked on");
		fromLaptop("main", PAGE, "from the laptop");

		sync("main");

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

		sync("main");

		String saved = unpushed("main");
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
		try (Git git = Git.open(this.main)) {
			git.push().setRemote(this.server.toURI().toString()).add("refs/heads/" + LOOK).call();
		}
		write(work(), PAGE, "saved on the branch");
		fromLaptop(LOOK, PAGE, "from the laptop");

		sync(LOOK);

		String saved = unpushed(LOOK);
		assertEquals("from the laptop", read(work(), PAGE));
		assertEquals("saved on the branch", read(new File(space(saved).versionFolder()), PAGE));
		assertEquals("one", read(this.main, PAGE));
	}

	@Test
	void anUpdateChangesNothingWhenTheAppIsOnlyAhead() throws Exception {
		write(this.main, PAGE, "two");
		commit(this.main, "ahead");
		RevCommit before = tip(this.main, "main");
		assertEquals(before.name(), sync("main"));
		assertEquals(before, tip(this.main, "main"));
	}

	@Test
	void aNewLinkStartsTheAppFromTheRepository() throws Exception {
		fromLaptop("release", PAGE, "the released page");
		sync("release");
		assertEquals("release", GitBranchWorkspace.currentBranch(this.main));
		assertEquals("the released page", read(this.main, PAGE));
	}

	@Test
	void theWebhookFollowsTheTrackedBranchOnly() throws Exception {
		fromLaptop("main", PAGE, "from the laptop");
		linkTo("main", null);
		assertNull(GitHubProjectSync.syncProjectFromGitHub("p1", LOOK));
		assertEquals("one", read(this.main, PAGE));
		assertEquals(tip(this.server, "main").name(), GitHubProjectSync.syncProjectFromGitHub("p1", "main"));
		assertEquals("from the laptop", read(this.main, PAGE));
	}

	@Test
	void aFolderOfASharedRepositoryReplacesTheAssetsAndKeepsTheSettings() throws Exception {
		fromLaptop("main", "apps/mine/portals/index.html", "shared");
		write(this.main, "assets/.admin/settings.json", "secret");
		write(this.main, PAGE, "saved in the app");
		linkTo("main", "apps/mine");
		GitHubProjectSync.syncProjectFromGitHub("p1", "main");
		assertEquals("shared", read(this.main, PAGE));
		assertFalse(new File(this.main, "assets/client").exists());
		assertEquals("secret", read(this.main, "assets/.admin/settings.json"));
		assertTrue(tip(this.main, "main").getFullMessage().startsWith("sync: team/app/main/apps/mine @ "));
		assertEquals("Saved before an update from the Git server",
				parent(this.main, "main").getFullMessage());
	}

	@Test
	void theSettingsOfAnAppCannotSendTheSignInToAnotherServer() throws Exception {
		fromLaptop("main", PAGE, "from the laptop");
		try (LocalGitServer other = new LocalGitServer(this.server.toPath())) {
			other.requireLogin("bot", "s3cret");
			try (Git git = Git.open(this.main)) {
				StoredConfig settings = git.getRepository().getConfig();
				settings.setString("url", other.address(), "insteadOf", this.host.address());
				settings.save();
			}
			assertThrows(IllegalArgumentException.class, () -> sync("main"));
			assertFalse(other.wasAsked());
		}
		assertEquals("one", read(this.main, PAGE));
	}

	private void linkTo(String tracked, String subdir) {
		Remote server = new Remote(this.host.address(),
				new UsernamePasswordCredentialsProvider("bot", "s3cret"));
		this.links.when(() -> GitHubProjectSync.findLink("p1"))
				.thenReturn(new GitHubProjectSync.Link("team/app", tracked, subdir, () -> server));
	}

	/** Syncs a branch the way a push to the tracked branch does. */
	private String sync(String branch) throws Exception {
		linkTo(branch, null);
		return GitHubProjectSync.syncProjectFromGitHub("p1", branch);
	}

	/** The branch that keeps what the server did not have. */
	private String unpushed(String branch) throws Exception {
		try (Git git = Git.open(this.main)) {
			return git.branchList().call().stream().map(ref -> ref.getName().substring("refs/heads/".length()))
					.filter(name -> name.startsWith("unpushed/" + branch + "-")).findFirst().orElseThrow();
		}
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
