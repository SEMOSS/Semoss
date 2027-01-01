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
package prerna.util.git;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.Supplier;

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.transport.CredentialItem;
import org.eclipse.jgit.transport.URIish;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import prerna.auth.AuthProvider;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Tests for the git commands the server runs with a user's login, against a git
 * server on this machine.
 */
class GitPushUtilsTest {

	@TempDir
	Path tempDir;

	/** The repository the server serves, with its own work folder. */
	private Path remote;
	/** A project's repository, whose origin is the server. */
	private Path project;
	private LocalGitServer server;

	@BeforeEach
	void setUp() throws Exception {
		remote = createRepository("remote");
		commitFile(remote, "readme.txt", "first");
		server = new LocalGitServer(remote);
		project = createRepository("project");
		addRemote("origin", server.address());
	}

	@AfterEach
	void tearDown() {
		server.close();
	}

	@Test
	void aPullBringsTheFilesOfTheRemote() throws Exception {
		NounMetadata answer = pull(null, null);

		assertEquals(PixelDataType.CONST_STRING, answer.getNounType(), answer.getValue().toString());
		assertEquals("first", Files.readString(project.resolve("readme.txt")));

		commitFile(remote, "readme.txt", "second");
		assertEquals("Git pull success: Fast-forward", pull(null, null).getValue());
		assertEquals("second", Files.readString(project.resolve("readme.txt")));
		assertEquals("Git pull success: Already-up-to-date", pull(null, null).getValue());
	}

	@Test
	void aPullTakesTheRemoteAndTheBranchThatAreNamed() throws Exception {
		try (Git git = Git.open(remote.toFile())) {
			git.checkout().setCreateBranch(true).setName("dev").call();
		}
		commitFile(remote, "dev.txt", "from dev");
		addRemote("origin", "http://127.0.0.1:1/not-there.git");
		addRemote("team", server.address());

		assertEquals(PixelDataType.ERROR, pull(null, null).getNounType());
		assertEquals(PixelDataType.CONST_STRING, pull("team", "dev").getNounType());

		assertEquals("from dev", Files.readString(project.resolve("dev.txt")));
	}

	@Test
	void aBranchTheRemoteDoesNotHaveIsAnError() {
		NounMetadata answer = pull("origin", "missing");

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertTrue(answer.getValue().toString().contains("missing"), answer.getValue().toString());
	}

	@Test
	void aMergeCommitHasTheNameOfWhoPulled() throws Exception {
		setSetting("user", null, "name", "Alex Jones");
		setSetting("user", null, "email", "alex@example.com");
		pull(null, null);
		commitFile(remote, "theirs.txt", "theirs");
		commitFile(project, "mine.txt", "mine");
		byte[] settings = Files.readAllBytes(project.resolve(".git/config"));

		assertEquals("Git pull success: Merged", pull(null, null).getValue());

		RevCommit merge = lastCommit(project);
		assertEquals(2, merge.getParentCount());
		assertEquals("Sam Smith", merge.getAuthorIdent().getName());
		assertEquals("sam@example.com", merge.getAuthorIdent().getEmailAddress());
		assertEquals("Sam Smith", merge.getCommitterIdent().getName());
		// the name is for this merge only
		assertArrayEquals(settings, Files.readAllBytes(project.resolve(".git/config")));
	}

	@Test
	void aProjectThatHasCommitsPullsARepositoryItIsConnectedToLater() throws Exception {
		commitFile(project, "mine.txt", "mine");

		assertEquals("Git pull success: Merged", pull("origin", "main").getValue());

		assertEquals("mine", Files.readString(project.resolve("mine.txt")));
		assertEquals("first", Files.readString(project.resolve("readme.txt")));
	}

	@Test
	void aPullNamesTheFilesInConflict() throws Exception {
		pull(null, null);
		commitFile(remote, "readme.txt", "theirs");
		commitFile(project, "readme.txt", "mine");

		NounMetadata answer = pull(null, null);

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertEquals("Git pull error: Resolve the conflicts in these files and commit them: readme.txt",
				answer.getValue());
	}

	@ParameterizedTest
	@ValueSource(booleans = { true, false })
	void aPullKeepsChangesThatAreNotCommittedAndNamesTheirFiles(boolean isMerge) throws Exception {
		pull(null, null);
		commitFile(remote, "readme.txt", "theirs");
		if (isMerge) {
			commitFile(project, "mine.txt", "mine");
		}
		Files.writeString(project.resolve("readme.txt"), "not committed");

		NounMetadata answer = pull(null, null);

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertEquals("Git pull error: Commit or undo your changes to these files, then pull again: readme.txt",
				answer.getValue());
		assertEquals("not committed", Files.readString(project.resolve("readme.txt")));
	}

	@Test
	@DisabledOnOs(OS.WINDOWS)
	void aPullDoesNotWriteThroughALink() throws Exception {
		Path other = Files.createDirectory(tempDir.resolve("other"));
		Files.createSymbolicLink(project.resolve("tools"), other);
		commitFile(remote, "tools/run.txt", "a tool");

		pull(null, null);

		assertFalse(Files.exists(other.resolve("run.txt")));
	}

	@Test
	void aFolderWithoutARepositoryCannotPull() throws Exception {
		Path folder = Files.createDirectory(tempDir.resolve("plain"));

		NounMetadata answer = GitPushUtils.pull(folder.toString(), null, null, "token", AuthProvider.GITLAB,
				"Sam Smith", "sam@example.com");

		assertEquals(PixelDataType.ERROR, answer.getNounType());
	}

	@Test
	void theGitLabLoginIsGivenToTheServerThatAsksForIt() throws Exception {
		server.requireLogin("oauth2", "token");

		assertEquals(PixelDataType.CONST_STRING, pull(null, null).getNounType());

		assertEquals("first", Files.readString(project.resolve("readme.txt")));
	}

	@ParameterizedTest
	@ValueSource(strings = { "pull", "push", "clone" })
	void theGitHubLoginIsNotGivenToAnotherServer(String command) throws Exception {
		server.requireLogin("token", "");
		commitFile(project, "mine.txt", "mine");

		switch (command) {
		case "pull" -> GitPushUtils.pull(project.toString(), null, null, "token", AuthProvider.GITHUB, "Sam Smith",
				"sam@example.com");
		case "push" -> GitPushUtils.push(project.toString(), "origin", "main", "token", AuthProvider.GITHUB);
		default -> GitPushUtils.clone(project.toString(), server.address(), null, "token", AuthProvider.GITHUB);
		}

		assertTrue(server.wasAsked());
		assertNull(server.loginItGot());
	}

	@Test
	void theGitHubLoginIsNotGivenToAServerThatStandsInForGitHub() throws Exception {
		server.requireLogin("token", "");
		addRemote("origin", "https://github.com/team/project.git");
		setSetting("url", server.address(), "insteadOf", "https://github.com/team/project.git");

		NounMetadata answer = GitPushUtils.pull(project.toString(), null, null, "token", AuthProvider.GITHUB,
				"Sam Smith", "sam@example.com");

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertTrue(server.wasAsked());
		assertNull(server.loginItGot());
	}

	@ParameterizedTest
	@CsvSource({ "https://github.com/team/project.git, true", "http://github.com/team/project.git, false",
			"https://host/team/project.git, false" })
	void theGitHubLoginIsForGitHub(String address, boolean isGiven) throws Exception {
		CredentialItem.Username username = new CredentialItem.Username();
		CredentialItem.Password password = new CredentialItem.Password();

		assertEquals(isGiven, new GitPushUtils.GitHubLogin("token").get(new URIish(address), username, password));

		assertEquals(isGiven ? "token" : null, username.getValue());
	}

	@Test
	void aPullFromAServerFolderIsRefused() throws Exception {
		addRemote("origin", remote.toString());

		assertEquals(PixelDataType.ERROR, pull(null, null).getNounType());

		assertFalse(Files.exists(project.resolve("readme.txt")));
	}

	@Test
	void aPushSendsTheCommitsToTheRemote() throws Exception {
		server.requireLogin("oauth2", "token");
		switchTo(project, "mine");
		commitFile(project, "mine.txt", "mine");

		assertEquals("Git push success: mine", push("origin", "mine").getValue());

		assertEquals(lastCommit(project), branchOf(remote, "mine"));
		// a second push has nothing to send
		assertEquals("Git push success: mine", push("origin", "mine").getValue());
	}

	@Test
	void aPushWithoutABranchSendsTheCurrentOne() throws Exception {
		commitFile(project, "main.txt", "on main");
		switchTo(project, "mine");
		commitFile(project, "mine.txt", "mine");

		assertEquals("Git push success: mine", push("origin", null).getValue());
		assertEquals(lastCommit(project), branchOf(remote, "mine"));

		// a remote can also be named by its address
		commitFile(project, "mine.txt", "changed");
		assertEquals("Git push success: mine", push(server.address(), "").getValue());
		assertEquals(lastCommit(project), branchOf(remote, "mine"));
	}

	@Test
	void aPushOfABranchThatIsNotThereIsAnErrorAndSendsNoOther() throws Exception {
		switchTo(project, "mine");
		commitFile(project, "mine.txt", "mine");
		setSetting("branch", "mine", "merge", "refs/heads/mine");

		NounMetadata answer = push("origin", "typo");

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertEquals("Git push error: there is no branch typo with commits to push", answer.getValue());
		assertNull(branchOf(remote, "mine"));
	}

	@Test
	void aPushFromARepositoryWithoutCommitsIsAnError() {
		NounMetadata answer = push("origin", null);

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertEquals("Git push error: there is no branch main with commits to push", answer.getValue());
	}

	@Test
	void aPushTheRemoteIsAheadOfAsksForAPull() throws Exception {
		try (Git git = Git.open(remote.toFile())) {
			git.branchCreate().setName("shared").call();
		}
		switchTo(project, "shared");
		commitFile(project, "mine.txt", "mine");
		ObjectId before = branchOf(remote, "shared");

		NounMetadata answer = push("origin", "shared");

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertEquals(
				"Git push error: the remote has commits in shared that are not here. Run git pull, then push again",
				answer.getValue());
		assertEquals(before, branchOf(remote, "shared"));
	}

	@Test
	void aPushTheRemoteRefusesShowsItsReason() throws Exception {
		server.refusePushes("this branch is protected");
		switchTo(project, "mine");
		commitFile(project, "mine.txt", "mine");

		NounMetadata answer = push("origin", "mine");

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertEquals("Git push error: the remote refused mine: this branch is protected", answer.getValue());
		assertNull(branchOf(remote, "mine"));
	}

	@Test
	void aPushWithoutTheRightLoginIsAnError() throws Exception {
		server.requireLogin("oauth2", "another token");
		switchTo(project, "mine");
		commitFile(project, "mine.txt", "mine");

		NounMetadata answer = push("origin", "mine");

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertTrue(answer.getValue().toString().contains("not authorized"), answer.getValue().toString());
	}

	@Test
	void aPushToAServerFolderIsRefused() throws Exception {
		addRemote("origin", remote.toString());
		switchTo(project, "mine");
		commitFile(project, "mine.txt", "mine");

		assertEquals(PixelDataType.ERROR, push("origin", "mine").getNounType());

		assertNull(branchOf(remote, "mine"));
	}

	@Test
	void aCloneIsMadeInAFolderWithTheNameOfTheRepository() throws Exception {
		server.requireLogin("oauth2", "token");

		NounMetadata answer = clone(server.address(), null);

		assertEquals(PixelDataType.CONST_STRING, answer.getNounType(), answer.getValue().toString());
		Path clone = project.resolve(GitPushUtils.getCloneFolderName(server.address()));
		assertEquals("first", Files.readString(clone.resolve("readme.txt")));
	}

	@Test
	void aCloneOfAServerFolderIsRefused() {
		NounMetadata answer = clone(remote.toString(), null);

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertFalse(Files.exists(project.resolve("remote/readme.txt")));
	}

	@Test
	@DisabledOnOs(OS.WINDOWS)
	void aCloneDoesNotWriteThroughALink() throws Exception {
		Path other = Files.createDirectory(tempDir.resolve("other"));
		Files.createSymbolicLink(project.resolve("tools"), other);

		NounMetadata answer = clone(server.address(), null);

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertFalse(Files.exists(other.resolve(".git")));
	}

	@ParameterizedTest
	@CsvSource(nullValues = "-", value = { "-, -, main", "-, dev, dev", "release, -, release", "release, dev, dev",
			"missing, -, main" })
	void aCloneStartsOnTheTypedBranchOrElseTheDefaultOne(String defaultBranch, String typed, String expected)
			throws Exception {
		addBranches("dev", "release");

		NounMetadata answer = withSettings(null, defaultBranch, () -> clone(server.address(), typed));

		assertEquals(PixelDataType.CONST_STRING, answer.getNounType(), answer.getValue().toString());
		try (Git git = Git.open(project.resolve("tools").toFile())) {
			assertEquals(expected, git.getRepository().getBranch());
		}
	}

	@Test
	void aCloneOfABranchThatIsNotThereNamesTheBranch() {
		NounMetadata answer = clone(server.address(), "missing");

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertTrue(answer.getValue().toString().contains("missing"), answer.getValue().toString());
		assertFalse(Files.exists(project.resolve("tools")));
	}

	@ParameterizedTest
	@CsvSource({ "/team, /team/tools.git, true", "/team/, /team/tools.git, true", "/team, /team/sub/tools.git, true",
			"/team/tools.git, /team/tools.git, true", "/team/tools, /team/tools.git, true",
			"/team, /team-two/tools.git, false", "'', .other.com/team/tools.git, false",
			"'', @other.com/team/tools.git, false", "/team, /team/../other/tools.git, false",
			"/team, /team/%2e%2e/other/tools.git, false", "/team/, /other/tools.git, false" })
	void onlyRepositoriesAtOrBelowTheTrustedAddressAreCloned(String trusted, String address, boolean isCloned)
			throws Exception {
		// the port is closed, so an approved clone fails later, without this message
		String host = "http://127.0.0.1:1";

		NounMetadata answer = withSettings(host + trusted, null, () -> clone(host + address, null));

		assertEquals(!isCloned, answer.getValue().toString().contains("unapproved"), answer.getValue().toString());
	}

	@ParameterizedTest
	@CsvSource({ "https://host/team/tools.git, tools", "https://host/team/tools, tools",
			"https://host/team/my-tools.v2.git, my-tools" })
	void theFolderOfACloneIsNamedAfterTheRepository(String address, String folder) {
		assertEquals(folder, GitPushUtils.getCloneFolderName(address));
	}

	private NounMetadata clone(String address, String branch) {
		return GitPushUtils.clone(project.toString(), address, branch, "token", AuthProvider.GITLAB);
	}

	/**
	 * Runs a git command on an instance with a trusted address and a default
	 * branch.
	 */
	private static NounMetadata withSettings(String trustedRepo, String defaultBranch, Supplier<NounMetadata> command) {
		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			utility.when(() -> Utility.getDIHelperProperty(Constants.GIT_TRUSTED_REPO)).thenReturn(trustedRepo);
			utility.when(() -> Utility.getDIHelperProperty(Constants.GIT_DEFAULT_BRANCH)).thenReturn(defaultBranch);
			return command.get();
		}
	}

	/** Gives the remote more branches, and leaves it on the one it is on. */
	private void addBranches(String... names) throws Exception {
		try (Git git = Git.open(remote.toFile())) {
			for (String name : names) {
				git.branchCreate().setName(name).call();
			}
		}
	}

	private NounMetadata pull(String remoteName, String branch) {
		return GitPushUtils.pull(project.toString(), remoteName, branch, "token", AuthProvider.GITLAB, "Sam Smith",
				"sam@example.com");
	}

	private NounMetadata push(String remoteName, String branch) {
		return GitPushUtils.push(project.toString(), remoteName, branch, "token", AuthProvider.GITLAB);
	}

	/** Starts a new branch without any commits. */
	private static void switchTo(Path repository, String branch) throws Exception {
		try (Git git = Git.open(repository.toFile())) {
			git.getRepository().updateRef("HEAD").link("refs/heads/" + branch);
		}
	}

	/** The last commit of a branch, or null when there is no such branch. */
	private static ObjectId branchOf(Path repository, String branch) throws Exception {
		try (Git git = Git.open(repository.toFile())) {
			return git.getRepository().resolve("refs/heads/" + branch);
		}
	}

	private Path createRepository(String name) throws Exception {
		Path folder = Files.createDirectory(tempDir.resolve(name));
		Git.init().setDirectory(folder.toFile()).setInitialBranch("main").call().close();
		return folder;
	}

	private static void commitFile(Path repository, String file, String content) throws Exception {
		Path path = repository.resolve(file);
		Files.createDirectories(path.getParent());
		Files.writeString(path, content);
		try (Git git = Git.open(repository.toFile())) {
			git.add().addFilepattern(file).call();
			git.commit().setSign(false).setMessage(file).setAuthor("Test", "test@example.com")
					.setCommitter("Test", "test@example.com").call();
		}
	}

	private static RevCommit lastCommit(Path repository) throws Exception {
		try (Git git = Git.open(repository.toFile())) {
			return git.log().setMaxCount(1).call().iterator().next();
		}
	}

	private void addRemote(String name, String address) throws IOException {
		setSetting("remote", name, "url", address);
		setSetting("remote", name, "fetch", "+refs/heads/*:refs/remotes/" + name + "/*");
	}

	private void setSetting(String section, String subsection, String name, String value) throws IOException {
		try (Git git = Git.open(project.toFile())) {
			StoredConfig settings = git.getRepository().getConfig();
			settings.setString(section, subsection, name, value);
			settings.save();
		}
	}
}
