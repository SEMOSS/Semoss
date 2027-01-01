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
package prerna.reactor.database;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Callable;

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.StoredConfig;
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

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.CmdExecUtil;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.git.GitPushUtils;
import prerna.util.git.GitRepoGuard;
import prerna.util.git.GitRepoUtils;

/**
 * Tests for the git commands typed in the terminal: which ones the server runs
 * with the user's login, and which ones go to the sandbox as they were typed.
 */
class CommandReactorGitTest {

	@TempDir
	Path tempDir;

	private final Properties settings = new Properties();
	private User user;
	private CmdExecUtil terminal;
	private Insight insight;
	private MockedStatic<GitPushUtils> pushUtils;
	private MockedStatic<Utility> utility;

	@BeforeEach
	void setUp() {
		settings.setProperty(Constants.CHROOT_ENABLE, "true");
		utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
		utility.when(() -> Utility.getDIHelperProperty(anyString()))
				.thenAnswer(call -> settings.getProperty(call.getArgument(0)));

		AccessToken login = new AccessToken();
		login.setProvider(AuthProvider.GITHUB);
		login.setId("user");
		login.setUsername("Sam Smith");
		login.setEmail("sam@example.com");
		login.setAccess_token("token");
		AccessToken gitLabLogin = new AccessToken();
		gitLabLogin.setProvider(AuthProvider.GITLAB);
		gitLabLogin.setId("user");
		gitLabLogin.setUsername("Sam Smith");
		gitLabLogin.setEmail("sam@example.com");
		gitLabLogin.setAccess_token("gitlab-token");
		user = new User();
		user.setAccessToken(login);
		user.setAccessToken(gitLabLogin);

		terminal = mock(CmdExecUtil.class);
		when(terminal.getWorkingDir()).thenReturn(tempDir.toString());
		when(terminal.executeCommand(anyString())).thenReturn("from the sandbox");
		insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		when(insight.getCmdUtil()).thenReturn(terminal);
		when(insight.getInsightFolder()).thenReturn(tempDir.toString());

		pushUtils = mockStatic(GitPushUtils.class);
	}

	@AfterEach
	void tearDown() {
		pushUtils.close();
		utility.close();
	}

	@Test
	void aPushOutsideTheUsersFoldersIsLeftToTheSandbox() {
		theServerFolderIs(null);

		assertEquals("from the sandbox", run("git push origin master").getValue());

		verify(terminal).executeCommand("git push origin master");
		pushUtils.verifyNoInteractions();
	}

	@ParameterizedTest
	@CsvSource({ "GITHUB, https://github.com/team/project.git, GITHUB, token",
			"GITLAB, https://github.com/team/project.git, GITHUB, token",
			"GITLAB, https://host/team/project.git, GITLAB, gitlab-token" })
	void aPushUsesTheLoginTheRemoteTakesAndShowsItsOutcome(String instanceProvider, String address,
			AuthProvider provider, String token) throws Exception {
		settings.setProperty(Constants.GIT_PROVIDER, instanceProvider);
		createRepositoryWithRemote(address);
		theServerFolderIs(tempDir);
		NounMetadata refused = new NounMetadata("refused", PixelDataType.ERROR);
		pushUtils.when(() -> GitPushUtils.push(tempDir.toString(), "origin", "dev", token, provider))
				.thenReturn(refused);

		assertEquals(refused, run("git push origin dev"));

		verify(terminal, never()).executeCommand(anyString());
	}

	@Test
	void aPushWithoutABranchIsOfTheCurrentOne() throws Exception {
		createRepositoryWithRemote("https://github.com/team/project.git");
		theServerFolderIs(tempDir);
		NounMetadata pushed = new NounMetadata("pushed", PixelDataType.CONST_STRING);
		pushUtils.when(() -> GitPushUtils.push(tempDir.toString(), "origin", null, "token", AuthProvider.GITHUB))
				.thenReturn(pushed);

		assertEquals(pushed, run("git push"));
		assertEquals(pushed, run("git push origin"));
	}

	@Test
	void aPushToAnotherServerIsLeftToTheSandbox() throws Exception {
		createRepositoryWithRemote("https://host/team/project.git");
		theServerFolderIs(tempDir);

		assertEquals("from the sandbox", run("git push origin master").getValue());

		pushUtils.verifyNoInteractions();
	}

	@Test
	void aPushToGitHubAsksForTheGitHubLogin() throws Exception {
		settings.setProperty(Constants.GIT_PROVIDER, AuthProvider.GITLAB.toString());
		createRepositoryWithRemote("https://github.com/team/project.git");
		theServerFolderIs(tempDir);
		user.dropAccessToken(AuthProvider.GITHUB);

		SemossPixelException refused = assertThrows(SemossPixelException.class, () -> run("git push origin master"));

		assertTrue(refused.getNoun().getOpType().contains(PixelOperationType.LOGGIN_REQUIRED_ERROR));
		assertTrue(refused.getNoun().getValue().toString().contains("GitHub"));
		pushUtils.verifyNoInteractions();
	}

	@Test
	void aPushToAFolderIsLeftToTheSandbox() throws Exception {
		createRepositoryWithRemote("/srv/project/version");
		theServerFolderIs(tempDir);

		run("git push origin master");

		verify(terminal).executeCommand("git push origin master");
		pushUtils.verifyNoInteractions();
	}

	@Test
	void aGitLabPullNeedsAFolderTheUserCanChange() {
		settings.setProperty(Constants.GIT_PROVIDER, AuthProvider.GITLAB.toString());
		theServerFolderIs(null);

		assertEquals(PixelDataType.ERROR, run("git pull").getNounType());

		verify(terminal, never()).executeCommand(anyString());
		pushUtils.verifyNoInteractions();
	}

	@ParameterizedTest
	@CsvSource(nullValues = "-", value = { "git pull, -, -", "git pull origin dev, origin, dev",
			"git pull --rebase, -, -" })
	void aGitLabPullUsesTheUsersLoginAndName(String command, String remote, String branch) throws Exception {
		settings.setProperty(Constants.GIT_PROVIDER, AuthProvider.GITLAB.toString());
		createRepositoryWithRemote("https://host/team/project.git");
		theServerFolderIs(tempDir);
		NounMetadata pulled = thePullAnswers(remote, branch, "gitlab-token", AuthProvider.GITLAB);

		assertEquals(pulled, run(command));

		verify(terminal, never()).executeCommand(anyString());
	}

	@ParameterizedTest
	@CsvSource(nullValues = "-", value = { "git pull, -, -", "git pull origin, origin, -",
			"git pull origin feature/one-2, origin, feature/one-2", "Git Pull origin main, origin, main" })
	void aPullFromGitHubUsesTheUsersLoginAndName(String command, String remote, String branch) throws Exception {
		createRepositoryWithRemote("https://github.com/team/project.git");
		theServerFolderIs(tempDir);
		NounMetadata pulled = thePullAnswers(remote, branch, "token", AuthProvider.GITHUB);

		assertEquals(pulled, run(command));
		settings.setProperty(Constants.GIT_PROVIDER, AuthProvider.GITLAB.toString());
		assertEquals(pulled, run(command));

		verify(terminal, never()).executeCommand(anyString());
	}

	@ParameterizedTest
	@ValueSource(strings = { "git pull --rebase", "git pull --no-rebase origin main", "git pull origin main other",
			"git pull origin main && ls", "git pull origin main;ls", "git pull origin $(ls)", "git pull 'origin'",
			"git pull https://github.com/team/project.git main", "git pull upstream" })
	void aPullWithMoreThanARemoteAndItsBranchRunsInTheSandboxAsTyped(String command) throws Exception {
		createRepositoryWithRemote("https://github.com/team/project.git");
		theServerFolderIs(tempDir);

		assertEquals("from the sandbox", run(command).getValue());

		verify(terminal).executeCommand(command);
		pushUtils.verifyNoInteractions();
	}

	@ParameterizedTest
	@ValueSource(strings = { "https://host/team/project.git", "git@github.com:team/project.git", "/srv/project" })
	void aPullFromAnotherAddressRunsInTheSandbox(String address) throws Exception {
		createRepositoryWithRemote(address);
		theServerFolderIs(tempDir);

		assertEquals("from the sandbox", run("git pull origin main").getValue());

		pushUtils.verifyNoInteractions();
	}

	@ParameterizedTest
	@ValueSource(strings = { "GITHUB", "GITLAB" })
	void aPullWithoutAGitHubLoginRunsInTheSandbox(String instanceProvider) throws Exception {
		settings.setProperty(Constants.GIT_PROVIDER, instanceProvider);
		createRepositoryWithRemote("https://github.com/team/project.git");
		theServerFolderIs(tempDir);
		user.dropAccessToken(AuthProvider.GITHUB);

		assertEquals("from the sandbox", run("git pull").getValue());

		pushUtils.verifyNoInteractions();
	}

	@Test
	void aPullInAFolderTheUserCannotChangeRunsInTheSandbox() {
		theServerFolderIs(null);

		assertEquals("from the sandbox", run("git pull").getValue());

		pushUtils.verifyNoInteractions();
	}

	@ParameterizedTest
	@CsvSource(nullValues = "-", value = { "git clone https://host/team/tools.git, -",
			"git clone -b dev https://host/team/tools.git, dev",
			"git clone --branch feature/one-2 https://host/team/tools.git, feature/one-2",
			"git clone --branch=dev https://host/team/tools.git, dev",
			"git clone https://host/team/tools.git -b dev, dev" })
	void aGitLabCloneUsesTheUsersLoginAndTheBranchThatIsTyped(String command, String branch) {
		settings.setProperty(Constants.GIT_PROVIDER, AuthProvider.GITLAB.toString());
		theServerFolderIs(tempDir);

		NounMetadata cloned = new NounMetadata("cloned", PixelDataType.CONST_STRING);
		pushUtils.when(() -> GitPushUtils.clone(tempDir.toString(), "https://host/team/tools.git", branch,
				"gitlab-token", AuthProvider.GITLAB)).thenReturn(cloned);

		assertEquals(cloned, run(command));

		verify(terminal, never()).executeCommand(anyString());
	}

	@ParameterizedTest
	@ValueSource(strings = { "git clone", "git clone -b dev", "git clone https://host/team/tools.git -b",
			"git clone --branch= https://host/team/tools.git", "git clone -b $(ls) https://host/team/tools.git",
			"git clone --depth 1 https://host/team/tools.git" })
	void aGitLabCloneNeedsAnAddressAndTakesNoOtherOption(String command) {
		settings.setProperty(Constants.GIT_PROVIDER, AuthProvider.GITLAB.toString());
		theServerFolderIs(tempDir);

		NounMetadata answer = run(command);

		assertEquals(PixelDataType.ERROR, answer.getNounType());
		assertTrue(answer.getValue().toString().contains("git clone -b <branch> <url>"), answer.getValue().toString());

		pushUtils.verifyNoInteractions();
	}

	@ParameterizedTest
	@ValueSource(strings = { "git commit -m \"a change\"", "git checkout main", "git status", "git", "ls -l",
			"cd tools", "git add . && git commit -m change" })
	void aCommandWithoutALoginRunsInTheSandboxAsTyped(String command) {
		settings.setProperty(Constants.GIT_PROVIDER, AuthProvider.GITLAB.toString());
		settings.setProperty(Constants.GIT_TRUSTED_REPO, "https://host/team");
		settings.setProperty(Constants.GIT_DEFAULT_BRANCH, "main");

		assertEquals("from the sandbox", run(command).getValue());

		verify(terminal).executeCommand(command);
		verify(terminal, times(1)).executeCommand(anyString());
		pushUtils.verifyNoInteractions();
	}

	@Test
	void aCloneRunsInTheSandboxAndKeepsItsRepository() throws IOException {
		Path gitFolder = Files.createDirectories(tempDir.resolve("tools/.git"));
		theServerFolderIs(tempDir);

		String answer = run("git clone https://host/team/tools").getValue().toString();

		assertTrue(answer.startsWith("from the sandbox\n"));
		verify(terminal).executeCommand("git clone https://host/team/tools");
		assertTrue(Files.isDirectory(gitFolder));
		pushUtils.verifyNoInteractions();
	}

	@ParameterizedTest
	@DisabledOnOs(OS.WINDOWS)
	@CsvSource(delimiter = '|', value = { "git clone ADDRESS | source", "git clone ADDRESS tools | tools",
			"git clone --branch main ADDRESS 'my tools' | my tools", "git clone ADDRESS tools # the tools | tools",
			"git clone ADDRESS assets/tools | assets/tools", "git clone ADDRESS tools && ls | tools" })
	void aCloneInTheVersionFolderBecomesFilesOfTheProject(String command, String folder) throws Exception {
		Path version = theVersionFolder();
		Path source = createRepository(tempDir.resolve("source"), true);

		String answer = run(command.replace("ADDRESS", source.toString())).getValue().toString();

		assertTrue(answer.contains("Cloning into '" + folder + "'"), answer);
		assertTrue(answer.contains("The cloned files are now part of this project"), answer);
		assertTrue(Files.exists(version.resolve(folder).resolve("readme.txt")));
		assertFalse(Files.exists(version.resolve(folder).resolve(".git")));
		// the other repositories stay: the project's own, and the one in its assets
		// folder
		assertTrue(Files.isDirectory(version.resolve(".git")));
		assertTrue(Files.isDirectory(version.resolve("assets/.git")));
		pushUtils.verifyNoInteractions();
	}

	@ParameterizedTest
	@DisabledOnOs(OS.WINDOWS)
	@ValueSource(booleans = { true, false })
	void aProjectIsSavedWithTheFilesThatWereCloned(boolean hasFiles) throws Exception {
		Path version = theVersionFolder();
		Path source = createRepository(tempDir.resolve("source"), hasFiles);

		run("git clone " + source + " tools");
		Files.writeString(version.resolve("tools/mine.txt"), "mine");
		GitRepoUtils.addAllChangesAndCommit(version.toString(), true, "a change", "user", "user@example.com");

		try (Git git = GitRepoGuard.open(version.toFile())) {
			assertNotNull(git.getRepository().resolve("HEAD:tools/mine.txt"));
			assertEquals(hasFiles, git.getRepository().resolve("HEAD:tools/readme.txt") != null);
		}
	}

	@Test
	@DisabledOnOs(OS.WINDOWS)
	void aCloneThatFailsShowsOnlyTheError() throws Exception {
		theVersionFolder();

		String answer = run("git clone " + tempDir.resolve("missing") + " tools").getValue().toString();

		assertTrue(answer.contains("does not exist"), answer);
		assertFalse(answer.contains("The cloned files are now part of this project"), answer);
	}

	@ParameterizedTest
	@CsvSource(delimiter = '|', quoteCharacter = '"', value = {
			"/project/My App__1/app_root/version/assets | rm -rf <name>/.git && mv <name> '/project/My App__1/app_root/version/assets'",
			"/room/1234 | git clone <url> <name> && mv <name> /room/1234" })
	void aCloneThatGitCannotMakeInTheFolderSaysHowToMakeItElsewhere(String folder, String end) {
		when(terminal.getWorkingDir()).thenReturn(folder);
		when(terminal.executeCommand(anyString())).thenReturn("Cloning into 'tools'...\n"
				+ "fatal: More than 32 nested symlinks on path '" + folder + "/tools/.git'");

		String answer = run("git clone https://host/team/tools").getValue().toString();

		assertTrue(answer.contains("fatal: More than 32 nested symlinks"), answer);
		assertTrue(answer.contains("\ncd /tmp && git clone <url> <name> && "), answer);
		assertTrue(answer.endsWith(end), answer);
	}

	@Test
	void aGitLabCloneInTheVersionFolderBecomesFilesOfTheProject() throws Exception {
		Path version = theVersionFolder();
		Path clone = version.resolve("tools");
		theGitLabCloneMakes(() -> Files.createDirectories(clone.resolve(".git/objects")));

		String answer = run("git clone https://host/team/tools.git").getValue().toString();

		assertTrue(answer.startsWith("cloned\n"), answer);
		assertTrue(Files.isDirectory(clone));
		assertFalse(Files.exists(clone.resolve(".git")));
		assertTrue(Files.isDirectory(version.resolve(".git")));
	}

	@Test
	@DisabledOnOs(OS.WINDOWS)
	void aGitLabCloneThatIsALinkLeavesTheOtherFolderAlone() throws Exception {
		Path version = theVersionFolder();
		Path other = Files.createDirectories(tempDir.resolve("other"));
		Files.createDirectories(other.resolve(".git"));
		theGitLabCloneMakes(() -> Files.createSymbolicLink(version.resolve("tools"), other));

		run("git clone https://host/team/tools.git");

		assertTrue(Files.isDirectory(other.resolve(".git")));
	}

	@Test
	void aFolderIsNotMadeInTheAppRoot() {
		when(terminal.getWorkingDir()).thenReturn("/project/Mine__1234/app_root");

		assertEquals(PixelDataType.ERROR, run("mkdir tools").getNounType());

		verify(terminal, never()).executeCommand(anyString());
	}

	/**
	 * Puts the terminal in a project's version folder, which is a repository and
	 * has another one in its assets folder, and runs what is typed with the shell
	 * of this machine, without the programs that a sandbox lacks.
	 */
	private Path theVersionFolder() throws Exception {
		Path version = Files.createDirectories(tempDir.resolve("project/Mine__1234/app_root/version"));
		Git.init().setDirectory(version.toFile()).call().close();
		createRepository(version.resolve("assets"), true);
		when(terminal.getWorkingDir()).thenReturn(version.toString());
		when(terminal.executeCommand(anyString())).thenAnswer(call -> {
			ProcessBuilder shell = new ProcessBuilder("bash", "-c", call.getArgument(0)).directory(version.toFile())
					.redirectErrorStream(true);
			shell.environment().merge("PATH", theProgramsThatASandboxLacks().toString(),
					(path, lacking) -> lacking + File.pathSeparator + path);
			return new String(shell.start().getInputStream().readAllBytes(), StandardCharsets.UTF_8);
		});
		theServerFolderIs(version);
		return version;
	}

	/**
	 * Makes a folder of programs that answer as if they are not installed, which
	 * they are not in a sandbox.
	 */
	private Path theProgramsThatASandboxLacks() throws IOException {
		Path programs = Files.createDirectories(tempDir.resolve("programs"));
		for (String program : List.of("awk", "cut", "find", "grep", "head", "perl", "python3", "sed", "tail", "tr",
				"xargs")) {
			Path missing = programs.resolve(program);
			Files.writeString(missing, "#!/bin/sh\necho " + program + ": command not found >&2\nexit 127\n");
			Files.setPosixFilePermissions(missing, PosixFilePermissions.fromString("rwx------"));
		}
		return programs;
	}

	/** Makes a repository with a file in it, or an empty one. */
	private static Path createRepository(Path folder, boolean hasFiles) throws Exception {
		try (Git git = Git.init().setDirectory(folder.toFile()).setInitialBranch("main").call()) {
			if (hasFiles) {
				Files.writeString(folder.resolve("readme.txt"), "a tool");
				git.add().addFilepattern("readme.txt").call();
				git.commit().setSign(false).setMessage("first").setAuthor("user", "user@example.com")
						.setCommitter("user", "user@example.com").call();
			}
		}
		return folder;
	}

	private void theGitLabCloneMakes(Callable<Path> folder) {
		settings.setProperty(Constants.GIT_PROVIDER, AuthProvider.GITLAB.toString());
		pushUtils.when(() -> GitPushUtils.getCloneFolderName(anyString())).thenCallRealMethod();
		pushUtils.when(() -> GitPushUtils.clone(anyString(), anyString(), any(), anyString(), any()))
				.thenAnswer(call -> {
					folder.call();
					return new NounMetadata("cloned", PixelDataType.CONST_STRING);
				});
	}

	private NounMetadata thePullAnswers(String remote, String branch, String token, AuthProvider provider) {
		NounMetadata pulled = new NounMetadata("pulled", PixelDataType.CONST_STRING);
		pushUtils.when(() -> GitPushUtils.pull(tempDir.toString(), remote, branch, token, provider, "Sam Smith",
				"sam@example.com")).thenReturn(pulled);
		return pulled;
	}

	private void theServerFolderIs(Path folder) {
		when(terminal.findEditableServerFolder(any(), eq(tempDir.toString()))).thenReturn(folder);
	}

	private void createRepositoryWithRemote(String address) throws Exception {
		try (Git git = Git.init().setDirectory(tempDir.toFile()).call()) {
			StoredConfig config = git.getRepository().getConfig();
			config.setString("remote", "origin", "url", address);
			config.save();
		}
	}

	private NounMetadata run(String command) {
		CommandReactor reactor = new CommandReactor();
		reactor.setInsight(insight);
		reactor.setNounStore(new NounStore("test"));
		reactor.keyValue.put(ReactorKeysEnum.COMMAND.getKey(), command);
		return reactor.execute();
	}
}
