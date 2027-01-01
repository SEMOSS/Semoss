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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.errors.RepositoryNotFoundException;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.StoredConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for which repositories the server opens, and which remotes it connects
 * to.
 */
class GitRepoGuardTest {

	private static final Pattern OPENS_A_REPOSITORY = Pattern
			.compile("\\bGit\\.open\\(|RepositoryBuilder|RepositoryCache");

	@TempDir
	Path tempDir;

	private Path mine;
	private Path other;

	@BeforeEach
	void setUp() throws Exception {
		mine = createRepository("mine");
		other = createRepository("other");
	}

	@Test
	void theRepositoryOfAFolderOpens() throws Exception {
		try (Git git = GitRepoGuard.open(mine.toFile())) {
			assertTrue(Files.isSameFile(mine, git.getRepository().getWorkTree().toPath()));
			assertEquals("mine", git.log().call().iterator().next().getFullMessage());
		}
	}

	@Test
	void aFolderWithoutARepositoryIsNotFound() throws Exception {
		Path subFolder = Files.createDirectory(mine.resolve("assets"));

		assertThrows(RepositoryNotFoundException.class, () -> GitRepoGuard.open(subFolder.toFile()));
	}

	@Test
	void aFolderReachedThroughALinkOpens() throws Exception {
		Path link = Files.createSymbolicLink(tempDir.resolve("volume"), mine);

		try (Git git = GitRepoGuard.open(link.toFile())) {
			assertEquals("mine", git.log().call().iterator().next().getFullMessage());
		}
	}

	@Test
	void hooksDoNotRun() throws Exception {
		assumeTrue(File.separatorChar == '/', "the hook is a shell script");
		Path ran = tempDir.resolve("ran");
		for (String name : new String[] { "pre-commit", "commit-msg", "post-commit" }) {
			Path hook = mine.resolve(".git/hooks").resolve(name);
			Files.createDirectories(hook.getParent());
			Files.writeString(hook, "#!/bin/sh\ntouch '" + ran + "'\n");
			assertTrue(hook.toFile().setExecutable(true));
		}

		try (Git git = GitRepoGuard.open(mine.toFile())) {
			commit(git, "second");
			assertEquals("second", git.log().call().iterator().next().getFullMessage());
		}

		assertFalse(Files.exists(ran));
	}

	@Test
	void hooksDoNotRunWhileTheRepositoryIsAlsoOpenElsewhere() throws Exception {
		assumeTrue(File.separatorChar == '/', "the hook is a shell script");
		Path ran = tempDir.resolve("ran");
		Path hook = mine.resolve(".git/hooks/pre-commit");
		Files.createDirectories(hook.getParent());
		Files.writeString(hook, "#!/bin/sh\ntouch '" + ran + "'\n");
		assertTrue(hook.toFile().setExecutable(true));

		try (Git elsewhere = Git.open(mine.toFile()); Git git = GitRepoGuard.open(mine.toFile())) {
			commit(git, "second");
		}

		assertFalse(Files.exists(ran));
	}

	@Test
	void aFilterDoesNotRun() throws Exception {
		Path ran = tempDir.resolve("ran");
		changeConfig(mine, config -> config.setString("filter", "mark", "clean", "touch '" + ran + "'; cat"));
		Files.writeString(mine.resolve(".gitattributes"), "*.txt filter=mark\n");
		Files.writeString(mine.resolve("new.txt"), "text");

		try (Git git = GitRepoGuard.open(mine.toFile())) {
			assertThrows(UnsupportedOperationException.class, () -> git.add().addFilepattern("new.txt").call());
		}

		assertFalse(Files.exists(ran));
	}

	@Test
	void aGitFileThatNamesAnotherRepositoryIsNotFollowed() throws Exception {
		Path folder = Files.createDirectory(tempDir.resolve("pointer"));
		Files.writeString(folder.resolve(".git"), "gitdir: " + other.resolve(".git") + "\n");

		assertThrows(RepositoryNotFoundException.class, () -> GitRepoGuard.open(folder.toFile()));
	}

	@Test
	void aLinkedGitFolderIsNotFollowed() throws Exception {
		Path folder = Files.createDirectory(tempDir.resolve("linked"));
		Files.createSymbolicLink(folder.resolve(".git"), other.resolve(".git"));

		assertThrows(RepositoryNotFoundException.class, () -> GitRepoGuard.open(folder.toFile()));
	}

	@ParameterizedTest
	@ValueSource(strings = { "objects", "refs", "refs/heads" })
	void aLinkInsideTheGitFolderIsRefused(String folder) throws Exception {
		Path own = mine.resolve(".git").resolve(folder);
		Files.move(own, tempDir.resolve("moved"));
		Files.createSymbolicLink(own, other.resolve(".git").resolve(folder));

		assertThrows(IOException.class, () -> GitRepoGuard.open(mine.toFile()));
	}

	@Test
	void aLinkedHookDoesNotKeepTheRepositoryFromOpening() throws Exception {
		Path hooks = Files.createDirectories(mine.resolve(".git/hooks"));
		Files.createSymbolicLink(hooks.resolve("pre-commit"), mine.resolve("file.txt"));

		try (Git git = GitRepoGuard.open(mine.toFile())) {
			assertEquals("mine", git.log().call().iterator().next().getFullMessage());
		}
	}

	@Test
	void theObjectsOfAnotherRepositoryAreRefused() throws Exception {
		Path alternates = mine.resolve(".git/objects/info/alternates");
		Files.createDirectories(alternates.getParent());
		Files.writeString(alternates, other.resolve(".git/objects") + "\n");

		assertThrows(IOException.class, () -> GitRepoGuard.open(mine.toFile()));
	}

	@Test
	void aLinkToOneObjectOfAnotherRepositoryIsRefused() throws Exception {
		String object;
		try (Git git = Git.open(other.toFile())) {
			object = git.getRepository().resolve("HEAD:file.txt").name();
		}
		String file = "objects/" + object.substring(0, 2) + "/" + object.substring(2);
		Path link = mine.resolve(".git").resolve(file);
		Files.createDirectories(link.getParent());
		Files.createSymbolicLink(link, other.resolve(".git").resolve(file));

		assertThrows(IOException.class, () -> GitRepoGuard.open(mine.toFile()));
	}

	@ParameterizedTest
	@CsvSource(nullValues = "-", value = { "include, -, path", "include, name, path", "core, -, excludesFile",
			"core, -, attributesFile", "http, -, cookieFile", "http, https://host/team/, cookieFile" })
	void aSettingThatNamesAnotherFileIsRefused(String section, String subsection, String name) throws Exception {
		Path file = Files.writeString(tempDir.resolve("settings"), "[user]\n\tname = Other\n");
		changeConfig(mine, config -> config.setString(section, subsection, name, file.toString()));

		assertThrows(IOException.class, () -> GitRepoGuard.open(mine.toFile()));
	}

	@Test
	void anotherWorkFolderIsRefused() throws Exception {
		changeConfig(mine, config -> config.setString("core", null, "worktree", other.toString()));

		assertThrows(IOException.class, () -> GitRepoGuard.open(mine.toFile()));
	}

	@Test
	void aCommonFolderOfAnotherRepositoryIsRefused() throws Exception {
		Files.writeString(mine.resolve(".git/commondir"), other.resolve(".git") + "\n");

		assertThrows(IOException.class, () -> GitRepoGuard.open(mine.toFile()));
	}

	@ParameterizedTest
	@ValueSource(strings = { "https://host/team/project.git", "ssh://git@host/team/project.git",
			"git@host:team/project.git" })
	void anAddressWithAHostIsOnTheNetwork(String address) {
		assertTrue(GitRepoGuard.isNetworkAddress(address));
	}

	@ParameterizedTest
	@ValueSource(strings = { "/srv/project/version", "file:///srv/project/version", "../other", "" })
	void aFolderIsNotOnTheNetwork(String address) {
		assertFalse(GitRepoGuard.isNetworkAddress(address));
	}

	@Test
	void noAddressIsNotOnTheNetwork() {
		assertFalse(GitRepoGuard.isNetworkAddress(null));
	}

	@ParameterizedTest
	@ValueSource(strings = { "https://github.com/team/project.git", "https://GitHub.com/team/project",
			"https://github.com:443/team/project.git", "https://user@github.com/team/project.git" })
	void anAddressOfGitHubIsRecognized(String address) {
		assertTrue(GitRepoGuard.isGitHubAddress(address));
	}

	@ParameterizedTest
	@NullSource
	@ValueSource(strings = { "http://github.com/team/project.git", "https://github.com:8443/team/project.git",
			"https://github.com.host/team/project.git", "https://github.com@host/team/project.git",
			"https://host/github.com/project.git", "git@github.com:team/project.git", "github.com", "" })
	void anotherAddressIsNotOfGitHub(String address) {
		assertFalse(GitRepoGuard.isGitHubAddress(address));
	}

	@Test
	void onlyTheGuardOpensARepository() throws Exception {
		try (Stream<Path> files = Files.walk(Path.of("src"))) {
			List<Path> others = files.filter(file -> file.toString().endsWith(".java"))
					.filter(file -> !file.endsWith("GitRepoGuard.java")).filter(GitRepoGuardTest::opensARepository)
					.toList();
			assertEquals(List.of(), others, "use GitRepoGuard.open in these classes");
		}
	}

	@Test
	void aCloneOfAServerFolderIsRefused() {
		File copy = tempDir.resolve("copy").toFile();

		assertThrows(IllegalArgumentException.class, () -> Git.cloneRepository().setURI(other.toString())
				.setDirectory(copy).setTransportConfigCallback(GitRepoGuard::requireNetworkAddress).call().close());
		assertFalse(new File(copy, "file.txt").exists());
	}

	@Test
	void aRemoteRewrittenToAServerFolderIsRefused() throws Exception {
		String address = "https://host/team/project.git";
		changeConfig(mine, config -> {
			config.setString("remote", "origin", "url", address);
			config.setString("url", other.toString(), "insteadOf", address);
		});

		try (Git git = GitRepoGuard.open(mine.toFile())) {
			assertThrows(IllegalArgumentException.class, () -> git.push().setRemote("origin")
					.setTransportConfigCallback(GitRepoGuard::requireNetworkAddress).call());
		}
	}

	private Path createRepository(String name) throws Exception {
		Path folder = Files.createDirectory(tempDir.resolve(name));
		try (Git git = Git.init().setDirectory(folder.toFile()).call()) {
			Files.writeString(folder.resolve("file.txt"), name);
			git.add().addFilepattern("file.txt").call();
			commit(git, name);
		}
		return folder;
	}

	private static void commit(Git git, String message) throws Exception {
		git.commit().setAllowEmpty(true).setMessage(message).setAuthor("Test", "test@test.com")
				.setCommitter("Test", "test@test.com").setSign(false).call();
	}

	private static void changeConfig(Path folder, ConfigChange change) throws Exception {
		try (Git git = Git.open(folder.toFile())) {
			Repository repository = git.getRepository();
			StoredConfig config = repository.getConfig();
			change.apply(config);
			config.save();
		}
	}

	private static boolean opensARepository(Path javaFile) {
		try {
			return OPENS_A_REPOSITORY.matcher(Files.readString(javaFile, StandardCharsets.ISO_8859_1)).find();
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	private interface ConfigChange {
		void apply(StoredConfig config);
	}
}
