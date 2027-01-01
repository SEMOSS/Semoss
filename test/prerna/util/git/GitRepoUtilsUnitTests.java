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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.StoredConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Which file of a repository a path names when files are added, removed and
 * read from an older version, where a new repository is made, and which remote
 * a branch uses.
 */
class GitRepoUtilsUnitTests {

	@TempDir
	Path folder;

	private Path repository;
	private Git git;

	@BeforeEach
	void makeRepository() throws Exception {
		this.repository = Files.createDirectories(this.folder.toRealPath().resolve("app_root/version"));
		this.git = Git.init().setDirectory(this.repository.toFile()).call();
	}

	@AfterEach
	void closeRepository() {
		this.git.close();
	}

	@ParameterizedTest
	@ValueSource(strings = { "assets/report.csv", "assets/conversion.csv", "assets/versions.csv",
			"assets/version/report.csv" })
	void aFileIsAddedAndRemovedByAnyOfItsPaths(String file) throws Exception {
		Path onDisk = write(file, "one");
		for (String path : List.of(file, "/version/" + file, "version/" + file, onDisk.toString())) {
			GitRepoUtils.addSpecificFiles(this.repository.toString(), List.of(path));
			assertEquals(Set.of(file), this.git.status().call().getAdded(), path);

			GitDestroyer.removeSpecificFiles(this.repository.toString(), false, List.of(path));
			assertTrue(this.git.status().call().getAdded().isEmpty(), path);
			assertTrue(Files.exists(onDisk), path);
		}
	}

	@Test
	void aFileIsReadTheWayItWasInAVersion() throws Exception {
		write("assets/note.txt", "first");
		commitAll("one");
		write("assets/note.txt", "second");
		commitAll("two");

		List<Map<String, Object>> commits = GitRepoUtils.getCommits(this.repository.toString(), "assets/note.txt");
		assertEquals(List.of("two", "one"), commits.stream().map(commit -> commit.get("message")).toList());
		String first = commits.get(1).get("id").toString();

		assertEquals("first", GitRepoUtils.getFile(first, "assets/note.txt", this.repository.toString()));
		assertArrayEquals("first".getBytes(StandardCharsets.UTF_8),
				GitRepoUtils.getBinary(first, "assets/note.txt", this.repository.toString()));
	}

	@Test
	void aVersionThatIsNotThereOrDoesNotHaveTheFileIsRefused() throws Exception {
		write("assets/note.txt", "first");
		commitAll("one");
		String repositoryFolder = this.repository.toString();
		String version = GitRepoUtils.getCommits(repositoryFolder, null).get(0).get("id").toString();

		for (String file : List.of("assets/other.txt", "../secret.txt")) {
			assertThrows(IllegalArgumentException.class, () -> GitRepoUtils.getFile(version, file, repositoryFolder));
			assertThrows(IllegalArgumentException.class, () -> GitRepoUtils.getBinary(version, file, repositoryFolder));
		}
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> GitRepoUtils.getFile("zzzzzz", "assets/note.txt", repositoryFolder));
		assertFalse(refused.getMessage().contains(repositoryFolder));
	}

	@Test
	void aNewRepositoryIsNotMadeThroughALink() throws Exception {
		Path project = Files.createDirectories(this.folder.resolve("other/version"));
		Path elsewhere = this.folder.resolve("elsewhere");
		Files.createSymbolicLink(project.resolve(".git"), elsewhere.resolve("repository"));
		Files.createSymbolicLink(project.resolve(".gitignore"), elsewhere.resolve("ignored"));
		Files.createDirectories(elsewhere);

		GitRepoUtils.init(project.toString());

		try (Stream<Path> made = Files.list(elsewhere)) {
			assertEquals(List.of(), made.toList());
		}
	}

	@Test
	void theRemoteOfABranchIsTheOneItTracksOrOrigin() throws Exception {
		StoredConfig settings = this.git.getRepository().getConfig();
		settings.setString("remote", "origin", "url", "https://host/team/mine.git");
		settings.setString("remote", "team", "url", "https://host/team/shared.git");
		settings.save();
		String repositoryFolder = this.repository.toString();

		assertEquals("https://host/team/mine.git", GitRepoUtils.getConfigRemoteURL(repositoryFolder, null));
		assertEquals("https://host/team/shared.git", GitRepoUtils.getConfigRemoteURL(repositoryFolder, "team"));
		assertNull(GitRepoUtils.getConfigRemoteURL(repositoryFolder, "missing"));

		settings.setString("branch", this.git.getRepository().getBranch(), "remote", "team");
		settings.save();

		assertEquals("https://host/team/shared.git", GitRepoUtils.getConfigRemoteURL(repositoryFolder, null));
	}

	private Path write(String file, String text) throws Exception {
		Path path = this.repository.resolve(file);
		Files.createDirectories(path.getParent());
		return Files.writeString(path, text);
	}

	private void commitAll(String message) throws Exception {
		this.git.add().addFilepattern(".").call();
		this.git.commit().setMessage(message).setAuthor("Test", "test@example.com").setSign(false).call();
	}
}
