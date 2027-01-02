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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.StoredConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class GitBranchWorkspaceTest {

	@TempDir
	Path temp;

	private File main;
	private File workspace;

	@BeforeEach
	void setUp() throws Exception {
		this.main = this.temp.resolve("version").toFile();
		this.workspace = this.temp.resolve("branches/dev/version").toFile();
		Git.init().setDirectory(this.main).setInitialBranch("main").call().close();
		commit(this.main, "page.txt", "live");
		GitBranchWorkspace.createBranch(this.main, "dev", "HEAD");
	}

	@Test
	void creatingABranchLeavesTheMainFolderAlone() throws Exception {
		assertEquals("main", GitBranchWorkspace.currentBranch(this.main));
	}

	@Test
	void editsOnABranchStayOutOfTheMainFolderAndReachTheRepository() throws Exception {
		GitBranchWorkspace.ensure(this.main, this.workspace, "dev");
		commit(this.workspace, "page.txt", "draft");
		GitBranchWorkspace.publishBack(this.main, this.workspace, "dev");

		assertEquals("live", read(this.main));
		assertEquals("draft", read(this.workspace));
		try (Git git = Git.open(this.main)) {
			git.checkout().setName("dev").call();
		}
		assertEquals("draft", read(this.main));
	}

	@Test
	void theCheckedOutBranchIsNeverWrittenFromAWorkspace() throws Exception {
		GitBranchWorkspace.ensure(this.main, this.workspace, "dev");
		assertThrows(IllegalStateException.class,
				() -> GitBranchWorkspace.publishBack(this.main, this.workspace, "main"));
	}

	@Test
	void aWorkspaceCatchesUpWhenTheBranchMovedInTheMainFolder() throws Exception {
		GitBranchWorkspace.ensure(this.main, this.workspace, "dev");
		try (Git git = Git.open(this.main)) {
			git.checkout().setName("dev").call();
			commit(this.main, "page.txt", "newer");
			git.checkout().setName("main").call();
		}
		GitBranchWorkspace.ensure(this.main, this.workspace, "dev");
		assertEquals("newer", read(this.workspace));
	}

	@Test
	void theSettingsOfABranchFolderCannotBringInAnotherProject() throws Exception {
		GitBranchWorkspace.ensure(this.main, this.workspace, "dev");
		File other = this.temp.resolve("other").toFile();
		Git.init().setDirectory(other).setInitialBranch("dev").call().close();
		commit(other, "secret.txt", "another project");
		try (Git git = Git.open(this.main)) {
			git.checkout().setName("dev").call();
			commit(this.main, "page.txt", "newer");
			git.checkout().setName("main").call();
		}

		// the remote an editor changed is not used
		setting(this.workspace, "remote", "origin", "url", other.toURI().toString());
		GitBranchWorkspace.ensure(this.main, this.workspace, "dev");
		assertEquals("newer", read(this.workspace));
		assertNull(resolve(this.workspace, "another project", other));

		// and neither is an address that replaces the one of the branch folder
		commit(this.workspace, "page.txt", "draft");
		setting(this.main, "remote", this.workspace.toURI().toString(), "url", other.toURI().toString());
		assertThrows(IllegalArgumentException.class,
				() -> GitBranchWorkspace.publishBack(this.main, this.workspace, "dev"));
		assertNull(resolve(this.main, "another project", other));
	}

	/** The commit of another repository, when this one has it too. */
	private static ObjectId resolve(File folder, String message, File other) throws Exception {
		try (Git from = Git.open(other); Git git = Git.open(folder)) {
			ObjectId commit = from.getRepository().resolve("HEAD");
			assertEquals(message, from.getRepository().parseCommit(commit).getFullMessage());
			return git.getRepository().getObjectDatabase().has(commit) ? commit : null;
		}
	}

	private static void setting(File folder, String section, String name, String key, String value) throws Exception {
		try (Git git = Git.open(folder)) {
			StoredConfig settings = git.getRepository().getConfig();
			settings.setString(section, name, key, value);
			settings.save();
		}
	}

	@Test
	void anUnknownBranchHasNoWorkspace() {
		assertThrows(IllegalArgumentException.class,
				() -> GitBranchWorkspace.ensure(this.main, this.workspace, "nope"));
	}

	@Test
	void onlyAChangeThatPassesTheTestIsRestored() throws Exception {
		Files.writeString(this.main.toPath().resolve("page.txt"), "live injected");
		GitBranchWorkspace.restoreIfOnly(this.main, "page.txt", (committed, current) -> false);
		assertEquals("live injected", read(this.main));
		GitBranchWorkspace.restoreIfOnly(this.main, "page.txt", (committed, current) -> true);
		assertEquals("live", read(this.main));
	}

	private static void commit(File folder, String name, String text) throws Exception {
		Files.writeString(folder.toPath().resolve(name), text);
		try (Git git = Git.open(folder)) {
			git.add().addFilepattern(name).call();
			git.commit().setSign(false).setAuthor("t", "t@example.invalid").setCommitter("t", "t@example.invalid")
					.setMessage(text).call();
		}
	}

	private static String read(File folder) throws Exception {
		return Files.readString(folder.toPath().resolve("page.txt"));
	}
}
