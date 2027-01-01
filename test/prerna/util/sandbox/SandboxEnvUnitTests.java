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
package prerna.util.sandbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.StoredConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.util.openshell.OpenShellShellRunner;

/** Tests for the name and email of the commits made in a user's sandbox. */
class SandboxEnvUnitTests {

	@TempDir
	Path folder;

	@Test
	void commitsHaveTheNameAndEmailOfTheUser() {
		assertEquals(
				Map.of("GIT_AUTHOR_NAME", "Sam Smith", "GIT_AUTHOR_EMAIL", "sam@example.com", "GIT_COMMITTER_NAME",
						"Sam Smith", "GIT_COMMITTER_EMAIL", "sam@example.com"),
				SandboxEnv.gitIdentity(user("Sam Smith", "sam@example.com")));
	}

	@Test
	void theEmailStandsInForAMissingName() {
		assertEquals("sam", SandboxEnv.gitIdentity(user(null, "sam@example.com")).get("GIT_AUTHOR_NAME"));
		assertEquals("sam", SandboxEnv.gitIdentity(user(" ", "sam@example.com")).get("GIT_COMMITTER_NAME"));
		assertEquals("sam", SandboxEnv.gitIdentity(user(null, "sam")).get("GIT_AUTHOR_NAME"));
	}

	@Test
	void aSandboxWithoutAUserNamesNobody() {
		assertTrue(SandboxEnv.gitIdentity(null).isEmpty());
	}

	@Test
	@DisabledOnOs(OS.WINDOWS)
	void aCommitIsTheUsersInARepositoryThatNamesSomeoneElse() throws Exception {
		createRepositoryOf("Alex Jones", "alex@example.com");

		ProcessBuilder commit = new ProcessBuilder("git", "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-m",
				"a change");
		commit.environment().putAll(ShellExecutor.createChrootEnvironment(user("Sam Smith", "sam@example.com")));
		// the tests have no chroot, so git is found where this machine has it
		commit.environment().put("PATH", System.getenv("PATH"));
		run(commit);

		assertEquals("Sam Smith <sam@example.com>, Sam Smith <sam@example.com>",
				run(new ProcessBuilder("git", "log", "--format=%an <%ae>, %cn <%ce>")));
	}

	@Test
	@DisabledOnOs(OS.WINDOWS)
	void gitWorksInAChrootWhereTheFilesBelongToAnotherOwner() throws Exception {
		createRepositoryOf("Alex Jones", "alex@example.com");

		ProcessBuilder status = new ProcessBuilder("git", "status", "--short");
		status.environment().putAll(ShellExecutor.createChrootEnvironment(user("Sam Smith", "sam@example.com")));
		// the tests have no chroot, so git is found where this machine has it
		status.environment().put("PATH", System.getenv("PATH"));
		// git's own tests use this to make every folder look like someone else's
		status.environment().put("GIT_TEST_ASSUME_DIFFERENT_OWNER", "1");

		assertEquals("", run(status));
	}

	@Test
	@DisabledOnOs(OS.WINDOWS)
	void anOpenShellCommandHasTheNameAndEmailOfTheUser() throws Exception {
		Map<String, String> identity = SandboxEnv.gitIdentity(user("Sam O'Neil", "sam@example.com"));
		List<String> arguments = OpenShellShellRunner.describeCommand("sandbox", identity, this.folder.toString(),
				"echo \"$GIT_AUTHOR_NAME, $GIT_COMMITTER_EMAIL\"");

		// what follows the -- is what runs inside the sandbox
		List<String> inside = arguments.subList(arguments.indexOf("--") + 1, arguments.size());
		assertTrue(run(new ProcessBuilder(inside)).endsWith("Sam O'Neil, sam@example.com"));
	}

	private void createRepositoryOf(String name, String email) throws Exception {
		try (Git git = Git.init().setDirectory(this.folder.toFile()).call()) {
			StoredConfig config = git.getRepository().getConfig();
			config.setString("user", null, "name", name);
			config.setString("user", null, "email", email);
			config.save();
		}
	}

	/**
	 * Runs a program in the test's folder, checks that it worked and returns what
	 * it printed.
	 */
	private String run(ProcessBuilder program) throws Exception {
		Path printed = Files.createTempFile("sandbox-env-", ".out");
		try {
			int exitCode = program.directory(this.folder.toFile()).redirectErrorStream(true)
					.redirectOutput(printed.toFile()).start().waitFor();
			String output = Files.readString(printed, StandardCharsets.UTF_8).trim();
			assertEquals(0, exitCode, output);
			return output;
		} finally {
			Files.deleteIfExists(printed);
		}
	}

	private static User user(String name, String email) {
		AccessToken login = new AccessToken();
		login.setProvider(AuthProvider.GITHUB);
		login.setId("user");
		login.setUsername(name);
		login.setEmail(email);
		User user = new User();
		user.setAccessToken(login);
		return user;
	}
}
