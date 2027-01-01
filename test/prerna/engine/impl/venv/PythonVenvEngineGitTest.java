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
package prerna.engine.impl.venv;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import org.eclipse.jgit.api.Git;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.security.SecretRedactor;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.git.LocalGitServer;

/** Tests for the requirements file a Python environment gets from git. */
class PythonVenvEngineGitTest {

	private static final String ENGINE_ID = "venv-git-engine";
	private static final String LOGIN_PASSWORD = "venv-git-login-1";

	@TempDir
	Path tempDir;

	private Path remote;

	@BeforeEach
	void createRemote() throws Exception {
		this.remote = Files.createDirectory(this.tempDir.resolve("remote"));
		Files.writeString(this.remote.resolve("requirements.txt"), "pandas\n");
		try (Git git = Git.init().setDirectory(this.remote.toFile()).setInitialBranch("main").call()) {
			git.add().addFilepattern("requirements.txt").call();
			git.commit().setSign(false).setMessage("first").setAuthor("Test", "test@example.com")
					.setCommitter("Test", "test@example.com").call();
		}
	}

	@AfterEach
	void forgetThePassword() {
		// opening an engine records its password, which logs then mask
		SecretRedactor.forgetSecrets(ENGINE_ID);
	}

	@Test
	void theRequirementsFileComesFromTheRemote() throws Exception {
		try (LocalGitServer server = new LocalGitServer(this.remote)) {
			server.requireLogin("user", LOGIN_PASSWORD);

			openEngine(server.address()).pullRequirementsFile();
		}

		assertEquals("pandas\n", Files.readString(requirementsFile()));
	}

	@Test
	void aRemoteThatIsAServerFolderIsRefused() throws Exception {
		PythonVenvEngine engine = openEngine(this.remote.toString());

		assertThrows(IllegalArgumentException.class, engine::pullRequirementsFile);

		assertFalse(Files.exists(requirementsFile()));
	}

	private PythonVenvEngine openEngine(String remoteAddress) throws Exception {
		Properties settings = new Properties();
		settings.setProperty(Constants.ENGINE, ENGINE_ID);
		settings.setProperty(Constants.ENGINE_ALIAS, "Mine");
		settings.setProperty(Constants.GIT_DEFAULT_BRANCH, "main");
		settings.setProperty("REMOTE_URL", remoteAddress);
		settings.setProperty(Constants.USERNAME, "user");
		settings.setProperty(Constants.PASSWORD, LOGIN_PASSWORD);
		PythonVenvEngine engine = new PythonVenvEngine();
		try (MockedStatic<EngineUtility> folders = mockStatic(EngineUtility.class, CALLS_REAL_METHODS)) {
			folders.when(() -> EngineUtility.getSpecificEngineBaseFolder(any(), anyString(), anyString()))
					.thenReturn(this.tempDir.resolve("engine").toString());
			engine.open(settings);
		}
		return engine;
	}

	private Path requirementsFile() {
		return this.tempDir.resolve("engine/version/requirements.txt");
	}
}
