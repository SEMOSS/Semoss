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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.util.Constants;
import prerna.util.EngineUtility;

/**
 * Tests for the pip commands of a Python environment, with a script in the
 * place of pip.
 */
@DisabledOnOs(OS.WINDOWS)
class PythonVenvEnginePackagesTest {

	private static final Duration LIMIT = Duration.ofSeconds(30);
	private static final Map<String, Object> PANDAS = Map.of("packageName", "pandas");

	/** Prints about 400 KB, more than a pipe holds. */
	private static final String PRINT_A_LOT = """
			i=0
			while [ $i -lt 8000 ]; do
			  echo "Collecting a package with a name that is fifty long"
			  i=$((i+1))
			done
			""";

	@TempDir
	Path tempDir;

	private PythonVenvEngine engine;

	@BeforeEach
	void openEngine() throws Exception {
		Properties settings = new Properties();
		settings.setProperty(Constants.ENGINE, "venv-packages-engine");
		settings.setProperty(Constants.ENGINE_ALIAS, "Mine");
		this.engine = new PythonVenvEngine();
		try (MockedStatic<EngineUtility> folders = mockStatic(EngineUtility.class, CALLS_REAL_METHODS)) {
			folders.when(() -> EngineUtility.getSpecificEngineBaseFolder(any(), anyString(), anyString()))
					.thenReturn(this.tempDir.toString());
			this.engine.open(settings);
		}
	}

	@Test
	void anInstallThatPrintsALotFinishes() throws Exception {
		writePip(PRINT_A_LOT);

		assertTimeoutPreemptively(LIMIT, () -> this.engine.addPackage(PANDAS));
	}

	@Test
	void aFailedInstallShowsAllThatPipPrinted() throws Exception {
		writePip(PRINT_A_LOT + "echo \"no version of $2 matches\" >&2\nexit 1\n");

		RuntimeException error = assertTimeoutPreemptively(LIMIT,
				() -> assertThrows(RuntimeException.class, () -> this.engine.addPackage(PANDAS)));

		assertTrue(error.getMessage().startsWith("Collecting"));
		assertTrue(error.getMessage().endsWith("no version of pandas matches"));
	}

	@Test
	void aFailedUninstallShowsWhatPipPrinted() throws Exception {
		writePip("echo \"$1 $2 $3\"\nexit 2\n");

		RuntimeException error = assertThrows(RuntimeException.class, () -> this.engine.removePackage(PANDAS));

		assertEquals("uninstall pandas -y", error.getMessage());
	}

	@Test
	void anUninstallThatWorksHasNoError() throws Exception {
		writePip("exit 0\n");

		assertDoesNotThrow(() -> this.engine.removePackage(PANDAS));
	}

	@Test
	void theListOfPackagesLeavesOutTheNoticesOfPip() throws Exception {
		writePip("echo 'A new release of pip is available' >&2\n"
				+ "echo '[{\"name\": \"pandas\", \"version\": \"2.2.3\"}]'\n");

		assertEquals(List.of(Map.of("name", "pandas", "version", "2.2.3")), this.engine.listPackages());
	}

	private void writePip(String script) throws Exception {
		Path pip = this.tempDir.resolve("version/bin/pip3");
		Files.createDirectories(pip.getParent());
		Files.writeString(pip, "#!/bin/sh\n" + script);
		assertTrue(pip.toFile().setExecutable(true));
	}
}
