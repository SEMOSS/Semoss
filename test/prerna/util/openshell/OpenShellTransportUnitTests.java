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
package prerna.util.openshell;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

/** Tests for the script that prepares the SEMOSS home inside a new sandbox. */
@DisabledOnOs(OS.WINDOWS)
class OpenShellTransportUnitTests {

	@TempDir
	private Path folder;

	@Test
	void theHomeIsMadeWithPyLinkedToTheImagesCopy() throws IOException, InterruptedException {
		Path imagePy = Files.createDirectories(this.folder.resolve("image/py"));
		Files.writeString(imagePy.resolve("semoss_automation_runtime.py"), "x = 1");
		Path home = this.folder.resolve("Users/me/semoss");

		assertEquals(0, prepare(home, imagePy));
		assertEquals(0, prepare(home, imagePy), "preparing a home twice must work");

		assertTrue(Files.isSymbolicLink(home.resolve("py")));
		assertTrue(Files.isRegularFile(home.resolve("py/semoss_automation_runtime.py")));
		assertFalse(Files.exists(imagePy.resolve("py")), "a second link was made inside the image's folder");
	}

	@Test
	void aPyFolderTheHomeAlreadyHasIsKept() throws IOException, InterruptedException {
		Path imagePy = Files.createDirectories(this.folder.resolve("image/py"));
		Path home = this.folder.resolve("home");
		Files.createDirectories(home.resolve("py"));

		assertEquals(0, prepare(home, imagePy));

		assertFalse(Files.isSymbolicLink(home.resolve("py")));
		assertFalse(Files.exists(home.resolve("py/py")));
	}

	private static int prepare(Path home, Path imagePy) throws IOException, InterruptedException {
		return new ProcessBuilder("sh", "-c", OpenShellTransport.PREPARE_HOME_SCRIPT, "sh", home.toString(),
				imagePy.toString()).inheritIO().start().waitFor();
	}
}
