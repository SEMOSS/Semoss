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
package prerna.reactor.playwright;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.util.AssetUtility;

/**
 * A recording is read from and saved in the recordings folder of its own
 * project.
 */
class PlaywrightRecordingPathUnitTests {

	private static final String PROJECT_ID = "project-1";

	@TempDir
	Path assets;

	private MockedStatic<AssetUtility> assetFolders;

	@BeforeEach
	void setUpProject() {
		this.assetFolders = Mockito.mockStatic(AssetUtility.class);
		this.assetFolders.when(() -> AssetUtility.getProjectAssetsFolder(PROJECT_ID))
				.thenReturn(this.assets.toString());
	}

	@AfterEach
	void closeProject() {
		this.assetFolders.close();
	}

	@ParameterizedTest
	@ValueSource(strings = { "login", "login.json", " login.json " })
	void aRecordingIsNamedWithOrWithoutItsExtension(String name) {
		assertEquals(recordings().resolve("login.json"), PlaywrightUtility.resolveRecordingPath(PROJECT_ID, name));
	}

	@Test
	void aFullPathIsReadBelowTheRecordingsFolder() {
		String fullPath = recordings().resolve("login.json").toString();

		assertEquals(Path.of(recordings().toString(), fullPath),
				PlaywrightUtility.resolveRecordingPath(PROJECT_ID, fullPath));
	}

	@Test
	void aRecordingOutsideTheFolderIsRefused() throws Exception {
		Path secret = Files.writeString(this.assets.resolve("secret.json"), "{}");
		Files.createSymbolicLink(PlaywrightUtility.initRecordingsDir(PROJECT_ID).resolve("link.json"), secret);

		assertThrows(IllegalArgumentException.class,
				() -> PlaywrightUtility.resolveRecordingPath(PROJECT_ID, "../secret.json"));
		assertThrows(IllegalArgumentException.class,
				() -> PlaywrightUtility.resolveRecordingPath(PROJECT_ID, "link.json"));
	}

	private Path recordings() {
		return this.assets.resolve("recordings");
	}

}
