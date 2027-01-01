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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockStatic;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;

/**
 * Tests for when the terminal's working folder counts as a folder on the
 * server.
 */
class CmdExecUtilServerFolderTest {

	private static final String MINE = "1234-mine";
	private static final String OTHER = "1234-other";

	@TempDir
	Path tempDir;

	private final User user = new User();
	private Properties savedSettings;
	private MockedStatic<SecurityProjectUtils> projects;
	private Path base;
	private Path mine;
	private Path other;
	private Path insightFolder;

	@BeforeEach
	void setUp() throws IOException {
		base = Files.createDirectories(tempDir.toRealPath().resolve("semosshome"));
		mine = Files.createDirectories(base.resolve("project/Mine__" + MINE + "/app_root/version"));
		other = Files.createDirectories(base.resolve("project/Other__" + OTHER + "/app_root/version"));
		insightFolder = Files.createDirectories(base.resolve("InsightCache/session/insight"));

		savedSettings = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, base.toString());
		DIHelper.getInstance().setCoreProp(settings);

		projects = mockStatic(SecurityProjectUtils.class);
		projects.when(() -> SecurityProjectUtils.userCanEditProject(any(), any())).thenReturn(false);
		projects.when(() -> SecurityProjectUtils.userCanEditProject(user, MINE)).thenReturn(true);
	}

	@AfterEach
	void tearDown() {
		projects.close();
		DIHelper.getInstance().setCoreProp(savedSettings);
	}

	@Test
	void aFolderOfAProjectTheUserCanEditIsFound() {
		assertEquals(mine, findFrom(mine.toString()));
	}

	@Test
	void aFolderOfAProjectTheUserCannotEditIsNotFound() {
		assertNull(findFrom(other.toString()));
	}

	@Test
	void aPathThatClimbsToAnotherProjectIsNotFound() {
		assertNull(findFrom(mine + "/../../../Other__" + OTHER + "/app_root/version"));
	}

	@Test
	void aLinkToAnotherProjectIsNotFound() throws IOException {
		Path link = Files.createSymbolicLink(mine.resolve("linked"), other);

		assertNull(findFrom(link.toString()));
	}

	@Test
	void theInsightsFolderIsFound() {
		assertEquals(insightFolder, findFrom(insightFolder.toString()));
	}

	@Test
	void anotherInsightsFolderIsNotFound() throws IOException {
		Path another = Files.createDirectories(base.resolve("InsightCache/session/another"));

		assertNull(findFrom(another.toString()));
	}

	@Test
	void theRootOfTheSandboxIsNotFound() {
		assertNull(findFrom("/"));
	}

	@Test
	void aFolderOnlyTheSandboxHasIsNotFound() {
		assertNull(findFrom(mine + "/only-in-the-sandbox"));
	}

	@Test
	void aProjectsInsightFolderNeedsEditAccessToTheProject() throws IOException {
		Path savedInsight = Files.createDirectories(other.resolve("insight"));
		CmdExecUtil terminal = new CmdExecUtil(null, "insight", savedInsight.toString());

		assertNull(terminal.findEditableServerFolder(user, savedInsight.toString()));
	}

	private Path findFrom(String workingDir) {
		return new CmdExecUtil(null, "insight", workingDir).findEditableServerFolder(user, insightFolder.toString());
	}
}
