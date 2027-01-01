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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.AssetUtility;

/**
 * A recording is saved in its project, and the caller gets the name that the
 * other recording reactors take, never a path of the server.
 */
class SaveAllReactorUnitTests {

	private static final String PROJECT_ID = "project-1";
	private static final String SESSION_ID = "session-1";

	@TempDir
	Path assets;

	private Insight insight;
	private MockedStatic<AssetUtility> assetFolders;
	private MockedStatic<SecurityProjectUtils> projects;

	@BeforeEach
	void aRecordedSessionOfAUserWhoCanEditTheProject() {
		this.assetFolders = mockStatic(AssetUtility.class);
		this.assetFolders.when(() -> AssetUtility.getProjectAssetsFolder(PROJECT_ID))
				.thenReturn(this.assets.toString());
		this.projects = mockStatic(SecurityProjectUtils.class);
		this.projects.when(() -> SecurityProjectUtils.userCanEditProject(any(), eq(PROJECT_ID))).thenReturn(true);

		PlaywrightSession session = mock(PlaywrightSession.class);
		session.history = new StepsEnvelope("1", null, new HashMap<>());
		User user = mock(User.class);
		when(user.getPlaywrightSession(SESSION_ID)).thenReturn(session);
		this.insight = mock(Insight.class);
		when(this.insight.getUser()).thenReturn(user);
	}

	@AfterEach
	void closeMocks() {
		this.projects.close();
		this.assetFolders.close();
	}

	@Test
	void theFileNameOfTheRecordingIsReturned() {
		Object saved = save("My login");

		assertEquals("My_login.json", saved);
		assertTrue(Files.isRegularFile(this.assets.resolve("recordings/My_login.json")));
	}

	@Test
	void theReturnedNameFindsTheRecording() {
		String saved = (String) save("login");

		assertEquals("Login page", PlaywrightUtility.loadStepsFromFile(PROJECT_ID, saved).meta().title());
	}

	@Test
	void aRecordingThatCannotBeSavedIsAnErrorWithoutThePathOfTheServer() throws Exception {
		Files.createDirectories(this.assets.resolve("recordings/login.json"));

		RuntimeException failure = assertThrows(RuntimeException.class, () -> save("login"));

		assertEquals("Failed to save the recording login.json", failure.getMessage());
	}

	/** Saves the session under a name and gives what the reactor returned. */
	private Object save(String name) {
		SaveAllReactor reactor = new SaveAllReactor();
		reactor.In();
		NounStore store = reactor.getNounStore();
		Map.of(ReactorKeysEnum.PROJECT.getKey(), PROJECT_ID, "sessionId", SESSION_ID, "name", name, "title",
				"Login page").forEach((key, value) -> store.makeNoun(key).addLiteral(value));
		reactor.setInsight(this.insight);
		return reactor.execute().getValue();
	}

}
