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
package prerna.io.connector.jira;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.execptions.SemossPixelException;

/**
 * Tests that {@link JiraAttachmentReactor} attaches files of the insight folder
 * only, and checks the path before Jira is called.
 */
class JiraAttachmentReactorUnitTests {

	@TempDir
	Path server;

	private Path insightFolder;

	// every call to Jira, so that no test can reach a real site
	private MockedStatic<JiraHelper> jira;

	@BeforeEach
	void setup() throws Exception {
		insightFolder = Files.createDirectories(server.resolve("insight"));
		Files.writeString(insightFolder.resolve("screenshot.png"), "screenshot");
		Files.createDirectories(insightFolder.resolve("reports"));
		Files.writeString(insightFolder.resolve("reports/q1.png"), "first quarter");
		// next to the insight folder, and links to them from inside it
		Files.writeString(server.resolve("secret.png"), "secret");
		Files.createDirectories(server.resolve("insight-other"));
		Files.writeString(server.resolve("insight-other/secret.png"), "secret");
		Files.createSymbolicLink(insightFolder.resolve("link.png"), server.resolve("secret.png"));
		Files.createSymbolicLink(insightFolder.resolve("linked"), server.resolve("insight-other"));
		jira = mockStatic(JiraHelper.class);
	}

	@AfterEach
	void closeJira() {
		jira.close();
	}

	/** Runs the add action on issue ABC-1 and returns what the reactor returned. */
	private Object attach(String filePath) {
		AccessToken token = new AccessToken();
		token.setAccess_token("test-token");
		// the Jira site a call goes to is the id of its token
		token.setId("site");
		User user = mock(User.class);
		when(user.getAccessToken(any())).thenReturn(token);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		when(insight.getInsightFolder()).thenReturn(insightFolder.toString());

		JiraAttachmentReactor reactor = new JiraAttachmentReactor();
		reactor.setInsight(insight);
		NounStore store = new NounStore("all");
		store.makeGenRowStruct("action").addLiteral("add");
		store.makeGenRowStruct("jiraid").addLiteral("ABC-1");
		store.makeGenRowStruct("filePath").addLiteral(filePath);
		reactor.setNounStore(store);
		return reactor.execute().getValue();
	}

	@ParameterizedTest
	@CsvSource({ "screenshot.png, screenshot.png", "/screenshot.png, screenshot.png",
			"reports/q1.png, reports/q1.png" })
	void aFileInTheInsightFolderIsAttached(String filePath, String attached) throws Exception {
		String file = insightFolder.toRealPath().resolve(attached).toString();
		jira.when(() -> JiraHelper.addAttachment(eq("test-token"), anyString(), eq("ABC-1"), eq(file)))
				.thenReturn(Map.of("success", true));

		assertEquals(Map.of("success", true), attach(filePath));
	}

	@ParameterizedTest
	@ValueSource(strings = { "../secret.png", "reports/../../secret.png", "../insight-other/secret.png", "link.png",
			"linked/secret.png", "reports", "missing.png" })
	void anythingElseIsRefusedBeforeJiraIsCalled(String filePath) {
		SemossPixelException refused = assertThrows(SemossPixelException.class, () -> attach(filePath));

		assertEquals(
				"No file exists in the insight folder at: " + filePath + ". Paths are relative to the insight folder",
				refused.getMessage());
		jira.verifyNoInteractions();
	}

	@Test
	void theFullPathOfAFileOnTheServerIsNotAttached() {
		String filePath = server.resolve("secret.png").toString();

		SemossPixelException refused = assertThrows(SemossPixelException.class, () -> attach(filePath));

		assertTrue(refused.getMessage().startsWith("No file exists in the insight folder at: "), refused.getMessage());
		jira.verifyNoInteractions();
	}
}
