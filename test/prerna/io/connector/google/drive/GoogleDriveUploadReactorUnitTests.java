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
package prerna.io.connector.google.drive;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.om.Insight;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.sablecc2.om.NounStore;
import prerna.security.HttpHelperUtility;

class GoogleDriveUploadReactorUnitTests {

	@TempDir
	Path insightFolder;

	private Insight insight;
	private MockedStatic<HttpHelperUtility> http;
	// what was sent to Google Drive, or null when nothing was
	private String sent;

	@BeforeEach
	void setup() throws Exception {
		Files.createDirectories(insightFolder.resolve("reports"));
		Files.writeString(insightFolder.resolve("reports/q1.txt"), "first quarter");

		AccessToken token = new AccessToken();
		token.setAccess_token("test-token");
		User user = mock(User.class);
		when(user.getAccessToken(AuthProvider.GOOGLE)).thenReturn(token);
		insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		when(insight.getInsightFolder()).thenReturn(insightFolder.toString());

		http = mockStatic(HttpHelperUtility.class);
		http.when(() -> HttpHelperUtility.postRequestBytesBody(anyString(), anyMap(), any(byte[].class), any(),
				isNull(), isNull(), isNull())).thenAnswer(call -> {
					sent = new String(call.<byte[]>getArgument(2), StandardCharsets.UTF_8);
					return "{\"id\":\"drive-1\"}";
				});
	}

	@AfterEach
	void cleanup() {
		http.close();
	}

	private Map<?, ?> upload(String filePath) {
		GoogleDriveUploadReactor reactor = new GoogleDriveUploadReactor();
		reactor.setInsight(insight);
		NounStore store = new NounStore("all");
		store.makeGenRowStruct("name").addLiteral("Quarter.txt");
		store.makeGenRowStruct("filePath").addLiteral(filePath);
		reactor.setNounStore(store);
		return (Map<?, ?>) reactor.execute().getValue();
	}

	@ParameterizedTest
	@ValueSource(strings = { "reports/q1.txt", "/reports/q1.txt", "reports\\q1.txt", "reports/../reports/q1.txt" })
	void aFileInTheInsightFolderIsUploaded(String filePath) {
		Map<?, ?> output = upload(filePath);

		assertEquals(Map.of("id", "drive-1", "success", true), output);
		assertTrue(sent.contains("first quarter"), sent);
		assertTrue(sent.contains("\"name\":\"Quarter.txt\""), sent);
	}

	@Test
	void anAgentAsksBeforeItUploadsAFile() {
		assertEquals(MCPUtility.MCPExecution.ASK.getValue(), new GoogleDriveUploadReactor().asMcpTool()
				.getJSONObject("_meta").getString(MCPUtility.SMSS_MCP_EXECUTION));
	}
}
