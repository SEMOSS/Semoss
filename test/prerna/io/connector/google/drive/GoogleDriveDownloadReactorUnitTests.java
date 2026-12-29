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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.HttpHelperUtility;

/**
 * Checks that a file downloaded from Google Drive can only be saved in the
 * insight folder.
 */
class GoogleDriveDownloadReactorUnitTests {

	@TempDir
	Path server;

	private Path insightFolder;
	private Insight insight;
	private MockedStatic<HttpHelperUtility> http;

	@BeforeEach
	void setup() throws Exception {
		insightFolder = Files.createDirectories(server.resolve("insight"));
		Files.createDirectories(insightFolder.resolve("reports"));
		// next to the insight folder, where nothing may be written
		Files.createDirectories(server.resolve("insight-other"));

		AccessToken token = new AccessToken();
		token.setAccess_token("test-token");
		User user = mock(User.class);
		when(user.getAccessToken(AuthProvider.GOOGLE)).thenReturn(token);
		insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		when(insight.getInsightFolder()).thenReturn(insightFolder.toString());

		http = mockStatic(HttpHelperUtility.class);
		http.when(() -> HttpHelperUtility.getRequestBytes(anyString(), anyMap(), isNull(), isNull(), isNull()))
				.thenReturn("from drive".getBytes(StandardCharsets.UTF_8));
	}

	@AfterEach
	void cleanup() {
		http.close();
	}

	private Map<?, ?> download(String filePath, String fileName) {
		GoogleDriveDownloadReactor reactor = new GoogleDriveDownloadReactor();
		reactor.setInsight(insight);
		NounStore store = new NounStore("all");
		store.makeGenRowStruct("id").addLiteral("drive-1");
		store.makeGenRowStruct("filePath").addLiteral(filePath);
		if (fileName != null) {
			store.makeGenRowStruct("fileName").addLiteral(fileName);
		}
		reactor.setNounStore(store);
		return (Map<?, ?>) reactor.execute().getValue();
	}

	/** Every file on the server, relative to its root. */
	private List<String> files() throws IOException {
		try (Stream<Path> paths = Files.walk(server)) {
			return paths.filter(Files::isRegularFile).map(path -> server.relativize(path).toString().replace('\\', '/'))
					.sorted().toList();
		}
	}

	@ParameterizedTest
	@CsvSource(nullValues = "none", value = { "q1.txt, none, q1.txt", "/q1.txt, none, q1.txt",
			"reports/q1.txt, none, reports/q1.txt", "reports, q1.txt, reports/q1.txt", "/, q1.txt, q1.txt",
			"., q1.txt, q1.txt", "new/folder, q1.txt, new/folder/q1.txt", "new\\folder, q1.txt, new/folder/q1.txt",
			"q1.txt, ' ', q1.txt" })
	void aFileIsSavedInTheInsightFolder(String filePath, String fileName, String saved) throws Exception {
		Map<?, ?> output = download(filePath, fileName);

		assertEquals(Map.of("id", "drive-1", "success", true, "filePath", saved), output);
		assertEquals(List.of("insight/" + saved), files());
		assertEquals("from drive", Files.readString(insightFolder.resolve(saved)));
	}

	@ParameterizedTest
	@CsvSource(nullValues = "none", value = { "../stolen.txt, none", "/../stolen.txt, none",
			"reports/../../stolen.txt, none", "..\\stolen.txt, none", "../insight-other/stolen.txt, none",
			"reports, ../../stolen.txt", "reports, ..\\..\\stolen.txt", ".., stolen.txt", "/, none", "., none" })
	void aPathOutsideTheInsightFolderIsRefusedBeforeTheDownload(String filePath, String fileName) throws Exception {
		assertThrows(SemossPixelException.class, () -> download(filePath, fileName));

		http.verifyNoInteractions();
		assertEquals(List.of(), files());
	}

	@Test
	void theFullPathOfAFileOnTheServerIsSavedInTheInsightFolder() throws Exception {
		Path outside = server.resolve("stolen.txt");

		Map<?, ?> output = download(outside.toString().replace('\\', '/').replaceFirst("^[A-Za-z]:", ""), null);

		assertFalse(Files.exists(outside));
		assertTrue(Files.isRegularFile(insightFolder.resolve(String.valueOf(output.get("filePath")))));
	}

	@Test
	void aLinkOutOfTheInsightFolderIsRefused() throws Exception {
		Path kept = Files.writeString(server.resolve("insight-other/kept.txt"), "kept");
		Files.createSymbolicLink(insightFolder.resolve("link.txt"), kept);
		Files.createSymbolicLink(insightFolder.resolve("linked"), server.resolve("insight-other"));

		assertThrows(SemossPixelException.class, () -> download("link.txt", null));
		assertThrows(SemossPixelException.class, () -> download("linked", "kept.txt"));
		assertThrows(SemossPixelException.class, () -> download("linked/new.txt", null));

		http.verifyNoInteractions();
		assertEquals("kept", Files.readString(kept));
		assertFalse(Files.exists(server.resolve("insight-other/new.txt")));
	}

	@Test
	void aFolderNeedsTheNameToSaveTheFileAs() {
		SemossPixelException refused = assertThrows(SemossPixelException.class, () -> download("/reports", null));

		assertEquals("The file path names a folder, so it has to end in the name to save the file as: reports",
				refused.getMessage());
		http.verifyNoInteractions();
	}
}
