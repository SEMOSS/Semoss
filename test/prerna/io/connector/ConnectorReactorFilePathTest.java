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
package prerna.io.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import prerna.io.connector.google.drive.GoogleDriveUploadReactor;
import prerna.io.connector.google.gmail.GoogleGmailSendMailReactor;
import prerna.io.connector.ms.onedrive.MicrosoftOneDriveUploadFileReactor;
import prerna.io.connector.ms.outlook.MicrosoftOutlookSendMailReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsSendChatMessageReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsUploadFileReactor;

/**
 * Checks that a tool that sends a file to a provider only sends one from the
 * insight folder.
 */
class ConnectorReactorFilePathTest {

	private static final Map<String, Object> EMAIL = Map.of("to", List.of("person@example.com"), "subject", "Reports",
			"body", "Attached.");
	private static final Map<String, Object> CHAT_MESSAGE = Map.of("chatId", "chat-1", "message", "Attached.");

	/**
	 * One key of a tool that names a file to send.
	 *
	 * @param reactor the reactor
	 * @param key     the key that names the file
	 * @param inputs  the other inputs of a call that works
	 */
	private record Upload(Class<?> reactor, String key, Map<String, Object> inputs) {

		@Override
		public String toString() {
			return this.reactor.getSimpleName() + " " + this.key;
		}
	}

	// JiraAttachmentReactor has its own test, since ConnectorReactorRunner does not
	// stub the call its upload makes
	private static final List<Upload> UPLOADS = List.of(
			new Upload(GoogleDriveUploadReactor.class, "filePath", Map.of("name", "Quarter.png")),
			new Upload(MicrosoftOneDriveUploadFileReactor.class, "filePath", Map.of()),
			new Upload(MicrosoftTeamsUploadFileReactor.class, "filePath",
					Map.of("teamId", "team-1", "channelId", "channel-1")),
			new Upload(MicrosoftTeamsSendChatMessageReactor.class, "filePaths", CHAT_MESSAGE),
			new Upload(MicrosoftTeamsSendChatMessageReactor.class, "imagePaths", CHAT_MESSAGE),
			new Upload(MicrosoftOutlookSendMailReactor.class, "attachments", EMAIL),
			new Upload(GoogleGmailSendMailReactor.class, "attachments", EMAIL));

	@TempDir
	Path server;

	private Path insightFolder;

	@BeforeEach
	void setup() throws Exception {
		insightFolder = Files.createDirectories(server.resolve("insight"));
		Files.createDirectories(insightFolder.resolve("reports"));
		Files.writeString(insightFolder.resolve("reports/q1.png"), "first quarter");
		// next to the insight folder, and links to them from inside it
		Files.writeString(server.resolve("secret.png"), "secret");
		Files.createDirectories(server.resolve("insight-other"));
		Files.writeString(server.resolve("insight-other/secret.png"), "secret");
		Files.createSymbolicLink(insightFolder.resolve("link.png"), server.resolve("secret.png"));
		Files.createSymbolicLink(insightFolder.resolve("linked"), server.resolve("insight-other"));
	}

	private String failure(Upload upload, String path) throws ReflectiveOperationException {
		Map<String, Object> inputs = new HashMap<>(upload.inputs());
		inputs.put(upload.key(), path);
		return ConnectorReactorRunner.failure(upload.reactor(), inputs, insightFolder);
	}

	private static Stream<Arguments> each(String... paths) {
		return UPLOADS.stream().flatMap(upload -> Stream.of(paths).map(path -> arguments(upload, path)));
	}

	static Stream<Arguments> filesInTheFolder() {
		return each("reports/q1.png", "/reports/q1.png");
	}

	@ParameterizedTest(name = "{0}: {1}")
	@MethodSource("filesInTheFolder")
	void aFileInTheInsightFolderIsSent(Upload upload, String path) throws Exception {
		String message = failure(upload, path);

		assertTrue(message.contains(ConnectorReactorRunner.PROVIDER_CALLED), message);
	}

	static Stream<Arguments> everythingElse() {
		return each("../secret.png", "reports/../../secret.png", "../insight-other/secret.png", "link.png",
				"linked/secret.png", "reports", "missing.png");
	}

	@ParameterizedTest(name = "{0}: {1}")
	@MethodSource("everythingElse")
	void anythingElseIsRefusedBeforeTheProviderIsCalled(Upload upload, String path) throws Exception {
		assertEquals("No file exists in the insight folder at: " + path + ". Paths are relative to the insight folder",
				failure(upload, path));
	}

	static List<Upload> everyUpload() {
		return UPLOADS;
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("everyUpload")
	void theFullPathOfAFileOnTheServerIsNotSent(Upload upload) throws Exception {
		String message = failure(upload, server.resolve("secret.png").toString());

		assertTrue(message.startsWith("No file exists in the insight folder at: "), message);
	}
}
