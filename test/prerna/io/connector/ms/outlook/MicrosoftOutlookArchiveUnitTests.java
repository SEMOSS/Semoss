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
package prerna.io.connector.ms.outlook;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.File;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import com.google.gson.Gson;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.io.connector.mail.AbstractForwardMailReactor.ForwardMailRequest;
import prerna.io.connector.mail.AbstractReplyMailReactor.ReplyMailRequest;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.io.connector.ms.outlook.MicrosoftOutlookMailHelper.FolderNode;
import prerna.om.Insight;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.HttpHelperUtility;

class MicrosoftOutlookArchiveUnitTests {

	private static final String MAIN = "https://graph.microsoft.com/v1.0/me";
	private static final String SETTINGS = "https://graph.microsoft.com/beta/me/settings/exchange";
	// the archive mailbox, named by its own id where a user would be
	private static final String ARCHIVE = "https://graph.microsoft.com/beta/users/MBX:f10964a6@a7809c93";

	@TempDir
	Path folder;

	private MockedStatic<HttpHelperUtility> http;
	private MockedStatic<MicrosoftLoginUtils> login;
	private Insight insight;
	// every url asked of Graph, decoded, in order
	private final List<String> requests = new ArrayList<>();
	// what Graph answers the settings read with, or null to refuse it
	private String settings = "{\"primaryMailboxId\":\"MBX:e0643f21@a7809c93\","
			+ "\"inPlaceArchiveMailboxId\":\"MBX:f10964a6@a7809c93\"}";

	@BeforeEach
	void setup() {
		AccessToken token = new AccessToken();
		token.setAccess_token("test-token");
		User user = mock(User.class);
		when(user.getAccessToken(AuthProvider.MICROSOFT)).thenReturn(token);
		insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		when(insight.getInsightFolder()).thenReturn(folder.toString());
		login = mockStatic(MicrosoftLoginUtils.class);
		login.when(() -> MicrosoftLoginUtils.getValidAccessToken(any())).thenReturn("test-token");
		http = mockStatic(HttpHelperUtility.class);
		http.when(() -> HttpHelperUtility.getRequest(anyString(), anyMap(), isNull(), isNull(), isNull()))
				.thenAnswer(call -> graph(URLDecoder.decode(call.getArgument(0), StandardCharsets.UTF_8)));
		// the raw bytes of an attachment ($value), onto disk
		http.when(() -> HttpHelperUtility.getRequestFileDownload(anyString(), anyMap(), isNull(), isNull(), isNull(),
				anyString(), anyString())).thenAnswer(call -> {
					requests.add(URLDecoder.decode(call.getArgument(0), StandardCharsets.UTF_8));
					File served = new File(call.<String>getArgument(5), call.<String>getArgument(6));
					Files.writeString(served.toPath(), "signed");
					return served;
				});
	}

	@AfterEach
	void cleanup() {
		http.close();
		login.close();
	}

	// a main mailbox with an Inbox, and an archive
	// holding Inbox, Projects inside it, and 2023
	private String graph(String url) {
		requests.add(url);
		if (url.equals(SETTINGS)) {
			if (settings == null) {
				throw new IllegalArgumentException("GET request returned HTTP 403: Insufficient privileges");
			}
			return settings;
		}
		if (url.startsWith(MAIN + "/mailFolders/inbox?")) {
			return "{\"id\":\"main-inbox\"}";
		}
		if (url.startsWith(MAIN + "/mailFolders?")) {
			return values(Map.of("id", "main-inbox", "displayName", "Inbox", "parentFolderId", "main-root",
					"childFolderCount", 0));
		}
		if (url.startsWith(MAIN + "/messages?")) {
			return values(message("main-1"));
		}
		if (url.startsWith(ARCHIVE + "/mailFolders?")) {
			return values(
					Map.of("id", "in-id", "displayName", "Inbox", "parentFolderId", "root-id", "childFolderCount", 1,
							"totalItemCount", 2),
					Map.of("id", "old-id", "displayName", "2023", "parentFolderId", "root-id", "childFolderCount", 0));
		}
		if (url.startsWith(ARCHIVE + "/mailFolders/in-id/childFolders?")) {
			return values(
					Map.of("id", "p-id", "displayName", "Projects", "parentFolderId", "in-id", "childFolderCount", 0));
		}
		if (url.startsWith(ARCHIVE + "/mailFolders/in-id/messages?")) {
			return values(message("m1"));
		}
		if (url.startsWith(ARCHIVE + "/messages/m1/attachments?")) {
			return values(Map.of("id", "a1", "name", "Contract.txt", "contentType", "text/plain", "size", 6, "isInline",
					false, "@odata.type", "#microsoft.graph.fileAttachment"));
		}
		if (url.startsWith(ARCHIVE + "/messages/m1?")) {
			return new Gson().toJson(message("m1"));
		}
		throw new IllegalArgumentException("GET request returned HTTP 404 for " + url);
	}

	private static Map<String, Object> message(String id) {
		return Map.of("id", id, "conversationId", "c1", "subject", "Signed contract", "from",
				Map.of("emailAddress", Map.of("address", "ada@example.com", "name", "Ada")), "receivedDateTime",
				"2023-03-01T09:00:00Z", "isRead", true, "hasAttachments", true, "body",
				Map.of("contentType", "text", "content", "The signed copy is attached."));
	}

	@SafeVarargs
	private static String values(Map<String, ?>... values) {
		return new Gson().toJson(Map.of("value", List.of(values)));
	}

	private Map<?, ?> run(AbstractReactor reactor, Map<String, String> keys) {
		reactor.setInsight(insight);
		NounStore store = new NounStore("all");
		keys.forEach((key, value) -> store.makeGenRowStruct(key).addLiteral(value));
		reactor.setNounStore(store);
		return (Map<?, ?>) reactor.execute().getValue();
	}

	@Test
	void theArchiveIsListedUnderItsOwnNameWithEveryIdMarked() {
		List<FolderNode> folders = MicrosoftOutlookArchive.folders("test-token", 100);
		assertEquals(List.of("Online Archive", "Online Archive/Inbox", "Online Archive/Inbox/Projects",
				"Online Archive/2023"), folders.stream().map(FolderNode::path).toList());
		assertEquals(List.of(0, 1, 2, 1), folders.stream().map(FolderNode::depth).toList());
		// the archive itself is its root folder, which the folders at the top sit in
		assertEquals(List.of("archive:root-id", "archive:in-id", "archive:p-id", "archive:old-id"),
				folders.stream().map(node -> node.folder().get("id")).toList());
		assertNull(folders.get(0).parentId());
		assertEquals(List.of("archive:root-id", "archive:in-id", "archive:root-id"),
				folders.stream().skip(1).map(FolderNode::parentId).toList());
		assertEquals("Online Archive", folders.get(0).folder().get("displayName"));
		assertEquals("Inbox", folders.get(1).folder().get("displayName"));
		// the settings say which mailbox it is, and nothing else is read but that
		// mailbox, on the beta endpoint
		assertEquals(SETTINGS, requests.get(0));
		assertTrue(requests.stream().skip(1).allMatch(url -> url.startsWith(ARCHIVE + "/mailFolders")),
				requests::toString);
	}

	@Test
	void aMailboxWithoutAnArchiveOrWhoseArchiveCannotBeFoundListsNoArchiveFolders() {
		settings = "{\"primaryMailboxId\":\"MBX:e0643f21@a7809c93\"}";
		assertEquals(List.of(), MicrosoftOutlookArchive.folders("test-token", 100));
		// a sign in that may not read the settings still lists the main mailbox
		settings = null;
		assertEquals(List.of(), MicrosoftOutlookArchive.folders("test-token", 100));
		assertEquals(List.of(SETTINGS, SETTINGS), requests);

		Map<?, ?> listed = run(new MicrosoftOutlookListMailFoldersReactor(), Map.of());
		assertEquals(List.of("Inbox"),
				((List<?>) listed.get("folders")).stream().map(entry -> ((Map<?, ?>) entry).get("name")).toList());
	}

	@Test
	void theFolderListingPutsTheArchiveAfterTheMainMailbox() {
		Map<?, ?> listed = run(new MicrosoftOutlookListMailFoldersReactor(), Map.of());
		List<?> folders = (List<?>) listed.get("folders");
		assertEquals(List.of("main-inbox", "archive:root-id", "archive:in-id", "archive:p-id", "archive:old-id"),
				folders.stream().map(entry -> ((Map<?, ?>) entry).get("id")).toList());
		// only the main mailbox's inbox goes by the well known name
		assertEquals("inbox", ((Map<?, ?>) folders.get(0)).get("wellKnownName"));
		assertNull(((Map<?, ?>) folders.get(2)).get("wellKnownName"));
		assertEquals("Online Archive/Inbox", ((Map<?, ?>) folders.get(2)).get("path"));
		assertEquals(2L, ((Map<?, ?>) folders.get(2)).get("totalCount"));
		assertEquals(1L, ((Map<?, ?>) folders.get(2)).get("childFolderCount"));
		assertNull(listed.get("parentId"));
	}

	@Test
	void theInboxAliasPagesOnlyItsImmediateChildren() {
		http.when(() -> HttpHelperUtility.getRequest(anyString(), anyMap(), isNull(), isNull(), isNull()))
				.thenAnswer(call -> {
					String url = call.getArgument(0);
					assertTrue(url.startsWith(MAIN + "/mailFolders/inbox/childFolders?"), url);
					if (url.endsWith("$skip=0")) {
						return new Gson().toJson(Map.of("value", List.of(Map.of("id", "child", "childFolderCount", 4)),
								"@odata.nextLink", MAIN + "/mailFolders/inbox/childFolders?$skip=1"));
					}
					assertTrue(url.endsWith("$skip=1"), url);
					return values(Map.of("id", "sibling", "childFolderCount", 0));
				});
		Map<?, ?> first = run(new MicrosoftOutlookListMailFoldersReactor(), Map.of("parentId", "inbox", "limit", "10"));
		assertEquals("inbox", first.get("parentId"));
		assertEquals(List.of("child"), ids(first));
		Map<?, ?> child = (Map<?, ?>) ((List<?>) first.get("folders")).get(0);
		assertEquals("inbox", child.get("parentId"));
		assertEquals(4L, child.get("childFolderCount"));
		assertEquals(true, first.get("hasMore"));
		Map<?, ?> last = run(new MicrosoftOutlookListMailFoldersReactor(),
				Map.of("parentId", "inbox", "limit", "10", "offset", "1"));
		assertEquals(List.of("sibling"), ids(last));
		assertEquals(false, last.get("hasMore"));
	}

	@Test
	void archiveChildrenKeepTheirMarkedIdsAndUnreadableScopesFail() {
		Map<?, ?> page = run(new MicrosoftOutlookListMailFoldersReactor(), Map.of("parentId", "archive:in-id"));
		assertEquals("archive:in-id", page.get("parentId"));
		assertEquals(List.of("archive:p-id"), ids(page));
		Map<?, ?> child = (Map<?, ?>) ((List<?>) page.get("folders")).get(0);
		assertEquals("archive:in-id", child.get("parentId"));
		assertEquals(0L, child.get("childFolderCount"));
		assertEquals(2, requests.size());
		assertEquals(SETTINGS, requests.get(0));
		assertTrue(requests.get(1).startsWith(ARCHIVE + "/mailFolders/in-id/childFolders?"));
		assertThrows(SemossPixelException.class, () -> run(new MicrosoftOutlookListMailFoldersReactor(),
				Map.of("parentId", "missing")));
	}

	@Test
	void theFolderListingIsReadABatchAtATimeAndSaysWhenMoreFollow() {
		// five in all: the main Inbox, then the archive,
		// its Inbox, Projects inside that, and 2023
		Map<?, ?> first = run(new MicrosoftOutlookListMailFoldersReactor(), Map.of("limit", "2"));
		assertEquals(List.of("main-inbox", "archive:root-id"), ids(first));
		assertEquals(true, first.get("hasMore"));
		// read as far as one folder past the batch, so
		// not the folders inside the archive's Inbox
		assertFalse(requests.stream().anyMatch(url -> url.contains("/childFolders")), requests::toString);

		Map<?, ?> second = run(new MicrosoftOutlookListMailFoldersReactor(), Map.of("limit", "2", "offset", "2"));
		assertEquals(List.of("archive:in-id", "archive:p-id"), ids(second));
		assertEquals(true, second.get("hasMore"));

		Map<?, ?> last = run(new MicrosoftOutlookListMailFoldersReactor(), Map.of("limit", "2", "offset", "4"));
		assertEquals(List.of("archive:old-id"), ids(last));
		assertEquals(false, last.get("hasMore"));
	}

	@Test
	void aBatchTheMainMailboxFillsStillSaysTheArchiveFollows() {
		Map<?, ?> listed = run(new MicrosoftOutlookListMailFoldersReactor(), Map.of("limit", "1"));
		assertEquals(List.of("main-inbox"), ids(listed));
		assertEquals(true, listed.get("hasMore"));
	}

	private static List<?> ids(Map<?, ?> listed) {
		return ((List<?>) listed.get("folders")).stream().map(entry -> ((Map<?, ?>) entry).get("id")).toList();
	}

	@Test
	void anArchiveFolderIsReadByItsMarkedIdOrItsPath() {
		MicrosoftOutlookArchive.Read byId = MicrosoftOutlookArchive.readFolder("test-token", "archive:in-id");
		assertEquals("MBX:f10964a6@a7809c93", byId.mailbox());
		assertEquals("in-id", byId.id());
		// by id, the settings alone are read
		assertEquals(List.of(SETTINGS), requests);

		MicrosoftOutlookArchive.Read byPath = MicrosoftOutlookArchive.readFolder("test-token",
				" online archive/inbox/projects ");
		assertEquals("MBX:f10964a6@a7809c93", byPath.mailbox());
		assertEquals("p-id", byPath.id());
	}

	@Test
	void aFolderOfTheMainMailboxIsLeftToItWithoutAskingGraph() {
		for (String main : List.of("inbox", "Inbox/Clients", "Online Archive Notes", "Online Archives/Inbox")) {
			MicrosoftOutlookArchive.Read read = MicrosoftOutlookArchive.readFolder("test-token", main);
			assertNull(read.mailbox(), main);
			assertEquals(main, read.id());
		}
		assertEquals(List.of(), requests);
	}

	@Test
	void namingTheArchiveWithoutOneOfItsFoldersSaysWhichFoldersItHas() {
		for (String named : List.of("Online Archive", "online archive/", "Online Archive/Nope")) {
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> MicrosoftOutlookArchive.readFolder("test-token", named), named);
			assertEquals("Mail in the Online Archive is read one folder at a time, named as in Online Archive/Inbox. "
					+ "Its folders are: Inbox, Inbox/Projects, 2023.", refused.getMessage());
		}
	}

	@Test
	void anArchiveIdOrPathWithoutAnArchiveIsRefused() {
		settings = "{\"primaryMailboxId\":\"MBX:e0643f21@a7809c93\"}";
		for (String named : List.of("archive:in-id", "Online Archive/Inbox")) {
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> MicrosoftOutlookArchive.readFolder("test-token", named), named);
			assertEquals("This mailbox has no Online Archive.", refused.getMessage());
		}
		SemossPixelException shown = assertThrows(SemossPixelException.class,
				() -> run(new MicrosoftOutlookGetMailReactor(), Map.of("id", "archive:m1")));
		assertEquals("This mailbox has no Online Archive.", shown.getMessage());
	}

	@Test
	void listingAnArchiveFolderReadsTheArchiveAndMarksEachMessage() {
		Map<?, ?> listed = run(new MicrosoftOutlookListMailReactor(), Map.of("folder", "archive:in-id"));
		Map<?, ?> message = (Map<?, ?>) ((List<?>) listed.get("messages")).get(0);
		assertEquals("archive:m1", message.get("id"));
		// a thread is read from the main mailbox, where
		// this message is not, so it opens on its own
		assertFalse(message.containsKey("conversationId"));
		assertEquals("Signed contract", message.get("subject"));
		assertEquals(2, requests.size());
		assertTrue(requests.get(1).startsWith(ARCHIVE + "/mailFolders/in-id/messages?"), requests.get(1));

		// by path, as an agent names the folder
		requests.clear();
		listed = run(new MicrosoftOutlookListMailReactor(), Map.of("folder", "Online Archive/Inbox"));
		assertEquals("archive:m1", ((Map<?, ?>) ((List<?>) listed.get("messages")).get(0)).get("id"));
		assertTrue(requests.get(requests.size() - 1).startsWith(ARCHIVE + "/mailFolders/in-id/messages?"));
	}

	@Test
	void aThreadIsStillReadFromTheMainMailboxWhateverFolderComesWithIt() {
		Map<?, ?> listed = run(new MicrosoftOutlookListMailReactor(),
				Map.of("conversationId", "c1", "folder", "archive:in-id"));
		Map<?, ?> message = (Map<?, ?>) ((List<?>) listed.get("messages")).get(0);
		assertEquals("main-1", message.get("id"));
		assertEquals("c1", message.get("conversationId"));
		assertEquals(1, requests.size());
		assertTrue(requests.get(0).startsWith(MAIN + "/messages?"), requests.get(0));
	}

	@Test
	void readingAnArchivedMessageReadsItAndWhatIsAttachedFromTheArchive() {
		Map<?, ?> read = run(new MicrosoftOutlookGetMailReactor(), Map.of("id", "archive:m1"));
		// the id it was asked for, so whoever asked can tell it is the same email
		assertEquals("archive:m1", read.get("id"));
		assertFalse(read.containsKey("conversationId"));
		assertEquals("The signed copy is attached.", read.get("body"));
		assertEquals("Contract.txt", ((Map<?, ?>) ((List<?>) read.get("attachments")).get(0)).get("name"));
		assertEquals(SETTINGS, requests.get(0));
		assertTrue(requests.get(1).startsWith(ARCHIVE + "/messages/m1?"), requests.get(1));
		assertTrue(requests.get(2).startsWith(ARCHIVE + "/messages/m1/attachments?"), requests.get(2));
		assertEquals(3, requests.size());
	}

	@Test
	void downloadingAnArchivedAttachmentReadsItFromTheArchive() throws Exception {
		Map<?, ?> saved = run(new MicrosoftOutlookDownloadAttachmentReactor(),
				Map.of("id", "archive:m1", "attachmentId", "a1"));
		assertEquals("archive:m1", saved.get("id"));
		assertEquals("Contract.txt", saved.get("filePath"));
		assertArrayEquals("signed".getBytes(StandardCharsets.UTF_8),
				Files.readAllBytes(folder.resolve("Contract.txt")));
		assertEquals(ARCHIVE + "/messages/m1/attachments/a1/$value", requests.get(requests.size() - 1));
	}

	@Test
	void anArchivedMessageIsNotMovedDeletedMarkedOrAnswered() {
		String refusal = "An email in the Online Archive can only be read here. Move it into the mailbox in Outlook "
				+ "to reply to it, forward it or change it.";
		Map<String, String> archived = Map.of("id", "archive:m1");
		assertEquals(refusal,
				assertThrows(SemossPixelException.class,
						() -> run(new MicrosoftOutlookMoveMailReactor(), Map.of("id", "archive:m1", "folder", "inbox")))
						.getMessage());
		assertEquals(refusal,
				assertThrows(SemossPixelException.class, () -> run(new MicrosoftOutlookDeleteMailReactor(), archived))
						.getMessage());
		assertEquals(refusal,
				assertThrows(SemossPixelException.class, () -> run(new MicrosoftOutlookMarkMailReadReactor(), archived))
						.getMessage());
		assertEquals(refusal,
				assertThrows(IllegalArgumentException.class,
						() -> MicrosoftOutlookReplyMailReactor.draftReplyFor(insight.getUser(),
								new ReplyMailRequest("archive:m1", "Thanks", false, false, null, List.of())))
						.getMessage());
		assertEquals(refusal, assertThrows(IllegalArgumentException.class,
				() -> new MicrosoftOutlookForwardMailReactor().draftForward(insight.getUser(),
						new ForwardMailRequest("archive:m1", List.of("ada@example.com"), "FYI", false, List.of())))
				.getMessage());
		// refused before Graph is asked for anything
		assertEquals(List.of(), requests);
	}

	@Test
	void aMessageOfTheMainMailboxIsReadAsBeforeWithoutLookingForAnArchive() {
		MicrosoftOutlookArchive.Read read = MicrosoftOutlookArchive.read("test-token", "AAMkAGVm=");
		assertNull(read.mailbox());
		assertEquals("AAMkAGVm=", read.id());
		Map<String, Object> message = message("AAMkAGVm=");
		assertEquals(message, read.marked(message));
		assertEquals(List.of(), requests);
		assertFalse(MicrosoftOutlookArchive.isArchiveId("AAMkAGVm="));
		assertFalse(MicrosoftOutlookArchive.isArchiveId(null));
		assertTrue(MicrosoftOutlookArchive.isArchiveId("archive:m1"));
	}
}
