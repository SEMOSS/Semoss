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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.collaboration.BrainMessageSource;
import prerna.io.connector.ConnectorPage;
import prerna.io.connector.mail.AbstractGetMailReactor.GetMailRequest;
import prerna.io.connector.mail.AbstractListMailReactor.ListMailRequest;
import prerna.io.connector.mail.MailMessage;
import prerna.om.Insight;
import prerna.query.parsers.MailSearchParser;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.execptions.SemossPixelException;

class OutlookFixtureMailUnitTests {
	@TempDir
	Path dir;

	private Path fixture() throws Exception {
		Path path = dir.resolve("mail.json");
		Files.writeString(path, """
				[
				  {"id":"old","conversationId":"thread","parentFolderId":"test-inbox",
				   "from":{"emailAddress":{"address":"sender@example.com","name":"Sender"}},
				   "toRecipients":[{"emailAddress":{"address":"owner@example.com"}}],
				   "subject":"Project Alpha","receivedDateTime":"2026-01-01T10:00:00Z","isRead":true,
				   "body":{"contentType":"html","content":"<p>Hello</p><img src=\\"cid:logo\\">"},
				   "attachments":[{"id":"picture","name":"logo.png","contentType":"image/png",
				     "isInline":true,"contentId":"logo","contentBytes":"YWJj"},
				    {"id":"file","name":"file.txt","contentType":"text/plain","isInline":false}]},
				  {"id":"new","conversationId":"other","parentFolderId":"test-inbox",
				   "subject":"Project Beta","receivedDateTime":"2026-02-01T10:00:00Z","isRead":false},
				  {"id":"sent","conversationId":"thread","parentFolderId":"test-sentitems",
				   "from":{"emailAddress":{"address":"owner@example.com"}},
				   "receivedDateTime":"2026-03-01T10:00:00Z"}
				]
				""");
		return path;
	}

	private ListMailRequest request(String folder, int offset, int limit, String search, boolean unread,
			Instant since, String conversation) {
		return new ListMailRequest(folder, limit, offset, MailSearchParser.parse(search), unread, since, true,
				conversation);
	}

	@Test
	void listsFoldersPagesFiltersAndConversations() throws Exception {
		Path fixture = fixture();
		try (MockedStatic<BrainMessageSource> source = mockStatic(BrainMessageSource.class)) {
			source.when(BrainMessageSource::fixturePath).thenReturn(fixture.toString());
			assertTrue(OutlookFixtureMail.folders(0, 100).items().stream().anyMatch(f -> f.id().equals("inbox")));
			ConnectorPage<MailMessage> page = OutlookFixtureMail.list(request("inbox", 0, 1, null, false, null, null));
			assertEquals("new", page.items().get(0).id());
			assertTrue(page.hasMore());
			assertEquals("old", OutlookFixtureMail.list(request("inbox", 1, 1, null, false, null, null)).items().get(0).id());
			assertEquals(List.of("sent"), OutlookFixtureMail.list(request("sentitems", 0, 10, null, false, null, null))
					.items().stream().map(MailMessage::id).toList());
			assertEquals(List.of("sent", "old"), OutlookFixtureMail.list(request("inbox", 0, 10, null, false, null, "thread"))
					.items().stream().map(MailMessage::id).toList());
			assertEquals(List.of("new"), OutlookFixtureMail.list(request("inbox", 0, 10, "subject:project", true,
					Instant.parse("2026-02-01T10:00:00Z"), null)).items().stream().map(MailMessage::id).toList());
			assertEquals(List.of("old"), OutlookFixtureMail.list(request("inbox", 0, 10, "from:sender hasattachment:true",
					false, null, null)).items().stream().map(MailMessage::id).toList());
			assertThrows(IllegalArgumentException.class,
					() -> OutlookFixtureMail.list(request("empty", 0, 10, "received>=2026-01-01", false, null, null)));
		}
	}

	@Test
	void readsBodyAttachmentsInlineImagesAndReplyRecipients() throws Exception {
		Path fixture = fixture();
		try (MockedStatic<BrainMessageSource> source = mockStatic(BrainMessageSource.class)) {
			source.when(BrainMessageSource::fixturePath).thenReturn(fixture.toString());
			MailMessage message = OutlookFixtureMail.get(new GetMailRequest("old", true, true, true, true));
			Map<String, Object> output = message.toMap(true, 0);
			assertEquals("old", output.get("id"));
			assertEquals("thread", output.get("conversationId"));
			assertEquals("Hello", output.get("body"));
			assertEquals(true, output.get("hasAttachments"));
			assertEquals(2, message.attachments().size());
			assertEquals("html", message.displayBody().get("contentType"));
			assertEquals(List.of(Map.of("contentId", "logo", "contentType", "image/png", "data", "YWJj")),
					message.displayBody().get("inlineImages"));
			assertEquals(List.of("sender@example.com"), message.replyRecipients().to());
			assertThrows(IllegalArgumentException.class,
					() -> OutlookFixtureMail.get(new GetMailRequest("missing", true, false, false, false)));
		}
	}

	@Test
	void missingAndMalformedFixturesFailInsteadOfUsingOutlook() throws Exception {
		try (MockedStatic<BrainMessageSource> source = mockStatic(BrainMessageSource.class)) {
			source.when(BrainMessageSource::fixturePath).thenReturn(dir.resolve("missing.json").toString());
			assertThrows(IllegalStateException.class, () -> OutlookFixtureMail.folders(0, 10));
			Path malformed = dir.resolve("bad.json");
			Files.writeString(malformed, "{broken");
			source.when(BrainMessageSource::fixturePath).thenReturn(malformed.toString());
			assertThrows(IllegalStateException.class, () -> OutlookFixtureMail.folders(0, 10));
		}
	}

	@Test
	void fixtureReadsRequirePlatformUserAndWritesStillRequireMicrosoftLogin() throws Exception {
		Path fixture = fixture();
		try (MockedStatic<BrainMessageSource> source = mockStatic(BrainMessageSource.class)) {
			source.when(BrainMessageSource::fixturePath).thenReturn(fixture.toString());
			MicrosoftOutlookListMailFoldersReactor read = new MicrosoftOutlookListMailFoldersReactor();
			assertThrows(SemossPixelException.class, read::execute);
			Insight insight = mock(Insight.class);
			when(insight.getUser()).thenReturn(mock(User.class));
			read.setInsight(insight);
			Map<?, ?> output = (Map<?, ?>) read.execute().getValue();
			assertFalse(((List<?>) output.get("folders")).isEmpty());
			MicrosoftOutlookListMailReactor list = new MicrosoftOutlookListMailReactor();
			list.setInsight(insight);
			Map<?, ?> listed = (Map<?, ?>) list.execute().getValue();
			List<?> rows = (List<?>) listed.get("messages");
			assertEquals("new", ((Map<?, ?>) rows.get(0)).get("id"));
			MicrosoftOutlookGetMailReactor get = new MicrosoftOutlookGetMailReactor();
			get.setInsight(insight);
			NounStore store = new NounStore("all");
			store.makeNoun("id").addLiteral("old");
			get.setNounStore(store);
			assertEquals("old", ((Map<?, ?>) get.execute().getValue()).get("id"));
			MicrosoftOutlookSendMailReactor write = new MicrosoftOutlookSendMailReactor();
			write.setInsight(insight);
			assertThrows(SemossPixelException.class, write::execute);
			source.when(BrainMessageSource::fixturePath).thenReturn(null);
			assertThrows(SemossPixelException.class, read::execute);
		}
	}
}
