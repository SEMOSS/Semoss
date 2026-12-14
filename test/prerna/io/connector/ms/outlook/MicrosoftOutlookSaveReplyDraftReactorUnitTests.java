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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import com.google.gson.Gson;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.collaboration.BrainThreadMessages;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;
import prerna.security.HttpHelperUtility;

class MicrosoftOutlookSaveReplyDraftReactorUnitTests {

	private static final String OWNER = "owner@example.com";
	private static final String ORIGINAL = "<p>Can you review?</p><blockquote>Previous message</blockquote>";
	private static final String QUOTE = "<P class='MsoNormal'>From: Alex<br>To: Owner<br>Sent: Monday, December 14, 2026<br>"
			+ "Subject: Review</P><!--[if mso]><o:p></o:p><![endif]-->" + ORIGINAL;
	private final Gson gson = new Gson();
	private final List<String> writes = new ArrayList<>();
	private final Map<String, Object> source = new HashMap<>(Map.of("id", "original", "conversationId", "thread",
			"parentFolderId", "folder", "isDraft", false, "receivedDateTime", Instant.now().minusSeconds(60).toString(),
			"subject", "Review", "from", Map.of("emailAddress", Map.of("name", "Alex", "address", "alex@example.com")),
			"body", body(ORIGINAL)));
	private final Map<String, Object> conversation = new HashMap<>(Map.of("value", List.of(source)));
	private final Map<String, Object> draft = new HashMap<>(Map.of("id", "draft", "isDraft", true, "conversationId",
			"thread", "body", body(QUOTE)));
	private MockedStatic<HttpHelperUtility> http;
	private boolean loseHistoryOnPatch;

	private static Map<String, String> body(String html) {
		return Map.of("contentType", "HTML", "content", html);
	}

	@BeforeEach
	void setUp() {
		source.put("sentDateTime", "2026-12-14T15:00:00Z");
		source.put("toRecipients", List.of(Map.of("emailAddress", Map.of("name", "Owner", "address", OWNER))));
		http = mockStatic(HttpHelperUtility.class, invocation -> {
			String method = invocation.getMethod().getName();
			String url = invocation.getArgument(0);
			if ("getRequest".equals(method)) {
				if (url.contains("/me/messages/original?")) {
					return gson.toJson(source);
				}
				if (url.contains("/me/mailFolders/inbox?")) {
					return "{\"id\":\"folder\"}";
				}
				assertTrue(url.contains("/me/messages?") && url.contains("isDraft") && url.contains("$filter="));
				return gson.toJson(conversation);
			}
			writes.add(method);
			if ("postRequestStringBody".equals(method)) {
				assertTrue(url.endsWith("/me/messages/original/createReply")
						|| url.endsWith("/me/messages/original/createReplyAll"));
				assertEquals("{}", invocation.<String>getArgument(2));
				writes.add(url.substring(url.lastIndexOf('/') + 1));
				return gson.toJson(draft);
			}
			assertTrue(url.endsWith("/me/messages/draft"));
			if ("deleteRequestStringBody".equals(method)) {
				return "";
			}
			assertEquals("patchRequestStringBody", method);
			JSONObject patch = new JSONObject(invocation.<String>getArgument(2));
			assertEquals(Set.of("body"), patch.keySet());
			String content = patch.getJSONObject("body").getString("content");
			assertTrue(content.contains(QUOTE));
			assertTrue(content.contains("Happy to review.") && content.indexOf("Happy to review.") < content.indexOf(QUOTE));
			draft.put("body", body(loseHistoryOnPatch ? "Happy to review." : content));
			return gson.toJson(draft);
		});
	}

	@AfterEach
	void tearDown() {
		http.close();
	}

	@Test
	void onlyAcceptsReplyArgumentsAndRequiresTheMessageAndText() {
		JSONObject schema = new MicrosoftOutlookSaveReplyDraftReactor().asMcpTool().getJSONObject("inputSchema");
		assertEquals(Set.of("replyTo", "body", "replyAll", "html"), schema.getJSONObject("properties").keySet());
		assertEquals(Set.of("replyTo", "body"), Set.copyOf(schema.getJSONArray("required").toList()));
	}

	@Test
	void emailRefCreatesOnlyANativeReplyAllAndKeepsTheCompleteQuoteInDrafts() {
		AccessToken token = new AccessToken();
		token.setAccess_token("test");
		token.setEmail(OWNER);
		User user = mock(User.class);
		when(user.getAccessToken(AuthProvider.MICROSOFT)).thenReturn(token);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		try (var login = mockStatic(MicrosoftLoginUtils.class); var brain = mockStatic(BrainThreadMessages.class)) {
			login.when(() -> MicrosoftLoginUtils.getValidAccessToken(user)).thenReturn("test");
			brain.when(() -> BrainThreadMessages.composeSource(user, "email:1")).thenReturn(source);
			MicrosoftOutlookSaveReplyDraftReactor reactor = new MicrosoftOutlookSaveReplyDraftReactor();
			reactor.setInsight(insight);
			NounStore store = new NounStore("all");
			store.makeGenRowStruct("replyTo").addLiteral("email:1");
			store.makeGenRowStruct("body").addLiteral("Happy to review.");
			store.makeGenRowStruct("replyAll").addBoolean(true);
			reactor.setNounStore(store);
			Map<?, ?> result = (Map<?, ?>) reactor.execute().getValue();
			assertEquals(true, result.get("draft"));
			assertEquals(true, result.get("historyPreserved"));
			assertEquals("email:1", result.get("repliedTo"));
			assertEquals("thread", result.get("conversationId"));
			assertEquals(List.of("postRequestStringBody", "createReplyAll", "patchRequestStringBody"), writes);
		}
	}

	private void save() {
		MicrosoftOutlookSaveReplyDraftReactor.save(new MicrosoftOutlookMailHelper(), "test", OWNER, "original",
				"<p>Happy to review.</p>", false);
	}

	@Test
	void keepsNativeHtmlAndPutsTheReplyInsideTheOutlookBody() {
		String opening = "<html><head><style>p { color: blue }</style></head><body lang='en'>";
		draft.put("body", body(opening + QUOTE + "</body></html>"));
		save();
		assertEquals(body(opening + "<p>Happy to review.</p><br>" + QUOTE + "</body></html>"), draft.get("body"));
		assertEquals(List.of("postRequestStringBody", "createReply", "patchRequestStringBody"), writes);
	}

	@Test
	void refusesStaleAnsweredAndAlreadyDraftedConversationsBeforeCreatingAnything() {
		conversation.put("value", List.of(source, Map.of("isDraft", true)));
		assertThrows(IllegalArgumentException.class, this::save);
		conversation.put("value", List.of(source, Map.of("id", "newer", "isDraft", false,
				"receivedDateTime", Instant.now().toString())));
		assertThrows(IllegalArgumentException.class, this::save);
		conversation.put("value", List.of(source));
		conversation.put("@odata.nextLink", "another-page");
		assertThrows(IllegalStateException.class, this::save);
		conversation.remove("@odata.nextLink");
		source.put("from", Map.of("emailAddress", Map.of("address", OWNER)));
		assertThrows(IllegalArgumentException.class, this::save);
		source.put("from", Map.of("emailAddress", Map.of("address", "sender@example.com")));
		source.put("receivedDateTime", Instant.now().minusSeconds(86401).toString());
		assertThrows(IllegalArgumentException.class, this::save);
		assertTrue(writes.isEmpty());
	}

	@Test
	void missingSourceBodyAndMailOutsideTheInboxAreRejectedBeforeCreatingAnything() {
		source.put("parentFolderId", "sentitems");
		assertThrows(IllegalArgumentException.class, this::save);
		source.put("parentFolderId", "folder");
		source.put("body", body("<p><br></p>"));
		assertThrows(IllegalStateException.class, this::save);
		assertTrue(writes.isEmpty());
	}

	@Test
	void missingOrTruncatedQuoteAndWrongThreadOnlyCleanUpTheNewDraft() {
		for (String quote : List.of("", "<p>From: Alex</p><p>Can you review?</p>", "<p>From: Alex</p>" + ORIGINAL,
				QUOTE.replace("Alex", ""), QUOTE.replace("Owner", ""), QUOTE.replace("2026", ""),
				QUOTE.replace("Subject: Review", ""), QUOTE)) {
			draft.put("body", body(quote));
			if (QUOTE.equals(quote)) {
				draft.put("conversationId", "different");
			}
			assertThrows(IllegalStateException.class, this::save);
			assertEquals(List.of("postRequestStringBody", "createReply", "deleteRequestStringBody"), writes);
			writes.clear();
		}
	}

	@Test
	void neverPatchesOrDeletesAnOriginalEvenIfOutlookReturnsItAsTheDraft() {
		draft.put("id", "original");
		assertThrows(IllegalStateException.class, this::save);
		assertEquals(List.of("postRequestStringBody", "createReply"), writes);
	}

	@Test
	void checksTheSavedDraftBeforeReportingSuccess() {
		loseHistoryOnPatch = true;
		assertThrows(IllegalStateException.class, this::save);
		assertEquals(List.of("postRequestStringBody", "createReply", "patchRequestStringBody", "deleteRequestStringBody"), writes);
	}
}
