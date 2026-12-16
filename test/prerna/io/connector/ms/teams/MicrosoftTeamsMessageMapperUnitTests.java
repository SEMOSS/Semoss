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
package prerna.io.connector.ms.teams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

class MicrosoftTeamsMessageMapperUnitTests {

	@Test
	void aChatHitNamesItsChatAndSender() {
		Map<String, Object> hit = MicrosoftTeamsMessageMapper
				.toSearchHit(Map.of("summary", "...the <c0>budget</c0> for Q3<ddd/>", "resource",
						Map.of("id", "1657782060227", "createdDateTime", "2026-10-14T07:01:01Z", "subject", "", "from",
								Map.of("emailAddress", Map.of("name", "Ada Lovelace", "address", "ada@example.com")),
								"channelIdentity", Map.of(), "chatId", "19:abc@thread.v2")));

		assertEquals("1657782060227", hit.get("id"));
		assertEquals(MicrosoftTeamsMessageMapper.CHAT, hit.get("kind"));
		assertEquals("19:abc@thread.v2", hit.get("chatId"));
		assertEquals("Ada Lovelace", hit.get("fromName"));
		assertEquals("ada@example.com", hit.get("fromEmail"));
		assertEquals("2026-10-14T07:01:01Z", hit.get("createdDateTime"));
		assertEquals("...the budget for Q3...", hit.get("summary"));
		assertFalse(hit.containsKey("subject"));
		assertFalse(hit.containsKey("teamId"));
	}

	@Test
	void aChannelHitNamesItsTeamAndChannelRatherThanAChat() {
		Map<String, Object> hit = MicrosoftTeamsMessageMapper.toSearchHit(
				Map.of("summary", "launch", "resource", Map.of("id", "m1", "chatId", "19:channel@thread.tacv2",
						"channelIdentity", Map.of("teamId", "t1", "channelId", "19:channel@thread.tacv2"))));

		assertEquals(MicrosoftTeamsMessageMapper.CHANNEL, hit.get("kind"));
		assertEquals("t1", hit.get("teamId"));
		assertEquals("19:channel@thread.tacv2", hit.get("channelId"));
		assertFalse(hit.containsKey("chatId"));
	}

	@Test
	void aListedMessageNamesItsPastedImagesFromItsBody() {
		String html = "<p>look</p><img src=\"https://graph.microsoft.com/v1.0/chats/19:a@thread.v2/messages/m1"
				+ "/hostedContents/h1/$value\">";
		Map<String, Object> message = MicrosoftTeamsMessageMapper.toMessage(
				Map.of("id", "m1", "body", Map.of("contentType", "html", "content", html)), 0, false);

		assertEquals(List.of(Map.of("id", "h1")), message.get("hostedContents"));
		// the text carries no mark of the image
		assertEquals("look", message.get("body"));
	}

	@Test
	void aMessageWithoutPastedImagesListsNone() {
		Map<String, Object> message = MicrosoftTeamsMessageMapper.toMessage(
				Map.of("id", "m1", "body", Map.of("contentType", "html", "content", "<p>hello</p>")), 0, false);

		assertFalse(message.containsKey("hostedContents"));
	}

	@Test
	void whatGraphListedForAMessageIsKeptAsIs() {
		Map<String, Object> message = MicrosoftTeamsMessageMapper.toMessage(Map.of("id", "m1", "hostedContents",
				List.of(Map.of("id", "listed")), "body", Map.of("contentType", "html", "content",
						"<img src=\"/messages/m1/hostedContents/fromBody/$value\">")),
				0, false);

		assertEquals(List.of(Map.of("id", "listed")), message.get("hostedContents"));
	}

	@Test
	void aReplyNamesItsOwnPastedImages() {
		String html = "<img src=\"https://graph.microsoft.com/v1.0/teams/t/channels/c/messages/p1/replies/r1"
				+ "/hostedContents/own/$value\">";
		Map<String, Object> thread = MicrosoftTeamsMessageMapper.toMessage(Map.of("id", "p1", "replies",
				List.of(Map.of("id", "r1", "replyToId", "p1", "body",
						Map.of("contentType", "html", "content", html)))),
				0, true);

		Map<?, ?> reply = (Map<?, ?>) ((List<?>) thread.get("replies")).get(0);
		assertEquals(List.of(Map.of("id", "own")), reply.get("hostedContents"));
	}

	@Test
	void aHitWithoutAMessageIsSkipped() {
		assertNull(MicrosoftTeamsMessageMapper.toSearchHit(Map.of("summary", "x")));
		assertNull(MicrosoftTeamsMessageMapper.toSearchHit(Map.of("resource", Map.of("chatId", "19:abc"))));
	}

	@Test
	void aSummaryLosesItsMarkupAndKeepsWhatWasWritten() {
		assertEquals("Tom & Jerry <script> said ... hi",
				MicrosoftTeamsMessageMapper.searchSummary("Tom &amp; <c0>Jerry</c0> &lt;script&gt; said <ddd/>\n hi"));
		assertEquals("", MicrosoftTeamsMessageMapper.searchSummary(null));
	}

	@Test
	void timestampsSortNewestFirstWithUnreadableOnesLast() {
		List<Object> times = new ArrayList<>(
				Arrays.asList("2026-10-01T00:00:00Z", null, "2026-10-03T00:00:00Z", "soon", "2026-10-02T00:00:00Z"));
		times.sort(MicrosoftTeamsMessageMapper::compareNewestFirst);

		assertEquals(List.of("2026-10-03T00:00:00Z", "2026-10-02T00:00:00Z", "2026-10-01T00:00:00Z"),
				times.subList(0, 3));
		assertTrue(times.subList(3, 5).contains(null) && times.subList(3, 5).contains("soon"));
	}
}
