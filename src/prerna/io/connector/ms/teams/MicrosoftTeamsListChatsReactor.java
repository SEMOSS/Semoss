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

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Lists the Teams chats the signed in user is in.
 *
 * <p>
 * Required delegated Microsoft Graph scope:
 * </p>
 * <ul>
 * <li>{@code Chat.ReadBasic} for {@code GET /me/chats}, or {@code Chat.Read} to
 * read the chats as well as list them. {@code Chat.ReadWrite} also satisfies
 * both.</li>
 * </ul>
 *
 * <p>
 * The id of a chat here is what the other chat reactors take as their
 * {@code chatId}. A one on one chat has no topic of its own, so the
 * {@code displayName} that comes back is the name of whoever else is in it,
 * which is how it is labeled in the Teams client too.
 * </p>
 *
 * <p>
 * Unread state is a property of the chat rather than of its messages: every
 * chat carries {@code lastMessageReadDateTime}, saying when the signed in user
 * last read it. Comparing that with when the last message arrived is what
 * answers "what have I not read", so {@code includeLastMessage} reads the last
 * message of each chat and reports {@code hasUnread} beside it, and
 * {@code unreadOnly} keeps just those chats.
 * </p>
 */
public class MicrosoftTeamsListChatsReactor extends AbstractMicrosoftTeamsMessageReactor {

	private static final Logger classLogger = LogManager.getLogger(MicrosoftTeamsListChatsReactor.class);

	private static final String INCLUDE_LAST_MESSAGE = "includeLastMessage";
	private static final String UNREAD_ONLY = "unreadOnly";
	private static final String DAYS = "days";
	private static final String QUERY = "query";
	private static final String PERSON = "person";

	/** How many chats come back when a caller does not say. */
	private static final int DEFAULT_LIMIT = 20;

	// unread chats older than this are ones never opened (meeting and bot chats),
	// not ones waited on
	private static final int DEFAULT_UNREAD_DAYS = 14;
	private static final int MAX_DAYS = 365;

	/** The most a caller can ask for. */
	private static final int MAX_LIMIT = 200;

	public MicrosoftTeamsListChatsReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.LIMIT.getKey(), INCLUDE_LAST_MESSAGE, UNREAD_ONLY, DAYS, QUERY,
				PERSON };
		this.keyRequired = new int[] { 0, 0, 0, 0, 0, 0 };
	}

	@Override
	protected NounMetadata executeAuthenticated() {
		this.organizeKeys();
		int limit = positiveInt(ReactorKeysEnum.LIMIT.getKey(), DEFAULT_LIMIT, MAX_LIMIT);
		boolean unreadOnly = Boolean.parseBoolean(this.keyValue.get(UNREAD_ONLY));
		// asking which chats are unread is asking for the last message of each, so
		// the narrower key is the one that decides
		boolean includeLastMessage = unreadOnly || Boolean.parseBoolean(this.keyValue.get(INCLUDE_LAST_MESSAGE));
		// unread looks back two weeks unless told otherwise; a plain listing only when
		// asked
		boolean daysGiven = this.keyValue.get(DAYS) != null && !this.keyValue.get(DAYS).isBlank();
		int days = positiveInt(DAYS, unreadOnly ? DEFAULT_UNREAD_DAYS : 0, MAX_DAYS);
		Instant since = (unreadOnly || daysGiven) && days > 0 ? Instant.now().minus(Duration.ofDays(days)) : null;
		String query = this.keyValue.get(QUERY);
		String person = this.keyValue.get(PERSON);
		boolean searching = (query != null && !query.isBlank()) || (person != null && !person.isBlank());

		try {
			User user = this.insight.getUser();
			String accessToken = MicrosoftLoginUtils.getValidAccessToken(user);
			// the signed in user's own address is what keeps them out of the name a
			// chat is given
			String userEmail = MicrosoftLoginUtils.getMicrosoftEmail(user);
			List<Map<String, Object>> chats = MicrosoftTeamsMessageHelper.listChats(accessToken, userEmail,
					includeLastMessage, unreadOnly, limit, since, query, person);

			Map<String, Object> output = new LinkedHashMap<>();
			output.put("count", chats.size());
			if (since != null) {
				output.put("days", days);
			}
			if (includeLastMessage) {
				output.put("unreadCount",
						chats.stream().filter(chat -> Boolean.TRUE.equals(chat.get("hasUnread"))).count());
			}
			if (searching && chats.isEmpty()) {
				output.put("note",
						"No chats matched query/person in chat titles or members. For unnamed 1:1 chats, filter by person without query and read messages with ListChatMessages.");
			}
			output.put("chats", chats);
			return new NounMetadata(output, PixelDataType.CUSTOM_DATA_STRUCTURE);
		} catch (SemossPixelException e) {
			classLogger.error("Error while listing the Microsoft Teams chats of the signed in user", e);
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to list the Microsoft Teams chats of the signed in user", e);
			throw new SemossPixelException(
					"An error occurred retrieving the list of chats. Error message: " + e.getMessage());
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"List or search the Microsoft Teams chats the signed in user is part of (by topic/name, participant, or unread state).")
				.key(ReactorKeysEnum.LIMIT,
						key -> key.minimum(1).description("Optional maximum number of chats to return. Defaults to "
								+ DEFAULT_LIMIT + " and is capped at " + MAX_LIMIT + "."))
				.key(INCLUDE_LAST_MESSAGE, key -> key.type(Boolean.class).description(
						"Optional boolean for whether the last message of each chat comes back, which is also what decides whether the chat is reported as unread. Defaults to false (leave false when searching or listing unless you need unread status)."))
				.key(UNREAD_ONLY, key -> key.type(Boolean.class).description(
						"Optional boolean for returning only the chats holding messages the signed in user has not read, newest first. Looks back "
								+ DEFAULT_UNREAD_DAYS + " days unless days is given. Defaults to false."))
				.key(DAYS, key -> key.type(Integer.class).minimum(1).description(
						"Optional number of days back to look, by when each chat's last message arrived. Defaults to "
								+ DEFAULT_UNREAD_DAYS + " with unreadOnly and to no limit otherwise; capped at "
								+ MAX_DAYS + "."))
				.key(QUERY,
						"Optional keyword(s) to match against chat topic/name and participant names or emails across up to 250 recent chats (for unnamed 1:1 chats, filter with person without query).")
				.key(PERSON,
						"Optional person name or email to return only chats that person participates in.");
	}
}
