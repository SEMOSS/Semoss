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

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.util.Timeout;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.ToNumberPolicy;
import com.google.gson.reflect.TypeToken;

import prerna.io.connector.ConnectorGuards;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.io.connector.ms.MicrosoftMessageDisplay;
import prerna.io.connector.ms.MicrosoftTokenFiller;
import prerna.io.connector.ms.onedrive.MicrosoftOneDriveHelper;
import prerna.security.HttpHelperUtility;
import prerna.security.HttpStatusException;
import prerna.util.ValueUtils;

/**
 * The Teams messaging operations of Microsoft Graph, as plain calls.
 *
 * <p>
 * Everything here is delegated: the token says who the signed in user is, so a
 * message is posted as that person and the chats that can be listed are theirs.
 * This is the counterpart of {@code MicrosoftTeamsBotClient}, which posts as a
 * registered bot through the Bot Framework connector; that one answers a
 * conversation the bot was addressed in, and this one acts as the person using
 * the product.
 * </p>
 *
 * <p>
 * A chat and a channel hold the same {@code chatMessage} but hang it off
 * different urls, and the differences that follow from that are worth knowing:
 * </p>
 * <ul>
 * <li>A channel message can carry a subject and can have replies underneath it,
 * so a reply is posted to the message rather than to the channel.</li>
 * <li>A chat message has neither. A chat is instead identified by its id, which
 * is why sending to a person means finding or creating the chat first.</li>
 * <li>Deleting a chat message is the one call Graph documents only under
 * {@code /users/{id}/chats}, so the signed in user's id is read for it.</li>
 * </ul>
 *
 * <p>
 * There is no edit here because Graph has none. A {@code PATCH} of a message
 * body answers "PATCH is not supported on specified properties": the only
 * property the update accepts is the data loss prevention
 * {@code policyViolation}. Changing what a message says means deleting it and
 * sending another.
 * </p>
 *
 * <p>
 * A file in a message is a reference rather than a payload: the file lives in a
 * drive and the message points at it. So sending one means uploading it first,
 * with {@code MicrosoftOneDriveUploadFile} for a chat or
 * {@code MicrosoftTeamsUploadFile} for a channel, and passing the url that
 * comes back. Reading one means downloading from that url, which is why the
 * attachment download delegates to {@link MicrosoftOneDriveHelper} rather than
 * fetching bytes of its own.
 * </p>
 */
public class MicrosoftTeamsMessageHelper {

	private static final Logger classLogger = LogManager.getLogger(MicrosoftTeamsMessageHelper.class);

	// how many numbered names, such as "photo (2).png", are tried before giving up
	private static final int MAX_NAME_ATTEMPTS = 1000;

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping()
			.setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();

	private static final String GRAPH_BASE = MicrosoftTokenFiller.MS_GRAPH_BASE_API + "/v1.0";

	private static final String ID = "id";
	private static final String NAME = "name";
	private static final String USER = "user";
	private static final String BODY = "body";
	private static final String VALUE = "value";
	private static final String TOPIC = "topic";
	private static final String CHATS = "/chats/";
	private static final String CONTENT = "content";
	private static final String MESSAGES = "/messages/";
	private static final String REPLIES = "/replies/";
	private static final String CONTENT_TYPE = "contentType";
	private static final String CONTENT_URL = "contentUrl";
	private static final String DISPLAY_NAME = "displayName";
	private static final String ATTACHMENTS = "attachments";
	private static final String NEXT_LINK = "@odata.nextLink";
	private static final String SOFT_DELETE = "/softDelete";
	private static final String HOSTED_CONTENTS = "/hostedContents";

	private static final String ONE_ON_ONE = "oneOnOne";
	private static final String GROUP = "group";
	private static final List<String> CHAT_TYPES = Arrays.asList(ONE_ON_ONE, GROUP);

	private static final String MEMBERS = "members";
	// members kept per chat in a list of chats; GetChat returns them all
	private static final int LIST_CHAT_MEMBERS = 5;
	private static final String LAST_MESSAGE_PREVIEW = "lastMessagePreview";
	private static final String HAS_UNREAD = "hasUnread";

	/**
	 * How many chats a listing reads through before giving up. Narrowing to the
	 * unread ones walks the list until it finds enough of them, so this is what
	 * stops a user with nothing unread and a long history from paging forever.
	 */
	// older chats in a row that end a walk with a cutoff
	private static final int OLDER_RUN_TO_STOP = 25;
	private static final int MAX_CHATS_SCANNED = 500;
	private static final int CHAT_SEARCH_MAX_SCANNED = 250;
	private static final long CHAT_SEARCH_DEADLINE_MS = 8_000L;
	private static final Timeout CHAT_SEARCH_PAGE_TIMEOUT = Timeout.ofSeconds(8);
	private static final int CHAT_PREVIEW_CHARS = 200;

	/**
	 * How many messages one page of a listing asks Graph for. Graph rejects a
	 * larger page than this on both message collections.
	 */
	private static final int PAGE_SIZE = 50;

	/**
	 * How many chats one page asks for. Graph caps a chat listing that expands the
	 * members at 25 however large a page is asked for, so this asks for what it
	 * will actually answer and follows the paging from there.
	 */
	private static final int CHAT_PAGE_SIZE = 25;

	// the largest chat page Graph answers when only the last message is expanded
	private static final int CHAT_PREVIEW_PAGE_SIZE = 50;

	/**
	 * How many hits one message search asks Graph for. Graph documents 500 as the
	 * largest search page but shows message searches with 25, so this stays at 25
	 * and follows the paging from there.
	 */
	private static final int SEARCH_PAGE_SIZE = 25;

	/**
	 * How many hits a message search reads through before it stops. Keeping only
	 * the chat messages can drop most of a page, so this is what bounds a search
	 * that keeps finding channel posts.
	 */
	private static final int MAX_SEARCH_HITS_SCANNED = 500;

	/**
	 * One page of a message search.
	 *
	 * @param messages   the messages found, newest first
	 * @param nextOffset the offset the next page starts from
	 * @param hasMore    whether Graph holds more matches past this page
	 */
	public record MessageSearchPage(List<Map<String, Object>> messages, int nextOffset, boolean hasMore) {
	}

	/**
	 * Utility class constructor intentionally hidden.
	 */
	private MicrosoftTeamsMessageHelper() {

	}

	/**
	 * Lists the chats the signed in user is in.
	 *
	 * <p>
	 * Whether a chat holds anything unread is a comparison of two things Graph
	 * keeps apart: the {@code viewpoint} on the chat says when the user last read
	 * it, and the last message says when something last arrived. The read marker
	 * comes back on its own, so asking for unread state is really asking for the
	 * last message of every chat, which is why it is a choice rather than the
	 * default.
	 * </p>
	 *
	 * @param accessToken        Microsoft Graph access token for the user
	 * @param userEmail          optional address of the signed in user, so a chat
	 *                           is named after whoever else is in it
	 * @param includeLastMessage whether the last message of each chat comes back,
	 *                           which is also what decides {@code hasUnread}
	 * @param unreadOnly         whether to keep only the chats holding something
	 *                           the user has not read, which implies reading the
	 *                           last message
	 * @param limit              maximum number of chats to return; values less than
	 *                           or equal to 0 return every chat
	 * @return the chats, most recently active first, as Graph orders them
	 * @throws Exception if the list retrieval fails
	 */
	public static List<Map<String, Object>> listChats(String accessToken, String userEmail, boolean includeLastMessage,
			boolean unreadOnly, int limit) throws Exception {
		return listChats(accessToken, userEmail, includeLastMessage, unreadOnly, limit, null);
	}

	/**
	 * Lists the chats the signed in user is in, newest last message first, stopping
	 * at chats whose last message is older than {@code since}.
	 *
	 * @param since optional cutoff; null reads back as far as the other bounds
	 *              allow
	 * @see #listChats(String, String, boolean, boolean, int)
	 */
	public static List<Map<String, Object>> listChats(String accessToken, String userEmail, boolean includeLastMessage,
			boolean unreadOnly, int limit, Instant since) throws Exception {
		return listChats(accessToken, userEmail, includeLastMessage, unreadOnly, limit, since, null, null);
	}

	/**
	 * Lists or searches the chats the signed in user is in, optionally filtering by
	 * {@code query} (chat topic/name or participant names/emails) and/or
	 * {@code person} (participant names/emails).
	 */
	public static List<Map<String, Object>> listChats(String accessToken, String userEmail, boolean includeLastMessage,
			boolean unreadOnly, int limit, Instant since, String query, String person) throws Exception {
		try {
			List<String> queryWords = chatSearchTokens(query);
			List<String> personWords = chatSearchTokens(person);
			if (!queryWords.isEmpty() || !personWords.isEmpty()) {
				return searchChats(accessToken, userEmail, includeLastMessage, unreadOnly, limit, since, queryWords,
						personWords);
			}
			boolean withPreview = includeLastMessage || unreadOnly || since != null;
			// the last message names most 1:1 chats, so only a plain listing pays for the
			// members
			String nextUrl = withPreview ? chatsUrl(LAST_MESSAGE_PREVIEW, CHAT_PREVIEW_PAGE_SIZE, true)
					: chatsUrl(MEMBERS, CHAT_PAGE_SIZE, false);

			List<Map<String, Object>> chats = new ArrayList<>();
			int scanned = 0;
			// Graph's newest first order is not strict, so the cutoff ends the walk only
			// after a run of older chats rather than at the first one
			int olderRun = 0;
			walk: while (nextUrl != null) {
				Map<String, Object> json = readMap(
						HttpHelperUtility.getRequest(ConnectorGuards.requireUnder(nextUrl, MicrosoftTokenFiller.MS_GRAPH_BASE_API),
								headers(accessToken), null, null, null));
				if (json == null) {
					break;
				}

				for (Map<String, Object> chat : mapList(json.get(VALUE))) {
					scanned++;
					Map<String, Object> described = MicrosoftTeamsMessageMapper.toChat(chat, userEmail,
							LIST_CHAT_MEMBERS);
					Instant at = lastMessageAt(described);
					if (since != null && at != null && !at.isBefore(since)) {
						olderRun = 0;
					}
					if (since != null && (at == null || at.isBefore(since))) {
						if (at != null && ++olderRun >= OLDER_RUN_TO_STOP) {
							break walk;
						}
						continue;
					}
					// a chat the user hid in Teams is not one they are waiting on
					if (unreadOnly && (!Boolean.TRUE.equals(described.get(HAS_UNREAD))
							|| Boolean.TRUE.equals(described.get("isHidden")))) {
						continue;
					}
					chats.add(described);
					if (limit > 0 && chats.size() >= limit) {
						break walk;
					}
				}
				// narrowing to the unread ones walks the whole list when nothing is
				// unread, so the walk is bounded rather than left to the chat count
				if (scanned >= MAX_CHATS_SCANNED) {
					classLogger.warn("Stopped after reading {} Microsoft Teams chats", scanned);
					break;
				}
				Object next = json.get(NEXT_LINK);
				nextUrl = next == null ? null : next.toString();
			}
			if (withPreview) {
				nameOneOnOnes(accessToken, userEmail, chats);
			}
			return chats;
		} catch (Exception e) {
			classLogger.error("Failed to list the Microsoft Teams chats of the signed in user.", e);
			throw e;
		}
	}

	private static List<Map<String, Object>> searchChats(String accessToken, String userEmail,
			boolean includeLastMessage, boolean unreadOnly, int limit, Instant since, List<String> queryWords,
			List<String> personWords) throws Exception {
		String nextUrl = chatsUrl(MEMBERS, CHAT_PAGE_SIZE, false);
		List<Map<String, Object>> matches = new ArrayList<>();
		long deadline = System.currentTimeMillis() + CHAT_SEARCH_DEADLINE_MS;
		int scanned = 0;
		int pages = 0;
		while (nextUrl != null && scanned < CHAT_SEARCH_MAX_SCANNED) {
			if (pages > 0 && System.currentTimeMillis() >= deadline) {
				break;
			}
			Map<String, Object> json = readMap(HttpHelperUtility.getRequest(
					ConnectorGuards.requireUnder(nextUrl, MicrosoftTokenFiller.MS_GRAPH_BASE_API), headers(accessToken),
					null, null, null, CHAT_SEARCH_PAGE_TIMEOUT));
			if (json == null) {
				break;
			}
			pages++;
			for (Map<String, Object> chat : mapList(json.get(VALUE))) {
				scanned++;
				Map<String, Object> described = MicrosoftTeamsMessageMapper.toChat(chat, userEmail,
						LIST_CHAT_MEMBERS);
				if (since != null) {
					Instant at = chatActivityAt(described);
					if (at == null || at.isBefore(since)) {
						continue;
					}
				}
				if (!matchesChat(chat, described, queryWords, personWords)) {
					continue;
				}
				matches.add(described);
				if (scanned >= CHAT_SEARCH_MAX_SCANNED) {
					break;
				}
			}
			Object next = json.get(NEXT_LINK);
			nextUrl = next == null ? null : next.toString();
		}

		matches.sort(Comparator.comparing(MicrosoftTeamsMessageHelper::chatActivityAt,
				Comparator.nullsLast(Comparator.reverseOrder())));

		if (!includeLastMessage && !unreadOnly) {
			return limit > 0 && matches.size() > limit ? new ArrayList<>(matches.subList(0, limit)) : matches;
		}

		int enrichMax = unreadOnly ? Math.min(matches.size(), Math.max(limit > 0 ? limit * 2 : 20, 20))
				: Math.min(matches.size(), limit > 0 ? limit : matches.size());
		List<Map<String, Object>> out = new ArrayList<>();
		for (int i = 0; i < enrichMax; i++) {
			Map<String, Object> chat = matches.get(i);
			String chatId = ValueUtils.toNonBlankString(chat.get(ID));
			if (chatId != null) {
				try {
					List<Map<String, Object>> latest = listChatMessages(accessToken, chatId, CHAT_PREVIEW_CHARS, 1,
							false, Timeout.ofSeconds(5));
					if (!latest.isEmpty()) {
						Map<String, Object> last = latest.get(0);
						chat.put("lastMessage", last);
						String lastAt = ValueUtils.toNonBlankString(last.get("createdDateTime"));
						String readAt = ValueUtils.toNonBlankString(chat.get("lastMessageReadDateTime"));
						chat.put(HAS_UNREAD, MicrosoftTeamsMessageMapper.isUnread(lastAt, readAt));
					}
				} catch (Exception e) {
					classLogger.debug("Could not read latest message for chat '{}': {}", chatId, e.getMessage());
				}
			}
			if (unreadOnly && (!Boolean.TRUE.equals(chat.get(HAS_UNREAD))
					|| Boolean.TRUE.equals(chat.get("isHidden")))) {
				continue;
			}
			out.add(chat);
			if (limit > 0 && out.size() >= limit) {
				break;
			}
		}
		return out;
	}

	private static List<String> chatSearchTokens(String text) {
		if (text == null || text.isBlank()) {
			return List.of();
		}
		List<String> tokens = new ArrayList<>();
		for (String part : text.trim().toLowerCase(Locale.ROOT).split("[\\s,;]+")) {
			String cleaned = part.replaceAll("^[^\\p{L}\\p{N}@._+-]+|[^\\p{L}\\p{N}@._+-]+$", "");
			if (cleaned.length() >= 2) {
				tokens.add(cleaned);
			}
		}
		if (tokens.isEmpty()) {
			String single = text.trim().toLowerCase(Locale.ROOT);
			if (!single.isEmpty()) {
				tokens.add(single);
			}
		}
		return tokens;
	}

	private static boolean matchesChat(Map<String, Object> rawChat, Map<String, Object> described,
			List<String> queryWords, List<String> personWords) {
		StringBuilder memberText = new StringBuilder();
		for (Map<String, Object> member : mapList(rawChat.get(MEMBERS))) {
			Object name = member.get(DISPLAY_NAME);
			Object email = member.get("email");
			if (name != null) {
				memberText.append(' ').append(name);
			}
			if (email != null) {
				memberText.append(' ').append(email);
			}
		}
		String display = ValueUtils.toNonBlankString(described.get(DISPLAY_NAME));
		String topic = ValueUtils.toNonBlankString(described.get(TOPIC));
		String personHaystack = (memberText.toString() + " " + (display == null ? "" : display))
				.toLowerCase(Locale.ROOT);
		if (!personWords.isEmpty() && !personWords.stream().allMatch(personHaystack::contains)) {
			return false;
		}
		if (!queryWords.isEmpty()) {
			String queryHaystack = ((topic == null ? "" : topic) + " " + personHaystack).toLowerCase(Locale.ROOT);
			if (!queryWords.stream().allMatch(queryHaystack::contains)) {
				return false;
			}
		}
		return true;
	}

	private static Instant chatActivityAt(Map<String, Object> chat) {
		Instant last = lastMessageAt(chat);
		if (last != null) {
			return last;
		}
		for (String key : List.of("lastUpdatedDateTime", "createdDateTime")) {
			String text = ValueUtils.toNonBlankString(chat.get(key));
			if (text == null) {
				continue;
			}
			try {
				Instant at = Instant.parse(text);
				if (!at.isBefore(Instant.EPOCH)) {
					return at;
				}
			} catch (DateTimeParseException ignored) {
				// try next timestamp
			}
		}
		return null;
	}

	// A 1:1 chat has no topic and was listed without members: name it after the
	// other person,
	// taken from the last message when they sent it, else from that chat's members.
	private static void nameOneOnOnes(String accessToken, String userEmail, List<Map<String, Object>> chats) {
		String myId = null;
		boolean myIdRead = false;
		for (Map<String, Object> chat : chats) {
			if (!ONE_ON_ONE.equals(chat.get("chatType")) || chat.get(DISPLAY_NAME) != null) {
				continue;
			}
			if (!myIdRead) {
				myIdRead = true;
				try {
					myId = signedInUserId(accessToken);
				} catch (Exception e) {
					// without it every unnamed 1:1 reads its members instead
					classLogger.warn("Could not read the signed in user's Microsoft id", e);
				}
			}
			if (chat.get("lastMessage") instanceof Map<?, ?> last && myId != null
					&& last.get("fromId") instanceof String fromId && !fromId.equals(myId)
					&& last.get("fromName") instanceof String fromName && !fromName.isBlank()) {
				Map<String, Object> other = new LinkedHashMap<>();
				other.put("userId", fromId);
				other.put("name", fromName);
				chat.put(MEMBERS, new ArrayList<>(List.of(other)));
				chat.put(DISPLAY_NAME, fromName);
				continue;
			}
			try {
				String url = chatPath(String.valueOf(chat.get("id"))) + "/members";
				Map<String, Object> json = readMap(
						HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null));
				List<Map<String, Object>> members = new ArrayList<>();
				for (Map<String, Object> member : mapList(json == null ? null : json.get(VALUE))) {
					Map<String, Object> described = MicrosoftTeamsMessageMapper.toMember(member);
					members.add(described);
					Object email = described.get("email");
					Object name = described.get("name");
					boolean isMe = userEmail != null && email != null
							&& userEmail.trim().equalsIgnoreCase(email.toString());
					if (!isMe && name != null && chat.get(DISPLAY_NAME) == null) {
						chat.put(DISPLAY_NAME, name.toString());
					}
				}
				if (!members.isEmpty()) {
					chat.put(MEMBERS, members);
				}
			} catch (Exception e) {
				// the chat still lists, with its last message, just without a name
				classLogger.warn("Could not read the members of Microsoft Teams chat '{}'", chat.get("id"), e);
			}
		}
	}

	/**
	 * The url a chat listing starts at.
	 *
	 * @param expand      what to expand alongside each chat
	 * @param pageSize    how many chats one page asks for
	 * @param newestFirst whether Graph sorts by the last message, newest first
	 * @return the url
	 */
	private static String chatsUrl(String expand, int pageSize, boolean newestFirst) {
		return GRAPH_BASE + "/me/chats?$expand=" + expand + "&$top=" + pageSize
				+ (newestFirst ? "&$orderby=lastMessagePreview/createdDateTime%20desc" : "");
	}

	// when the chat's last message arrived; null when Graph gave none or the 0001
	// placeholder
	private static Instant lastMessageAt(Map<String, Object> chat) {
		if (!(chat.get("lastMessage") instanceof Map<?, ?> last)) {
			return null;
		}
		String text = ValueUtils.toNonBlankString(last.get("createdDateTime"));
		if (text == null) {
			return null;
		}
		try {
			Instant at = Instant.parse(text);
			return at.isBefore(Instant.EPOCH) ? null : at;
		} catch (DateTimeParseException e) {
			return null;
		}
	}

	/**
	 * Reads one chat, including who is in it.
	 *
	 * @param accessToken Microsoft Graph access token for the user
	 * @param chatId      id of the chat
	 * @param userEmail   optional address of the signed in user
	 * @return the chat
	 * @throws IllegalArgumentException if required inputs are missing
	 * @throws Exception                if the read fails
	 */
	public static Map<String, Object> getChat(String accessToken, String chatId, String userEmail) throws Exception {
		try {
			requireValue(chatId, "Chat ID is required to read a Microsoft Teams chat.");

			String url = chatPath(chatId) + "?$expand=members";
			Map<String, Object> chat = readMap(
					HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null));
			if (chat == null) {
				throw new IllegalStateException("Microsoft Graph returned no chat for chat id = " + chatId);
			}
			return MicrosoftTeamsMessageMapper.toChat(chat, userEmail);
		} catch (Exception e) {
			classLogger.error("Failed to read Microsoft Teams chat '{}'.", chatId, e);
			throw e;
		}
	}

	/**
	 * Starts a chat with one or more people.
	 *
	 * <p>
	 * The signed in user is always in the chat, whether or not they were named, so
	 * the members passed are the other people. Asking for a one on one chat with
	 * somebody the user already has one with answers that same chat rather than a
	 * second one, which is what makes this safe to call before every send.
	 * </p>
	 *
	 * @param accessToken Microsoft Graph access token for the user
	 * @param chatType    {@code oneOnOne} or {@code group}
	 * @param members     email addresses or user ids of the other people
	 * @param topic       optional title, which Graph accepts for a group chat only
	 * @param userEmail   optional address of the signed in user
	 * @return the chat as Graph created or found it
	 * @throws IllegalArgumentException if required inputs are missing or invalid
	 * @throws Exception                if the create fails
	 */
	public static Map<String, Object> createChat(String accessToken, String chatType, String[] members, String topic,
			String userEmail) throws Exception {
		try {
			if (members == null || members.length == 0) {
				throw new IllegalArgumentException(
						"At least one other person is required to start a Microsoft Teams chat.");
			}
			String type = ValueUtils.isBlank(chatType) ? ONE_ON_ONE : oneOf(chatType, CHAT_TYPES, "Chat type");
			if (ONE_ON_ONE.equals(type) && members.length > 1) {
				throw new IllegalArgumentException(
						"A one on one chat holds the signed in user and one other person. Ask for a group chat to include "
								+ members.length + " others.");
			}

			List<Map<String, Object>> conversationMembers = new ArrayList<>();
			conversationMembers.add(conversationMember(signedInUserId(accessToken)));
			for (String member : members) {
				conversationMembers.add(conversationMember(resolveUserId(accessToken, member)));
			}

			Map<String, Object> request = new LinkedHashMap<>();
			request.put("chatType", type);
			if (!ValueUtils.isBlank(topic)) {
				if (ONE_ON_ONE.equals(type)) {
					// Graph refuses a topic on a one on one chat, and dropping it is
					// friendlier than failing a send over a label nobody sees
					classLogger.warn("Ignoring the topic '{}' asked for on a one on one Microsoft Teams chat", topic);
				} else {
					request.put(TOPIC, topic.trim());
				}
			}
			request.put("members", conversationMembers);

			String response = HttpHelperUtility.postRequestStringBody(GRAPH_BASE + "/chats", headers(accessToken),
					GSON.toJson(request), ContentType.APPLICATION_JSON, null, null, null);
			Map<String, Object> chat = readMap(response);
			if (chat == null) {
				throw new IllegalStateException("Microsoft Graph returned no chat for the create request.");
			}
			return MicrosoftTeamsMessageMapper.toChat(chat, userEmail);
		} catch (Exception e) {
			classLogger.error("Failed to start a Microsoft Teams chat with {}.", Arrays.toString(members), e);
			throw e;
		}
	}

	/**
	 * Finds the group chat holding the signed in user and exactly the people named.
	 * Graph starts a new group chat on every create, so this is what lets a second
	 * message to the same people land where the first one did.
	 *
	 * @param accessToken Microsoft Graph access token for the user
	 * @param members     email addresses or user ids of the other people
	 * @return the chat's id, or null when there is none or the chats cannot be read
	 * @throws Exception if somebody named is not in the directory
	 */
	static String findGroupChat(String accessToken, String[] members) throws Exception {
		Set<String> wanted = new HashSet<>();
		wanted.add(signedInUserId(accessToken).toLowerCase(Locale.ROOT));
		String name = null;
		for (String member : members) {
			Map<String, Object> user = resolveUser(accessToken, member);
			wanted.add(String.valueOf(user.get(ID)).toLowerCase(Locale.ROOT));
			name = String.valueOf(user.get(DISPLAY_NAME));
		}
		// Graph filters chats by a member's name only, so each one found is matched on
		// ids
		String url = GRAPH_BASE + "/me/chats?$expand=members&$filter="
				+ encode("members/any(o: o/displayname eq '" + name.replace("'", "''") + "')");
		try {
			// shortcut: a match past the first MAX_CHATS_SCANNED chats with that person is
			// missed and a new chat
			// started, upgrade if Graph adds a chat lookup by members
			for (Map<String, Object> chat : getPagedValues(accessToken, url, MAX_CHATS_SCANNED)) {
				Set<String> ids = new HashSet<>();
				for (Map<String, Object> member : mapList(chat.get(MEMBERS))) {
					ids.add(String.valueOf(member.get("userId")).toLowerCase(Locale.ROOT));
				}
				if (GROUP.equals(chat.get("chatType")) && ids.equals(wanted)) {
					return String.valueOf(chat.get(ID));
				}
			}
		} catch (Exception e) {
			// a new chat still carries the message, as it did before chats were looked up
			classLogger.warn("Could not look for an existing Microsoft Teams group chat", e);
		}
		return null;
	}

	/**
	 * Reads the messages of a chat, newest first by when each was sent.
	 *
	 * <p>
	 * Graph sorts a chat's messages by when each last changed unless told
	 * otherwise, so an old message somebody edited or reacted to would land among
	 * the newest. The listing asks for the order they were sent in instead, which
	 * is what makes a limit keep the latest part of the conversation.
	 * </p>
	 *
	 * @param accessToken  Microsoft Graph access token for the user
	 * @param chatId       id of the chat to read
	 * @param maxBodyChars the longest body to return before truncating it, or 0 to
	 *                     return whatever length it is
	 * @param limit        maximum number of messages to return; values less than or
	 *                     equal to 0 return every message
	 * @return the messages, newest first by when each was sent
	 * @throws IllegalArgumentException if required inputs are missing
	 * @throws Exception                if the list retrieval fails
	 */
	public static List<Map<String, Object>> listChatMessages(String accessToken, String chatId, int maxBodyChars,
			int limit) throws Exception {
		return listChatMessages(accessToken, chatId, maxBodyChars, limit, false);
	}

	/** Opt-in original bodies are for UI display only. */
	public static List<Map<String, Object>> listChatMessages(String accessToken, String chatId, int maxBodyChars,
			int limit, boolean includeDisplayBody) throws Exception {
		return listChatMessages(accessToken, chatId, maxBodyChars, limit, includeDisplayBody, null);
	}

	/**
	 * As above, for a read nobody is waiting at: each request to Graph is given up
	 * after {@code timeout}, so one that is never answered ends in an exception
	 * and does not hold its thread for good. A null timeout waits for as long as
	 * Graph takes, as the other listings do.
	 */
	public static List<Map<String, Object>> listChatMessages(String accessToken, String chatId, int maxBodyChars,
			int limit, boolean includeDisplayBody, Timeout timeout) throws Exception {
		return listChatMessages(accessToken, chatId, maxBodyChars, limit, includeDisplayBody, timeout, null);
	}

	/**
	 * As above, reading only the messages sent before {@code before} (an ISO-8601
	 * instant), so a caller can page back past the newest {@code limit}. A null or
	 * blank {@code before} starts at the newest message.
	 */
	public static List<Map<String, Object>> listChatMessages(String accessToken, String chatId, int maxBodyChars,
			int limit, boolean includeDisplayBody, Timeout timeout, String before) throws Exception {
		try {
			requireValue(chatId, "Chat ID is required to read Microsoft Teams chat messages.");

			String url = chatPath(chatId) + "/messages?$top=" + pageSize(limit) + "&$orderby=createdDateTime%20desc";
			if (before != null && !before.isBlank()) {
				// Graph needs the filter on the same property as the orderby
				url += "&$filter=createdDateTime%20lt%20" + parseBefore(before);
			}
			List<Map<String, Object>> result = new ArrayList<>();
			for (Map<String, Object> message : getPagedValues(accessToken, url, limit, timeout)) {
				Map<String, Object> described = MicrosoftTeamsMessageMapper.toMessage(message, maxBodyChars, false);
				if (includeDisplayBody) {
					described.put("displayBody",
							MicrosoftMessageDisplay.body(message, String.valueOf(described.get("body"))));
				}
				result.add(described);
			}
			return result;
		} catch (Exception e) {
			classLogger.error("Failed to read the messages of Microsoft Teams chat '{}'.", chatId, e);
			throw e;
		}
	}

	/** Normalizes a before value to an instant Graph accepts in a filter. */
	private static String parseBefore(String before) {
		try {
			return Instant.parse(before.trim()).toString();
		} catch (DateTimeParseException e) {
			throw new IllegalArgumentException(
					"before must be an ISO-8601 UTC time such as 2026-12-07T14:03:22Z, copied from a message's createdDateTime.");
		}
	}

	/**
	 * Searches the Teams messages the signed in user can read, in their chats and
	 * in the channels of their teams.
	 *
	 * <p>
	 * This is the Microsoft Search index rather than a message listing: it matches
	 * the text of a message, the name of whoever sent it and the files attached to
	 * it, and it reads Keyword Query Language such as {@code from:ada} or
	 * {@code sent>2026-10-01}. Graph answers newest first and takes no other order;
	 * the page is put newest first again here once it is read, so its order holds
	 * whatever Graph sends.
	 * </p>
	 *
	 * <p>
	 * Graph cannot be asked for chat messages alone, so leaving out channel posts
	 * happens here, reading on past them until the page is full. The offset that
	 * comes back counts every match read, kept or not, which is what lets the next
	 * page start where this one stopped.
	 * </p>
	 *
	 * @param accessToken Microsoft Graph access token for the user
	 * @param search      what to look for
	 * @param offset      how many matches to skip first
	 * @param limit       how many messages the page holds
	 * @param chatsOnly   whether channel posts are left out
	 * @return the page
	 * @throws IllegalArgumentException if required inputs are missing
	 * @throws Exception                if the search fails
	 */
	public static MessageSearchPage searchMessages(String accessToken, String search, int offset, int limit,
			boolean chatsOnly) throws Exception {
		try {
			requireValue(search, "Search text is required to search Microsoft Teams messages.");

			List<Map<String, Object>> found = new ArrayList<>();
			int start = Math.max(0, offset);
			int next = start;
			boolean hasMore = true;
			while (found.size() < limit && hasMore && next - start < MAX_SEARCH_HITS_SCANNED) {
				int size = chatsOnly ? SEARCH_PAGE_SIZE : Math.min(SEARCH_PAGE_SIZE, limit - found.size());
				Map<String, Object> container = searchHits(accessToken, search.trim(), next, size);
				List<Map<String, Object>> hits = mapList(container == null ? null : container.get("hits"));
				if (hits.isEmpty()) {
					hasMore = false;
					break;
				}
				int read = 0;
				for (Map<String, Object> hit : hits) {
					read++;
					Map<String, Object> described = MicrosoftTeamsMessageMapper.toSearchHit(hit);
					if (described == null
							|| (chatsOnly && MicrosoftTeamsMessageMapper.CHANNEL.equals(described.get("kind")))) {
						continue;
					}
					found.add(described);
					if (found.size() >= limit) {
						break;
					}
				}
				next += read;
				hasMore = read < hits.size() || Boolean.TRUE.equals(container.get("moreResultsAvailable"));
			}
			found.sort((a, b) -> MicrosoftTeamsMessageMapper.compareNewestFirst(a.get("createdDateTime"),
					b.get("createdDateTime")));
			return new MessageSearchPage(found, next, hasMore);
		} catch (Exception e) {
			classLogger.error("Failed to search Microsoft Teams messages for '{}'.", search, e);
			throw e;
		}
	}

	/**
	 * Asks the search index for one page of Teams messages.
	 *
	 * @return the page's hits container, or null when Graph answered with none
	 */
	private static Map<String, Object> searchHits(String accessToken, String search, int from, int size)
			throws Exception {
		Map<String, Object> request = new LinkedHashMap<>();
		request.put("entityTypes", List.of("chatMessage"));
		request.put("query", Map.of("queryString", search));
		request.put("from", from);
		request.put("size", size);
		String response = HttpHelperUtility.postRequestStringBody(GRAPH_BASE + "/search/query", headers(accessToken),
				GSON.toJson(Map.of("requests", List.of(request))), ContentType.APPLICATION_JSON, null, null, null);
		List<Map<String, Object>> answers = mapList(readValue(response));
		List<Map<String, Object>> containers = answers.isEmpty() ? List.of()
				: mapList(answers.get(0).get("hitsContainers"));
		return containers.isEmpty() ? null : containers.get(0);
	}

	/**
	 * Reads one message of a chat.
	 *
	 * @param accessToken  Microsoft Graph access token for the user
	 * @param chatId       id of the chat holding the message
	 * @param messageId    id of the message
	 * @param maxBodyChars the longest body to return before truncating it, or 0 to
	 *                     return whatever length it is
	 * @return the message
	 * @throws IllegalArgumentException if required inputs are missing
	 * @throws Exception                if the read fails
	 */
	public static Map<String, Object> getChatMessage(String accessToken, String chatId, String messageId,
			int maxBodyChars) throws Exception {
		try {
			requireValue(chatId, "Chat ID is required to read a Microsoft Teams chat message.");
			requireValue(messageId, "Message ID is required to read a Microsoft Teams chat message.");

			String url = chatPath(chatId) + MESSAGES + ConnectorGuards.segment(messageId);
			return readMessage(accessToken, url, maxBodyChars, false);
		} catch (Exception e) {
			classLogger.error("Failed to read message '{}' of Microsoft Teams chat '{}'.", messageId, chatId, e);
			throw e;
		}
	}

	/**
	 * Sends a message to a chat.
	 *
	 * @param accessToken     Microsoft Graph access token for the user
	 * @param chatId          id of the chat to post in
	 * @param content         what the message says
	 * @param html            whether the content is html rather than plain text
	 * @param mentions        optional email addresses or user ids to mention, which
	 *                        is what notifies those people
	 * @param attachmentUrls  optional urls of files already in a drive to attach
	 * @param attachmentNames optional names for those files, in the same order
	 * @param maxBodyChars    the longest body to return before truncating it, or 0
	 *                        to return whatever length it is
	 * @return the message as Graph posted it
	 * @throws IllegalArgumentException if required inputs are missing or invalid
	 * @throws Exception                if the send fails
	 */
	public static Map<String, Object> sendChatMessage(String accessToken, String chatId, String content, boolean html,
			String[] mentions, String[] attachmentUrls, String[] attachmentNames, int maxBodyChars) throws Exception {
		try {
			requireValue(chatId, "Chat ID is required to send a Microsoft Teams chat message.");

			Map<String, Object> request = buildMessage(accessToken, null, content, html, mentions, attachmentUrls,
					attachmentNames);
			String url = chatPath(chatId) + "/messages";
			return postMessage(accessToken, url, request, maxBodyChars);
		} catch (Exception e) {
			classLogger.error("Failed to send a message to Microsoft Teams chat '{}'.", chatId, e);
			throw e;
		}
	}

	/**
	 * Deletes a message of a chat.
	 *
	 * <p>
	 * This is the soft delete the Teams client performs when somebody deletes their
	 * own message: it disappears from the conversation for everybody, and only the
	 * person who sent it can delete it at all.
	 * </p>
	 *
	 * @param accessToken Microsoft Graph access token for the user
	 * @param chatId      id of the chat holding the message
	 * @param messageId   id of the message to delete
	 * @throws IllegalArgumentException if required inputs are missing
	 * @throws Exception                if the delete fails
	 */
	public static void deleteChatMessage(String accessToken, String chatId, String messageId) throws Exception {
		try {
			requireValue(chatId, "Chat ID is required to delete a Microsoft Teams chat message.");
			requireValue(messageId, "Message ID is required to delete a Microsoft Teams chat message.");

			// Graph documents this one only under a named user rather than under /me,
			// so the signed in user's id is read rather than assumed to be aliasable
			String url = GRAPH_BASE + "/users/" + ConnectorGuards.segment(signedInUserId(accessToken)) + CHATS
					+ ConnectorGuards.segment(chatId) + MESSAGES + ConnectorGuards.segment(messageId) + SOFT_DELETE;
			// answers 204 with no body
			HttpHelperUtility.postRequestStringBody(url, headers(accessToken), "", ContentType.APPLICATION_JSON, null,
					null, null);
		} catch (Exception e) {
			classLogger.error("Failed to delete message '{}' of Microsoft Teams chat '{}'.", messageId, chatId, e);
			throw e;
		}
	}

	/**
	 * Reads the messages posted in a channel.
	 *
	 * @param accessToken    Microsoft Graph access token for the user
	 * @param teamId         id of the team that owns the channel
	 * @param channelId      id of the channel to read
	 * @param includeReplies whether the replies underneath each message come back
	 *                       as well
	 * @param maxBodyChars   the longest body to return before truncating it, or 0
	 *                       to return whatever length it is
	 * @param limit          maximum number of messages to return; values less than
	 *                       or equal to 0 return every message
	 * @return the messages, most recent first, as Graph orders them
	 * @throws IllegalArgumentException if required inputs are missing
	 * @throws Exception                if the list retrieval fails
	 */
	public static List<Map<String, Object>> listChannelMessages(String accessToken, String teamId, String channelId,
			boolean includeReplies, int maxBodyChars, int limit) throws Exception {
		try {
			requireValue(teamId, "Team ID is required to read Microsoft Teams channel messages.");
			requireValue(channelId, "Channel ID is required to read Microsoft Teams channel messages.");

			String url = channelPath(teamId, channelId) + "/messages?$top=" + pageSize(limit)
					+ (includeReplies ? "&$expand=replies" : "");
			List<Map<String, Object>> messages = new ArrayList<>();
			for (Map<String, Object> message : getPagedValues(accessToken, url, limit)) {
				messages.add(MicrosoftTeamsMessageMapper.toMessage(message, maxBodyChars, includeReplies));
			}
			return messages;
		} catch (Exception e) {
			classLogger.error("Failed to read the messages of channel '{}' in Microsoft Team '{}'.", channelId, teamId,
					e);
			throw e;
		}
	}

	/**
	 * Reads one message posted in a channel, or one reply to it.
	 *
	 * @param accessToken    Microsoft Graph access token for the user
	 * @param teamId         id of the team that owns the channel
	 * @param channelId      id of the channel holding the message
	 * @param messageId      id of the message
	 * @param replyId        optional id of a reply to that message, which is what
	 *                       is read when it is given
	 * @param includeReplies whether the replies underneath the message come back as
	 *                       well, which does not apply when a reply was named
	 * @param maxBodyChars   the longest body to return before truncating it, or 0
	 *                       to return whatever length it is
	 * @return the message
	 * @throws IllegalArgumentException if required inputs are missing
	 * @throws Exception                if the read fails
	 */
	public static Map<String, Object> getChannelMessage(String accessToken, String teamId, String channelId,
			String messageId, String replyId, boolean includeReplies, int maxBodyChars) throws Exception {
		try {
			requireValue(teamId, "Team ID is required to read a Microsoft Teams channel message.");
			requireValue(channelId, "Channel ID is required to read a Microsoft Teams channel message.");
			requireValue(messageId, "Message ID is required to read a Microsoft Teams channel message.");

			boolean withReplies = includeReplies && ValueUtils.isBlank(replyId);
			return readMessage(accessToken, messagePath(teamId, channelId, messageId, replyId), maxBodyChars,
					withReplies);
		} catch (Exception e) {
			classLogger.error("Failed to read message '{}' of channel '{}' in Microsoft Team '{}'.", messageId,
					channelId, teamId, e);
			throw e;
		}
	}

	/**
	 * Posts a message in a channel, or a reply underneath one.
	 *
	 * @param accessToken     Microsoft Graph access token for the user
	 * @param teamId          id of the team that owns the channel
	 * @param channelId       id of the channel to post in
	 * @param replyToId       optional id of the message to reply to; a new
	 *                        conversation is started in the channel when blank
	 * @param subject         optional subject line, which Graph keeps for a new
	 *                        conversation and ignores on a reply
	 * @param content         what the message says
	 * @param html            whether the content is html rather than plain text
	 * @param mentions        optional email addresses or user ids to mention
	 * @param attachmentUrls  optional urls of files already in a drive to attach
	 * @param attachmentNames optional names for those files, in the same order
	 * @param maxBodyChars    the longest body to return before truncating it, or 0
	 *                        to return whatever length it is
	 * @return the message as Graph posted it
	 * @throws IllegalArgumentException if required inputs are missing or invalid
	 * @throws Exception                if the send fails
	 */
	public static Map<String, Object> sendChannelMessage(String accessToken, String teamId, String channelId,
			String replyToId, String subject, String content, boolean html, String[] mentions, String[] attachmentUrls,
			String[] attachmentNames, int maxBodyChars) throws Exception {
		try {
			requireValue(teamId, "Team ID is required to send a Microsoft Teams channel message.");
			requireValue(channelId, "Channel ID is required to send a Microsoft Teams channel message.");

			Map<String, Object> request = buildMessage(accessToken, subject, content, html, mentions, attachmentUrls,
					attachmentNames);
			String url = ValueUtils.isBlank(replyToId) ? channelPath(teamId, channelId) + "/messages"
					: channelPath(teamId, channelId) + MESSAGES + ConnectorGuards.segment(replyToId) + "/replies";
			return postMessage(accessToken, url, request, maxBodyChars);
		} catch (Exception e) {
			classLogger.error("Failed to send a message to channel '{}' in Microsoft Team '{}'.", channelId, teamId, e);
			throw e;
		}
	}

	/**
	 * Deletes a message posted in a channel, or a reply to one.
	 *
	 * @param accessToken Microsoft Graph access token for the user
	 * @param teamId      id of the team that owns the channel
	 * @param channelId   id of the channel holding the message
	 * @param messageId   id of the message
	 * @param replyId     optional id of a reply to that message, which is what is
	 *                    deleted when it is given
	 * @throws IllegalArgumentException if required inputs are missing
	 * @throws Exception                if the delete fails
	 */
	public static void deleteChannelMessage(String accessToken, String teamId, String channelId, String messageId,
			String replyId) throws Exception {
		try {
			requireValue(teamId, "Team ID is required to delete a Microsoft Teams channel message.");
			requireValue(channelId, "Channel ID is required to delete a Microsoft Teams channel message.");
			requireValue(messageId, "Message ID is required to delete a Microsoft Teams channel message.");

			String url = messagePath(teamId, channelId, messageId, replyId) + SOFT_DELETE;
			// answers 204 with no body
			HttpHelperUtility.postRequestStringBody(url, headers(accessToken), "", ContentType.APPLICATION_JSON, null,
					null, null);
		} catch (Exception e) {
			classLogger.error("Failed to delete message '{}' of channel '{}' in Microsoft Team '{}'.", messageId,
					channelId, teamId, e);
			throw e;
		}
	}

	/**
	 * Downloads something attached to a message.
	 *
	 * <p>
	 * Two kinds of thing can be attached, and both are handled here because a
	 * caller looking at a message cannot always tell which it is looking at. A file
	 * is an attachment pointing at a drive, and is fetched from that drive. A
	 * pasted image is hosted content, and is fetched from Graph's own endpoint for
	 * it. An attachment that is neither is a card, which is json rather than a
	 * file, and saying so is more use than writing it out.
	 * </p>
	 *
	 * @param accessToken  Microsoft Graph access token for the user
	 * @param chatId       id of the chat holding the message, or blank for a
	 *                     channel message
	 * @param teamId       id of the team, for a channel message
	 * @param channelId    id of the channel, for a channel message
	 * @param messageId    id of the message
	 * @param replyId      optional id of the reply holding the attachment
	 * @param attachmentId optional id of the attachment or of the hosted content;
	 *                     the only attachment is taken when the message has one and
	 *                     this is blank
	 * @param destination  local directory the file is written into
	 * @param fileName     optional local file name to write as; the name the
	 *                     attachment carries is used when blank
	 * @return map carrying the attachment {@code id}, its {@code name}, the local
	 *         {@code filePath} written, the {@code size} in bytes and
	 *         {@code success}
	 * @throws IllegalArgumentException if required inputs are missing, or the
	 *                                  attachment is not something that can be
	 *                                  downloaded or is over
	 *                                  {@link MicrosoftOneDriveHelper#MAX_DOWNLOAD_BYTES}
	 * @throws Exception                if the download or the file write fails
	 */
	public static Map<String, Object> downloadAttachment(String accessToken, String chatId, String teamId,
			String channelId, String messageId, String replyId, String attachmentId, String destination,
			String fileName) throws Exception {
		try {
			requireValue(messageId, "Message ID is required to download a Microsoft Teams attachment.");
			requireValue(destination, "A destination path is required to download a Microsoft Teams attachment.");

			String messageUrl = ValueUtils.isBlank(chatId) ? messagePath(teamId, channelId, messageId, replyId)
					: chatPath(chatId) + MESSAGES + ConnectorGuards.segment(messageId);
			Map<String, Object> message = readMap(
					HttpHelperUtility.getRequest(messageUrl, headers(accessToken), null, null, null));
			if (message == null) {
				throw new IllegalStateException("Microsoft Graph returned no message for message id = " + messageId);
			}

			Map<String, Object> attachment = findAttachment(message, attachmentId);
			if (attachment != null) {
				if (!MicrosoftTeamsMessageMapper.isFileAttachment(attachment)) {
					throw new IllegalArgumentException("The attachment '" + attachment.get(NAME)
							+ "' is a card rather than a file, so there is nothing to download. Its content is on the message itself.");
				}
				String url = attachment.get(CONTENT_URL).toString();
				String name = attachment.get(NAME) == null ? fileNameOf(url) : attachment.get(NAME).toString();
				// the file lives in a drive, so the drive connector fetches it: the
				// content url is exactly what its sharing link path takes
				Map<String, Object> downloaded = MicrosoftOneDriveHelper.downloadFile(accessToken, null, null, null,
						url, destination, ValueUtils.isBlank(fileName) ? name : fileName);
				Map<String, Object> result = new LinkedHashMap<>(downloaded);
				result.put("attachmentId", attachment.get(ID));
				return result;
			}

			return downloadHostedContent(accessToken, messageUrl, attachmentId, destination, fileName, message);
		} catch (Exception e) {
			classLogger.error("Failed to download attachment '{}' of Microsoft Teams message '{}'.", attachmentId,
					messageId, e);
			throw e;
		}
	}

	/**
	 * Fetches the bytes of something pasted into a message, such as an image.
	 *
	 * @param accessToken Microsoft Graph access token for the user
	 * @param messageUrl  the url of the message that holds it
	 * @param contentId   optional id of the hosted content; the only one is taken
	 *                    when the message has one and this is blank
	 * @param destination local directory the file is written into
	 * @param fileName    optional local file name to write as
	 * @param message     the message, already read; a blank id is only taken to
	 *                    mean its hosted content when it has no attachments
	 * @return what was written
	 * @throws IllegalArgumentException if there is no such hosted content
	 * @throws Exception                if the download or the file write fails
	 */
	private static Map<String, Object> downloadHostedContent(String accessToken, String messageUrl, String contentId,
			String destination, String fileName, Map<String, Object> message) throws Exception {
		String hostedContentId = contentId;
		if (ValueUtils.isBlank(hostedContentId) && mapList(message.get(ATTACHMENTS)).isEmpty()) {
			// Graph leaves hosted content off the message, so it is listed from its own
			// collection
			List<Map<String, Object>> hostedContents = getPagedValues(accessToken, messageUrl + HOSTED_CONTENTS, 0);
			if (hostedContents.size() == 1 && hostedContents.get(0).get(ID) != null) {
				hostedContentId = hostedContents.get(0).get(ID).toString();
			}
		}
		if (ValueUtils.isBlank(hostedContentId)) {
			throw new IllegalArgumentException(
					"The message holds no attachment of that name or id. Read the message to see what it has on it.");
		}

		String url = messageUrl + HOSTED_CONTENTS + "/" + ConnectorGuards.segment(hostedContentId) + "/$value";

		// hosted content is unnamed, so it is written under the name the caller
		// asked for and under the id it has otherwise
		String name = ValueUtils.isBlank(fileName) ? "hostedContent-" + Math.abs(hostedContentId.trim().hashCode())
				: fileName;
		// the bytes come first under a temporary name, because what the file is
		// called, and whether it gets an extension, depends on what they turn out to be
		File wanted = target(destination, name);
		File temp = new File(wanted.getParentFile(), ".hosted-" + UUID.randomUUID());
		File file;
		long size;
		try {
			// Graph lists no size for hosted content, so only the bytes downloaded are
			// checked
			size = MicrosoftOneDriveHelper.download(url, headers(accessToken), temp, name);
			if (size == 0) {
				throw new IllegalStateException("The pasted content is empty, so there is nothing to save.");
			}
			file = placeHostedContent(temp, wanted);
		} catch (HttpStatusException e) {
			throw new HttpStatusException(withoutAddress(e.getMessage(), url, hostedContentId), e.getStatusCode());
		} catch (IllegalArgumentException e) {
			throw new IllegalArgumentException(withoutAddress(e.getMessage(), url, hostedContentId));
		} finally {
			Files.deleteIfExists(temp.toPath());
		}

		Map<String, Object> result = new LinkedHashMap<>();
		result.put("attachmentId", hostedContentId);
		result.put(NAME, file.getName());
		result.put("filePath", Path.of(destination).relativize(file.toPath()).toString());
		result.put("size", (int) size);
		result.put("success", true);
		return result;
	}

	/**
	 * Moves downloaded hosted content to its final name, which never replaces a
	 * file that is already there.
	 *
	 * <p>
	 * A pasted image arrives with no name and so no extension, and a file that has
	 * none is not taken for an image. The extension is therefore added from the
	 * bytes. When the name is taken, {@code name (2)} is tried, then {@code name (3)}.
	 * </p>
	 *
	 * @param temp   the downloaded bytes
	 * @param wanted the name the caller asked for, in the destination
	 * @return the file the bytes now are
	 * @throws IOException if the file cannot be moved
	 */
	private static File placeHostedContent(File temp, File wanted) throws IOException {
		String name = wanted.getName();
		if (!hasImageExtension(name)) {
			String extension = imageExtension(temp);
			if (extension != null) {
				name = name + "." + extension;
			}
		}
		for (int attempt = 1; attempt <= MAX_NAME_ATTEMPTS; attempt++) {
			File candidate = new File(wanted.getParentFile(), attempt == 1 ? name : numbered(name, attempt));
			try {
				// no options: a name that is taken is refused, never replaced
				Files.move(temp.toPath(), candidate.toPath());
				return candidate;
			} catch (FileAlreadyExistsException e) {
				// try the next number
			}
		}
		throw new IllegalStateException("There is no free file name for the pasted content.");
	}

	/**
	 * @param name a file name
	 * @return whether it ends in the extension of an image a browser shows
	 */
	private static boolean hasImageExtension(String name) {
		String lower = name.toLowerCase(Locale.ROOT);
		return lower.endsWith(".png") || lower.endsWith(".jpg") || lower.endsWith(".jpeg") || lower.endsWith(".gif")
				|| lower.endsWith(".webp");
	}

	/**
	 * @param name  a file name
	 * @param count which try this is, 2 or more
	 * @return the name with the number put before its extension, such as
	 *         {@code photo (2).png}
	 */
	private static String numbered(String name, int count) {
		int dot = name.lastIndexOf('.');
		return dot > 0 ? name.substring(0, dot) + " (" + count + ")" + name.substring(dot)
				: name + " (" + count + ")";
	}

	/**
	 * What kind of image some bytes are, from how they start.
	 *
	 * @param file the downloaded bytes
	 * @return {@code png}, {@code jpg}, {@code gif} or {@code webp}; null when it is
	 *         none of them
	 * @throws IOException if the file cannot be read
	 */
	private static String imageExtension(File file) throws IOException {
		byte[] head;
		try (InputStream in = Files.newInputStream(file.toPath())) {
			head = in.readNBytes(12);
		}
		if (head.length >= 8 && (head[0] & 0xff) == 0x89 && head[1] == 'P' && head[2] == 'N' && head[3] == 'G') {
			return "png";
		}
		if (head.length >= 3 && (head[0] & 0xff) == 0xFF && (head[1] & 0xff) == 0xD8 && (head[2] & 0xff) == 0xFF) {
			return "jpg";
		}
		if (head.length >= 4 && head[0] == 'G' && head[1] == 'I' && head[2] == 'F' && head[3] == '8') {
			return "gif";
		}
		if (head.length >= 12 && head[0] == 'R' && head[1] == 'I' && head[2] == 'F' && head[3] == 'F' && head[8] == 'W'
				&& head[9] == 'E' && head[10] == 'B' && head[11] == 'P') {
			return "webp";
		}
		return null;
	}

	/**
	 * A failure's text without the address of the hosted content, which holds its
	 * id, so what a person reads says what went wrong and nothing more. The status
	 * stays in it, which is how a viewer knows what kind of failure it was.
	 *
	 * @param text    the failure's text
	 * @param url     the address that was called
	 * @param content the id of the hosted content
	 * @return the text with the address and the id replaced
	 */
	private static String withoutAddress(String text, String url, String content) {
		String clean = text == null ? "" : text;
		for (String secret : new String[] { url, ConnectorGuards.segment(content), content }) {
			if (!ValueUtils.isBlank(secret)) {
				clean = clean.replace(secret, "the pasted image");
			}
		}
		return clean;
	}

	/**
	 * Finds the attachment a caller asked for, by id, by name, or by it being the
	 * only one there.
	 *
	 * @param message      the message as Graph returned it
	 * @param attachmentId the id or name asked for, or null
	 * @return the attachment, or null when the message has no such thing
	 */
	private static Map<String, Object> findAttachment(Map<String, Object> message, String attachmentId) {
		List<Map<String, Object>> attachments = mapList(message.get(ATTACHMENTS));
		if (attachments.isEmpty()) {
			return null;
		}
		if (ValueUtils.isBlank(attachmentId)) {
			return attachments.size() == 1 ? attachments.get(0) : null;
		}
		String wanted = attachmentId.trim();
		for (Map<String, Object> attachment : attachments) {
			if (wanted.equalsIgnoreCase(String.valueOf(attachment.get(ID)))) {
				return attachment;
			}
		}
		// a name is what somebody reading the message has in front of them, so it is
		// accepted in place of the id it was listed with
		for (Map<String, Object> attachment : attachments) {
			if (wanted.equalsIgnoreCase(String.valueOf(attachment.get(NAME)))) {
				return attachment;
			}
		}
		return null;
	}

	/**
	 * Builds a message in the shape Graph reads.
	 *
	 * <p>
	 * Mentions and attachments are both markup in the body as well as entries
	 * beside it: the {@code at} and {@code attachment} tags are what make them
	 * appear in the conversation, and a body without them posts a message that
	 * notifies nobody and shows no file. So the content becomes html whenever
	 * either is asked for, and plain text passed alongside them is escaped rather
	 * than left to be read as markup.
	 * </p>
	 */
	private static Map<String, Object> buildMessage(String accessToken, String subject, String content, boolean html,
			String[] mentions, String[] attachmentUrls, String[] attachmentNames) throws Exception {
		boolean hasMentions = mentions != null && mentions.length > 0;
		boolean hasAttachments = attachmentUrls != null && attachmentUrls.length > 0;
		if (ValueUtils.isBlank(content) && !hasAttachments) {
			throw new IllegalArgumentException("A message needs something to say or something attached to it.");
		}

		boolean asHtml = html || hasMentions || hasAttachments;
		StringBuilder body = new StringBuilder();
		Map<String, Object> request = new LinkedHashMap<>();

		if (hasMentions) {
			List<Map<String, Object>> mentioned = new ArrayList<>();
			for (int i = 0; i < mentions.length; i++) {
				Map<String, Object> user = resolveUser(accessToken, mentions[i]);
				String name = String.valueOf(user.get(DISPLAY_NAME));
				body.append("<at id=\"").append(i).append("\">").append(escapeHtml(name)).append("</at> ");

				Map<String, Object> identity = new LinkedHashMap<>();
				identity.put(ID, user.get(ID));
				identity.put(DISPLAY_NAME, name);
				identity.put("userIdentityType", "aadUser");
				Map<String, Object> mention = new LinkedHashMap<>();
				mention.put(ID, i);
				mention.put("mentionText", name);
				mention.put("mentioned", Map.of(USER, identity));
				mentioned.add(mention);
			}
			request.put("mentions", mentioned);
		}

		if (content != null) {
			// a text body is shown as written, so only text going into html is escaped
			body.append(html || !asHtml ? content : escapeHtml(content));
		}

		if (hasAttachments) {
			List<Map<String, Object>> attached = new ArrayList<>();
			for (int i = 0; i < attachmentUrls.length; i++) {
				String url = attachmentUrls[i];
				if (ValueUtils.isBlank(url)) {
					continue;
				}
				// Graph ties the entry to the body by this id, and makes up neither
				// side of that pairing itself
				String attachmentId = UUID.randomUUID().toString();
				String name = attachmentNames != null && attachmentNames.length > i
						&& !ValueUtils.isBlank(attachmentNames[i]) ? attachmentNames[i].trim() : fileNameOf(url);

				Map<String, Object> attachment = new LinkedHashMap<>();
				attachment.put(ID, attachmentId);
				attachment.put(CONTENT_TYPE, "reference");
				attachment.put(CONTENT_URL, url.trim());
				attachment.put(NAME, name);
				attached.add(attachment);

				body.append("<attachment id=\"").append(attachmentId).append("\"></attachment>");
			}
			if (!attached.isEmpty()) {
				request.put(ATTACHMENTS, attached);
			}
		}

		if (!ValueUtils.isBlank(subject)) {
			request.put("subject", subject.trim());
		}
		Map<String, Object> messageBody = new LinkedHashMap<>();
		messageBody.put(CONTENT_TYPE, asHtml ? "html" : "text");
		messageBody.put(CONTENT, body.toString());
		request.put(BODY, messageBody);
		return request;
	}

	/**
	 * Posts a message and describes what came back.
	 */
	private static Map<String, Object> postMessage(String accessToken, String url, Map<String, Object> request,
			int maxBodyChars) throws Exception {
		String response = HttpHelperUtility.postRequestStringBody(url, headers(accessToken), GSON.toJson(request),
				ContentType.APPLICATION_JSON, null, null, null);
		Map<String, Object> sent = readMap(response);
		if (sent == null) {
			throw new IllegalStateException("Microsoft Graph returned no message for the send request.");
		}
		return MicrosoftTeamsMessageMapper.toMessage(sent, maxBodyChars, false);
	}

	/**
	 * Reads one message, with the replies underneath it when asked, and describes
	 * it.
	 */
	private static Map<String, Object> readMessage(String accessToken, String messageUrl, int maxBodyChars,
			boolean includeReplies) throws Exception {
		String url = messageUrl + (includeReplies ? "?$expand=replies" : "");
		Map<String, Object> message = readMap(
				HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null));
		if (message == null) {
			throw new IllegalStateException("Microsoft Graph returned no message for url = " + url);
		}
		// Graph leaves pasted images off the message, so the ones its body shows are
		// listed for a download to name
		if (message.get(BODY) instanceof Map<?, ?> body
				&& String.valueOf(body.get(CONTENT)).contains(HOSTED_CONTENTS)) {
			try {
				message.put("hostedContents", getPagedValues(accessToken, messageUrl + HOSTED_CONTENTS, 0));
			} catch (Exception e) {
				// the message still reads, only without the ids its pasted content downloads by
				classLogger.warn("Could not list the pasted content of Microsoft Teams message {}", messageUrl, e);
			}
		}
		return MicrosoftTeamsMessageMapper.toMessage(message, maxBodyChars, includeReplies);
	}

	/**
	 * Describes a collection of messages that carry no replies.
	 */
	private static List<Map<String, Object>> describeAll(List<Map<String, Object>> messages, int maxBodyChars) {
		List<Map<String, Object>> described = new ArrayList<>();
		for (Map<String, Object> message : messages) {
			described.add(MicrosoftTeamsMessageMapper.toMessage(message, maxBodyChars, false));
		}
		return described;
	}

	/**
	 * Finds somebody in the directory by their email address, their user principal
	 * name or their id.
	 *
	 * <p>
	 * Both forms are tried because the address people use is not always the one
	 * they sign in with: a mailbox alias is not a principal name, and Graph
	 * addresses a user by id or principal name only, so an alias has to be looked
	 * up by filter instead.
	 * </p>
	 *
	 * @param accessToken Microsoft Graph access token for the user
	 * @param address     an email address, a user principal name or a user id
	 * @return the user, carrying at least an {@code id} and a {@code displayName}
	 * @throws IllegalArgumentException if nobody matches
	 * @throws Exception                if the lookup fails
	 */
	public static Map<String, Object> resolveUser(String accessToken, String address) throws Exception {
		requireValue(address, "An email address or user id is required to name somebody in Microsoft Teams.");
		final String FIELDS = "$select=id,displayName,mail,userPrincipalName";
		String wanted = address.trim();

		try {
			String url = GRAPH_BASE + "/users/" + encode(wanted) + "?" + FIELDS;
			Map<String, Object> user = readMap(
					HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null));
			if (user != null && user.get(ID) != null) {
				return user;
			}
		} catch (Exception e) {
			classLogger.debug("'{}' is not a user id or principal name, looking it up as a mail address", wanted, e);
		}

		String url = GRAPH_BASE + "/users?$filter=" + encode("mail eq '" + wanted.replace("'", "''") + "'") + "&"
				+ FIELDS + "&$top=1";
		for (Map<String, Object> user : mapList(
				readValue(HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null)))) {
			if (user.get(ID) != null) {
				return user;
			}
		}
		throw new IllegalArgumentException("Nobody in the directory matches: " + address);
	}

	/**
	 * @param accessToken Microsoft Graph access token for the user
	 * @param address     an email address, a user principal name or a user id
	 * @return that person's id
	 * @throws Exception if the lookup fails
	 */
	public static String resolveUserId(String accessToken, String address) throws Exception {
		return String.valueOf(resolveUser(accessToken, address).get(ID));
	}

	/**
	 * @param accessToken Microsoft Graph access token for the user
	 * @return the id of the signed in user, which a handful of Graph urls name
	 *         rather than accepting {@code /me}
	 * @throws Exception if the read fails
	 */
	public static String signedInUserId(String accessToken) throws Exception {
		Map<String, Object> me = readMap(
				HttpHelperUtility.getRequest(GRAPH_BASE + "/me?$select=id", headers(accessToken), null, null, null));
		if (me == null || me.get(ID) == null) {
			throw new IllegalStateException("Microsoft Graph returned no id for the signed in user.");
		}
		return me.get(ID).toString();
	}

	/**
	 * One member of a chat being created, in the shape Graph reads.
	 */
	private static Map<String, Object> conversationMember(String userId) {
		Map<String, Object> member = new LinkedHashMap<>();
		member.put("@odata.type", "#microsoft.graph.aadUserConversationMember");
		member.put("roles", List.of("owner"));
		// Graph binds the member to a directory user by url rather than by a plain id
		member.put("user@odata.bind", GRAPH_BASE + "/users('" + userId + "')");
		return member;
	}

	/**
	 * The file a download is written to in a directory.
	 */
	private static File target(String destination, String fileName) {
		// only the base name is honored, so a name carrying separators cannot leave the destination
		File file = new File(Paths.get(destination, MicrosoftOneDriveHelper.baseName(fileName)).toString());
		File parent = file.getParentFile();
		if (parent != null && !parent.exists() && !parent.mkdirs()) {
			throw new IllegalStateException("Unable to create destination directory at: " + parent.getAbsolutePath());
		}
		return file;
	}

	/**
	 * The part of a Graph url that says which chat this is.
	 */
	private static String chatPath(String chatId) {
		return GRAPH_BASE + CHATS + ConnectorGuards.segment(chatId);
	}

	/**
	 * The part of a Graph url that says which channel this is.
	 */
	private static String channelPath(String teamId, String channelId) {
		return GRAPH_BASE + "/teams/" + ConnectorGuards.segment(teamId) + "/channels/" + ConnectorGuards.segment(channelId);
	}

	/**
	 * The url of one channel message, or of one reply to it.
	 */
	private static String messagePath(String teamId, String channelId, String messageId, String replyId) {
		requireValue(teamId, "Team ID is required to address a Microsoft Teams channel message.");
		requireValue(channelId, "Channel ID is required to address a Microsoft Teams channel message.");
		String message = channelPath(teamId, channelId) + MESSAGES + ConnectorGuards.segment(messageId);
		return ValueUtils.isBlank(replyId) ? message : message + REPLIES + ConnectorGuards.segment(replyId);
	}

	/**
	 * Builds the headers a Teams messaging call carries.
	 */
	private static Map<String, String> headers(String accessToken) {
		return MicrosoftLoginUtils.getBearerHeader(accessToken);
	}

	/**
	 * Runs a Graph collection request, following {@code @odata.nextLink} until the
	 * limit is met or the collection runs out.
	 */
	static List<Map<String, Object>> getPagedValues(String accessToken, String url, int limit) throws Exception {
		return getPagedValues(accessToken, url, limit, null);
	}

	/** As above, giving each request up after {@code timeout}; null waits for as long as Graph takes. */
	private static List<Map<String, Object>> getPagedValues(String accessToken, String url, int limit,
			Timeout timeout) throws Exception {
		List<Map<String, Object>> collected = new ArrayList<>();
		String nextUrl = url;
		while (nextUrl != null) {
			// a nextLink comes back in the response, and the request carries the token
			String guarded = ConnectorGuards.requireUnder(nextUrl, MicrosoftTokenFiller.MS_GRAPH_BASE_API);
			Map<String, Object> json = readMap(timeout == null
					? HttpHelperUtility.getRequest(guarded, headers(accessToken), null, null, null)
					: HttpHelperUtility.getRequest(guarded, headers(accessToken), null, null, null, timeout));
			if (json == null) {
				break;
			}
			for (Map<String, Object> item : mapList(json.get(VALUE))) {
				collected.add(item);
				if (limit > 0 && collected.size() >= limit) {
					return collected;
				}
			}
			Object next = json.get(NEXT_LINK);
			nextUrl = next == null ? null : next.toString();
		}
		return collected;
	}

	/**
	 * How large a page to ask Graph for, which is the limit itself when the caller
	 * wants fewer messages than a page holds.
	 */
	private static int pageSize(int limit) {
		return limit > 0 && limit < PAGE_SIZE ? limit : PAGE_SIZE;
	}

	/**
	 * The name a url ends in, which is what an attached file is called when nothing
	 * else says.
	 */
	private static String fileNameOf(String url) {
		String path = url.trim();
		int query = path.indexOf('?');
		if (query >= 0) {
			path = path.substring(0, query);
		}
		int lastSlash = path.lastIndexOf('/');
		if (lastSlash >= 0) {
			path = path.substring(lastSlash + 1);
		}
		String name = URLDecoder.decode(path, StandardCharsets.UTF_8).trim();
		return name.isEmpty() ? "attachment" : name;
	}

	/**
	 * Escapes text that is going into an html body, so something somebody typed
	 * cannot be read as markup.
	 */
	private static String escapeHtml(String text) {
		return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
	}

	/**
	 * Reads the {@code value} collection out of a Graph response.
	 */
	private static Object readValue(String response) {
		Map<String, Object> json = readMap(response);
		return json == null ? null : json.get(VALUE);
	}

	/**
	 * Reads a json array of objects, skipping anything in it that is not one.
	 */
	@SuppressWarnings("unchecked")
	private static List<Map<String, Object>> mapList(Object value) {
		List<Map<String, Object>> maps = new ArrayList<>();
		if (!(value instanceof List)) {
			return maps;
		}
		for (Object entry : (List<?>) value) {
			if (entry instanceof Map) {
				maps.add((Map<String, Object>) entry);
			}
		}
		return maps;
	}

	/**
	 * @param response the response body
	 * @return the response as a map, or null when there is nothing to read
	 */
	private static Map<String, Object> readMap(String response) {
		if (ValueUtils.isBlank(response)) {
			return null;
		}
		return GSON.fromJson(response, new TypeToken<Map<String, Object>>() {
		}.getType());
	}

	/**
	 * Validates a value against a fixed set of words, matched however the caller
	 * happened to capitalize it.
	 */
	private static String oneOf(String value, List<String> accepted, String what) {
		for (String candidate : accepted) {
			if (candidate.equalsIgnoreCase(value.trim())) {
				return candidate;
			}
		}
		throw new IllegalArgumentException(what + " must be one of " + accepted + " but received: " + value);
	}

	/**
	 * URL encodes a value going into the path or the query.
	 */
	private static String encode(String value) {
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}

	/**
	 * Guards against missing required string inputs.
	 */
	private static void requireValue(String value, String message) {
		if (ValueUtils.isBlank(value)) {
			throw new IllegalArgumentException(message);
		}
	}

}
