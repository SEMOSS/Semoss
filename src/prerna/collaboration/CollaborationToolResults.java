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
package prerna.collaboration;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import prerna.auth.User;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.om.Insight;

// What a collaboration tool's result keeps for the model: the shared Microsoft reactors return
// everything Graph gives (links, member ids, every timestamp), which the chat's context pays for
// on every later round. Only the tools named here are trimmed; anything else passes unchanged.
final class CollaborationToolResults {

	private static final Logger classLogger = LogManager.getLogger(CollaborationToolResults.class);

	// enough of a last message to tell what the chat is about
	private static final int LAST_MESSAGE_CHARS = 300;

	// tools whose results carry UI-only copies, links and defaults the model never
	// uses
	private static final Set<String> CLEANED = Set.of("ReadThread", "ListChatMessages", "SearchTeamsMessages",
			"ListEvents", "ListM365Mail", "SearchFiles");
	// formatted originals and links: the model reads text and acts by id
	private static final Set<String> DROPPED_KEYS = Set.of("displayBody", "webLink", "webUrl", "lastModifiedDateTime",
			"hostedContents", "bodyTruncated", "uniqueBodyTruncated");
	// a value that is just the default says nothing
	private static final Map<String, Object> DEFAULTS = Map.of("importance", "normal", "messageType", "message",
			"showAs", "busy", "fromType", "user");
	// an invite body is mostly join details
	private static final int EVENT_BODY_CHARS = 1000;
	private static final int EVENT_ATTENDEES = 10;
	// a listing names this many attendees an event, the owner's own people first; GetEvent has them all
	private static final int LISTED_ATTENDEES = 8;
	// a page of mail shares one body budget, so a call for 50 or 100 full mails
	// cannot fill the context
	static final int MAIL_PAGE_BODY_CHARS = 30_000;
	// a mass mailing can list thousands of addresses; a mail keeps this many per list, with the full count
	private static final int MAIL_RECIPIENTS = 10;
	// the mail a run has already been given, by message id, and how many body characters it saw; a repeat of a
	// message it has seen whole comes back as a stub, so overlapping list calls do not pay for it twice
	private static final Cache<String, Map<String, Integer>> SEEN_MAIL = Caffeine.newBuilder()
			.expireAfterAccess(Duration.ofHours(2)).maximumSize(500).build();
	private static final Set<String> STUB_KEYS = Set.of("id", "conversationId", "subject", "from", "fromName",
			"receivedDate", "unread");

	private CollaborationToolResults() {

	}

	/** The mail this insight's run has been given so far. */
	static Map<String, Integer> seenMail(Insight insight) {
		return insight == null ? null : SEEN_MAIL.get(insight.getInsightId(), id -> new ConcurrentHashMap<>());
	}

	static String forModel(String toolName, String output, User user) {
		return forModel(toolName, output, user, null);
	}

	static String forModel(String toolName, String output, User user, Map<String, Integer> seenMail) {
		if (output == null || output.isBlank()) {
			return output;
		}
		try {
			if ("ListChats".equals(toolName)) {
				return listChats(output, user);
			}
			if (CLEANED.contains(toolName)) {
				Object parsed = CollaborationDbUtils.parseMap(output);
				if (parsed == null) {
					return output;
				}
				if ("ListEvents".equals(toolName)) {
					shapeAttendees(parsed, user);
				}
				Object cleaned = clean(toolName, null, parsed);
				if ("ListM365Mail".equals(toolName)) {
					stubSeenMail(cleaned, seenMail);
					shareMailBodies(cleaned);
					recordSeenMail(cleaned, seenMail);
					capRecipients(cleaned, ownEmail(user));
				}
				return CollaborationDbUtils.toJson(cleaned);
			}
		} catch (RuntimeException e) {
			// a result we cannot read is passed as it came
			classLogger.warn("Could not trim the {} result", toolName, e);
		}
		return output;
	}

	// id (the chatId other tools take), kind, name, last activity and unread, the
	// last message's
	// sender, time and start, and for a 1:1 the other person; no links, member ids
	// or roles
	@SuppressWarnings("unchecked")
	private static String listChats(String output, User user) {
		Map<String, Object> result = CollaborationDbUtils.parseMap(output);
		if (result == null || !(result.get("chats") instanceof List<?> chats)) {
			return output;
		}
		String me = ownEmail(user);
		List<Map<String, Object>> slim = new ArrayList<>();
		for (Object item : chats) {
			if (!(item instanceof Map<?, ?> map)) {
				continue;
			}
			Map<String, Object> chat = (Map<String, Object>) map;
			Map<String, Object> out = new LinkedHashMap<>();
			put(out, "id", chat.get("id"));
			put(out, "chatType", chat.get("chatType"));
			put(out, "name", chat.get("displayName") != null ? chat.get("displayName") : chat.get("topic"));
			put(out, "hasUnread", chat.get("hasUnread"));
			// lastAt is when the last message came; Graph's lastUpdatedDateTime tracks chat
			// edits, not messages
			if (chat.get("lastMessage") instanceof Map<?, ?> last) {
				put(out, "lastAt", last.get("createdDateTime"));
				Map<String, Object> message = new LinkedHashMap<>();
				put(message, "from", last.get("fromName"));
				if (last.get("body") instanceof String body && !body.isBlank()) {
					message.put("text",
							body.length() > LAST_MESSAGE_CHARS ? body.substring(0, LAST_MESSAGE_CHARS) + "..." : body);
				}
				if (!message.isEmpty()) {
					out.put("lastMessage", message);
				}
			}
			if ("oneOnOne".equals(chat.get("chatType")) && chat.get("members") instanceof List<?> members) {
				for (Object m : members) {
					if (m instanceof Map<?, ?> member
							&& !(member.get("email") instanceof String email
									&& email.toLowerCase(Locale.ROOT).equals(me))
							&& (member.get("name") != null || member.get("email") != null)) {
						Map<String, Object> with = new LinkedHashMap<>();
						put(with, "name", member.get("name"));
						put(with, "email", member.get("email"));
						out.put("with", with);
						break;
					}
				}
			}
			slim.add(out);
		}
		Map<String, Object> trimmed = new LinkedHashMap<>(result);
		trimmed.put("chats", slim);
		return CollaborationDbUtils.toJson(trimmed);
	}

	// cuts every body on the page to an equal share of MAIL_PAGE_BODY_CHARS, and
	// says so
	@SuppressWarnings("unchecked")
	private static void shareMailBodies(Object result) {
		if (!(result instanceof Map<?, ?> page) || !(page.get("messages") instanceof List<?> messages)
				|| messages.isEmpty()) {
			return;
		}
		long withBody = messages.stream().filter(m -> m instanceof Map<?, ?> x && x.get("body") instanceof String).count();
		if (withBody == 0) {
			return;
		}
		int share = (int) (MAIL_PAGE_BODY_CHARS / withBody);
		boolean cut = false;
		for (Object item : messages) {
			if (item instanceof Map<?, ?> message && message.get("body") instanceof String body
					&& body.length() > share) {
				((Map<String, Object>) message).put("body", body.substring(0, share) + "...");
				cut = true;
			}
		}
		if (cut) {
			((Map<String, Object>) page).put("note", "Bodies are cut to " + share + " characters each so the page "
					+ "fits. For more of one message, list fewer messages or read its thread with conversationId.");
		}
	}

	// a message this run has already seen whole, with no more of its body in this copy, keeps only what names it
	@SuppressWarnings("unchecked")
	private static void stubSeenMail(Object result, Map<String, Integer> seen) {
		// A thread read explicitly asks to see the messages again, including their bodies and recipients.
		if (seen == null || !(result instanceof Map<?, ?> page) || page.containsKey("conversationId")
				|| !(page.get("messages") instanceof List<?> messages)) {
			return;
		}
		for (Object item : messages) {
			if (item instanceof Map<?, ?> raw && raw.get("id") instanceof String id && seen.containsKey(id)) {
				Map<String, Object> message = (Map<String, Object>) raw;
				int length = message.get("body") instanceof String body ? body.length() : 0;
				if (length <= seen.get(id)) {
					message.keySet().retainAll(STUB_KEYS);
					message.put("seenBefore", "Returned earlier in this run; read its thread with conversationId to see it again.");
				}
			}
		}
	}

	// notes how much of each fresh message's body went out, after the page's share cut
	private static void recordSeenMail(Object result, Map<String, Integer> seen) {
		if (seen == null || !(result instanceof Map<?, ?> page) || !(page.get("messages") instanceof List<?> messages)) {
			return;
		}
		for (Object item : messages) {
			if (item instanceof Map<?, ?> message && message.get("id") instanceof String id
					&& !message.containsKey("seenBefore")) {
				seen.merge(id, message.get("body") instanceof String body ? body.length() : 0, Math::max);
			}
		}
	}

	// cuts a long to or cc list to a few addresses and adds toCount or ccCount; the owner's own address is
	// always kept, since being on To rather than Cc says whether a reply is owed
	@SuppressWarnings("unchecked")
	private static void capRecipients(Object result, String owner) {
		if (!(result instanceof Map<?, ?> page) || !(page.get("messages") instanceof List<?> messages)) {
			return;
		}
		for (Object item : messages) {
			if (!(item instanceof Map<?, ?> raw)) {
				continue;
			}
			Map<String, Object> message = (Map<String, Object>) raw;
			for (String key : List.of("to", "cc")) {
				if (message.get(key) instanceof List<?> list && list.size() > MAIL_RECIPIENTS) {
					List<Object> kept = new ArrayList<>();
					for (Object address : list) {
						if (address instanceof String text && !owner.isEmpty() && text.equalsIgnoreCase(owner)) {
							kept.add(address);
						}
					}
					for (Object address : list) {
						if (kept.size() < MAIL_RECIPIENTS && !kept.contains(address)) {
							kept.add(address);
						}
					}
					message.put(key, kept);
					message.put(key + "Count", list.size());
				}
			}
		}
	}

	// drops UI copies, links, defaults and empty values everywhere in the result
	@SuppressWarnings("unchecked")
	private static Object clean(String toolName, String key, Object value) {
		if (value instanceof Map<?, ?> map) {
			Map<String, Object> in = (Map<String, Object>) map;
			// a mail's uniqueBody is its new text, body repeats the quoted history
			boolean unique = in.get("uniqueBody") instanceof String u && !u.isBlank();
			Map<String, Object> out = new LinkedHashMap<>();
			for (Map.Entry<String, Object> e : in.entrySet()) {
				String k = e.getKey();
				Object v = e.getValue();
				// no mail tool takes the Message-ID header; id and conversationId are what the model passes on
				if (DROPPED_KEYS.contains(k) || k.startsWith("@odata") || (unique && "body".equals(k))
						|| ("ListM365Mail".equals(toolName) && "internetMessageId".equals(k))
						|| (v != null && v.equals(DEFAULTS.get(k)))
						|| (Boolean.FALSE.equals(v) && k.startsWith("is"))) {
					continue;
				}
				if ("uniqueBody".equals(k)) {
					k = "body";
				}
				// a list of maps is the raw form; shapeAttendees has already reduced the others to text
				if ("ListEvents".equals(toolName) && "attendees".equals(k) && v instanceof List<?> list
						&& (list.isEmpty() || list.get(0) instanceof Map)) {
					putAttendees(out, list);
					continue;
				}
				if ("ListEvents".equals(toolName) && "body".equals(k) && v instanceof String text
						&& text.length() > EVENT_BODY_CHARS) {
					v = text.substring(0, EVENT_BODY_CHARS) + "...";
				}
				Object c = clean(toolName, k, v);
				if (c != null && !(c instanceof String t && t.isBlank()) && !(c instanceof List<?> l && l.isEmpty())
						&& !(c instanceof Map<?, ?> m && m.isEmpty())) {
					out.put(k, c);
				}
			}
			return out;
		}
		if (value instanceof List<?> list) {
			List<Object> out = new ArrayList<>();
			for (Object item : list) {
				Object c = clean(toolName, key, item);
				if (c != null) {
					out.add(c);
				}
			}
			return out;
		}
		return value;
	}

	// what a listing shows of an event's attendees: the owner's own people first (the organizer, VIPs, people
	// they follow, people in a topic, other contacts), by name, up to LISTED_ATTENDEES, with the full count and
	// whether anyone is outside the owner's domain; includeAllAttendees keeps everyone, with addresses
	@SuppressWarnings("unchecked")
	private static void shapeAttendees(Object result, User user) {
		if (!(result instanceof Map<?, ?> top) || !(top.get("events") instanceof List<?> events)) {
			return;
		}
		boolean all = Boolean.TRUE.equals(top.get("allAttendees"));
		String own = ownEmail(user);
		String ownDomain = own.contains("@") ? own.substring(own.indexOf('@') + 1) : "";
		Map<String, int[]> known = all ? Map.of() : knownPeople(events, user);
		for (Object item : events) {
			if (!(item instanceof Map<?, ?> raw) || !(((Map<String, Object>) raw).get("attendees") instanceof List<?> list)
					|| list.isEmpty() || !(list.get(0) instanceof Map)) {
				continue;
			}
			Map<String, Object> event = (Map<String, Object>) raw;
			String organizer = String.valueOf(event.getOrDefault("organizer", "")).toLowerCase(Locale.ROOT);
			int total = event.get("attendeeCount") instanceof Number n ? n.intValue() : list.size();
			boolean external = false;
			List<Object[]> people = new ArrayList<>();
			for (int i = 0; i < list.size(); i++) {
				Map<String, Object> a = (Map<String, Object>) list.get(i);
				String address = String.valueOf(a.getOrDefault("address", "")).toLowerCase(Locale.ROOT);
				String name = a.get("name") instanceof String s && !s.isBlank() ? s : address;
				if (!ownDomain.isEmpty() && address.contains("@") && !address.endsWith("@" + ownDomain)) {
					external = true;
				}
				int[] who = known.get(address);
				int rank = address.equals(organizer) ? 0
						: who == null ? 5 : who[0] == 1 ? 1 : who[1] == 1 ? 2 : who[2] == 1 ? 3 : 4;
				String response = a.get("response") instanceof String r && !"none".equals(r) ? r : null;
				people.add(new Object[] { rank, who == null ? 0 : who[3], i, name, address, response });
			}
			List<Object> shown = new ArrayList<>();
			if (all) {
				for (Object[] p : people) {
					shown.add(p[3] + (((String) p[4]).isEmpty() ? "" : " <" + p[4] + ">")
							+ (p[5] == null ? "" : " (" + p[5] + ")"));
				}
			} else {
				people.removeIf(p -> !own.isEmpty() && own.equals(p[4]));
				people.sort(Comparator.<Object[], Integer>comparing(p -> (Integer) p[0])
						.thenComparing(p -> -(Integer) p[1]).thenComparing(p -> (Integer) p[2]));
				for (Object[] p : people.subList(0, Math.min(LISTED_ATTENDEES, people.size()))) {
					shown.add(p[3]);
				}
			}
			event.put("attendees", shown);
			event.put("attendeeCount", total);
			// the reactor's flag is about its own 15, which would now mislead
			event.remove("attendeesTruncated");
			if (external) {
				event.put("external", true);
			}
		}
	}

	// who the owner knows among the attendees of a page of events, by lower case address: vip, following,
	// in a topic (all 0 or 1) and the relationship strength. A failed lookup only costs the ordering.
	@SuppressWarnings("unchecked")
	private static Map<String, int[]> knownPeople(List<?> events, User user) {
		try {
			Set<String> addresses = new HashSet<>();
			for (Object item : events) {
				if (item instanceof Map<?, ?> event && event.get("attendees") instanceof List<?> list) {
					for (Object a : list) {
						if (a instanceof Map<?, ?> attendee && attendee.get("address") instanceof String s
								&& !s.isBlank()) {
							addresses.add(s.toLowerCase(Locale.ROOT));
						}
					}
				}
			}
			if (addresses.isEmpty()) {
				return Map.of();
			}
			var owner = CollaborationDbUtils.ownerOf(user);
			List<Object> params = new ArrayList<>(List.of(owner.getValue0(), owner.getValue1()));
			params.addAll(addresses);
			Map<String, int[]> known = new HashMap<>();
			CollaborationDbUtils.query(
					"SELECT p.EMAIL_NORM, p.IS_VIP, p.FOLLOW_STATE, p.STRENGTH, EXISTS (SELECT 1 FROM BRAIN_TOPIC_PERSON tp "
							+ "WHERE tp.OWNER_ID = p.OWNER_ID AND tp.OWNER_TYPE = p.OWNER_TYPE AND tp.PERSON_ID = p.PERSON_ID "
							+ "AND tp.STATE IN ('member', 'suggested')) AS IN_TOPIC FROM BRAIN_PERSON p "
							+ "WHERE p.OWNER_ID = ? AND p.OWNER_TYPE = ? AND p.EMAIL_NORM IN ("
							+ String.join(",", Collections.nCopies(addresses.size(), "?")) + ")",
					rs -> {
						known.put(rs.getString("EMAIL_NORM"),
								new int[] { Boolean.TRUE.equals(CollaborationDbUtils.getBoolean(rs, "IS_VIP")) ? 1 : 0,
										"following".equals(rs.getString("FOLLOW_STATE")) ? 1 : 0,
										Boolean.TRUE.equals(CollaborationDbUtils.getBoolean(rs, "IN_TOPIC")) ? 1 : 0,
										rs.getInt("STRENGTH") });
						return null;
					}, params.toArray());
			return known;
		} catch (RuntimeException e) {
			classLogger.warn("Could not look up the attendees' relationship to the owner", e);
			return Map.of();
		}
	}

	// the first attendees by name and address, the response only when given, and
	// the full count
	private static void putAttendees(Map<String, Object> out, List<?> attendees) {
		List<Map<String, Object>> kept = new ArrayList<>();
		for (Object a : attendees) {
			if (kept.size() >= EVENT_ATTENDEES) {
				break;
			}
			if (a instanceof Map<?, ?> attendee) {
				Map<String, Object> one = new LinkedHashMap<>();
				put(one, "name", attendee.get("name"));
				put(one, "address", attendee.get("address"));
				if ("optional".equals(attendee.get("type"))) {
					one.put("optional", true);
				}
				if (attendee.get("response") instanceof String r && !"none".equals(r)) {
					one.put("response", r);
				}
				kept.add(one);
			}
		}
		if (!kept.isEmpty()) {
			out.put("attendees", kept);
		}
		if (attendees.size() > kept.size()) {
			out.put("attendeeCount", attendees.size());
		}
	}

	private static String ownEmail(User user) {
		try {
			String email = user == null ? null : MicrosoftLoginUtils.getMicrosoftEmail(user);
			return email == null ? "" : email.toLowerCase(Locale.ROOT);
		} catch (RuntimeException e) {
			return "";
		}
	}

	private static void put(Map<String, Object> out, String key, Object value) {
		if (value != null && !(value instanceof String text && text.isBlank())) {
			out.put(key, value);
		}
	}
}
