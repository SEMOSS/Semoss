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

import java.net.SocketTimeoutException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hc.core5.util.Timeout;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.io.connector.ConnectorGuards;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.io.connector.ms.MicrosoftTokenFiller;
import prerna.io.connector.ms.outlook.MicrosoftOutlookMailHelper;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.HttpHelperUtility;
import prerna.security.HttpStatusException;

/**
 * Live Microsoft Graph mail search and filtered listing used when COLLAB_BRAIN=false.
 * Executes bounded Graph $search (text/entity/person queries) or $filter (date, unread,
 * focused, folder) queries, applies LiveMailGate statelessly, and groups matching messages
 * by conversationId.
 */
public final class LiveMailService {

	private static final Logger classLogger = LogManager.getLogger(LiveMailService.class);

	private static final String BASE = MicrosoftTokenFiller.MS_GRAPH_BASE_API + "/v1.0";
	private static final int DEFAULT_LIMIT = 10;
	private static final int MAX_LIMIT = 25;
	private static final int PAGE_SIZE = 50;
	private static final int MAX_PAGES = 2;
	private static final int MAX_SEARCH_TERMS = 6;
	private static final int MAX_PARTICIPANTS = 8;
	private static final int MAX_PREVIEW_CHARS = 240;
	private static final Timeout PAGE_TIMEOUT = Timeout.ofSeconds(8);
	private static final long DEADLINE_MS = 12_000L;

	private static final String SELECT = "id,internetMessageId,conversationId,subject,from,toRecipients,"
			+ "ccRecipients,receivedDateTime,parentFolderId,isDraft,bodyPreview,hasAttachments,isRead,"
			+ "inferenceClassification,webLink";

	private static final Set<String> EXTRA_FILLER = Set.of("latest", "recent", "regarding", "concerning",
			"anything", "everything", "something", "someone", "anyone");
	private static final Pattern QUOTED = Pattern.compile("\"([^\"]{2,})\"");
	private static final Pattern DOTTED_OR_EMAIL = Pattern.compile(
			"@?[\\p{L}\\p{N}_+-]+(?:\\.[\\p{L}\\p{N}_+-]+)*@[\\p{L}\\p{N}-]+(?:\\.[\\p{L}\\p{N}-]+)+"
					+ "|@?[\\p{L}\\p{N}-]+(?:\\.[\\p{L}\\p{N}-]+)+");

	private LiveMailService() {
	}

	public static Map<String, Object> search(User user, String query, String person, String from, String to,
			Integer limit) {
		return search(user, query, person, from, to, null, null, null, limit);
	}

	public static Map<String, Object> search(User user, String query, String person, String from, String to,
			String folder, Boolean unreadOnly, Boolean focusedOnly, Integer limit) {
		return search(user, query, person, null, from, to, folder, unreadOnly, focusedOnly, limit);
	}

	// sender limits the result to messages whose "from" matches; person matches the sender or any recipient
	public static Map<String, Object> search(User user, String query, String person, String sender, String from,
			String to, String folder, Boolean unreadOnly, Boolean focusedOnly, Integer limit) {
		int max = limit == null ? DEFAULT_LIMIT : Math.max(1, Math.min(MAX_LIMIT, limit));
		Timestamp after = CollaborationDbUtils.toTimestamp(from, "from");
		Timestamp before = CollaborationDbUtils.toTimestamp(to, "to");
		if (before != null && to.trim().length() == 10) {
			before = Timestamp.valueOf(before.toLocalDateTime().plusDays(1));
		}
		Instant afterInstant = after == null ? null : after.toLocalDateTime().toInstant(ZoneOffset.UTC);
		Instant beforeInstant = before == null ? null : before.toLocalDateTime().toInstant(ZoneOffset.UTC);

		List<String> phrases = extractExplicitPhrases(query);
		List<String> tokens = extractTokens(query);
		List<String> personWords = splitPersonWords(person);
		List<String> senderWords = splitPersonWords(sender);
		boolean searching = !phrases.isEmpty() || !tokens.isEmpty() || !personWords.isEmpty()
				|| !senderWords.isEmpty();

		LiveMailGate gate = LiveMailGate.forUser(user);
		List<Map<String, Object>> rawMessages;
		boolean truncated = false;
		String resolvedFolder = null;

		if (BrainMessageSource.fixturePath() != null) {
			rawMessages = searchFixture(user, phrases, tokens, personWords, senderWords, afterInstant,
					beforeInstant);
		} else {
			String token;
			try {
				token = MicrosoftLoginUtils.getValidAccessToken(user);
			} catch (SemossPixelException e) {
				throw e;
			} catch (Exception e) {
				throw new IllegalStateException("Could not sign in to Microsoft: " + e.getMessage(), e);
			}
			resolvedFolder = resolveFolder(token, folder, searching);
			FetchResult fetched = searching
					? searchGraph(user, token, resolvedFolder, phrases, tokens, person, personWords, sender,
							senderWords, afterInstant, beforeInstant)
					: filterGraph(user, token, resolvedFolder, afterInstant, beforeInstant);
			rawMessages = fetched.messages();
			truncated = fetched.truncated();
		}

		Map<String, ConversationGroup> groups = new LinkedHashMap<>();
		for (Map<String, Object> message : rawMessages) {
			if (!gate.allowsEmail(message)) {
				continue;
			}
			if (!matchesFlagsAndDates(message, afterInstant, beforeInstant, Boolean.TRUE.equals(unreadOnly),
					Boolean.TRUE.equals(focusedOnly))) {
				continue;
			}
			if (!personWords.isEmpty() && !matchesPerson(message, personWords)) {
				continue;
			}
			if (!senderWords.isEmpty() && !matchesEmailObj(message.get("from"), senderWords)) {
				continue;
			}
			String conversationId = CollaborationDbUtils.asString(message.get("conversationId"));
			String key = conversationId != null && !conversationId.isBlank() ? conversationId
					: CollaborationDbUtils.asString(message.get("id"));
			if (key == null || key.isBlank()) {
				continue;
			}
			ConversationGroup group = groups.get(key);
			if (group == null) {
				group = new ConversationGroup(key, message);
				groups.put(key, group);
			} else {
				group.add(message);
			}
		}

		List<Map<String, Object>> items = new ArrayList<>();
		for (ConversationGroup group : groups.values()) {
			items.add(group.toMap());
			if (items.size() >= max) {
				break;
			}
		}

		String coverage = "searched newest " + rawMessages.size() + " messages";
		if (truncated) {
			coverage += " (bounded to " + MAX_PAGES + " pages; narrow query, person, or dates for older mail)";
		}
		if (searching && resolvedFolder == null) {
			coverage += " across primary mailbox";
		} else if (resolvedFolder != null) {
			coverage += " in " + resolvedFolder;
		}

		Map<String, Object> out = new LinkedHashMap<>();
		out.put("total", groups.size());
		out.put("items", items);
		out.put("searchedOn", searching ? List.of("subject", "body", "people", "dates")
				: List.of("folder", "dates", "flags"));
		out.put("coverage", coverage);
		out.put("scope", "live Microsoft 365 mailbox");
		out.put("note", "Read a conversation with ReadThread using conversationId (or threadId). "
				+ "Shared or delegated mailboxes are not included unless queried directly.");
		return out;
	}

	// ---- Graph queries ----

	private record FetchResult(List<Map<String, Object>> messages, boolean truncated) {
	}

	private static String resolveFolder(String token, String folder, boolean searching) {
		if (folder == null || folder.isBlank()) {
			return searching ? null : "inbox";
		}
		String trimmed = folder.trim();
		if ("all".equalsIgnoreCase(trimmed)) {
			return null;
		}
		return new MicrosoftOutlookMailHelper().resolveDestination(token, null, trimmed);
	}

	private static FetchResult searchGraph(User user, String token, String folder, List<String> phrases,
			List<String> tokens, String person, List<String> personWords, String sender, List<String> senderWords,
			Instant after, Instant before) {
		List<String> queryClauses = buildSearchClauses(phrases, tokens);
		List<String> senderClauses = buildSenderClauses(sender, senderWords);
		List<String> personClauses = buildPersonClauses(person, personWords);
		List<String> peopleClauses = new ArrayList<>(senderClauses);
		peopleClauses.addAll(personClauses);
		// the sender comes first so the term cap never drops it
		List<String> combined = new ArrayList<>(senderClauses);
		for (String q : queryClauses) {
			if (combined.size() < MAX_SEARCH_TERMS && !combined.contains(q)) {
				combined.add(q);
			}
		}
		for (String p : personClauses) {
			if (combined.size() < MAX_SEARCH_TERMS && !combined.contains(p)) {
				combined.add(p);
			}
		}
		if (combined.isEmpty() && !(personWords.isEmpty() && senderWords.isEmpty())) {
			// only initials were given, so list the mail and let the in-memory name match decide
			return filterGraph(user, token, folder, after, before);
		}
		String primaryKql = String.join(" AND ", combined);
		FetchResult res = runSearchPages(user, token, folder, primaryKql, after, before);
		if (res.messages().isEmpty() && !queryClauses.isEmpty() && !peopleClauses.isEmpty()) {
			// Fallback: person display name in mailbox may differ from query words; filter in memory
			res = runSearchPages(user, token, folder, String.join(" AND ", queryClauses), after, before);
		}
		if (res.messages().isEmpty() && !phrases.isEmpty()) {
			List<String> splitClauses = buildSearchClauses(List.of(), splitPhraseAndTokens(phrases, tokens));
			for (String p : peopleClauses) {
				if (splitClauses.size() < MAX_SEARCH_TERMS && !splitClauses.contains(p)) {
					splitClauses.add(p);
				}
			}
			if (!splitClauses.isEmpty()) {
				res = runSearchPages(user, token, folder, String.join(" AND ", splitClauses), after, before);
				if (res.messages().isEmpty() && splitClauses.size() > 1) {
					res = runSearchPages(user, token, folder, String.join(" OR ", splitClauses), after, before);
				}
			}
		} else if (res.messages().isEmpty() && combined.size() > 1) {
			res = runSearchPages(user, token, folder, String.join(" OR ", combined), after, before);
		}
		if (!res.messages().isEmpty()) {
			List<Map<String, Object>> sorted = new ArrayList<>(res.messages());
			sorted.sort(Comparator
					.comparing((Map<String, Object> m) -> String.valueOf(m.getOrDefault("receivedDateTime", "")))
					.reversed());
			return new FetchResult(sorted, res.truncated());
		}
		return res;
	}

	@SuppressWarnings("unchecked")
	private static FetchResult runSearchPages(User user, String token, String folder, String kql, Instant after,
			Instant before) {
		if (kql == null || kql.isBlank()) {
			return new FetchResult(new ArrayList<>(), false);
		}
		String range = "";
		if (after != null && before != null) {
			range = " AND received:" + after.toString().substring(0, 10) + ".." + before.toString().substring(0, 10);
		} else if (after != null) {
			range = " AND received>=" + after.toString().substring(0, 10);
		} else if (before != null) {
			range = " AND received<=" + before.toString().substring(0, 10);
		}
		List<String> candidates = range.isEmpty() ? List.of(kql) : List.of("(" + kql + ")" + range, kql);
		String prefix = BASE + (folder != null ? "/me/mailFolders/" + encode(folder) : "/me") + "/messages";

		for (String attempt : candidates) {
			String url = prefix + "?$search=" + encode("\"" + attempt + "\"") + "&$top=" + PAGE_SIZE + "&$select="
					+ SELECT;
			try {
				return BrainGraphMessageSource.inTurn(user, () -> fetchPages(token, url));
			} catch (SemossPixelException e) {
				throw e;
			} catch (Exception e) {
				if (attempt.equals(kql)) {
					throw mailFetchFailure("Live mail search", url, e);
				}
				classLogger.debug("Graph $search rejected date range, retrying without range: {}", e.getMessage());
			}
		}
		return new FetchResult(new ArrayList<>(), false);
	}

	private static FetchResult filterGraph(User user, String token, String folder, Instant after, Instant before) {
		List<String> filters = new ArrayList<>();
		if (after != null) {
			filters.add("receivedDateTime ge " + DateTimeFormatter.ISO_INSTANT.format(after));
		}
		if (before != null) {
			filters.add("receivedDateTime le " + DateTimeFormatter.ISO_INSTANT.format(before));
		}
		String prefix = BASE + (folder != null ? "/me/mailFolders/" + encode(folder) : "/me") + "/messages";
		StringBuilder url = new StringBuilder(prefix).append("?$select=").append(SELECT).append("&$top=")
				.append(PAGE_SIZE).append("&$orderby=").append(encode("receivedDateTime desc"));
		if (!filters.isEmpty()) {
			url.append("&$filter=").append(encode(String.join(" and ", filters)));
		}
		String requestUrl = url.toString();
		try {
			return BrainGraphMessageSource.inTurn(user, () -> fetchPages(token, requestUrl));
		} catch (SemossPixelException e) {
			throw e;
		} catch (Exception e) {
			throw mailFetchFailure("Live mail listing", requestUrl, e);
		}
	}

	private static IllegalStateException mailFetchFailure(String action, String url, Exception e) {
		classLogger.warn("{} failed for Graph URL {}: {}", action, url, e.getMessage(), e);
		for (Throwable t = e; t != null; t = t.getCause()) {
			if (t instanceof SocketTimeoutException) {
				return new IllegalStateException(
						action + " timed out waiting for Microsoft 365. Please try again.");
			}
			if (t instanceof HttpStatusException hse) {
				int code = hse.getStatusCode();
				if (code == 401) {
					return new IllegalStateException(
							"Microsoft 365 sign-in expired. Please reconnect your Microsoft account.");
				}
				if (code == 403) {
					return new IllegalStateException(
							"Microsoft 365 denied access to mail. Check your Microsoft connection permissions.");
				}
				if (code == 404) {
					return new IllegalStateException(action + " could not find that Outlook folder.");
				}
				if (code == 429) {
					return new IllegalStateException(
							"Microsoft 365 rate-limited mail requests. Please try again in a moment.");
				}
				if (code == 502 || code == 503 || code == 504) {
					return new IllegalStateException(
							"Microsoft 365 is temporarily unavailable. Please try again in a moment.");
				}
				return new IllegalStateException(action + " failed (Microsoft Graph HTTP " + code + ").");
			}
			String msg = t.getMessage();
			if (msg != null) {
				String lower = msg.toLowerCase(Locale.ROOT);
				if (lower.contains("timed out") || lower.contains("timeout")) {
					return new IllegalStateException(
							action + " timed out waiting for Microsoft 365. Please try again.");
				}
			}
		}
		return new IllegalStateException(action + " could not reach Microsoft 365. Please try again.");
	}

	@SuppressWarnings("unchecked")
	private static FetchResult fetchPages(String token, String startUrl) throws Exception {
		List<Map<String, Object>> out = new ArrayList<>();
		String url = startUrl;
		long deadline = System.currentTimeMillis() + DEADLINE_MS;
		int pages = 0;
		boolean truncated = false;
		while (url != null && pages < MAX_PAGES) {
			if (pages > 0 && System.currentTimeMillis() >= deadline) {
				truncated = true;
				break;
			}
			Map<String, Object> page = CollaborationDbUtils.parseMap(HttpHelperUtility.getRequest(
					ConnectorGuards.requireUnder(url, MicrosoftTokenFiller.MS_GRAPH_BASE_API),
					MicrosoftLoginUtils.getBearerHeader(token), null, null, null, PAGE_TIMEOUT));
			if (page != null && page.get("value") instanceof List<?> values) {
				for (Object value : values) {
					if (value instanceof Map<?, ?> map) {
						out.add((Map<String, Object>) map);
					}
				}
			}
			url = page != null && page.get("@odata.nextLink") instanceof String next ? next : null;
			pages++;
		}
		if (url != null) {
			truncated = true;
		}
		return new FetchResult(out, truncated);
	}

	private static List<Map<String, Object>> searchFixture(User user, List<String> phrases, List<String> tokens,
			List<String> personWords, List<String> senderWords, Instant after, Instant before) {
		List<String> terms = new ArrayList<>(tokens);
		if (terms.isEmpty() && !phrases.isEmpty()) {
			for (String phrase : phrases) {
				terms.addAll(List.of(phrase.split("\\s+")));
			}
		}
		if (terms.isEmpty()) {
			// initials are no use as text terms; the in-memory name match handles them
			for (String word : personWords) {
				if (!isInitial(word)) {
					terms.add(word);
				}
			}
			for (String word : senderWords) {
				if (!isInitial(word)) {
					terms.add(word);
				}
			}
		}
		try {
			List<Map<String, Object>> found = BrainMessageSource.current().search(user, terms, false, after, before,
					PAGE_SIZE * MAX_PAGES);
			return found == null ? List.of() : found;
		} catch (SemossPixelException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalStateException("Fixture mail search failed: " + e.getMessage(), e);
		}
	}

	// ---- query / filter helpers ----

	private static List<String> extractExplicitPhrases(String query) {
		if (query == null || query.isBlank()) {
			return List.of();
		}
		Set<String> out = new LinkedHashSet<>();
		Matcher quoted = QUOTED.matcher(query);
		while (quoted.find()) {
			String clean = quoted.group(1).toLowerCase(Locale.ROOT).replaceAll("[^\\p{L}\\p{N}.@_+-]+", " ").trim();
			if (!clean.isEmpty()) {
				out.add(clean);
			}
		}
		return new ArrayList<>(out);
	}

	private static List<String> extractTokens(String query) {
		if (query == null || query.isBlank()) {
			return List.of();
		}
		String unquoted = QUOTED.matcher(query).replaceAll(" ");
		Set<String> out = new LinkedHashSet<>();
		StringBuilder remainder = new StringBuilder(unquoted);
		Matcher m = DOTTED_OR_EMAIL.matcher(unquoted);
		while (m.find()) {
			String raw = m.group();
			String norm = raw.startsWith("@") ? raw.substring(1) : raw;
			String lower = norm.toLowerCase(Locale.ROOT);
			int lastDot = lower.lastIndexOf('.');
			boolean hasLetter = lower.chars().anyMatch(Character::isLetter);
			boolean keep = lower.contains("@") || (hasLetter && lastDot > 0 && lower.length() - lastDot - 1 >= 2);
			if (keep) {
				out.add(lower);
				for (int i = m.start(); i < m.end(); i++) {
					remainder.setCharAt(i, ' ');
				}
			}
		}
		List<String> strong = new ArrayList<>(BrainThreadFinder.strongTokens(remainder.toString()));
		List<String> nonFiller = new ArrayList<>(strong);
		nonFiller.removeIf(EXTRA_FILLER::contains);
		List<String> chosen = nonFiller.isEmpty() ? strong : nonFiller;
		out.addAll(chosen);
		return new ArrayList<>(out);
	}

	private static List<String> splitPhraseAndTokens(List<String> phrases, List<String> tokens) {
		Set<String> out = new LinkedHashSet<>();
		for (String phrase : phrases) {
			out.addAll(extractTokens(phrase));
		}
		out.addAll(tokens);
		return new ArrayList<>(out);
	}

	private static List<String> buildSearchClauses(List<String> phrases, List<String> tokens) {
		List<String> clauses = new ArrayList<>();
		for (String phrase : phrases) {
			String clean = sanitizeKql(phrase);
			if (!clean.isEmpty()) {
				clauses.add("\\\"" + clean + "\\\"");
			}
			if (clauses.size() >= MAX_SEARCH_TERMS) {
				return clauses;
			}
		}
		for (String token : tokens) {
			String clean = sanitizeKql(token);
			if (!clean.isEmpty()) {
				clauses.add(clean);
			}
			if (clauses.size() >= MAX_SEARCH_TERMS) {
				break;
			}
		}
		return clauses;
	}

	private static List<String> buildPersonClauses(String person, List<String> personWords) {
		if (person == null || person.isBlank()) {
			return List.of();
		}
		String trimmed = person.trim();
		if (trimmed.indexOf('@') > 0) {
			String clean = sanitizeKql(trimmed);
			return clean.isEmpty() ? List.of() : List.of("participants:" + clean);
		}
		List<String> clauses = new ArrayList<>();
		for (String word : personWords) {
			if (isInitial(word)) {
				continue;
			}
			String normalized = word.startsWith("@") ? word.substring(1) : word;
			String clean = sanitizeKql(normalized);
			if (!clean.isEmpty()) {
				clauses.add(clean);
			}
		}
		return clauses;
	}

	// KQL from: clauses; initials stay out (the in-memory match covers them) and several words are ANDed, any order
	private static List<String> buildSenderClauses(String sender, List<String> senderWords) {
		if (sender == null || sender.isBlank()) {
			return List.of();
		}
		String trimmed = sender.trim();
		if (trimmed.indexOf('@') > 0) {
			String clean = sanitizeKql(trimmed);
			return clean.isEmpty() ? List.of() : List.of(fromClause(clean));
		}
		List<String> clauses = new ArrayList<>();
		for (String word : senderWords) {
			if (isInitial(word)) {
				continue;
			}
			String clean = sanitizeKql(word.startsWith("@") ? word.substring(1) : word);
			if (!clean.isEmpty()) {
				clauses.add(fromClause(clean));
			}
		}
		return clauses;
	}

	private static String fromClause(String clean) {
		return clean.indexOf(' ') >= 0 ? "from:\\\"" + clean + "\\\"" : "from:" + clean;
	}

	private static String squash(String word) {
		return word.replaceAll("[.,]", "");
	}

	// a single letter once periods and commas are gone, as in "s." for a surname initial
	private static boolean isInitial(String word) {
		return squash(word).length() == 1;
	}

	private static String sanitizeKql(String value) {
		return value == null ? "" : value.replaceAll("[\"\\\\():<>]", " ").replaceAll("\\s+", " ").trim();
	}

	private static List<String> splitPersonWords(String person) {
		if (person == null || person.isBlank()) {
			return List.of();
		}
		List<String> words = new ArrayList<>();
		for (String w : person.trim().toLowerCase(Locale.ROOT).split("[\\s,]+")) {
			if (!w.isBlank() && !squash(w).isEmpty()) {
				words.add(w);
			}
		}
		return words;
	}

	private static boolean matchesFlagsAndDates(Map<String, Object> message, Instant after, Instant before,
			boolean unreadOnly, boolean focusedOnly) {
		if (unreadOnly && Boolean.TRUE.equals(message.get("isRead"))) {
			return false;
		}
		if (focusedOnly && !"focused".equalsIgnoreCase(CollaborationDbUtils.asString(message.get("inferenceClassification")))) {
			return false;
		}
		if (after != null || before != null) {
			Instant received = parseInstant(message.get("receivedDateTime"));
			if (received == null) {
				return false;
			}
			if (after != null && received.isBefore(after)) {
				return false;
			}
			if (before != null && !received.isBefore(before)) {
				return false;
			}
		}
		return true;
	}

	private static boolean matchesPerson(Map<String, Object> message, List<String> words) {
		if (matchesEmailObj(message.get("from"), words)) {
			return true;
		}
		for (String field : List.of("toRecipients", "ccRecipients")) {
			if (message.get(field) instanceof List<?> list) {
				for (Object item : list) {
					if (matchesEmailObj(item, words)) {
						return true;
					}
				}
			}
		}
		return false;
	}

	private static boolean matchesEmailObj(Object recipient, List<String> words) {
		if (!(recipient instanceof Map<?, ?> outer) || !(outer.get("emailAddress") instanceof Map<?, ?> addr)) {
			return false;
		}
		String name = CollaborationDbUtils.asString(addr.get("name"));
		String email = CollaborationDbUtils.asString(addr.get("address"));
		String nameLower = name == null ? "" : name.toLowerCase(Locale.ROOT);
		String emailLower = email == null ? "" : email.toLowerCase(Locale.ROOT);
		// periods and commas are ignored on both sides; longer words match as substrings
		String squashed = squash(nameLower + " " + emailLower);
		// first letters of the name's words and of the address's local part
		String local = emailLower.indexOf('@') >= 0 ? emailLower.substring(0, emailLower.indexOf('@')) : emailLower;
		Set<Character> initials = new HashSet<>();
		for (String part : (nameLower + " " + local).split("[\\s._,-]+")) {
			if (!part.isEmpty()) {
				initials.add(part.charAt(0));
			}
		}
		for (String word : words) {
			String w = squash(word);
			if (w.length() == 1 ? !initials.contains(w.charAt(0)) : !squashed.contains(w)) {
				return false;
			}
		}
		return true;
	}

	private static Instant parseInstant(Object value) {
		if (value == null) {
			return null;
		}
		try {
			return Instant.parse(String.valueOf(value));
		} catch (RuntimeException e) {
			return null;
		}
	}

	private static String encode(String value) {
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}

	// ---- conversation grouping ----

	private static final class ConversationGroup {
		private final String conversationId;
		private final String latestMessageId;
		private final String subject;
		private final Map<String, String> from;
		private final Set<String> participants = new LinkedHashSet<>();
		private final String lastAt;
		private int messageCount = 0;
		private final String preview;
		private boolean hasAttachments;
		private final boolean isRead;
		private final boolean focused;
		private final String webLink;

		ConversationGroup(String conversationId, Map<String, Object> newest) {
			this.conversationId = conversationId;
			this.latestMessageId = CollaborationDbUtils.asString(newest.get("id"));
			String subj = CollaborationDbUtils.asString(newest.get("subject"));
			this.subject = subj == null || subj.isBlank() ? "(no subject)" : subj.trim();
			this.from = extractFrom(newest);
			this.lastAt = CollaborationDbUtils.asString(newest.get("receivedDateTime"));
			String rawPreview = CollaborationDbUtils.asString(newest.get("bodyPreview"));
			if (rawPreview != null) {
				String flat = rawPreview.replaceAll("\\s+", " ").trim();
				this.preview = flat.length() > MAX_PREVIEW_CHARS ? flat.substring(0, MAX_PREVIEW_CHARS) + "..." : flat;
			} else {
				this.preview = "";
			}
			this.isRead = Boolean.TRUE.equals(newest.get("isRead"));
			this.focused = "focused"
					.equalsIgnoreCase(CollaborationDbUtils.asString(newest.get("inferenceClassification")));
			String link = CollaborationDbUtils.asString(newest.get("webLink"));
			this.webLink = link != null && link.startsWith("https://") ? link : null;
			add(newest);
		}

		void add(Map<String, Object> message) {
			this.messageCount++;
			if (Boolean.TRUE.equals(message.get("hasAttachments"))) {
				this.hasAttachments = true;
			}
			addParticipant(message.get("from"));
			for (String field : List.of("toRecipients", "ccRecipients")) {
				if (message.get(field) instanceof List<?> list) {
					for (Object item : list) {
						addParticipant(item);
					}
				}
			}
		}

		private void addParticipant(Object recipient) {
			if (participants.size() >= MAX_PARTICIPANTS) {
				return;
			}
			if (recipient instanceof Map<?, ?> outer && outer.get("emailAddress") instanceof Map<?, ?> addr) {
				String name = CollaborationDbUtils.asString(addr.get("name"));
				String email = CollaborationDbUtils.asString(addr.get("address"));
				String label = name != null && !name.isBlank() ? name.trim()
						: email != null && !email.isBlank() ? email.trim() : null;
				if (label != null) {
					participants.add(label);
				}
			}
		}

		private static Map<String, String> extractFrom(Map<String, Object> message) {
			Map<String, String> out = new LinkedHashMap<>();
			if (message.get("from") instanceof Map<?, ?> outer
					&& outer.get("emailAddress") instanceof Map<?, ?> addr) {
				String name = CollaborationDbUtils.asString(addr.get("name"));
				String email = CollaborationDbUtils.asString(addr.get("address"));
				if (name != null && !name.isBlank()) {
					out.put("name", name.trim());
				}
				if (email != null && !email.isBlank()) {
					out.put("address", email.trim());
				}
			}
			return out;
		}

		Map<String, Object> toMap() {
			Map<String, Object> out = new LinkedHashMap<>();
			out.put("threadId", conversationId);
			out.put("conversationId", conversationId);
			out.put("latestMessageId", latestMessageId);
			out.put("subject", subject);
			out.put("from", from);
			List<String> peopleList = new ArrayList<>(participants);
			out.put("participants", peopleList);
			out.put("people", peopleList);
			out.put("lastAt", lastAt);
			out.put("messageCount", messageCount);
			out.put("preview", preview);
			out.put("hasAttachments", hasAttachments);
			out.put("isRead", isRead);
			out.put("focused", focused);
			if (webLink != null) {
				out.put("webLink", webLink);
			}
			return out;
		}
	}
}
