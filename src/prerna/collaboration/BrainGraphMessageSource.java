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

import java.io.File;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.util.Timeout;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.io.connector.ConnectorGuards;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.io.connector.ms.MicrosoftTokenFiller;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.HttpHelperUtility;

// reads one message from Graph with the owner's delegated token, only after the rules let it through
final class BrainGraphMessageSource implements BrainMessageSource {

	private static final Logger classLogger = LogManager.getLogger(BrainGraphMessageSource.class);

	private static final String BASE = MicrosoftTokenFiller.MS_GRAPH_BASE_API + "/v1.0";
	private static final int BATCH = 20;
	private static final int SEARCH_PAGE = 50;
	// Graph answers an app's parallel requests to one mailbox with a wait of 8 to 10 s, so one owner's searches and
	// reads take turns; a turn that does not come in time is taken anyway
	private static final Map<String, Semaphore> TURNS = new ConcurrentHashMap<>();
	private static final int TURN_WAIT_SECONDS = 30;
	// one search page; the index answers in about a second, so a slow call is a failure, not a wait
	private static final Timeout SEARCH_TIMEOUT = Timeout.ofSeconds(8);
	private static final int CONVERSATION_BATCH = 10;
	private static final int CONVERSATION_PAGE = 25;
	// what the rules need of a message, and no body
	private static final String CONVERSATION_SELECT = "id,conversationId,subject,from,receivedDateTime,parentFolderId,"
			+ "isDraft";
	// internetMessageId is how mail Collaboration sent the owner is known (BrainOwnMail)
	private static final String SEARCH_SELECT = "id,internetMessageId,conversationId,subject,from,receivedDateTime,"
			+ "parentFolderId,isDraft,bodyPreview";
	private static final int RETRIES = 3;
	private static final long MAX_WAIT_MS = 10000;
	private static final String MAIL_SELECT = "id,subject,from,toRecipients,ccRecipients,body,uniqueBody,"
			+ "receivedDateTime,conversationId,webLink,hasAttachments,isDraft,parentFolderId,internetMessageId";
	// the base attachment properties only, so a listing never carries file bytes
	private static final String ATTACHMENT_SELECT = "id,name,contentType,size,isInline";

	@Override
	public Map<String, Object> fetch(User user, String source, String conversationId, String graphId) throws Exception {
		String path = path(source, conversationId, graphId);
		if (path == null) {
			return null;
		}
		String token = MicrosoftLoginUtils.getValidAccessToken(user);
		Map<String, Object> message = CollaborationDbUtils.parseMap(HttpHelperUtility.getRequest(BASE + path,
				MicrosoftLoginUtils.getBearerHeader(token), null, null, null, BrainGraphHeaderSource.TIMEOUT));
		return "teams".equals(source) ? fromChat(message) : message;
	}

	// runs the work once this owner's other Graph calls are done
	static <T> T inTurn(User user, Callable<T> work) throws Exception {
		String key;
		try {
			key = CollaborationDbUtils.ownerOf(user).getValue0();
		} catch (RuntimeException e) {
			key = "unknown";
		}
		Semaphore turn = TURNS.computeIfAbsent(key, k -> new Semaphore(1, true));
		long asked = System.nanoTime();
		boolean held = turn.tryAcquire(TURN_WAIT_SECONDS, TimeUnit.SECONDS);
		long waited = (System.nanoTime() - asked) / 1_000_000;
		if (waited > 100) {
			classLogger.info("A Graph call waited {} ms for the owner's other calls to finish", waited);
		}
		try {
			return work.call();
		} finally {
			if (held) {
				turn.release();
			}
		}
	}

	// Graph's own index over subject and body: one search, followed page by page up to max. $search cannot be combined
	// with $filter, so the dates ride in the query; a source that rejects them is asked again without
	@Override
	public List<Map<String, Object>> search(User user, List<String> terms, boolean all, Instant from, Instant to,
			int max) throws Exception {
		return inTurn(user, () -> searchPages(user, terms, all, from, to, max));
	}

	@SuppressWarnings("unchecked")
	private List<Map<String, Object>> searchPages(User user, List<String> terms, boolean all, Instant from, Instant to,
			int max) throws Exception {
		String token = MicrosoftLoginUtils.getValidAccessToken(user);
		String words = String.join(all ? " AND " : " OR ", terms.stream().map(t -> t.replace("\"", " ")).toList());
		String range = from == null || to == null ? ""
				: " AND received:" + from.toString().substring(0, 10) + ".." + to.toString().substring(0, 10);
		for (String query : range.isEmpty() ? List.of(words) : List.of("(" + words + ")" + range, words)) {
			List<Map<String, Object>> out = new ArrayList<>();
			String url = BASE + "/me/messages?$search=" + encode("\"" + query + "\"") + "&$top=" + SEARCH_PAGE
					+ "&$select=" + SEARCH_SELECT;
			try {
				while (url != null && out.size() < max) {
					Map<String, Object> page = CollaborationDbUtils.parseMap(
							HttpHelperUtility.getRequest(ConnectorGuards.requireUnder(url, MicrosoftTokenFiller.MS_GRAPH_BASE_API),
									MicrosoftLoginUtils.getBearerHeader(token), null, null, null, SEARCH_TIMEOUT));
					if (page.get("value") instanceof List<?> values) {
						for (Object value : values) {
							out.add((Map<String, Object>) value);
						}
					}
					url = page.get("@odata.nextLink") instanceof String next ? next : null;
				}
			} catch (SemossPixelException e) {
				throw e;
			} catch (Exception e) {
				if (query.equals(words)) {
					throw e;
				}
				continue;
			}
			out.sort((a, b) -> String.valueOf(b.get("receivedDateTime")).compareTo(String.valueOf(a.get("receivedDateTime"))));
			return out.size() > max ? new ArrayList<>(out.subList(0, max)) : out;
		}
		return List.of();
	}

	// Graph $batch of conversation listings, 10 a call: the messages of each conversation without their bodies, so a
	// topic's mail can be listed whole whether or not it was imported, and the rules decide before a body is read.
	// A conversation is followed page by page until perConversation messages are listed or it has no more. A
	// throttled (429) or busy (5xx) listing is sent again; one that is refused, or still failing after the retries,
	// counts in unread.
	@Override
	@SuppressWarnings("unchecked")
	public List<Map<String, Object>> conversationMessages(User user, java.util.Collection<String> conversationIds,
			int perConversation, java.util.concurrent.atomic.AtomicInteger unread) throws Exception {
		String token = MicrosoftLoginUtils.getValidAccessToken(user);
		List<String> ids = new ArrayList<>(conversationIds);
		List<Map<String, Object>> out = new ArrayList<>();
		int pageSize = Math.min(perConversation, CONVERSATION_PAGE);
		for (int start = 0; start < ids.size(); start += CONVERSATION_BATCH) {
			Map<String, Map<String, Object>> pending = new LinkedHashMap<>();
			for (int i = start; i < Math.min(ids.size(), start + CONVERSATION_BATCH); i++) {
				String filter = "conversationId eq '" + ids.get(i).replace("'", "''") + "'";
				pending.put(String.valueOf(i), Map.of("id", String.valueOf(i), "method", "GET", "url",
						"/me/messages?$filter=" + encode(filter) + "&$top=" + pageSize + "&$select="
								+ CONVERSATION_SELECT));
			}
			Map<String, Integer> collected = new HashMap<>();
			Map<String, Integer> retries = new HashMap<>();
			Map<String, java.util.Set<String>> visited = new HashMap<>();
			while (!pending.isEmpty()) {
				Map<String, Object> reply = CollaborationDbUtils.parseMap(HttpHelperUtility.postRequestStringBody(
						BASE + "/$batch", MicrosoftLoginUtils.getBearerHeader(token),
						CollaborationDbUtils.toJson(Map.of("requests", new ArrayList<>(pending.values()))),
						ContentType.APPLICATION_JSON, null, null, null, BrainGraphHeaderSource.TIMEOUT));
				Map<String, Map<String, Object>> answered = new HashMap<>();
				if (reply.get("responses") instanceof List<?> list) {
					for (Object r : list) {
						Map<String, Object> response = (Map<String, Object>) r;
						answered.put(String.valueOf(response.get("id")), response);
					}
				}
				Map<String, Map<String, Object>> next = new LinkedHashMap<>();
				long wait = 0;
				for (Map.Entry<String, Map<String, Object>> entry : pending.entrySet()) {
					String id = entry.getKey();
					Map<String, Object> response = answered.get(id);
					int status = response != null && response.get("status") instanceof Number n ? n.intValue() : 0;
					if (response != null && (status == 429 || status >= 500) && retries.getOrDefault(id, 0) < RETRIES) {
						int attempt = retries.merge(id, 1, Integer::sum) - 1;
						next.put(id, entry.getValue());
						wait = Math.max(wait, retryAfter(response, attempt));
					} else if (status == 200 && response.get("body") instanceof Map<?, ?> body
							&& body.get("value") instanceof List<?> values) {
						int have = collected.getOrDefault(id, 0);
						for (Object value : values) {
							if (have < perConversation) {
								out.add((Map<String, Object>) value);
								have++;
							}
						}
						collected.put(id, have);
						// the rest of a long conversation, from the link Graph gives for the next page
						if (have < perConversation && body.containsKey("@odata.nextLink")) {
							Object value = body.get("@odata.nextLink");
							if (!(value instanceof String link) || !link.startsWith(BASE + "/")
									|| !visited.computeIfAbsent(id, k -> new java.util.HashSet<>()).add(link)) {
								classLogger.warn("Graph returned an invalid continuation for a conversation");
								unread.incrementAndGet();
							} else {
								next.put(id, Map.of("id", id, "method", "GET", "url", link.substring(BASE.length())));
							}
						}
					} else {
						classLogger.warn("Graph could not list a conversation of the topic: status {}", status);
						unread.incrementAndGet();
					}
				}
				pending = next;
				if (wait > 0 && !pending.isEmpty()) {
					try {
						Thread.sleep(wait);
					} catch (InterruptedException e) {
						Thread.currentThread().interrupt();
						throw new IllegalStateException("Interrupted while listing mailbox conversations", e);
					}
				}
			}
		}
		return out;
	}

	// Graph $batch, 20 a call: one round trip instead of one per message
	@Override
	public List<Fetched> fetchAll(User user, String source, String conversationId, List<String> graphIds) {
		try {
			return inTurn(user, () -> fetchBatches(user, source, conversationId, graphIds));
		} catch (RuntimeException e) {
			throw e;
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("The message read was interrupted", e);
		} catch (Exception e) {
			throw new IllegalStateException(e);
		}
	}

	@SuppressWarnings("unchecked")
	private List<Fetched> fetchBatches(User user, String source, String conversationId, List<String> graphIds) {
		Fetched[] out = new Fetched[graphIds.size()];
		long readStarted = System.nanoTime();
		int waitedMs = 0;
		String token;
		try {
			token = MicrosoftLoginUtils.getValidAccessToken(user);
		} catch (SemossPixelException e) {
			throw e;
		} catch (Exception e) {
			List<Fetched> failed = new ArrayList<>();
			for (int i = 0; i < graphIds.size(); i++) {
				failed.add(new Fetched(null, e));
			}
			return failed;
		}
		for (int start = 0; start < graphIds.size(); start += BATCH) {
			List<Map<String, Object>> requests = new ArrayList<>();
			for (int i = start; i < Math.min(graphIds.size(), start + BATCH); i++) {
				String path = path(source, conversationId, graphIds.get(i));
				if (path == null) {
					out[i] = new Fetched(null, null);
				} else {
					requests.add(Map.of("id", String.valueOf(i), "method", "GET", "url", path));
				}
			}
			if (requests.isEmpty()) {
				continue;
			}
			// a throttled (429) or busy (5xx) message is sent again after Graph's Retry-After
			for (int attempt = 0; !requests.isEmpty(); attempt++) {
				List<Object> responses;
				try {
					Map<String, Object> reply = CollaborationDbUtils.parseMap(HttpHelperUtility.postRequestStringBody(
							BASE + "/$batch", MicrosoftLoginUtils.getBearerHeader(token),
							CollaborationDbUtils.toJson(Map.of("requests", requests)), ContentType.APPLICATION_JSON, null,
							null, null, BrainGraphHeaderSource.TIMEOUT));
					responses = reply.get("responses") instanceof List<?> list ? (List<Object>) list : List.of();
				} catch (Exception e) {
					for (Map<String, Object> request : requests) {
						out[Integer.parseInt((String) request.get("id"))] = new Fetched(null, e);
					}
					break;
				}
				List<Map<String, Object>> again = new ArrayList<>();
				long wait = 0;
				for (Object r : responses) {
					Map<String, Object> response = (Map<String, Object>) r;
					int i = Integer.parseInt(String.valueOf(response.get("id")));
					int status = response.get("status") instanceof Number n ? n.intValue() : 0;
					if (status == 200 && response.get("body") instanceof Map<?, ?> body) {
						Map<String, Object> message = (Map<String, Object>) body;
						out[i] = new Fetched("teams".equals(source) ? fromChat(message) : message, null);
					} else if (status == 404) {
						out[i] = new Fetched(null, null);
					} else if ((status == 429 || status >= 500) && attempt < RETRIES) {
						requests.stream().filter(q -> String.valueOf(i).equals(q.get("id"))).findFirst()
								.ifPresent(again::add);
						wait = Math.max(wait, retryAfter(response, attempt));
					} else {
						out[i] = new Fetched(null, new IllegalStateException("Graph returned " + status));
					}
				}
				requests = again;
				if (!requests.isEmpty()) {
					classLogger.warn("Graph asked to retry {} message reads (attempt {}); waiting {} ms", requests.size(),
							attempt + 1, wait);
					waitedMs += (int) wait;
					try {
						Thread.sleep(wait);
					} catch (InterruptedException e) {
						Thread.currentThread().interrupt();
						break;
					}
				}
			}
		}
		classLogger.info("Graph read {} messages in {} ms, {} ms of it waiting to retry", graphIds.size(),
				(System.nanoTime() - readStarted) / 1_000_000, waitedMs);
		List<Fetched> list = new ArrayList<>();
		for (Fetched f : out) {
			list.add(f == null ? new Fetched(null, new IllegalStateException("No reply from Graph")) : f);
		}
		return list;
	}

	// Graph's Retry-After in seconds when it sends one, else 1, 2, 4 s; never more than MAX_WAIT_MS
	@SuppressWarnings("unchecked")
	private static long retryAfter(Map<String, Object> response, int attempt) {
		long fallback = 1000L << attempt;
		if (response.get("headers") instanceof Map<?, ?> headers) {
			for (Map.Entry<?, ?> h : ((Map<Object, Object>) headers).entrySet()) {
				if ("retry-after".equalsIgnoreCase(String.valueOf(h.getKey()))) {
					try {
						return Math.min(MAX_WAIT_MS, Long.parseLong(String.valueOf(h.getValue()).trim()) * 1000);
					} catch (NumberFormatException e) {
						return fallback;
					}
				}
			}
		}
		return Math.min(MAX_WAIT_MS, fallback);
	}

	// one $batch of attachment listings per 20 messages; a message Graph cannot list is left out
	@Override
	@SuppressWarnings("unchecked")
	public Map<String, List<Map<String, Object>>> attachments(User user, String source, List<String> graphIds)
			throws Exception {
		Map<String, List<Map<String, Object>>> out = new LinkedHashMap<>();
		if (!"email".equals(source) || graphIds.isEmpty()) {
			return out;
		}
		String token = MicrosoftLoginUtils.getValidAccessToken(user);
		for (int start = 0; start < graphIds.size(); start += BATCH) {
			List<Map<String, Object>> requests = new ArrayList<>();
			for (int i = start; i < Math.min(graphIds.size(), start + BATCH); i++) {
				requests.add(Map.of("id", String.valueOf(i), "method", "GET", "url",
						"/me/messages/" + encode(graphIds.get(i)) + "/attachments?$select=" + ATTACHMENT_SELECT));
			}
			// Graph allows about 4 requests at once per mailbox, so parallel downloads get 429s; those
			// listings are sent again after Retry-After, as fetchAll does
			for (int attempt = 0; !requests.isEmpty(); attempt++) {
				Map<String, Object> reply = CollaborationDbUtils.parseMap(HttpHelperUtility.postRequestStringBody(
						BASE + "/$batch", MicrosoftLoginUtils.getBearerHeader(token),
						CollaborationDbUtils.toJson(Map.of("requests", requests)), ContentType.APPLICATION_JSON, null,
						null, null, BrainGraphHeaderSource.TIMEOUT));
				List<Object> responses = reply.get("responses") instanceof List<?> list ? (List<Object>) list
						: List.of();
				List<Map<String, Object>> again = new ArrayList<>();
				long wait = 0;
				for (Object r : responses) {
					Map<String, Object> response = (Map<String, Object>) r;
					String id = String.valueOf(response.get("id"));
					int status = response.get("status") instanceof Number n ? n.intValue() : 0;
					if ((status == 429 || status >= 500) && attempt < RETRIES) {
						requests.stream().filter(q -> id.equals(q.get("id"))).findFirst().ifPresent(again::add);
						wait = Math.max(wait, retryAfter(response, attempt));
						continue;
					}
					if (status != 200 || !(response.get("body") instanceof Map<?, ?> body)
							|| !(body.get("value") instanceof List<?> items)) {
						continue;
					}
					List<Map<String, Object>> described = new ArrayList<>();
					for (Object item : items) {
						if (item instanceof Map<?, ?> attachment) {
							Map<String, Object> entry = BrainAttachments.describe((Map<String, Object>) attachment);
							if (!Boolean.TRUE.equals(entry.get("isInline"))) {
								described.add(entry);
							}
						}
					}
					out.put(graphIds.get(Integer.parseInt(id)), described);
				}
				requests = again;
				if (!requests.isEmpty()) {
					try {
						Thread.sleep(wait);
					} catch (InterruptedException e) {
						Thread.currentThread().interrupt();
						break;
					}
				}
			}
		}
		return out;
	}

	@Override
	public Map<String, Object> attachment(User user, String source, String graphId, String attachmentId)
			throws Exception {
		if (!"email".equals(source) || graphId == null || attachmentId == null) {
			return null;
		}
		String token = MicrosoftLoginUtils.getValidAccessToken(user);
		String url = BASE + attachmentPath(graphId, attachmentId) + "?$select=" + ATTACHMENT_SELECT;
		try {
			return CollaborationDbUtils.parseMap(
					HttpHelperUtility.getRequest(url, MicrosoftLoginUtils.getBearerHeader(token), null, null, null,
							BrainGraphHeaderSource.TIMEOUT));
		} catch (IllegalArgumentException e) {
			// HttpHelperUtility reports a status as "... returned HTTP <code>"
			if (String.valueOf(e.getMessage()).contains("returned HTTP 404")) {
				return null;
			}
			throw e;
		}
	}

	// streams the raw bytes ($value), so a file is never held as base64 in memory;
	// HttpHelperUtility runs the platform virus scan when that is on
	@Override
	public Path download(User user, String source, String graphId, String attachmentId, Path dir, String fileName)
			throws Exception {
		if (!"email".equals(source)) {
			throw new IllegalArgumentException("Only email attachments can be read");
		}
		String token = MicrosoftLoginUtils.getValidAccessToken(user);
		File file = HttpHelperUtility.getRequestFileDownload(BASE + attachmentPath(graphId, attachmentId) + "/$value",
				MicrosoftLoginUtils.getBearerHeader(token), null, null, null, dir.toString(), fileName);
		return file.toPath();
	}

	private static String attachmentPath(String graphId, String attachmentId) {
		return "/me/messages/" + encode(graphId) + "/attachments/" + encode(attachmentId);
	}

	// the message's path under the Graph base, or null when the source cannot be
	// read
	private static String path(String source, String conversationId, String graphId) {
		if (graphId == null) {
			return null;
		}
		if ("email".equals(source)) {
			return "/me/messages/" + encode(graphId) + "?$select=" + MAIL_SELECT;
		}
		if ("teams".equals(source) && conversationId != null) {
			return "/chats/" + encode(conversationId) + "/messages/" + encode(graphId);
		}
		return null;
	}

	// a chat message has no subject, uniqueBody, or sender address; map it onto the
	// mail shape
	@SuppressWarnings("unchecked")
	static Map<String, Object> fromChat(Map<String, Object> chat) {
		if (chat == null) {
			return null;
		}
		Map<String, Object> from = chat.get("from") instanceof Map<?, ?> f ? (Map<String, Object>) f : Map.of();
		Map<String, Object> user = from.get("user") instanceof Map<?, ?> u ? (Map<String, Object>) u : Map.of();
		Map<String, Object> sender = new LinkedHashMap<>();
		sender.put("name", user.get("displayName"));
		Map<String, Object> message = new LinkedHashMap<>();
		message.put("from", Map.of("emailAddress", sender));
		message.put("body", chat.get("body"));
		message.put("attachments", chat.get("attachments"));
		message.put("receivedDateTime", chat.get("createdDateTime"));
		message.put("conversationId", chat.get("chatId"));
		message.put("webLink", chat.get("webUrl"));
		return message;
	}

	private static String encode(String value) {
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}
}
