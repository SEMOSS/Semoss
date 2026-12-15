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

import java.io.File;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hc.core5.http.ContentType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.parser.Parser;
import org.jsoup.safety.Safelist;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.reflect.TypeToken;

import prerna.io.connector.ConnectorGuards;
import prerna.io.connector.ConnectorPage;
import prerna.query.parsers.MailSearchParser;
import prerna.security.HttpHelperUtility;
import prerna.util.Utility;

/**
 * The Outlook mail operations of Microsoft Graph, as plain calls.
 *
 * <p>
 * Every method takes the access token to use and the mailbox to work against,
 * and nothing here knows or cares where either came from. That is deliberate:
 * the same call serves an app-only caller holding a client credentials token
 * for a particular mailbox, and a delegated caller holding a signed in user's
 * token for their own. A null mailbox addresses {@code /me}, which is the
 * delegated shape, and a named one addresses {@code /users/{mailbox}}, which is
 * the app only shape.
 *
 * <p>
 * What the methods return is Graph's own json, parsed into maps, rather than a
 * type of this codebase's invention. A caller that wants a tidier shape maps it
 * on the way out, and one that wants a field this class never thought about can
 * still reach it.
 *
 * <p>
 * Two Graph rules are worth knowing, because they are the ones that shape
 * {@link MessageQuery}: {@code $search} and {@code $filter} cannot be combined
 * on messages, and {@code $orderby} is ignored while searching. So a query that
 * asks for text finds by search, which Graph orders by when each message was
 * sent, then narrows the result in memory and orders it by when each message
 * arrived, as every listing is; one that does not filters and orders on the
 * server.
 */
public class MicrosoftOutlookMailHelper {

	private static final Logger classLogger = LogManager.getLogger(MicrosoftOutlookMailHelper.class);

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();

	/** Where Graph lives, unless a sovereign cloud says otherwise. */
	public static final String DEFAULT_GRAPH_BASE_URL = "https://graph.microsoft.com/v1.0";

	/** The fields a message listing asks for when the caller wants the body. */
	private static final String MESSAGE_FIELDS = "id,parentFolderId,subject,from,replyTo,toRecipients,ccRecipients,bccRecipients,"
			+ "receivedDateTime,sentDateTime,isRead,hasAttachments,bodyPreview,body,internetMessageId,webLink,"
			+ "conversationId";

	/**
	 * What a thread asks for: the body, and the part of it that is the message's
	 * own, without the earlier messages it quotes.
	 */
	private static final String CONVERSATION_FIELDS = MESSAGE_FIELDS + ",uniqueBody";

	/** The same without the body, for a listing that only wants headers. */
	private static final String MESSAGE_FIELDS_NO_BODY = "id,parentFolderId,subject,from,toRecipients,ccRecipients,"
			+ "receivedDateTime,sentDateTime,isRead,hasAttachments,bodyPreview,internetMessageId,conversationId,"
			+ "webLink";

	// graph refuses a message over this size on the simple send, and the limit is
	// on the encoded form rather than the file, so it is checked after encoding
	private static final long MAX_SEND_BYTES = 4L * 1024L * 1024L;
	// graph takes a file under this in one attach request; larger needs an upload
	// session
	private static final int SMALL_ATTACHMENT_BYTES = 3 * 1024 * 1024;
	// upload chunks are multiples of 320KiB and stay under the 4MB a request may
	// carry
	private static final int UPLOAD_CHUNK_BYTES = 320 * 1024 * 10;
	// RDF_Map, else an environment variable: the largest message sent, in MB, files
	// encoded;
	// Exchange Online's default per mailbox, which an admin can raise to 150
	public static final String MAX_MESSAGE_MB_SETTING = "MS_MAIL_MAX_MESSAGE_MB";
	private static final int DEFAULT_MAX_MESSAGE_MB = 35;
	// left for the body and headers when working out how much file fits
	private static final long MESSAGE_HEADROOM_BYTES = 1024L * 1024L;
	// the largest attachment a download takes, checked against the size Graph
	// lists and against the bytes downloaded
	static final long MAX_DOWNLOAD_BYTES = 100L * 1024L * 1024L;

	/**
	 * The folders Graph addresses by name rather than by id. Anything else somebody
	 * names is either an id or a folder they made, and the two are told apart by
	 * looking it up.
	 */
	private static final List<String> WELL_KNOWN_FOLDERS = Arrays.asList("archive", "clutter", "conflicts",
			"conversationhistory", "deleteditems", "drafts", "inbox", "junkemail", "localfailures", "msgfolderroot",
			"outbox", "recoverableitemsdeletions", "scheduled", "searchfolders", "sentitems", "serverfailures",
			"syncissues");

	/**
	 * Messages by when they arrived, newest first, for the reads Graph does not
	 * order that way: a search, which it orders by when each message was sent, and
	 * a conversation, which it will not order alongside its filter.
	 */
	private static final Comparator<Map<String, Object>> NEWEST_FIRST = Comparator
			.comparing((Map<String, Object> message) -> String.valueOf(message.getOrDefault("receivedDateTime", "")))
			.reversed();

	/**
	 * What the keyword query syntax reads as its own, taken as plain text in a
	 * search.
	 */
	private static final Pattern KEYWORD_SYNTAX = Pattern.compile("[\"\\\\():<>=]");

	/**
	 * The message properties Graph's keyword query reads beyond the fields a search
	 * names itself, which a search passes through when typed before a value, as in
	 * {@code received>=2026-10-01}.
	 */
	private static final Set<String> KEYWORD_PROPERTIES = Set.of("attachment", "bcc", "hasattachment", "hasattachments",
			"importance", "kind", "participants", "received", "recipients", "sent", "size");

	/**
	 * What the value of one of those properties may hold unquoted: words,
	 * addresses, dates such as {@code 10/01/2026}, and ranges such as
	 * {@code 1..500000}.
	 */
	private static final Pattern KEYWORD_VALUE = Pattern.compile("[A-Za-z0-9@._+\\-/:]+");

	/**
	 * The words the keyword query syntax joins clauses with, searched as words
	 * instead.
	 */
	private static final Set<String> KEYWORD_JOINS = Set.of("AND", "OR", "NOT", "NEAR", "ONEAR");

	/** What a walk of the folder tree reads of each folder. */
	private static final String TREE_FOLDER_FIELDS = "id,displayName,parentFolderId,totalItemCount,unreadItemCount,"
			+ "childFolderCount";

	/** How many folders one read of a level of the folder tree asks for. */
	private static final int FOLDER_PAGE_SIZE = 100;

	/**
	 * The most folders a walk of the folder tree reads when its caller sets no
	 * limit of its own, so a huge mailbox cannot stall a look up by name.
	 */
	private static final int MAX_TREE_FOLDERS = 1000;

	/** How many levels of folders a walk of the folder tree goes down. */
	private static final int MAX_TREE_DEPTH = 10;

	/**
	 * The most pages of results a search narrowed in memory reads to fill what the
	 * query asks for, so a sparse match cannot page through a whole mailbox.
	 */
	private static final int MAX_SEARCH_PAGES = 5;

	/**
	 * A Graph folder id is a long run of the characters Graph writes ids with,
	 * which no name a person gives a folder looks like. A slash is not among them,
	 * so a long path such as {@code Inbox/Clients/Contoso} is never taken for one.
	 */
	private static final Pattern FOLDER_ID = Pattern.compile("[A-Za-z0-9+=_-]{60,}");

	private final String graphBaseUrl;

	/**
	 * Talk to the public Graph endpoint.
	 */
	public MicrosoftOutlookMailHelper() {
		this(DEFAULT_GRAPH_BASE_URL);
	}

	/**
	 * @param graphBaseUrl where Graph lives, for a sovereign cloud or a test double
	 */
	public MicrosoftOutlookMailHelper(String graphBaseUrl) {
		this.graphBaseUrl = graphBaseUrl == null || graphBaseUrl.trim().isEmpty() ? DEFAULT_GRAPH_BASE_URL
				: graphBaseUrl.trim().replaceAll("/+$", "");
	}

	/**
	 * Send one message.
	 *
	 * @param accessToken     the token to send with
	 * @param mailbox         the mailbox to send as, or null for the signed in user
	 * @param message         the message, as built by
	 *                        {@link #buildMessage(String, String, boolean, String[], String[], String[], String, String, String[])}
	 * @param saveToSentItems whether a copy is kept in Sent Items; a message too
	 *                        large for one send goes out as a draft, which always
	 *                        keeps one
	 * @throws IOException when the message is too large even without its files
	 */
	public void sendMail(String accessToken, String mailbox, Map<String, Object> message, boolean saveToSentItems)
			throws IOException {
		Map<String, Object> request = new LinkedHashMap<>();
		request.put("message", message);
		request.put("saveToSentItems", saveToSentItems);

		String body = GSON.toJson(request);
		// measured on the bytes rather than the characters, since the limit is on
		// what goes over the wire and a body is not all ascii
		int requestBytes = body.getBytes(StandardCharsets.UTF_8).length;
		long maxMessageBytes = maxMessageBytes();
		if (requestBytes > maxMessageBytes) {
			throw new IOException("The email is " + (requestBytes / (1024 * 1024))
					+ " MB with its files encoded, over the " + (maxMessageBytes / (1024 * 1024))
					+ " MB limit for one message (" + MAX_MESSAGE_MB_SETTING + ")");
		}
		if (requestBytes > MAX_SEND_BYTES) {
			if (message.get("attachments") instanceof List<?> files && !files.isEmpty()) {
				// the files are what made it large: draft, upload them, then send
				sendWithLargeAttachments(accessToken, mailbox, message, saveToSentItems);
				return;
			}
			throw new IOException("The message is " + requestBytes + " bytes, over the " + MAX_SEND_BYTES
					+ " byte limit Graph accepts on a single send");
		}

		String url = userPath(mailbox) + "/sendMail";
		classLogger.info("Sending an email through {}", url);
		// a successful sendMail answers 202 with no body, so anything coming back is
		// either an error graph described or a transport problem
		String response = HttpHelperUtility.postRequestStringBody(url, headers(accessToken), body,
				ContentType.APPLICATION_JSON, null, null, null);
		throwOnError(response, "send an email");
	}

	/**
	 * The largest message sent, files encoded, from
	 * {@link #MAX_MESSAGE_MB_SETTING}.
	 */
	public static long maxMessageBytes() {
		String value = Utility.getDIHelperProperty(MAX_MESSAGE_MB_SETTING);
		if (value == null || value.isBlank()) {
			value = System.getenv(MAX_MESSAGE_MB_SETTING);
		}
		long mb = DEFAULT_MAX_MESSAGE_MB;
		if (value != null && !value.isBlank()) {
			try {
				mb = Math.max(1, Long.parseLong(value.trim()));
			} catch (NumberFormatException e) {
				classLogger.warn("{} is not a whole number of MB, using {}", MAX_MESSAGE_MB_SETTING,
						DEFAULT_MAX_MESSAGE_MB);
			}
		}
		return mb * 1024L * 1024L;
	}

	/**
	 * How many bytes of files fit in one message under that limit, once base64 adds
	 * its third and the body and headers have their room.
	 */
	public static long maxAttachmentBytes() {
		return Math.max(0, (maxMessageBytes() - MESSAGE_HEADROOM_BYTES) / 4 * 3);
	}

	/**
	 * Sends a message whose files are over the single send limit: saved as a draft
	 * with its files added one by one, then sent. A draft that fails part way is
	 * deleted.
	 */
	private void sendWithLargeAttachments(String accessToken, String mailbox, Map<String, Object> message,
			boolean saveToSentItems) {
		if (!saveToSentItems) {
			classLogger.info("A large message is sent from a draft, so a copy stays in Sent Items");
		}
		String draftId = draftId(createDraft(accessToken, mailbox, message));
		boolean sent = false;
		try {
			sendDraft(accessToken, mailbox, draftId);
			sent = true;
		} finally {
			if (!sent) {
				deleteQuietly(accessToken, mailbox, draftId);
			}
		}
	}

	/**
	 * Adds files to a draft one request each, through an upload session for the
	 * ones too large for a single request.
	 */
	private void addAttachments(String accessToken, String mailbox, String draftId, List<Map<String, Object>> files) {
		String attachmentsUrl = userPath(mailbox) + "/messages/" + encode(draftId) + "/attachments";
		for (Map<String, Object> file : files) {
			byte[] bytes = Base64.getDecoder().decode(String.valueOf(file.get("contentBytes")));
			if (bytes.length >= SMALL_ATTACHMENT_BYTES) {
				uploadAttachment(accessToken, attachmentsUrl, String.valueOf(file.get("name")), bytes);
				continue;
			}
			String response = HttpHelperUtility.postRequestStringBody(attachmentsUrl, headers(accessToken),
					GSON.toJson(file), ContentType.APPLICATION_JSON, null, null, null);
			throwOnError(response, "attach a file to the draft email");
			if (!(readMap(response).get("id") instanceof String attachmentId) || attachmentId.isBlank()) {
				throw new IllegalArgumentException(
						"The draft attachment could not be confirmed. Check the draft in Outlook.");
			}
		}
	}

	// refuses files that, encoded, are over the one message limit
	private static void checkAttachmentSize(List<Map<String, Object>> files) {
		long encoded = 0;
		for (Map<String, Object> file : files) {
			encoded += String.valueOf(file.get("contentBytes")).length();
		}
		long max = maxMessageBytes() - MESSAGE_HEADROOM_BYTES;
		if (encoded > max) {
			throw new IllegalArgumentException("The email's files are " + (encoded / 4 * 3 / (1024 * 1024))
					+ " MB, over the " + (maxAttachmentBytes() / (1024 * 1024)) + " MB that fit in one message ("
					+ MAX_MESSAGE_MB_SETTING + ")");
		}
	}

	private static String draftId(Map<String, Object> draft) {
		if (draft == null || !(draft.get("id") instanceof String id) || id.isBlank()) {
			throw new IllegalStateException("Microsoft Graph did not return the draft to attach the files to");
		}
		return id;
	}

	private void deleteQuietly(String accessToken, String mailbox, String draftId) {
		try {
			deleteMessage(accessToken, mailbox, draftId);
		} catch (RuntimeException e) {
			classLogger.warn("Could not delete the unsent draft {}", draftId, e);
		}
	}

	// OUTLOOK_DRAFT_LABEL, in RDF_Map or the environment: blank puts no sensitivity label on drafts, "sent" puts the one
	// the owner most often used on their recent sent mail, and a label id puts that label
	private static final String LABEL_SETTING = "OUTLOOK_DRAFT_LABEL";
	private static final String LABEL_FROM_SENT = "sent";
	private static final int LABEL_SAMPLE = 20;
	private static final long LABEL_CACHE_MS = 60L * 60L * 1000L;
	private static final Pattern MSIP_LABEL = Pattern.compile("MSIP_Label_([0-9a-f-]{36})_Enabled=true",
			Pattern.CASE_INSENSITIVE);
	// the label learned for each signed in user: label id, tenant id, time learned
	private static final Map<String, Object[]> LEARNED = new ConcurrentHashMap<>();

	// a label that fails to apply never costs the draft; the owner just picks it in Outlook
	private void applyConfiguredLabel(String accessToken, String mailbox, Map<String, Object> draft) {
		String setting = setting(LABEL_SETTING);
		if (setting == null || draft == null || !(draft.get("id") instanceof String id) || id.isBlank()) {
			return;
		}
		try {
			String[] label = LABEL_FROM_SENT.equalsIgnoreCase(setting) ? learnedLabel(accessToken, mailbox)
					: new String[] { setting, claim(accessToken, "tid") };
			if (label == null || label[0] == null || label[1] == null) {
				classLogger.info("No sensitivity label to put on draft {}", id);
				return;
			}
			setSensitivityLabel(accessToken, mailbox, id, label[0], label[1]);
			classLogger.info("Labeled draft {}", id);
		} catch (RuntimeException e) {
			classLogger.warn("Could not label draft {}: {}", id, e.getMessage());
		}
	}

	// the label most often on the owner's recent sent mail, with the tenant it came from; null when there is none
	private String[] learnedLabel(String accessToken, String mailbox) {
		String user = claim(accessToken, "oid");
		if (user == null) {
			return null;
		}
		Object[] known = LEARNED.get(user);
		if (known == null || System.currentTimeMillis() - (Long) known[2] >= LABEL_CACHE_MS) {
			String url = userPath(mailbox) + "/mailFolders/sentitems/messages?$top=" + LABEL_SAMPLE
					+ "&$select=internetMessageHeaders";
			String response = HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null);
			throwOnError(response, "read the sent mail labels");
			Map<String, Integer> counts = new LinkedHashMap<>();
			Map<String, String> tenants = new HashMap<>();
			if (readMap(response).get("value") instanceof List<?> messages) {
				for (Object message : messages) {
					if (message instanceof Map<?, ?> m && m.get("internetMessageHeaders") instanceof List<?> list) {
						for (Object h : list) {
							if (h instanceof Map<?, ?> header && "msip_labels".equalsIgnoreCase(String.valueOf(header.get("name")))) {
								String value = String.valueOf(header.get("value"));
								Matcher label = MSIP_LABEL.matcher(value);
								if (label.find()) {
									counts.merge(label.group(1), 1, Integer::sum);
									Matcher tenant = Pattern.compile("MSIP_Label_" + Pattern.quote(label.group(1))
											+ "_SiteId=([^;]+)", Pattern.CASE_INSENSITIVE).matcher(value);
									if (tenant.find()) {
										tenants.putIfAbsent(label.group(1), tenant.group(1).trim());
									}
								}
							}
						}
					}
				}
			}
			String best = null;
			for (Map.Entry<String, Integer> e : counts.entrySet()) {
				if (best == null || e.getValue() > counts.get(best)) {
					best = e.getKey();
				}
			}
			known = new Object[] { best, best == null ? null : tenants.get(best), System.currentTimeMillis() };
			LEARNED.put(user, known);
		}
		return known[0] == null ? null : new String[] { (String) known[0], (String) known[1] };
	}

	// one claim of the access token, such as tid (tenant) or oid (user); null when it is not readable
	private static String claim(String accessToken, String name) {
		try {
			String[] parts = accessToken.split("\\.");
			if (parts.length < 2) {
				return null;
			}
			Map<String, Object> payload = GSON.fromJson(
					new String(Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8),
					new TypeToken<Map<String, Object>>() {
					}.getType());
			return payload != null && payload.get(name) instanceof String s && !s.isBlank() ? s : null;
		} catch (RuntimeException e) {
			return null;
		}
	}

	private static String setting(String name) {
		String value = Utility.getDIHelperProperty(name);
		if (value == null || value.isBlank()) {
			value = System.getenv(name);
		}
		return value == null || value.isBlank() ? null : value.trim();
	}

	// Outlook keeps a message's sensitivity label in this internet-header property
	private static final String MSIP_PROPERTY = "String {00020386-0000-0000-C000-000000000046} Name msip_labels";

	/**
	 * Put a sensitivity label on a draft, in the form Outlook writes for a label picked by hand.
	 *
	 * @param labelId  the label's id in the tenant's label policy
	 * @param tenantId the tenant the label belongs to
	 */
	public void setSensitivityLabel(String accessToken, String mailbox, String messageId, String labelId,
			String tenantId) {
		String prefix = "MSIP_Label_" + labelId + "_";
		String value = prefix + "Enabled=True;" + prefix + "SiteId=" + tenantId + ";" + prefix + "SetDate="
				+ Instant.now() + ";" + prefix + "Name=" + labelId + ";" + prefix + "ContentBits=0;" + prefix
				+ "Method=Standard";
		Map<String, Object> request = Map.of("singleValueExtendedProperties",
				List.of(Map.of("id", MSIP_PROPERTY, "value", value)));
		String response = HttpHelperUtility.patchRequestStringBody(userPath(mailbox) + "/messages/" + encode(messageId),
				headers(accessToken), GSON.toJson(request), ContentType.APPLICATION_JSON, null, null, null);
		throwOnError(response, "label the draft");
	}

	/**
	 * Uploads one file to a draft through an upload session, in chunks under the
	 * 4MB a request may carry. The upload url is pre-authenticated, so no bearer
	 * header is sent with the chunks.
	 */
	private static void uploadAttachment(String accessToken, String attachmentsUrl, String name, byte[] bytes) {
		Map<String, Object> item = new LinkedHashMap<>();
		item.put("attachmentType", "file");
		item.put("name", name);
		item.put("size", bytes.length);
		String session = HttpHelperUtility.postRequestStringBody(attachmentsUrl + "/createUploadSession",
				headers(accessToken), GSON.toJson(Map.of("AttachmentItem", item)), ContentType.APPLICATION_JSON, null,
				null, null);
		throwOnError(session, "start uploading a file to the email");
		Object uploadUrl = readMap(session).get("uploadUrl");
		if (uploadUrl == null) {
			throw new IllegalStateException("Microsoft Graph did not return an upload session for " + name);
		}
		for (int offset = 0; offset < bytes.length; offset += UPLOAD_CHUNK_BYTES) {
			int end = Math.min(offset + UPLOAD_CHUNK_BYTES, bytes.length);
			Map<String, String> chunkHeaders = new HashMap<>();
			chunkHeaders.put("Content-Range", "bytes " + offset + "-" + (end - 1) + "/" + bytes.length);
			HttpHelperUtility.putRequestBytesBody(ConnectorGuards.requirePreAuthenticated(uploadUrl.toString()), chunkHeaders,
					Arrays.copyOfRange(bytes, offset, end), ContentType.APPLICATION_OCTET_STREAM, null, null, null);
		}
	}

	/**
	 * Save a message as a draft rather than sending it.
	 *
	 * <p>
	 * The draft lands in the mailbox's Drafts folder, where whoever owns it can
	 * read it, change it and decide whether it goes out. Nothing is sent, and the
	 * message can be sent later with {@link #sendDraft(String, String, String)}.
	 *
	 * @param accessToken the token to write with
	 * @param mailbox     the mailbox to save into, or null for the signed in user
	 * @param message     the message, as built by
	 *                    {@link #buildMessage(String, String, boolean, String[], String[], String[], String, String, String[])}
	 * @return the draft as Graph created it, which carries the id it was given and
	 *         a webLink that opens it in Outlook
	 */
	@SuppressWarnings("unchecked")
	public Map<String, Object> createDraft(String accessToken, String mailbox, Map<String, Object> message) {
		String url = userPath(mailbox) + "/messages";
		classLogger.info("Saving a draft email through {}", url);
		String body = GSON.toJson(message);
		List<Map<String, Object>> files = null;
		if (message.get("attachments") instanceof List<?> attached && !attached.isEmpty()
				&& body.getBytes(StandardCharsets.UTF_8).length > MAX_SEND_BYTES) {
			// too large for one request: save it bare, then add the files one by one
			files = (List<Map<String, Object>>) attached;
			checkAttachmentSize(files);
			Map<String, Object> bare = new LinkedHashMap<>(message);
			bare.remove("attachments");
			body = GSON.toJson(bare);
		}
		// unlike sendMail, this answers with the message it created, since the id it
		// was given is the only way to find it again
		String response = HttpHelperUtility.postRequestStringBody(url, headers(accessToken), body,
				ContentType.APPLICATION_JSON, null, null, null);
		throwOnError(response, "save a draft email");
		Map<String, Object> draft = readMap(response);
		applyConfiguredLabel(accessToken, mailbox, draft);
		if (files != null) {
			String draftId = draftId(draft);
			boolean attached = false;
			try {
				addAttachments(accessToken, mailbox, draftId, files);
				attached = true;
			} finally {
				if (!attached) {
					deleteQuietly(accessToken, mailbox, draftId);
				}
			}
		}
		return draft;
	}

	/**
	 * Send a message that was saved as a draft.
	 *
	 * @param accessToken the token to send with
	 * @param mailbox     the mailbox holding the draft, or null for the signed in
	 *                    user
	 * @param messageId   the draft to send
	 */
	public void sendDraft(String accessToken, String mailbox, String messageId) {
		String url = userPath(mailbox) + "/messages/" + encode(messageId) + "/send";
		classLogger.info("Sending a saved draft through {}", url);
		// answers 202 with no body, the same way sendMail does
		String response = HttpHelperUtility.postRequestStringBody(url, headers(accessToken), "",
				ContentType.APPLICATION_JSON, null, null, null);
		throwOnError(response, "send a saved draft");
	}

	/**
	 * Send a message through a draft, so its internetMessageId is known before it goes out. The id stays the same
	 * on the sent and received copies, which lets a caller recognize the message when it reads it back.
	 *
	 * @param beforeSend given the id once the draft exists and before it is sent
	 * @return the sent message's internetMessageId
	 */
	public String sendThroughDraft(String accessToken, String mailbox, Map<String, Object> message,
			java.util.function.Consumer<String> beforeSend) {
		Map<String, Object> draft = createDraft(accessToken, mailbox, message);
		String draftId = draftId(draft);
		boolean sent = false;
		try {
			if (!(draft.get("internetMessageId") instanceof String internetId) || internetId.isBlank()) {
				throw new IllegalStateException("Microsoft Graph did not return the draft's message id");
			}
			beforeSend.accept(internetId);
			sendDraft(accessToken, mailbox, draftId);
			sent = true;
			return internetId;
		} finally {
			if (!sent) {
				deleteQuietly(accessToken, mailbox, draftId);
			}
		}
	}

	/**
	 * Answer a message, either to the sender alone or to everybody on it.
	 *
	 * <p>
	 * Graph writes the quoted original and the recipients itself, so what is passed
	 * here is only what the reply adds to the top of it. That is also why there is
	 * no subject: a reply keeps the one it is answering.
	 * </p>
	 *
	 * @param accessToken the token to send with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param messageId   the message being answered
	 * @param comment     what the reply says
	 * @param replyAll    whether everybody on the message is answered, rather than
	 *                    just whoever sent it
	 * @param asDraft     whether the reply is left in Drafts instead of being sent,
	 *                    for somebody to read before it goes
	 * @return the draft as Graph created it when one was asked for, otherwise null,
	 *         since a sent reply answers with nothing
	 */
	public Map<String, Object> reply(String accessToken, String mailbox, String messageId, String comment,
			boolean replyAll, boolean asDraft) {
		String action = replyAll ? "replyAll" : "reply";
		if (asDraft) {
			action = "createReply" + (replyAll ? "All" : "");
		}

		Map<String, Object> request = new LinkedHashMap<>();
		if (comment != null) {
			request.put("comment", comment);
		}

		String url = userPath(mailbox) + "/messages/" + encode(messageId) + "/" + action;
		classLogger.info("Answering an email through {}", url);
		String response = HttpHelperUtility.postRequestStringBody(url, headers(accessToken), GSON.toJson(request),
				ContentType.APPLICATION_JSON, null, null, null);
		throwOnError(response, "answer an email");
		// sending answers 202 with no body, while creating a draft answers with the
		// draft it made
		return asDraft ? readMap(response) : null;
	}

	/**
	 * Pass a message on to somebody else.
	 *
	 * @param accessToken the token to send with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param messageId   the message being passed on
	 * @param to          who it goes to
	 * @param comment     optional note added above the message being forwarded
	 * @param asDraft     whether the forward is left in Drafts instead of being
	 *                    sent
	 * @return the draft as Graph created it when one was asked for, otherwise null
	 * @throws IllegalArgumentException if nobody was named to forward to
	 */
	public Map<String, Object> forward(String accessToken, String mailbox, String messageId, String[] to,
			String comment, boolean asDraft) {
		if (to == null || to.length == 0) {
			throw new IllegalArgumentException("At least one recipient is required to forward an email.");
		}

		Map<String, Object> request = new LinkedHashMap<>();
		if (comment != null) {
			request.put("comment", comment);
		}
		putRecipients(request, "toRecipients", to);

		String url = userPath(mailbox) + "/messages/" + encode(messageId) + "/"
				+ (asDraft ? "createForward" : "forward");
		classLogger.info("Forwarding an email through {}", url);
		String response = HttpHelperUtility.postRequestStringBody(url, headers(accessToken), GSON.toJson(request),
				ContentType.APPLICATION_JSON, null, null, null);
		throwOnError(response, "forward an email");
		return asDraft ? readMap(response) : null;
	}

	/**
	 * Save HTML in a native reply draft while keeping Outlook's original quoted
	 * body and recipients.
	 */
	public Map<String, Object> replyHtmlDraft(String accessToken, String uid, String html, boolean replyAll) {
		return fillHtmlDraft(accessToken, reply(accessToken, null, uid, null, replyAll, true), html);
	}

	/** For unattended replies, only fill an identifiable new draft quoting the verified Inbox message. */
	Map<String, Object> verifiedReplyDraft(String accessToken, Map<String, Object> source, String html,
			boolean replyAll) {
		String uid = (String) source.get("id");
		if (visibleText(source).isEmpty()) {
			throw new IllegalStateException("The original email history could not be read.");
		}
		Map<String, Object> draft = reply(accessToken, null, uid, null, replyAll, true);
		// Never PATCH or clean up the source, or an item Outlook did not identify as a draft.
		if (draft == null || !(draft.get("id") instanceof String id) || id.isBlank() || uid.equals(id)) {
			throw new IllegalStateException("Outlook did not confirm a new reply draft. Check Drafts before retrying.");
		}
		if (!draft.containsKey("isDraft")) {
			draft = nativeMessage(accessToken, id);
		}
		if (draft == null || !id.equals(draft.get("id")) || !Boolean.TRUE.equals(draft.get("isDraft"))) {
			throw new IllegalStateException("Outlook did not confirm a new reply draft. Check Drafts before retrying.");
		}
		return fillHtmlDraft(accessToken, draft, html, null, null, source);
	}

	/** Save an HTML note above the native forwarded message and its attachments. */
	public Map<String, Object> forwardHtmlDraft(String accessToken, String uid, String[] to, String html) {
		return fillHtmlDraft(accessToken, forward(accessToken, null, uid, to, null, true), html);
	}

	/**
	 * Save an edited envelope on the same native reply draft as the formatted body.
	 * An empty list removes everybody from it; a null one keeps the list Outlook
	 * wrote.
	 */
	public Map<String, Object> replyHtmlDraft(String accessToken, String uid, String html, boolean replyAll,
			String[] to, String[] cc) {
		String[] validatedTo = to == null ? null : MicrosoftOutlookReplyRecipients.validate(to);
		String[] validatedCc = cc == null ? null : MicrosoftOutlookReplyRecipients.validate(cc);
		return fillHtmlDraft(accessToken, reply(accessToken, null, uid, null, replyAll, true), html, validatedTo,
				validatedCc, null);
	}

	private Map<String, Object> fillHtmlDraft(String accessToken, Map<String, Object> draft, String html) {
		return fillHtmlDraft(accessToken, draft, html, null, null, null);
	}

	private Map<String, Object> fillHtmlDraft(String accessToken, Map<String, Object> draft, String html, String[] to,
			String[] cc, Map<String, Object> source) {
		if (draft == null || !(draft.get("id") instanceof String id) || id.isBlank()) {
			throw new IllegalStateException("The reply draft could not be confirmed. Check Outlook before retrying.");
		}
		boolean filled = false;
		try {
			Map<String, Object> original = draft;
			if (!(draft.get("body") instanceof Map<?, ?>)) {
				original = source == null ? getMessage(accessToken, null, id) : nativeMessage(accessToken, id);
			}
			if (original == null || !(original.get("body") instanceof Map<?, ?> body)) {
				throw new IllegalStateException(
						"The created draft body could not be read. Check Outlook before retrying.");
			}
			String content = source == null ? prependHtml(html, body) : prependNativeReply(html, body);
			String expected = source == null ? null : requireHistory(source, original, id, content);
			Map<String, Object> request = new LinkedHashMap<>();
			request.put("body", Map.of("contentType", "HTML", "content", content));
			boolean envelope = to != null || cc != null;
			if (envelope) {
				// Empty lists are intentional removals, not omitted properties; an omitted one
				// keeps Outlook's own.
				if (to != null) {
					request.put("toRecipients", List.of());
					putRecipients(request, "toRecipients", to);
				}
				if (cc != null) {
					request.put("ccRecipients", List.of());
					putRecipients(request, "ccRecipients", cc);
				}
				request.put("bccRecipients", List.of());
			}
			String response = HttpHelperUtility.patchRequestStringBody(userPath(null) + "/messages/" + encode(id),
					headers(accessToken), GSON.toJson(request), ContentType.APPLICATION_JSON, null, null, null);
			throwOnError(response, "format the draft");
			Map<String, Object> updated = readMap(response);
			if (updated == null || !id.equals(updated.get("id"))) {
				throw new IllegalStateException(
						"The formatted draft could not be confirmed. Check Outlook before retrying.");
			}
			if (source != null) {
				if (!(updated.get("body") instanceof Map<?, ?>)) {
					updated = nativeMessage(accessToken, id);
				}
				if (updated == null || !id.equals(updated.get("id")) || !Boolean.TRUE.equals(updated.get("isDraft"))
						|| !source.get("conversationId").equals(updated.get("conversationId"))
						|| !visibleText(updated).equals(expected)) {
					throw new IllegalStateException("Outlook did not preserve the reply and quoted history.");
				}
			}
			if (envelope && ((to != null && !MicrosoftOutlookReplyRecipients.matches(updated.get("toRecipients"), to))
					|| (cc != null && !MicrosoftOutlookReplyRecipients.matches(updated.get("ccRecipients"), cc))
					|| !MicrosoftOutlookReplyRecipients.matches(updated.get("bccRecipients"), new String[0]))) {
				throw new IllegalStateException(
						"The saved reply recipients could not be confirmed. Check Outlook before retrying.");
			}
			if (!updated.containsKey("webLink") && draft.get("webLink") instanceof String link) {
				updated.put("webLink", link);
			}
			filled = true;
			applyConfiguredLabel(accessToken, null, updated);
			return updated;
		} finally {
			if (!filled) {
				// a half-made draft could still be sent, and every retry would leave another
				deleteQuietly(accessToken, null, id);
			}
		}
	}

	// Match the entire source, including any nested history. Only whitespace differences in Outlook's rendering
	// are ignored. The original HTML, including its headers and formatting, is what is actually sent back.
	private static String requireHistory(Map<String, Object> source, Map<String, Object> draft, String id, String content) {
		String message = visibleText(source);
		String quoted = visibleText(draft);
		String combined = visibleHtml(content);
		int original = quoted.lastIndexOf(message);
		String header = original > 0 ? quoted.substring(0, original) : "";
		String subject = source.get("subject") instanceof String text ? text.replaceAll("(?U)\\s+", "") : "";
		if (!id.equals(draft.get("id")) || !Boolean.TRUE.equals(draft.get("isDraft"))
				|| !source.get("conversationId").equals(draft.get("conversationId"))
				|| header.isEmpty() || !header.contains(subject) || !hasReplyHeaders(header, source)
				|| combined.length() <= quoted.length() || !combined.endsWith(quoted)) {
			throw new IllegalStateException("Outlook could not preserve the complete quoted email history.");
		}
		return combined;
	}

	// Outlook localizes the field labels and the date. Check the participants and year without relying
	// on English header names, accounting for a change of year in the mailbox's time zone.
	private static boolean hasReplyHeaders(String header, Map<String, Object> source) {
		String lower = header.toLowerCase(Locale.ROOT);
		if (!quotesParticipant(lower, source.get("from")) || !(source.get("sentDateTime") instanceof String sent)) {
			return false;
		}
		for (String key : List.of("toRecipients", "ccRecipients")) {
			if (source.get(key) instanceof List<?> recipients
					&& recipients.stream().anyMatch(person -> !quotesParticipant(lower, person))) {
				return false;
			}
		}
		Instant when = Instant.parse(sent);
		return header.contains(String.valueOf(when.atOffset(ZoneOffset.MIN).getYear()))
				|| header.contains(String.valueOf(when.atOffset(ZoneOffset.MAX).getYear()));
	}

	private static boolean quotesParticipant(String header, Object recipient) {
		String address = MicrosoftOutlookMessageMapper.addressOf(recipient);
		String name = MicrosoftOutlookMessageMapper.nameOf(recipient);
		return (address != null && !address.isBlank() && header.contains(address.toLowerCase(Locale.ROOT)))
				|| (name != null && !name.isBlank()
						&& header.contains(name.replaceAll("(?U)\\s+", "").toLowerCase(Locale.ROOT)));
	}

	private static String visibleText(Map<String, Object> message) {
		if (!(message.get("body") instanceof Map<?, ?> body) || !(body.get("content") instanceof String content)) {
			return "";
		}
		return "html".equalsIgnoreCase(String.valueOf(body.get("contentType"))) ? visibleHtml(content)
				: content.replaceAll("(?U)\\s+", "");
	}

	private static String visibleHtml(String html) {
		return Jsoup.parse(html).body().text().replaceAll("(?U)\\s+", "");
	}

	// Splice at the native HTML body start, keeping the quoted markup and Outlook-specific comments verbatim.
	private static String prependNativeReply(String html, Map<?, ?> body) {
		if (!"html".equalsIgnoreCase(String.valueOf(body.get("contentType")))) {
			return prependHtml(html, body);
		}
		String content = body.get("content") instanceof String text ? text : "";
		Document doc = Parser.htmlParser().setTrackPosition(true).parseInput(content, "");
		int start = Math.max(0, doc.body().sourceRange().endPos());
		return content.substring(0, start) + cleanFragment(html) + "<br>" + content.substring(start);
	}

	/**
	 * Compose only the newly authored fragment with the draft's native source body.
	 */
	static String prependHtml(String html, Map<?, ?> body) {
		String content = body.get("content") instanceof String text ? text : "";
		Document original;
		if ("html".equalsIgnoreCase(String.valueOf(body.get("contentType")))) {
			original = Jsoup.parse(content);
		} else {
			original = Jsoup.parse("");
			original.body().appendElement("pre").text(content);
		}
		original.outputSettings().prettyPrint(false);
		original.body().prepend(cleanFragment(html) + "<br>");
		return original.outerHtml();
	}

	private static String cleanFragment(String html) {
		Safelist allowed = Safelist.relaxed().addTags("span", "h1", "h2", "h3", "s").addAttributes(":all", "style")
				.addAttributes("td", "colspan", "rowspan").addAttributes("th", "colspan", "rowspan", "scope");
		return Jsoup.clean(html == null ? "" : html, "", allowed, new Document.OutputSettings().prettyPrint(false));
	}

	/**
	 * Read one attachment, including its bytes when it is a file.
	 *
	 * @param accessToken  the token to read with
	 * @param mailbox      the mailbox, or null for the signed in user
	 * @param messageId    the message holding it
	 * @param attachmentId the attachment to read
	 * @return the attachment as Graph returned it
	 */
	public Map<String, Object> getAttachment(String accessToken, String mailbox, String messageId,
			String attachmentId) {
		String url = userPath(mailbox) + "/messages/" + encode(messageId) + "/attachments/" + encode(attachmentId);
		String response = HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null);
		throwOnError(response, "read an attachment");
		return readMap(response);
	}

	/**
	 * Read the bytes of one file attachment raw ({@code $value}) rather than as
	 * base64 {@code contentBytes}. They pass through a temporary file, so bytes
	 * over {@link #MAX_DOWNLOAD_BYTES} are refused before they are read.
	 *
	 * @param accessToken  the token to read with
	 * @param mailbox      the mailbox, or null for the signed in user
	 * @param messageId    the message holding it
	 * @param attachmentId the attachment to read
	 * @param name         what a refusal calls it
	 * @return the bytes
	 * @throws IllegalArgumentException when the read fails or the attachment is
	 *                                  over the limit
	 * @throws IOException              when the temporary file cannot be read
	 */
	public byte[] getAttachmentBytes(String accessToken, String mailbox, String messageId, String attachmentId,
			String name) throws IOException {
		String url = userPath(mailbox) + "/messages/" + encode(messageId) + "/attachments/" + encode(attachmentId)
				+ "/$value";
		String folder = System.getProperty("java.io.tmpdir");
		// named up front, so a download that breaks part way is deleted too
		File file = new File(folder, ".attachment-" + UUID.randomUUID());
		try {
			file = HttpHelperUtility.getRequestFileDownload(url, headers(accessToken), null, null, null, folder,
					file.getName());
			checkDownloadSize(file.length(), name);
			return Files.readAllBytes(file.toPath());
		} finally {
			Files.deleteIfExists(file.toPath());
		}
	}

	/**
	 * Refuses an attachment over {@link #MAX_DOWNLOAD_BYTES}.
	 *
	 * @param size its size in bytes, as Graph lists it or as downloaded
	 * @param name what the refusal calls it
	 */
	static void checkDownloadSize(long size, String name) {
		if (size > MAX_DOWNLOAD_BYTES) {
			throw new IllegalArgumentException(
					name + " is larger than the " + MAX_DOWNLOAD_BYTES / (1024 * 1024) + " MB limit for a download.");
		}
	}

	/**
	 * Work out what to hand {@link #moveMessage} for a folder somebody named.
	 *
	 * <p>
	 * Graph takes a well known name such as {@code archive} and an id, and nothing
	 * else, so a folder somebody made is looked up by the name they call it, or by
	 * its path such as {@code Inbox/Projects}, anywhere in the mailbox. A value
	 * shaped like a Graph id is passed straight through, since walking the folder
	 * tree for it would cost a read for every folder that holds others.
	 * </p>
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param destination a well known name, a folder id, or the name or path of a
	 *                    folder in the mailbox
	 * @return what Graph will accept for that folder
	 */
	public String resolveDestination(String accessToken, String mailbox, String destination) {
		String wanted = destination.trim();
		if (WELL_KNOWN_FOLDERS.contains(wanted.toLowerCase(Locale.ROOT))) {
			return wanted.toLowerCase(Locale.ROOT);
		}
		if (isFolderIdShaped(wanted)) {
			return wanted;
		}
		String byName = resolveFolderId(accessToken, mailbox, wanted);
		// nothing of that name leaves the value as it was given, which is what an id
		// looks like from here
		return byName == null ? wanted : byName;
	}

	/**
	 * Build a message in the shape Graph reads.
	 *
	 * <p>
	 * Pure assembly, so a caller can hold it, log it, or hand it to
	 * {@link #sendMail(String, String, Map, boolean)} later.
	 *
	 * @param subject     the subject line
	 * @param body        the body
	 * @param html        whether the body is html rather than plain text
	 * @param to          the to recipients, or null
	 * @param cc          the cc recipients, or null
	 * @param bcc         the bcc recipients, or null
	 * @param fromAddress the address to send as, or null to let Graph decide from
	 *                    the mailbox
	 * @param fromName    a display name for that address, or null
	 * @param attachments file paths to attach, or null
	 * @return the message
	 * @throws IOException when an attachment cannot be read
	 */
	public static Map<String, Object> buildMessage(String subject, String body, boolean html, String[] to, String[] cc,
			String[] bcc, String fromAddress, String fromName, String[] attachments) throws IOException {
		Map<String, Object> content = new LinkedHashMap<>();
		content.put("contentType", html ? "HTML" : "Text");
		content.put("content", body == null ? "" : body);

		Map<String, Object> message = new LinkedHashMap<>();
		message.put("subject", subject == null ? "" : subject);
		message.put("body", content);
		if (fromAddress != null) {
			Map<String, Object> sentAs = new LinkedHashMap<>();
			sentAs.put("address", fromAddress);
			if (fromName != null) {
				// the address is the mailbox either way, so this only puts a readable
				// name in front of it rather than sending as somebody else
				sentAs.put("name", fromName);
			}
			message.put("from", Map.of("emailAddress", sentAs));
		}
		putRecipients(message, "toRecipients", to);
		putRecipients(message, "ccRecipients", cc);
		putRecipients(message, "bccRecipients", bcc);

		if (attachments != null && attachments.length > 0) {
			message.put("attachments", fileAttachments(attachments));
		}
		return message;
	}

	/**
	 * Materialize files before creating a remote draft, so local failures cannot
	 * send anything. Files over {@link #maxAttachmentBytes()} in all are refused
	 * before any is read.
	 */
	public static List<Map<String, Object>> fileAttachments(String[] paths) throws IOException {
		List<Map<String, Object>> attached = new ArrayList<>();
		if (paths == null) {
			return attached;
		}
		// sized on disk before any is read, so files too large to send never reach memory
		long total = Arrays.stream(paths).mapToLong(path -> new File(path).length()).sum();
		if (total > maxAttachmentBytes()) {
			throw new IllegalArgumentException("The email's files are " + (total / (1024 * 1024)) + " MB, over the "
					+ (maxAttachmentBytes() / (1024 * 1024)) + " MB that fit in one message (" + MAX_MESSAGE_MB_SETTING
					+ ")");
		}
		for (String path : paths) {
			File file = new File(path);
			Map<String, Object> attachment = new LinkedHashMap<>();
			attachment.put("@odata.type", "#microsoft.graph.fileAttachment");
			// The editor gives uploads a UUID prefix to prevent same-name collisions.
			attachment.put("name",
					file.getName().replaceFirst("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}-", ""));
			attachment.put("contentBytes", Base64.getEncoder().encodeToString(Files.readAllBytes(file.toPath())));
			attached.add(attachment);
		}
		return attached;
	}

	/**
	 * Add authored files without replacing the native forward's existing
	 * attachments.
	 */
	public void attachToDraft(String accessToken, Map<String, Object> draft, List<Map<String, Object>> files) {
		if (files.isEmpty()) {
			return;
		}
		if (draft == null || !(draft.get("id") instanceof String id) || id.isBlank()) {
			throw new IllegalArgumentException("The saved draft attachment target could not be confirmed.");
		}
		checkAttachmentSize(files);
		addAttachments(accessToken, null, id, files);
	}

	/**
	 * {@link #attachToDraft} for a draft a reply or forward has just made: when the
	 * files cannot be added the draft is deleted, since it could still be sent
	 * without them and every retry would leave another.
	 */
	public void attachToNewDraft(String accessToken, Map<String, Object> draft, List<Map<String, Object>> files) {
		boolean attached = false;
		try {
			attachToDraft(accessToken, draft, files);
			attached = true;
		} finally {
			if (!attached && draft != null && draft.get("id") instanceof String id && !id.isBlank()) {
				deleteQuietly(accessToken, null, id);
			}
		}
	}

	/**
	 * Find messages in a mailbox.
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox to read, or null for the signed in user
	 * @param query       what to look for
	 * @return the messages, newest first, as Graph returned them
	 */
	public List<Map<String, Object>> listMessages(String accessToken, String mailbox, MessageQuery query) {
		return listMessagePage(accessToken, mailbox, query).items();
	}

	/**
	 * Find messages in a mailbox, and say whether Graph has more of them than were
	 * read.
	 *
	 * <p>
	 * A search narrowed in memory drops what it does not want, so it reads on
	 * through Graph's pages, up to {@value #MAX_SEARCH_PAGES} of them, until it has
	 * as many messages as the query asks for.
	 * </p>
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox to read, or null for the signed in user
	 * @param query       what to look for
	 * @return the messages, newest first, as Graph returned them, with whether
	 *         Graph has another page after the last one read
	 */
	public ConnectorPage<Map<String, Object>> listMessagePage(String accessToken, String mailbox,
			MessageQuery query) {
		if (query.conversationId != null) {
			return new ConnectorPage<>(listConversation(accessToken, mailbox, query, false), false);
		}

		StringBuilder url = new StringBuilder(userPath(mailbox));
		if (query.folder != null && !query.folder.isEmpty()) {
			url.append("/mailFolders/").append(encode(query.folder));
		}
		url.append("/messages?$select=").append(query.includeBody ? MESSAGE_FIELDS : MESSAGE_FIELDS_NO_BODY);
		url.append("&$top=").append(Math.max(1, query.top));

		List<MailSearchParser.Term> terms = new ArrayList<>(query.terms);
		terms.addAll(MailSearchParser.parse(MailSearchParser.Field.FROM, query.from));
		terms.addAll(MailSearchParser.parse(MailSearchParser.Field.SUBJECT, query.subject));
		String search = keywordQuery(terms);
		boolean searching = !search.isEmpty();
		if (!searching && query.skip > 0) {
			// graph will not skip alongside a text search, so a search always reads
			// from the first message
			url.append("&$skip=").append(query.skip);
		}
		if (searching) {
			// $search cannot be combined with $filter, and ordering is ignored while
			// searching, so the rest of the query is applied below in memory
			url.append("&$search=").append(encode('"' + search + '"'));
		} else {
			List<String> filters = new ArrayList<>();
			if (query.since != null) {
				filters.add("receivedDateTime ge " + DateTimeFormatter.ISO_INSTANT.format(query.since.toInstant()));
			} else if (query.unreadOnly && query.until == null) {
				// graph refuses a filter sorted by a field it does not filter on first, so
				// the date the listing is sorted by leads the filter even with no cutoff
				filters.add("receivedDateTime ge 1900-01-01T00:00:00Z");
			}
			if (query.until != null) {
				filters.add("receivedDateTime le " + DateTimeFormatter.ISO_INSTANT.format(query.until.toInstant()));
			}
			if (query.unreadOnly) {
				filters.add("isRead eq false");
			}
			if (!filters.isEmpty()) {
				url.append("&$filter=").append(encode(String.join(" and ", filters)));
			}
			url.append("&$orderby=").append(encode("receivedDateTime desc"));
		}

		List<Map<String, Object>> messages = new ArrayList<>();
		String next = url.toString();
		int pages = 0;
		do {
			String response = HttpHelperUtility.getRequest(next,
					query.includeBody ? textBodyHeaders(accessToken) : headers(accessToken), null, null, null);
			throwOnError(response, "read the mailbox");
			Map<String, Object> page = readMap(response);
			for (Map<String, Object> message : values(page)) {
				// what the server could not be asked for alongside the text search
				if (searching && (query.unreadOnly && Boolean.TRUE.equals(message.get("isRead"))
						|| query.since != null && receivedBefore(message, query.since)
						|| query.until != null && receivedAfter(message, query.until))) {
					continue;
				}
				messages.add(message);
			}
			next = page != null && page.get("@odata.nextLink") instanceof String link
					? ConnectorGuards.requireUnder(link, this.graphBaseUrl)
					: null;
			pages++;
		} while (searching && next != null && pages < MAX_SEARCH_PAGES && messages.size() < query.top);

		if (searching) {
			// the order every listing has, by arrival, since a search comes back by when
			// each message was sent and the page is cut from this
			messages.sort(NEWEST_FIRST);
		}
		return new ConnectorPage<>(messages, next != null);
	}

	/**
	 * Write a search's terms as the keyword query Graph's {@code $search} reads on
	 * messages, every clause joined by {@code AND} and an excluded one led by
	 * {@code NOT}.
	 *
	 * <p>
	 * Each word of a term is a clause of its own, so {@code subject:budget report}
	 * typed for the subject means a subject holding both words, where the query
	 * syntax would narrow only the first. A phrase keeps its words together in
	 * quotes, escaped because the whole query sits in quotes too. A term typed
	 * after one of the properties Graph reads, such as {@code received>=2026-10-01}
	 * or {@code participants:"Ada L"}, passes through as that property; any other
	 * name, such as the {@code Re} of {@code Re:budget}, is searched for as a word.
	 * What the syntax would read as its own, such as parentheses, quotes, a leading
	 * minus, and a bare {@code AND}, is searched as plain text.
	 * </p>
	 *
	 * @param terms the search's terms
	 * @return the query, empty when there is nothing to look for
	 */
	static String keywordQuery(List<MailSearchParser.Term> terms) {
		List<String> clauses = new ArrayList<>();
		for (MailSearchParser.Term term : terms) {
			for (String clause : keywordClauses(term)) {
				clauses.add(term.excluded() ? "NOT " + clause : clause);
			}
		}
		return String.join(" AND ", clauses);
	}

	/**
	 * Write one term as keyword query clauses: one for a phrase or for a property
	 * Graph reads, and one for each word otherwise.
	 *
	 * @param term the term
	 * @return the clauses, empty when the term holds nothing to look for
	 */
	private static List<String> keywordClauses(MailSearchParser.Term term) {
		MailSearchParser.Operator operator = term.operator();
		if (operator != null) {
			String property = operator.name().toLowerCase(Locale.ROOT);
			if (KEYWORD_PROPERTIES.contains(property)) {
				if (term.phrase()) {
					String phrase = keywordText(term.value());
					return phrase.isEmpty() ? List.of()
							: List.of(property + operator.relation() + "\\\"" + phrase + "\\\"");
				}
				if (KEYWORD_VALUE.matcher(term.value()).matches()) {
					return List.of(property + operator.relation() + term.value());
				}
			}
			return keywordWords("", operator.name() + " " + term.value());
		}
		String prefix = term.field().getPrefix() == null ? "" : term.field().getPrefix() + ":";
		if (term.phrase()) {
			String phrase = keywordText(term.value());
			return phrase.isEmpty() ? List.of() : List.of(prefix + "\\\"" + phrase + "\\\"");
		}
		return keywordWords(prefix, term.value());
	}

	/**
	 * Text a search typed, without what the keyword query syntax would read as its
	 * own.
	 *
	 * @param text the text
	 * @return the text, trimmed
	 */
	private static String keywordText(String text) {
		return KEYWORD_SYNTAX.matcher(text).replaceAll(" ").trim();
	}

	/**
	 * Write text as one clause for each of its words.
	 *
	 * @param prefix the field every word is narrowed to, such as {@code subject:},
	 *               or empty
	 * @param text   the text
	 * @return the clauses
	 */
	private static List<String> keywordWords(String prefix, String text) {
		List<String> clauses = new ArrayList<>();
		for (String word : keywordText(text).split("\\s+")) {
			// a leading minus would exclude the word, and only the term says what is
			// excluded
			String plain = word.replaceFirst("^-+", "");
			if (!plain.isEmpty()) {
				clauses.add(prefix + (KEYWORD_JOINS.contains(plain) ? plain.toLowerCase(Locale.ROOT) : plain));
			}
		}
		return clauses;
	}

	/**
	 * Find the messages of one conversation, in every folder, so a thread holds the
	 * replies the user sent as well as the ones they received.
	 *
	 * <p>
	 * The conversation filter is sent without an ordering, which Graph can reject
	 * alongside it as too complex, so the messages are put newest first here.
	 * Bodies are asked for as text, which Graph writes out keeping the lines of the
	 * message, and each message also comes back with its unique body, the part that
	 * is not quoted from the messages before it.
	 * </p>
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox to read, or null for the signed in user
	 * @param query       the conversation, how many messages, and whether bodies
	 *                    come back
	 * @param requireComplete reject partial pages when checking for a duplicate draft
	 * @return the messages, newest first, as Graph returned them
	 */
	private List<Map<String, Object>> listConversation(String accessToken, String mailbox, MessageQuery query,
			boolean requireComplete) {
		StringBuilder url = new StringBuilder(userPath(mailbox));
		// isDraft, since a thread is read from every folder: an unsent reply is listed with it, and whoever saves the
		// thread somewhere others can read has to be able to leave it out
		url.append("/messages?$select=").append(query.includeBody ? CONVERSATION_FIELDS : MESSAGE_FIELDS_NO_BODY)
				.append(",isDraft");
		url.append("&$top=").append(Math.max(1, query.top));
		// a quote inside an OData string is written twice
		String conversationId = query.conversationId.replace("'", "''");
		url.append("&$filter=").append(encode("conversationId eq '" + conversationId + "'"));

		String response = HttpHelperUtility.getRequest(url.toString(), textBodyHeaders(accessToken), null, null, null);
		throwOnError(response, "read the conversation");
		Map<String, Object> page = readMap(response);
		if (requireComplete && (page == null || page.get("@odata.nextLink") != null)) {
			throw new IllegalStateException("Could not check the entire conversation for existing replies and drafts.");
		}
		List<Map<String, Object>> messages = new ArrayList<>(values(page));
		messages.sort(NEWEST_FIRST);
		return messages;
	}

	/** Read across all folders, including Sent Items and Drafts. A partial thread cannot rule out a duplicate. */
	List<Map<String, Object>> replyThread(String accessToken, String conversationId) {
		MessageQuery query = new MessageQuery();
		query.conversationId = conversationId;
		query.includeBody = false;
		query.top = 1000;
		return listConversation(accessToken, null, query, true);
	}

	/** The full native body with the metadata needed to verify the reply, without text conversion. */
	Map<String, Object> nativeMessage(String accessToken, String id) {
		String url = userPath(null) + "/messages/" + encode(id)
				+ "?$select=id,conversationId,isDraft,parentFolderId,receivedDateTime,sentDateTime,from,"
				+ "toRecipients,ccRecipients,subject,body";
		String response = HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null);
		throwOnError(response, "read a message");
		return readMap(response);
	}

	/**
	 * Read one message.
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param messageId   the message to read
	 * @return the message as Graph returned it
	 */
	public Map<String, Object> getMessage(String accessToken, String mailbox, String messageId) {
		String url = userPath(mailbox) + "/messages/" + encode(messageId) + "?$select=" + MESSAGE_FIELDS;
		String response = HttpHelperUtility.getRequest(url, textBodyHeaders(accessToken), null, null, null);
		throwOnError(response, "read a message");
		return readMap(response);
	}

	/**
	 * Read the body of one message as it was written, html for an html message, for
	 * showing it the way Outlook does. {@link #getMessage} reads the body as
	 * Outlook's text rendering instead, which is what everything else uses.
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param messageId   the message to read
	 * @return the message with only its {@code body}, as Graph returned it
	 */
	public Map<String, Object> getMessageBody(String accessToken, String mailbox, String messageId) {
		String url = userPath(mailbox) + "/messages/" + encode(messageId) + "?$select=body";
		String response = HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null);
		throwOnError(response, "read the body of a message");
		return readMap(response);
	}

	/**
	 * List what is attached to a message, without the bytes, which is one call
	 * however large the files are.
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param messageId   the message whose attachments to list
	 * @return the attachments as Graph returned them, each still saying what kind
	 *         of attachment it is
	 */
	public List<Map<String, Object>> listAttachmentSummaries(String accessToken, String mailbox, String messageId) {
		String url = userPath(mailbox) + "/messages/" + encode(messageId)
				+ "/attachments?$select=id,name,contentType,size,isInline";
		String response = HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null);
		throwOnError(response, "read the attachments of a message");
		return readList(response);
	}

	/**
	 * List the attachments of a message, each carrying its bytes when it is a file.
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param messageId   the message whose attachments to list
	 * @return the attachments as Graph returned them
	 */
	public List<Map<String, Object>> listAttachments(String accessToken, String mailbox, String messageId) {
		String url = userPath(mailbox) + "/messages/" + encode(messageId) + "/attachments";
		String response = HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null);
		throwOnError(response, "read the attachments of a message");
		return readList(response);
	}

	/**
	 * Mark a message read or unread.
	 *
	 * @param accessToken the token to write with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param messageId   the message to mark
	 * @param read        true to mark read, false to mark unread
	 */
	public void setRead(String accessToken, String mailbox, String messageId, boolean read) {
		String url = userPath(mailbox) + "/messages/" + encode(messageId);
		String response = HttpHelperUtility.patchRequestStringBody(url, headers(accessToken),
				GSON.toJson(Map.of("isRead", read)), ContentType.APPLICATION_JSON, null, null, null);
		throwOnError(response, "mark a message");
	}

	/**
	 * Move a message to another folder.
	 *
	 * @param accessToken       the token to write with
	 * @param mailbox           the mailbox, or null for the signed in user
	 * @param messageId         the message to move
	 * @param destinationFolder the folder to move it to, by well known name or id
	 * @return the id of the moved message, which Graph reissues on a move
	 */
	public String moveMessage(String accessToken, String mailbox, String messageId, String destinationFolder) {
		String url = userPath(mailbox) + "/messages/" + encode(messageId) + "/move";
		String response = HttpHelperUtility.postRequestStringBody(url, headers(accessToken),
				GSON.toJson(Map.of("destinationId", destinationFolder)), ContentType.APPLICATION_JSON, null, null,
				null);
		throwOnError(response, "move a message");
		Map<String, Object> moved = readMap(response);
		// a move is a copy and a delete on the server, so the message that comes
		// back is not the one that went in
		return moved == null ? null : (String) moved.get("id");
	}

	/**
	 * Move a message to another folder and return the message as it is there.
	 *
	 * @param accessToken       the token to write with
	 * @param mailbox           the mailbox, or null for the signed in user
	 * @param messageId         the message to move
	 * @param destinationFolder the folder to move it to, by well known name or id
	 * @return the moved message, which carries the new id and webLink Graph gave it
	 */
	public Map<String, Object> moveMessageDetails(String accessToken, String mailbox, String messageId,
			String destinationFolder) {
		String url = userPath(mailbox) + "/messages/" + encode(messageId) + "/move";
		String response = HttpHelperUtility.postRequestStringBody(url, headers(accessToken),
				GSON.toJson(Map.of("destinationId", destinationFolder)), ContentType.APPLICATION_JSON, null, null,
				null);
		throwOnError(response, "move a message");
		return readMap(response);
	}

	/**
	 * Delete a message. It goes to Deleted Items rather than disappearing, which is
	 * the one thing Graph does more gently than the mail protocols.
	 *
	 * @param accessToken the token to write with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param messageId   the message to delete
	 */
	public void deleteMessage(String accessToken, String mailbox, String messageId) {
		String url = userPath(mailbox) + "/messages/" + encode(messageId);
		String response = HttpHelperUtility.deleteRequestStringBody(url, headers(accessToken), null, null, null);
		throwOnError(response, "delete a message");
	}

	/**
	 * List every folder of a mailbox, the ones nested inside others included, each
	 * followed by the folders inside it.
	 *
	 * <p>
	 * Graph lists one level at a time, so every folder that holds others costs a
	 * read of its own. The walk stops after {@value #MAX_TREE_FOLDERS} folders or
	 * {@value #MAX_TREE_DEPTH} levels, and a level below the top that Graph will
	 * not read is left out rather than failing the whole listing.
	 * </p>
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @return the folders, in the order a folder tree shows them
	 */
	public List<FolderNode> listFolderTree(String accessToken, String mailbox) {
		// one past the limit says whether the walk stopped short
		List<FolderNode> tree = listFolderTree(accessToken, mailbox, MAX_TREE_FOLDERS + 1);
		if (tree.size() > MAX_TREE_FOLDERS) {
			classLogger.warn("Stopped listing mail folders after {}", MAX_TREE_FOLDERS);
			return tree.subList(0, MAX_TREE_FOLDERS);
		}
		return tree;
	}

	/**
	 * List the folders of a mailbox from the top of its tree, as
	 * {@link #listFolderTree(String, String)} does, and stop once it has as many as
	 * the caller asked for, so a listing read a batch at a time reads no further
	 * than the batch it is on.
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param max         the most folders to read
	 * @return the first folders of the tree, in the order a folder tree shows them
	 */
	public List<FolderNode> listFolderTree(String accessToken, String mailbox, int max) {
		List<FolderNode> tree = new ArrayList<>();
		appendFolderLevel(accessToken, mailbox, null, null, 0, max, tree);
		return tree;
	}

	/**
	 * Add one level of the folder tree, and below each folder the folders inside
	 * it.
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param parentId    the folder whose children are read, or null for the top of
	 *                    the mailbox
	 * @param parentPath  the parent's path, or null for the top of the mailbox
	 * @param depth       how many folders the children sit in
	 * @param max         the most folders the tree holds before the walk stops
	 * @param tree        the folders read so far, added to
	 */
	private void appendFolderLevel(String accessToken, String mailbox, String parentId, String parentPath, int depth,
			int max, List<FolderNode> tree) {
		String url = folderChildrenUrl(mailbox, parentId) + "?$top=" + FOLDER_PAGE_SIZE + "&$select=" + TREE_FOLDER_FIELDS;
		// a full tree asks Graph for nothing more, at this level or inside the folder it stopped on
		while (url != null && tree.size() < max) {
			Map<String, Object> page;
			try {
				String response = HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null);
				throwOnError(response, "list the folders of the mailbox");
				page = readMap(response);
			} catch (RuntimeException e) {
				if (parentId == null) {
					throw e;
				}
				classLogger.warn("Could not read the folders inside mail folder '{}'", parentPath, e);
				return;
			}
			for (Map<String, Object> folder : values(page)) {
				if (tree.size() >= max) {
					return;
				}
				String name = folder.get("displayName") instanceof String displayName ? displayName : "";
				String path = parentPath == null ? name : parentPath + "/" + name;
				tree.add(new FolderNode(folder, parentId, path, depth));
				if (folder.get("id") instanceof String id && depth + 1 < MAX_TREE_DEPTH
						&& folder.get("childFolderCount") instanceof Number children && children.intValue() > 0) {
					appendFolderLevel(accessToken, mailbox, id, path, depth + 1, max, tree);
				}
			}
			url = page != null && page.get("@odata.nextLink") instanceof String next
					? ConnectorGuards.requireUnder(next, this.graphBaseUrl)
					: null;
		}
	}

	/**
	 * List the folders directly inside one folder, or at the top of the mailbox
	 * when no parent is given.
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param parentId    the parent folder id or well known name, or null for the
	 *                    top level
	 * @return the folders, each with its id, displayName and childFolderCount
	 */
	public List<Map<String, Object>> listFolderChildren(String accessToken, String mailbox, String parentId) {
		String url = folderChildrenUrl(mailbox, parentId) + "?$top=100&$select=id,displayName,childFolderCount";
		String response = HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null);
		throwOnError(response, "list the folders of the mailbox");
		return readList(response);
	}

	/** Read a page directly from one folder, including whether a smaller Graph page has a continuation. */
	ConnectorPage<Map<String, Object>> listFolderChildren(String accessToken, String mailbox, String parentId,
			int offset, int limit) {
		String url = folderChildrenUrl(mailbox, parentId) + "?$select=" + TREE_FOLDER_FIELDS
				+ "&$top=" + Math.min(limit + 1, FOLDER_PAGE_SIZE) + "&$skip=" + offset;
		String response = HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null);
		throwOnError(response, "list the folders of the mailbox");
		Map<String, Object> page = readMap(response);
		if (page == null || !(page.get("value") instanceof List)) {
			throw new IllegalArgumentException("Microsoft Graph did not return a list of mail folders.");
		}
		ConnectorPage<Map<String, Object>> window = ConnectorPage.ofWindow(values(page), limit);
		return new ConnectorPage<>(window.items(), window.hasMore() || page.get("@odata.nextLink") instanceof String);
	}

	private String folderChildrenUrl(String mailbox, String parentId) {
		String base = userPath(mailbox) + "/mailFolders";
		return parentId == null ? base : base + "/" + encode(parentId) + "/childFolders";
	}

	/**
	 * The id of a folder by its well known name, such as {@code drafts}.
	 *
	 * @return the folder id, or null when Graph has no such folder
	 */
	public String wellKnownFolderId(String accessToken, String mailbox, String wellKnownName) {
		String url = userPath(mailbox) + "/mailFolders/" + encode(wellKnownName) + "?$select=id";
		String response = HttpHelperUtility.getRequest(url, headers(accessToken), null, null, null);
		if (response == null || response.contains("\"error\"")) {
			return null;
		}
		Map<String, Object> folder = readMap(response);
		return folder == null ? null : (String) folder.get("id");
	}

	/**
	 * The id Graph knows the signed in user's Online Archive by: the In-Place
	 * Archive mailbox Exchange keeps beside the main one. It goes where the mailbox
	 * does in a read.
	 *
	 * <p>
	 * Only Graph's beta endpoint names the archive and reads it, so this is asked
	 * of a helper made with that address. Graph asks for {@code User.Read.All} to
	 * read these settings.
	 * </p>
	 *
	 * @param accessToken the signed in user's token
	 * @return the archive mailbox's id, or null when the user has no archive
	 */
	public String archiveMailboxId(String accessToken) {
		String response = HttpHelperUtility.getRequest(userPath(null) + "/settings/exchange", headers(accessToken),
				null, null, null);
		throwOnError(response, "find the Online Archive");
		Map<String, Object> settings = readMap(response);
		return settings != null && settings.get("inPlaceArchiveMailboxId") instanceof String id && !id.isBlank() ? id
				: null;
	}

	/**
	 * Make a folder, or return the one of that name that is already there.
	 *
	 * @param accessToken the token to write with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param parentId    the parent folder id or well known name, or null for the
	 *                    top level
	 * @param name        the folder name
	 * @return the folder, with its id and displayName
	 */
	public Map<String, Object> createFolder(String accessToken, String mailbox, String parentId, String name) {
		for (Map<String, Object> existing : listFolderChildren(accessToken, mailbox, parentId)) {
			if (name.equalsIgnoreCase(String.valueOf(existing.get("displayName")))) {
				return existing;
			}
		}
		String base = userPath(mailbox) + "/mailFolders";
		String url = parentId == null ? base : base + "/" + encode(parentId) + "/childFolders";
		String response = HttpHelperUtility.postRequestStringBody(url, headers(accessToken),
				GSON.toJson(Map.of("displayName", name)), ContentType.APPLICATION_JSON, null, null, null);
		throwOnError(response, "create a folder");
		return readMap(response);
	}

	/**
	 * Find the id of a folder by the name a person would call it, anywhere in the
	 * mailbox.
	 *
	 * <p>
	 * Graph takes a well known name such as {@code inbox} straight through, so this
	 * is only needed for a folder somebody made. A path such as
	 * {@code Inbox/Projects} names one folder exactly; a bare name that more than
	 * one folder has finds the one nearest the top of the mailbox.
	 * </p>
	 *
	 * @param accessToken the token to read with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param displayName the folder name or path to look for
	 * @return the folder id, or null when the mailbox has no such folder
	 */
	public String resolveFolderId(String accessToken, String mailbox, String displayName) {
		FolderNode byName = null;
		for (FolderNode node : listFolderTree(accessToken, mailbox)) {
			if (displayName.equalsIgnoreCase(node.path())) {
				return (String) node.folder().get("id");
			}
			if ((byName == null || node.depth() < byName.depth())
					&& displayName.equalsIgnoreCase(String.valueOf(node.folder().get("displayName")))) {
				byName = node;
			}
		}
		return byName == null ? null : (String) byName.folder().get("id");
	}

	/**
	 * Find a folder inside another one by name, making it when it is not there.
	 *
	 * @param accessToken the token to write with
	 * @param mailbox     the mailbox, or null for the signed in user
	 * @param parent      the folder it sits in, by well known name or id
	 * @param displayName the folder name
	 * @return the folder as Graph returned it, with created true when it was made
	 */
	public Map<String, Object> ensureChildFolder(String accessToken, String mailbox, String parent,
			String displayName) {
		String url = userPath(mailbox) + "/mailFolders/" + encode(parent) + "/childFolders";
		String response = HttpHelperUtility.getRequest(
				url + "?$select=id,displayName&$filter="
						+ encode("displayName eq '" + displayName.replace("'", "''") + "'"),
				headers(accessToken), null, null, null);
		throwOnError(response, "find a mail folder");
		List<Map<String, Object>> found = readList(response);
		if (!found.isEmpty()) {
			Map<String, Object> folder = new HashMap<>(found.get(0));
			folder.put("created", false);
			return folder;
		}
		response = HttpHelperUtility.postRequestStringBody(url, headers(accessToken),
				GSON.toJson(Map.of("displayName", displayName)), ContentType.APPLICATION_JSON, null, null, null);
		throwOnError(response, "create a mail folder");
		Map<String, Object> made = readMap(response);
		if (made == null) {
			throw new IllegalStateException("Microsoft did not return the new mail folder.");
		}
		Map<String, Object> folder = new HashMap<>(made);
		folder.put("created", true);
		return folder;
	}

	/**
	 * The part of a Graph url that says whose mailbox this is.
	 *
	 * @param mailbox the mailbox, or null for the signed in user
	 * @return the url up to the mailbox
	 */
	private String userPath(String mailbox) {
		if (mailbox == null || mailbox.trim().isEmpty()) {
			// the delegated shape, where the token already says who this is
			return this.graphBaseUrl + "/me";
		}
		return this.graphBaseUrl + "/users/" + encode(mailbox.trim());
	}

	/**
	 * @param accessToken the token to send
	 * @return the headers every call carries
	 */
	private static Map<String, String> headers(String accessToken) {
		Map<String, String> headers = new HashMap<>();
		headers.put("Authorization", "Bearer " + accessToken);
		return headers;
	}

	/**
	 * The headers for a read that returns bodies, asking Graph for Outlook's own
	 * plain text rendering. It keeps the paragraphs and line breaks, and writes a
	 * link as its text followed by the address in angle brackets, where reducing
	 * the markup here would run everything into one line.
	 *
	 * @param accessToken the token to read with
	 * @return the headers
	 */
	private static Map<String, String> textBodyHeaders(String accessToken) {
		Map<String, String> headers = headers(accessToken);
		headers.put("Prefer", "outlook.body-content-type=\"text\"");
		return headers;
	}

	/**
	 * Turn an error Graph described into an exception, so a caller does not have to
	 * inspect every response.
	 *
	 * @param response what came back
	 * @param what     what was being attempted, for the message
	 */
	private static void throwOnError(String response, String what) {
		if (response == null || !response.contains("\"error\"")) {
			return;
		}
		String detail = response;
		try {
			Map<String, Object> parsed = readMap(response);
			Object error = parsed == null ? null : parsed.get("error");
			// a reply that only mentions "error" (a sender, subject or folder of that name) is not one
			if (!(error instanceof Map)) {
				return;
			}
			Map<?, ?> errorMap = (Map<?, ?>) error;
			detail = errorMap.get("code") + ": " + errorMap.get("message");
		} catch (RuntimeException e) {
			classLogger.debug("Could not read the error Graph returned", e);
		}
		throw new IllegalArgumentException("Microsoft Graph would not " + what + ". Detailed error: " + detail);
	}

	/**
	 * Read the {@code value} collection out of a Graph response.
	 *
	 * @param response the response body
	 * @return the collection, empty when there is none
	 */
	private static List<Map<String, Object>> readList(String response) {
		return values(readMap(response));
	}

	/**
	 * Read the {@code value} collection out of a parsed Graph response.
	 *
	 * @param parsed the response, or null
	 * @return the collection, empty when there is none
	 */
	@SuppressWarnings("unchecked")
	private static List<Map<String, Object>> values(Map<String, Object> parsed) {
		if (parsed == null) {
			return new ArrayList<>();
		}
		Object value = parsed.get("value");
		if (!(value instanceof List)) {
			return new ArrayList<>();
		}
		return (List<Map<String, Object>>) value;
	}

	/**
	 * Whether a value somebody gave as a folder is shaped like a Graph folder id
	 * rather than a name.
	 *
	 * @param value the value, trimmed
	 * @return true when it can only be an id
	 */
	private static boolean isFolderIdShaped(String value) {
		return FOLDER_ID.matcher(value).matches();
	}

	/**
	 * @param response the response body
	 * @return the response as a map, or null when there is nothing to read
	 */
	private static Map<String, Object> readMap(String response) {
		if (response == null || response.trim().isEmpty()) {
			return null;
		}
		return GSON.fromJson(response, new TypeToken<Map<String, Object>>() {
		}.getType());
	}

	/**
	 * Whether a message arrived before a cutoff, used to narrow a text search that
	 * could not carry a date filter.
	 *
	 * @param message the message
	 * @param since   the cutoff
	 * @return true when the message is older than the cutoff
	 */
	private static boolean receivedBefore(Map<String, Object> message, Date since) {
		Object received = message.get("receivedDateTime");
		if (received == null) {
			return false;
		}
		try {
			return Instant.parse(received.toString()).isBefore(since.toInstant());
		} catch (RuntimeException e) {
			classLogger.debug("Could not read the received date {}", received, e);
			return false;
		}
	}

	/** Whether a search result arrived after the inclusive upper cutoff. */
	private static boolean receivedAfter(Map<String, Object> message, Date until) {
		Object received = message.get("receivedDateTime");
		if (received == null) {
			return false;
		}
		try {
			return Instant.parse(received.toString()).isAfter(until.toInstant());
		} catch (RuntimeException e) {
			classLogger.debug("Could not read the received date {}", received, e);
			return false;
		}
	}

	/**
	 * Add one set of recipients in the shape Graph reads them.
	 *
	 * @param message    the message being built
	 * @param key        the recipient collection to set
	 * @param recipients the addresses, or null when there are none
	 */
	private static void putRecipients(Map<String, Object> message, String key, String[] recipients) {
		if (recipients == null || recipients.length == 0) {
			return;
		}
		List<Map<String, Object>> addresses = new ArrayList<>();
		for (String recipient : recipients) {
			Map<String, Object> emailAddress = new LinkedHashMap<>();
			emailAddress.put("address", recipient);
			addresses.add(Map.of("emailAddress", emailAddress));
		}
		message.put(key, addresses);
	}

	private static String encode(String value) {
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}

	/**
	 * What to look for in a mailbox.
	 *
	 * <p>
	 * The fields are plain because Graph treats them differently depending on which
	 * are set, and {@link MicrosoftOutlookMailHelper#listMessages} is where that
	 * knowledge belongs rather than in every caller.
	 */
	public static class MessageQuery {

		/** The folder to read, by well known name or id. Null reads them all. */
		public String folder = "inbox";

		/** How many messages to ask Graph for. */
		public int top = 10;

		/**
		 * How many messages Graph skips before the ones it returns. Graph cannot skip
		 * alongside a text search or a conversation, which always read from the first
		 * message.
		 */
		public int skip = 0;

		/**
		 * What a search typed by a person looks for, as {@link MailSearchParser} reads
		 * it, which makes this a search. The sender and subject below add to it.
		 */
		public List<MailSearchParser.Term> terms = List.of();

		/** Words the sender has to contain, which makes this a search. */
		public String from = null;

		/** Words the subject has to contain, which makes this a search. */
		public String subject = null;

		/** The oldest message to return. */
		public Date since = null;

		/** The newest message to return, including messages received at this time. */
		public Date until = null;

		/** Whether to return only messages nobody has opened. */
		public boolean unreadOnly = false;

		/** Whether the body comes back with each message. */
		public boolean includeBody = true;

		/**
		 * The conversation to read, from every folder. When set, the folder, the text
		 * search, the dates, and the unread filter are not applied.
		 */
		public String conversationId = null;

	}

	/**
	 * One folder of a mailbox's folder tree.
	 *
	 * @param folder   the folder as Graph returned it
	 * @param parentId the id of the folder it sits in, or null at the top of the
	 *                 mailbox
	 * @param path     its display name after those of the folders it sits in,
	 *                 separated by {@code /}
	 * @param depth    how many folders it sits in, 0 at the top of the mailbox
	 */
	public record FolderNode(Map<String, Object> folder, String parentId, String path, int depth) {
	}

}
