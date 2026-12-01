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

import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

import prerna.collaboration.BrainMessageSource;
import prerna.io.connector.ConnectorPage;
import prerna.io.connector.mail.AbstractGetMailReactor.GetMailRequest;
import prerna.io.connector.mail.AbstractListMailReactor.ListMailRequest;
import prerna.io.connector.mail.MailAttachment;
import prerna.io.connector.mail.MailFolder;
import prerna.io.connector.mail.MailInlineImages;
import prerna.io.connector.mail.MailMessage;
import prerna.io.connector.mail.MailRecipientRules;
import prerna.io.connector.mail.MailRecipients;
import prerna.io.connector.ms.MicrosoftMessageDisplay;
import prerna.query.parsers.MailSearchParser.Term;
import prerna.util.ValueUtils;

/** Read-only Outlook viewer over the explicitly configured local Brain mail fixture. */
final class OutlookFixtureMail {
	private static final List<String> SYSTEM_FOLDERS =
			List.of("inbox", "sentitems", "drafts", "deleteditems", "junkemail", "archive");

	private OutlookFixtureMail() {
	}

	static boolean enabled() {
		return BrainMessageSource.fixturePath() != null;
	}

	private static List<Map<String, Object>> messages() {
		String fixture = BrainMessageSource.fixturePath();
		if (fixture == null) {
			throw new IllegalStateException("The local mail fixture is not configured.");
		}
		try (Reader reader = Files.newBufferedReader(Path.of(fixture), StandardCharsets.UTF_8)) {
			List<Map<String, Object>> items = new Gson().fromJson(reader,
					new TypeToken<List<Map<String, Object>>>() { }.getType());
			if (items == null) {
				throw new IllegalStateException("The local mail fixture must be a JSON array.");
			}
			if (items.stream().anyMatch(item -> item == null)) {
				throw new IllegalStateException("Every local mail fixture entry must be a message object.");
			}
			return items;
		} catch (java.io.IOException | com.google.gson.JsonParseException e) {
			throw new IllegalStateException("Could not read the configured local mail fixture.", e);
		}
	}

	static ConnectorPage<MailMessage> list(ListMailRequest request) {
		if (request.conversationId() == null) {
			for (Term term : request.terms()) {
				validateTerm(term);
			}
		}
		List<MailMessage> matches = new ArrayList<>();
		for (Map<String, Object> row : messages()) {
			MailMessage message = map(row, null, null, null);
			if (request.conversationId() != null) {
				if (!request.conversationId().equals(message.conversationId())) {
					continue;
				}
			} else if (!inFolder(row, request.folder())
					|| (request.unreadOnly() && !message.unread())
					|| (request.since() != null && (message.receivedDate() == null
							|| message.receivedDate().isBefore(request.since())))
					|| !matches(message, request.terms())) {
				continue;
			}
			matches.add(message);
		}
		matches.sort(Comparator.comparing(MailMessage::receivedDate,
				Comparator.nullsLast(Comparator.reverseOrder())));
		return ConnectorPage.of(matches, request.offset(), request.limit());
	}

	static MailMessage get(GetMailRequest request) {
		List<Map<String, Object>> messages = messages();
		for (Map<String, Object> row : messages) {
			if (!request.id().equals(row.get("id"))) {
				continue;
			}
			List<MailAttachment> attachments = null;
			if (request.includeAttachments()) {
				attachments = new ArrayList<>();
				if (row.get("attachments") instanceof List<?> list) {
					for (Object item : list) {
						if (item instanceof Map<?, ?> attachment) {
							Map<String, Object> mapped = new LinkedHashMap<>();
							attachment.forEach((key, value) -> mapped.put(String.valueOf(key), value));
							attachments.add(MicrosoftOutlookMessageMapper.toMailAttachment(mapped));
						}
					}
				}
			}
			Map<String, Object> display = request.includeDisplayBody()
					? MicrosoftMessageDisplay.body(row, MicrosoftOutlookMessageMapper.bodyOf(row)) : null;
			if (request.readsInlineImages() && "html".equals(display.get("contentType"))) {
				List<MailInlineImages.Candidate> candidates = new ArrayList<>();
				if (row.get("attachments") instanceof List<?> list) {
					for (Object item : list) {
						if (item instanceof Map<?, ?> attachment && Boolean.TRUE.equals(attachment.get("isInline"))) {
							String contentId = ValueUtils.toStringOrNull(attachment.get("contentId"));
							String type = ValueUtils.toStringOrNull(attachment.get("contentType"));
							Long size = attachment.get("size") instanceof Number number ? number.longValue() : null;
							candidates.add(new MailInlineImages.Candidate(contentId, type, size, () ->
									attachment.get("contentBytes") instanceof String bytes
											? new MailInlineImages.Picture(contentId, Base64.getDecoder().decode(bytes))
											: null));
						}
					}
				}
				display.putAll(MailInlineImages.collect(String.valueOf(display.get("content")), candidates));
			}
			MailRecipients recipients = null;
			if (request.includeReplyRecipients()) {
				String owner = messages.stream().filter(message -> inFolder(message, "sentitems"))
						.map(message -> MicrosoftOutlookMessageMapper.addressOf(message.get("from")))
						.filter(address -> address != null && !address.isBlank()).findFirst()
						.orElseThrow(() -> new IllegalStateException(
								"The local mail fixture needs a sent message to identify its owner."));
				recipients = MailRecipientRules.replyDefaults(MicrosoftOutlookMessageMapper.addresses(row.get("replyTo")),
						MicrosoftOutlookMessageMapper.addressOf(row.get("from")),
						MicrosoftOutlookMessageMapper.addresses(row.get("toRecipients")),
						MicrosoftOutlookMessageMapper.addresses(row.get("ccRecipients")), owner);
			}
			return map(row, attachments, display, recipients);
		}
		throw new IllegalArgumentException("No message exists in the configured fixture with id: " + request.id());
	}

	static ConnectorPage<MailFolder> folders(int offset, int limit) {
		Map<String, MailFolder> folders = new LinkedHashMap<>();
		for (String system : SYSTEM_FOLDERS) {
			folders.put(system, new MailFolder(system, system, MailFolder.FOLDER,
					"inbox".equals(system) ? system : null, null, system, 0, null, null));
		}
		for (Map<String, Object> message : messages()) {
			if (message.get("parentFolderId") instanceof String id && !id.isBlank()
					&& SYSTEM_FOLDERS.stream().noneMatch(folder -> matchesFolder(id, folder))) {
				folders.putIfAbsent(id, new MailFolder(id, id, MailFolder.FOLDER, null, null, id, 0, null, null));
			}
		}
		return ConnectorPage.of(new ArrayList<>(folders.values()), offset, limit);
	}

	private static boolean inFolder(Map<String, Object> row, String folder) {
		return row.get("parentFolderId") instanceof String id && matchesFolder(id, folder);
	}

	private static boolean matchesFolder(String id, String folder) {
		return id.equalsIgnoreCase(folder)
				|| (SYSTEM_FOLDERS.contains(folder.toLowerCase(Locale.ROOT))
						&& id.toLowerCase(Locale.ROOT).endsWith("-" + folder.toLowerCase(Locale.ROOT)));
	}

	private static boolean matches(MailMessage message, List<Term> terms) {
		for (Term term : terms) {
			boolean found;
			if (term.operator() != null) {
				found = message.hasAttachments() == Boolean.parseBoolean(term.value());
			} else {
				String text = switch (term.field()) {
				case FROM -> string(message.from()) + " " + string(message.fromName());
				case TO -> String.join(" ", message.to());
				case CC -> String.join(" ", message.cc());
				case SUBJECT -> string(message.subject());
				case BODY -> string(message.body());
				case ANY -> string(message.from()) + " " + string(message.fromName()) + " "
						+ string(message.subject()) + " " + string(message.body());
				};
				found = text.toLowerCase(Locale.ROOT).contains(term.value().toLowerCase(Locale.ROOT));
			}
			if (found == term.excluded()) {
				return false;
			}
		}
		return true;
	}

	private static void validateTerm(Term term) {
		if (term.operator() != null && (!"hasattachment".equalsIgnoreCase(term.operator().name())
				|| !":".equals(term.operator().relation())
				|| !("true".equalsIgnoreCase(term.value()) || "false".equalsIgnoreCase(term.value())))) {
			throw new IllegalArgumentException("This search operator is not supported for fixture mail: "
					+ term.operator().name());
		}
	}

	private static MailMessage map(Map<String, Object> row, List<MailAttachment> attachments,
			Map<String, Object> display, MailRecipients recipients) {
		if (!row.containsKey("hasAttachments") && row.get("attachments") instanceof List<?> list) {
			Map<String, Object> copy = new LinkedHashMap<>(row);
			copy.put("hasAttachments", list.stream().anyMatch(item -> item instanceof Map<?, ?> attachment
					&& !Boolean.TRUE.equals(attachment.get("isInline"))));
			row = copy;
		}
		return MicrosoftOutlookMessageMapper.toMailMessage(row, attachments, display, recipients);
	}

	private static String string(String value) {
		return value == null ? "" : value;
	}
}
