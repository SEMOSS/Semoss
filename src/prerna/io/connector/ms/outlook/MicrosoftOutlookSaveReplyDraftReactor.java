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

import static prerna.io.connector.mail.AbstractSaveDraftReactor.REPLY_TO;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.jsoup.Jsoup;

import prerna.auth.User;
import prerna.collaboration.BrainDraftFormat;
import prerna.io.connector.mail.AbstractMailReactor;
import prerna.io.connector.mail.MailApp;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.reactor.agent.mcp.MCPUtility.MCPExecution;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * The Executive Email Assistant's only write. Outlook chooses the recipients and writes the original history.
 * The native reply stays in Drafts, even if ordinary Collaboration drafts use a custom folder.
 */
public class MicrosoftOutlookSaveReplyDraftReactor extends AbstractMailReactor {

	// Two parallel tool calls must not both pass the same mailbox check before either creates a draft.
	private record Conversation(String inboxId, String conversationId) { }
	private static final Set<Conversation> SAVING = ConcurrentHashMap.newKeySet();

	public MicrosoftOutlookSaveReplyDraftReactor() {
		this.keysToGet = new String[] { REPLY_TO, BODY, REPLY_ALL, HTML };
		this.keyRequired = requiredKeys(this.keysToGet, REPLY_TO, BODY);
	}

	@Override
	protected MailApp getMailApp() {
		return MailApp.OUTLOOK;
	}

	@Override
	protected MCPExecution getExecution() {
		return MCPExecution.AUTO;
	}

	@Override
	protected String getView() {
		return "mail/compose?intent=draft";
	}

	@Override
	protected String describe() {
		return "Save a native Outlook reply in Drafts, never send. Use only on the latest unanswered Inbox message "
				+ "from the past 24 hours. Skip conversations with a draft. Do not retry an uncertain save.";
	}

	@Override
	protected String describeKey(String key) {
		return switch (key) {
		case REPLY_TO -> "The latest original message's Outlook id or emailRef from a thread read, never a conversation id.";
		case BODY -> "Only the new reply text. Outlook adds the recipients, subject and full quoted history.";
		case REPLY_ALL -> "Use Reply All to keep everyone on the conversation. Defaults to false for Reply.";
		default -> super.describeKey(key);
		};
	}

	@Override
	protected NounMetadata executeAuthenticated() {
		this.organizeKeys();
		return run("save the Outlook reply draft", () -> {
			String replyTo = requireString(REPLY_TO, "A message id or emailRef is required to save a reply.");
			String body = requireString(BODY, "Reply text is required.");
			boolean html = readBoolean(HTML, false);
			boolean replyAll = readBoolean(REPLY_ALL, false);
			User user = this.insight.getUser();
			String id = MicrosoftOutlookSaveDraftReactor.outlookId(user, replyTo);
			MicrosoftOutlookArchive.requireMain(id);
			if (html && Jsoup.parseBodyFragment(body).body().text().isBlank()) {
				throw new IllegalArgumentException("Reply text is required.");
			}
			BrainDraftFormat.Format look = BrainDraftFormat.forOwner(user);
			if (look == null) {
				look = new BrainDraftFormat.Format(BrainDraftFormat.DEFAULT_FONT, BrainDraftFormat.DEFAULT_SIZE, null);
			}
			String formatted = BrainDraftFormat.body(look, body, html);
			String token = MicrosoftLoginUtils.getValidAccessToken(user);
			Map<String, Object> draft = save(new MicrosoftOutlookMailHelper(), token, accountEmail(user), id, formatted,
					replyAll);
			Map<String, Object> output = MicrosoftOutlookMessageMapper.toComposedMail(draft, body, html, List.of()).toMap();
			output.put("draft", true);
			output.put("historyPreserved", true);
			output.put("repliedTo", replyTo);
			output.put(REPLY_ALL, replyAll);
			return output;
		});
	}

	static Map<String, Object> save(MicrosoftOutlookMailHelper mail, String token, String ownerEmail, String id,
			String html, boolean replyAll) {
		Map<String, Object> source = mail.nativeMessage(token, id);
		if (source == null || !id.equals(source.get(ID)) || !Boolean.FALSE.equals(source.get("isDraft"))
				|| !(source.get(CONVERSATION_ID) instanceof String conversation) || conversation.isBlank()
				|| !(source.get("parentFolderId") instanceof String folder)
				|| !folder.equals(mail.wellKnownFolderId(token, null, "inbox"))
				|| !(source.get("receivedDateTime") instanceof String received)
				|| Instant.parse(received).isBefore(Instant.now().minus(1, ChronoUnit.DAYS))) {
			throw new IllegalArgumentException("The message is not a recent Inbox original. No reply was drafted.");
		}
		String sender = MicrosoftOutlookMessageMapper.addressOf(source.get(FROM));
		if (sender == null || sender.isBlank() || sender.equalsIgnoreCase(ownerEmail)) {
			throw new IllegalArgumentException("The sender is unknown or the owner. No reply was drafted.");
		}

		Conversation key = new Conversation(folder, conversation);
		if (!SAVING.add(key)) {
			throw new IllegalArgumentException("A reply draft is already in progress for this conversation.");
		}
		try {
			List<Map<String, Object>> thread = mail.replyThread(token, conversation);
			if (thread.stream().anyMatch(message -> !Boolean.FALSE.equals(message.get("isDraft")))) {
				throw new IllegalArgumentException("This conversation may already have a draft. No reply was drafted.");
			}
			if (thread.isEmpty() || !id.equals(thread.getFirst().get(ID))) {
				throw new IllegalArgumentException("The message is no longer the latest in its conversation. "
						+ "No reply was drafted.");
			}
			return mail.verifiedReplyDraft(token, source, html, replyAll);
		} finally {
			SAVING.remove(key);
		}
	}
}
