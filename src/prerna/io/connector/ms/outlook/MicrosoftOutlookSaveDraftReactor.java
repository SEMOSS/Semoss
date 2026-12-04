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

import java.util.Map;

import prerna.auth.User;
import prerna.collaboration.BrainDraftFormat;
import prerna.collaboration.BrainThreadMessages;
import prerna.collaboration.CollaborationUtils;
import prerna.io.connector.mail.AbstractReplyMailReactor.ReplyMailRequest;
import prerna.io.connector.mail.AbstractSaveDraftReactor;
import prerna.io.connector.mail.ComposedMail;
import prerna.io.connector.mail.MailApp;
import prerna.io.connector.mail.OutgoingMail;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.util.ValueUtils;
import prerna.io.connector.ms.agent.MicrosoftGraphIdentity;

/**
 * Saves an email as a draft in the signed in user's own Microsoft 365 mailbox,
 * for them to review and send.
 *
 * <p>
 * Required delegated Microsoft Graph scope: {@code Mail.ReadWrite}.
 * </p>
 */
public class MicrosoftOutlookSaveDraftReactor extends AbstractSaveDraftReactor {

	public MicrosoftOutlookSaveDraftReactor() {
		super(REPLY_TO, REPLY_ALL);
	}

	@Override
	protected MailApp getMailApp() {
		return MailApp.OUTLOOK;
	}

	@Override
	protected ComposedMail saveDraft(User user, OutgoingMail mail) throws Exception {
		// a Collaboration owner's draft is in their font and signature, from their own address so Outlook lists a
		// sender; anyone else's goes as given with no from address, so it belongs to the token's mailbox
		// the owner's look is for the owner's own mailbox, not a Microsoft agent's
		BrainDraftFormat.Format look = MicrosoftGraphIdentity.actsAsSignedInUser() ? BrainDraftFormat.forOwner(user)
				: null;
		String[] sender = look == null ? null : BrainDraftFormat.sender(user);
		Map<String, Object> message = MicrosoftOutlookMailHelper.buildMessage(mail.subject(),
				look == null ? mail.body() : BrainDraftFormat.body(look, mail.body(), mail.html()), look != null || mail.html(),
				mail.toArray(), mail.ccArray(), mail.bccArray(), sender == null ? null : sender[0],
				sender == null ? null : sender[1], mail.attachmentPaths());
		// a null mailbox addresses /me, so the draft is saved in the signed in user's
		// own mailbox and nowhere else
		Map<String, Object> draft = new MicrosoftOutlookMailHelper()
				.createDraft(MicrosoftLoginUtils.getValidAccessToken(user), null, message);
		if (draft == null) {
			return ComposedMail.of(mail, null, null, null);
		}
		// into the folder chosen in Collaboration settings, when there is one
		return MicrosoftOutlookDraftFolder.place(user,
				ComposedMail.of(mail, ValueUtils.toStringOrNull(draft.get("id")),
						ValueUtils.toStringOrNull(draft.get("conversationId")),
						ValueUtils.toStringOrNull(draft.get("webLink"))));
	}

	@Override
	protected ComposedMail saveReply(User user, ReplyMailRequest request) throws Exception {
		// Outlook only finds a message in the signed in user's own mailbox, so an id from elsewhere cannot be answered
		ReplyMailRequest resolved = new ReplyMailRequest(outlookId(user, request.id()), request.body(), request.html(),
				request.replyAll(), request.recipients(), request.attachments());
		// into the folder chosen in Collaboration settings, when there is one
		return MicrosoftOutlookDraftFolder.place(user, MicrosoftOutlookReplyMailReactor.draftReplyFor(user, resolved));
	}

	// a Brain emailRef is mapped to its Outlook id, and only for mail in the owner's own Brain
	private static String outlookId(User user, String id) {
		if (!id.startsWith("email:")) {
			return id;
		}
		if (!MicrosoftGraphIdentity.actsAsSignedInUser()) {
			throw new IllegalArgumentException(
					"An emailRef names mail in your own Brain, which a Microsoft agent identity cannot answer;"
							+ " pass an id a read returned.");
		}
		Map<String, Object> email = BrainThreadMessages.composeSource(user, id);
		if (email == null || !(email.get("id") instanceof String outlookId)) {
			throw new IllegalArgumentException(CollaborationUtils.brainEnabled()
					? "That emailRef is not in your Brain; pass an id or emailRef a read returned."
					: "That emailRef could not be found or is hidden by your rules; pass an id or emailRef a read returned.");
		}
		return outlookId;
	}

}
