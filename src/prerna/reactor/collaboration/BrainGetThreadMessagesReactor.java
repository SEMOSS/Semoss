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
package prerna.reactor.collaboration;

import prerna.auth.User;
import prerna.collaboration.BrainThreadBrief;
import prerna.collaboration.BrainThreadMessages;
import prerna.collaboration.CollaborationUtils;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// BrainGetThreadMessages(threadId=["..."], limit=[20], refresh=[true]);
public class BrainGetThreadMessagesReactor extends AbstractCollaborationReactor {

	private static final String THREAD_ID = "threadId";
	private static final String CONVERSATION_ID = "conversationId";
	private static final String LIMIT = "limit";
	private static final String REFRESH = "refresh";

	public BrainGetThreadMessagesReactor() {
		if (CollaborationUtils.brainEnabled()) {
			this.keysToGet = new String[] { THREAD_ID, LIMIT, "includeDisplayBody", "cursor", "includeAttachments",
					REFRESH };
			this.keyRequired = new int[] { 1, 0, 0, 0, 0, 0 };
		} else {
			this.keysToGet = new String[] { THREAD_ID, CONVERSATION_ID, LIMIT, "includeDisplayBody", "cursor",
					"includeAttachments" };
			this.keyRequired = new int[] { 0, 0, 0, 0, 0, 0 };
		}
	}

	@Override
	public NounMetadata execute() {
		User user = getUser();
		String threadId = getString(THREAD_ID);
		if ((threadId == null || threadId.isBlank()) && !CollaborationUtils.brainEnabled()) {
			threadId = getString(CONVERSATION_ID);
		}
		if (threadId == null || threadId.isBlank()) {
			throw new IllegalArgumentException(
					CollaborationUtils.brainEnabled() ? "Must pass a threadId" : "Must pass a conversationId or threadId");
		}
		if (CollaborationUtils.brainEnabled() && Boolean.parseBoolean(getString(REFRESH))) {
			BrainThreadBrief.pullBeforeRead(user);
		}
		return mapResult(BrainThreadMessages.read(user, threadId, getIntFromKeyOrCurRow(LIMIT),
				Boolean.parseBoolean(getString("includeDisplayBody")), getString("cursor"),
				Boolean.parseBoolean(getString("includeAttachments"))));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		if (!CollaborationUtils.brainEnabled()) {
			return super.getReactorDefinition().description(
					"Reads an email conversation's messages live from Microsoft 365 as clean text; keep-out rules, "
							+ "drafts, and skipped folders are filtered out. Returns each message's emailRef (for "
							+ "ComposeEmail/ShowItem) and attachment metadata. Accepts conversationId or threadId.")
					.key(THREAD_ID, "Conversation id (conversationId) or admitted threadId from SearchMail")
					.key(CONVERSATION_ID, "Optional alias for threadId: Graph conversationId from SearchMail")
					.key(LIMIT, "Most recent N messages, default 20, at most 100")
					.key("includeDisplayBody",
							"Include bounded source display bodies after keep-out rules pass; defaults to false.")
					.key("cursor", "Opaque continuation from the previous page, scoped to this conversation.")
					.key("includeAttachments",
							"List each email's attachments by name and id, without their bytes; defaults to false.");
		}
		return super.getReactorDefinition().description(
				"Reads a Brain thread's latest messages as clean text, fetched live; never-ingest senders are left out. "
						+ "In the owner's assistant chat, pass the chosen email's emailRef to ComposeEmail for replies or forwards. "
						+ "Delegation rooms must use selected or an exact native email id included in their context.")
				.key(THREAD_ID, "Thread id").key(LIMIT, "Most recent N messages, default 20, at most 100")
				.key("includeDisplayBody",
						"Include bounded source display bodies only after access and ingestion rules pass; defaults to false.")
				.key("cursor", "Opaque continuation from the previous page, scoped to this thread.")
				.key("includeAttachments",
						"List each email's attachments by name and id, without their bytes; defaults to false.")
				.key(REFRESH,
						"true first reads the mailbox for mail Brain does not hold yet (at most every 25 seconds); "
								+ "defaults to false.");
	}
}
