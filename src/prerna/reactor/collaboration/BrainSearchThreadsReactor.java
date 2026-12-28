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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.collaboration.BrainThreadFinder;
import prerna.collaboration.BrainTopicBrief;
import prerna.collaboration.CollaborationUtils;
import prerna.collaboration.LiveMailService;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;

// BrainSearchThreads(topic=["Air Force AIMES"], query=["renewal pricing"], person=["priya"], from=["2026-09-01"], to=["2026-10-05"], limit=[10]);
public class BrainSearchThreadsReactor extends AbstractCollaborationReactor {

	private static final Logger classLogger = LogManager.getLogger(BrainSearchThreadsReactor.class);

	private static final String TOPIC_ID = "topicId";
	private static final String TOPIC = "topic";
	private static final String QUERY = "query";
	private static final String PERSON = "person";
	private static final String SENDER = "sender";
	private static final String FROM = "from";
	private static final String TO = "to";
	private static final String FOLDER = "folder";
	private static final String UNREAD_ONLY = "unreadOnly";
	private static final String FOCUSED_ONLY = "focusedOnly";
	private static final String LIMIT = "limit";
	private static final String ALL_TOPICS = "allTopics";

	public BrainSearchThreadsReactor() {
		if (CollaborationUtils.brainEnabled()) {
			this.keysToGet = new String[] { TOPIC_ID, TOPIC, QUERY, PERSON, FROM, TO, LIMIT, ALL_TOPICS };
			this.keyRequired = new int[] { 0, 0, 0, 0, 0, 0, 0, 0 };
		} else {
			this.keysToGet = new String[] { QUERY, PERSON, SENDER, FROM, TO, FOLDER, UNREAD_ONLY, FOCUSED_ONLY, LIMIT };
			this.keyRequired = new int[] { 0, 0, 0, 0, 0, 0, 0, 0, 0 };
		}
	}

	@Override
	public NounMetadata execute() {
		User user = getUser();
		if (!CollaborationUtils.brainEnabled()) {
			return mapResult(LiveMailService.search(user, getString(QUERY), getString(PERSON), getString(SENDER),
					getString(FROM), getString(TO), getString(FOLDER), getBoolean(UNREAD_ONLY), getBoolean(FOCUSED_ONLY),
					getIntFromKeyOrCurRow(LIMIT)));
		}
		String topicId = getString(TOPIC_ID);
		String topic = getString(TOPIC);
		// a topic limits the search to the threads in it
		if ((topicId != null && !topicId.isBlank()) || (topic != null && !topic.isBlank())) {
			return mapResult(BrainThreadFinder.searchTopic(user, topicId, topic, getString(QUERY), getString(PERSON),
					getString(FROM), getString(TO), getIntFromKeyOrCurRow(LIMIT)));
		}
		// in a chat about topics the search stays in them, unless the assistant asks for everything
		if (!Boolean.TRUE.equals(getBoolean(ALL_TOPICS))) {
			List<String> chatTopics = chatTopics(user);
			if (!chatTopics.isEmpty()) {
				Map<String, Object> result = BrainThreadFinder.searchTopics(user, chatTopics, getString(QUERY),
						getString(PERSON), getString(FROM), getString(TO), getIntFromKeyOrCurRow(LIMIT));
				result = new LinkedHashMap<>(result);
				result.put("scope", "this chat's topics; pass allTopics to search all of the owner's mail");
				return mapResult(result);
			}
		}
		Map<String, Object> all = new LinkedHashMap<>(BrainThreadFinder.searchAll(user, getString(QUERY),
				getString(PERSON), getString(FROM), getString(TO), getIntFromKeyOrCurRow(LIMIT)));
		all.put("scope", "all of the owner's mail");
		return mapResult(all);
	}

	// the topics of the chat this runs in; none outside an owner's chat, or when the chat has no topic yet
	private List<String> chatTopics(User user) {
		String roomId = this.insight.getRoomId();
		if (roomId == null) {
			return List.of();
		}
		try {
			return BrainTopicBrief.chatTopics(user, roomId);
		} catch (SemossPixelException e) {
			throw e;
		} catch (RuntimeException e) {
			// without the chat's topics this becomes a search of all mail, so the failure must not go unseen
			classLogger.warn("The topics of chat {} could not be read, so the search covers all mail", roomId, e);
			return List.of();
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		if (!CollaborationUtils.brainEnabled()) {
			return super.getReactorDefinition().description(
					"Searches the owner's Microsoft 365 mail live (subject, body, and participants; sender limits to who sent it) or lists recent "
							+ "messages by folder, date, unread status, or Focused Inbox, grouped by conversationId, newest "
							+ "first. Applies the owner's keep-out rules and excludes drafts, Deleted Items, and Junk. "
							+ "Read a conversation with ReadThread using its conversationId (or threadId).")
					.key(QUERY, "Optional. Names or key words to search across subject, body, and sender (not long prose)")
					.key(PERSON,
							"Optional. Only conversations with a sender or recipient (To/Cc) whose name, email, or domain (e.g. 'example.com') matches. "
									+ "A lone letter or 'q.' matches an initial. To limit to who sent the mail, use sender instead")
					.key(SENDER,
							"Optional. Only messages sent BY this person (the from field, never recipients): name, email, or "
									+ "domain; every word must match, a lone letter or 'q.' matches an initial (e.g. 'alex q.'). "
									+ "Use for 'mail from X'; use person for 'mail with X' or 'to X'")
					.key(FROM, "Optional. Only messages received on or after this date (YYYY-MM-DD)")
					.key(TO, "Optional. Only messages received on or before this date (YYYY-MM-DD)")
					.key(FOLDER, "Optional. Folder name or id (e.g. inbox, sentitems, archive, or 'all')")
					.key(UNREAD_ONLY, key -> key.type(Boolean.class).description("true to return only unread mail"))
					.key(FOCUSED_ONLY,
							key -> key.type(Boolean.class).description("true to return only Focused Inbox mail"))
					.key(LIMIT, "Max conversations to return, default 10, at most 25");
		}
		return super.getReactorDefinition().description(
				"Finds threads in the owner's Brain by words in the subject, summary, or people, by person, or by date, "
						+ "newest first; each result names its topics. Pass a topic to look only inside it, and with nothing "
						+ "else it lists that topic's newest threads. Inside a topic it also searches the message text "
						+ "for the key words, and a match shows the passage where they were found and who wrote it; that is "
						+ "not a verified answer, so read the thread before stating a fact from it. In a chat that has topics it "
						+ "looks inside them unless allTopics is set. With no topic it searches all of the owner's threads, message text included, so a name or phrase can be searched without knowing its topic. Read a match with BrainGetThreadMessages. Never-ingest and "
						+ "muted content is left out")
				.key(TOPIC_ID, "Only threads in this topic, by id from ListTopics")
				.key(TOPIC, "Only threads in this topic, by name, when the id is not known; must match one topic")
				.key(QUERY, "Optional. The names and key words to find, not a long sentence; they are matched against the "
						+ "thread subject, summary, and people, and against the message text")
				.key(PERSON, "Only threads with a person whose name or email contains every word of this, in any order")
				.key(FROM, "Only threads with a message on or after this date (YYYY-MM-DD)")
				.key(TO, "Only threads with a message on or before this date (YYYY-MM-DD)")
				.key(LIMIT, "Best N threads, default 10, at most 25")
				.key(ALL_TOPICS, key -> key.type(Boolean.class).description(
						"true to search all of the owner's threads even though this chat has topics"));
	}
}
