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
package prerna.reactor.room;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.collaboration.CollaborationUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils.StoredRoom;
import prerna.engine.impl.model.message.RoomTranscript;
import prerna.engine.impl.model.message.RoomTranscript.Hit;
import prerna.engine.impl.model.message.RoomTranscript.Transcript;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Implements {@code SearchRoomTranscripts}, which backs the Collaboration
 * assistant's {@code SearchPastChats} tool. It finds candidate rooms in SQL,
 * then parses their active transcripts to verify matches in the room name or
 * visible conversation text. Transcript matching excludes system prompts,
 * thinking and tool payloads. It returns a cursor-paginated result with snippets
 * and turn or message IDs for {@link ReadRoomMessagesReactor}.
 *
 * @see prerna.engine.impl.model.inferencetracking.reactors.SearchRoomMessagesReactor
 *      for the palette's SQL-only room lookup
 */
public class SearchRoomTranscriptsReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(SearchRoomTranscriptsReactor.class);

	private static final String MODE = "mode";
	private static final String SINCE = "since";
	private static final String CURSOR = "cursor";
	private static final int DEFAULT_LIMIT = 5;
	private static final int MAX_LIMIT = 10;
	private static final int HITS_PER_ROOM = 3;
	// the database pass is coarse, so a page checks at most this many rooms' text
	private static final int CANDIDATES = 60;
	private static final int MAX_CHECKED = 25;
	private static final long MAX_CHECKED_CHARS = 40L * 1024 * 1024;
	private static final long MAX_MILLIS = 4000;

	public SearchRoomTranscriptsReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.SEARCH.getKey(), MODE, SINCE, ReactorKeysEnum.LIMIT.getKey(),
				CURSOR };
		this.keyRequired = new int[] { 1, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();
		List<String> terms = RoomTranscript.terms(this.keyValue.get(ReactorKeysEnum.SEARCH.getKey()));
		if (terms.isEmpty()) {
			throw new IllegalArgumentException("Pass the words to look for in search");
		}
		String projectId = CollaborationUtils.projectIdForMode(this.keyValue.get(MODE));
		boolean collaboration = CollaborationUtils.COLLABORATION_PROJECT_ID.equals(projectId);
		Timestamp since = RoomMessageResults.parseSince(this.keyValue.get(SINCE));
		int limit = RoomMessageResults.intValue(this.keyValue.get(ReactorKeysEnum.LIMIT.getKey()), "limit",
				DEFAULT_LIMIT, 1, MAX_LIMIT);
		String cursor = this.keyValue.get(CURSOR);
		Map.Entry<Long, String> after = RoomTranscript.readCursor(cursor);
		if (cursor != null && !cursor.isBlank() && after == null) {
			throw new IllegalArgumentException("cursor is not one this search returned");
		}
		// the chat asking is never one of its own results
		String current = this.insight == null ? null : this.insight.getRoomId();

		List<StoredRoom> candidates = ModelInferenceLogsUtils.roomMessageCandidates(user, projectId, current, since,
				RoomTranscript.narrowestTerm(terms), after == null ? null : new Timestamp(after.getKey()),
				after == null ? null : after.getValue(), CANDIDATES);

		List<Map<String, Object>> rooms = new ArrayList<>();
		long started = System.currentTimeMillis();
		long checkedChars = 0;
		int checked = 0;
		StoredRoom last = null;
		boolean stopped = false;
		for (StoredRoom candidate : candidates) {
			if (rooms.size() >= limit || checked >= MAX_CHECKED || checkedChars >= MAX_CHECKED_CHARS
					|| System.currentTimeMillis() - started > MAX_MILLIS) {
				stopped = true;
				break;
			}
			last = candidate;
			if (collaboration && !CollaborationUtils.isSearchableChat(candidate.options())) {
				continue;
			}
			StoredRoom room = ModelInferenceLogsUtils.readOwnedRoom(user, candidate.roomId());
			if (room == null || room.messages() == null) {
				continue;
			}
			checked++;
			checkedChars += room.messages().length();
			Transcript transcript;
			try {
				transcript = RoomTranscript.fromJson(room.messages());
			} catch (RuntimeException e) {
				classLogger.warn("Could not read the messages of room {}", room.roomId(), e);
				continue;
			}
			String name = RoomMessageResults.readableName(room.name());
			if (!RoomTranscript.matchesAll(transcript, name, terms)) {
				continue;
			}
			List<Map<String, Object>> hits = new ArrayList<>();
			for (Hit hit : RoomTranscript.hits(transcript, terms, HITS_PER_ROOM)) {
				Map<String, Object> entry = new LinkedHashMap<>();
				entry.put("turn", hit.turn());
				entry.put("at", hit.messageId());
				entry.put("role", hit.role());
				entry.put("snippet", hit.snippet());
				hits.add(entry);
			}
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("roomId", room.roomId());
			entry.put("name", name);
			entry.put("updated", RoomMessageResults.time(room.updated()));
			entry.put("turns", transcript.size());
			entry.put("hits", hits);
			rooms.add(entry);
		}
		boolean more = stopped || candidates.size() == CANDIDATES;

		Map<String, Object> result = new LinkedHashMap<>();
		result.put("source", RoomMessageResults.SOURCE);
		result.put("rooms", rooms);
		result.put("checked", checked);
		result.put("more", more);
		if (more && last != null && last.updated() != null) {
			result.put("next", RoomTranscript.cursor(last.updated().getTime(), last.roomId()));
		}
		return new NounMetadata(result, PixelDataType.MAP, PixelOperationType.OPERATION);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Search the signed in user's other chats for what was said in them: their own words and the assistant's "
						+ "replies, not system prompts, thinking or tool results. Every word must appear in a chat (or its "
						+ "name) for it to match; a quoted phrase is matched whole. Each match gives the chat's roomId and "
						+ "up to 3 hits, each a short snippet with its turn number and message id (at); open one with "
						+ "ReadRoomMessages. The chat this runs in is left out. Results are newest activity first; when "
						+ "more is true, pass next as cursor for the next page.")
				.key(ReactorKeysEnum.SEARCH,
						"Words to find, for example budget review; put a phrase in double quotes to match it whole")
				.key(MODE, "Optional. collaboration searches Collaboration chats; left out, playground chats")
				.key(SINCE, "Optional. Only chats active on or after this date, for example 2026-12-01")
				.key(ReactorKeysEnum.LIMIT,
						key -> key.type(Integer.class).description("How many chats to return, 5 by default, 10 at most"))
				.key(CURSOR, "Optional. The next value of a previous call, to get its next page")
				.output(Map.class,
						"source, rooms (roomId, name, updated, turns, hits with turn, at, role, snippet), checked, more and, "
								+ "when more is true, next");
	}
}
