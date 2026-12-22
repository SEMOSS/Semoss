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

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import prerna.auth.User;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils.StoredRoom;
import prerna.engine.impl.model.message.RoomTranscript;
import prerna.engine.impl.model.message.RoomTranscript.Transcript;
import prerna.engine.impl.model.message.RoomTranscript.Turn;
import prerna.engine.impl.model.message.RoomTranscript.Window;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.room.fs.AbstractRoomAssetsReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * ReadRoomMessages(roomId=["..."], at=["<messageId>"]); reads part of another of
 * the user's chats as cleaned, numbered turns, sized to a character budget, or
 * saves the whole cleaned chat as a file in the room this runs in.
 */
public class ReadRoomMessagesReactor extends AbstractReactor {

	private static final String AT = "at";
	private static final String TURN = "turn";
	private static final String BEFORE = "before";
	private static final String AFTER = "after";
	private static final String MAX_CHARS = "maxChars";
	private static final String TO_FILE = "toFile";
	private static final int DEFAULT_BEFORE = 2;
	private static final int DEFAULT_AFTER = 6;
	// read with no pointer: the last turns
	private static final int DEFAULT_LAST = 8;
	private static final int DEFAULT_MAX_CHARS = 8000;
	private static final int MAX_MAX_CHARS = 16000;
	private static final int MIN_MAX_CHARS = 500;
	private static final String FILE_FOLDER = "chat-history";
	private static final Pattern SAFE_NAME = Pattern.compile("[A-Za-z0-9_-]{1,128}");

	public ReadRoomMessagesReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ROOM_ID.getKey(), AT, TURN, BEFORE, AFTER, MAX_CHARS, TO_FILE };
		this.keyRequired = new int[] { 1, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();
		String roomId = this.keyValue.get(ReactorKeysEnum.ROOM_ID.getKey());
		if (roomId == null || roomId.isBlank()) {
			throw new IllegalArgumentException("Pass the roomId of the chat to read");
		}
		roomId = roomId.trim();
		StoredRoom room = ModelInferenceLogsUtils.readOwnedRoom(user, roomId);
		if (room == null) {
			throw new IllegalArgumentException(
					"Room " + roomId + " does not exist, is not active, or the user is not its owner");
		}
		Transcript transcript = RoomTranscript.fromJson(room.messages());
		String name = RoomMessageResults.readableName(room.name());

		Map<String, Object> result = new LinkedHashMap<>();
		result.put("source", RoomMessageResults.SOURCE);
		result.put("roomId", room.roomId());
		result.put("name", name);
		result.put("turns", transcript.size());
		result.put("omitted", Map.of("toolResults", transcript.toolResults(), "thinking", transcript.thinking(),
				"media", transcript.media()));
		if (Boolean.parseBoolean(String.valueOf(this.keyValue.get(TO_FILE)))) {
			result.put("path", saveToFile(user, room.roomId(), name, transcript));
			result.put("outline", RoomTranscript.outline(transcript));
			return new NounMetadata(result, PixelDataType.MAP, PixelOperationType.OPERATION);
		}

		int last = transcript.size() - 1;
		int center = last;
		int before = RoomMessageResults.intValue(this.keyValue.get(BEFORE), BEFORE, DEFAULT_BEFORE, 0, 50);
		int after = RoomMessageResults.intValue(this.keyValue.get(AFTER), AFTER, DEFAULT_AFTER, 0, 50);
		String at = this.keyValue.get(AT);
		String turn = this.keyValue.get(TURN);
		if (at != null && !at.isBlank()) {
			center = transcript.indexOf(at.trim());
			if (center < 0) {
				throw new IllegalArgumentException("Message " + at + " is not in this chat's visible conversation");
			}
		} else if (turn != null && !turn.isBlank()) {
			center = RoomMessageResults.intValue(turn, TURN, 1, 1, Integer.MAX_VALUE) - 1;
			if (center > last) {
				throw new IllegalArgumentException("This chat has " + transcript.size() + " turns, not " + turn);
			}
		} else if (this.keyValue.get(BEFORE) == null) {
			// no pointer: the end of the chat
			before = DEFAULT_LAST - 1;
			after = 0;
		}
		int maxChars = RoomMessageResults.intValue(this.keyValue.get(MAX_CHARS), MAX_CHARS, DEFAULT_MAX_CHARS,
				MIN_MAX_CHARS, MAX_MAX_CHARS);
		Window window = RoomTranscript.window(transcript, center, before, after, maxChars, RoomTranscript.TURN_CHARS);
		List<Map<String, Object>> messages = new ArrayList<>();
		for (Turn kept : window.turns()) {
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("turn", kept.number());
			entry.put("at", kept.messageId());
			entry.put("role", kept.role());
			entry.put("time", kept.time());
			entry.put("text", kept.text());
			messages.add(entry);
		}
		result.put("from", window.from());
		result.put("to", window.to());
		result.put("messages", messages);
		result.put("prev", window.prev());
		result.put("next", window.next());
		return new NounMetadata(result, PixelDataType.MAP, PixelOperationType.OPERATION);
	}

	// the whole cleaned chat, written into the room this call runs in, so file tools can page it
	private String saveToFile(User user, String roomId, String name, Transcript transcript) {
		String target = this.insight == null ? null : this.insight.getRoomId();
		if (target == null || target.isBlank()) {
			throw new IllegalArgumentException("toFile writes into the chat this runs in, and this call has none");
		}
		if (!SAFE_NAME.matcher(roomId).matches()) {
			throw new IllegalArgumentException("Room id " + roomId + " cannot be used as a file name");
		}
		String folder = AbstractRoomAssetsReactor.roomFolder(user, target);
		String relative = FILE_FOLDER + "/" + roomId + ".md";
		File file = new File(folder, relative);
		try {
			Files.createDirectories(file.getParentFile().toPath());
			// re-reading a chat replaces its file rather than adding copies
			Files.writeString(file.toPath(), RoomTranscript.toText(name, transcript), StandardCharsets.UTF_8);
		} catch (IOException e) {
			throw new IllegalStateException("Could not save the chat as a file", e);
		}
		ClusterUtil.pushRoomAsync(target);
		return relative;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Read part of another of the signed in user's chats as numbered turns of their words and the assistant's "
						+ "replies; tool calls show as one line each and tool results, thinking and media are left out. "
						+ "Point at a turn with at (a message id from SearchRoomTranscripts) or turn; with neither it reads "
						+ "the last turns. Turns come back nearest first until maxChars, and a long turn is cut with a "
						+ "note saying how to read it alone; prev and next name the turns either side. For a long chat, "
						+ "toFile=true saves all of it as chat-history/<roomId>.md in the chat this runs in and returns "
						+ "the path and an outline, to read or search with file tools instead.")
				.key(ReactorKeysEnum.ROOM_ID, "The chat to read: a roomId the signed in user owns")
				.key(AT, "Optional. A message id (at) from SearchRoomTranscripts; the turn holding it is the center")
				.key(TURN, key -> key.type(Integer.class).description("Optional. A turn number to center on, from 1"))
				.key(BEFORE, key -> key.type(Integer.class).description("Turns before the center, 2 by default"))
				.key(AFTER, key -> key.type(Integer.class).description("Turns after the center, 6 by default"))
				.key(MAX_CHARS,
						key -> key.type(Integer.class)
								.description("Most characters of turn text to return, 8000 by default, 16000 at most"))
				.key(TO_FILE,
						key -> key.type(Boolean.class).description(
								"Save the whole cleaned chat as a file in this chat's folder instead; false by default"))
				.output(Map.class, "source, roomId, name, turns, omitted, and either from, to, messages (turn, at, role, "
						+ "time, text), prev and next, or with toFile a path and an outline");
	}
}
