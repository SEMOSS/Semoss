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
package prerna.engine.impl.model.message;

import java.io.IOException;
import java.lang.reflect.Type;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.ExclusionStrategy;
import com.google.gson.FieldAttributes;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonSerializer;
import com.google.gson.ToNumberPolicy;
import com.google.gson.reflect.TypeToken;

import prerna.engine.api.IModelEngine;
import prerna.engine.impl.model.Room;
import prerna.om.Insight;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.agent.screenshot.AppScreenshotSettings;
import prerna.reactor.agent.screenshot.ScreenshotContextPolicy;
import prerna.util.Utility;

/**
 * Helper methods for message serialization/deserialization, legacy
 * compatibility shims, prompt conversion, and room-file media handling.
 */
public class MessageUtils {

	private static Logger classLogger = LogManager.getLogger(MessageUtils.class);

	private static final String TOOL_CONTENT_PLACEHOLDER = "[tool output pruned]";
	private static final String HIDDEN_MESSAGE_ACK = "Understood - I'll wait for your next instruction.";

	private static final ExclusionStrategy NO_ROOM_INSIGHT_SOCKET_EXCLUSION = new ExclusionStrategy() {
		@Override
		public boolean shouldSkipField(FieldAttributes f) {
			String fieldName = f.getName();
			if ("room".equals(fieldName) || "insight".equals(fieldName)) {
				return true;
			}
			Type declaredType = f.getDeclaredType();
			if (declaredType instanceof Class<?>) {
				Class<?> declaredClass = (Class<?>) declaredType;
				if (Room.class.isAssignableFrom(declaredClass) || Insight.class.isAssignableFrom(declaredClass)
						|| Socket.class.isAssignableFrom(declaredClass)) {
					return true;
				}
			}
			return false;
		}

		@Override
		public boolean shouldSkipClass(Class<?> clazz) {
			return Room.class.isAssignableFrom(clazz) || Insight.class.isAssignableFrom(clazz)
					|| Socket.class.isAssignableFrom(clazz);
		}
	};

	/*
	 * Messages are written by two Gson instances because they go to two readers.
	 * Both skip "room", "insight" and "socket", and write parts through
	 * MessagePartAdapter. Both preserve integers in tool argument maps so a
	 * model replaying a call sees the original 8000 instead of 8000.0.
	 *
	 * GSON_FOR_DB writes the record a room saves and reloads. - A file is saved as
	 * its fileLocation, relative to the room folder, so the record stays right when
	 * the room folder is pulled onto another server or the SEMOSS home moves. -
	 * Media bytes (base64Data) are never saved. A reloaded message reads them again
	 * from its room file, and media held only in memory is not kept. - Each message
	 * keeps its paramMap.
	 *
	 * GSON_FOR_PY writes the history for one model call, read by the model engine's
	 * Python on this server. - A file in the room folder goes as filePath: its
	 * absolute path, checked to stay inside the room folder (MEDIA_FOR_PY), with
	 * its size in bytes in fileSize for the usage limit estimate. Python reads the
	 * file. Media held only in memory has no file, so it goes as base64Data. -
	 * paramMap is left out. The call's own parameters reach Python as the call's
	 * keyword arguments. - toJsonArrayWithImageData then rewrites tool outputs:
	 * image references become filePath blocks, and a filePath or fileSize Java did
	 * not write is removed.
	 *
	 * One Gson cannot serve both. An absolute path saved with a message breaks when
	 * the room folder moves, and would later be read as if Java had just checked
	 * it. A relative path means nothing to Python, which does not know the room
	 * folder.
	 */
	private static final Gson GSON_FOR_DB = new GsonBuilder().disableHtmlEscaping()
			.setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE)
			.registerTypeAdapter(MessagePart.class, new MessagePartAdapter())
			.addSerializationExclusionStrategy(NO_ROOM_INSIGHT_SOCKET_EXCLUSION)
			.addSerializationExclusionStrategy(new ExclusionStrategy() {
				@Override
				public boolean shouldSkipField(FieldAttributes f) {
					return "base64Data".equals(f.getName());
				}

				@Override
				public boolean shouldSkipClass(Class<?> clazz) {
					return false;
				}
			}).create();

	// The keys of a file Python reads, in media and in tool output blocks: its
	// checked absolute path, and its size in bytes, which the usage limit estimate
	// (ModelUsageRequest) counts the file from
	static final String FILE_PATH = "filePath";
	static final String FILE_SIZE = "fileSize";

	// Media fields as Gson writes them by default
	private static final Gson MEDIA_GSON = new GsonBuilder().disableHtmlEscaping().create();

	/**
	 * Writes media for Python: media with a file in its room folder goes as that
	 * file's checked absolute path in filePath, for Python to read, with its size
	 * in fileSize, and media held only in memory goes as its base64Data.
	 */
	private static final JsonSerializer<MessageInputMedia> MEDIA_FOR_PY = (media, type, context) -> {
		Path file = media.findRoomFile();
		if (file == null) {
			// loads base64Data when it is not held yet
			media.getBase64Data();
		}
		JsonObject serialized = MEDIA_GSON.toJsonTree(media).getAsJsonObject();
		if (file != null) {
			serialized.remove("base64Data");
			addFileReference(serialized, file);
		}
		return serialized;
	};

	// For one model call's history; see the comment above GSON_FOR_DB
	private static final Gson GSON_FOR_PY = new GsonBuilder().disableHtmlEscaping()
			.setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE)
			.registerTypeAdapter(MessagePart.class, new MessagePartAdapter())
			.registerTypeAdapter(MessageInputMedia.class, MEDIA_FOR_PY)
			.addSerializationExclusionStrategy(NO_ROOM_INSIGHT_SOCKET_EXCLUSION)
			.addSerializationExclusionStrategy(new ExclusionStrategy() {
				@Override
				public boolean shouldSkipField(FieldAttributes f) {
					return "paramMap".equals(f.getName());
				}

				@Override
				public boolean shouldSkipClass(Class<?> clazz) {
					return false;
				}
			}).create();

	private static final Type MAP_TYPE = new TypeToken<Map<String, Object>>() {
	}.getType();

	// ---- Serialization/Deserialization ----

	/**
	 * Builds a response message from caller-supplied THINKING and TEXT parts in
	 * their original order.
	 *
	 * @param responseParts serialized message parts supplied by a client
	 * @return response containing every usable part, or an empty response
	 */
	public static ResponseMessage buildResponseMessageFromParts(List<Map<String, Object>> responseParts) {
		ResponseMessage.Builder builder = ResponseMessage.builder();
		if (responseParts != null) {
			for (Map<String, Object> part : responseParts) {
				if (part == null) {
					continue;
				}
				Object typeObj = part.get("type");
				String type = typeObj != null ? typeObj.toString() : null;
				if ("THINKING".equals(type)) {
					Object thinkingObj = part.get("thinking");
					String thinking = thinkingObj != null ? thinkingObj.toString() : null;
					if (thinking != null && !thinking.isEmpty()) {
						builder.withThinking(thinking);
					}
				} else if ("TEXT".equals(type)) {
					Object textObj = part.get("text");
					String text = textObj != null ? textObj.toString() : null;
					if (text != null && !text.isEmpty()) {
						builder.withText(text);
					}
				}
			}
		}
		return builder.build();
	}

	/**
	 * Appends a hidden user note and platform acknowledgement to a room. The caller
	 * is responsible for holding the room mutation lock and persisting.
	 *
	 * @param room           target room
	 * @param modelEngine    model associated with the hidden input
	 * @param hiddenMessage  hidden user-side note
	 * @param hiddenParentId parent response id
	 * @param extrasOut      optional collection receiving the appended pair
	 */
	public static void appendHiddenPair(Room room, IModelEngine modelEngine, String hiddenMessage,
			String hiddenParentId, List<AbstractMessage> extrasOut) {
		InputMessage hiddenUserNote = InputMessage.builder(room).withText(hiddenMessage)
				.withModelType(modelEngine.getModelType()).build();
		hiddenUserNote.setPlatformGenerated(true);
		hiddenUserNote.setVisible(false);
		hiddenUserNote.setParentMessageId(hiddenParentId);

		ResponseMessage hiddenAck = ResponseMessage.text(HIDDEN_MESSAGE_ACK);
		hiddenAck.setPlatformGenerated(true);
		hiddenAck.setVisible(false);
		hiddenAck.setParentMessageId(hiddenUserNote.getMessageId());

		room.getMessages().add(hiddenUserNote);
		room.getMessages().add(hiddenAck);
		if (extrasOut != null) {
			extrasOut.add(hiddenUserNote);
			extrasOut.add(hiddenAck);
		}
	}

	/**
	 * Normalize a tool-call `arguments` value into something the Python side can
	 * deserialize without double-escaping. The provider wire format delivers
	 * arguments as a JSON-encoded string; if we leave that string in place, Gson
	 * escapes the inner quotes a second time and json.loads on the Python side
	 * chokes on payloads with shell escapes, code edits, newlines, etc. Parsing to
	 * a Map here means args ride as a dict alongside every other field. On parse
	 * failure we return the raw string so the downstream builder can still forward
	 * it verbatim.
	 */
	private static Object toolArgumentsForPy(Object argsRaw) {
		if (argsRaw == null) {
			return new HashMap<>();
		}
		if (!(argsRaw instanceof String)) {
			// some providers deliver a structured object already; re-serialize so
			// the shape matches the string-input path
			return GSON_FOR_PY.toJson(argsRaw);
		}
		try {
			Map<String, Object> map = GSON_FOR_PY.fromJson((String) argsRaw, MAP_TYPE);
			return map != null ? map : argsRaw;
		} catch (Exception e) {
			return argsRaw;
		}
	}

	/**
	 * Converts a JSON object string to a Map<String, Object>
	 *
	 * @param json The JSON string (must be a JSON object: { ... })
	 * @return The parsed map representation
	 * @throws IllegalArgumentException if the input is null/blank or not a JSON
	 *                                  object
	 */
	public static Map<String, Object> jsonToMapForPixelReturn(String json) {
		if (json == null || json.trim().isEmpty() || !json.trim().startsWith("{")) {
			throw new IllegalArgumentException("Input must be a valid JSON object string.");
		}
		Map<String, Object> result = GSON_FOR_DB.fromJson(json, new TypeToken<Map<String, Object>>() {
		}.getType());
		result.remove(GoogleInteractionsState.KEY);
		return result;
	}

	/**
	 * Removes system prompt metadata from a serialized message map before returning
	 * it to client-facing playground APIs.
	 *
	 * @param messageMap serialized message map
	 * @return the same map instance, sanitized for response use
	 */
	public static Map<String, Object> removeSystemPromptFromMessageMap(Map<String, Object> messageMap) {
		if (messageMap == null) {
			return null;
		}
		messageMap.remove("systemPrompt");
		messageMap.remove("system_prompt");
		messageMap.remove(GoogleInteractionsState.KEY);

		Object partsObj = messageMap.get("parts");
		if (partsObj instanceof List<?>) {
			((List<?>) partsObj).removeIf(MessageUtils::isSystemMessagePart);
		}

		return messageMap;
	}

	private static boolean isSystemMessagePart(Object partObj) {
		if (!(partObj instanceof Map<?, ?>)) {
			return false;
		}
		Object typeObj = ((Map<?, ?>) partObj).get("type");
		return typeObj != null && MessagePartType.SYSTEM.name().equalsIgnoreCase(typeObj.toString());
	}

	/**
	 * Deserializes a single message JSON payload into either {@link InputMessage}
	 * or {@link ResponseMessage}, using schema discriminators and legacy fallbacks.
	 *
	 * @param json message JSON string
	 * @param room room context used during post-load normalization
	 * @return deserialized message, or {@code null} when deserialization yields no
	 *         message
	 */
	public static AbstractMessage fromJson(String json, Room room) {
		JsonObject jsonObj = JsonParser.parseString(json).getAsJsonObject();

		// Prefer explicit discriminator first (new format), then legacy type prefix.
		MessageIO io = null;
		if (jsonObj.has("io") && !jsonObj.get("io").isJsonNull()) {
			try {
				io = MessageIO.valueOf(jsonObj.get("io").getAsString());
			} catch (IllegalArgumentException ignore) {
				io = null;
			}
		}

		String rawType = null;
		if (io == null && jsonObj.has("type") && !jsonObj.get("type").isJsonNull()) {
			rawType = jsonObj.get("type").getAsString();
			if (rawType != null) {
				rawType = rawType.trim();
			}
		}

		boolean isResponse = false;
		if (io != null) {
			isResponse = (io == MessageIO.OUTPUT);
		} else if (rawType != null) {
			isResponse = rawType.startsWith("RESPONSE_");
		} else if (jsonObj.has("parts") && jsonObj.get("parts").isJsonArray()) {
			// Minimal parts-only inference: tool calls / thinking belong to assistant
			// outputs,
			// tool results / system prompt belong to user inputs.
			for (JsonElement p : jsonObj.getAsJsonArray("parts")) {
				if (p == null || !p.isJsonObject()) {
					continue;
				}
				JsonObject partObj = p.getAsJsonObject();
				if (!partObj.has("type") || partObj.get("type").isJsonNull()) {
					continue;
				}
				String partType = partObj.get("type").getAsString();
				if ("TOOL_CALL".equals(partType) || "THINKING".equals(partType)) {
					isResponse = true;
					break;
				}
				if ("TOOL_RESULT".equals(partType) || "SYSTEM".equals(partType)) {
					isResponse = false;
					break;
				}
			}
		} else {
			// Legacy fallback
			isResponse = jsonObj.has("content") || jsonObj.has("thinking") || jsonObj.has("tool_responses");
		}

		AbstractMessage message = isResponse ? GSON_FOR_DB.fromJson(json, ResponseMessage.class)
				: GSON_FOR_DB.fromJson(json, InputMessage.class);

		if (message != null) {
			message.normalizeAfterLoad(room);
		}
		return message;
	}

	/**
	 * Serializes a message for DB persistence using the DB-safe Gson profile.
	 *
	 * @param msg message to serialize
	 * @return serialized JSON
	 */
	public static String toJson(AbstractMessage msg) {
		if (msg != null) {
			msg.normalizeForWrite();
		}
		return GSON_FOR_DB.toJson(msg);
	}

	/**
	 * Serializes a message for Python/model execution payloads, including image
	 * base64 when available.
	 *
	 * @param msg message to serialize
	 * @return serialized JSON
	 */
	public static String toJsonWithImage(AbstractMessage msg) {
		if (msg != null) {
			msg.normalizeForWrite();
		}
		return GSON_FOR_PY.toJson(msg);
	}

	/**
	 * Deserializes a JSON array of messages without trimming unresolved tool-call
	 * state. Use this for room projection storage/hydration where a tool batch may
	 * be partially persisted while parallel tool executions are still completing.
	 *
	 * @param jsonArrayString message-array JSON
	 * @param room            room context used during message parsing
	 * @return ordered list of deserialized messages
	 */
	public static List<AbstractMessage> fromJsonArrayPreservingToolState(String jsonArrayString, Room room) {
		if (jsonArrayString == null || jsonArrayString.trim().isEmpty()) {
			return new ArrayList<>();
		}
		JsonArray array = JsonParser.parseString(jsonArrayString).getAsJsonArray();
		List<AbstractMessage> result = new ArrayList<>();
		for (JsonElement elem : array) {
			AbstractMessage message = fromJson(elem.toString(), room);
			if (message != null) {
				result.add(message);
			}
		}
		return result;
	}

	/**
	 * Truncate at the first ResponseMessage with a TOOL_CALL id that never gets a
	 * matching TOOL_RESULT. Providers reject unpaired tool_use, so this rewinds
	 * in-memory to the last clean turn boundary. Pure read-side; persisted JSON is
	 * untouched until the next normal turn rewrites it.
	 */
	public static List<AbstractMessage> sanitizeOrphanToolCalls(List<AbstractMessage> messages, Room room) {
		if (messages == null || messages.size() < 2) {
			return messages != null ? messages : new ArrayList<>();
		}
		// pass 1: collect (messageIndex, [callIds]) for every TOOL_CALL message, and
		// the full set of TOOL_RESULT ids
		List<int[]> toolCallSlots = new ArrayList<>();
		List<List<String>> toolCallIdsPerSlot = new ArrayList<>();
		java.util.Set<String> resultIdsSeen = new java.util.HashSet<>();
		for (int i = 0; i < messages.size(); i++) {
			AbstractMessage m = messages.get(i);
			if (m == null) {
				continue;
			}
			for (MessagePart part : m.getParts()) {
				if (part instanceof ToolCallMessagePart tcp) {
					Map<String, Object> tc = tcp.getToolCall();
					String id = tc != null ? asStringOrNull(tc.get("id")) : null;
					if (id != null && !id.isBlank()) {
						if (toolCallSlots.isEmpty() || toolCallSlots.get(toolCallSlots.size() - 1)[0] != i) {
							toolCallSlots.add(new int[] { i });
							toolCallIdsPerSlot.add(new ArrayList<>());
						}
						toolCallIdsPerSlot.get(toolCallIdsPerSlot.size() - 1).add(id);
					}
				} else if (part instanceof ToolResultMessagePart trp) {
					ToolResultPart tr = trp.getToolResult();
					String id = tr != null ? tr.getToolCallId() : null;
					if (id != null && !id.isBlank()) {
						resultIdsSeen.add(id);
					}
				}
			}
		}
		if (toolCallSlots.isEmpty()) {
			return messages;
		}

		// pass 2: first slot with any unanswered id is the truncation point
		int truncateAt = -1;
		List<String> orphanIds = null;
		for (int s = 0; s < toolCallSlots.size(); s++) {
			List<String> unmatched = null;
			for (String id : toolCallIdsPerSlot.get(s)) {
				if (!resultIdsSeen.contains(id)) {
					if (unmatched == null) {
						unmatched = new ArrayList<>();
					}
					unmatched.add(id);
				}
			}
			if (unmatched != null && !unmatched.isEmpty()) {
				truncateAt = toolCallSlots.get(s)[0];
				orphanIds = unmatched;
				break;
			}
		}
		if (truncateAt < 0) {
			return messages;
		}

		String roomId = room != null ? room.getId() : "<unknown>";
		classLogger.warn(
				"sanitizeOrphanToolCalls: room {} truncating {} message(s) at index {} -- unpaired tool_use ids: {}",
				roomId, (messages.size() - truncateAt), truncateAt, orphanIds);
		return new ArrayList<>(messages.subList(0, truncateAt));
	}

	// --- Core two serialization methods ---

	/**
	 * Serializes a list of messages for DB persistence (without inline base64 media
	 * payloads).
	 *
	 * @param msgs messages to serialize
	 * @return JSON array string; {@code "[]"} when empty
	 */
	public static String toJsonArray(List<AbstractMessage> msgs) {
		if (msgs == null || msgs.isEmpty()) {
			return "[]";
		}
		for (AbstractMessage msg : msgs) {
			if (msg != null) {
				msg.normalizeForWrite();
			}
		}
		return GSON_FOR_DB.toJson(msgs);
	}

	/**
	 * Builds the current branch history (root to latest message) and serializes it
	 * for model execution payloads.
	 *
	 * @param messages full room message list
	 * @return branch JSON including image data
	 */
	public static String getCurrentMessageHistory(List<AbstractMessage> messages) {
		return toJsonArrayWithImageData(getMessageBranchWithNewMessage(messages, null));
	}

	/**
	 * Serializes messages for Python/model execution. Media and tool output images
	 * with a file in the room folder go as the file's checked absolute path in
	 * filePath, which Python reads; media held only in memory goes as base64Data.
	 *
	 * @param msgs messages to serialize
	 * @return JSON array string; {@code "[]"} when empty
	 */
	public static String toJsonArrayWithImageData(List<AbstractMessage> msgs) {
		if (msgs == null || msgs.isEmpty()) {
			return "[]";
		}
		for (AbstractMessage msg : msgs) {
			if (msg != null) {
				msg.normalizeForWrite();
			}
		}
		JsonArray serializedMessages = GSON_FOR_PY.toJsonTree(msgs).getAsJsonArray();

		// Pass 1: every tool output, in order, with the screenshots among them
		List<ToolOutputRef> outputs = new ArrayList<>();
		int boundary = lastOrdinaryRequestIndex(msgs);
		String screenshotPrefix = AppScreenshotSettings.dirName() + "/";
		List<ScreenshotContextPolicy.Shot> shots = new ArrayList<>();
		for (int messageIndex = 0; messageIndex < msgs.size(); messageIndex++) {
			AbstractMessage message = msgs.get(messageIndex);
			// Every tool output is checked, with or without a room folder, so a filePath
			// written by a tool or a client never reaches Python
			String roomFolderPath = message == null ? null : message.getRoomFolderPath();
			if (!serializedMessages.get(messageIndex).isJsonObject()) {
				continue;
			}

			JsonObject serializedMessage = serializedMessages.get(messageIndex).getAsJsonObject();
			JsonElement partsElement = serializedMessage.get("parts");
			if (partsElement == null || !partsElement.isJsonArray()) {
				continue;
			}
			for (JsonElement partElement : partsElement.getAsJsonArray()) {
				if (!partElement.isJsonObject()) {
					continue;
				}
				JsonObject part = partElement.getAsJsonObject();
				JsonElement toolResultElement = part.get("toolResult");
				if (toolResultElement == null || !toolResultElement.isJsonObject()) {
					continue;
				}
				JsonObject toolResult = toolResultElement.getAsJsonObject();
				JsonElement outputElement = toolResult.get("output");
				if (outputElement == null || !outputElement.isJsonPrimitive()
						|| !outputElement.getAsJsonPrimitive().isString()) {
					continue;
				}
				String output = outputElement.getAsString();
				int shotIndex = -1;
				List<String> shotPaths = ScreenshotContextPolicy.screenshotPaths(output, screenshotPrefix);
				if (!shotPaths.isEmpty()) {
					shotIndex = shots.size();
					shots.add(new ScreenshotContextPolicy.Shot(messageIndex < boundary,
							filesSize(roomFolderPath, shotPaths)));
				}
				outputs.add(new ToolOutputRef(toolResult, output, roomFolderPath, shotIndex));
			}
		}

		// Which screenshots stay images; with none stored this is skipped entirely
		boolean[] visibleShots = shots.isEmpty() ? new boolean[0]
				: ScreenshotContextPolicy.visible(shots, AppScreenshotSettings.contextKeep(),
						AppScreenshotSettings.contextPruneBatch(), AppScreenshotSettings.contextKeepPrevious(),
						AppScreenshotSettings.contextMaxBytes());

		// Pass 2: rewrite each tool output for Python
		for (ToolOutputRef ref : outputs) {
			String output = ref.output();
			if (ref.shotIndex() >= 0 && !visibleShots[ref.shotIndex()]) {
				output = ScreenshotContextPolicy.withScreenshotsStubbed(output, screenshotPrefix);
			}
			String resolved = resolveToolOutputFileRefs(output, ref.roomFolderPath());
			if (!resolved.equals(ref.output())) {
				ref.toolResult().addProperty("output", resolved);
			}
		}
		return GSON_FOR_PY.toJson(serializedMessages);
	}

	/** A tool output being rewritten; {@code shotIndex} is its place among the screenshots, or -1. */
	private record ToolOutputRef(JsonObject toolResult, String output, String roomFolderPath, int shotIndex) {
	}

	/**
	 * The index of the latest ordinary request: text the person sent, not a tool
	 * result, not written by the platform and not a reflection prompt. Screenshots
	 * before it belong to earlier requests. Returns 0 when there is none, which
	 * makes every screenshot current.
	 */
	private static int lastOrdinaryRequestIndex(List<AbstractMessage> msgs) {
		for (int i = msgs.size() - 1; i >= 0; i--) {
			AbstractMessage message = msgs.get(i);
			if (message instanceof InputMessage && message.hasTextPart() && !message.hasToolResultPart()
					&& !message.isPlatformGenerated() && !"reflection_input".equals(message.getOrnament("agentRunRole"))) {
				return i;
			}
		}
		return 0;
	}

	/** The bytes the room files hold, 0 for any that cannot be read. */
	private static long filesSize(String roomFolderPath, List<String> relativePaths) {
		if (roomFolderPath == null) {
			return 0;
		}
		long total = 0;
		for (String relativePath : relativePaths) {
			try {
				total += Files.size(Utility.resolveContainedFile(roomFolderPath, relativePath));
			} catch (IOException | RuntimeException e) {
				// A missing file is sent as text later; it has no bytes to count
			}
		}
		return total;
	}

	/**
	 * Removes every filePath and fileSize from a message history a caller built,
	 * from its media and from the tool output envelopes in it, so Python reads only
	 * files Java resolved itself and the usage limit estimate counts only sizes
	 * Java wrote.
	 *
	 * @param messageJson the caller's message_json
	 * @return the history without file paths
	 * @throws IllegalArgumentException when the history is not a JSON array
	 */
	public static String removeFileReferences(String messageJson) {
		JsonArray messages;
		try {
			messages = JsonParser.parseString(messageJson).getAsJsonArray();
		} catch (RuntimeException e) {
			throw new IllegalArgumentException("message_json must be a JSON array of messages");
		}
		for (JsonElement messageElement : messages) {
			if (!messageElement.isJsonObject()) {
				continue;
			}
			JsonObject message = messageElement.getAsJsonObject();
			JsonElement mediaInputs = message.get("mediaInputs");
			if (mediaInputs != null && mediaInputs.isJsonArray()) {
				mediaInputs.getAsJsonArray().forEach(MessageUtils::removeFileReference);
			}
			JsonElement parts = message.get("parts");
			if (parts == null || !parts.isJsonArray()) {
				continue;
			}
			for (JsonElement partElement : parts.getAsJsonArray()) {
				if (!partElement.isJsonObject()) {
					continue;
				}
				JsonObject part = partElement.getAsJsonObject();
				removeFileReference(part.get("mediaInfo"));
				removeFileReference(part.get("media_info"));
				for (String toolResultKey : List.of("toolResult", "tool_result")) {
					JsonElement toolResult = part.get(toolResultKey);
					if (toolResult == null || !toolResult.isJsonObject()) {
						continue;
					}
					JsonElement output = toolResult.getAsJsonObject().get("output");
					if (output != null && output.isJsonPrimitive() && output.getAsJsonPrimitive().isString()) {
						toolResult.getAsJsonObject().addProperty("output",
								resolveToolOutputFileRefs(output.getAsString(), null));
					}
				}
			}
		}
		return messages.toString();
	}

	/**
	 * Writes the file a model call sends by its path: its checked absolute path,
	 * and its size as the file holds it now, left out when it cannot be read.
	 */
	private static void addFileReference(JsonObject holder, Path file) {
		holder.addProperty(FILE_PATH, file.toString());
		try {
			holder.addProperty(FILE_SIZE, Files.size(file));
		} catch (IOException e) {
			classLogger.warn("Could not read the size of the file {} sent by its path: {}",
					Utility.cleanLogString(file.toString()), e.getMessage());
		}
	}

	/**
	 * Removes the file reference keys from a media or tool output block.
	 *
	 * @return whether the block held either key
	 */
	private static boolean removeFileReference(JsonElement holder) {
		if (holder == null || !holder.isJsonObject()) {
			return false;
		}
		boolean removedPath = holder.getAsJsonObject().remove(FILE_PATH) != null;
		boolean removedSize = holder.getAsJsonObject().remove(FILE_SIZE) != null;
		return removedPath || removedSize;
	}

	/**
	 * Rewrites a {@code SEMOSSMultimodalToolResponse} envelope in a tool output for
	 * Python. Each {@code {"type":"image","image":[...]}} reference block becomes
	 * one {@code image} or {@code document} block per path, holding the file's
	 * checked absolute path in filePath, its size in fileSize and its MIME type,
	 * for Python to read. Python reads every filePath it is given, and tool output
	 * comes from tools and clients, so a filePath or fileSize already in the output
	 * is removed. Returns the original string when it is not an envelope or nothing
	 * changes.
	 *
	 * @param output         the tool output
	 * @param roomFolderPath the room folder references resolve in, or null to only
	 *                       remove file paths
	 * @return the output Python receives
	 */
	static String resolveToolOutputFileRefs(String output, String roomFolderPath) {
		JsonObject parsed;
		try {
			parsed = JsonParser.parseString(output).getAsJsonObject();
		} catch (RuntimeException e) {
			// Not an envelope
			return output;
		}
		JsonElement blocksElement = parsed.get(MCPUtility.SEMOSS_MULTIMODAL_TOOL_RESPONSE_KEY);
		if (blocksElement == null || !blocksElement.isJsonArray()) {
			return output;
		}
		JsonArray blocks = blocksElement.getAsJsonArray();
		boolean removed = false;
		for (JsonElement block : blocks) {
			if (removeFileReference(block)) {
				removed = true;
			}
		}
		String resolved = null;
		if (roomFolderPath != null) {
			try {
				resolved = resolveImageRefs(blocks, roomFolderPath);
			} catch (RuntimeException e) {
				// A block not in the expected shape leaves its references unresolved
				resolved = null;
			}
		}
		if (resolved != null) {
			return resolved;
		}
		return removed ? parsed.toString() : output;
	}

	/**
	 * Turns each image reference block of an envelope into one block per referenced
	 * file in the room folder, holding the file's checked absolute path, its size
	 * and its MIME type.
	 *
	 * @param blocks         the envelope's blocks
	 * @param roomFolderPath the room folder the references resolve in
	 * @return the rewritten envelope, or null when there is no reference or one
	 *         does not name a file in the room folder
	 */
	private static String resolveImageRefs(JsonArray blocks, String roomFolderPath) {
		JsonArray resolved = new JsonArray();
		boolean anyResolved = false;
		for (JsonElement el : blocks) {
			if (!el.isJsonObject()) {
				return null;
			}
			JsonObject block = el.getAsJsonObject();
			String type = block.has("type") ? block.get("type").getAsString() : null;
			if (!"image".equals(type) || !block.has("image") || block.has("data")) {
				resolved.add(block);
				continue;
			}
			JsonElement imageEl = block.get("image");
			List<String> relPaths = new ArrayList<>();
			if (imageEl.isJsonArray()) {
				for (JsonElement pathEl : imageEl.getAsJsonArray()) {
					if (!pathEl.isJsonPrimitive() || !pathEl.getAsJsonPrimitive().isString()) {
						return null;
					}
					relPaths.add(pathEl.getAsString());
				}
			} else if (imageEl.isJsonPrimitive() && imageEl.getAsJsonPrimitive().isString()) {
				relPaths.add(imageEl.getAsString());
			}
			if (relPaths.isEmpty()) {
				return null;
			}
			for (String relPath : relPaths) {
				Path file;
				try {
					file = Utility.resolveContainedFile(roomFolderPath, relPath);
				} catch (IOException | IllegalArgumentException e) {
					return null;
				}
				String absPath = file.toString();
				String mime = MessageInputMedia.guessMimeType(absPath, MessageInputMedia.extractFormat(absPath));
				JsonObject reference = new JsonObject();
				reference.addProperty("type", mime.startsWith("image/") ? "image" : "document");
				addFileReference(reference, file);
				reference.addProperty("mimeType", mime);
				resolved.add(reference);
				anyResolved = true;
			}
		}
		if (!anyResolved) {
			return null;
		}
		JsonObject out = new JsonObject();
		out.add(MCPUtility.SEMOSS_MULTIMODAL_TOOL_RESPONSE_KEY, resolved);
		return out.toString();
	}

	/**
	 * Returns a root-to-leaf message branch ending at {@code newMessage} (or the
	 * current tail message when {@code newMessage} is null).
	 *
	 * @param messages   complete message list
	 * @param newMessage optional branch leaf override
	 * @return ordered branch messages from root to leaf
	 */
	public static List<AbstractMessage> getMessageBranchWithNewMessage(List<AbstractMessage> messages,
			AbstractMessage newMessage) {
		// Signed model steps and their tool results must remain intact until whole-turn
		// compaction.
		boolean signedHistory = messages.stream().anyMatch(m -> m.getGoogleInteractions() != null);
		// 1. Build lookup map (messageId to message)
		Map<String, AbstractMessage> idMap = new HashMap<>();
		for (AbstractMessage m : messages) {
			if (m.getMessageId() != null) {
				idMap.put(m.getMessageId(), m);
			}
		}
		// 2. Climb up parent chain
		List<AbstractMessage> history = new ArrayList<>();
		if (newMessage != null) {
			history.add(newMessage);
		} else {
			history.add(messages.getLast());
		}
		String currentId = history.getLast().getParentMessageId();
		boolean shouldPruneTools = false;
		while (currentId != null) {
			AbstractMessage m = idMap.get(currentId);
			if (m == null) {
				break;
			}
			if (m.getPruneToolsAbove()) {
				shouldPruneTools = true;
			}
			if (shouldPruneTools && !signedHistory) {
				m = deepCopyForPruning(m);
				pruneToolsPartFromMessage(m);
			}
			history.add(m);
			// parentMessageId may be null/empty String
			currentId = m.getParentMessageId();
			if (currentId == null || currentId.isEmpty()) {
				break;
			}
		}
		// 3. Messages are from newest-to-oldest; reverse to get root-to-leaf
		Collections.reverse(history);
		return history;
	}

	/**
	 * Returns a root-to-node branch by walking parent links from
	 * {@code parentMessageId}.
	 *
	 * @param messages        complete message list
	 * @param parentMessageId leaf message id from which to walk parent links
	 * @return ordered branch messages from root to requested parent
	 */
	public static List<AbstractMessage> getMessageBranchFromParent(List<AbstractMessage> messages,
			String parentMessageId) {
		boolean signedHistory = messages.stream().anyMatch(m -> m.getGoogleInteractions() != null);
		// 1. Build lookup map (messageId to message)
		Map<String, AbstractMessage> idMap = new HashMap<>();
		for (AbstractMessage m : messages) {
			if (m.getMessageId() != null) {
				idMap.put(m.getMessageId(), m);
			}
		}
		// 2. Climb up parent chain
		List<AbstractMessage> history = new ArrayList<>();
		String currentId = parentMessageId;
		boolean shouldPruneTools = false;
		while (currentId != null) {
			AbstractMessage m = idMap.get(currentId);
			if (m == null) {
				break;
			}
			if (m.getPruneToolsAbove()) {
				shouldPruneTools = true;
			}
			if (shouldPruneTools && !signedHistory) {
				m = deepCopyForPruning(m);
				pruneToolsPartFromMessage(m);
			}
			history.add(m);
			// parentMessageId may be null/empty String
			currentId = m.getParentMessageId();
			if (currentId == null || currentId.isEmpty()) {
				break;
			}
		}
		// 3. Messages are from newest-to-oldest; reverse to get root-to-leaf
		Collections.reverse(history);
		return history;
	}

	/**
	 * Deep copy via the persistence serializer; keeps the room links and attachment
	 * bytes it skips.
	 */
	public static <T extends AbstractMessage> T deepCopy(T m) {
		@SuppressWarnings("unchecked")
		T copy = (T) GSON_FOR_DB.fromJson(GSON_FOR_DB.toJson(m), m.getClass());
		copy.roomId = m.roomId;
		copy.roomFolderPath = m.roomFolderPath;
		// base64Data and the media room folder are not serialized; without them the
		// provider gets attachments with no data
		List<MessagePart> from = m.getParts();
		List<MessagePart> to = copy.getParts();
		if (from != null && to != null && from.size() == to.size()) {
			for (int i = 0; i < from.size(); i++) {
				if (from.get(i) instanceof MediaMessagePart src && to.get(i) instanceof MediaMessagePart dst
						&& src.getMediaInfo() != null && dst.getMediaInfo() != null) {
					dst.getMediaInfo().setBase64Data(src.getMediaInfo().getBase64Data());
				}
			}
		}
		return copy;
	}

	// only messages with tool parts change, so the rest stay as-is
	private static AbstractMessage deepCopyForPruning(AbstractMessage m) {
		return m.hasToolResultPart() || m.hasToolCallPart() ? deepCopy(m) : m;
	}

	private static void pruneToolsPartFromMessage(AbstractMessage m) {
		List<MessagePart> p = m.getParts();
		for (MessagePart part : p) {
			if (part instanceof ToolResultMessagePart) {
				ToolResultPart tr = ((ToolResultMessagePart) part).getToolResult();
				if (tr != null) {
					tr.setOutput(TOOL_CONTENT_PLACEHOLDER);
				}
			} else if (part instanceof ToolCallMessagePart) {
				Map<String, Object> toolCall = ((ToolCallMessagePart) part).getToolCall();
				if (toolCall != null) {
					toolCall.put("arguments", "{}");
				}
			}
		}
	}

	/**
	 * Converts a mixed-format full prompt payload (Chat Completions/Responses API
	 * style) into normalized room messages.
	 *
	 * @param fullPrompt  full prompt payload as JSON string or list
	 * @param room        room context used for message construction
	 * @param modelEngine model engine used for message model typing
	 * @return normalized message list
	 * @throws IllegalArgumentException when {@code fullPrompt} is neither a JSON
	 *                                  string nor a list payload
	 */
	public static List<AbstractMessage> convertFullPrompt(Object fullPrompt, Room room, IModelEngine modelEngine) {
		List<AbstractMessage> result = new ArrayList<>();
		List<?> promptList;

		String systemPrompt = null;

		if (fullPrompt instanceof String) {
			promptList = GSON_FOR_PY.fromJson((String) fullPrompt, List.class);
		} else if (fullPrompt instanceof List<?>) {
			promptList = (List<?>) fullPrompt;
		} else {
			throw new IllegalArgumentException("fullPrompt must be a JSON string or List<Map>.");
		}

		// accumulates consecutive function_call entries (parallel tool calls) into one
		// RESPONSE_TOOL message
		List<Map<String, Object>> pendingFunctionCalls = new ArrayList<>();
		for (Object o : promptList) {
			if (!(o instanceof Map)) {
				continue;
			}
			Map<?, ?> map = (Map<?, ?>) o;

			// first we will check the type because responses api returns function_call /
			// function_call_output with no role
			String entryType = asStringOrNull(map.get("type"));

			// flush accumulated function_calls once we hit a non-function_call entry
			if (!"function_call".equals(entryType) && !pendingFunctionCalls.isEmpty()) {
				ResponseMessage.Builder fcBuilder = ResponseMessage.builder();
				fcBuilder.withType(MessageType.RESPONSE_TOOL);
				fcBuilder.withToolResponses(new ArrayList<>(pendingFunctionCalls));
				result.add(fcBuilder.build());
				pendingFunctionCalls.clear();
			}

			if ("function_call".equals(entryType)) {
				String callId = asStringOrNull(map.get("call_id"));
				String funcName = asStringOrNull(map.get("name"));
				String arguments = asStringOrNull(map.get("arguments"));
				Map<String, Object> flatTool = new HashMap<>();
				flatTool.put("id", callId);
				flatTool.put("type", "function");
				flatTool.put("name", funcName);
				flatTool.put("arguments", arguments);
				pendingFunctionCalls.add(flatTool);
				continue;
			}
			if ("function_call_output".equals(entryType)) {
				String callId = asStringOrNull(map.get("call_id"));
				String output = asStringOrNull(map.get("output"));
				result.add(InputMessage.toolExecution(room, callId, null, output, null, null, false));
				continue;
			}

			// this will continue the normal flow
			String role = asStringOrNull(map.get("role"));
			Object contentObj = map.get("content");
			String content = parseContentMap(contentObj);

			// -------- SYSTEM --------
			if ("system".equals(role)) {
				// Just cache the system prompt; don't set it in Room or append as a message
				systemPrompt = content;
				continue;
			}

			// -------- USER (TEXT and/or IMAGE) --------
			if ("user".equals(role)) {
				List<String> mediaInputList = new ArrayList<>();
				String textPart = "";
				// OpenAI-style: content is a list of dicts with type text/image_url
				if (contentObj instanceof List<?>) {
					for (Object part : (List<?>) contentObj) {
						if (!(part instanceof Map)) {
							continue;
						}
						Map<?, ?> partMap = (Map<?, ?>) part;
						String type = asStringOrNull(partMap.get("type"));
						if ("text".equals(type) || "input_text".equals(type)) {
							textPart += asStringOrNull(partMap.get("text"));
						} else if ("image_url".equals(type) || "input_image".equals(type)) {
							// Chat Completions: { "type": "image_url", "image_url": { "url": ... } }
							// Responses API: { "type": "input_image", "image_url": "..." }
							Object imgURLObj = partMap.get("image_url");
							String url = null;
							if (imgURLObj instanceof String) {
								url = (String) imgURLObj;
							} else if (imgURLObj instanceof Map) {
								url = asStringOrNull(((Map<?, ?>) imgURLObj).get("url"));
							}
							if (url != null) {
								mediaInputList.add(url);
							}
						}
					}
				} else if (contentObj instanceof String) {
					textPart = (String) contentObj;
				}

				InputMessage.Builder builder = InputMessage.builder(room).withText(textPart)
						.withModelType(modelEngine.getModelType());

				if (!mediaInputList.isEmpty()) {
					builder.withMediaUrls(mediaInputList);
				}

				// If you receive extra tools for this turn:
				Object toolsObj = map.get("tools");
				if (toolsObj instanceof List<?>) {
					builder.withTools((List<Map<String, Object>>) toolsObj);
				}

				result.add(builder.build());
				continue;
			}

			// -------- ASSISTANT --------
			if ("assistant".equals(role)) {
				Object toolCallsObj = map.get("tool_calls");

				// -- If assistant provides tool_calls, flatten as tool_responses
				if (toolCallsObj instanceof List<?> && !((List<?>) toolCallsObj).isEmpty()) {
					List<Map<String, Object>> flattenedTools = new ArrayList<>();
					for (Object elem : (List<?>) toolCallsObj) {
						if (elem instanceof Map) {
							Map<?, ?> callMap = (Map<?, ?>) elem;
							Map<String, Object> flatTool = new HashMap<>();
							flatTool.put("id", asStringOrNull(callMap.get("id"))); // tool_call id
							flatTool.put("type", asStringOrNull(callMap.get("type")));
							// Vertex/Gemini extended-thinking signature, attached upstream
							Object thoughtSig = callMap.get("thought_signature");
							if (thoughtSig instanceof String && !((String) thoughtSig).isEmpty()) {
								flatTool.put("thought_signature", thoughtSig);
							}
							// openAI: "function": {...}
							Object functionObj = callMap.get("function");
							if ("function".equals(flatTool.get("type")) && functionObj instanceof Map) {
								Map<?, ?> funcMap = (Map<?, ?>) functionObj;
								flatTool.put("name", asStringOrNull(funcMap.get("name")));
								flatTool.put("arguments", toolArgumentsForPy(funcMap.get("arguments")));
							} else {
								// For non-function tools, flatten as key-values
								for (Map.Entry<?, ?> entry : callMap.entrySet()) {
									if (!"id".equals(entry.getKey()) && !"type".equals(entry.getKey())) {
										flatTool.put(String.valueOf(entry.getKey()), entry.getValue());
									}
								}
							}
							flattenedTools.add(flatTool);
						}
					}
					ResponseMessage.Builder builder = ResponseMessage.builder();
					builder.withType(MessageType.RESPONSE_TOOL); // This marks as RESPONSE_TOOL
					builder.withText(asStringOrNull(content)); // Preserves the content/text if present
					builder.withToolResponses(flattenedTools);
					ResponseMessage response = builder.build();
					response.setGoogleInteractions(map.get(GoogleInteractionsState.KEY));
					result.add(response);
					continue;
				}
				// -- Otherwise: classic assistant response
				ResponseMessage.Builder builder = ResponseMessage.builder();
				builder.withText(asStringOrNull(content));
				ResponseMessage response = builder.build();
				response.setGoogleInteractions(map.get(GoogleInteractionsState.KEY));
				result.add(response);
				continue;
			}

			// -------- TOOL/FUNCTION CALL (user-provided tools executed) --------
			if ("function".equals(role) || "tool".equals(role)) {
				String toolName = asStringOrNull(map.get("name"));
				String toolResult = asStringOrNull(map.get("content"));
				String toolCallId = asStringOrNull(map.get("tool_call_id"));

				// Add as tool execution message (in my earlier pattern)
				AbstractMessage toolExecMsg = InputMessage.toolExecution(room, toolCallId, toolName, toolResult, null,
						null, false);
				result.add(toolExecMsg);
				continue;
			}

		}

		// Flush any function_calls that were at the tail of the list
		if (!pendingFunctionCalls.isEmpty()) {
			ResponseMessage.Builder fcBuilder = ResponseMessage.builder();
			fcBuilder.withType(MessageType.RESPONSE_TOOL);
			fcBuilder.withToolResponses(new ArrayList<>(pendingFunctionCalls));
			result.add(fcBuilder.build());
		}

		// ------ Attach system prompt to last input message, if any ------
		if (systemPrompt != null) {
			// find the last InputMessage in result
			for (int i = result.size() - 1; i >= 0; i--) {
				AbstractMessage m = result.get(i);
				if (m instanceof InputMessage) {
					((InputMessage) m).setSystemPrompt(systemPrompt);
					break;
				}
			}
		}

		return result;
	}

	/**
	 * Returns {@code true} when the tool call map represents a provider-executed
	 * built-in tool (e.g. OpenAI {@code web_search_call} items or Anthropic
	 * {@code server_tool_use} blocks). The python model clients flag these with
	 * {@code server_tool: true} on the tool_call entry; the provider has already
	 * run the tool and its output travels as a sibling TOOL_RESULT part, so the
	 * platform must never dispatch these locally nor wait on a tool result for
	 * their call ids.
	 *
	 * @param toolCall raw tool call map from a {@link ToolCallMessagePart}
	 * @return whether the call was executed server-side by the model provider
	 */
	/**
	 * The tool name on a tool call, read from either shape a provider produces:
	 * flat, or nested under an OpenAI style function object.
	 *
	 * @param toolCall one entry of a response message's tool calls
	 * @return the name, or null when the call does not carry one
	 */
	public static String getToolCallName(Map<String, Object> toolCall) {
		if (toolCall == null) {
			return null;
		}
		Object name = toolCall.get("name");
		if (name == null && toolCall.get("function") instanceof Map) {
			name = ((Map<?, ?>) toolCall.get("function")).get("name");
		}
		return name == null ? null : String.valueOf(name);
	}

	public static boolean isServerToolCall(Map<String, Object> toolCall) {
		if (toolCall == null) {
			return false;
		}
		Object flag = toolCall.get("server_tool");
		if (flag == null) {
			flag = toolCall.get("serverTool");
		}
		if (flag instanceof Boolean) {
			return (Boolean) flag;
		}
		return flag != null && Boolean.parseBoolean(flag.toString());
	}

	/**
	 * Converts OpenAI-style tool definitions to MCP-compatible tool definitions.
	 * Built-in non-function tools are passed through unchanged.
	 *
	 * @param inputTools tool definitions from incoming API payload
	 * @return MCP-compatible tool definitions
	 */
	public static List<Map<String, Object>> convertOpenAIToMCPTools(List<Map<String, Object>> inputTools) {
		List<Map<String, Object>> newTools = new ArrayList<>();
		for (Map<String, Object> tool : inputTools) {
			String type = (String) tool.get("type");

			// Built-in tools (from OpenAI) (web_search, code_interpreter, file_search,
			// etc.)
			// have a non-"function" type and no nested function/inputSchema/parameters
			// definition.
			// Pass these through unchanged
			// Maybe a better way to identify these eventually? But I have to pass these on
			// as is..
			if (type != null && !"function".equals(type) && !tool.containsKey("function")
					&& !tool.containsKey("inputSchema") && !tool.containsKey("parameters")) {
				newTools.add(new LinkedHashMap<>(tool));
				continue;
			}

			Map<String, Object> result = new LinkedHashMap<>();
			String name = null, description = null, title = null;
			Map<String, Object> inputSchema = null;

			// Handle OpenAI style with nested "function"
			if (tool.containsKey("function") && tool.get("function") instanceof Map) {
				@SuppressWarnings("unchecked")
				Map<String, Object> function = (Map<String, Object>) tool.get("function");
				name = function.containsKey("name") ? (String) function.get("name") : (String) tool.get("name");
				description = function.containsKey("description") ? (String) function.get("description")
						: (String) tool.get("description");
				Object params = function.get("parameters");
				if (params instanceof Map) {
					inputSchema = new LinkedHashMap<>((Map) params);
				}
			} else {
				// Already MCP-style or close-to
				name = (String) tool.get("name");
				description = (String) tool.get("description");
				title = (String) tool.get("title");
				if (tool.containsKey("inputSchema") && tool.get("inputSchema") instanceof Map) {
					inputSchema = new LinkedHashMap<>((Map) tool.get("inputSchema"));
				} else if (tool.containsKey("parameters") && tool.get("parameters") instanceof Map) {
					inputSchema = new LinkedHashMap<>((Map) tool.get("parameters"));
				}
			}

			if (title == null || title.trim().isEmpty()) {
				title = MCPUtility.formatToTitleCase(name);
			}

			result.put("name", name);
			result.put("description", description);
			result.put("title", title);
			if (inputSchema != null) {
				result.put("inputSchema", inputSchema);
			}
			newTools.add(result);
		}
		return newTools;
	}

	/**
	 * Normalizes tool-choice input (string/object) into MCP tool-choice shape.
	 *
	 * @param toolChoiceInput tool-choice value from caller payload
	 * @return normalized MCP tool-choice map
	 */
	public static Map<String, Object> toMCPToolChoice(Object toolChoiceInput) {
		// Handle String
		if (toolChoiceInput instanceof String) {
			String val = ((String) toolChoiceInput).trim().toLowerCase();
			switch (val) {
			case "auto":
				return makeToolChoice(ToolChoiceType.AUTO, null);
			case "none":
				return makeToolChoice(ToolChoiceType.NONE, null);
			case "required":
				return makeToolChoice(ToolChoiceType.REQUIRED, null);
			default:
				// "any" or unknown: treat as auto
				return makeToolChoice(ToolChoiceType.AUTO, null);
			}
		}

		// Handle Map
		if (toolChoiceInput instanceof Map) {
			@SuppressWarnings("unchecked")
			Map<String, Object> obj = new HashMap<>((Map<String, Object>) toolChoiceInput); // Defensive copy

			// --- Already in MCP format ---
			Object typeObj = obj.get("type");
			if (typeObj instanceof String) {
				String type = ((String) typeObj).toLowerCase();
				switch (type) {
				case "auto":
				case "any": // map OpenAI "any" to MCP/AUTO
					return makeToolChoice(ToolChoiceType.AUTO, null);
				case "none":
					return makeToolChoice(ToolChoiceType.NONE, null);
				case "required":
					return makeToolChoice(ToolChoiceType.REQUIRED, null);
				case "forced":
					// (assume correct MCP style)
					Object nameF = obj.get("name");
					return makeToolChoice(ToolChoiceType.FORCED, nameF != null ? nameF.toString() : null);
				case "function":
					// OpenAI style object: {"type":"function", "name":"..."}
					Object forcedName = obj.get("name");
					if (forcedName == null && obj.get("function") instanceof Map<?, ?> function) {
						forcedName = function.get("name");
					}
					if (forcedName instanceof String) {
						return makeToolChoice(ToolChoiceType.FORCED, forcedName.toString());
					}
					// Don't handle allowed_tools for now, skip
					break;
				default:
					// Fallback
					return makeToolChoice(ToolChoiceType.AUTO, null);
				}
			}
		}
		// Fallback
		return makeToolChoice(ToolChoiceType.AUTO, null);
	}

	/**
	 * Returns the object as a string when the value is a {@link String}; otherwise
	 * returns {@code null}.
	 *
	 * @param o value to inspect
	 * @return string value or {@code null}
	 */
	private static String asStringOrNull(Object o) {
		return (o instanceof String) ? (String) o : null;
	}

	/**
	 * Extracts text content from mixed content payloads (plain string or list of
	 * typed content maps).
	 *
	 * @param o content payload
	 * @return concatenated text content or {@code null}
	 */
	private static String parseContentMap(Object o) {
		if (o instanceof List<?>) {
			// OpenAI-style: content is a list of dicts with type text, ignore images
			StringBuilder textBuilder = new StringBuilder();
			for (Object part : (List<?>) o) {
				if (!(part instanceof Map)) {
					continue;
				}
				Map<?, ?> partMap = (Map<?, ?>) part;
				String type = asStringOrNull(partMap.get("type"));
				if ("text".equals(type) || "input_text".equals(type) || "output_text".equals(type)) {
					textBuilder.append(asStringOrNull(partMap.get("text")));
				}
			}
			return textBuilder.toString();
		} else {
			// Regular string
			return asStringOrNull(o);
		}
	}

	// ---- Utility/Convenience methods (maintain if needed) ----

	/**
	 * Backward-compatible alias for {@link #toJsonArray(List)}.
	 *
	 * @param msgs messages to serialize
	 * @return DB-safe message JSON
	 */
	public static String getMessagesForDatabase(List<AbstractMessage> msgs) {
		return toJsonArray(msgs);
	}

	/**
	 * Backward-compatible alias for {@link #toJsonArrayWithImageData(List)}.
	 *
	 * @param msgs messages to serialize
	 * @return execution payload message JSON
	 */
	public static String getMessagesForPy(List<AbstractMessage> msgs) {
		return toJsonArrayWithImageData(msgs);
	}

	/**
	 * Creates an MCP tool-choice payload.
	 *
	 * @param type tool-choice strategy
	 * @param name forced tool name (used only when {@code type == FORCED})
	 * @return tool-choice map
	 */
	public static Map<String, Object> makeToolChoice(ToolChoiceType type, String name) {
		Map<String, Object> toolChoice = new HashMap<>();
		toolChoice.put("type", type.name().toLowerCase());
		if (type == ToolChoiceType.FORCED && name != null && !name.isEmpty()) {
			toolChoice.put("name", name);
		}
		return toolChoice;
	}

}
