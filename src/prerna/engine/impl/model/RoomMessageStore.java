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
package prerna.engine.impl.model;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;

import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.message.AbstractMessage;
import prerna.engine.impl.model.message.AgentRunMessageContext;
import prerna.engine.impl.model.message.MessagePart;
import prerna.engine.impl.model.message.MessageType;
import prerna.engine.impl.model.message.MessageUtils;
import prerna.engine.impl.model.message.ResponseMessage;
import prerna.engine.impl.model.message.ToolCallMessagePart;
import prerna.engine.impl.model.message.ToolResultMessagePart;
import prerna.engine.impl.model.message.ToolResultPart;
import prerna.redis.RedisConnectionConfig;
import prerna.redis.RedisConnectionFactory;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Internal boundary for room-message projection reads/writes.
 * <p>
 * The durable source of truth remains {@code modellogs.ROOM.MESSAGES}. Redis is
 * optional hot coordination/cache and is disabled by default.
 */
public final class RoomMessageStore {

	/** Logs failures of the Redis copy and broken parent links on load. */
	private static final Logger classLogger = LogManager.getLogger(RoomMessageStore.class);

	/**
	 * Ornament on a request that cuts the provider's context: while it is the
	 * branch's latest ordinary request, the provider sees no message before it. The
	 * agent harness sets it on the question of a focused presentation edit.
	 */
	public static final String PPTX_EDIT_CONTEXT_START = "semossPptxEditContextStart";

	/** Setting for how long a Redis room lock lasts unless renewed, in ms. */
	private static final String LOCK_TTL_MS = "ROOM_MESSAGE_STORE_LOCK_TTL_MS";
	/** Setting for how long a take waits for a busy room lock, in ms. */
	private static final String LOCK_WAIT_MS = "ROOM_MESSAGE_STORE_LOCK_WAIT_MS";
	// sliding expiry on the cached projection; refreshed on every write
	/** Setting for how many hours the Redis copy of a room's messages lasts. */
	private static final String REDIS_TTL_HOURS = "ROOM_MESSAGE_REDIS_TTL_HOURS";
	/** Hours the Redis copy lasts when the setting is missing or not positive. */
	private static final long DEFAULT_REDIS_TTL_HOURS = 1L;
	/** Mutation locks for rooms on this server; a room id's hash picks one. */
	private static final ReentrantLock[] LOCAL_LOCKS = new ReentrantLock[256];
	// Separate stripes so a short options update never waits on a long model call.
	/** Options locks for rooms on this server, picked the same way. */
	private static final ReentrantLock[] OPTIONS_LOCAL_LOCKS = new ReentrantLock[256];

	static {
		// Each stripe gets its lock once, when the class loads
		Arrays.setAll(LOCAL_LOCKS, ignored -> new ReentrantLock());
		Arrays.setAll(OPTIONS_LOCAL_LOCKS, ignored -> new ReentrantLock());
	}

	/**
	 * The Redis room locks the calling thread holds, by lock key, so a thread that
	 * takes a room it holds already counts the take instead of waiting.
	 */
	private static final ThreadLocal<Map<String, HeldLock>> HELD_LOCKS = ThreadLocal.withInitial(HashMap::new);
	/** The check every save on this thread runs first; none on most threads. */
	private static final ThreadLocal<IRoomWriteGuard> WRITE_GUARD = new ThreadLocal<>();
	/** The Redis client built for the current settings, shared by all calls. */
	private static volatile RoomMessageRedisClient cachedRedisClient;
	/** The settings key {@link #cachedRedisClient} was built for. */
	private static volatile String cachedRedisClientKey;

	/** Not instantiated: every member is static. */
	private RoomMessageStore() {
	}

	/**
	 * Reads a room's saved message JSON into messages, keeping every tool call as
	 * saved, and seeds the Redis copy when it has none.
	 *
	 * @param room         the room the messages belong to
	 * @param messagesJson the saved JSON array, or null
	 * @return the messages, empty when there is no JSON
	 */
	public static List<AbstractMessage> loadFromPersistedJson(Room room, String messagesJson) {
		String projection = messagesJson;
		// No saved history: the room starts empty
		if (projection == null || projection.trim().isEmpty()) {
			return new ArrayList<>();
		}
		// Unpaired tool calls stay: a tool batch can be saved part way while its
		// other tools still run
		List<AbstractMessage> loaded = MessageUtils.fromJsonArrayPreservingToolState(projection, room);
		List<AbstractMessage> messages = loaded != null ? loaded : new ArrayList<>();
		// loading tolerates broken parent links so an older or hand-edited
		// projection still opens; provider payloads and persists re-validate
		Set<String> messageIds = requireUniqueMessageIds(messages);
		warnOnBrokenParentLinks(room, messages, messageIds);
		// Seeds the Redis copy only when it has none, so this read never
		// overwrites the copy a later save wrote
		warmRedisProjection(room, projection);
		return messages;
	}

	/**
	 * Reloads a room's messages from its saved row, replacing the ones in memory.
	 *
	 * @param room          the room to reload
	 * @param userIdAndType the id and login type of the room's owner, whose row is
	 *                      read
	 */
	public static void refreshFromStore(Room room, Pair<String, String> userIdAndType) {
		// Without a room id or a user there is no row to read
		if (room == null || room.getId() == null || userIdAndType == null || userIdAndType.getValue0() == null) {
			return;
		}
		// The room's saved row, read for its owner
		Room persistedRoom = ModelInferenceLogsUtils.getRoomById(room.getId(), userIdAndType);
		// A room with no saved row keeps the messages it holds
		if (persistedRoom == null) {
			return;
		}
		// The saved messages and their JSON replace the ones in memory
		String persistedJson = persistedRoom.getMessageJson();
		List<AbstractMessage> messages = loadFromPersistedJson(room, persistedJson);
		room.setMessages(messages);
		room.setMessagesJson(persistedJson);
		// The name and model come from the row only when the room has none
		if (room.getRoomName() == null || room.getRoomName().trim().isEmpty()) {
			room.setRoomName(persistedRoom.getRoomName());
		}
		if (room.getModelId() == null || room.getModelId().trim().isEmpty()) {
			room.setModelId(persistedRoom.getModelId());
		}
	}

	/**
	 * Reloads a room's messages from the latest copy: the Redis copy when Redis is
	 * on and holds one, otherwise the saved row. Room.ask calls it under the room's
	 * mutation lock, so the turn starts from every save that came before.
	 *
	 * @param room          the room to reload
	 * @param userIdAndType the id and login type of the room's owner, whose row is
	 *                      read when needed
	 */
	public static void refreshFromLatestProjection(Room room, Pair<String, String> userIdAndType) {
		// Without a room id or a user there is nothing to reload
		if (room == null || room.getId() == null || userIdAndType == null || userIdAndType.getValue0() == null) {
			return;
		}
		// Every save writes the Redis copy too, so it holds other servers' saves;
		// the row is read when Redis is off or its copy is missing or bad
		if (!RedisConnectionConfig.isRedisEnabled() || !refreshFromHotProjection(room)) {
			refreshFromStore(room, userIdAndType);
		}
	}

	/**
	 * Loads a room's messages from the Redis copy when it holds one.
	 *
	 * @param room the room to load into
	 * @return true when the copy was loaded; false when Redis is off, the copy is
	 *         missing, or it failed to load or pass the checks
	 */
	public static boolean refreshFromHotProjection(Room room) {
		// Redis off, or no room id: nothing to read
		if (room == null || room.getId() == null || !RedisConnectionConfig.isRedisEnabled()) {
			return false;
		}
		try {
			// The JSON the room's last save or load wrote to Redis
			String projection = redisClient().getMessages(room.getId());
			// Missing or expired: the caller reads the saved row instead
			if (projection == null || projection.trim().isEmpty()) {
				return false;
			}
			// Parsed as saved, unpaired tool calls included, then checked like a save
			List<AbstractMessage> loaded = MessageUtils.fromJsonArrayPreservingToolState(projection, room);
			List<AbstractMessage> messages = loaded != null ? loaded : new ArrayList<>();
			validateForPersistence(room, messages);
			// The copy passed: it replaces the room's messages and JSON
			room.setMessages(messages);
			room.setMessagesJson(projection);
			return true;
		} catch (Exception e) {
			// Any failure, a copy that fails the checks included, falls back to the
			// saved row
			classLogger.warn("Failed to refresh Redis room-message projection for room={}", room.getId(), e);
			return false;
		}
	}

	/**
	 * The JSON the provider receives for a request: the room's branch that ends at
	 * {@code newMessage}, checked and cut to the provider's context.
	 *
	 * @param room       the room
	 * @param newMessage the request's message, which the room may not hold yet
	 * @return the provider's message JSON, with image data inline
	 */
	public static String messageHistoryWithNewMessage(Room room, AbstractMessage newMessage) {
		// From the root to newMessage, following parent links
		List<AbstractMessage> branch = MessageUtils.getMessageBranchWithNewMessage(room.getMessages(), newMessage);
		// Ids unique, parents present, and tool calls paired with results
		validateProviderPayload(room, branch);
		// Cut to the provider's context, then serialized with image data inline
		return MessageUtils.toJsonArrayWithImageData(providerContext(branch));
	}

	/**
	 * The JSON the provider receives for the branch that ends at the room's last
	 * message.
	 *
	 * @param room the room, with at least one message
	 * @return the provider's message JSON, with image data inline
	 */
	public static String currentMessageHistory(Room room) {
		// From the root to the room's last message, following parent links
		List<AbstractMessage> branch = MessageUtils.getMessageBranchWithNewMessage(room.getMessages(), null);
		// The same checks as a request's branch
		validateProviderPayload(room, branch);
		// Cut to the provider's context, then serialized with image data inline
		return MessageUtils.toJsonArrayWithImageData(providerContext(branch));
	}

	/**
	 * The JSON the provider receives for messages the caller picked, such as a
	 * branch.
	 *
	 * @param room     the room the messages belong to
	 * @param messages the messages, root first
	 * @return the provider's message JSON, with image data inline
	 */
	public static String providerMessageHistory(Room room, List<AbstractMessage> messages) {
		// The caller's list gets the same checks as a branch
		validateProviderPayload(room, messages);
		// Cut to the provider's context, then serialized with image data inline
		return MessageUtils.toJsonArrayWithImageData(providerContext(messages));
	}

	/**
	 * Filter only the provider view. Stored messages and their parent links remain
	 * intact.
	 */
	public static List<AbstractMessage> providerContext(List<AbstractMessage> branch) {
		// From the newest message back to the latest ordinary request
		for (int i = branch.size() - 1; i >= 0; i--) {
			AbstractMessage message = branch.get(i);
			// An ordinary request: text input, not a tool result, not written by the
			// platform, and not the harness's reflection prompt
			if (message instanceof prerna.engine.impl.model.message.InputMessage && message.hasTextPart()
					&& !message.hasToolResultPart() && !message.isPlatformGenerated()
					&& !"reflection_input".equals(message.getOrnament("agentRunRole"))) {
				// A later ordinary request opts back into full context; no room-wide setting is
				// changed.
				return Boolean.TRUE.equals(message.getOrnament(PPTX_EDIT_CONTEXT_START))
						? new ArrayList<>(branch.subList(i, branch.size()))
						: branch;
			}
		}
		// No ordinary request: the provider sees the whole branch
		return branch;
	}

	/**
	 * Prepares a room's messages for a provider request: cuts the list in memory
	 * just before the first message with a tool call that has no result, then
	 * checks ids and parent links.
	 *
	 * @param room the room, with its messages in memory
	 */
	public static void normalizeForProviderPayload(Room room) {
		List<AbstractMessage> messages = room.getMessages();
		// Providers refuse a tool call with no result; the saved row is untouched
		List<AbstractMessage> sanitized = MessageUtils.sanitizeOrphanToolCalls(messages, room);
		// A cut list replaces the room's in memory
		if (sanitized != messages) {
			room.setMessages(sanitized);
		}
		// Ids unique and parent links whole, or this throws
		validateForPersistence(room, room.getMessages());
	}

	/**
	 * Installs the check every later save on the calling thread runs before it
	 * writes, or removes it.
	 *
	 * @param guard the check, or null to remove the thread's check
	 */
	public static void setWriteGuard(IRoomWriteGuard guard) {
		// remove rather than set(null), so a thread that is reused keeps no entry
		if (guard == null) {
			WRITE_GUARD.remove();
		} else {
			WRITE_GUARD.set(guard);
		}
	}

	/**
	 * The check saves on the calling thread run, so work that starts more threads
	 * can install the same check on them.
	 *
	 * @return the calling thread's check, or null when it has none
	 */
	public static IRoomWriteGuard getWriteGuard() {
		return WRITE_GUARD.get();
	}

	/**
	 * Saves a room's messages to its row, then to the Redis copy, under the room's
	 * mutation lock.
	 *
	 * @param room          the room to save
	 * @param userIdAndType the id and login type of the room's owner, whose row is
	 *                      written
	 * @return true when the row was updated
	 */
	public static boolean persist(Room room, Pair<String, String> userIdAndType) {
		// A cancelled agent run's threads stop here, before the room is written
		checkWriteGuard(room);
		// Taken again at once when this thread holds it already, as in Room.ask
		try (RoomMutationLock ignored = acquireMutationLock(room)) {
			// The messages as JSON, which also becomes the room's JSON in memory
			String messageHistory = room.getMessagesAsString();
			// The exact JSON to save is parsed back and checked, so a broken history
			// throws before anything is written
			validateSerializedProjection(room, messageHistory);
			// The row is the lasting copy
			boolean updated = ModelInferenceLogsUtils.llm2_updateRoomMessages(room.getId(), userIdAndType,
					messageHistory);
			// The Redis copy follows; a failed update deletes it, so readers use the
			// row
			updateRedisProjection(room, messageHistory);
			return updated;
		}
	}

	/**
	 * Saves a room's messages like {@link #persist(Room, Pair)}, and writes its
	 * name and model to the row too.
	 *
	 * @param room          the room to save
	 * @param userIdAndType the id and login type of the room's owner, whose row is
	 *                      written
	 * @param roomName      the room's name
	 * @param engineId      the model engine's id
	 * @return true when the row was updated
	 */
	public static boolean persist(Room room, Pair<String, String> userIdAndType, String roomName, String engineId) {
		// A cancelled agent run's threads stop here, before the room is written
		checkWriteGuard(room);
		// Taken again at once when this thread holds it already, as in Room.ask
		try (RoomMutationLock ignored = acquireMutationLock(room)) {
			// The messages as JSON, parsed back and checked before the write
			String messageHistory = room.getMessagesAsString();
			validateSerializedProjection(room, messageHistory);
			// One update writes the messages, the name and the model
			boolean updated = ModelInferenceLogsUtils.llm2_updateRoomMessages(room.getId(), userIdAndType,
					messageHistory, roomName, engineId);
			// The Redis copy follows the row
			updateRedisProjection(room, messageHistory);
			return updated;
		}
	}

	/**
	 * Append one deterministic platform message to the latest room projection.
	 * Repeating the same message ID is a no-op.
	 */
	public static boolean appendPlatformMessageIfAbsent(String roomId, Pair<String, String> userIdAndType,
			String messageId, String text, AgentRunMessageContext agentRun) {
		return appendPlatformMessageIfAbsent(roomId, userIdAndType, messageId, text, null, null, agentRun);
	}

	/**
	 * Same, with a display version of the text (the model still reads {@code text})
	 * and display ornaments.
	 */
	public static boolean appendPlatformMessageIfAbsent(String roomId, Pair<String, String> userIdAndType,
			String messageId, String text, String uiText, Map<String, Object> ornaments,
			AgentRunMessageContext agentRun) {
		// The room's lock covers the read, the append and the save, so no other
		// save lands in between
		try (RoomMutationLock ignored = acquireMutationLock(roomId)) {
			// The room as saved, read for its owner
			Room room = ModelInferenceLogsUtils.getRoomById(roomId, userIdAndType);
			// The owner has no room with this id
			if (room == null) {
				throw new IllegalArgumentException("Unable to find room " + roomId + " for its owner");
			}
			// The caller fixes the message id, so a repeat finds it and adds nothing
			for (AbstractMessage existing : room.getMessages()) {
				if (messageId.equals(existing.getMessageId())) {
					return false;
				}
			}

			// A reply the platform writes: the model reads text, the UI shows uiText
			ResponseMessage message = ResponseMessage.builder().withText(text, uiText)
					.withType(MessageType.RESPONSE_TEXT).build();
			// The fixed id serves as the message and transaction id
			message.setMessageId(messageId);
			message.setTransactionId(messageId);
			// Tied to the room and its model, and flagged as written by the platform
			message.setRoom(room);
			message.setModelId(room.getModelId());
			message.setPlatformGenerated(true);
			// The caller's display ornaments
			if (ornaments != null) {
				ornaments.forEach(message::setOrnament);
			}
			// It follows the room's latest message, when there is one
			AbstractMessage latestMessage = room.getMessages().isEmpty() ? null : room.getMessages().getLast();
			if (latestMessage != null) {
				message.setParentMessageId(latestMessage.getMessageId());
			}
			// Platform events belong to the conversation segment they follow. Preserve any
			// originating run in its context, but group/display this message with
			// its actual parent run when one is tagged.
			AgentRunMessageContext latestAgentRun = latestMessage == null ? null : latestMessage.getAgentRun();
			if (agentRun != null && latestAgentRun != null) {
				agentRun.setRunId(latestAgentRun.getRunId());
			}
			message.setAgentRun(agentRun);
			// Added and saved under the lock held; persist takes it again at once
			room.getMessages().add(message);
			if (!persist(room, userIdAndType)) {
				throw new IllegalStateException("Unable to persist platform message for room " + roomId);
			}
			return true;
		}
	}

	/**
	 * Appends every message of one room to the end of another and persists it. The
	 * source room is left as it was. Each appended message whose parent is not in
	 * the source history starts the appended branch, so it is re-parented onto the
	 * destination's last message.
	 *
	 * @return how many messages were appended
	 */
	public static int appendRoomMessages(String intoRoomId, String fromRoomId, Pair<String, String> userIdAndType) {
		// A chat cannot merge into itself
		if (intoRoomId.equals(fromRoomId)) {
			throw new IllegalArgumentException("Pick a different chat to merge into");
		}
		// locked in id order, so two merges over
		// the same pair cannot wait on each other
		String first = intoRoomId.compareTo(fromRoomId) < 0 ? intoRoomId : fromRoomId;
		String second = first.equals(intoRoomId) ? fromRoomId : intoRoomId;
		try (RoomMutationLock ignoredFirst = acquireMutationLock(first);
				RoomMutationLock ignoredSecond = acquireMutationLock(second)) {
			// Both rooms as saved, read for the user under both locks
			Room into = ModelInferenceLogsUtils.getRoomById(intoRoomId, userIdAndType);
			Room from = ModelInferenceLogsUtils.getRoomById(fromRoomId, userIdAndType);
			// Either room is missing for this user
			if (into == null || from == null) {
				throw new IllegalArgumentException("Chat not found");
			}
			// Messages keep their ids: each room's ids are unique, and no id is in
			// both rooms
			List<AbstractMessage> appended = new ArrayList<>(from.getMessages());
			Set<String> appendedIds = requireUniqueMessageIds(appended);
			Set<String> existingIds = requireUniqueMessageIds(into.getMessages());
			if (appendedIds.stream().anyMatch(existingIds::contains)) {
				throw new IllegalStateException("Both chats contain the same message, so they cannot be merged");
			}
			// The destination's last message, which the appended branch follows
			AbstractMessage last = into.getMessages().isEmpty() ? null : into.getMessages().getLast();
			for (AbstractMessage message : appended) {
				// A message with no parent, or one outside the source, is re-parented
				// onto it
				String parentMessageId = ValueUtils.trimToNull(message.getParentMessageId());
				if (parentMessageId == null || !appendedIds.contains(parentMessageId)) {
					message.setParentMessageId(last == null ? null : last.getMessageId());
				}
				// The message moves to the destination; the source row is not saved, so
				// it stays as it was
				message.setRoom(into);
				into.getMessages().add(message);
			}
			// Saved under the locks held; an empty source saves nothing
			if (!appended.isEmpty() && !persist(into, userIdAndType)) {
				throw new IllegalStateException("Unable to save the merged chat " + intoRoomId);
			}
			return appended.size();
		}
	}

	/**
	 * Takes a room's mutation lock, waiting up to the configured time.
	 *
	 * @param room the room, or null for a lock that holds nothing
	 * @return the lock, to close when done
	 * @throws IllegalStateException when the room stays busy for the whole wait
	 */
	public static RoomMutationLock acquireMutationLock(Room room) {
		// No room, nothing to lock
		if (room == null) {
			return RoomMutationLock.NO_OP;
		}
		return acquireMutationLock(room.getId());
	}

	/**
	 * Takes a room's mutation lock by id, waiting up to the configured time. A
	 * thread that holds it already takes it again at once.
	 *
	 * @param roomId the room's id, or null or blank for a lock that holds nothing
	 * @return the lock, to close when done
	 * @throws IllegalStateException when the room stays busy for the whole wait
	 */
	public static RoomMutationLock acquireMutationLock(String roomId) {
		// No room id, nothing to lock
		if (roomId == null || roomId.trim().isEmpty()) {
			return RoomMutationLock.NO_OP;
		}
		// The mutation stripes, apart from the options locks
		return acquireLock(roomId.trim(), LOCAL_LOCKS);
	}

	/**
	 * Takes a room's mutation lock when it frees up within {@code waitMs}, for work
	 * that should not wait the full configured time, such as a request that saves a
	 * stopped agent run's turn while the run's own thread may still hold the room.
	 *
	 * @param roomId the room
	 * @param waitMs how long to wait for the lock; 0 tries once
	 * @return the lock, to close when done, or null when the room stayed busy
	 */
	public static RoomMutationLock tryAcquireMutationLock(String roomId, long waitMs) {
		// No room id, nothing to lock: the caller gets a lock that holds nothing
		if (roomId == null || roomId.trim().isEmpty()) {
			return RoomMutationLock.NO_OP;
		}
		return tryAcquireLock(roomId.trim(), LOCAL_LOCKS, Math.max(0L, waitMs));
	}

	/**
	 * Short lock for read-modify-write of ROOM.OPTIONS. Independent of the mutation
	 * lock, which is held for the whole model call in Room#ask.
	 */
	public static RoomMutationLock acquireOptionsLock(Room room) {
		// No room id, nothing to lock
		if (room == null || room.getId() == null || room.getId().trim().isEmpty()) {
			return RoomMutationLock.NO_OP;
		}
		// Its own key and stripes, so it never waits on a mutation lock that a
		// model call holds
		return acquireLock(room.getId().trim() + ":options", OPTIONS_LOCAL_LOCKS);
	}

	/**
	 * Takes a lock, waiting up to the configured time.
	 *
	 * @return the lock, to close when done
	 * @throws IllegalStateException when it stays busy for the whole wait
	 */
	private static RoomMutationLock acquireLock(String roomId, ReentrantLock[] localLocks) {
		// The configured wait, 5 seconds unless set
		long waitMs = Math.max(0L, getLongProperty(LOCK_WAIT_MS, 5000L));
		RoomMutationLock lock = tryAcquireLock(roomId, localLocks, waitMs);
		// Still busy after the wait: the caller is told to retry
		if (lock == null) {
			throw new IllegalStateException("Room is busy; another request is updating room messages. Please retry.");
		}
		return lock;
	}

	/**
	 * Takes a lock when it frees up within {@code waitMs}. With Redis, an
	 * interrupted thread keeps trying until the wait ends, with its flag still set.
	 *
	 * @return the lock, or null when it stayed busy
	 * @throws IllegalStateException when the thread is interrupted while it waits
	 *                               for a lock in this JVM
	 */
	private static RoomMutationLock tryAcquireLock(String roomId, ReentrantLock[] localLocks, long waitMs) {
		// One server, no Redis: a lock in this JVM, picked by the room id's hash,
		// so two rooms can share one
		if (!RedisConnectionConfig.isRedisEnabled()) {
			ReentrantLock localLock = localLocks[Math.floorMod(roomId.hashCode(), localLocks.length)];
			try {
				// A thread that holds the lock already takes it again at once
				if (!localLock.tryLock(waitMs, TimeUnit.MILLISECONDS)) {
					return null;
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new IllegalStateException("Interrupted while waiting to update room messages", e);
			}
			// Closing it unlocks the stripe
			return new RoomMutationLock(roomId, null, false, localLock);
		}
		// Several servers: the lock lives in Redis. A thread that holds it already
		// takes it again by counting
		Map<String, HeldLock> heldLocks = HELD_LOCKS.get();
		HeldLock held = heldLocks.get(roomId);
		if (held != null) {
			held.count++;
			return new RoomMutationLock(roomId, held, false, null);
		}

		// A random token names this holder, so only it can renew or release the
		// key
		RoomMessageRedisClient redis = redisClient();
		String token = UUID.randomUUID().toString();
		long ttlMs = getLongProperty(LOCK_TTL_MS, 300000L);
		// Tries every 100 ms until the lock is free or the wait is over. The lock
		// expires after ttlMs unless its holder keeps renewing it, so a server
		// that dies does not keep the room forever
		long deadline = System.currentTimeMillis() + waitMs;
		while (true) {
			if (redis.tryAcquireLock(roomId, token, ttlMs)) {
				// Taken: the thread records it for reentrant takes, and a background
				// thread renews it until it is released
				HeldLock newLock = new HeldLock(redis, roomId, token, ttlMs);
				heldLocks.put(roomId, newLock);
				newLock.startRenewal();
				return new RoomMutationLock(roomId, newLock, true, null);
			}
			if (System.currentTimeMillis() >= deadline) {
				return null;
			}
			sleepQuietly(100L);
		}
	}

	/**
	 * Runs the calling thread's write check, if it has one, before a save of
	 * {@code room}.
	 */
	private static void checkWriteGuard(Room room) {
		// Most threads have none; an agent run's thread and its tool threads do
		IRoomWriteGuard guard = WRITE_GUARD.get();
		if (guard != null && room != null) {
			guard.checkCanWrite(room.getId());
		}
	}

	/**
	 * Checks the exact JSON about to be saved, by parsing it back with unpaired
	 * tool calls kept.
	 */
	private static void validateSerializedProjection(Room room, String messageHistory) {
		// Parsed as is: a save keeps unpaired tool calls, so the check does too
		List<AbstractMessage> parsed = parseWithoutSanitizing(room, messageHistory);
		// Ids unique and parent links whole, or this throws
		validateForPersistence(room, parsed);
	}

	/**
	 * Checks that every message has its own id and that every parent link points at
	 * another message in the list.
	 *
	 * @throws IllegalStateException naming the first problem found
	 */
	private static void validateForPersistence(Room room, List<AbstractMessage> messages) {
		// Nothing to check
		if (messages == null || messages.isEmpty()) {
			return;
		}
		// Throws on a null message, a missing id or a repeated id
		Set<String> messageIds = requireUniqueMessageIds(messages);
		for (AbstractMessage message : messages) {
			String parentMessageId = ValueUtils.trimToNull(message.getParentMessageId());
			// A root message has no parent
			if (parentMessageId == null) {
				continue;
			}
			// A message cannot be its own parent
			if (parentMessageId.equals(message.getMessageId())) {
				throw new IllegalStateException("Room message cannot be its own parent: " + parentMessageId);
			}
			// The parent has to be in the same list
			if (!messageIds.contains(parentMessageId)) {
				String roomId = room != null ? room.getId() : "<unknown>";
				throw new IllegalStateException(
						"Room " + roomId + " message parent does not exist: " + parentMessageId);
			}
		}
	}

	/**
	 * Collects the messages' trimmed ids, checking that each message has one and
	 * that none repeats.
	 *
	 * @return the ids; empty for a null list
	 * @throws IllegalStateException on a null message, a missing id or a repeat
	 */
	private static Set<String> requireUniqueMessageIds(List<AbstractMessage> messages) {
		Set<String> messageIds = new HashSet<>();
		// A null list has no ids
		if (messages == null) {
			return messageIds;
		}
		for (AbstractMessage message : messages) {
			// A null entry in the list
			if (message == null) {
				throw new IllegalStateException("Room message list contains a null message.");
			}
			String messageId = ValueUtils.trimToNull(message.getMessageId());
			// A message without an id
			if (messageId == null) {
				throw new IllegalStateException("Room message list contains a message without a messageId.");
			}
			// add returns false when the id is in the set already
			if (!messageIds.add(messageId)) {
				throw new IllegalStateException("Room message list contains duplicate messageId: " + messageId);
			}
		}
		return messageIds;
	}

	/**
	 * Logs each message whose parent is itself or is missing from the list, and
	 * throws nothing, so a saved history with broken links still opens.
	 */
	private static void warnOnBrokenParentLinks(Room room, List<AbstractMessage> messages, Set<String> messageIds) {
		for (AbstractMessage message : messages) {
			String parentMessageId = ValueUtils.trimToNull(message.getParentMessageId());
			// A root message has no parent
			if (parentMessageId == null) {
				continue;
			}
			// Its own parent, or a parent outside the list
			if (parentMessageId.equals(message.getMessageId()) || !messageIds.contains(parentMessageId)) {
				String roomId = room != null ? room.getId() : "<unknown>";
				classLogger.warn("Room {} persisted message {} references a parent that does not exist: {}", roomId,
						message.getMessageId(), parentMessageId);
			}
		}
	}

	/**
	 * Checks messages before they go to the provider: the save checks, plus every
	 * tool result answers a tool call in the list and every tool call has a result,
	 * apart from calls the provider runs itself.
	 *
	 * @throws IllegalStateException naming the unpaired ids
	 */
	private static void validateProviderPayload(Room room, List<AbstractMessage> messages) {
		// Ids unique and parent links whole
		validateForPersistence(room, messages);

		// The ids of every tool call, of the calls the provider runs, and of
		// every tool result
		Set<String> toolCallIds = new HashSet<>();
		Set<String> providerRunCallIds = new HashSet<>();
		Set<String> toolResultIds = new HashSet<>();
		for (AbstractMessage message : messages) {
			for (MessagePart part : message.getParts()) {
				if (part instanceof ToolCallMessagePart) {
					// A tool call; one flagged as a server tool is the provider's to run
					String toolCallId = toolCallId((ToolCallMessagePart) part);
					if (toolCallId != null) {
						toolCallIds.add(toolCallId);
						if (MessageUtils.isServerToolCall(((ToolCallMessagePart) part).getToolCall())) {
							providerRunCallIds.add(toolCallId);
						}
					}
				} else if (part instanceof ToolResultMessagePart) {
					// A tool result names the call it answers
					String toolResultId = toolResultId((ToolResultMessagePart) part);
					if (toolResultId != null) {
						toolResultIds.add(toolResultId);
					}
				}
			}
		}

		// A result whose call is not in the list
		if (!toolCallIds.containsAll(toolResultIds)) {
			Set<String> unmatched = new HashSet<>(toolResultIds);
			unmatched.removeAll(toolCallIds);
			throw new IllegalStateException(
					"Room message payload contains tool results without tool calls: " + unmatched);
		}
		// Every tool call needs a result
		Set<String> unmatched = new HashSet<>(toolCallIds);
		unmatched.removeAll(toolResultIds);
		// A provider runs its own tools. When the model calls one beside ours, the
		// provider waits for our results and runs it in the next request, so until
		// then that call has no result here.
		unmatched.removeAll(providerRunCallIds);
		if (!unmatched.isEmpty()) {
			throw new IllegalStateException("Room message payload contains unresolved tool calls: " + unmatched);
		}
	}

	/**
	 * Parses a JSON array of messages as is, keeping tool calls that have no
	 * result.
	 */
	private static List<AbstractMessage> parseWithoutSanitizing(Room room, String jsonArrayString) {
		// Nothing saved
		if (jsonArrayString == null || jsonArrayString.trim().isEmpty()) {
			return new ArrayList<>();
		}
		JsonArray array = JsonParser.parseString(jsonArrayString).getAsJsonArray();
		List<AbstractMessage> result = new ArrayList<>();
		for (JsonElement element : array) {
			// Each element on its own; one that yields no message is skipped
			AbstractMessage message = MessageUtils.fromJson(element.toString(), room);
			if (message != null) {
				result.add(message);
			}
		}
		return result;
	}

	/** The trimmed id of a tool call part's call; null when there is no call. */
	private static String toolCallId(ToolCallMessagePart part) {
		Map<String, Object> toolCall = part.getToolCall();
		if (toolCall == null) {
			return null;
		}
		// The id as text; a call without an id reads as the text "null"
		return ValueUtils.trimToNull(String.valueOf(toolCall.get("id")));
	}

	/** The trimmed id of the call a tool result answers, or null. */
	private static String toolResultId(ToolResultMessagePart part) {
		ToolResultPart result = part.getToolResult();
		return result == null ? null : ValueUtils.trimToNull(result.getToolCallId());
	}

	/**
	 * Seeds the Redis copy of a room's messages from a read of its row, only when
	 * Redis has no copy.
	 */
	private static void warmRedisProjection(Room room, String messageHistory) {
		// Redis off, or no room id: nothing to seed
		if (room == null || room.getId() == null || !RedisConnectionConfig.isRedisEnabled()) {
			return;
		}
		try {
			RoomMessageRedisClient redis = redisClient();
			long ttlSeconds = redisTtlSeconds();
			// Set only if absent, so a read of an older row never overwrites a copy a
			// later save wrote; the room's version counter counts the change
			if (redis.setMessagesIfAbsent(room.getId(), messageHistory, ttlSeconds)) {
				redis.incrementVersion(room.getId(), ttlSeconds);
			}
		} catch (Exception e) {
			// The copy is optional: a failure is logged and the load goes on
			classLogger.warn("Failed to warm Redis room-message projection for room={}", room.getId(), e);
		}
	}

	/**
	 * Writes a saved room's messages to its Redis copy, after the row is written.
	 */
	private static void updateRedisProjection(Room room, String messageHistory) {
		// Redis off, or no room id: no copy to update
		if (room == null || room.getId() == null || !RedisConnectionConfig.isRedisEnabled()) {
			return;
		}
		try {
			RoomMessageRedisClient redis = redisClient();
			long ttlSeconds = redisTtlSeconds();
			// Overwrites the copy and counts the change; each write restarts both
			// keys' expiry
			redis.setMessages(room.getId(), messageHistory, ttlSeconds);
			redis.incrementVersion(room.getId(), ttlSeconds);
		} catch (Exception e) {
			// A copy that may be stale is deleted, so readers fall back to the row
			classLogger.warn("Failed to update Redis room-message projection for room={}", room.getId(), e);
			invalidateRedisProjection(room);
		}
	}

	/** Deletes the Redis copy of a room's messages, so readers use its row. */
	private static void invalidateRedisProjection(Room room) {
		// Redis off, or no room id: no copy
		if (room == null || room.getId() == null || !RedisConnectionConfig.isRedisEnabled()) {
			return;
		}
		try {
			redisClient().deleteMessages(room.getId());
		} catch (Exception e) {
			// Logged only; the copy still expires after its TTL
			classLogger.warn("Failed to invalidate Redis room-message projection for room={}", room.getId(), e);
		}
	}

	// best-effort: a missing projection just reloads from the DB on next read
	/**
	 * Drops the Redis copy of a room's messages and its version counter, such as
	 * when a room is deleted, closed or merged into another.
	 *
	 * @param roomId the room's id
	 */
	public static void evictRedisProjection(String roomId) {
		// No room id, or Redis off: no copy
		if (roomId == null || !RedisConnectionConfig.isRedisEnabled()) {
			return;
		}
		try {
			redisClient().evictRoom(roomId);
		} catch (Exception e) {
			// Logged only; the copy still expires after its TTL
			classLogger.warn("Failed to evict Redis room-message projection for room={}", roomId, e);
		}
	}

	/**
	 * Drops the Redis copies of several rooms, such as a user's rooms when the
	 * user's session ends.
	 *
	 * @param roomIds the rooms' ids
	 */
	public static void evictRedisProjections(Collection<String> roomIds) {
		// Nothing to drop
		if (roomIds == null || roomIds.isEmpty() || !RedisConnectionConfig.isRedisEnabled()) {
			return;
		}
		// Iterates a copy of the ids; the session cleanup passes a live key set.
		// Each eviction logs its own failure
		for (String roomId : new ArrayList<>(roomIds)) {
			evictRedisProjection(roomId);
		}
	}

	/** The Redis copy's expiry in seconds, from the setting in hours. */
	private static long redisTtlSeconds() {
		long hours = getLongProperty(REDIS_TTL_HOURS, DEFAULT_REDIS_TTL_HOURS);
		// A setting of zero or less uses the default
		return TimeUnit.HOURS.toSeconds(hours > 0 ? hours : DEFAULT_REDIS_TTL_HOURS);
	}

	/**
	 * The shared Redis client for the current settings, built again when the
	 * settings change.
	 *
	 * @return the client
	 * @throws IllegalStateException when Redis is not enabled
	 */
	public static RoomMessageRedisClient redisClient() {
		// The settings are read on every call, so a change takes effect
		RedisConnectionConfig config = RedisConnectionConfig.requireFromDIHelper();
		String cacheKey = config.cacheKey();
		RoomMessageRedisClient client = cachedRedisClient;
		// The cached client fits these settings: no locking needed
		if (client != null && cacheKey.equals(cachedRedisClientKey)) {
			return client;
		}
		// One thread at a time builds a client
		synchronized (RoomMessageStore.class) {
			// Checked again under the class lock: another thread may have built it
			client = cachedRedisClient;
			if (client != null && cacheKey.equals(cachedRedisClientKey)) {
				return client;
			}
			// The factory hands out its shared client for these settings
			RoomMessageRedisClient next = new RoomMessageRedisClient(RedisConnectionFactory.getClient(config));
			cachedRedisClient = next;
			cachedRedisClientKey = cacheKey;
			return next;
		}
	}

	/** A numeric setting; the default when it is missing or not a number. */
	private static long getLongProperty(String key, long defaultValue) {
		String value = Utility.getDIHelperProperty(key);
		// Missing or blank
		if (value == null || value.trim().isEmpty()) {
			return defaultValue;
		}
		try {
			return Long.parseLong(value.trim());
		} catch (NumberFormatException e) {
			// Not a number
			return defaultValue;
		}
	}

	/** Sleeps; an interrupt ends the sleep early and stays set on the thread. */
	private static void sleepQuietly(long millis) {
		try {
			Thread.sleep(millis);
		} catch (InterruptedException e) {
			// The flag stays set for the caller to see
			Thread.currentThread().interrupt();
		}
	}

	/**
	 * One take of a room lock, released by {@link #close()}, so callers use it in
	 * try-with-resources. It holds a local stripe, a share of a Redis lock the
	 * thread holds, or nothing.
	 */
	public static final class RoomMutationLock implements AutoCloseable {
		/** A lock that holds nothing, for a missing room. */
		private static final RoomMutationLock NO_OP = new RoomMutationLock(null, null, false, null);

		/** The lock's key, or null for {@link #NO_OP}. */
		private final String roomId;
		/** The Redis lock this take shares; null for a local or no-op lock. */
		private final HeldLock heldLock;
		/** Whether this take acquired the Redis lock rather than taking it again. */
		private final boolean owner;
		/** The local stripe this take holds; null for a Redis or no-op lock. */
		private final ReentrantLock localLock;
		/** Whether this take was released; a second close does nothing. */
		private boolean closed;

		/** Wraps one take of a lock. */
		private RoomMutationLock(String roomId, HeldLock heldLock, boolean owner, ReentrantLock localLock) {
			this.roomId = roomId;
			this.heldLock = heldLock;
			this.owner = owner;
			this.localLock = localLock;
		}

		/** Releases this take; a Redis lock is released when its last take closes. */
		@Override
		public void close() {
			// Released once only
			if (closed) {
				return;
			}
			closed = true;
			// A local stripe: ReentrantLock counts the holding thread's takes itself,
			// and only that thread can unlock it
			if (localLock != null) {
				localLock.unlock();
				return;
			}
			// Nothing held: the no-op lock
			if (heldLock == null || roomId == null) {
				return;
			}
			// A Redis lock: one take fewer on this thread
			Map<String, HeldLock> heldLocks = HELD_LOCKS.get();
			heldLock.count--;
			// An outer take on this thread still holds the lock
			if (heldLock.count > 0) {
				return;
			}
			// The last take: the key leaves the thread's map, and the map leaves the
			// thread when empty
			heldLocks.remove(roomId);
			if (heldLocks.isEmpty()) {
				HELD_LOCKS.remove();
			}
			// The take that acquired the lock ends its renewal and releases it
			if (owner) {
				heldLock.close();
			}
		}
	}

	/**
	 * A Redis room lock this server holds: its token, how many takes on the holding
	 * thread share it, and the thread that renews it until it is released.
	 */
	private static final class HeldLock implements Closeable {
		/** The client the lock was taken with. */
		private final RoomMessageRedisClient redis;
		/** The lock's key: a room id, with an options suffix for options locks. */
		private final String roomId;
		/** This holder's random token; renewal and release act only on a match. */
		private final String token;
		/** How long the lock lasts after each take or renewal, in ms. */
		private final long ttlMs;
		/** Set on release; volatile, as the renewal thread reads it. */
		private volatile boolean closed;
		/** How many open takes on the holding thread share the lock. */
		private int count = 1;
		/** The thread that renews the lock; null when the TTL is not positive. */
		private Thread renewalThread;

		/** A lock just taken in Redis, with one take. */
		private HeldLock(RoomMessageRedisClient redis, String roomId, String token, long ttlMs) {
			this.redis = redis;
			this.roomId = roomId;
			this.token = token;
			this.ttlMs = ttlMs;
		}

		/**
		 * Starts a daemon thread that renews the lock every third of its TTL, at most
		 * once a second, until the lock is released.
		 */
		private void startRenewal() {
			// A lock with no positive TTL is not renewed
			if (ttlMs <= 0L) {
				return;
			}
			// Renewal keeps the key alive while the holder works, such as through a
			// long model call
			renewalThread = new Thread(() -> {
				// A third of the TTL between renewals, and at least a second
				long sleepMs = Math.max(1000L, ttlMs / 3L);
				// close does not interrupt this thread: it sees the flag after its
				// current sleep and ends
				while (!closed) {
					sleepQuietly(sleepMs);
					// Renews only while the key holds this token; a release meanwhile makes
					// this do nothing
					if (!closed) {
						redis.renewLock(roomId, token, ttlMs);
					}
				}
			}, "room-message-lock-renewal");
			// A daemon thread does not keep the JVM from exiting
			renewalThread.setDaemon(true);
			renewalThread.start();
		}

		/** Ends renewal and deletes the key in Redis if it still holds this token. */
		@Override
		public void close() {
			// The renewal thread stops at its next check
			closed = true;
			// Cleared while the release runs, so a pending interrupt, such as a
			// stop's, cannot cut it short; set again in the finally
			boolean interrupted = Thread.interrupted();
			try {
				// Deletes the key only if it still holds this token
				redis.releaseLock(roomId, token);
			} finally {
				if (interrupted) {
					Thread.currentThread().interrupt();
				}
			}
		}
	}
}
