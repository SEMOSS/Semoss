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

import java.io.File;
import java.io.InterruptedIOException;
import java.io.Serializable;
import java.net.SocketTimeoutException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;
import org.json.JSONArray;
import org.json.JSONObject;

import com.github.f4b6a3.uuid.alt.GUID;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.ToNumberPolicy;
import com.google.gson.reflect.TypeToken;

import prerna.auth.User;
import prerna.cluster.util.ClusterUtil;
import prerna.collaboration.CollaborationUtils;
import prerna.engine.api.IEngine;
import prerna.engine.api.IModelEngine;
import prerna.engine.impl.InternalMCP;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.inferencetracking.reactors.workspaces.AbstractWorkspaceReactor;
import prerna.engine.impl.model.message.AbstractMessage;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.MessageIO;
import prerna.engine.impl.model.message.MessagePart;
import prerna.engine.impl.model.message.MessagePartType;
import prerna.engine.impl.model.message.MessageType;
import prerna.engine.impl.model.message.MessageUtils;
import prerna.engine.impl.model.message.ResponseMessage;
import prerna.engine.impl.model.message.TextMessagePart;
import prerna.engine.impl.model.message.ToolResultMessagePart;
import prerna.engine.impl.model.message.ToolResultPart;
import prerna.engine.impl.model.responses.AskModelEngineResponse;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.playground.PlaygroundUtils;
import prerna.reactor.agent.AgentUseAccess;
import prerna.reactor.agent.exceptions.AgentCancelledException;
import prerna.reactor.agent.mcp.MCPUtility.MCPExecution;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.agent.mcp.ToolActivityDescription;
import prerna.reactor.agent.run.DeferredAgentTools;
import prerna.sablecc2.PixelRunner;
import prerna.sablecc2.comm.PixelJobManager;
import prerna.sablecc2.comm.PixelJobRunner;
import prerna.sablecc2.comm.PixelJobStatus;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.theme.PlaygroundThemeUtils;
import prerna.util.SystemDefaultEngines;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * A chat room: its messages, kept in memory and saved as JSON on the room's
 * row, and the options that name its tools and agent.
 * <p>
 * {@code ask} sends a question to a model and saves the question with the
 * reply. When the reply calls tools, {@code addToolExecutionResult} and
 * {@code addToolExecutionResultWithoutModel} save each result, and
 * {@code continueAfterToolExecutionResults} asks the model again once every
 * call of the batch has one. {@code appendHarnessResponse} saves a reply the
 * platform writes, with no model call.
 * <p>
 * A user's rooms are cached on the user, so a request, an agent run and the
 * run's tool threads can share one Room. To save, these methods take this
 * object's message lock, then the room mutation lock of
 * {@link RoomMessageStore}, reload the messages from the saved copy, and save
 * through {@link RoomMessageStore#persist(Room, String)}. A full prompt sent
 * through {@code ask} is saved by the model engine instead.
 */
public class Room implements Serializable {

	private static final long serialVersionUID = 1L;

	/** Logs the room's errors and warnings, such as a failed model call. */
	private static final Logger classLogger = LogManager.getLogger(Room.class);

	private static final Gson GSON = new GsonBuilder().setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE)
			.disableHtmlEscaping().create();

	private static final Pattern SYSTEM_PROMPT_VARIABLE_PATTERN = Pattern
			.compile("\\{\\{\\s*([A-Z][A-Z0-9_]*)\\s*((?:\\.|\\[)[^}]*)?\\s*\\}\\}");
	private static final Pattern SAFE_SINGLE_STATEMENT_PIXEL = Pattern
			.compile("^\\s*[A-Za-z_][A-Za-z0-9_]*\\s*\\(.*\\)\\s*;?\\s*$", Pattern.DOTALL);

	/**
	 * Room options that fill in a text model call's parameters of the same name
	 * when the call does not set them.
	 */
	private static final List<String> TEXT_MODEL_PARAM_KEYS = List.of("temperature");

	/**
	 * Parameter a one-off ask sets to true to leave the room's tools off the call,
	 * such as the call that names the room. {@link #ask} takes it out of the
	 * parameters before the model call.
	 */
	public static final String WITHOUT_ROOM_TOOLS_PARAM = "__semoss_without_room_tools";

	/**
	 * Per-room in-memory mutex for message mutations. Kept transient because lock
	 * state is not part of persisted room state.
	 */
	private transient ReentrantLock messageLock = new ReentrantLock();

	private String room_id;
	private String userId;
	/**
	 * The login type of the room's owner, beside {@link #userId}; null for a room
	 * whose owner's login type was not known when it was saved.
	 */
	private String userType;
	/**
	 * The room's display name; {@code ask} names an unnamed room after its first
	 * question, cut to 100 characters.
	 */
	private String roomName;
	private String shareId;
	private boolean isActive;
	private Timestamp createdAt;
	private Timestamp updatedAt;
	/**
	 * The room's messages in memory, in the order they were added. Each names its
	 * parent by id, so the list can hold several branches. The list object stays
	 * the same: a refresh from the saved copy clears and refills it.
	 */
	private final List<AbstractMessage> messages = new ArrayList<>();
	private boolean pinned;
	private String projectId;
	// options contains the tools
	private String options; // Stays as string (as from DB)
	private transient Map<String, Object> optionsMap; // Not stored, just for use in code

	private String modelId;
	private String messagesJson;

	private String parentRoomId;

	/**
	 * The insight of the request or agent run using the room; the room's row is
	 * read and saved for its user. Not serialized: each caller sets its own.
	 */
	private transient Insight insight;
	private String roomFolderPath;

	/**
	 * Per-call reverse lookup map: LLM-facing tool name to enriched tool entry
	 * (containing engine metadata and original untruncated function name).
	 * Populated by {@link #getAllToolsJsonForRoom(int)} and consumed by
	 * {@link #updateToolResponseMeta(ResponseMessage)}.
	 */
	// Replaced wholesale on each rebuild so concurrent readers always see a
	// complete map.
	private transient volatile Map<String, Map<String, Object>> toolLookupByLLMName = new HashMap<>();

	/**
	 * Creates an empty room instance. Primarily used for serialization frameworks
	 * and ad-hoc object construction.
	 */
	public Room() {
	}

	/**
	 * Returns the room-level message lock, lazily reinitializing after
	 * deserialization when transient fields are null.
	 */
	private ReentrantLock getMessageLock() {
		// The field initializer sets the lock; a Room read back by Java
		// serialization has none, since the field is transient
		ReentrantLock lock = this.messageLock;
		if (lock != null) {
			return lock;
		}
		// Checked again under this object's monitor, so threads that race here end
		// up with one lock
		synchronized (this) {
			lock = this.messageLock;
			if (lock == null) {
				lock = new ReentrantLock();
				this.messageLock = lock;
			}
		}
		return lock;
	}

	/**
	 * Creates an uncached inference snapshot without changing the source room.
	 * Every message and its parent links are preserved, including media/tool state.
	 * Callers can overlay attachment context and run auxiliary inference without
	 * replacing the source history or its tool-name lookup map.
	 */
	public Room createInferenceSnapshot() {
		ReentrantLock lock = getMessageLock();
		lock.lock();
		try (RoomMessageStore.RoomMutationLock ignored = RoomMessageStore.acquireOptionsLock(this)) {
			Room snapshot = new Room();
			snapshot.room_id = this.room_id;
			snapshot.userId = this.userId;
			snapshot.userType = this.userType;
			snapshot.roomName = this.roomName;
			snapshot.projectId = this.projectId;
			snapshot.modelId = this.modelId;
			snapshot.parentRoomId = this.parentRoomId;
			snapshot.insight = this.insight;
			snapshot.roomFolderPath = this.roomFolderPath;
			snapshot.setOptionsMap(GSON.fromJson(GSON.toJson(getOptionsMap()), new TypeToken<Map<String, Object>>() {
			}.getType()));
			for (AbstractMessage message : this.messages) {
				snapshot.messages.add(MessageUtils.deepCopy(message));
			}
			return snapshot;
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Creates a room from persisted ROOM-table fields.
	 *
	 * @param room_id       room identifier
	 * @param userId        owning user identifier
	 * @param userType      owning user's login type, or null when not known
	 * @param roomName      display name
	 * @param systemMessage ignored legacy parameter retained for constructor
	 *                      compatibility
	 * @param projectId     associated project identifier
	 * @param shareId       share identifier, if shared
	 * @param isActive      whether the room is active
	 * @param createdAt     creation timestamp
	 * @param updatedAt     last update timestamp
	 * @param messagesJson  persisted message history JSON
	 * @param pinned        whether the room is pinned
	 * @param options       room options JSON
	 * @param modelId       model/engine identifier associated to the room
	 * @param parentRoomId  parent room identifier for sub-conversations (nullable)
	 */
	public Room(String room_id, String userId, String userType, String roomName, String systemMessage, String projectId,
			String shareId, boolean isActive, Timestamp createdAt, Timestamp updatedAt, String messagesJson,
			boolean pinned, String options, String modelId, String parentRoomId) {
		this.room_id = room_id;
		this.userId = userId;
		this.userType = userType;
		this.roomName = roomName;
		this.projectId = projectId;
		this.shareId = shareId;
		this.isActive = isActive;
		this.createdAt = createdAt;
		this.updatedAt = updatedAt;
		this.pinned = pinned;
		this.options = options;
		this.modelId = modelId;
		this.parentRoomId = parentRoomId;
		this.messagesJson = messagesJson;
		this.roomFolderPath = roomFolderPath(this.room_id);

		parseMessages();

		// --------- Parse options on object creation -------------
		if (options != null && !options.trim().isEmpty()) {
			try {
				this.optionsMap = GSON.fromJson(options, new TypeToken<Map<String, Object>>() {
				}.getType());
			} catch (Exception e) {
				this.optionsMap = new HashMap<>();
			}
		} else {
			this.optionsMap = new HashMap<>();
		}
	}

	/**
	 * Re-parses {@link #messagesJson} into the in-memory {@link #messages} list.
	 */
	public void parseMessages() {
		setMessagesFromString(this.messagesJson);
	}

	/**
	 * Sends an input message to the provided model engine using default parent
	 * resolution and history persistence behavior.
	 *
	 * @param msg         input message to send
	 * @param modelEngine model engine used for inference
	 * @return assistant response message
	 */
	public ResponseMessage ask(InputMessage msg, IModelEngine modelEngine) {
		// No parent message id: a saved turn follows the room's last message
		return ask(msg, modelEngine, null);
	}

	/**
	 * Sends an input message to the model engine while explicitly targeting a
	 * parent message in the conversation tree.
	 *
	 * @param msg             input message to send
	 * @param modelEngine     model engine used for inference
	 * @param parentMessageId explicit parent message id; when null/blank the latest
	 *                        message is used
	 * @return assistant response message
	 */
	public ResponseMessage ask(InputMessage msg, IModelEngine modelEngine, String parentMessageId) {
		// The turn is added and saved, when the model and the message allow it
		Boolean appendToHistory = true;
		return ask(msg, modelEngine, parentMessageId, appendToHistory);
	}

	/**
	 * Core room ask flow.
	 * <p>
	 * Builds message payload, applies tool metadata, executes model inference, and
	 * optionally appends/persists both input and output in room history.
	 *
	 * @param msg             input message to send
	 * @param modelEngine     model engine used for inference
	 * @param parentMessageId explicit parent message id; when null/blank the latest
	 *                        message is used
	 * @param appendToHistory whether to append and persist messages to room history
	 * @return assistant response message
	 */
	public ResponseMessage ask(InputMessage msg, IModelEngine modelEngine, String parentMessageId,
			Boolean appendToHistory) {
		// This object's message lock comes first and waits with no time limit, so
		// threads sharing this Room queue here; the room mutation lock is taken
		// under it, the same order in every method of this class
		ReentrantLock lock = getMessageLock();
		lock.lock();
		try {
			// The call's parameters start as a copy of the message's, so the steps below
			// leave the message's own map as it is
			Map<String, Object> kwArgMap = new HashMap<>(msg.getParamMap());
			// A one-off ask, such as the one that names the room, can leave the room's
			// tools off; the flag itself never reaches the model
			boolean withoutRoomTools = Boolean.parseBoolean(String.valueOf(kwArgMap.remove(WITHOUT_ROOM_TOOLS_PARAM)));

			// if it is full prompt, process that first.
			if (kwArgMap.containsKey(AbstractModelEngine.FULL_PROMPT)) {
				// The room's tools join the call only when the deferred tool loading flag is
				// on and the ask does not leave them off; otherwise the flag is dropped
				// before the call
				if (!withoutRoomTools && Boolean.TRUE.equals(kwArgMap.get(DeferredAgentTools.RUN_AGENT_PARAM))) {
					appendToolsToParams(kwArgMap, modelEngine);
				} else {
					kwArgMap.remove(DeferredAgentTools.RUN_AGENT_PARAM);
				}
				// AbstractModelEngine.askRoom loads the full prompt into the room and saves it
				// with its reply, under the mutation lock it takes itself
				AskModelEngineResponse llmResponse = modelEngine.askRoom(msg, this, kwArgMap);
				// The caller gets a reply built here from the response, apart from the one
				// askRoom saved
				applyInputUsageFromModelResponse(msg, llmResponse);
				return buildAssistantResponseFromModelResponse(llmResponse, modelEngine, msg);
			}

			// if a specific system message is sent to use, overwrite the existing in the db
			if (msg.getSystemPrompt() != null) {
				// The row updated is the one whose room id is the insight's id, for the
				// user's primary login
				ModelInferenceLogsUtils.setRoomContext(this.insight.getInsightId(),
						User.getPrimaryUserIdAndTypePair(this.insight.getUser()), msg.getSystemPrompt());
			}

			// this will modify tools if name is too large
			if (!withoutRoomTools) {
				appendToolsToParams(kwArgMap, modelEngine);
			}

			// Room options such as temperature fill in parameters the message left unset
			applyTextModelParams(kwArgMap);

			// Whether this turn is added to the room and saved
			boolean persistTurn = shouldPersistTurn(msg, modelEngine);
			// use_history has been read: a Boolean value, or the text false, is taken
			// out of the parameters the provider receives
			Object useHistoryObj = kwArgMap.get("use_history");
			if (useHistoryObj instanceof Boolean) {
				kwArgMap.remove("use_history");
			} else if (useHistoryObj != null && "false".equalsIgnoreCase(useHistoryObj.toString())) {
				kwArgMap.remove("use_history");
			}

			// does the model have keep keep input output off or is use_history false? if so
			// then just ask the model and send the response back.
			if (!persistTurn) {
				// Nothing is saved, so no mutation lock is taken and the room is not
				// refreshed; message_json holds this message alone
				String singleMessageJson = MessageUtils.toJsonArrayWithImageData(Arrays.asList(msg));
				kwArgMap.put("message_json", singleMessageJson);

				// Neither the question nor the reply joins the room
				AskModelEngineResponse llmResponse = modelEngine.askRoom(msg, this, kwArgMap);
				applyInputUsageFromModelResponse(msg, llmResponse);
				return buildAssistantResponseFromModelResponse(llmResponse, modelEngine, msg);
			}

			// The room's row is read and written for the insight's user
			Pair<String, String> userIdAndType = User.getPrimaryUserIdAndTypePair(insight.getUser());
			// The room mutation lock comes second and stays held through the model call,
			// so no other save of this room lands between the refresh below and this
			// turn's save
			try (RoomMessageStore.RoomMutationLock ignored = RoomMessageStore.acquireMutationLock(this)) {
				// The latest saved copy replaces the messages in memory, so the turn builds
				// on every save that came before it
				RoomMessageStore.refreshFromLatestProjection(this, userIdAndType);
				// if we dont have to keep history. then wipe all previous messages.
				if (!modelEngine.keepsConversationHistory()) {
					messages.clear();
				}

				// drop orphan tool_use (cancel mid-tool, crash) before building the outbound
				// branch so providers do not reject the next payload
				RoomMessageStore.normalizeForProviderPayload(this);

				// Set model type and add message to history
				msg.setModel(modelEngine);

				// Set parentMessageId for this message
				// first check that messages is not empty. otherwise its the first message of
				// the thread and parent is null
				if (!messages.isEmpty()) {
					// if a parent message id is passed in, validate it exists and use it.
					if (parentMessageId != null && !parentMessageId.isEmpty()) {
						msg.setParentMessageId(parentMessageId);
					} else {
						// if no parent message id is passed in, use the last message as the parent.
						AbstractMessage lastMsg = messages.get(messages.size() - 1);
						msg.setParentMessageId(lastMsg.getMessageId());
					}
				} else {
					msg.setParentMessageId(null); // first message
				}

				ResponseMessage response = null;
				try {
					// The provider payload: the branch from the root to this question, checked
					// and cut to the provider's context
					String messageJsonString = RoomMessageStore.messageHistoryWithNewMessage(this, msg);
					kwArgMap.put("message_json", messageJsonString);

					// The model call runs with both locks held; the question and the reply join
					// the room only after it returns
					AskModelEngineResponse llmResponse = modelEngine.askRoom(msg, this, kwArgMap);
					// The question gets the call's token counts, and the reply becomes its child
					applyInputUsageFromModelResponse(msg, llmResponse);
					response = buildAssistantResponseFromModelResponse(llmResponse, modelEngine, msg);
				} catch (Exception e) {
					// A failure here adds nothing to the room and saves nothing. A stop is
					// logged without its trace; any other failure is an error
					if (wasStopped(e)) {
						classLogger.info("Stopped running new message in room {}: {}", Utility.cleanLogString(room_id),
								Utility.cleanLogString(e.getMessage()));
					} else {
						classLogger.error("Error running new message in room", e);
					}
					throw e;
				}
				// on success, add the message
				if (appendToHistory) {
					messages.add(msg);
					messages.add(response);
				}

				// Save the old (before) roomName for comparison
				String prevRoomName = this.roomName;

				// Try to infer/set roomName if missing
				if (prevRoomName == null || prevRoomName.trim().isEmpty()) {
					for (AbstractMessage m : this.messages) {
						if (m instanceof InputMessage) {
							InputMessage im = (InputMessage) m;
							String prompt = im.getInputUIPrompt();
							if (prompt != null && !prompt.trim().isEmpty()) {
								this.roomName = prompt.substring(0, Math.min(prompt.length(), 100));
								break;
							}
						}
					}
				}

				// Persist message history - room name was just updated
				if (appendToHistory) {
					// During an agent run, persist first runs the thread's write guard, which
					// throws once the run is cancelled: the turn is not saved and stays in
					// memory only, until the next refresh replaces it with the saved copy
					if ((prevRoomName == null || prevRoomName.trim().isEmpty()) && this.roomName != null
							&& !this.roomName.trim().isEmpty()) {
						// Only update with room name if we just set it now!
						RoomMessageStore.persist(this, userIdAndType, this.roomName, modelEngine.getEngineId());
					} else {
						// Otherwise, regular update
						RoomMessageStore.persist(this, userIdAndType);
					}
				}
				return response;
			}
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Returns whether a turn should be appended to room history. This is shared by
	 * live asks and FE-driven cancel persistence so both paths honor the same
	 * retention controls.
	 */
	public static boolean shouldPersistTurn(InputMessage msg, IModelEngine modelEngine) {
		Map<String, Object> paramMap = msg.getParamMap();
		// A full prompt is never kept as a turn of the room
		if (paramMap != null && paramMap.containsKey(AbstractModelEngine.FULL_PROMPT)) {
			return false;
		}
		// The model does not keep its input and output
		if (!modelEngine.keepInputOutput()) {
			return false;
		}

		// use_history decides: a Boolean as it is, a text value unless it is false,
		// and no value keeps the turn
		Object useHistoryObj = paramMap == null ? null : paramMap.get("use_history");
		if (useHistoryObj instanceof Boolean) {
			return (Boolean) useHistoryObj;
		}
		return useHistoryObj == null || !"false".equalsIgnoreCase(useHistoryObj.toString());
	}

	public ResponseMessage commitPrebuiltTurn(InputMessage msg, IModelEngine modelEngine, String parentMessageId,
			List<Map<String, Object>> responseParts, String hiddenMessage, List<AbstractMessage> extrasOut) {
		ReentrantLock lock = getMessageLock();
		lock.lock();
		try {
			ResponseMessage response = MessageUtils.buildResponseMessageFromParts(responseParts);
			response.setModel(modelEngine);
			response.setRoom(this);
			response.setParentMessageId(msg.getMessageId());

			if (!shouldPersistTurn(msg, modelEngine)) {
				return response;
			}

			Pair<String, String> userIdAndType = User.getPrimaryUserIdAndTypePair(insight.getUser());
			try (RoomMessageStore.RoomMutationLock ignored = RoomMessageStore.acquireMutationLock(this)) {
				RoomMessageStore.refreshFromLatestProjection(this, userIdAndType);
				if (!modelEngine.keepsConversationHistory()) {
					messages.clear();
				}
				RoomMessageStore.normalizeForProviderPayload(this);

				msg.setModel(modelEngine);
				if (!messages.isEmpty()) {
					if (parentMessageId != null && !parentMessageId.isEmpty()) {
						msg.setParentMessageId(parentMessageId);
					} else {
						AbstractMessage lastMsg = messages.get(messages.size() - 1);
						msg.setParentMessageId(lastMsg.getMessageId());
					}
				} else {
					msg.setParentMessageId(null);
				}
				response.setParentMessageId(msg.getMessageId());

				messages.add(msg);
				messages.add(response);

				if (hiddenMessage != null && !hiddenMessage.isEmpty()
						&& response.getMessageType() == MessageType.RESPONSE_TEXT) {
					MessageUtils.appendHiddenPair(this, modelEngine, hiddenMessage, response.getMessageId(), extrasOut);
				}

				String prevRoomName = roomName;
				if (prevRoomName == null || prevRoomName.trim().isEmpty()) {
					for (AbstractMessage m : messages) {
						if (m instanceof InputMessage) {
							String prompt = ((InputMessage) m).getInputUIPrompt();
							if (prompt != null && !prompt.trim().isEmpty()) {
								roomName = prompt.substring(0, Math.min(prompt.length(), 100));
								break;
							}
						}
					}
				}
				if ((prevRoomName == null || prevRoomName.trim().isEmpty()) && roomName != null
						&& !roomName.trim().isEmpty()) {
					RoomMessageStore.persist(this, userIdAndType, roomName, modelEngine.getEngineId());
				} else {
					RoomMessageStore.persist(this, userIdAndType);
				}
			}
			return response;
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Adds a tool execution result to the active tool-call context and, when all
	 * pending tool calls are satisfied, invokes the model for the follow-up
	 * assistant response.
	 *
	 * @param toolCallId            tool call identifier being fulfilled
	 * @param toolName              tool name used for execution
	 * @param toolExecutionResponse serialized tool output
	 * @param toolParameterValues   parameters provided to the tool call
	 * @param paramValuesMap        model parameter map used when continuing the
	 *                              assistant turn
	 * @param parentMessageId       optional parent message id anchoring the branch
	 * @param modelEngine           model engine used for follow-up inference
	 * @param insight               insight context used for persistence
	 * @param toolStatus            execution status for the tool result
	 * @return model response when all tool calls are fulfilled; otherwise
	 *         {@code null}
	 * @throws IllegalStateException    if no compatible tool-call context is
	 *                                  present
	 * @throws IllegalArgumentException if {@code toolCallId} does not match the
	 *                                  current assistant tool-call payload
	 */
	public AskModelEngineResponse addToolExecutionResult(String toolCallId, String toolName,
			String toolExecutionResponse, Map<String, Object> toolParameterValues, Map<String, Object> paramValuesMap,
			String parentMessageId, IModelEngine modelEngine, Insight insight, String toolStatus) {
		// The message lock first; addToolExecutionResultInternal takes the mutation
		// lock under it
		ReentrantLock lock = getMessageLock();
		lock.lock();
		try {
			// The model is asked when this result completes the batch
			return addToolExecutionResultInternal(toolCallId, toolName, toolExecutionResponse, toolParameterValues,
					paramValuesMap, parentMessageId, modelEngine, insight, toolStatus, true, null);
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Adds a tool execution result like the overload without
	 * {@code prebuiltResponse}. When the result completes the batch and
	 * {@code prebuiltResponse} is given, that reply is saved after the results in
	 * place of a model call. Returns the model's response, or null when no model
	 * was asked.
	 */
	// Prebuilt-reply overload: when all tools are answered, slots in
	// prebuiltResponse instead of calling the LLM.
	public AskModelEngineResponse addToolExecutionResult(String toolCallId, String toolName,
			String toolExecutionResponse, Map<String, Object> toolParameterValues, Map<String, Object> paramValuesMap,
			String parentMessageId, IModelEngine modelEngine, Insight insight, String toolStatus,
			ResponseMessage prebuiltResponse) {
		// The message lock first; addToolExecutionResultInternal takes the mutation
		// lock under it
		ReentrantLock lock = getMessageLock();
		lock.lock();
		try {
			// When this result completes the batch, a given prebuilt reply is saved in
			// place of a model call
			return addToolExecutionResultInternal(toolCallId, toolName, toolExecutionResponse, toolParameterValues,
					paramValuesMap, parentMessageId, modelEngine, insight, toolStatus, true, prebuiltResponse);
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Adds a tool execution result to the active tool-call context and persists it
	 * without invoking the model. Used by durable agent HITL resumes so the worker
	 * owns the follow-up model call.
	 */
	public void addToolExecutionResultWithoutModel(String toolCallId, String toolName, String toolExecutionResponse,
			Map<String, Object> toolParameterValues, String parentMessageId, IModelEngine modelEngine, Insight insight,
			String toolStatus) {
		// The message lock first; addToolExecutionResultInternal takes the mutation
		// lock under it
		ReentrantLock lock = getMessageLock();
		lock.lock();
		try {
			// The result is saved and the model is not asked, even when the batch is
			// complete; the caller continues with continueAfterToolExecutionResults
			addToolExecutionResultInternal(toolCallId, toolName, toolExecutionResponse, toolParameterValues, null,
					parentMessageId, modelEngine, insight, toolStatus, false, null);
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Continues from a completed tool-result input message. Returns {@code null}
	 * when the tool-call batch is still incomplete.
	 */
	public AskModelEngineResponse continueAfterToolExecutionResults(Map<String, Object> paramValuesMap,
			String parentMessageId, IModelEngine modelEngine, Insight insight) {
		// No system prompt: the results message keeps the one it holds
		return continueAfterToolExecutionResults(paramValuesMap, parentMessageId, modelEngine, insight, null);
	}

	/**
	 * Continue with an explicit system prompt, preserving all tool-result parts.
	 */
	public AskModelEngineResponse continueAfterToolExecutionResults(Map<String, Object> paramValuesMap,
			String parentMessageId, IModelEngine modelEngine, Insight insight, String systemPrompt) {
		// No prebuilt reply: a complete batch gets a model call
		return continueAfterToolExecutionResults(paramValuesMap, parentMessageId, modelEngine, insight, systemPrompt,
				null);
	}

	/**
	 * Append current harness status after the completed tool results, keeping the
	 * system prompt stable.
	 */
	public AskModelEngineResponse continueAfterToolExecutionResultsWithRuntimeContext(
			Map<String, Object> paramValuesMap, String parentMessageId, IModelEngine modelEngine, Insight insight,
			String systemPrompt, String runtimeContext) {
		// No prebuilt reply: a complete batch gets a model call, with runtimeContext
		// after the results
		return continueAfterToolExecutionResults(paramValuesMap, parentMessageId, modelEngine, insight, systemPrompt,
				null, runtimeContext, null);
	}

	/**
	 * What a person sent while a tool batch ran, for the model to read with the
	 * batch's results. The room calls it while it holds its locks, once the saved
	 * copy is read and every call of the batch has a result.
	 */
	public interface MessagesAfterTools {

		/**
		 * Takes the messages to read now, oldest first. A message taken is the caller's
		 * alone, and nothing else reads or starts it, until {@link #saved} or
		 * {@link #notSaved} is called.
		 *
		 * @return the messages taken; empty when none can be read now
		 */
		List<MessageAfterTools> take();

		/**
		 * The messages taken are in the room: saved in the batch's results message.
		 *
		 * @param messageId the results message's id
		 */
		void saved(String messageId);

		/** The messages taken were not saved, so the model does not read them. */
		void notSaved();
	}

	/**
	 * One message a person sent while a tool batch ran.
	 *
	 * @param text   what the model reads
	 * @param uiText the words the person typed, which the room shows
	 * @param shown  what the results message keeps about it for people, as one
	 *               entry of {@link InputMessage#AGENT_STEERS}
	 */
	public record MessageAfterTools(String text, String uiText, Map<String, Object> shown) {
	}

	/**
	 * Continues a finished tool batch as
	 * {@link #continueAfterToolExecutionResultsWithRuntimeContext} does, with what
	 * the person sent while the tools ran in place of the harness status. Their
	 * words follow the last result as text of their own and are saved before the
	 * model is asked.
	 */
	public AskModelEngineResponse continueAfterToolExecutionResultsWithUserMessages(Map<String, Object> paramValuesMap,
			String parentMessageId, IModelEngine modelEngine, Insight insight, String systemPrompt,
			MessagesAfterTools userMessages) {
		// No prebuilt reply and no status: a complete batch gets a model call
		return continueAfterToolExecutionResults(paramValuesMap, parentMessageId, modelEngine, insight, systemPrompt,
				null, null, userMessages);
	}

	/**
	 * Append an evidence-based harness result, retaining the model's preceding
	 * message for audit.
	 */
	public ResponseMessage appendHarnessResponse(String text, String parentMessageId, IModelEngine modelEngine,
			Insight insight) {
		// The message lock, then the room mutation lock, as in ask
		ReentrantLock lock = getMessageLock();
		lock.lock();
		try {
			// The room's row is read and written for the insight's user
			Pair<String, String> userIdAndType = User.getPrimaryUserIdAndTypePair(insight.getUser());
			try (RoomMessageStore.RoomMutationLock ignored = RoomMessageStore.acquireMutationLock(this)) {
				// The caller's insight is attached, and the latest saved copy replaces the
				// messages in memory
				this.insight = insight;
				RoomMessageStore.refreshFromLatestProjection(this, userIdAndType);
				// A text reply the platform writes, with no model call: a child of
				// parentMessageId, with a transaction id of its own
				ResponseMessage response = ResponseMessage.text(text);
				response.setRoom(this);
				response.setModel(modelEngine);
				response.setParentMessageId(parentMessageId);
				response.setPlatformGenerated(true);
				response.setTransactionId(GUID.v7().toUUID().toString());
				// Added and saved; during an agent run the save throws once the run is
				// cancelled, and the reply is not saved
				messages.add(response);
				RoomMessageStore.persist(this, userIdAndType);
				return response;
			}
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Flags a message so provider requests replace tool payloads at and above it
	 * with a placeholder. Stored history is unchanged. Returns false when the
	 * message is missing or already flagged.
	 */
	public boolean markPruneToolsAbove(String messageId, Insight insight) {
		ReentrantLock lock = getMessageLock();
		lock.lock();
		try {
			Pair<String, String> userIdAndType = User.getPrimaryUserIdAndTypePair(insight.getUser());
			try (RoomMessageStore.RoomMutationLock ignored = RoomMessageStore.acquireMutationLock(this)) {
				this.insight = insight;
				RoomMessageStore.refreshFromLatestProjection(this, userIdAndType);
				for (AbstractMessage message : messages) {
					if (messageId.equals(message.getMessageId())) {
						if (message.getPruneToolsAbove()) {
							return false;
						}
						message.setPruneToolsAbove(true);
						RoomMessageStore.persist(this, userIdAndType);
						return true;
					}
				}
				return false;
			}
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Adds a sibling of the newest tool-results message under the given tool call,
	 * with the largest results replaced by a short note until about tokensToFree
	 * (chars / 4) is freed; at least the largest result is replaced. The original
	 * stays stored but off the active branch. Returns how many results were
	 * replaced; 0 means nothing was forked.
	 */
	public int forkToolResultsWithStubs(String toolCallMessageId, long tokensToFree, int minStubChars,
			Insight insight) {
		ReentrantLock lock = getMessageLock();
		lock.lock();
		try {
			Pair<String, String> userIdAndType = User.getPrimaryUserIdAndTypePair(insight.getUser());
			try (RoomMessageStore.RoomMutationLock ignored = RoomMessageStore.acquireMutationLock(this)) {
				this.insight = insight;
				RoomMessageStore.refreshFromLatestProjection(this, userIdAndType);
				ToolExecutionContext context = findToolExecutionContext(
						resolveToolContinuationMessageId(toolCallMessageId));
				InputMessage original = findToolResultsMessage(context.toolResponse, context.toolResponseIdx);
				if (context.toolResponse.getGoogleInteractions() != null) {
					return 0;
				}
				if (original == null) {
					return 0;
				}
				InputMessage fork = MessageUtils.deepCopy(original);
				List<ToolResultPart> results = new ArrayList<>();
				for (MessagePart part : fork.getParts()) {
					if (part instanceof ToolResultMessagePart trPart && trPart.getToolResult() != null
							&& trPart.getToolResult().getOutput() != null
							&& trPart.getToolResult().getOutput().length() >= minStubChars) {
						results.add(trPart.getToolResult());
					}
				}
				results.sort((a, b) -> Integer.compare(b.getOutput().length(), a.getOutput().length()));
				int replaced = 0;
				long freed = 0;
				for (ToolResultPart result : results) {
					if (replaced > 0 && freed >= tokensToFree) {
						break;
					}
					int chars = result.getOutput().length();
					result.setOutput("[tool result too large for the model context: " + chars
							+ " chars, not sent. Re-run with a narrower query or read it in parts"
							+ " (e.g. ReadFile offset/limit).]");
					freed += chars / 4;
					replaced++;
				}
				if (replaced == 0) {
					return 0;
				}
				fork.setMessageId(GUID.v7().toUUID().toString());
				fork.setParentMessageId(original.getParentMessageId());
				fork.setTokensInMessage(0);
				fork.setRoom(this);
				messages.add(fork);
				RoomMessageStore.persist(this, userIdAndType);
				classLogger.info("Forked tool results room={} original={} fork={} replaced={} freedTokens~{}", getId(),
						original.getMessageId(), fork.getMessageId(), replaced, freed);
				return replaced;
			}
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Continues a tool batch once all its tools finish: saves
	 * {@code prebuiltResponse} as the reply, with no model request, when given;
	 * otherwise asks the model.
	 */
	public AskModelEngineResponse continueAfterToolExecutionResults(Map<String, Object> paramValuesMap,
			String parentMessageId, IModelEngine modelEngine, Insight insight, String systemPrompt,
			ResponseMessage prebuiltResponse) {
		// No runtime context: nothing is added after the results
		return continueAfterToolExecutionResults(paramValuesMap, parentMessageId, modelEngine, insight, systemPrompt,
				prebuiltResponse, null, null);
	}

	/**
	 * Continues a tool batch from its saved results, once every call of the batch
	 * has one. The results message gets {@code systemPrompt}, when given, as its
	 * first part, and {@code runtimeContext} after the results unless a provider
	 * tool of the batch is still waiting, the text is there already, or the
	 * message holds what the person sent while the tools ran, which
	 * {@code userMessages} adds. Then the model is asked, or
	 * {@code prebuiltResponse}, when given, is saved as the reply. The message lock
	 * and the room mutation lock stay held through the model call. Returns the
	 * model's response, or null when a call of the batch has no result yet or a
	 * prebuilt reply was saved.
	 */
	private AskModelEngineResponse continueAfterToolExecutionResults(Map<String, Object> paramValuesMap,
			String parentMessageId, IModelEngine modelEngine, Insight insight, String systemPrompt,
			ResponseMessage prebuiltResponse, String runtimeContext, MessagesAfterTools userMessages) {
		// The message lock, then the room mutation lock, as in ask; both stay held
		// through the model call
		ReentrantLock lock = getMessageLock();
		lock.lock();
		try {
			// The room's row is read and written for the insight's user
			Pair<String, String> userIdAndType = User.getPrimaryUserIdAndTypePair(insight.getUser());
			try (RoomMessageStore.RoomMutationLock ignored = RoomMessageStore.acquireMutationLock(this)) {
				// The caller's insight is attached, and the latest saved copy replaces the
				// messages in memory, with every result the batch's tool threads saved
				this.insight = insight;
				RoomMessageStore.refreshFromLatestProjection(this, userIdAndType);
				if (messages.isEmpty()) {
					throw new IllegalStateException("No messages to match tool call context");
				}

				// The tool calls to continue from: the latest assistant message with tool
				// calls on the branch that ends at parentMessageId, or at the last message
				String lastMessageId = resolveToolContinuationMessageId(parentMessageId);
				ToolExecutionContext context = findToolExecutionContext(lastMessageId);
				// The batch's results message, which follows the tool calls
				InputMessage toolResultsMessage = findToolResultsMessage(context.toolResponse, context.toolResponseIdx);
				if (toolResultsMessage == null) {
					throw new IllegalStateException("No tool execution result message found to continue.");
				}
				// A call of the batch still has no result: the room is saved as read,
				// nothing is asked, and null tells the caller the batch is incomplete
				if (!allToolCallsAnswered(context.toolResponse, context.toolResponseIdx, null)) {
					RoomMessageStore.persist(this, userIdAndType);
					return null;
				}
				// The caller's system prompt replaces any the results message holds, and
				// comes first
				if (systemPrompt != null) {
					var parts = new ArrayList<>(toolResultsMessage.getParts());
					parts.removeIf(part -> part instanceof prerna.engine.impl.model.message.SystemMessagePart);
					parts.addFirst(new prerna.engine.impl.model.message.SystemMessagePart(systemPrompt));
					toolResultsMessage.setParts(parts);
					toolResultsMessage.normalizeForWrite();
				}
				// A provider tool the model called beside ours is still waiting: the provider
				// runs it only when the message carrying our results holds nothing else.
				boolean providerToolWaits = hasPendingProviderToolCall(context.toolResponse);
				// What the person sent while the tools ran is read here, after the tools and
				// before the model is asked
				if (userMessages != null && !providerToolWaits) {
					addUserMessages(toolResultsMessage, userMessages, userIdAndType);
				}
				// No status beside the person's words: they are the last thing the model reads
				// in this request, and the status comes back with the next results
				if (runtimeContext != null && !runtimeContext.isBlank() && !providerToolWaits
						&& toolResultsMessage.getOrnament(InputMessage.AGENT_STEERS) == null
						&& toolResultsMessage.getParts().stream().noneMatch(part -> part instanceof TextMessagePart text
								&& runtimeContext.equals(text.getText()))) {
					// TEXT must follow every TOOL_RESULT: provider adapters emit it as trailing
					// user content.
					// Preserve earlier inputs and any status already sent; retries must not rewrite
					// history.
					toolResultsMessage.addPart(new TextMessagePart(runtimeContext));
					toolResultsMessage.normalizeForWrite();
				}
				// Asks the model, or uses the prebuilt reply, and saves the reply after the
				// results; a failed model call removes nothing, since every result is saved
				return continueFromToolResultsMessage(context.toolResponseIdx, toolResultsMessage, paramValuesMap,
						modelEngine, userIdAndType, false, prebuiltResponse, null, true, false);
			}
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Adds what the person sent while the tools ran to the batch's results message:
	 * one text part straight after the last result, which is the place every
	 * provider takes a person's words in, and what the room shows for each message
	 * under {@link InputMessage#AGENT_STEERS}. The room is saved before the model
	 * is asked, so a message the run read is in the room whatever becomes of the
	 * request. A save that fails takes the words back out, and the messages stay
	 * waiting. The caller holds the room's locks.
	 */
	private void addUserMessages(InputMessage toolResultsMessage, MessagesAfterTools userMessages,
			Pair<String, String> userIdAndType) {
		// Read once per results message: one that holds a person's words already takes
		// no more, and what waits is read with the next results
		if (toolResultsMessage.getOrnament(InputMessage.AGENT_STEERS) != null) {
			return;
		}
		List<MessageAfterTools> taken = userMessages.take();
		if (taken == null || taken.isEmpty()) {
			return;
		}
		List<MessagePart> partsBefore = toolResultsMessage.getParts();
		boolean saved = false;
		try {
			// One text part, oldest message first, with a blank line between two
			StringBuilder text = new StringBuilder();
			StringBuilder uiText = new StringBuilder();
			List<Map<String, Object>> shown = new ArrayList<>();
			for (MessageAfterTools message : taken) {
				if (!shown.isEmpty()) {
					text.append("\n\n");
					uiText.append("\n\n");
				}
				text.append(message.text());
				uiText.append(message.uiText());
				shown.add(message.shown());
			}
			// Straight after the last result, so it is the message's first text
			List<MessagePart> parts = new ArrayList<>(partsBefore);
			int afterResults = 0;
			for (int i = 0; i < parts.size(); i++) {
				if (parts.get(i) instanceof ToolResultMessagePart) {
					afterResults = i + 1;
				}
			}
			parts.add(afterResults, new TextMessagePart(text.toString(), uiText.toString()));
			toolResultsMessage.setParts(parts);
			toolResultsMessage.setOrnament(InputMessage.AGENT_STEERS, shown);
			toolResultsMessage.normalizeForWrite();
			// During an agent run the save throws once the run is stopped
			saved = RoomMessageStore.persist(this, userIdAndType);
		} finally {
			if (saved) {
				userMessages.saved(toolResultsMessage.getMessageId());
			} else {
				toolResultsMessage.setParts(partsBefore);
				toolResultsMessage.removeOrnament(InputMessage.AGENT_STEERS);
				toolResultsMessage.normalizeForWrite();
				userMessages.notSaved();
			}
		}
	}

	/**
	 * Records one tool call's result in the batch's results message. When
	 * {@code continueWhenReady} is set and the result completes the batch, the
	 * reply comes from the model, or is {@code prebuiltResponse} when given, and is
	 * saved after the results; otherwise the result is saved alone. A call that
	 * already has a result adds nothing. The caller holds the message lock; this
	 * takes the room mutation lock under it and keeps it through the model call.
	 * Returns the model's response, or null when no model was asked.
	 */
	private AskModelEngineResponse addToolExecutionResultInternal(String toolCallId, String toolName,
			String toolExecutionResponse, Map<String, Object> toolParameterValues, Map<String, Object> paramValuesMap,
			String parentMessageId, IModelEngine modelEngine, Insight insight, String toolStatus,
			boolean continueWhenReady, ResponseMessage prebuiltResponse) {
		// The caller holds the message lock; the room's row is read and written for
		// the insight's user
		Pair<String, String> userIdAndType = User.getPrimaryUserIdAndTypePair(insight.getUser());
		// The mutation lock covers the refresh, this result and its save, and the
		// model call when this result completes the batch
		try (RoomMessageStore.RoomMutationLock ignored = RoomMessageStore.acquireMutationLock(this)) {
			// The caller's insight is attached, and the latest saved copy replaces the
			// messages in memory, so results other tool threads saved are read first
			this.insight = insight;
			RoomMessageStore.refreshFromLatestProjection(this, userIdAndType);
			if (messages.isEmpty()) {
				throw new IllegalStateException("No messages to match tool call context");
			}

			// The tool calls this result answers: the latest assistant message with tool
			// calls on the branch that ends at parentMessageId, or at the last message
			String lastMessageId = resolveToolContinuationMessageId(parentMessageId);
			ToolExecutionContext context = findToolExecutionContext(lastMessageId);
			// The call id must be one of that message's tool calls
			validateToolCallId(context.toolResponse, toolCallId);

			// The result is recorded under the tool call's own name when the submitted
			// name differs
			String effectiveToolName = toolName;
			String recordedToolName = recordedToolName(context.toolResponse, toolCallId);
			if (recordedToolName != null && !recordedToolName.equals(toolName)) {
				classLogger.warn(
						"Tool name '{}' submitted for toolCallId={} does not match the recorded name '{}'; recording the tool call's own name.",
						toolName, toolCallId, recordedToolName);
				effectiveToolName = recordedToolName;
			}

			// The room already holds a result for this call: nothing is added, the room
			// is saved as read, and null comes back
			if (hasToolCallBeenAnswered(toolCallId)) {
				classLogger.warn(
						"Skipping duplicate tool execution result for toolCallId={} (toolName={}) on parentMessageId={}",
						toolCallId, effectiveToolName, context.toolResponse.getMessageId());
				RoomMessageStore.persist(this, userIdAndType);
				return null;
			}

			// The batch's results message, when an earlier result of the batch made it
			InputMessage toolResultsMessage = findToolResultsMessage(context.toolResponse, context.toolResponseIdx);
			// Which change this call makes, so a failed model call can take back just
			// that one
			boolean isToolResultsInputMessage = false;
			boolean appendedPartThisCall = false;

			// Idempotency guard: reuse the existing carrier if toolCallId was already
			// answered, to avoid duplicate tool_result blocks.
			InputMessage existingCarrier = null;
			for (int i = context.toolResponseIdx + 1; i < messages.size(); ++i) {
				AbstractMessage m = messages.get(i);
				if (m instanceof ResponseMessage) {
					break;
				}
				if (m instanceof InputMessage && m.hasToolResultPart()) {
					for (MessagePart p : m.getParts()) {
						if (p instanceof ToolResultMessagePart) {
							ToolResultPart tr = ((ToolResultMessagePart) p).getToolResult();
							if (tr != null && toolCallId.equals(tr.getToolCallId())) {
								existingCarrier = (InputMessage) m;
								break;
							}
						}
					}
					if (existingCarrier != null) {
						break;
					}
				}
			}

			if (existingCarrier != null) {
				// Duplicate submission - reuse the existing message instead of appending a
				// second part.
				toolResultsMessage = existingCarrier;
			} else if (toolResultsMessage == null) {
				// The batch's first result: a results message is built for it, a child of
				// the tool calls, with the room's system prompt, flagged not visible
				isToolResultsInputMessage = true;
				toolResultsMessage = InputMessage
						.builder(this).withSystemPrompt(this.getSystemPromptForModel()).withToolResult(toolCallId,
								effectiveToolName, toolExecutionResponse, toolParameterValues, toolStatus, false)
						.withModelType(modelEngine.getModelType()).build();
				toolResultsMessage.setParentMessageId(context.toolResponse.getMessageId());
				toolResultsMessage.setModel(modelEngine);
				toolResultsMessage.setVisible(false);
			} else {
				// A later result of the batch joins the results message as one more part
				toolResultsMessage.addPart(new ToolResultMessagePart(new ToolResultPart(toolCallId, effectiveToolName,
						toolExecutionResponse, toolParameterValues, toolStatus, false)));
				toolResultsMessage.normalizeForWrite();
				appendedPartThisCall = true;
			}

			// Only a results message built here is added to the room; a part joined to
			// an existing one is in it already
			if (isToolResultsInputMessage) {
				messages.add(toolResultsMessage);
			}
			// No model call is wanted, or a call of the batch still has no result: this
			// result is saved, and null comes back
			if (!continueWhenReady
					|| !allToolCallsAnswered(context.toolResponse, context.toolResponseIdx, toolCallId)) {
				RoomMessageStore.persist(this, userIdAndType);
				return null;
			}
			// This result completes the batch: the reply comes from the model, or is the
			// prebuilt reply, and is saved with the results. A failed model call takes
			// this call's change back out of memory, since it was not saved yet
			return continueFromToolResultsMessage(context.toolResponseIdx, toolResultsMessage, paramValuesMap,
					modelEngine, userIdAndType, true, prebuiltResponse, toolCallId, isToolResultsInputMessage,
					appendedPartThisCall);
		}
	}

	private String resolveToolContinuationMessageId(String parentMessageId) {
		if (parentMessageId != null && !parentMessageId.isEmpty()) {
			return parentMessageId;
		}
		AbstractMessage lastMsg = messages.get(messages.size() - 1);
		return lastMsg.getMessageId();
	}

	private ToolExecutionContext findToolExecutionContext(String lastMessageId) {
		ResponseMessage toolResponse = null;
		List<AbstractMessage> branchMessages = MessageUtils.getMessageBranchFromParent(messages, lastMessageId);
		for (int i = branchMessages.size() - 1; i >= 0; --i) {
			AbstractMessage m = branchMessages.get(i);
			if (m instanceof ResponseMessage) {
				if (((ResponseMessage) m).hasToolResponses() || m.hasToolCallPart()) {
					toolResponse = (ResponseMessage) m;
					break;
				} else if (m.hasTextPart()) {
					break;
				}
			} else if (m instanceof InputMessage) {
				if (m.hasToolResultPart()) {
					continue;
				}
				break;
			}
		}
		if (toolResponse == null) {
			throw new IllegalStateException(
					"No previous assistant tool_calls (RESPONSE_TOOL) message found immediately before tool execution(s).");
		}

		int toolResponseIdx = -1;
		for (int i = messages.size() - 1; i >= 0; --i) {
			AbstractMessage m = messages.get(i);
			if (m != null && toolResponse.getMessageId().equals(m.getMessageId())) {
				toolResponseIdx = i;
				break;
			}
		}
		if (toolResponseIdx < 0) {
			throw new IllegalStateException("Unable to locate tool response message in room history.");
		}
		return new ToolExecutionContext(toolResponse, toolResponseIdx);
	}

	private static void validateToolCallId(ResponseMessage toolResponse, String toolCallId) {
		for (Map<String, Object> toolCall : toolResponse.getToolResponses()) {
			String thisId = String.valueOf(toolCall.get("id"));
			if (toolCallId.equals(thisId)) {
				return;
			}
		}
		throw new IllegalArgumentException("No matching tool_call_id in last assistant tool_calls response.");
	}

	/**
	 * The tool name the assistant's own tool call carries, which is authoritative
	 * over the name submitted alongside the result.
	 *
	 * @param toolResponse the assistant message holding the tool calls
	 * @param toolCallId   the tool call the result answers
	 * @return the recorded name, or null when the call does not carry one
	 */
	private static String recordedToolName(ResponseMessage toolResponse, String toolCallId) {
		for (Map<String, Object> toolCall : toolResponse.getToolResponses()) {
			if (toolCallId.equals(String.valueOf(toolCall.get("id")))) {
				return MessageUtils.getToolCallName(toolCall);
			}
		}
		return null;
	}

	private InputMessage findToolResultsMessage(ResponseMessage toolResponse, int toolResponseIdx) {
		for (int i = messages.size() - 1; i > toolResponseIdx; --i) {
			AbstractMessage m = messages.get(i);
			if (m instanceof ResponseMessage) {
				break;
			}
			if (m instanceof InputMessage && m.hasToolResultPart()
					&& toolResponse.getMessageId().equals(m.getParentMessageId())) {
				return (InputMessage) m;
			}
		}
		return null;
	}

	public boolean hasToolCallBeenAnswered(String toolCallId) {
		ReentrantLock lock = getMessageLock();
		lock.lock();
		try {
			for (AbstractMessage m : messages) {
				if (!(m instanceof InputMessage) || !m.hasToolResultPart()) {
					continue;
				}
				for (MessagePart p : m.getParts()) {
					if (p instanceof ToolResultMessagePart) {
						ToolResultPart tr = ((ToolResultMessagePart) p).getToolResult();
						if (tr != null && toolCallId.equals(tr.getToolCallId())) {
							return true;
						}
					}
				}
				if (toolCallId.equals(((InputMessage) m).getToolCallId())) {
					return true;
				}
			}
			return false;
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Whether the provider has yet to run one of its own tools from this response,
	 * such as a web search the model called together with our tools. The provider
	 * returns that call unanswered, and its result arrives in a later response.
	 */
	private boolean hasPendingProviderToolCall(ResponseMessage toolResponse) {
		Set<String> pendingIds = new HashSet<>();
		for (Map<String, Object> tc : toolResponse.getToolResponses()) {
			if (MessageUtils.isServerToolCall(tc)) {
				pendingIds.add(String.valueOf(tc.get("id")));
			}
		}
		for (AbstractMessage m : messages) {
			if (pendingIds.isEmpty()) {
				break;
			}
			for (MessagePart p : m.getParts()) {
				if (p instanceof ToolResultMessagePart && ((ToolResultMessagePart) p).getToolResult() != null) {
					pendingIds.remove(((ToolResultMessagePart) p).getToolResult().getToolCallId());
				}
			}
		}
		return !pendingIds.isEmpty();
	}

	private boolean allToolCallsAnswered(ResponseMessage toolResponse, int toolResponseIdx, String newToolCallId) {
		Set<String> allIds = new HashSet<>();
		for (Map<String, Object> tc : toolResponse.getToolResponses()) {
			if (MessageUtils.isServerToolCall(tc)) {
				continue;
			}
			allIds.add(String.valueOf(tc.get("id")));
		}
		if (allIds.isEmpty()) {
			return false;
		}

		Set<String> answeredIds = new HashSet<>();
		if (newToolCallId != null) {
			answeredIds.add(newToolCallId);
		}
		for (int i = toolResponseIdx + 1; i < messages.size(); ++i) {
			AbstractMessage m = messages.get(i);
			if (m instanceof InputMessage && m.hasToolResultPart()) {
				for (MessagePart p : m.getParts()) {
					if (p instanceof ToolResultMessagePart) {
						ToolResultPart tr = ((ToolResultMessagePart) p).getToolResult();
						if (tr != null && tr.getToolCallId() != null) {
							answeredIds.add(tr.getToolCallId());
						}
					}
				}
				String legacyId = ((InputMessage) m).getToolCallId();
				if (legacyId != null) {
					answeredIds.add(legacyId);
				}
			}
		}
		return answeredIds.containsAll(allIds);
	}

	private AskModelEngineResponse continueFromToolResultsMessage(int toolResponseIdx, InputMessage toolResultsMessage,
			Map<String, Object> paramValuesMap, IModelEngine modelEngine, Pair<String, String> userIdAndType,
			boolean removeToolResultsOnFailure) {
		return continueFromToolResultsMessage(toolResponseIdx, toolResultsMessage, paramValuesMap, modelEngine,
				userIdAndType, removeToolResultsOnFailure, null, null, false, false);
	}

	private AskModelEngineResponse continueFromToolResultsMessage(int toolResponseIdx, InputMessage toolResultsMessage,
			Map<String, Object> paramValuesMap, IModelEngine modelEngine, Pair<String, String> userIdAndType,
			boolean removeToolResultsOnFailure, ResponseMessage prebuiltResponse, String toolCallId,
			boolean isToolResultsInputMessage, boolean appendedPartThisCall) {
		String messageJsonString = RoomMessageStore.currentMessageHistory(this);
		if (paramValuesMap == null) {
			paramValuesMap = new HashMap<>();
		}
		paramValuesMap.put("message_json", messageJsonString);
		appendToolsToParams(paramValuesMap, modelEngine);

		AskModelEngineResponse llmResponse = null;
		ResponseMessage nextAssistant = null;
		if (prebuiltResponse != null) {
			// Cancel-persistence path: skip the LLM call, slot in the caller-supplied
			// response.
			nextAssistant = prebuiltResponse;
			nextAssistant.setModel(modelEngine);
			nextAssistant.setRoom(this);
			nextAssistant.setParentMessageId(toolResultsMessage.getMessageId());
		} else {
			try {
				llmResponse = modelEngine.askRoom(toolResultsMessage, this, paramValuesMap);
				applyInputUsageFromModelResponse(toolResultsMessage, llmResponse);
				nextAssistant = buildAssistantResponseFromModelResponse(llmResponse, modelEngine, toolResultsMessage);
			} catch (Exception e) {
				// Rollback: remove only what this call added, not the whole message.
				if (removeToolResultsOnFailure && !messages.isEmpty()) {
					if (isToolResultsInputMessage) {
						messages.removeLast();
					} else if (toolCallId != null) {
						// Only strip the part when this call actually appended it; on the dedupe-reuse
						// path the part pre-existed and must survive the failure.
						if (appendedPartThisCall) {
							// getParts() returns a defensive copy, so removeIf on it wouldn't touch the
							// message; strip on the copy and set it back so the part is actually dropped.
							List<MessagePart> remainingParts = toolResultsMessage.getParts();
							remainingParts.removeIf(p -> {
								if (p instanceof ToolResultMessagePart) {
									ToolResultPart tr = ((ToolResultMessagePart) p).getToolResult();
									return tr != null && toolCallId.equals(tr.getToolCallId());
								}
								return false;
							});
							toolResultsMessage.setParts(remainingParts);
							toolResultsMessage.normalizeForWrite();
						}
					} else {
						messages.removeLast();
					}
				}
				// A stop is logged without its trace; any other failure is an error
				if (wasStopped(e)) {
					classLogger.info("Stopped getting a model response to the tool result message in room {}: {}",
							Utility.cleanLogString(room_id), Utility.cleanLogString(e.getMessage()));
				} else {
					classLogger.error("Error adding the tool result message and getting a model response. Error: {}",
							e.getMessage(), e);
				}
				throw e;
			}
		}
		messages.add(nextAssistant);

		String transactionId = nextAssistant.getTransactionId();
		if (transactionId == null || transactionId.isEmpty()) {
			transactionId = GUID.v7().toUUID().toString();
			nextAssistant.setTransactionId(transactionId);
		}

		for (int i = toolResponseIdx + 1; i < messages.size(); ++i) {
			AbstractMessage m = messages.get(i);
			if (m == nextAssistant) {
				break;
			}
			if (m == toolResultsMessage) {
				m.setTransactionId(transactionId);
			}
		}

		RoomMessageStore.persist(this, userIdAndType);
		return llmResponse;
	}

	private static final class ToolExecutionContext {
		private final ResponseMessage toolResponse;
		private final int toolResponseIdx;

		private ToolExecutionContext(ResponseMessage toolResponse, int toolResponseIdx) {
			this.toolResponse = toolResponse;
			this.toolResponseIdx = toolResponseIdx;
		}
	}

	/**
	 * Whether a model call failed because it was stopped rather than because of a
	 * fault. Stopping an agent run interrupts the thread making the call, and
	 * cancelling a pixel job also marks the job CANCELED; the call can surface
	 * either as any exception type.
	 *
	 * @param failure the exception the model call threw
	 * @return {@code true} when the call was stopped
	 */
	private static boolean wasStopped(Throwable failure) {
		// A stop interrupts this thread. The flag is only read, so the caller's own
		// cancel checks still see it
		if (Thread.currentThread().isInterrupted()) {
			return true;
		}
		// An interrupt that was caught and cleared, or an agent cancel, is in the cause
		// chain. A socket timeout is an InterruptedIOException too, but a fault
		for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
			if (cause instanceof InterruptedException || cause instanceof AgentCancelledException
					|| (cause instanceof InterruptedIOException && !(cause instanceof SocketTimeoutException))) {
				return true;
			}
		}
		// A cancelled pixel job can clear the flag as it ends the call
		String jobId = ThreadStore.getJobId();
		PixelJobRunner job = jobId == null ? null : PixelJobManager.getManager().getJob(jobId);
		return job != null && job.getPixelJobStatus() == PixelJobStatus.CANCELED;
	}

	/**
	 * Applies prompt-side usage metadata from model output to the originating input
	 * message.
	 *
	 * @param inputMessage input message that triggered the model call
	 * @param llmResponse  model response containing prompt token count, cache read
	 *                     token count, and message id
	 */
	private void applyInputUsageFromModelResponse(InputMessage inputMessage, AskModelEngineResponse llmResponse) {
		// No message or no response: nothing to record
		if (inputMessage == null || llmResponse == null) {
			return;
		}
		// The input message takes the response's id as its transaction id; the reply
		// built from the response takes the same id, which pairs them
		inputMessage.setTransactionId(llmResponse.getMessageId());
		// Prompt-side token counts belong to the input message
		inputMessage.setTokensInMessage(llmResponse.getNumberOfTokensInPrompt());
		inputMessage.setCacheReadTokens(llmResponse.getNumberOfCacheReadTokens());
	}

	/**
	 * Builds and finalizes an assistant response message from a model response with
	 * consistent side effects.
	 * <p>
	 * Applies response id/transaction, model/room/parent linkage, response token
	 * count, and persists media parts to the room folder.
	 *
	 * @param llmResponse   model response
	 * @param modelEngine   model engine used for inference
	 * @param parentMessage parent message to link as this response's parent
	 * @return finalized assistant response message
	 */
	private ResponseMessage buildAssistantResponseFromModelResponse(AskModelEngineResponse llmResponse,
			IModelEngine modelEngine, AbstractMessage parentMessage) {
		// The reply's parts, and the provider's private replay state, come from the
		// response
		ResponseMessage response = ResponseMessage.Builder.fromAskModelEngineResponse(llmResponse).build();
		// A model that is not sent earlier messages has no use for the replay state
		if (!modelEngine.keepsConversationHistory()) {
			response.setGoogleInteractions(null);
		}
		// The replay state leaves the response's metadata, which callers read,
		// unless the parent input's parameters mark replay as available; the reply's
		// own copy is handled above
		boolean compatibilityReplay = parentMessage instanceof InputMessage input
				&& Boolean.TRUE.equals(input.getParamMap().get("google_interactions_replay_available"));
		if (!compatibilityReplay && llmResponse.getMetadata() != null) {
			Map<String, Object> publicMetadata = new HashMap<>(llmResponse.getMetadata());
			publicMetadata.remove("google_interactions");
			llmResponse.setMetadata(publicMetadata);
		}
		// The reply takes the response's id as its message and transaction id; with
		// no id, a reply without a transaction id uses its own message id
		String llmMessageId = llmResponse.getMessageId();
		if (llmMessageId != null && !llmMessageId.isEmpty()) {
			response.setMessageId(llmMessageId);
			response.setTransactionId(llmMessageId);
		} else if (response.getTransactionId() == null || response.getTransactionId().isEmpty()) {
			response.setTransactionId(response.getMessageId());
		}
		// Linked to its model, this room and its parent, with the response's token
		// count
		response.setModel(modelEngine);
		response.setRoom(this);
		response.setParentMessageId(parentMessage == null ? null : parentMessage.getMessageId());
		response.setTokensInMessage(llmResponse.getNumberOfTokensInResponse());
		// Media files in the reply, such as generated images, are written to the
		// room folder
		RoomUtils.persistMediaPartsToRoomFolder(response, this);
		return response;
	}

	/**
	 * Indicates whether this room can accept a new user input message at the
	 * current point in conversation state.
	 *
	 * @return {@code true} when the last message is a terminal assistant response
	 *         (text/media), {@code false} when tool-call continuation is required
	 * @throws IllegalStateException if the room has no messages
	 */
	public boolean roomCanAcceptNewInputMessage() {
		if (messages.isEmpty()) {
			throw new IllegalStateException("No messages to match tool call context");
		}

		// get the last messsage
		AbstractMessage lastMessage = messages.get(messages.size() - 1);
		if (lastMessage.hasParts()) {
			if (lastMessage.getIo() == MessageIO.OUTPUT) {
				MessagePart lastMessagePart = lastMessage.getParts().getLast();
				if (lastMessagePart.getType() != MessagePartType.TOOL_CALL) {
					return true;
				}
			}
		} else {
			if (lastMessage.getMessageType() == MessageType.RESPONSE_MEDIA
					|| lastMessage.getMessageType() == MessageType.RESPONSE_TEXT) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Appends text gen model specific parameters from room options into the
	 * provided model.
	 * 
	 * @param kwArgMap
	 */
	private void applyTextModelParams(Map<String, Object> kwArgMap) {
		// The room's options; a room with none adds nothing
		Map<String, Object> options = getOptionsMap();
		if (options == null || options.isEmpty()) {
			return;
		}

		// Each listed option fills in the parameter of the same name, unless the
		// call set it
		for (String key : TEXT_MODEL_PARAM_KEYS) {
			Object val = options.get(key);
			if (val != null) {
				kwArgMap.putIfAbsent(key, val);
			}
		}
	}

	/**
	 * Appends room-level tools into the model invocation parameter map.
	 *
	 * @param params      mutable model parameter map
	 * @param modelEngine model engine used to determine max tool name length
	 */
	private void appendToolsToParams(Map<String, Object> params, IModelEngine modelEngine) {
		// The deferred loading flag is taken out of the parameters, so the provider
		// never receives it
		boolean deferredLoading = Boolean.TRUE.equals(params.remove(DeferredAgentTools.RUN_AGENT_PARAM));
		// The room's tools as the model sees them: each name gets its engine's id as
		// a prefix, a short one with the name cut if needed when the full name would
		// pass the model's limit; the lookup from those names to the tools is rebuilt
		int maxLength = MCPUtility.getMaxToolNameLength(modelEngine);
		List<Map<String, Object>> newTools = getAllToolsJsonForRoom(maxLength,
				MCPUtility.requiresLLMNameSanitization(modelEngine));
		Object existing = params.get("tools");
		if (deferredLoading) {
			// Deferred loading: the caller's tools and the room's go through
			// DeferredAgentTools.filterForModel, which drops disabled tools and offers a
			// deferred tool only once the room has loaded it
			List<Map<String, Object>> tools = toolMaps(existing);
			tools.addAll(newTools);
			params.put("tools", DeferredAgentTools.filterForModel(this, tools));
		} else if (existing instanceof List<?>) {
			// The caller's tools list keeps its entries, with the room's after them
			List<Map<String, Object>> toolsList = toolMaps(existing);
			toolsList.addAll(newTools);
			params.put("tools", toolsList);
		} else if (existing == null) {
			// No tools from the caller: the room's alone
			params.put("tools", new ArrayList<>(newTools));
		} else {
			// A tools value that is not a list is replaced by the room's tools
			params.put("tools", new ArrayList<>(newTools));
		}
		// Each tool takes a line telling the user what its call does, unless the room
		// turns it off; MCPUtility.updateToolResponseWithProjectMeta takes it back out
		if (ToolActivityDescription.isEnabled(getOptionsMap())) {
			params.put("tools", ToolActivityDescription.addToTools(toolMaps(params.get("tools"))));
		}
	}

	/**
	 * Returns all tools for this room using the default max tool name length. Also
	 * populates {@link #toolLookupByLLMName} for reverse-lookup in
	 * {@link #updateToolResponseMeta(ResponseMessage)}.
	 *
	 * @return list of tool definition maps ready to pass to the LLM
	 */
	public List<Map<String, Object>> getAllToolsJsonForRoom() {
		return getAllToolsJsonForRoom(Integer.MAX_VALUE);
	}

	/**
	 * Returns all tools for this room, applying provider-specific name-length
	 * limits. Also clears and rebuilds {@link #toolLookupByLLMName} so that
	 * {@link #updateToolResponseMeta(ResponseMessage)} can resolve LLM-facing names
	 * back to their original engine IDs and function names.
	 *
	 * <p>
	 * <b>In-process LLM path.</b> This is the resolution used by the {@code semoss}
	 * harness (and the playground COT reactors). It reads
	 * {@code room.options.mcp[]} plus the {@code WORKSPACE_RESOURCE} rows for
	 * {@code room.options.workspace.workspace_id}, resolves each engine through
	 * {@link prerna.reactor.agent.mcp.MCPUtility#getAggregatedTools}, and returns
	 * full tool definition maps for the LLM call.
	 *
	 * <p>
	 * External-CLI harnesses ({@code claude_code}, {@code github_copilot_py}) take
	 * a sibling path: {@code AgentConfig.getMcps()}, populated by
	 * {@code AgentConfigLoader} from the same two sources, but returning engine
	 * refs ({@code id}/{@code name}) rather than resolved tool defs - the external
	 * CLI does its own MCP handshake to discover tools.
	 *
	 * <p>
	 * Both paths honor {@code room.options.workspace.workspace_id}, so the
	 * {@code workspaceId} arg on {@code RunAgent} (applied via
	 * {@code AgentRunner}'s workspace overlay) yields the same MCP set in either
	 * harness style.
	 *
	 * @param maxLength maximum allowed tool name length (use
	 *                  {@link MCPUtility#DEFAULT_MAX_TOOL_NAME_LENGTH} as default)
	 * @return list of tool definition maps ready to pass to the LLM
	 */
	public List<Map<String, Object>> getAllToolsJsonForRoom(int maxLength) {
		return getAllToolsJsonForRoom(maxLength, false);
	}

	/**
	 * Same as {@link #getAllToolsJsonForRoom(int)}, additionally sanitizing the
	 * LLM-facing tool names for providers that require it (see
	 * {@link MCPUtility#requiresLLMNameSanitization}). The lookup map is keyed by
	 * the exact names sent to the model, so callers must pass the same flag the
	 * model invocation used.
	 */
	public List<Map<String, Object>> getAllToolsJsonForRoom(int maxLength, boolean sanitizeToolNamesForLLM) {
		Map<String, Map<String, Object>> lookup = new HashMap<>();
		List<Map<String, Object>> aggregated = new ArrayList<>();
		Map<String, Object> o = getOptionsMap();

		// Treat disabled toolboxes as already seen across all sources.
		Set<String> ensureUnique = new HashSet<>(SystemDefaultEngines.getDisabledMCPs());

		// The room's own toolbox comes from disk, with no options.mcp entry needed.
		// Done first so ensureUnique skips a room whose options also list the room id.
		if (InternalMCP.hasDefinitions(getRoomFolderPath())) {
			ensureUnique.add(MCPUtility.ROOM_MCP_ID);
			try {
				aggregated.addAll(getToolJson(MCPUtility.ROOM_MCP_ID, maxLength, sanitizeToolNamesForLLM, lookup));
			} catch (Exception e) {
				classLogger.error("Unable to add the room's own MCP tools", e);
			}
		}

		if (o.containsKey("mcp")) {
			try {
				for (Map<String, Object> mcpMap : toolMaps(o.get("mcp"))) {
					try {
						if (mcpMap.containsKey("id")) {
							String id = (String) mcpMap.get("id");
							if (!ensureUnique.contains(id)) {
								aggregated.addAll(getToolJson(id, maxLength, sanitizeToolNamesForLLM, lookup));
								ensureUnique.add(id);
							}
						} else {
							// id is the only field that is read; type and name are display only
							throw new IllegalArgumentException("Tool map must contain an id");
						}
					} catch (Exception e) {
						Object id = mcpMap != null ? mcpMap.get("id") : null;
						classLogger.error("Skipping room mcp " + Utility.cleanLogString(String.valueOf(id)), e);
					}
				}
			} catch (ClassCastException e) {
				classLogger.error("Malformed 'mcp' value in the options map", e);
			}
		}

		// Older rooms can name the workspace with a bare id.
		String workspaceId = o.get("workspace") instanceof String id ? id.trim() : null;
		if (o.containsKey("workspace")) {
			try {
				Map<String, Object> workspace = ValueUtils.toStringKeyMap(o.get("workspace"));
				if (workspace != null && workspace.containsKey("workspace_id")) {
					workspaceId = ValueUtils.trimToNull(workspace.get("workspace_id"));

					// legacy: workspace_resource rows
					try {
						List<Map<String, Object>> tools = ModelInferenceLogsUtils.getWorkspaceResourcesIgnoringType(
								workspaceId, Arrays.asList(AbstractWorkspaceReactor.PROMPT_RESOURCE_TYPE,
										AbstractWorkspaceReactor.SKILL_RESOURCE_TYPE));
						for (Map<String, Object> tool : tools != null ? tools : List.<Map<String, Object>>of()) {
							String toolId = (String) tool.get("resource_id");
							if (toolId == null) {
								classLogger.warn("Skipping workspace mcp with no resource_id for workspaceId={}",
										workspaceId);
							}
							// marked seen even on failure so CONFIG_JSON.mcps doesn't retry it
							if (toolId != null && ensureUnique.add(toolId)) {
								// one resource that can't produce tools (e.g. a knowledge base without
								// MCP enabled) must not drop the workspace's remaining tools
								try {
									aggregated.addAll(getToolJson(toolId, maxLength, sanitizeToolNamesForLLM, lookup));
								} catch (Exception e) {
									classLogger.warn("Skipping workspace mcp {} for workspaceId={}: {}", toolId,
											workspaceId, e.getMessage());
								}
							}
						}
					} catch (Exception e) {
						classLogger.error("Unable to add tool map from workspace mcp", e);
					}

					// new: CONFIG_JSON.mcps (additive, deduped against legacy by id)
					try {
						JSONObject cfg = ModelInferenceLogsUtils.getWorkspaceConfigJson(workspaceId);
						JSONArray arr = cfg != null ? cfg.optJSONArray("mcps") : null;
						if (arr != null) {
							for (int i = 0; i < arr.length(); i++) {
								JSONObject mcp = arr.optJSONObject(i);
								if (mcp == null) {
									classLogger.warn("Skipping CONFIG_JSON mcps[{}] (not an object) for workspaceId={}",
											i, workspaceId);
									continue;
								}
								String toolId = mcp.optString("id", null);
								if (toolId == null || toolId.isEmpty()) {
									classLogger.warn("Skipping CONFIG_JSON mcps[{}] with no id for workspaceId={}", i,
											workspaceId);
								}
								if (toolId != null && !toolId.isEmpty() && ensureUnique.add(toolId)) {
									try {
										aggregated.addAll(
												getToolJson(toolId, maxLength, sanitizeToolNamesForLLM, lookup));
									} catch (Exception e) {
										classLogger.warn("Skipping CONFIG_JSON mcp {} for workspaceId={}: {}", toolId,
												workspaceId, e.getMessage());
									}
								}
							}
						}
					} catch (Exception e) {
						classLogger.warn("CONFIG_JSON.mcps read failed for workspaceId={}: {}", workspaceId,
								e.getMessage());
					}
				}
			} catch (ClassCastException e) {
				classLogger.error("Malformed 'workspace' value in the options map", e);
			}
		}

		// Resolve defaults here so existing rooms pick up deployment changes
		// without saving the private twin's tools on the room or its agent.
		if (CollaborationUtils.isCollaborationRoom(this)) {
			List<String> defaults = new ArrayList<>(SystemDefaultEngines.getCollaborationMCPs());
			if (CollaborationUtils.isMainTwinChat(this, workspaceId)) {
				defaults.addAll(SystemDefaultEngines.getMainTwinMCPs());
				for (Map<String, String> app : CollaborationUtils.mainTwinMcpApps(insight == null ? null : insight.getUser())) {
					defaults.add(app.get("id"));
				}
			}
			for (String toolId : defaults) {
				if (ensureUnique.add(toolId)) {
					try {
						aggregated.addAll(getToolJson(toolId, maxLength, sanitizeToolNamesForLLM, lookup));
					} catch (Exception e) {
						classLogger.error("Unable to add collaboration default mcp " + toolId, e);
					}
				}
			}
		}

		toolLookupByLLMName = lookup;
		return aggregated;
	}

	/**
	 * Returns the tool definitions for a single engine, applying the given name
	 * length limit and populating {@link #toolLookupByLLMName} so that
	 * {@link #updateToolResponseMeta(ResponseMessage)} can reverse-resolve
	 * LLM-facing names.
	 *
	 * @param engineId                the engine/project UUID
	 * @param maxLength               maximum allowed tool name length
	 * @param sanitizeToolNamesForLLM whether the injected engine-id prefix must be
	 *                                restricted to [a-zA-Z0-9_] (Bedrock/Nova)
	 * @return list of non-disabled tool definition maps
	 */
	private List<Map<String, Object>> getToolJson(String engineId, int maxLength, boolean sanitizeToolNamesForLLM,
			Map<String, Map<String, Object>> lookup) {
		// room level MCPs
		if (MCPUtility.ROOM_MCP_ID.equals(engineId)) {
			InternalMCP roomMcp = InternalMCP.genFromRoomFolder(this.getRoomFolderPath());
			JSONObject toolMap = roomMcp.getMCPTools();
			if (toolMap == null) {
				return new ArrayList<>();
			}
			Map<String, Object> engineMeta = toolMap.has("_meta") ? toolMap.getJSONObject("_meta").toMap()
					: new HashMap<>();
			Map<Integer, String> originalNames = new HashMap<>();
			if (toolMap.has("tools")) {
				JSONArray toolsBefore = toolMap.getJSONArray("tools");
				for (int i = 0; i < toolsBefore.length(); i++) {
					JSONObject toolBefore = toolsBefore.optJSONObject(i);
					if (toolBefore != null && toolBefore.has("name")) {
						originalNames.put(i, toolBefore.getString("name"));
					}
				}
			}
			JSONObject updatedToolMap = MCPUtility.appendEngineIdToToolsMethodName(MCPUtility.ROOM_MCP_ID, toolMap,
					maxLength, sanitizeToolNamesForLLM);
			if (updatedToolMap == null || !updatedToolMap.has("tools")) {
				return new ArrayList<>();
			}
			JSONArray arr = updatedToolMap.getJSONArray("tools");
			List<Map<String, Object>> result = new ArrayList<>();
			for (int i = 0; i < arr.length(); i++) {
				JSONObject toolObj = arr.optJSONObject(i);
				if (toolObj == null) {
					continue;
				}
				JSONObject meta = toolObj.optJSONObject("_meta");
				Object executionValue = meta != null ? meta.opt(MCPUtility.SMSS_MCP_EXECUTION) : null;
				if (!MCPExecution.DISABLED.getValue().equals(executionValue)) {
					Map<String, Object> entry = toolObj.toMap();
					result.add(entry);
					String llmName = toolObj.getString("name");
					Map<String, Object> lookupMeta = new HashMap<>(engineMeta);
					if (entry.get("_meta") instanceof Map<?, ?> rawMeta) {
						rawMeta.forEach((key, value) -> lookupMeta.put(String.valueOf(key), value));
					}
					lookupMeta.put(MCPUtility.SMSS_ENGINE_ID, MCPUtility.ROOM_MCP_ID);
					lookupMeta.put(MCPUtility.SMSS_ORIGINAL_TOOL_NAME, originalNames.get(i));

					Map<String, Object> lookupEntry = new HashMap<>();
					if (entry.containsKey("title")) {
						lookupEntry.put("title", entry.get("title"));
					}
					if (entry.containsKey("description")) {
						lookupEntry.put("description", entry.get("description"));
					}
					if (entry.containsKey("inputSchema")) {
						lookupEntry.put("inputSchema", entry.get("inputSchema"));
					}
					lookupEntry.put("_meta", lookupMeta);
					lookup.put(llmName, lookupEntry);
				}
			}
			return result;
		}

		// normal engine/project mcp
		IEngine engine = null;
		try {
			engine = Utility.getEngine(engineId);
		} catch (Exception ex) {
			// ignore
			engine = Utility.getProject(engineId);
		}
		if (engine == null) {
			throw new IllegalArgumentException(
					"Invalid MCP toolbox " + engineId + ". Please remove the toolbox from your room.");
		}

		JSONObject toolMap = MCPUtility.getAggregatedTools(engine);

		// Record original tool names (before prefix is added) so we can store them in
		// the reverse-lookup map later
		Map<Integer, String> originalNames = new HashMap<>();
		if (toolMap != null && toolMap.has("tools")) {
			JSONArray toolsBefore = toolMap.getJSONArray("tools");
			for (int i = 0; i < toolsBefore.length(); i++) {
				JSONObject t = toolsBefore.optJSONObject(i);
				if (t != null && t.has("name")) {
					originalNames.put(i, t.getString("name"));
				}
			}
		}

		// Capture engine-level metadata for the lookup entries
		Map<String, Object> engineMeta = new HashMap<>();
		if (toolMap != null && toolMap.has("_meta")) {
			engineMeta = toolMap.getJSONObject("_meta").toMap();
		}

		JSONObject updatedToolMap = MCPUtility.appendEngineIdToToolsMethodName(engineId, toolMap, maxLength,
				sanitizeToolNamesForLLM);
		if (updatedToolMap != null && updatedToolMap.has("tools")) {
			JSONArray arr = updatedToolMap.getJSONArray("tools");
			List<Map<String, Object>> result = new ArrayList<>();
			for (int i = 0; i < arr.length(); i++) {
				JSONObject toolObj = arr.optJSONObject(i);
				if (toolObj == null) {
					continue;
				}

				JSONObject meta = toolObj.optJSONObject("_meta");
				Object executionValue = meta != null ? meta.opt(MCPUtility.SMSS_MCP_EXECUTION) : null;

				if (!MCPExecution.DISABLED.getValue().equals(executionValue)) {
					Map<String, Object> toolMapEntry = toolObj.toMap();
					result.add(toolMapEntry);

					// Build a minimal lookup entry (only what updateToolResponseMeta reads).
					// Engine-level fields go in first; tool-level meta overrides on top.
					String llmFacingName = toolObj.getString("name");
					Map<String, Object> lookupMeta = new HashMap<>(engineMeta);
					if (toolMapEntry.get("_meta") instanceof Map<?, ?> rawToolMeta) {
						rawToolMeta.forEach((key, value) -> lookupMeta.put(String.valueOf(key), value));
					}
					// the user might already have an indirection between the tool name and function
					// name so if this key already exists keep using that
					if (lookupMeta.containsKey(MCPUtility.SMSS_FUNCTION_NAME)) {
						lookupMeta.put(MCPUtility.SMSS_FUNCTION_NAME, originalNames.get(i));
					}
					// Preserve an explicit execution-function indirection. The public
					// tool name is stored separately as SMSS_ORIGINAL_TOOL_NAME.
					lookupMeta.put(MCPUtility.SMSS_ORIGINAL_TOOL_NAME, originalNames.get(i));

					Map<String, Object> lookupEntry = new HashMap<>();
					if (toolMapEntry.containsKey("title")) {
						lookupEntry.put("title", toolMapEntry.get("title"));
					}
					if (toolMapEntry.containsKey("description")) {
						lookupEntry.put("description", toolMapEntry.get("description"));
					}
					if (toolMapEntry.containsKey("inputSchema")) {
						lookupEntry.put("inputSchema", toolMapEntry.get("inputSchema"));
					}
					lookupEntry.put("_meta", lookupMeta);
					lookup.put(llmFacingName, lookupEntry);
				}
			}
			return result;
		}

		// Fallback: always return an empty list if nothing found
		classLogger.warn("Skipping mcp {}: it returned no tools", Utility.cleanLogString(engineId));
		return Collections.emptyList();
	}

	/**
	 * Updates the tool response with engine and tool metadata, using the per-call
	 * reverse-lookup map ({@link #toolLookupByLLMName}) that was populated during
	 * the most recent call to {@link #getAllToolsJsonForRoom(int)}. Falls back to
	 * UUID-regex parsing for legacy full-UUID-prefix names.
	 *
	 * @param response the response message to enrich
	 */
	public void updateToolResponseMeta(ResponseMessage response) {
		// Each tool call is matched by the name the model used against the names of
		// this Room's latest tool listing, and gets its tool's title, description and
		// _meta, such as how it runs
		MCPUtility.updateToolResponseWithProjectMeta(response, null, getToolLookupByLLMName());
	}

	/**
	 * Returns the current per-call reverse-lookup map (LLM-facing name -> enriched
	 * tool entry). The map is rebuilt each time
	 * {@link #getAllToolsJsonForRoom(int)} is called.
	 *
	 * @return unmodifiable view of the lookup map
	 */
	public Map<String, Map<String, Object>> getToolLookupByLLMName() {
		Map<String, Map<String, Object>> lookup = toolLookupByLLMName;
		return lookup == null ? Map.of() : Collections.unmodifiableMap(lookup);
	}

	/**
	 * Undoes the name aliasing applied when the tools were shown to the model.
	 *
	 * <p>
	 * {@link MCPUtility#appendEngineIdToToolsMethodName(String, JSONObject, int)}
	 * both prefixes a tool name with its engine id and, for providers that cap tool
	 * name length, truncates it. Stripping the prefix reverses only the first half;
	 * the truncation is lossy. This resolves the real name from the same map that
	 * recorded it, so callers get an exact name back instead of pattern matching a
	 * shortened one.
	 *
	 * <p>
	 * The map is populated by {@link #getAllToolsJsonForRoom(int)} and lives on the
	 * cached Room, which outlives the HTTP insight that built it, so it is normally
	 * still warm on the follow-up request that executes the tool. When it is not,
	 * the name is returned unchanged and the caller falls back to matching.
	 *
	 * @param llmFacingName the name as the model called it
	 * @return the original tool name, or the input unchanged when unknown
	 */
	public String resolveOriginalToolName(String llmFacingName) {
		if (llmFacingName == null || llmFacingName.isBlank()) {
			return llmFacingName;
		}
		Map<String, Object> entry = getToolLookupByLLMName().get(llmFacingName);
		if (entry == null) {
			return llmFacingName;
		}
		if (entry.get("_meta") instanceof Map<?, ?> rawMeta) {
			Object original = rawMeta.get(MCPUtility.SMSS_ORIGINAL_TOOL_NAME);
			if (original instanceof String && !((String) original).isBlank()) {
				return (String) original;
			}
		}
		return llmFacingName;
	}

	/**
	 * Checks whether the specified message id belongs to an assistant-authored
	 * output message in this room.
	 *
	 * @param messageId message id to validate
	 * @return {@code true} when a matching assistant output message exists
	 */
	public boolean isMessageAuthor(String messageId) {
		return getMessages().parallelStream().anyMatch(m -> m.getMessageId().equals(messageId)
				&& m instanceof prerna.engine.impl.model.message.ResponseMessage);
	}

	// --- System Prompt Handling ----

	/**
	 * Resolves the user-authored system prompt - the room/workspace layer, before
	 * the enterprise template wrap or {@code {{VAR}}} expansion. By default,
	 * nonempty room instructions replace the workspace prompt. With
	 * {@code overrideSystemPrompt=false}, they append after it. Prompt sources:
	 * <ol>
	 * <li>{@code options.instructions}</li>
	 * <li>{@code workspace.system_prompt} (looked up via
	 * {@code options.workspace.workspace_id})</li>
	 * </ol>
	 *
	 * <p>
	 * Use this when you need the raw user prompt as a composable layer (e.g., a
	 * harness combining it with built-in agent instructions). Use
	 * {@link #getSystemPromptForModel()} for the final prompt sent to the model.
	 *
	 * @return authored prompt, or {@code null} if neither layer is set
	 * @throws IllegalArgumentException when workspace lookup fails access or
	 *                                  active-state checks
	 */
	public String getRoomOrWorkspaceSystemPrompt() {
		return RoomSystemPrompt.resolve(getOptions(), this::getWorkspaceSystemPrompt);
	}

	/** Load the linked workspace's authored prompt after validating access. */
	private String getWorkspaceSystemPrompt() {
		String opts = getOptions();
		JsonObject optionsObj = null;
		if (opts != null && !opts.trim().isEmpty()) {
			try {
				optionsObj = JsonParser.parseString(opts).getAsJsonObject();
			} catch (Exception ignore) {
			}
		}
		if (optionsObj == null) {
			return null;
		}

		// workspace.system_prompt (by workspace_id in options)
		JsonElement workspaceElem = optionsObj.get("workspace");
		String workspaceId = null;
		if (workspaceElem != null) {
			if (workspaceElem.isJsonPrimitive()) {
				workspaceId = workspaceElem.getAsString();
			} else if (workspaceElem.isJsonObject()) {
				JsonElement idElem = workspaceElem.getAsJsonObject().get("workspace_id");
				if (idElem != null && idElem.isJsonPrimitive()) {
					workspaceId = idElem.getAsString();
				}
			}
		}
		if (workspaceId == null) {
			return null;
		}
		Map<String, Object> workspace = ModelInferenceLogsUtils.getWorkspaceEntry(workspaceId);
		if (workspace == null) {
			return null;
		}
		User user = this.insight.getUser();
		if (!AgentUseAccess.mayUseAgent(user, this, workspaceId)) {
			throw new IllegalArgumentException(
					"Workspace " + workspaceId + " does not exist or user does not have access to the workspace");
		}
		Object isActive = workspace.get("is_active");
		if (Boolean.FALSE.equals(isActive)) {
			throw new IllegalArgumentException("Workspace is disabled by the owner");
		}
		return StringUtils.trimToNull((String) workspace.get("system_prompt"));
	}

	/**
	 * Returns the final system prompt this room should send to the model. Starts
	 * with the room/workspace-authored prompt, then applies any outer wrapper
	 * required by the room's runtime surface. Today only SYSTEM__PLAYGROUND has an
	 * outer wrapper: the active playground global system prompt from the admin
	 * theme.
	 *
	 * @return resolved system prompt, or {@code null} when no prompt is configured
	 * @throws IllegalArgumentException when workspace prompt resolution fails
	 *                                  access or active-state checks
	 */
	public String getSystemPromptForModel() {
		return applySystemPromptOuterWrapper(getRoomOrWorkspaceSystemPrompt());
	}

	/**
	 * Applies the outermost system prompt wrapper, when this room's runtime surface
	 * defines one.
	 *
	 * @param systemPrompt already-composed caller prompt
	 * @return prompt after project wrapper, or the original prompt when no wrapper
	 *         applies
	 */
	public String applySystemPromptOuterWrapper(String systemPrompt) {
		if (!usesPlaygroundSystemPromptWrapper()) {
			return systemPrompt;
		}
		String enterpriseTemplate = getEnterpriseSystemPromptTemplateFromActiveTheme();
		String merged = applyEnterpriseSystemPromptTemplate(enterpriseTemplate, systemPrompt);
		return expandSystemPromptVariables(merged);
	}

	/**
	 * Returns whether this room should use the playground/admin-theme global system
	 * prompt wrapper.
	 */
	public boolean usesPlaygroundSystemPromptWrapper() {
		return PlaygroundUtils.PLAYGROUND_PROJECT_ID.equals(this.projectId);
	}

	/**
	 * Merges an enterprise-wide system prompt template with the room-level prompt.
	 *
	 * @param enterpriseTemplate    enterprise template (may include
	 *                              {@code {{SYSTEM_PROMPT}}})
	 * @param effectiveSystemPrompt room/workspace prompt to merge into template
	 * @return merged prompt string, or {@code null} when no non-blank content
	 *         remains
	 */
	private static String applyEnterpriseSystemPromptTemplate(String enterpriseTemplate, String effectiveSystemPrompt) {
		enterpriseTemplate = StringUtils.trimToNull(enterpriseTemplate);
		effectiveSystemPrompt = StringUtils.trimToNull(effectiveSystemPrompt);
		if (enterpriseTemplate == null) {
			return effectiveSystemPrompt;
		}

		String base = effectiveSystemPrompt == null ? "" : effectiveSystemPrompt;

		boolean hasPlaceholder = enterpriseTemplate.contains("{{SYSTEM_PROMPT}}");
		String merged = enterpriseTemplate.replace("{{SYSTEM_PROMPT}}", base);

		if (!hasPlaceholder && !base.isEmpty()) {
			merged = StringUtils.trimToEmpty(enterpriseTemplate) + "\n\n" + base;
		}

		return StringUtils.trimToNull(merged);
	}

	/**
	 * Expands configured system-prompt variables in the given prompt string.
	 *
	 * @param systemPrompt prompt containing optional {@code {{VAR}}} placeholders
	 * @return prompt with resolved variable substitutions, or {@code null} when
	 *         input is blank
	 */
	private String expandSystemPromptVariables(String systemPrompt) {
		systemPrompt = StringUtils.trimToNull(systemPrompt);
		if (systemPrompt == null) {
			return null;
		}

		Matcher matcher = SYSTEM_PROMPT_VARIABLE_PATTERN.matcher(systemPrompt);
		if (!matcher.find()) {
			return systemPrompt;
		}

		Map<String, Object> cache = new HashMap<>();
		Map<String, String> configuredVars = PlaygroundThemeUtils.getPlaygroundSystemPromptVars();
		matcher.reset();

		StringBuffer out = new StringBuffer();
		while (matcher.find()) {
			String varName = matcher.group(1);
			String path = matcher.group(2);
			if (path != null && path.startsWith(".")) {
				path = path.substring(1);
			}

			String replacement = resolveSystemPromptVariableToString(varName, path, configuredVars, cache);
			if (replacement == null) {
				replacement = matcher.group(0);
			}
			matcher.appendReplacement(out, Matcher.quoteReplacement(replacement));
		}
		matcher.appendTail(out);
		return StringUtils.trimToNull(out.toString());
	}

	/**
	 * Resolves a configured prompt variable (and optional object path) to its
	 * string representation.
	 *
	 * @param varName        configured variable name
	 * @param path           optional dotted/indexed path off the root variable
	 *                       value
	 * @param configuredVars configured variable map (variable name to pixel
	 *                       expression)
	 * @param cache          per-resolution cache to avoid duplicate pixel execution
	 * @return resolved string value, or {@code null} if unresolved
	 */
	private String resolveSystemPromptVariableToString(String varName, String path, Map<String, String> configuredVars,
			Map<String, Object> cache) {
		Object rootVal = cache.containsKey(varName) ? cache.get(varName)
				: computeSystemPromptVariable(varName, configuredVars);
		cache.put(varName, rootVal);
		Object val = rootVal;
		if (val != null && path != null) {
			val = resolvePath(val, path);
		}
		return stringifyPromptValue(val);
	}

	/**
	 * Computes a configured system-prompt variable by executing its configured meta
	 * pixel.
	 *
	 * @param varName        configured variable name
	 * @param configuredVars configured variable map
	 * @return resolved variable value, or {@code null} if missing/unresolvable
	 */
	private Object computeSystemPromptVariable(String varName, Map<String, String> configuredVars) {
		if (varName == null) {
			return null;
		}

		if (configuredVars != null) {
			String pixel = StringUtils.trimToNull(configuredVars.get(varName));
			if (pixel != null) {
				return runMetaPixelForValue(pixel);
			}
		}

		return null;
	}

	/**
	 * Executes a single-statement META pixel and returns the value from the final
	 * noun result.
	 *
	 * @param pixel raw pixel expression
	 * @return extracted result value, or {@code null} on validation/exec failure
	 */
	private Object runMetaPixelForValue(String pixel) {
		if (this.insight == null) {
			return null;
		}
		pixel = StringUtils.trimToNull(pixel);
		if (pixel == null) {
			return null;
		}
		pixel = normalizeAndValidateSingleStatementPixel(pixel);
		if (pixel == null) {
			return null;
		}
		try {
			PixelRunner runner = this.insight.runPixel("META|" + pixel);
			List<NounMetadata> results = runner == null ? null : runner.getResults();
			if (results == null || results.isEmpty()) {
				return null;
			}
			NounMetadata last = results.get(results.size() - 1);
			return last == null ? null : last.getValue();
		} catch (Exception e) {
			classLogger.debug("Failed to execute META pixel while resolving system prompt variable. Pixel={}", pixel,
					e);
			return null;
		}
	}

	/**
	 * Normalizes and validates that the supplied pixel is a safe single statement.
	 *
	 * @param pixel raw pixel expression
	 * @return normalized pixel ending with {@code ;}, or {@code null} if invalid
	 */
	private static String normalizeAndValidateSingleStatementPixel(String pixel) {
		pixel = StringUtils.trimToNull(pixel);
		if (pixel == null) {
			return null;
		}
		if (!pixel.endsWith(";")) {
			pixel = pixel + ";";
		}
		int firstSemi = pixel.indexOf(';');
		if (firstSemi != pixel.length() - 1) {
			return null;
		}
		if (!SAFE_SINGLE_STATEMENT_PIXEL.matcher(pixel).matches()) {
			return null;
		}
		return pixel;
	}

	/**
	 * Resolves a dotted/indexed path (for example {@code a.b[0].c}) from the
	 * provided root object.
	 *
	 * @param root root value to traverse
	 * @param path dotted/indexed path
	 * @return resolved object, or {@code null} when traversal fails
	 */
	private static Object resolvePath(Object root, String path) {
		if (root == null || path == null || path.isBlank()) {
			return root;
		}
		Object cur = root;
		int i = 0;
		while (i < path.length()) {
			char ch = path.charAt(i);
			if (ch == '.') {
				i++;
				continue;
			}
			if (ch == '[') {
				int close = path.indexOf(']', i + 1);
				if (close < 0) {
					return null;
				}
				String idxStr = path.substring(i + 1, close).trim();
				int idx;
				try {
					idx = Integer.parseInt(idxStr);
				} catch (Exception e) {
					return null;
				}
				cur = resolveIndex(cur, idx);
				i = close + 1;
				continue;
			}

			int start = i;
			while (i < path.length()) {
				char c = path.charAt(i);
				if (c == '.' || c == '[') {
					break;
				}
				i++;
			}
			String key = path.substring(start, i);
			cur = resolveKey(cur, key);
		}
		return cur;
	}

	/**
	 * The maps in a list value, such as the tools in a call's params or the room's
	 * MCP entries, each with text keys; anything that is not a map is left out.
	 *
	 * @param value a list, or anything else
	 * @return a new list of the list's maps; empty when the value is not a list
	 */
	private static List<Map<String, Object>> toolMaps(Object value) {
		List<Map<String, Object>> maps = new ArrayList<>();
		if (value instanceof List<?> list) {
			for (Object item : list) {
				Map<String, Object> map = ValueUtils.toStringKeyMap(item);
				if (map != null) {
					maps.add(map);
				}
			}
		}
		return maps;
	}

	/**
	 * Resolves a map/JSON-object key on the current traversal value.
	 *
	 * @param cur current traversal object
	 * @param key key name to resolve
	 * @return resolved value, or {@code null} when key/object is unsupported
	 */
	private static Object resolveKey(Object cur, String key) {
		if (cur == null) {
			return null;
		}
		if (cur instanceof Map<?, ?> m) {
			return m.get(key);
		}
		if (cur instanceof JsonObject) {
			JsonElement e = ((JsonObject) cur).get(key);
			if (e == null || e.isJsonNull()) {
				return null;
			}
			if (e.isJsonPrimitive()) {
				return e.getAsString();
			}
			return e;
		}
		if (cur instanceof JsonElement) {
			JsonElement e = (JsonElement) cur;
			if (e.isJsonObject()) {
				return resolveKey(e.getAsJsonObject(), key);
			}
		}
		return null;
	}

	/**
	 * Resolves a list/array index on the current traversal value.
	 *
	 * @param cur current traversal object
	 * @param idx zero-based index
	 * @return resolved value, or {@code null} when index/object is unsupported
	 */
	private static Object resolveIndex(Object cur, int idx) {
		if (cur == null || idx < 0) {
			return null;
		}
		if (cur instanceof List<?>) {
			List<?> l = (List<?>) cur;
			return idx < l.size() ? l.get(idx) : null;
		}
		if (cur instanceof JsonElement) {
			JsonElement e = (JsonElement) cur;
			if (e.isJsonArray()) {
				if (idx >= e.getAsJsonArray().size()) {
					return null;
				}
				JsonElement out = e.getAsJsonArray().get(idx);
				if (out == null || out.isJsonNull()) {
					return null;
				}
				if (out.isJsonPrimitive()) {
					return out.getAsString();
				}
				return out;
			}
		}
		return null;
	}

	/**
	 * Converts a resolved prompt variable value into a prompt-safe string.
	 *
	 * @param val value to stringify
	 * @return stringified value, or {@code null} for null/blank string values
	 */
	private static String stringifyPromptValue(Object val) {
		if (val == null) {
			return null;
		}
		if (val instanceof String) {
			return StringUtils.trimToNull((String) val);
		}
		if (val instanceof Number || val instanceof Boolean) {
			return String.valueOf(val);
		}
		if (val instanceof JsonElement) {
			return ((JsonElement) val).isJsonPrimitive() ? ((JsonElement) val).getAsString() : GSON.toJson(val);
		}
		if (val instanceof Map<?, ?> || val instanceof List<?>) {
			return GSON.toJson(val);
		}
		return StringUtils.trimToNull(String.valueOf(val));
	}

	/**
	 * Reads the enterprise/global system prompt template from the active theme.
	 *
	 * @return enterprise prompt template, or {@code null} if unavailable
	 */
	private static String getEnterpriseSystemPromptTemplateFromActiveTheme() {
		try {
			return PlaygroundThemeUtils.getPlaygroundGlobalSystemPrompt();
		} catch (Exception ignore) {
		}
		return null;
	}

	// ---- Getters and Setters ----

	/**
	 * Returns the room identifier.
	 *
	 * @return room id
	 */
	public String getId() {
		return room_id;
	}

	/**
	 * Sets the room identifier.
	 *
	 * @param id room id
	 */
	public void setId(String id) {
		this.room_id = id;
	}

	/**
	 * Returns the owning user id.
	 *
	 * @return user id
	 */
	public String getUserId() {
		return userId;
	}

	/**
	 * Returns the owning user's login type.
	 *
	 * @return the login type, or null when it was not known when the room was saved
	 */
	public String getUserType() {
		return userType;
	}

	/**
	 * Returns the owning user's id and login type, as the room's row is read and
	 * saved by.
	 *
	 * @return the user id and login type; the type is null when it is not known
	 */
	public Pair<String, String> getUserIdAndType() {
		return Pair.with(userId, userType);
	}

	/**
	 * Sets the owning user's id and login type.
	 *
	 * @param userIdAndType the user id and login type
	 */
	public void setUserIdAndType(Pair<String, String> userIdAndType) {
		this.userId = userIdAndType.getValue0();
		this.userType = userIdAndType.getValue1();
	}

	/**
	 * Returns the room display name.
	 *
	 * @return room name
	 */
	public String getRoomName() {
		return roomName;
	}

	/**
	 * Sets the room display name.
	 *
	 * @param roomName room name
	 */
	public void setRoomName(String roomName) {
		this.roomName = roomName;
	}

	/**
	 * Returns the room share id.
	 *
	 * @return share id
	 */
	public String getShareId() {
		return shareId;
	}

	/**
	 * Sets the room share id.
	 *
	 * @param shareId share id
	 */
	public void setShareId(String shareId) {
		this.shareId = shareId;
	}

	/**
	 * Indicates whether the room is active.
	 *
	 * @return {@code true} if active
	 */
	public boolean isActive() {
		return isActive;
	}

	/**
	 * Sets whether the room is active.
	 *
	 * @param isActive active flag
	 */
	public void isActive(boolean isActive) {
		this.isActive = isActive;
	}

	/**
	 * Returns the room creation timestamp.
	 *
	 * @return creation timestamp
	 */
	public Timestamp getCreatedAt() {
		return createdAt;
	}

	/**
	 * Sets the room creation timestamp.
	 *
	 * @param createdAt creation timestamp
	 */
	public void setCreatedAt(Timestamp createdAt) {
		this.createdAt = createdAt;
	}

	/**
	 * Returns the room last-updated timestamp.
	 *
	 * @return last-updated timestamp
	 */
	public Timestamp getUpdatedAt() {
		return updatedAt;
	}

	/**
	 * Sets the room last-updated timestamp.
	 *
	 * @param updatedAt last-updated timestamp
	 */
	public void setUpdatedAt(Timestamp updatedAt) {
		this.updatedAt = updatedAt;
	}

	/**
	 * Indicates whether the room is pinned.
	 *
	 * @return {@code true} if pinned
	 */
	public boolean isPinned() {
		return pinned;
	}

	/**
	 * Sets whether the room is pinned.
	 *
	 * @param pinned pinned flag
	 */
	public void setPinned(boolean pinned) {
		this.pinned = pinned;
	}

	/**
	 * Returns raw room options JSON.
	 *
	 * @return options JSON
	 */
	public String getOptions() {
		return options;
	}

	/**
	 * Sets raw room options JSON.
	 *
	 * @param options options JSON
	 */
	public void setOptions(String options) {
		this.options = options;
	}

	/**
	 * Returns parsed room options, lazily deserializing from {@link #options} when
	 * needed.
	 *
	 * @return mutable options map (never {@code null})
	 */
	public Map<String, Object> getOptionsMap() {
		if (optionsMap == null) {
			if (options != null && !options.trim().isEmpty()) {
				try {
					optionsMap = GSON.fromJson(options, new TypeToken<Map<String, Object>>() {
					}.getType());
				} catch (Exception e) {
					optionsMap = new HashMap<>();
				}
			} else {
				optionsMap = new HashMap<>();
			}
		}
		return optionsMap;
	}

	/**
	 * Sets room options from a map and updates the serialized options JSON.
	 *
	 * @param map options map
	 */
	public void setOptionsMap(Map<String, Object> map) {
		this.optionsMap = map;
		this.options = map == null ? null : GSON.toJson(map);
	}

	/**
	 * Returns the room model id.
	 *
	 * @return model id
	 */
	public String getModelId() {
		return modelId;
	}

	/**
	 * Sets the room model id.
	 *
	 * @param modelId model id
	 */
	public void setModelId(String modelId) {
		this.modelId = modelId;
	}

	public String getParentRoomId() {
		return parentRoomId;
	}

	public void setParentRoomId(String parentRoomId) {
		this.parentRoomId = parentRoomId;
	}

	/**
	 * Returns the room folder path used for media persistence.
	 *
	 * @return room folder path
	 */
	public String getRoomFolderPath() {
		return roomFolderPath;
	}

	/**
	 * Resolves a room's folder from its id, for callers that need the path without
	 * loading the room.
	 *
	 * @param roomId the room id
	 * @return the room folder path
	 */
	public static String roomFolderPath(String roomId) {
		// every room folder is built here, so the id has to be a single folder name
		// inside the room folder
		return Utility.childPath(Utility.getBaseFolder() + File.separator + "room", roomId, "room id");
	}

	// Core message accessors
	/**
	 * Returns the in-memory room message list.
	 *
	 * @return mutable message list
	 */
	public List<AbstractMessage> getMessages() {
		return this.messages;
	}

	/**
	 * Replaces the in-memory room message list.
	 *
	 * @param messagesList message list to set (null clears messages)
	 */
	public void setMessages(List<AbstractMessage> messagesList) {
		this.messages.clear();
		if (messagesList != null) {
			this.messages.addAll(messagesList);
		}
	}

	/**
	 * Serializes current room messages to DB-safe JSON and updates cached
	 * {@link #messagesJson}.
	 *
	 * @return serialized message JSON
	 */
	public String getMessagesAsString() {
		this.messagesJson = MessageUtils.toJsonArray(messages);
		return this.messagesJson;
	}

	/**
	 * Serializes current room messages to JSON including inline image data for
	 * model execution payloads.
	 *
	 * @return serialized message JSON with image data
	 */
	public String getMessagesWithImageDataAsString() {
		return MessageUtils.toJsonArrayWithImageData(messages);
	}

	/**
	 * Deserializes persisted message JSON into the in-memory message list.
	 *
	 * @param messagesJson persisted message JSON from the ROOM table
	 */
	public void setMessagesFromString(String messagesJson) {
		// Pull room folder - Room folder is at BASE_FOLDER/roomid
		ClusterUtil.pullRoom(this.room_id);
		if (messagesJson == null || messagesJson.trim().isEmpty()) {
			this.setMessages(new ArrayList<>());
			return;
		}
		List<AbstractMessage> loaded = RoomMessageStore.loadFromPersistedJson(this, messagesJson);

		this.setMessages(loaded != null ? loaded : new ArrayList<>());
	}

	/**
	 * Returns the insight context currently attached to this room.
	 *
	 * @return insight context
	 */
	public Insight getInsight() {
		return insight;
	}

	/**
	 * Sets the insight context for this room.
	 *
	 * @param insight insight context
	 */
	public void setInsight(Insight insight) {
		this.insight = insight;
	}

	/**
	 * Returns the cached serialized message JSON value.
	 *
	 * @return serialized messages JSON
	 */
	public String getMessageJson() {
		return this.messagesJson;
	}

	/**
	 * Sets the cached serialized message JSON value directly.
	 * <p>
	 * Prefer mutating {@link #messages} and using {@link #getMessagesAsString()}
	 * unless synchronizing with externally produced JSON.
	 *
	 * @param messagesJson serialized messages JSON
	 */
	public void setMessagesJson(String messagesJson) {
		this.messagesJson = messagesJson;
	}

	/**
	 * Returns the associated project id.
	 *
	 * @return project id
	 */
	public String getProjectId() {
		return projectId;
	}

	/**
	 * Sets the associated project id.
	 *
	 * @param projectId project id
	 */
	public void setProjectId(String projectId) {
		this.projectId = projectId;
	}

}
