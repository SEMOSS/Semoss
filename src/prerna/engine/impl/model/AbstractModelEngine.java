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

import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongSupplier;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.github.f4b6a3.uuid.alt.GUID;

import prerna.auth.User;
import prerna.auth.utils.SecurityModelMetadataUtils;
import prerna.engine.api.IEngine;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.ModelModalityEnum;
import prerna.engine.impl.AbstractEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.message.AbstractMessage;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.MediaMessagePart;
import prerna.engine.impl.model.message.MessageIO;
import prerna.engine.impl.model.message.MessageInputMedia;
import prerna.engine.impl.model.message.MessagePart;
import prerna.engine.impl.model.message.MessageUtils;
import prerna.engine.impl.model.message.ResponseMessage;
import prerna.engine.impl.model.responses.AbstractModelEngineResponse;
import prerna.engine.impl.model.responses.AskErrorModelEngineResponse;
import prerna.engine.impl.model.responses.AskModelEngineResponse;
import prerna.engine.impl.model.responses.EmbeddingsModelEngineResponse;
import prerna.engine.impl.model.usage.ModelUsageLimitException;
import prerna.engine.impl.model.usage.ModelUsageReport;
import prerna.engine.impl.model.usage.ModelUsageRequest;
import prerna.engine.impl.model.usage.AdmittedModelCall;
import prerna.engine.impl.model.workers.ModelEngineInferenceLogsWorker;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.sablecc2.om.execptions.SemossModelEngineException;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ValueUtils;

public abstract class AbstractModelEngine extends AbstractEngine implements IModelEngine {

	private static final Logger classLogger = LogManager.getLogger(AbstractModelEngine.class);

	public static final String OPEN_AI_KEY = "OPEN_AI_KEY";
	public static final String AWS_SECRET_KEY = "AWS_SECRET_KEY";
	public static final String AWS_ACCESS_KEY = "AWS_ACCESS_KEY";
	public static final String GCP_SERVICE_ACCOUNT_KEY = "GCP_SERVICE_ACCOUNT_KEY";

	public static final String MESSAGE_CONTENT = "content";
	public static final String ROLE = "role";
	public static final String TOOL_CALLS = "tool_calls";
	public static final String TYPE = "type";
	public static final String ID = "id";
	public static final String FUNCTION = "function";
	public static final String ARGUMENTS = "arguments";
	public static final String NAME = "name";
	// param keys
	public static final String FULL_PROMPT = "full_prompt";
	public static final String APPEND_FULL_PROMPT = "append_full_prompt";
	public static final String CONTEXT_WINDOW = "context_window";
	public static final String BUILT_IN_TOOLS = "built_in_tools";
	public static final String MAX_TOKENS = "max_tokens";
	public static final String THINKING = "thinking";
	public static final String EFFORT = "effort";
	public static final String TEMPERATURE = "temperature";
	public static final String THINKING_BUDGET = "thinking_budget";

	// the init script loading tells us the provider we are using
	// but we also want to know what the model brand actually is
	public static final String MODEL_BRAND = "MODEL_BRAND";

	protected boolean keepConversationHistory = false;
	protected int contextWindow = 0;
	protected boolean inferenceLogsEnbaled = Utility.isModelInferenceLogsEnabled();

	/**
	 * The engine's saved built-in tool selection from MODELMETADATA - a JSON object
	 * keyed by tool name. The security database is its only source of truth (the
	 * value is deliberately kept out of the smss), and it rides along on ask calls
	 * as the built_in_tools param unless the caller supplies their own.
	 */
	protected Object builtinTools = null;

	/**
	 * The max output tokens from MODELMETADATA to request when the caller does not
	 * name one. Legacy engines without a metadata row fall back to their SMSS. Null
	 * leaves the output limit to the python client/provider.
	 */
	protected Long maxTokens = null;

	/**
	 * Whether the model is capable of thinking/reasoning per the MODELMETADATA row.
	 * Null when the table does not say either way - only an explicit false blocks a
	 * caller from requesting thinking.
	 */
	protected Boolean reasoning = null;

	/**
	 * The model's reasoning config from MODELMETADATA - the catalog object holding
	 * default_enabled, default_effort, mandatory and supported_efforts. Null when
	 * the table does not define one, in which case caller-supplied efforts are
	 * passed through unchecked.
	 */
	protected Map<String, Object> reasoningConfig = null;

	/**
	 * Whether the model accepts a temperature per the MODELMETADATA row. Null when
	 * the table does not say either way - only an explicit false makes us drop a
	 * caller supplied temperature.
	 */
	protected Boolean temperatureSupported = null;

	/**
	 * Input modalities configured in MODELMETADATA, overridable per engine by an
	 * INPUT_MODALITIES smss property (an explicitly blank smss value disables
	 * enforcement). Null means request content is not restricted.
	 */
	protected Set<ModelModalityEnum> inputModalities = null;

	/**
	 * Whether the model accepts document attachments per the MODELMETADATA row (the
	 * static catalog's attachment flag). The catalog has no "file" input modality -
	 * its vocabulary stops at text/image/audio/video/pdf - so this flag is what
	 * lets generic FILE media (pptx, docx, xlsx, ...) through the input modality
	 * gate. Null when the table does not say.
	 */
	protected Boolean attachmentSupported = null;

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);

		// Resolve saved limits into the working properties for legacy consumers.
		// The original SMSS stays untouched; the metadata table owns token limits.
		fillModelSettingsFromMetadata();
		applySmssInputModalitiesOverride();

		this.keepConversationHistory = Boolean
				.parseBoolean(this.smssProp.getProperty(Constants.KEEP_CONVERSATION_HISTORY));
	}

	/**
	 * Query MODELMETADATA once on engine open. Its token limits replace legacy SMSS
	 * limits, including explicit clears. Downstream consumers (init-script
	 * substitution, getSmssProp and getContextWindow) share the resolved values.
	 * The original file contents remain untouched in origSmssProp.
	 */
	private void fillModelSettingsFromMetadata() {
		Map<String, Object> metadata = null;
		if (this.engineId != null && !this.engineId.isBlank()) {
			metadata = SecurityModelMetadataUtils.getModelMetadata(this.engineId);
		}

		ModelTokenLimits limits = ModelTokenLimits.resolve(metadata, this.smssProp);
		limits.applyTo(this.smssProp);
		this.contextWindow = limits.contextWindow();
		this.maxTokens = limits.maxTokens();
		if (metadata == null) {
			return;
		}

		this.builtinTools = metadata.get("builtinTools");
		this.inputModalities = toModalitySet(metadata.get("inputModalities"));

		if (metadata.get("reasoning") instanceof Boolean) {
			this.reasoning = (Boolean) metadata.get("reasoning");
		}
		if (metadata.get("temperature") instanceof Boolean) {
			this.temperatureSupported = (Boolean) metadata.get("temperature");
		}
		if (metadata.get("attachment") instanceof Boolean) {
			this.attachmentSupported = (Boolean) metadata.get("attachment");
		}
		Map<String, Object> config = ValueUtils.toStringKeyMap(metadata.get("reasoningConfig"));
		if (config != null) {
			this.reasoningConfig = config.isEmpty() ? null : config;
		}
	}

	/**
	 * Input modalities retain their per-engine SMSS override. An INPUT_MODALITIES
	 * property that is present but blank disables enforcement entirely - the
	 * per-engine escape hatch when stored metadata is wrong.
	 */
	private void applySmssInputModalitiesOverride() {
		String smssModalities = this.smssProp.getProperty(Constants.INPUT_MODALITIES);
		if (smssModalities == null) {
			return;
		}
		this.inputModalities = smssModalities.isBlank() ? null
				: toModalitySet(Arrays.asList(smssModalities.split(",")));
	}

	/**
	 * Normalize a stored modality list. Unrecognized values are logged and skipped
	 * rather than thrown - a dirty metadata row must not stop the engine from
	 * opening (strict validation happens at the write path).
	 *
	 * @param value the stored list; anything that is not a collection counts as
	 *              none
	 * @return the modalities, or null when the list names none that is recognized
	 */
	private Set<ModelModalityEnum> toModalitySet(Object value) {
		if (!(value instanceof Collection<?>)) {
			return null;
		}
		Set<ModelModalityEnum> modalities = EnumSet.noneOf(ModelModalityEnum.class);
		for (Object modality : (Collection<?>) value) {
			if (modality == null || modality.toString().isBlank()) {
				continue;
			}
			try {
				modalities.add(ModelModalityEnum.fromName(modality.toString()));
			} catch (IllegalArgumentException e) {
				classLogger.warn("Model {} has an unrecognized input modality '{}' - ignoring it", this.engineId,
						modality);
			}
		}
		return modalities.isEmpty() ? null : modalities;
	}

	/**
	 * Resolve the thinking params for an ask call against the model's reasoning
	 * metadata. Caller-supplied values win, but a caller cannot turn thinking on
	 * when the metadata marks reasoning false, and a named effort must sit inside
	 * the config's supported_efforts list. When the caller says nothing, the
	 * config's defaults (default_enabled/mandatory and default_effort) ride along
	 * instead. Without a reasoning config the caller's effort is passed through
	 * unchecked.
	 *
	 * @param parameters the caller's parameters, which the defaults are added to,
	 *                   or null
	 * @return the parameters map, created when metadata defaults need a home
	 * @throws IllegalArgumentException when the caller asks for thinking on a model
	 *                                  whose metadata marks reasoning off, or for
	 *                                  an effort the config does not support
	 */
	protected Map<String, Object> applyReasoningParameters(Map<String, Object> parameters) {
		// What the caller set: thinking, and an effort or a thinking budget
		boolean callerSetThinking = parameters != null && parameters.containsKey(THINKING);
		boolean callerSetEffort = parameters != null
				&& (parameters.containsKey(EFFORT) || parameters.containsKey(THINKING_BUDGET));

		boolean thinkingOn;
		if (callerSetThinking) {
			// The caller's value decides, but a model whose metadata marks reasoning off
			// refuses a request to turn thinking on
			thinkingOn = isThinkingRequested(parameters.get(THINKING));
			if (thinkingOn && Boolean.FALSE.equals(this.reasoning)) {
				throw new IllegalArgumentException(
						"Thinking was requested but this model does not support thinking/reasoning");
			}
		} else {
			// Otherwise thinking is on when the reasoning config enables it by default
			// or makes it mandatory, and the metadata does not mark reasoning off
			thinkingOn = this.reasoningConfig != null && !Boolean.FALSE.equals(this.reasoning)
					&& (Boolean.TRUE.equals(this.reasoningConfig.get("default_enabled"))
							|| Boolean.TRUE.equals(this.reasoningConfig.get("mandatory")));
		}

		// Thinking off: the parameters go on as they are
		if (!thinkingOn) {
			return parameters;
		}

		// A caller's named effort must be one the reasoning config supports
		if (callerSetEffort && this.reasoningConfig != null) {
			validateEffortAllowed(parameters.get(EFFORT));
		}

		// A map for the defaults below, when the caller gave none
		if (parameters == null) {
			parameters = new HashMap<>();
		}
		// Thinking the config turns on goes to the client as thinking=true
		if (!callerSetThinking) {
			parameters.put(THINKING, Boolean.TRUE);
		}
		// Without a caller's effort or budget, the config's default effort goes
		// along when it names one
		if (!callerSetEffort) {
			String defaultEffort = getDefaultEffort();
			if (defaultEffort != null) {
				parameters.put(EFFORT, defaultEffort);
			}
		}
		return parameters;
	}

	/**
	 * Drop a caller supplied temperature when the MODELMETADATA row marks the model
	 * as not accepting one - the reasoning models in particular reject the param
	 * outright, and callers (including our own reactors that hardcode a
	 * temperature) should not have to know which model is behind the engine. A null
	 * or true metadata value leaves the parameters untouched.
	 *
	 * @param parameters the caller's parameters, which the temperature is removed
	 *                   from, or null
	 * @return the same parameters map, minus the temperature when unsupported
	 */
	protected Map<String, Object> applyTemperatureParameter(Map<String, Object> parameters) {
		// Only a model whose metadata marks temperature unsupported loses it
		if (parameters == null || parameters.isEmpty() || !Boolean.FALSE.equals(this.temperatureSupported)) {
			return parameters;
		}

		// Every key that names the temperature, in any case and with spaces
		// trimmed, is removed from the map itself
		Iterator<Map.Entry<String, Object>> entries = parameters.entrySet().iterator();
		while (entries.hasNext()) {
			Map.Entry<String, Object> entry = entries.next();
			if (entry.getKey() != null && TEMPERATURE.equalsIgnoreCase(entry.getKey().trim())) {
				entries.remove();
				classLogger.info(
						"Dropping the temperature param for model {} - the model metadata says it is not supported",
						Utility.cleanLogString(this.engineId));
			}
		}
		return parameters;
	}

	/**
	 * Whether a caller-supplied thinking param asks for thinking to be on - either
	 * a truthy flag (mirroring the python string_to_bool values) or an anthropic
	 * style config map whose type is enabled/adaptive.
	 *
	 * @param thinkingParam the caller's thinking parameter: a flag, a number, text
	 *                      or a config map, or null
	 * @return whether it asks for thinking to be on; false for null
	 */
	private static boolean isThinkingRequested(Object thinkingParam) {
		if (thinkingParam == null) {
			return false;
		}
		if (thinkingParam instanceof Map) {
			Object type = ((Map<?, ?>) thinkingParam).get("type");
			return "enabled".equals(type) || "adaptive".equals(type);
		}
		if (thinkingParam instanceof Boolean) {
			return (Boolean) thinkingParam;
		}
		if (thinkingParam instanceof Number) {
			return ((Number) thinkingParam).intValue() != 0;
		}
		String value = thinkingParam.toString().trim().toLowerCase();
		return value.equals("true") || value.equals("t") || value.equals("yes") || value.equals("y")
				|| value.equals("1");
	}

	/**
	 * A caller-named effort must be one of the config's supported_efforts when the
	 * config defines that list. Numeric token budgets are left for the python side
	 * to bucket onto the effort ladder.
	 *
	 * @param effortParam the caller's effort, by name or as a token budget, or null
	 * @throws IllegalArgumentException when a named effort is not in the config's
	 *                                  list
	 */
	private void validateEffortAllowed(Object effortParam) {
		if (effortParam == null || effortParam instanceof Number) {
			// only a thinking_budget or a raw budget - nothing to check
			return;
		}
		Object supported = this.reasoningConfig.get("supported_efforts");
		if (!(supported instanceof List) || ((List<?>) supported).isEmpty()) {
			return;
		}
		String effort = effortParam.toString().trim();
		if (effort.isEmpty() || effort.matches("-?\\d+")) {
			return;
		}
		for (Object allowed : (List<?>) supported) {
			if (allowed != null && effort.equalsIgnoreCase(allowed.toString().trim())) {
				return;
			}
		}
		throw new IllegalArgumentException(
				"Effort '" + effort + "' is not supported for this model. Supported efforts: " + supported);
	}

	/**
	 * The config's default_effort as a canonical lowercase string, or null when the
	 * config does not name one.
	 *
	 * @return the default effort in lower case, or null when there is no config or
	 *         it names none
	 */
	private String getDefaultEffort() {
		if (this.reasoningConfig == null) {
			return null;
		}
		Object value = this.reasoningConfig.get("default_effort");
		if (!(value instanceof String) || ((String) value).trim().isEmpty()) {
			return null;
		}
		return ((String) value).trim().toLowerCase();
	}

	/**
	 * Executes a model request using the current input message.
	 *
	 * @param inputMessage    current input sent to the model
	 * @param insight         current insight
	 * @param roomId          current room identifier
	 * @param hyperParameters model request parameters
	 * @return model response
	 */
	protected abstract AskModelEngineResponse askCall(InputMessage inputMessage, Insight insight, String roomId,
			Map<String, Object> hyperParameters);

	/**
	 * Adapts the legacy model request arguments to an {@link InputMessage}.
	 *
	 * @param question        input text
	 * @param fullPrompt      optional full prompt
	 * @param context         optional system prompt
	 * @param insight         current insight
	 * @param roomId          current room identifier
	 * @param hyperParameters model request parameters
	 * @return model response
	 * @deprecated override and call
	 *             {@link #askCall(InputMessage, Insight, String, Map)} instead
	 */
	@Deprecated
	public AskModelEngineResponse askCall(String question, Object fullPrompt, String context, Insight insight,
			String roomId, Map<String, Object> hyperParameters) {
		Room room = new Room();
		room.setId(roomId);
		room.setInsight(insight);

		Map<String, Object> messageParameters = hyperParameters == null ? new HashMap<>()
				: new HashMap<>(hyperParameters);
		if (fullPrompt != null) {
			messageParameters.put(FULL_PROMPT, fullPrompt);
		}

		InputMessage inputMessage = InputMessage.builder(room).withText(question).withSystemPrompt(context)
				.withParamMap(messageParameters).build();
		return askCall(inputMessage, insight, roomId, hyperParameters);
	}

	/**
	 * Returns the final message in a full prompt as the input that owns the next
	 * model response.
	 *
	 * @param messages normalized messages created from the full prompt
	 * @return the final input message
	 * @throws IllegalArgumentException when the full prompt does not end with an
	 *                                  input message
	 */
	static InputMessage requireFinalInputMessage(List<AbstractMessage> messages) {
		// An empty prompt has no input for the model to answer
		if (messages == null || messages.isEmpty()) {
			throw new IllegalArgumentException("Full prompt must end with an input message");
		}
		// The last message must be an input: the model's reply answers it
		AbstractMessage finalMessage = messages.get(messages.size() - 1);
		if (!(finalMessage instanceof InputMessage)) {
			throw new IllegalArgumentException("Full prompt must end with an input message");
		}
		return (InputMessage) finalMessage;
	}

	/**
	 * Sends a room's ask to the model and returns the model's reply. With a full
	 * prompt, its messages replace the room's messages, or follow them with
	 * {@code APPEND_FULL_PROMPT}, and the reply is added and the room saved here.
	 * Otherwise the provider payload is the room's branch that ends at the input
	 * message, and this method adds nothing to the room. The call is admitted under
	 * the usage limits before it runs, then billed and logged.
	 *
	 * @param inputMessage the message the model answers
	 * @param room         the room the ask is made in
	 * @param parameters   the call's parameters, or null; this method writes into
	 *                     them, {@code message_json} included
	 * @return the model's reply
	 * @throws IllegalArgumentException   when the input message is null, a full
	 *                                    prompt does not end with an input message,
	 *                                    or a message carries media the model does
	 *                                    not take
	 * @throws ModelUsageLimitException   when a usage limit refuses the call
	 * @throws SemossModelEngineException when the model's client returns an error
	 *                                    response
	 */
	@Override
	public AskModelEngineResponse askRoom(InputMessage inputMessage, Room room, Map<String, Object> parameters) {
		// A call needs the message the model answers
		if (inputMessage == null) {
			throw new IllegalArgumentException("Input message cannot be null");
		}

		// The steps below write into the parameters, such as message_json, so a
		// call without any gets an empty map
		if (parameters == null) {
			parameters = new HashMap<String, Object>();
		}
		// a router model passes its own usage ceiling on to the model it routes to
		Object passedOnCeiling = ModelUsageRestrictionUtility.takeUsageCeiling(parameters);
		// The user the usage limits apply to; a room without an insight has none
		User user = room.getInsight() == null ? null : room.getInsight().getUser();

		// The inference log records the message's text, or its tool output, and the
		// model answers the message, unless a full prompt below replaces both
		String promptForLogs = inputMessage.getFullInputPrompt();
		InputMessage inferenceInputMessage = inputMessage;

		// if full prompt is being sent, convert the full prompt to a set of
		// AbstractMessages
		// then set the message_json to be the new abstractMessages
		Object fullPrompt = parameters.remove(FULL_PROMPT);
		// Only a full prompt changes the room's messages here, so only it takes the
		// room's mutation lock; a null room gives a lock that holds nothing
		try (RoomMessageStore.RoomMutationLock ignored = RoomMessageStore
				.acquireMutationLock(fullPrompt != null ? room : null)) {
			// kept so a call refused by a usage limit leaves the room as it was
			List<AbstractMessage> messagesBefore = fullPrompt != null ? new ArrayList<>(room.getMessages()) : null;
			if (fullPrompt != null) {
				// The full prompt becomes room messages; its last message must be the input
				// the model answers
				List<AbstractMessage> messageList = MessageUtils.convertFullPrompt(fullPrompt, room, this);
				inferenceInputMessage = requireFinalInputMessage(messageList);
				// APPEND_FULL_PROMPT adds the messages after the room's history instead of
				// replacing it
				Object appendFullPrompt = parameters.remove(APPEND_FULL_PROMPT);
				if (appendFullPrompt != null && Boolean.parseBoolean(appendFullPrompt + "")) {
					// The room's history is reloaded from its latest saved copy first
					RoomMessageStore.refreshFromLatestProjection(room,
							User.getPrimaryUserIdAndTypePair(room.getInsight().getUser()));
					// the provider payload is the full merged list; validate it
					// before mutating the room so a rejected request does not
					// leave never-sent messages in the cached room history
					List<AbstractMessage> outbound = new ArrayList<>(room.getMessages());
					outbound.addAll(messageList);
					validateInputModalities(outbound);
					// The messages join the room, and the payload below is built from the
					// room's whole list
					room.getMessages().addAll(messageList);
					messageList = room.getMessages();
				} else {
					// Otherwise the full prompt's messages, checked first, replace the room's
					// messages
					validateInputModalities(messageList);
					room.setMessages(messageList);
				}
				// The provider payload: the list, checked, cut to the provider's context and
				// serialized with image data inline
				parameters.put("message_json", RoomMessageStore.providerMessageHistory(room, messageList));

				// A caller's tool choice, as a string or a map, goes on in the MCP shape
				Object toolChoiceObj = parameters.get("tool_choice");
				if (toolChoiceObj != null) {
					Map<String, Object> mcpToolChoice = MessageUtils.toMCPToolChoice(toolChoiceObj);
					if (mcpToolChoice != null) {
						parameters.put("tool_choice", mcpToolChoice);
					}
				}

				// A tool list made only of maps goes on as MCP tool definitions, with the
				// provider's built-in tools passed through; any other list goes as it is
				Object toolsObj = parameters.get("tools");
				if (toolsObj instanceof List<?>) {
					boolean convertable = true;
					List<Map<String, Object>> toolsList = new ArrayList<>();
					for (Object obj : (List<?>) toolsObj) {
						Map<String, Object> tool = ValueUtils.toStringKeyMap(obj);
						if (tool == null) {
							convertable = false;
							break;
						}
						toolsList.add(tool);
					}
					if (convertable) {
						List<Map<String, Object>> mcpTools = MessageUtils.convertOpenAIToMCPTools(toolsList);
						if (mcpTools != null) {
							parameters.put("tools", mcpTools);
						}
					}
				}

				// The inference log records the room's messages, as JSON, as the prompt
				// and the full prompt
				fullPrompt = MessageUtils.toJsonArray(room.getMessages());
				promptForLogs = (String) fullPrompt;
			}

			if (fullPrompt == null) {
				// incremental ask: the provider payload is the branch ending at
				// inputMessage (the fullPrompt path validated its list above)
				validateInputModalities(room.getMessages(), inferenceInputMessage);
				parameters.put("message_json",
						RoomMessageStore.messageHistoryWithNewMessage(room, inferenceInputMessage));
			}

			// usage limits: refuse the call, or reserve its ceiling, before it runs
			AdmittedModelCall admittedCall;
			try {
				admittedCall = orNoLimits(
						ModelUsageRestrictionUtility.admit(user, this, usageRequestFor(askUsageRequest(parameters))));
			} catch (RuntimeException e) {
				// A refusal puts the room's messages back as they were
				restoreMessages(room, messagesBefore);
				throw e;
			}
			// the admitted call's usage left goes to the Python client as usage_ceiling;
			// the client fits the call in it with its own count of the prompt
			Map<String, Object> callParameters = acceptsUsageCeiling()
					? ModelUsageRestrictionUtility.withUsageCeiling(parameters, admittedCall, passedOnCeiling)
					: parameters;

			// The call's start and end times go to its bill and its inference log
			ZonedDateTime inputTime = ZonedDateTime.now();
			AskModelEngineResponse askModelResponse;
			try {
				// The engine makes the call and returns once the model's whole reply, or an
				// error response, is in
				askModelResponse = askCall(inferenceInputMessage, room.getInsight(), room.getId(), callParameters);
			} catch (ModelUsageLimitException e) {
				// the call never reached the provider: give back the reservation, and
				// turn a client's does-not-fit refusal into one that names the limit
				admittedCall.release();
				restoreMessages(room, messagesBefore);
				throw e.callDoesNotFit() ? admittedCall.doesNotFit(e) : e;
			} catch (RuntimeException e) {
				// Any other failure gives back the reservation and passes the error on
				admittedCall.release();
				throw e;
			}
			ZonedDateTime outputTime = ZonedDateTime.now();

			// The model's client returned an error response instead of a reply
			if (AskModelEngineResponse.ERROR.equals(askModelResponse.getMessageType())) {
				AskErrorModelEngineResponse errorDetails = (AskErrorModelEngineResponse) askModelResponse;
				// the client found the call does not fit in its ceiling and refused it
				// before the provider saw it, so nothing was used
				if (errorDetails.callDoesNotFit()) {
					admittedCall.release();
					restoreMessages(room, messagesBefore);
					throw admittedCall
							.doesNotFit(ModelUsageLimitException.doesNotFit(errorDetails.getStringResponse()));
				}
				// a failed call is billed what the provider reported, which is usually
				// nothing
				admittedCall.bill(ModelUsageReport.of(errorDetails, 0));
				// The error response gets a message id and the room's id, and goes up
				// inside the exception
				askModelResponse.setMessageId(GUID.v7().toUUID().toString());
				askModelResponse.setRoomId(room.getId());
				throw providerError(errorDetails);
			}

			// The reply gets its own message id, which the inference log records as
			// the transaction id, and the room's id
			askModelResponse.setMessageId(GUID.v7().toUUID().toString());
			askModelResponse.setRoomId(room.getId());

			// bill the call before anything else reads the counters
			Long costMicros = ModelUsageRestrictionUtility.bill(admittedCall, askModelResponse, inputTime, outputTime);

			// The insight and project the call was made in
			String insightId = room.getInsight().getInsightId();
			String projectId = room.getInsight().getProjectId();
			// if the insight project id is null, check if one exists on the room
			if (projectId == null) {
				projectId = room.getProjectId();
			}

			// With inference logs on, a separate thread writes the call's rows, with its
			// billing source and cost, so the reply does not wait on the write
			// @formatter:off
			if (inferenceLogsEnbaled) {
				Thread inferenceRecorder = new Thread(new ModelEngineInferenceLogsWorker (
						/*messageId*/ inferenceInputMessage.getMessageId(),
						/*transactionId*/askModelResponse.getMessageId(),
						/*messageMethod*/inferenceLogMessageMethod("ask"),
						/*engine*/this,
						/*insightId*/room.getInsight().getInsightId(),
						/*projectContextId*/room.getInsight().getContextProjectId(),
						/*projectId*/room.getInsight().getProjectId(),
						/*user*/room.getInsight().getUser(),
						/*sessionId*/ThreadStore.getSessionId(),
						/*roomId*/room.getId(),
						/*context*/inferenceInputMessage.getSystemPrompt(),
						/*prompt*/promptForLogs,
						/*fullPrompt*/fullPrompt,
						/*promptTokens*/askModelResponse.getNumberOfTokensInPrompt(),
						/*inputTime*/inputTime,
						/*response*/askModelResponse.getStringResponse(),
						/*responseTokens*/askModelResponse.getNumberOfTokensInResponse(),
						/*outputTime*/outputTime,
						/*inputTokens*/askModelResponse.getNumberOfTokensInPrompt(),
						/*outputTokens*/askModelResponse.getNumberOfTokensInResponse(),
						/*cacheReadTokens*/askModelResponse.getNumberOfCacheReadTokens(),
						/*cacheCreationTokens*/askModelResponse.getNumberOfCacheCreationTokens(),
						/*thinkingTokens*/askModelResponse.getNumberOfThinkingTokens()
						).withBilling(admittedCall.billedTo(), costMicros));
				inferenceRecorder.start();
			}
			// @formatter:on

			String currentRoomName = room.getRoomName();

			// A full prompt's turn is named, added to the room and saved here; an
			// incremental ask leaves the room to its caller
			if (fullPrompt != null) {
				// Grabbing room name from first input message if room name is empty
				if (currentRoomName == null || currentRoomName.isEmpty()) {
					String roomName = null;
					if (!room.getMessages().isEmpty()) {
						AbstractMessage first = room.getMessages().get(0);
						if (first instanceof InputMessage) {
							String uiPrompt = ((InputMessage) first).getInputUIPrompt();
							if (uiPrompt != null && !uiPrompt.trim().isEmpty()) {
								roomName = uiPrompt.substring(0, Math.min(uiPrompt.length(), 100));
							}
						}
					}

					// A name found is saved to the room's row
					if (roomName != null && !roomName.trim().isEmpty()) {
						ModelInferenceLogsUtils.doSetNameForRoom(
								User.getPrimaryUserIdAndTypePair(room.getInsight().getUser()), room.getId(), roomName);
					}
				}

				// The reply joins the room's messages as a response message
				ResponseMessage response = ResponseMessage.Builder.fromAskModelEngineResponse(askModelResponse).build();
				room.getMessages().add(response);

				// set transaction id for both pieces
				inferenceInputMessage.setTransactionId(response.getMessageId());
				inferenceInputMessage.setTokensInMessage(askModelResponse.getNumberOfTokensInPrompt());
				inferenceInputMessage.setCacheReadTokens(askModelResponse.getNumberOfCacheReadTokens());
				response.setTransactionId(response.getMessageId());

				// The reply records its model, its parent (the question) and its tokens
				response.setModel(this);
				response.setParentMessageId(inferenceInputMessage.getMessageId());
				response.setTokensInMessage(askModelResponse.getNumberOfTokensInResponse());

				// The room's messages, with the reply, are saved; on a cancelled agent
				// run's thread the save throws instead of writing
				RoomMessageStore.persist(room, User.getPrimaryUserIdAndTypePair(room.getInsight().getUser()));
			}

			return askModelResponse;
		}
	}

	/**
	 * Puts the room's messages back as they were before a call a usage limit
	 * refused, so messages that were never sent are not kept in the room.
	 *
	 * @param room           the room
	 * @param messagesBefore its messages before the call, or null when the call did
	 *                       not change them
	 */
	private static void restoreMessages(Room room, List<AbstractMessage> messagesBefore) {
		// Only a full prompt changes the room's messages, so only it kept a copy
		if (messagesBefore != null) {
			room.setMessages(messagesBefore);
		}
	}

	@Override
	public Set<ModelModalityEnum> getInputModalities() {
		return this.inputModalities == null ? null : Collections.unmodifiableSet(this.inputModalities);
	}

	/**
	 * Enforce the configured input modalities on the exact outbound message list.
	 * The rules, chosen so enforcement never rejects content the model is not
	 * actually asked to accept:
	 * <ul>
	 * <li>Only INPUT-direction messages are checked - the model's own responses in
	 * history are its output, not caller input.</li>
	 * <li>Only MEDIA parts are checked - a text command is required on every ask
	 * and system prompts are platform-injected, so TEXT is never a basis for
	 * rejection.</li>
	 * <li>Media whose modality cannot be determined (no MIME type, opaque URL)
	 * passes - enforcement fails open on unknowns; strict typing belongs to the
	 * metadata write path.</li>
	 * </ul>
	 */
	@Override
	public void validateInputModalities(List<AbstractMessage> outboundMessages) {
		// A model with no configured input modalities takes any media
		if (this.inputModalities == null || outboundMessages == null) {
			return;
		}
		// Each message is checked; media the model does not take throws
		for (AbstractMessage message : outboundMessages) {
			validateInputModalities(message);
		}
	}

	/**
	 * Branch-scoped variant for the incremental ask path: validates the
	 * root-to-leaf branch ending at {@code inputMessage} (or at the current tail
	 * when null), matching the payload the provider history builders serialize.
	 *
	 * @param messages     the conversation's messages, or null for none
	 * @param inputMessage the message the branch ends at, or null for the last of
	 *                     the messages
	 * @throws IllegalArgumentException when the branch holds media the model does
	 *                                  not take
	 */
	void validateInputModalities(List<AbstractMessage> messages, AbstractMessage inputMessage) {
		// A model with no configured input modalities takes any media
		if (this.inputModalities == null) {
			return;
		}
		List<AbstractMessage> requestMessages = messages == null ? List.of() : messages;
		// The branch ends at the input message, or at the last message when there
		// is none; with neither there is nothing to check
		AbstractMessage leaf = inputMessage;
		if (leaf == null) {
			if (requestMessages.isEmpty()) {
				return;
			}
			leaf = requestMessages.get(requestMessages.size() - 1);
		}
		// Only the root-to-leaf branch is checked: the payload carries no other
		validateInputModalities(messageBranch(requestMessages, leaf));
	}

	/**
	 * Collects a message and its parents, up to the root of the conversation, for
	 * reading their part types. Unlike the payload builders it makes no
	 * tool-pruning copies. A parent that is not among the messages ends the walk,
	 * and so does a message met twice, so a cycle ends.
	 *
	 * @param messages the conversation's messages
	 * @param leaf     the message to start from
	 * @return the branch, from the leaf up to the root
	 */
	private static List<AbstractMessage> messageBranch(List<AbstractMessage> messages, AbstractMessage leaf) {
		Map<String, AbstractMessage> messagesById = new HashMap<>();
		for (AbstractMessage message : messages) {
			if (message != null && message.getMessageId() != null) {
				messagesById.put(message.getMessageId(), message);
			}
		}
		List<AbstractMessage> branch = new ArrayList<>();
		Set<String> visited = new HashSet<>();
		AbstractMessage current = leaf;
		while (current != null) {
			String messageId = current.getMessageId();
			if (messageId != null && !visited.add(messageId)) {
				break;
			}
			branch.add(current);
			String parentMessageId = current.getParentMessageId();
			current = parentMessageId == null ? null : messagesById.get(parentMessageId);
		}
		return branch;
	}

	/**
	 * Checks the media of one message against the configured input modalities. A
	 * message the model wrote passes, and so does media whose modality is not
	 * known.
	 *
	 * @param message the message, or null
	 * @throws IllegalArgumentException when the message holds media the model does
	 *                                  not take
	 */
	private void validateInputModalities(AbstractMessage message) {
		if (message == null || message.getIo() == MessageIO.OUTPUT) {
			return;
		}
		List<MessagePart> parts = message.getParts();
		if (parts == null) {
			return;
		}
		for (MessagePart part : parts) {
			ModelModalityEnum modality = modalityFor(part);
			if (modality != null) {
				requireInputModalityAllowed(modality);
			}
		}
	}

	/**
	 * Throw when the given modality is not in the configured input modalities.
	 * No-op when the engine does not restrict input.
	 * <p>
	 * FILE is special-cased: the static catalog never declares a "file" modality,
	 * so a generic document (pptx, docx, xlsx, json, ...) is also allowed when the
	 * model accepts attachments or already accepts PDF documents. The provider
	 * remains the authority on which specific file types it can parse.
	 *
	 * @param modality the modality of the media being sent
	 * @throws IllegalArgumentException when the model does not take the modality
	 */
	protected void requireInputModalityAllowed(ModelModalityEnum modality) {
		if (this.inputModalities == null || this.inputModalities.contains(modality)) {
			return;
		}
		if (modality == ModelModalityEnum.FILE && allowsGenericFileInput()) {
			return;
		}
		String model = this.engineName == null || this.engineName.isBlank() ? this.engineId : this.engineName;
		throw new IllegalArgumentException("Model " + model + " does not allow " + modality.name()
				+ " input. Configured input modalities: " + this.inputModalities);
	}

	/**
	 * Whether generic FILE media may be sent even though FILE is not listed in the
	 * configured input modalities: true when the metadata row flags attachment
	 * support or when PDF documents are already accepted.
	 *
	 * @return whether a generic file may be sent
	 */
	private boolean allowsGenericFileInput() {
		if (Boolean.TRUE.equals(this.attachmentSupported)) {
			return true;
		}
		return this.inputModalities != null && this.inputModalities.contains(ModelModalityEnum.PDF);
	}

	/**
	 * The modality a message part is checked under. Only media has one: text,
	 * system prompts, tool calls, tool results and thinking are not checked.
	 *
	 * @param part the message part, or null
	 * @return the modality, or null when the part is not checked or its media's
	 *         modality is not known
	 */
	private static ModelModalityEnum modalityFor(MessagePart part) {
		if (part == null) {
			return null;
		}
		// exhaustive on purpose: a new part type must decide here whether it
		// carries a validatable modality
		return switch (part.getType()) {
		case MEDIA -> modalityFor((MediaMessagePart) part);
		case TEXT, SYSTEM, TOOL_CALL, TOOL_RESULT, THINKING, UNKNOWN -> null;
		};
	}

	/**
	 * The modality of a media part, from the MIME type of its media.
	 *
	 * @param part the media part
	 * @return the modality, or null when the part has no media or its type is not
	 *         known
	 */
	private static ModelModalityEnum modalityFor(MediaMessagePart part) {
		MessageInputMedia media = part.getMediaInfo();
		return media == null ? null : ModelModalityEnum.fromMimeType(media.resolveMimeType());
	}

	/**
	 * messageMethod recorded on inference log rows written by this engine.
	 * Delegating engines (e.g. the model router) override this to tag their rows,
	 * so ask-history queries and usage aggregations can separate the delegating row
	 * from the actual model call.
	 *
	 * @param method the call's own name, such as {@code ask} or {@code embeddings}
	 * @return the method to record, which is the name as given unless an engine
	 *         overrides this
	 */
	protected String inferenceLogMessageMethod(String method) {
		return method;
	}

	@Override
	@Deprecated
	public AskModelEngineResponse ask(String question, String context, Insight insight,
			Map<String, Object> parameters) {
		Room room = RoomUtils.createRoomIfNotExists(null, insight, this, question);
		InputMessage msg = InputMessage.builder(room).withSystemPrompt(context).withText(question)
				.withModelType(this.getModelType()).withParamMap(parameters).build();
		ResponseMessage response = room.ask(msg, this);
		return response.getModelEngineResponse();
	}

	/**
	 * Makes the embeddings call to the model, in the way each engine makes it.
	 * {@link #embeddings} calls it, and does the usage limits, the billing and the
	 * inference logs around it.
	 *
	 * @param stringsToEmbed the texts to embed
	 * @param insight        the insight the call is made from
	 * @param parameters     the parameters to send to the model, or null
	 * @return the texts' embeddings, with the tokens the call used
	 */
	protected abstract EmbeddingsModelEngineResponse embeddingsCall(List<String> stringsToEmbed, Insight insight,
			Map<String, Object> parameters);

	@Override
	public EmbeddingsModelEngineResponse embeddings(List<String> stringsToEmbed, Insight insight,
			Map<String, Object> parameters) {
		return runCallWithoutOutput("embeddings", stringsToEmbed,
				() -> ModelUsageRequest.estimateTokens(stringsToEmbed), insight, parameters,
				callParameters -> embeddingsCall(stringsToEmbed, insight, callParameters));
	}

	/**
	 * Runs a call that reads its input and writes no text, such as embeddings or a
	 * rerank: admits it under the caller's usage limits, makes it, bills it per
	 * input token and writes it to the inference logs.
	 *
	 * @param method     the name of the call in the inference logs
	 * @param input      what the model reads, for the inference logs
	 * @param estimate   works out the input's tokens, which happens only when a
	 *                   token or cost rule applies
	 * @param insight    the insight the call is made from
	 * @param parameters the caller's parameters, or null
	 * @param call       makes the call with the parameters to send
	 * @return the model's response, with its usage on it
	 */
	protected <R extends AbstractModelEngineResponse<?>> R runCallWithoutOutput(String method, List<String> input,
			LongSupplier estimate, Insight insight, Map<String, Object> parameters,
			Function<Map<String, Object>, R> call) {
		// the caller's parameters are left as they are, since they are often reused
		Map<String, Object> callParameters = parameters == null ? null : new HashMap<>(parameters);
		Object passedOnCeiling = ModelUsageRestrictionUtility.takeUsageCeiling(callParameters);
		AdmittedModelCall admittedCall = orNoLimits(ModelUsageRestrictionUtility.admit(insight.getUser(), this,
				usageRequestFor(ModelUsageRequest.embeddings(estimate))));
		if (acceptsUsageCeiling()) {
			callParameters = ModelUsageRestrictionUtility.withUsageCeiling(callParameters, admittedCall,
					passedOnCeiling);
		}

		ZonedDateTime inputTime = ZonedDateTime.now();
		R response;
		try {
			response = call.apply(callParameters);
		} catch (ModelUsageLimitException e) {
			// the call never reached the provider: give back the reservation, and
			// turn a client's does-not-fit refusal into one that names the limit
			admittedCall.release();
			throw e.callDoesNotFit() ? admittedCall.doesNotFit(e) : e;
		} catch (RuntimeException e) {
			admittedCall.release();
			throw e;
		}
		ZonedDateTime outputTime = ZonedDateTime.now();
		Long costMicros = ModelUsageRestrictionUtility.billEmbeddings(admittedCall, response, inputTime, outputTime);

		// @formatter:off
		if (inferenceLogsEnbaled) {
			String messageId = GUID.v7().toUUID().toString();
			Thread inferenceRecorder = new Thread(new ModelEngineInferenceLogsWorker (
					/*messageId*/messageId,
					/*transactionId*/messageId,
					/*messageMethod*/inferenceLogMessageMethod(method),
					/*engine*/this,
					/*insightId*/insight.getInsightId(),
					/*projectContextId*/insight.getContextProjectId(),
					/*projectId*/insight.getProjectId(),
					/*user*/insight.getUser(),
					/*sessionId*/ThreadStore.getSessionId(),
					/*roomId*/ThreadStore.getInsightId(),
					/*context*/null,
					/*prompt*/null,
					/*fullPrompt*/input,
					/*promptTokens*/response.getNumberOfTokensInPrompt(),
					/*inputTime*/inputTime,
					/*response*/"",
					/*responseTokens*/response.getNumberOfTokensInResponse(),
					/*outputTime*/outputTime
					).withBilling(admittedCall.billedTo(), costMicros));
			inferenceRecorder.start();
		}
		// @formatter:on

		return response;
	}

	/**
	 * Works out what an ask asks for, for admitting it under the usage limits that
	 * apply to the person calling.
	 *
	 * @param parameters the ask's parameters, with its {@code message_json}
	 * @return what the ask asks for, for its usage limits: a generous estimate of
	 *         the messages and tools, worked out only when a token or cost rule
	 *         applies since it reads the whole history, media included; and the
	 *         caller's or the model's output maximum
	 */
	protected ModelUsageRequest askUsageRequest(Map<String, Object> parameters) {
		// What the call sends: the provider payload and the tools
		Object messages = parameters.get("message_json");
		Object tools = parameters.get("tools");
		// The estimate is a supplier, run only when a token or cost rule applies;
		// the output maximum is the caller's, or else the model's
		return ModelUsageRequest.ask(() -> ModelUsageRequest.estimateTokens(messages, tools),
				ModelUsageRestrictionUtility.requestedMaxTokens(parameters, getMaxTokens()));
	}

	/**
	 * Lets an engine mark its own calls for usage limits. A router model marks its
	 * calls so the model it routes to counts them across all models.
	 *
	 * @param request what a call asks for
	 * @return the request to admit the call with
	 */
	protected ModelUsageRequest usageRequestFor(ModelUsageRequest request) {
		// An engine that does not mark its calls admits them as they are
		return request;
	}

	/**
	 * Whether the engine sends the call's {@code usage_ceiling} on with the call,
	 * for the Python client or the routed model to fit the call's output in.
	 * Engines that take it override this.
	 *
	 * @return whether the engine's calls take the {@code usage_ceiling} parameter,
	 *         which the Python clients and a router model do; other engines are
	 *         held to their reservation only
	 */
	protected boolean acceptsUsageCeiling() {
		return false;
	}

	/**
	 * Makes sure there is an admitted call, using one no limit applies to in place
	 * of null.
	 *
	 * @param admittedCall the admitted call, or null
	 * @return the admitted call, or one no limit applies to
	 */
	protected static AdmittedModelCall orNoLimits(AdmittedModelCall admittedCall) {
		// So a caller can release or bill the call without a null check
		return admittedCall == null ? AdmittedModelCall.none() : admittedCall;
	}

	/**
	 * The exception for an error the model's client returned in place of a reply,
	 * in a call of any kind. Its message is the one a user sees
	 * ({@link #providerErrorMessage(AskErrorModelEngineResponse)}), and it carries
	 * the error response.
	 *
	 * @param errorDetails the client's error response
	 * @return the exception to throw
	 */
	protected static SemossModelEngineException providerError(AskErrorModelEngineResponse errorDetails) {
		return new SemossModelEngineException(errorDetails, providerErrorMessage(errorDetails));
	}

	/**
	 * Logs an error the model's client returned under a new reference id, and gives
	 * the message a user sees for it: the status code, what it means and the
	 * reference ({@link SemossModelEngineException#providerErrorMessage}). The
	 * provider's own text stays in the log, because it can name accounts, users,
	 * resources and the policies that refused the call.
	 *
	 * @param errorDetails the client's error response
	 * @return the message for the user
	 */
	protected static String providerErrorMessage(AskErrorModelEngineResponse errorDetails) {
		String reference = GUID.v7().toUUID().toString();
		classLogger.error(
				"Model error {}: an error occurred in the {} client with status code {} for model {}. ERROR: {} TRACEBACK: {}",
				reference, errorDetails.getClient(), errorDetails.getCode(), errorDetails.getModel(),
				errorDetails.getStringResponse(), errorDetails.getTraceback());
		return SemossModelEngineException.providerErrorMessage(errorDetails.getCode(), errorDetails.getReason(),
				reference);
	}

	/**
	 * Throws when a Python client returned an error response in place of the result
	 * of a call: a refusal of a call that does not fit in what is left of the usage
	 * limit, or an error the provider returned, which the user sees as
	 * {@link #providerError(AskErrorModelEngineResponse)} gives it.
	 *
	 * @param output what the client returned
	 * @throws ModelUsageLimitException   when the call does not fit
	 * @throws SemossModelEngineException when the provider failed the call
	 */
	protected static void requireResult(Object output) {
		if (AdmittedModelCall.callDoesNotFit(output)) {
			throw ModelUsageLimitException.doesNotFit(AdmittedModelCall.doesNotFitMessage(output));
		}
		AskErrorModelEngineResponse error = AskErrorModelEngineResponse.fromOutput(output);
		if (error != null) {
			throw providerError(error);
		}
	}

	/**
	 * Whether the model is sent the earlier messages of a room's conversation with
	 * each ask, as the {@code KEEP_CONVERSATION_HISTORY} property of its smss sets.
	 *
	 * @return
	 */
	@Override
	public boolean keepsConversationHistory() {
		return this.keepConversationHistory;
	}

	@Override
	public IEngine.CATALOG_TYPE getCatalogType() {
		return IEngine.CATALOG_TYPE.MODEL;
	}

	@Override
	public String getCatalogSubType(Properties smssProp) {
		// if we know the model brand
		// return that for subtype
		if (smssProp.containsKey(MODEL_BRAND)) {
			return smssProp.getProperty(MODEL_BRAND);
		}
		// default to the model provider
		return this.getModelType().toString();
	}

	@Override
	public boolean holdsFileLocks() {
		return false;
	}

	@Override
	public int getContextWindow() {
		return this.contextWindow;
	}

	@Override
	public long getMaxTokens() {
		return this.maxTokens == null ? 0 : this.maxTokens;
	}
}
