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

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.ModelTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.model.desktop.DesktopAnswerStream;
import prerna.engine.impl.model.desktop.DesktopParsedAnswer;
import prerna.engine.impl.model.desktop.DesktopParsedAnswer.ToolCall;
import prerna.engine.impl.model.desktop.DesktopProgram;
import prerna.engine.impl.model.desktop.DesktopSession;
import prerna.engine.impl.model.desktop.DesktopStepAnswer;
import prerna.engine.impl.model.desktop.DesktopStepRegistry;
import prerna.engine.impl.model.desktop.DesktopStepRequest;
import prerna.engine.impl.model.desktop.DesktopStepRequestWriter;
import prerna.engine.impl.model.desktop.IDesktopRunner;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.MessageIO;
import prerna.engine.impl.model.message.MessagePart;
import prerna.engine.impl.model.message.TextMessagePart;
import prerna.engine.impl.model.message.ToolCallMessagePart;
import prerna.engine.impl.model.responses.AskModelEngineResponse;
import prerna.engine.impl.model.responses.AskStringModelEngineResponse;
import prerna.engine.impl.model.responses.AskToolModelEngineResponse;
import prerna.engine.impl.model.responses.EmbeddingsModelEngineResponse;
import prerna.engine.impl.model.usage.ModelUsageRequest;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.reactor.agent.exceptions.AgentCancelledException;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * A model that each person answers with a program on their own computer: a
 * command line program that is signed in to their own account, or the Ollama
 * that runs models there. SEMOSS keeps everything around the call: the room,
 * the guardrails, the usage limits, the tools and the logs. Only the answer
 * comes from the computer.
 *
 * <pre>
 * ENGINE_TYPE   prerna.engine.impl.model.DesktopCliModelEngine
 * MODEL_TYPE    DESKTOP_CLI
 * DESKTOP_CLI   claude
 * MODEL         claude-sonnet-5-6
 *
 * DESKTOP_CLI   ollama
 * MODEL         gemma4
 * </pre>
 * <p>
 * Each model call, or step, goes through the same classes:
 * </p>
 * <ol>
 * <li>{@link DesktopStepRequestWriter} writes the call as a
 * {@link DesktopStepRequest};</li>
 * <li>the {@link IDesktopRunner} of the {@link DesktopProgram} asks the
 * program: {@code ClaudeRunner}, {@code CodexRunner} or
 * {@code OllamaRunner};</li>
 * <li>the program's {@link DesktopStepAnswer} comes back, and its text goes to
 * the chat through the {@link DesktopAnswerStream} while it is written;</li>
 * <li>{@link DesktopParsedAnswer} finds the message and the tool calls in
 * it.</li>
 * </ol>
 * <p>
 * Where the runner is used depends on where SEMOSS runs. A server on the
 * computer of the one person who uses it asks the program itself, for any work,
 * when {@value #RUN_LOCALLY} is on. Any other server offers the step in the
 * {@link DesktopStepRegistry}, where a client on the person's computer takes
 * it. That client is signed in with the session the work was started from, so
 * work with no such session, such as a scheduled job, is refused.
 * </p>
 */
public class DesktopCliModelEngine extends AbstractModelEngine {

	private static final Logger classLogger = LogManager.getLogger(DesktopCliModelEngine.class);

	/** The smss property that names the program, such as claude */
	public static final String DESKTOP_CLI = "DESKTOP_CLI";
	/** The setting that has this server ask the programs itself */
	static final String RUN_LOCALLY = "DESKTOP_CLI_RUN_LOCALLY";

	/**
	 * A model name as the programs take it. It starts with a letter or a digit, so
	 * it is never read as one of the program's options
	 */
	private static final Pattern MODEL_NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:/@\\[\\]-]{0,199}");
	private static final Pattern EFFORT_NAME = Pattern.compile("[a-z]{1,20}");
	private static final int MESSAGE_SCHEMA_VERSION = 2;
	private static final String STREAM = "stream";

	private DesktopProgram program;
	private String model;

	/**
	 * Reads the program and the model from the settings. The conversation is sent
	 * with every call, unless {@link Constants#KEEP_CONVERSATION_HISTORY} is set
	 * and says otherwise.
	 *
	 * @param smssProp the model's settings, with its {@value #DESKTOP_CLI} and its
	 *                 {@link Constants#MODEL}
	 * @throws IllegalArgumentException when no program has the name, or the model
	 *                                  is missing or is not a model name
	 * @throws Exception                when the parent class cannot open the engine
	 */
	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);
		this.program = DesktopProgram.fromName(this.smssProp.getProperty(DESKTOP_CLI));
		this.model = ValueUtils.requireNonBlank(this.smssProp.getProperty(Constants.MODEL),
				"The model must name the " + Constants.MODEL + " its program answers with");
		// The name becomes an option of a command, so only what a model name can hold
		// is let through
		if (!MODEL_NAME.matcher(this.model).matches()) {
			throw new IllegalArgumentException("'" + this.model + "' is not a model name");
		}
		// The program starts fresh for each step, so the conversation is sent every
		// time unless the settings turn that off
		if (ValueUtils.trimToNull(this.smssProp.getProperty(Constants.KEEP_CONVERSATION_HISTORY)) == null) {
			this.keepConversationHistory = true;
		}
	}

	/**
	 * Answers a call with the person's program: writes the call as one step, waits
	 * for the answer and reads it. An answer that cannot be read is asked for once
	 * more. The chat gets the text while the program writes it, unless the call
	 * turns that off.
	 *
	 * @param inputMessage    the message the model answers. It is not read here, as
	 *                        the conversation in the parameters ends with it
	 * @param insight         the insight the call is made from. The person signed
	 *                        in to it answers the step, unless this server asks the
	 *                        program itself
	 * @param roomId          the room the call is made in
	 * @param hyperParameters the call's parameters: the conversation in
	 *                        {@code message_json}, and the {@code tools}, the
	 *                        {@code tool_choice}, the {@code schema}, the
	 *                        {@code effort} and {@code stream} when there are any
	 * @return what the model says and the tools it asks for, with the tokens of
	 *         both answers when it was asked twice
	 * @throws IllegalArgumentException when the call cannot be written as a step,
	 *                                  such as one without a conversation
	 * @throws IllegalStateException    when no session can answer the call, the
	 *                                  program could not answer, or its second
	 *                                  answer cannot be read either
	 * @throws AgentCancelledException  when the call is stopped while it waits
	 */
	@Override
	protected AskModelEngineResponse<?> askCall(InputMessage inputMessage, Insight insight, String roomId,
			Map<String, Object> hyperParameters) {
		// A server on the person's own computer asks the program itself, and needs no
		// session to answer
		DesktopSession session = runsLocally() ? null : findSession(insight);
		// The effort the call asks for, or else the default of the model's metadata
		Map<String, Object> parameters = applyReasoningParameters(hyperParameters);
		// The instructions, the conversation, the files and the tools as one request.
		// It is the same wherever the program runs
		DesktopStepRequest request = DesktopStepRequestWriter.write(this.program, this.model, readEffort(parameters),
				roomId, parameters);

		// Passes the text on to the chat while it is written. With no job there is
		// nobody to read it, and the answer is only returned
		try (DesktopAnswerStream stream = DesktopAnswerStream.toJob(streams(parameters) ? ThreadStore.getJobId() : null,
				request.toolCallsInText())) {
			// The thread stops here until the whole answer is there
			DesktopStepAnswer answer = waitForAnswer(session, request, stream.isRead() ? stream::accept : null);
			// Tells what the model says from the tools it asks for. SEMOSS runs those
			// tools, and the next call carries their results
			DesktopParsedAnswer parsed;
			try {
				parsed = readAnswer(answer, request);
			} catch (IllegalArgumentException e) {
				// The model is told once what was wrong; the tokens of both answers count. The
				// text of the first was sent, so the second is not sent part by part
				classLogger.warn("Asking {} again in room {}: the answer could not be read, {}", this.engineId, roomId,
						e.getMessage());
				answer = waitForAnswer(session, request.askAgain(e.getMessage()), null).countingAlso(answer);
				parsed = parseSecondAnswer(answer, request);
			}
			return toResponse(parsed, answer, request, stream);
		}
	}

	/**
	 * Whether this server asks the programs itself. It is meant for a server on the
	 * computer of the one person who uses it, as every answer is given with the
	 * account a program is signed in to here, whoever asks.
	 *
	 * @return whether the setting is on
	 */
	static boolean runsLocally() {
		return ValueUtils.parseBoolean(Utility.getDIHelperProperty(RUN_LOCALLY), false);
	}

	/**
	 * Whether the call's answer is sent while the model writes it, which every
	 * model does unless the call says otherwise.
	 *
	 * @param parameters the call's parameters, whose {@code stream} can turn it off
	 * @return true when the call has no {@code stream}, or one that is true
	 */
	private static boolean streams(Map<String, Object> parameters) {
		return ValueUtils.parseBoolean(ValueUtils.toStringOrNull(parameters.get(STREAM)), true);
	}

	/**
	 * Finds the session the call was started from. A call without one, such as a
	 * scheduled job's, is refused at once, as no client could answer it.
	 *
	 * @param insight the insight the call is made from, or null
	 * @return the session whose clients are offered the step
	 * @throws IllegalStateException when the call has no session, or nobody is
	 *                               signed in to its insight
	 */
	private DesktopSession findSession(Insight insight) {
		// The session of the browser request this work runs for. A client that is
		// signed in with the same session makes an equal DesktopSession from its own
		// requests, which is how the step and the computer find each other
		String sessionId = ValueUtils.trimToNull(ThreadStore.getSessionId());
		if (sessionId == null || insight == null || insight.getUser() == null) {
			throw new IllegalStateException("This model answers through " + this.program.getLabel()
					+ " on a person's own computer, so it runs only work that person starts there");
		}
		return DesktopSession.of(sessionId, insight.getUser());
	}

	/**
	 * Gets the answer to a step, from the program on this computer or from a client
	 * on the person's own.
	 *
	 * @param session the session whose clients answer it, or null when this server
	 *                asks the program itself
	 * @param request what the program is asked
	 * @param onText  takes the answer part by part while the program writes it, or
	 *                null when nobody reads it
	 * @return the program's answer, as it wrote it
	 * @throws AgentCancelledException when the call is stopped while it waits
	 * @throws IllegalStateException   when no client answers or the program failed,
	 *                                 with a message for the person
	 */
	private DesktopStepAnswer waitForAnswer(DesktopSession session, DesktopStepRequest request,
			Consumer<String> onText) {
		try {
			if (session == null) {
				// SEMOSS runs on the person's own computer, so it asks the program itself
				return this.program.newRunner().run(request, onText);
			}
			// The program is on another computer, so the step waits for a client
			// there to take it
			return DesktopStepRegistry.get().waitForAnswer(session, ThreadStore.getJobId(), request, onText);
		} catch (InterruptedException e) {
			// The flag tells the callers up the thread that the work was stopped
			Thread.currentThread().interrupt();
			throw new AgentCancelledException("Stopped while waiting for the answer");
		}
	}

	/**
	 * Finds what the model says and the tools it asks for in the program's answer.
	 *
	 * @param answer  the program's answer
	 * @param request the step it answers, which says whether tool calls are in its
	 *                text and whether the call has a schema
	 * @return the message and the tool calls. The message of a final answer is one
	 *         JSON object when the call has a schema
	 * @throws IllegalArgumentException when the answer cannot be read, with what is
	 *                                  wrong with it
	 */
	private static DesktopParsedAnswer readAnswer(DesktopStepAnswer answer, DesktopStepRequest request) {
		DesktopParsedAnswer parsed = DesktopParsedAnswer.parse(answer, request.toolCallsInText());
		// Whoever makes a call with a schema reads the final answer as JSON
		return request.callHasSchema() ? parsed.requireJsonMessage() : parsed;
	}

	/**
	 * Reads the answer of a model that was asked again. When it cannot be read
	 * either, the call fails.
	 *
	 * @param answer  the second answer
	 * @param request the step as it was asked the first time
	 * @return the message and the tool calls
	 * @throws IllegalStateException when the answer cannot be read, with a message
	 *                               that names the program and what is wrong
	 */
	private DesktopParsedAnswer parseSecondAnswer(DesktopStepAnswer answer, DesktopStepRequest request) {
		try {
			return readAnswer(answer, request);
		} catch (IllegalArgumentException e) {
			// The model is not asked a third time
			throw new IllegalStateException(
					"The answer of " + this.program.getLabel() + " could not be read: " + e.getMessage(), e);
		}
	}

	/**
	 * Reads how much the model should think. A number, which some callers use for a
	 * token budget, has no meaning for the programs and is left out.
	 *
	 * @param parameters the call's parameters, whose {@code effort} is read
	 * @return the effort in lower case, such as {@code high}, or null when there is
	 *         none or it is not a single word
	 */
	private static String readEffort(Map<String, Object> parameters) {
		String effort = ValueUtils.trimToEmpty(parameters.get(EFFORT)).toLowerCase(Locale.ROOT);
		return EFFORT_NAME.matcher(effort).matches() ? effort : null;
	}

	/**
	 * Makes the engine's response from the answer: the text and the tool calls as
	 * message parts, in that order. The stream ends with the same tool calls.
	 *
	 * @param parsed  the message and the tool calls found in the answer
	 * @param answer  the program's answer, for its tokens
	 * @param request the step it answers, whose prompt is estimated when the
	 *                program reports no prompt tokens
	 * @param stream  the stream of the call, which is sent the end of the answer
	 *                here
	 * @return a response with tool calls when the model asks for any, and otherwise
	 *         one with its text
	 */
	private static AskModelEngineResponse<?> toResponse(DesktopParsedAnswer parsed, DesktopStepAnswer answer,
			DesktopStepRequest request, DesktopAnswerStream stream) {
		// A program that reports no tokens is counted with the estimate
		// the usage limits use
		int promptTokens = answer.promptTokens() > 0 ? answer.promptTokens()
				: estimateTokens(request.systemPrompt(), request.prompt());
		int responseTokens = answer.responseTokens() > 0 ? answer.responseTokens() : estimateTokens(answer.text());

		// What the model says comes first, and the tools it asks for after it
		List<MessagePart> parts = new ArrayList<>();
		if (!ValueUtils.isBlank(parsed.message())) {
			parts.add(new TextMessagePart(parsed.message()));
		}
		List<Map<String, Object>> calls = new ArrayList<>();
		for (ToolCall call : parsed.calls()) {
			Map<String, Object> toolCall = toToolCall(call);
			calls.add(toolCall);
			parts.add(new ToolCallMessagePart(toolCall));
		}
		// The kind of response tells the room and the agent loop whether there are
		// tools to run
		AskModelEngineResponse<?> response = calls.isEmpty()
				? new AskStringModelEngineResponse(parsed.message(), promptTokens, responseTokens)
				: new AskToolModelEngineResponse(calls, promptTokens, responseTokens);
		response.setIo(MessageIO.OUTPUT);
		response.setSchemaVersion(MESSAGE_SCHEMA_VERSION);
		response.setParts(parts);
		response.setNumberOfCacheReadTokens(answer.cacheReadTokens());
		response.setNumberOfCacheCreationTokens(answer.cacheCreationTokens());
		response.setNumberOfThinkingTokens(answer.thinkingTokens());
		// Ends the streamed answer with what the text did not hold: the tool calls, the
		// tokens and why the model stopped
		stream.finish(parsed.message(), calls, response);
		return response;
	}

	/**
	 * Writes a tool call the way the room and the agent loop read one:
	 *
	 * <pre>
	 * {"id": "call_...", "type": "function", "name": "ReadTable", "arguments": {"table": "SALES"}, "server_tool": false}
	 * </pre>
	 *
	 * @param call the tool the model asks for
	 * @return the fields of the tool call, with a new id
	 */
	private static Map<String, Object> toToolCall(ToolCall call) {
		Map<String, Object> toolCall = new LinkedHashMap<>();
		// Short enough for every provider, as the room can go on with another model
		toolCall.put(AskToolModelEngineResponse.ID_KEY, "call_" + UUID.randomUUID().toString().replace("-", ""));
		toolCall.put(AskToolModelEngineResponse.TYPE_KEY, "function");
		toolCall.put(AskToolModelEngineResponse.NAME_KEY, call.name());
		toolCall.put(AskToolModelEngineResponse.ARGUMENTS_KEY, call.arguments());
		toolCall.put("server_tool", false);
		return toolCall;
	}

	/**
	 * Estimates the tokens of some texts the way the usage limits do.
	 *
	 * @param texts the texts, which are counted together. A null one is skipped
	 * @return the estimate, capped at the largest int
	 */
	private static int estimateTokens(Object... texts) {
		return (int) Math.min(Integer.MAX_VALUE, ModelUsageRequest.estimateTokens(texts));
	}

	/**
	 * Refuses the call, as the programs write text and make no embeddings.
	 *
	 * @param stringsToEmbed the texts to embed, which are not read
	 * @param insight        the insight the call is made from, which is not read
	 * @param parameters     the call's parameters, which are not read
	 * @return nothing, as the call is always refused
	 * @throws UnsupportedOperationException always
	 */
	@Override
	protected EmbeddingsModelEngineResponse embeddingsCall(List<String> stringsToEmbed, Insight insight,
			Map<String, Object> parameters) {
		throw new UnsupportedOperationException("This model writes text and does not make embeddings");
	}

	/**
	 * Closes nothing: the program runs on the person's computer, and a step that
	 * waits belongs to the call that made it.
	 *
	 * @throws IOException never
	 */
	@Override
	public void close() throws IOException {
	}

	/**
	 * Returns the brand the catalog shows the model with: the one its settings
	 * name, or else the brand of the program that answers it.
	 *
	 * @param smssProp the model's settings
	 * @return the brand, such as {@code CLAUDE}
	 * @throws IllegalArgumentException when the settings name no brand and no known
	 *                                  program
	 */
	@Override
	public String getCatalogSubType(Properties smssProp) {
		if (smssProp.containsKey(MODEL_BRAND)) {
			return super.getCatalogSubType(smssProp);
		}
		return DesktopProgram.fromName(smssProp.getProperty(DESKTOP_CLI)).getBrand();
	}

	/**
	 * Returns the type of every model that a program on a person's computer
	 * answers.
	 *
	 * @return {@link ModelTypeEnum#DESKTOP_CLI}
	 */
	@Override
	public ModelTypeEnum getModelType() {
		return ModelTypeEnum.DESKTOP_CLI;
	}
}
