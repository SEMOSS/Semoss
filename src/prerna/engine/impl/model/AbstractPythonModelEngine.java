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
import java.io.IOException;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.text.StringSubstitutor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;

import prerna.ds.py.PyTranslator;
import prerna.ds.py.PyUtils;
import prerna.engine.api.ModelModalityEnum;
import prerna.engine.api.ModelTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.SmssUtilities;
import prerna.engine.impl.model.batch.ModelBatchManager;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.MessageUtils;
import prerna.engine.impl.model.responses.AskErrorModelEngineResponse;
import prerna.engine.impl.model.responses.AskModelEngineResponse;
import prerna.engine.impl.model.responses.BatchListResponse;
import prerna.engine.impl.model.responses.BatchResultsResponse;
import prerna.engine.impl.model.responses.BatchStatusResponse;
import prerna.engine.impl.model.responses.BatchSubmissionResponse;
import prerna.engine.impl.model.responses.EmbeddingsModelEngineResponse;
import prerna.engine.impl.model.responses.MultiModalEmbeddingsModelEngineResponse;
import prerna.engine.impl.model.runai.RunaiModelGuard;
import prerna.engine.impl.model.serving.ServedModelGuard;
import prerna.engine.impl.model.usage.ModelUsageLimitException;
import prerna.engine.impl.model.usage.ModelUsageReport;
import prerna.engine.impl.model.usage.ModelUsageRequest;
import prerna.engine.impl.model.usage.AdmittedModelCall;
import prerna.om.ClientProcessWrapper;
import prerna.om.Insight;
import prerna.om.InsightStore;
import prerna.om.ThreadStore;
import prerna.sablecc2.om.execptions.SemossModelEngineException;
import prerna.tcp.PayloadStruct;
import prerna.util.Constants;
import prerna.util.Settings;
import prerna.util.Utility;
import prerna.util.sandbox.EngineSandbox;

/**
 * This class is responsible for creating a {@code IModelEngine} class that is
 * directly linked to a python process. The corresponding python class should
 * handle all method implementations. This java class is simply mechanism to
 * forward calls to the python process.
 */
public abstract class AbstractPythonModelEngine extends AbstractModelEngine {

	private static final Logger classLogger = LogManager.getLogger(AbstractPythonModelEngine.class);
	private static final String INPUT_MODALITIES_PARAM = "_semoss_input_modalities";
	private static final String CONTEXT_WINDOW_PARAM = "_semoss_context_window";
	private static final String MESSAGE_JSON = "message_json";

	// python server
	protected String prefix = null;
	protected String workingDirectory;
	protected String workingDirectoryBasePath = null;

	protected PyTranslator pyTranslator = null;
	protected File cacheFolder;
	private final ClientProcessWrapper cpw = new ClientProcessWrapper();
	/** The jail of the running python process, or null when it has none. */
	private volatile EngineSandbox sandbox = null;

	protected String varName = null;

	// string substitute vars
	protected Map<String, String> vars = new HashMap<>();

	/**
	 * Last Run:ai OAuth2 token pushed to the Python client for RUNAI_AUTH_REQUIRED
	 * engines
	 */
	private volatile String lastRunaiAuthToken = null;

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);

		if (!this.smssProp.containsKey(Settings.VAR_NAME)) {
			String randomString = "v_" + Utility.getRandomString(6);
			this.varName = randomString;
			this.smssProp.put(Settings.VAR_NAME, randomString);
		} else {
			this.varName = this.smssProp.getProperty(Settings.VAR_NAME);
		}

		// vars for string substitution
		this.vars.clear();
		for (Object smssKey : this.smssProp.keySet()) {
			String key = smssKey.toString();
			this.vars.put(key, this.smssProp.getProperty(key));
		}
		// Older init scripts still reference these placeholders. A cleared limit
		// must resolve to Python None, not a stale value or an unresolved token.
		this.vars.putIfAbsent(Constants.CONTEXT_WINDOW, "None");
		this.vars.putIfAbsent(Constants.MAX_TOKENS, "None");
	}

	/**
	 * Gets a PyTranslator instance
	 * 
	 * @return A configured PyTranslator instance
	 * @throws IllegalArgumentException if insight is null
	 * @throws IllegalStateException    if the engine is not properly initialized or
	 *                                  connection fails
	 */
	public PyTranslator getEnginePyTranslator() {
		try {
			this.checkSocketStatus();
			return this.pyTranslator;
		} catch (Exception e) {
			classLogger.error("Failed to create PyTranslator for engine: {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			throw new IllegalStateException("Failed to get PyTranslator: " + e.getMessage(), e);
		}
	}

	/**
	 * Starts the python process linked to this model engine, runs its init commands
	 * and sends it the process prefix. Called through
	 * {@link ClientProcessWrapper#getOrStartSocketClient(Runnable)}, which holds
	 * the wrapper's create lock, when the process is not running.
	 * 
	 * @param port The port number to use when creating the server/client
	 *             connection.
	 */
	protected void startServer(int port) {
		if (this.workingDirectoryBasePath == null) {
			this.createCacheFolder();
		}

		String timeout = "30";
		if (this.smssProp.containsKey(Constants.IDLE_TIMEOUT)) {
			timeout = this.smssProp.getProperty(Constants.IDLE_TIMEOUT);
		}
		boolean debug = false;

		// pull the relevant values from the smss
		String forcePort = this.smssProp.getProperty(Settings.FORCE_PORT);
		String loggerLevel = this.smssProp.getProperty(Settings.LOGGER_LEVEL, "INFO");
		String venvEngineId = this.smssProp.getProperty(Constants.VIRTUAL_ENV_ENGINE, null);
		String venvPath = venvEngineId != null ? Utility.getVenvEngine(venvEngineId).pathToExecutable() : null;

		if (port < 0) {
			// port has not been forced
			if (forcePort != null && !(forcePort = forcePort.trim()).isEmpty()) {
				try {
					port = Integer.parseInt(forcePort);
					debug = true;
				} catch (NumberFormatException e) {
					// ignore
					classLogger.warn("Model {} has an invalid FORCE_PORT value",
							SmssUtilities.getUniqueName(this.engineName, this.engineId));
				}
			}
		}

		String serverDirectory = this.cacheFolder.getAbsolutePath();
		boolean nativePyServer = true;
		try {
			this.cpw.setEngineOwned(true);
			closeSandbox();
			// a process that is attached to was started by someone else
			this.sandbox = debug ? null
					: EngineSandbox.create(this.engineId, this.engineAssetsFolder, venvPath);
			this.cpw.createProcessAndClient(nativePyServer, this.sandbox == null ? null : this.sandbox.helper(), port,
					venvPath, serverDirectory, debug, timeout, loggerLevel);
		} catch (Exception e) {
			classLogger.error("Failed to create the python process for engine: {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			throw new IllegalArgumentException("Unable to connect to server for python model engine.");
		}

		// create the py translator
		Insight processInsight = new Insight();
		InsightStore.getInstance().put(processInsight);
		this.pyTranslator = new PyTranslator(this.cpw.getSocketClient(), processInsight);

		try {
			// execute all the basic commands
			String initCommands = this.smssProp.getProperty(Constants.INIT_MODEL_ENGINE);
			// break the commands seperated by ;
			String[] commands = initCommands.split(PyUtils.PY_COMMAND_SEPARATOR);
			// replace the Vars
			for (int commandIndex = 0; commandIndex < commands.length; commandIndex++) {
				commands[commandIndex] = fillVars(commands[commandIndex]);
			}
			this.pyTranslator.runEmptyPyNoCancelTrace(commands);
			// for debugging...
			classLogger.info("Initializing '{}' python process with commands >>> {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), String.join("\n", commands));

			// run a prefix command
			setPrefix();
			this.lastRunaiAuthToken = null;
		} catch (Exception e) {
			classLogger.error("Started the python process for model engine {} but the start script failed",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			this.cpw.shutdown(false);
			throw e;
		}
	}

	/**
	 * Whether the caller already named an output token limit under any of the
	 * aliases the python message builders accept.
	 *
	 * @param parameters the caller's parameters
	 * @return whether one of those names is among them
	 */
	private static boolean hasMaxTokensParam(Map<String, Object> parameters) {
		// The same names ModelUsageRestrictionUtility.requestedMaxTokens reads
		return parameters.containsKey(MAX_TOKENS) || parameters.containsKey("max_completion_tokens")
				|| parameters.containsKey("max_output_tokens") || parameters.containsKey("max_new_tokens");
	}

	/**
	 * Whether the engine's Python client is one that prepares documents with the
	 * shared genai_client step, so a document can reach it for text extraction.
	 *
	 * @return whether the client prepares documents, by the engine's model type
	 */
	private boolean supportsDocumentInputProcessing() {
		return switch (getModelType()) {
		case OPEN_AI, AZURE_OPEN_AI, ANTHROPIC, BEDROCK, VERTEX, TEXT_GENERATION -> true;
		default -> false;
		};
	}

	/**
	 * Documents can reach the Python client for text extraction even when the model
	 * does not accept them natively. Python rejects unsupported formats or failed
	 * conversions before calling the provider. FILE is treated as broad native
	 * document support, including PDF. Other media keep their usual gate.
	 */
	@Override
	protected void requireInputModalityAllowed(ModelModalityEnum modality) {
		if (supportsDocumentInputProcessing() && this.inputModalities != null
				&& (modality == ModelModalityEnum.PDF || modality == ModelModalityEnum.FILE)
				&& (this.inputModalities.contains(ModelModalityEnum.TEXT)
						|| this.inputModalities.contains(ModelModalityEnum.FILE))) {
			return;
		}
		super.requireInputModalityAllowed(modality);
	}

	/**
	 * Carry the selected engine's capabilities to Python without persisting them in
	 * conversation history or requiring an init-script argument. The shared message
	 * builder consumes this internal parameter before building API params.
	 * Caller-supplied values never override engine metadata (including in routers).
	 *
	 * @param parameters the caller's parameters, which are not changed, or null
	 * @return a copy of the parameters, with the engine's input modalities added
	 *         when they are known and its client prepares documents
	 */
	private Map<String, Object> withInputModalities(Map<String, Object> parameters) {
		// A copy, so the caller's parameters are not changed
		Map<String, Object> prepared = parameters == null ? new HashMap<>() : new HashMap<>(parameters);
		// A caller's own value is dropped; only the engine's metadata sets it
		prepared.remove(INPUT_MODALITIES_PARAM);
		// Clients that prepare documents get the engine's modality names, sorted
		if (supportsDocumentInputProcessing() && this.inputModalities != null) {
			prepared.put(INPUT_MODALITIES_PARAM, this.inputModalities.stream().map(Enum::name).sorted().toList());
		}
		return prepared;
	}

	/**
	 * Carries the engine's context window to a Python client that keeps the output
	 * maximum inside it. Like the input modalities, it is an internal parameter the
	 * client takes out before it builds the provider's request, and only the
	 * engine's own value is sent.
	 *
	 * @param parameters the call's own copy of its parameters, which is changed
	 */
	private void putContextWindow(Map<String, Object> parameters) {
		// A caller's own value is dropped; only the engine's limits set it
		parameters.remove(CONTEXT_WINDOW_PARAM);
		// 0 is an engine whose window is not known
		if (sendsContextWindow() && this.contextWindow > 0) {
			parameters.put(CONTEXT_WINDOW_PARAM, this.contextWindow);
		}
	}

	/**
	 * Copies the images and documents a call's messages name into the process's
	 * jail, and names the copies in their place. The client skips a file it cannot
	 * read, so without this the model would answer as if it had not been sent.
	 *
	 * @param parameters the call's parameters, with its {@code message_json}
	 * @param files      the files of the call
	 * @return the parameters to send
	 */
	private Map<String, Object> withLentFiles(Map<String, Object> parameters, EngineSandbox.Call files) {
		if (this.sandbox == null || !(parameters.get(MESSAGE_JSON) instanceof String messages)) {
			return parameters;
		}
		Map<String, Object> prepared = new HashMap<>(parameters);
		prepared.put(MESSAGE_JSON, MessageUtils.replaceFilePaths(messages, path -> {
			File file = new File(path);
			// one that is gone stays as it is, and the client handles that
			return file.isFile() ? files.lend(file) : path;
		}));
		return prepared;
	}

	/**
	 * Whether the engine's Python client takes the context window with each ask.
	 * Engines whose client does override this.
	 *
	 * @return whether an ask carries the engine's context window, false by default
	 */
	protected boolean sendsContextWindow() {
		return false;
	}

	/**
	 * This method checks whether the socket client is instantiated and connected.
	 */
	protected void checkSocketStatus() {
		// Under the wrapper's create lock, a missing or disconnected client is shut
		// down and startServer starts the process; -1 leaves the port to it
		this.cpw.getOrStartSocketClient(() -> startServer(-1));
		syncRunaiAuthToken();
	}

	/**
	 * Runs a call to the model's Python client and gives back its result. A client
	 * gives a refusal under a usage limit, or the error of a provider that failed
	 * the call, in place of a result; this throws it
	 * ({@link #requireResult(Object)}), so the caller reads only a result. The ask
	 * call is the one client call that reads the client's output itself: it returns
	 * the error response, which {@link #askRoom} throws.
	 *
	 * @param call the Python call
	 * @return what the client returned
	 * @throws ModelUsageLimitException   when the call does not fit in what is left
	 *                                    of a usage limit
	 * @throws SemossModelEngineException when the provider failed the call
	 */
	protected Object runClientCall(String call) {
		Object output = this.pyTranslator.runDirectPyNoCancelTrace(call);
		requireResult(output);
		return output;
	}

	/**
	 * Runs a call to the model's Python client for an insight, so a call back the
	 * client makes runs with that insight's user, and gives back its result as
	 * {@link #runClientCall(String)} does.
	 *
	 * @param insight the insight the call runs for
	 * @param call    the Python call
	 * @return what the client returned
	 * @throws ModelUsageLimitException   when the call does not fit in what is left
	 *                                    of a usage limit
	 * @throws SemossModelEngineException when the provider failed the call
	 */
	protected Object runClientCall(Insight insight, String call) {
		Object output = this.pyTranslator.runDirectPyNoCancelTrace(insight, call);
		requireResult(output);
		return output;
	}

	/**
	 * For model engines pointing at a Run:ai serving endpoint that requires Run:ai
	 * Bearer authentication ({@code RUNAI_AUTH_REQUIRED=true}), keep the Python
	 * OpenAI client's {@code api_key} synchronized with the cached OAuth2 token so
	 * hourly token rotation never breaks inference calls or logs secrets.
	 */
	private void syncRunaiAuthToken() {
		if (!RunaiModelGuard.isRunaiAuthRequired(this.smssProp) || this.pyTranslator == null || this.varName == null) {
			return;
		}
		String token;
		try {
			token = RunaiModelGuard.currentAccessToken();
		} catch (RuntimeException e) {
			classLogger.warn("Could not refresh Run:ai Bearer token for model engine {}: {}", this.engineId,
					e.getMessage());
			return;
		}
		if (token == null || token.isBlank() || token.equals(this.lastRunaiAuthToken)) {
			return;
		}
		String pyToken = PyUtils.determineStringType(token);
		String updateScript = "if hasattr(" + this.varName + ", 'client') and hasattr(" + this.varName
				+ ".client, 'api_key'): " + this.varName + ".client.api_key = " + pyToken + "\n" + "if hasattr("
				+ this.varName + ", 'endpoint_tokenizer') and " + this.varName
				+ ".endpoint_tokenizer is not None and hasattr(" + this.varName + ".endpoint_tokenizer, 'api_key'): "
				+ this.varName + ".endpoint_tokenizer.api_key = " + pyToken;
		this.pyTranslator.runEmptyPyNoCancelTrace(updateScript);
		this.lastRunaiAuthToken = token;
	}

	/**
	 * Keeps the prefix the Python process was started with, for the calls that pass
	 * it along, and sends it to the process, which streams the output that starts
	 * with it.
	 */
	private void setPrefix() {
		this.prefix = this.cpw.getPrefix();
		PayloadStruct prefixPayload = new PayloadStruct();
		prefixPayload.payload = new String[] { "prefix", this.prefix };
		prefixPayload.operation = PayloadStruct.OPERATION.CMD;
		this.cpw.getSocketClient().executeCommand(prefixPayload);
	}

	/**
	 * Runs one ask through the engine's Python process and returns the model's
	 * reply. The parameters become keyword arguments of the Python client's
	 * {@code ask}. The input message is not read here: the model gets the
	 * {@code message_json} in the parameters, which the caller puts there.
	 *
	 * @param inputMessage the message the model answers
	 * @param insight      the insight of the call, for the room check and the
	 *                     Python call
	 * @param roomId       the room the call is made in
	 * @param parameters   the call's parameters, with its {@code message_json}
	 * @return the model's reply, or an error response when the client caught a
	 *         provider error
	 * @throws IllegalArgumentException when the room is closed, the model does not
	 *                                  take the thinking or effort asked for, or
	 *                                  the reply cannot be read
	 * @throws ModelUsageLimitException when the client finds the call does not fit
	 *                                  in what is left of the usage limit
	 */
	@Override
	public AskModelEngineResponse askCall(InputMessage inputMessage, Insight insight, String roomId,
			Map<String, Object> parameters) {
		// A room its user removed, or that a guardrail or an admin closed, takes
		// no more asks
		if (ModelInferenceLogsUtils.isRoomInActive(insight.getUserIdAndType(), roomId)) {
			throw new IllegalArgumentException(
					"The room being referenced has been permanently closed. Please open a new room");
		}
		// Starts the engine's Python process when it is not running
		checkSocketStatus();

		// A copy of the parameters from here on, so the caller's map is not
		// changed; it carries the engine's input modalities to the client, and the
		// context window to a client that takes it
		parameters = withInputModalities(parameters);
		putContextWindow(parameters);

		// ride the engine's saved built-in tool selection and max output
		// tokens along on the request unless the caller supplied their own
		if (this.builtinTools != null || this.maxTokens != null) {
			if (parameters == null) {
				parameters = new HashMap<>();
			}
			if (this.builtinTools != null && !parameters.containsKey(BUILT_IN_TOOLS)) {
				parameters.put(BUILT_IN_TOOLS, this.builtinTools);
			}
			if (this.maxTokens != null && !hasMaxTokensParam(parameters)) {
				parameters.put(MAX_TOKENS, this.maxTokens);
			}
		}

		// Thinking and effort as the model's reasoning metadata allows, and no
		// temperature for a model that takes none
		parameters = applyReasoningParameters(parameters);
		parameters = applyTemperatureParameter(parameters);

		Object output;
		// The jail's copies of the files the messages name last as long as the call
		try (EngineSandbox.Call files = EngineSandbox.newCall(this.sandbox, null)) {
			parameters = withLentFiles(parameters, files);

			// The Python call: the client object's ask, with each parameter as a
			// keyword argument written as a Python value
			StringBuilder callMaker = new StringBuilder(varName + ".ask(");
			appendKwargs(callMaker, parameters, false);

			// The prefix the engine sent the process when it started goes on last
			if (this.prefix != null) {
				callMaker.append(", prefix='").append(prefix).append("'");
			}

			callMaker.append(")");

			classLogger.debug("Running model ask for {}", this.engineId);

			// This thread waits here for the process's reply. The socket client's reader
			// thread matches the stream payloads sent meanwhile to this call and hands
			// them to PixelJobManager.addStreamOut under this thread's job id
			output = pyTranslator.runDirectPyNoCancelTrace(insight, callMaker.toString());
		}
		// the client refused the call before the provider saw it: it does not fit in
		// what is left of the usage limit
		if (AdmittedModelCall.callDoesNotFit(output)) {
			throw ModelUsageLimitException.doesNotFit(AdmittedModelCall.doesNotFitMessage(output));
		}
		// The reply map becomes a response: a reply, or an error response when the
		// client caught a provider error
		AskModelEngineResponse response = null;
		try {
			response = AskModelEngineResponse.fromObject(output);
		} catch (Exception e) {
			// A reply that cannot be read fails the call
			classLogger.error("Could not read the reply of model {}", this.engineId, e);
			throw new IllegalArgumentException(e.getMessage());
		}

		if (response instanceof AskErrorModelEngineResponse error) {
			// An error response is logged and returned, for AbstractModelEngine.askRoom
			// to turn into an exception
			classLogger.warn("Model returned an error: {}", response.getStringResponse());
			// the engine of a model KServe serves says so when that model is not running
			return ServedModelGuard.explain(this.smssProp, error);
		}

		return response;
	}

	@Override
	protected EmbeddingsModelEngineResponse embeddingsCall(List<String> stringsToEmbed, Insight insight,
			Map<String, Object> parameters) {
		checkSocketStatus();

		String pythonListAsString = PyUtils.determineStringType(stringsToEmbed);

		StringBuilder callMaker = new StringBuilder();
		callMaker.append(varName).append(".embeddings(strings_to_embed = ").append(pythonListAsString);

		if (this.prefix != null) {
			callMaker.append(", prefix='").append(this.prefix).append("'");
		}

		appendKwargs(callMaker, parameters, true);
		callMaker.append(")");

		Object output = runClientCall(callMaker.toString());
		EmbeddingsModelEngineResponse response = null;
		try {
			response = EmbeddingsModelEngineResponse.fromObject(output);
		} catch (Exception e) {
			classLogger.error("Could not create response object from output: {}", output, e);
			throw new IllegalArgumentException(e.getMessage());
		}
		return response;
	}

	@Override
	public MultiModalEmbeddingsModelEngineResponse multiModalEmbeddings(List<String> text, List<String> image,
			List<String> video, Insight insight, Map<String, Object> parameters) {
		checkSocketStatus();

		if (text == null) {
			text = new ArrayList<>();
		}
		if (image == null) {
			image = new ArrayList<>();
		}
		if (video == null) {
			video = new ArrayList<>();
		}

		if (!image.isEmpty()) {
			requireInputModalityAllowed(ModelModalityEnum.IMAGE);
		}
		if (!video.isEmpty()) {
			requireInputModalityAllowed(ModelModalityEnum.VIDEO);
		}

		// usage limits: images and videos count as an image's worth of tokens each,
		// and the call is fitted in its usage_ceiling like embeddings
		List<String> texts = text;
		long mediaCount = image.size() + video.size();
		Map<String, Object> callParameters = parameters == null ? null : new HashMap<>(parameters);
		Object passedOnCeiling = ModelUsageRestrictionUtility.takeUsageCeiling(callParameters);
		AdmittedModelCall admittedCall = orNoLimits(ModelUsageRestrictionUtility
				.admit(insight == null ? null : insight.getUser(), this, usageRequestFor(ModelUsageRequest.embeddings(
						() -> ModelUsageRequest.estimateTokens(texts) + mediaCount * ModelUsageRequest.IMAGE_TOKENS))));
		if (acceptsUsageCeiling()) {
			callParameters = ModelUsageRestrictionUtility.withUsageCeiling(callParameters, admittedCall,
					passedOnCeiling);
		}

		StringBuilder callMaker = new StringBuilder();
		callMaker.append(varName).append(".multi_modal_embeddings(").append("text = ")
				.append(PyUtils.determineStringType(text)).append(", image = ")
				.append(PyUtils.determineStringType(image)).append(", video = ")
				.append(PyUtils.determineStringType(video));

		ZonedDateTime inputTime = ZonedDateTime.now();
		Object output;
		try {
			// a parameter that is refused gives back the reservation too
			appendKwargs(callMaker, callParameters, true);
			callMaker.append(")");
			// an error that failed the whole call is thrown; one for a single input
			// comes back on that input
			output = runClientCall(callMaker.toString());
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
		MultiModalEmbeddingsModelEngineResponse response = null;
		try {
			response = MultiModalEmbeddingsModelEngineResponse.fromObject(output);
		} catch (Exception e) {
			admittedCall.release();
			classLogger.error("Could not create response object from output: {}", output, e);
			throw new IllegalArgumentException(e.getMessage(), e);
		}
		// the provider's error for an input is logged, and the input carries the
		// message a user sees in its place
		response.replaceProviderErrors(AbstractModelEngine::providerErrorMessage);
		Integer promptTokens = response.getNumberOfTokensInPrompt();
		admittedCall.bill(new ModelUsageReport(promptTokens == null ? 0 : promptTokens, 0, 0, 0, 0,
				ModelUsageReport.millisBetween(inputTime, outputTime)).asEmbeddings());
		return response;
	}

	/**
	 * The Python clients fit each ask, embeddings and multi-modal embeddings call
	 * inside its {@code usage_ceiling}.
	 */
	@Override
	protected boolean acceptsUsageCeiling() {
		return true;
	}

	// ------------------------------------------------------------------
	// Batch model calls -- delegate to the Python client (same hop as askCall).
	// Native batch is gated to OpenAI / Azure OpenAI / Anthropic model types,
	// plus VERTEX (Anthropic-on-Vertex and Gemini-on-Vertex, both staged
	// through a GCS storage engine -- see BatchLLMReactor's STORAGE key);
	// other Python engines inherit these overrides but reject via
	// supportsBatch(). A VERTEX engine whose model has no batches, such as Grok,
	// passes this gate and is refused Python-side with a NotImplementedError.
	// ------------------------------------------------------------------

	private static final Gson BATCH_GSON = new Gson();

	@Override
	public boolean supportsBatch() {
		ModelTypeEnum type = this.getModelType();
		return type == ModelTypeEnum.OPEN_AI || type == ModelTypeEnum.AZURE_OPEN_AI || type == ModelTypeEnum.ANTHROPIC
				|| type == ModelTypeEnum.VERTEX;
	}

	/**
	 * Refuses a batch call on a model type that has no batches
	 * ({@link #supportsBatch()}).
	 *
	 * @throws UnsupportedOperationException when the model type does not support
	 *                                       batches
	 */
	private void assertBatchSupported() {
		if (!supportsBatch()) {
			throw new UnsupportedOperationException(
					"Batch model calls are not supported for model type " + this.getModelType());
		}
	}

	/**
	 * Writes parameters as the keyword arguments of a Python call.
	 *
	 * @param callMaker  the call being written
	 * @param parameters the parameters, or null
	 * @param hasPrior   whether the call already has an argument
	 * @throws IllegalArgumentException when a parameter's name is not a Python
	 *                                  name, since it is written into the call as
	 *                                  it is
	 */
	protected static void appendKwargs(StringBuilder callMaker, Map<String, Object> parameters, boolean hasPrior) {
		if (parameters == null || parameters.isEmpty()) {
			return;
		}
		boolean prior = hasPrior;
		for (Map.Entry<String, Object> entry : parameters.entrySet()) {
			if (entry.getKey() == null) {
				continue;
			}
			if (!PyUtils.isValidPythonVariableName(entry.getKey())) {
				throw new IllegalArgumentException("Invalid parameter name: " + entry.getKey());
			}
			if (prior) {
				callMaker.append(", ");
			}
			callMaker.append(entry.getKey()).append("=").append(PyUtils.determineStringType(entry.getValue()));
			prior = true;
		}
	}

	@Override
	public BatchSubmissionResponse submitBatch(List<Map<String, Object>> requests, Map<String, Object> parameters) {
		assertBatchSupported();
		checkSocketStatus();
		// usage limits: the whole batch's ceiling is reserved when it is submitted,
		// with each request's output maximum capped so the batch fits in it
		ModelBatchManager.BatchUsage batchUsage = ModelBatchManager.admitBatch(ThreadStore.getUser(), this, requests);
		// SEMOSS histories use the same preparation as synchronous asks. Already
		// assembled provider-native batch bodies retain their existing behavior.
		List<Map<String, Object>> prepared = batchUsage.requests() == null ? null
				: batchUsage.requests().stream()
						.map(request -> request != null && request.containsKey("message_json")
								? withInputModalities(request)
								: request)
						.toList();
		String requestsJson = BATCH_GSON.toJson(prepared);
		StringBuilder callMaker = new StringBuilder(varName + ".submit_batch(");
		callMaker.append("requests=").append(PyUtils.determineStringType(requestsJson));
		appendKwargs(callMaker, parameters, true);
		callMaker.append(")");
		BatchSubmissionResponse response;
		try {
			response = BatchSubmissionResponse.fromObject(runClientCall(callMaker.toString()));
		} catch (RuntimeException e) {
			batchUsage.admittedCall().release();
			throw e;
		}
		if (response.isInputOnly()) {
			// no batch exists yet, so there is no id to hold the reservation under: it goes
			// with the input to the caller, which creates the batch from it
			response.setHeldUsage(batchUsage);
		} else {
			ModelBatchManager.holdBatchUsage(this, response.getProviderBatchId(), batchUsage);
		}
		return response;
	}

	@Override
	public BatchStatusResponse getBatchStatus(String providerBatchId, Map<String, Object> parameters) {
		assertBatchSupported();
		checkSocketStatus();
		StringBuilder callMaker = new StringBuilder(varName + ".get_batch_status(");
		callMaker.append("provider_batch_id=").append(PyUtils.determineStringType(providerBatchId));
		appendKwargs(callMaker, parameters, true);
		callMaker.append(")");
		BatchStatusResponse response = BatchStatusResponse.fromObject(runClientCall(callMaker.toString()));
		// a batch that failed before any request ran has nothing to bill
		ModelBatchManager.releaseFailedBatch(this, providerBatchId, response.getStatus());
		return response;
	}

	@Override
	public BatchResultsResponse getBatchResults(String providerBatchId, Map<String, Object> parameters) {
		assertBatchSupported();
		checkSocketStatus();
		StringBuilder callMaker = new StringBuilder(varName + ".get_batch_results(");
		callMaker.append("provider_batch_id=").append(PyUtils.determineStringType(providerBatchId));
		appendKwargs(callMaker, parameters, true);
		callMaker.append(")");
		BatchResultsResponse response = BatchResultsResponse.fromObject(runClientCall(callMaker.toString()));
		// a batch is billed as its results come in
		ModelBatchManager.billBatchResults(ThreadStore.getUser(), this, providerBatchId, response);
		return response;
	}

	@Override
	public BatchListResponse listBatches(Map<String, Object> parameters) {
		assertBatchSupported();
		checkSocketStatus();
		StringBuilder callMaker = new StringBuilder(varName + ".list_batches(");
		appendKwargs(callMaker, parameters, false);
		callMaker.append(")");
		return BatchListResponse.fromObject(runClientCall(callMaker.toString()));
	}

	@Override
	public BatchStatusResponse cancelBatch(String providerBatchId, Map<String, Object> parameters) {
		assertBatchSupported();
		checkSocketStatus();
		StringBuilder callMaker = new StringBuilder(varName + ".cancel_batch(");
		callMaker.append("provider_batch_id=").append(PyUtils.determineStringType(providerBatchId));
		appendKwargs(callMaker, parameters, true);
		callMaker.append(")");
		return BatchStatusResponse.fromObject(runClientCall(callMaker.toString()));
	}

	/** Deletes the jail of a python process that is gone. */
	private void closeSandbox() {
		EngineSandbox last = this.sandbox;
		this.sandbox = null;
		if (last != null) {
			last.close();
		}
	}

	@Override
	public void close() throws IOException {
		this.cpw.shutdown(true);
		closeSandbox();
	}

	/**
	 * Makes the engine's working directory in the insight cache folder, named for
	 * the engine with a random suffix.
	 */
	private void createCacheFolder() {
		String engineId = this.getEngineId();

		if (engineId == null || engineId.isEmpty()) {
			engineId = "";
		}
		// create a generic folder
		this.workingDirectory = "MODEL_" + engineId + "_" + Utility.getRandomString(6);
		this.workingDirectoryBasePath = Utility.getInsightCacheDir() + "/" + this.workingDirectory;
		this.cacheFolder = new File(workingDirectoryBasePath);

		// make the folder if one does not exist
		if (!this.cacheFolder.exists()) {
			this.cacheFolder.mkdir();
		}
	}

	/**
	 * Fills the {@code ${...}} placeholders in a command of the engine's init
	 * script with the engine's smss properties.
	 *
	 * @param input the command
	 * @return the command with its placeholders filled in; one that names no
	 *         property stays as it is
	 */
	private String fillVars(String input) {
		StringSubstitutor sub = new StringSubstitutor(vars);
		String resolvedString = sub.replace(input);
		return resolvedString;
	}

}
