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
package prerna.engine.impl.pipeline;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.CloseableThreadContext;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.javatuples.Pair;
import org.json.JSONArray;
import org.json.JSONObject;

import com.github.f4b6a3.uuid.alt.GUID;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.ToNumberPolicy;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.access.EngineGrantee;
import prerna.engine.api.IEngine;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.responses.AbstractModelEngineResponse;
import prerna.engine.impl.model.responses.AskModelEngineResponse;
import prerna.engine.impl.model.responses.AskStringModelEngineResponse;
import prerna.logging.IgnoreEngineLogging;
import prerna.logging.LoggingEngineSerializer;
import prerna.logging.LoggingIReactorSerializer;
import prerna.logging.LoggingInsightAdapter;
import prerna.logging.LoggingJenaTypeAdapterFactory;
import prerna.logging.LoggingOpenRdfTypeAdapterFactory;
import prerna.logging.LoggingRdf4jTypeAdapterFactory;
import prerna.logging.LoggingRoomAdapter;
import prerna.logging.LoggingSQLConnectionSerializer;
import prerna.logging.LoggingSQLDataSourceSerializer;
import prerna.logging.LoggingSQLResultSetSerializer;
import prerna.logging.LoggingSQLStatementSerializer;
import prerna.logging.LoggingThrowableSerializer;
import prerna.logging.SemossLogUtils;
import prerna.om.Insight;
import prerna.om.InsightStore;
import prerna.om.ThreadStore;
import prerna.reactor.IReactor;
import prerna.reactor.interceptor.GenericGuardrailInputReactor;
import prerna.reactor.interceptor.GenericGuardrailOutputReactor;
import prerna.reactor.interceptor.IInputReactor;
import prerna.reactor.interceptor.IOutputReactor;
import prerna.reactor.interceptor.PipelineReactorUtils;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.tcp.client.ResponseTimeoutException;
import prerna.usertracking.GuardrailAudit;
import prerna.util.gson.LocalDateTimeAdapter;
import prerna.util.gson.ZoneIdTypeAdapter;
import prerna.util.gson.ZoneOffsetTypeAdapter;
import prerna.util.gson.ZonedDateTimeAdapter;

/**
 * The invocation handler for the dynamic proxy. This class intercepts all
 * method calls, executes the appropriate pipelines, and then calls the real
 * engine method.
 */
public class PipelineInvocationHandler implements InvocationHandler {

	private static final Logger classLogger = LogManager.getLogger(PipelineInvocationHandler.class);
	private static final boolean USE_ENGINE_LOGGER = isEngineLoggerConfigured();

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping()
			.setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE)
			.registerTypeHierarchyAdapter(IEngine.class, new LoggingEngineSerializer())
			.registerTypeHierarchyAdapter(IReactor.class, new LoggingIReactorSerializer())
			.registerTypeHierarchyAdapter(java.sql.Connection.class, new LoggingSQLConnectionSerializer())
			.registerTypeHierarchyAdapter(javax.sql.DataSource.class, new LoggingSQLDataSourceSerializer())
			.registerTypeHierarchyAdapter(java.sql.Statement.class, new LoggingSQLStatementSerializer())
			.registerTypeHierarchyAdapter(java.sql.ResultSet.class, new LoggingSQLResultSetSerializer())
			.registerTypeHierarchyAdapter(Throwable.class, new LoggingThrowableSerializer())
			.registerTypeAdapterFactory(new LoggingJenaTypeAdapterFactory())
			.registerTypeAdapterFactory(new LoggingRdf4jTypeAdapterFactory())
			.registerTypeAdapterFactory(new LoggingOpenRdfTypeAdapterFactory())
			.registerTypeAdapter(Room.class, new LoggingRoomAdapter())
			.registerTypeHierarchyAdapter(ZoneId.class, new ZoneIdTypeAdapter())
			.registerTypeAdapter(java.time.ZoneOffset.class, new ZoneOffsetTypeAdapter())
			.registerTypeAdapter(Insight.class, new LoggingInsightAdapter())
			.registerTypeAdapter(java.time.LocalDateTime.class, new LocalDateTimeAdapter())
			.registerTypeAdapter(java.time.ZonedDateTime.class, new ZonedDateTimeAdapter()).create();

	private final String REQUEST_NOT_TRACKED = "REQUEST NOT TRACKED";
	private final String RESPONSE_NOT_TRACKED = "RESPONSE NOT TRACKED";

	// GUARDRAIL_ACTION audit column values - the notable action a guardrail row
	// took
	private static final String GUARDRAIL_ACTION_MASK = "MASK";
	private static final String GUARDRAIL_ACTION_BLOCK = "BLOCK";
	private static final String GUARDRAIL_ACTION_RESPOND = "RESPOND";
	private static final String GUARDRAIL_ACTION_TIMEOUT = "TIMEOUT";

	/**
	 * The engines whose guardrail checks are running on this thread. A call one of
	 * those checks makes back into its own engine, such as to a judge model that is
	 * also the guarded engine, runs without the engine's pipeline, so a check never
	 * runs itself again.
	 */
	private static final ThreadLocal<Set<String>> ENGINES_RUNNING_CHECKS = new ThreadLocal<>();

	private final ZoneId UTC_ZONE_ID = ZoneId.of("UTC");
	private final Map<String, Pipeline> pipelinesMap = new HashMap<>();
	private GuardrailHitLimits hitLimits = GuardrailHitLimits.NONE;

	// Store engine operations as function references instead
	private final MethodInvoker engineInvoker;

	@FunctionalInterface
	private interface MethodInvoker {
		/**
		 * Calls a method on the engine itself, past the access check and the guardrail
		 * checks.
		 *
		 * @param method the method to call
		 * @param args   its arguments, or null
		 * @return what the engine returned
		 * @throws Throwable an {@code InvocationTargetException} that wraps what the
		 *                   engine threw
		 */
		Object invoke(Method method, Object[] args) throws Throwable;
	}

	private final String engineId;
	private final String engineName;
	private final IEngine.CATALOG_TYPE catalogType;
	/**
	 * The engine, as {@link RunningEngineCall} names the engine answering a call
	 */
	private final EngineGrantee answering;
	private final boolean forPlatformUse;
	private final String engineType;
	private final String engineSubType;

	private final Supplier<Logger> getEngineLogger;
	private final Supplier<Boolean> keepInputOutput;
	private final Consumer<IReactor> targetEngineBinder;

	/**
	 * Builds the handler of the proxy callers get, whose calls all pass the access
	 * check as the caller's own.
	 *
	 * @param realEngine the engine the proxy stands for
	 * @param jsonFile   the engine's pipeline file, or null
	 */
	public PipelineInvocationHandler(IEngine realEngine, File jsonFile) {
		this(realEngine, jsonFile, false);
	}

	/**
	 * Builds the handler of a proxy, saying whether the proxy is handed out for the
	 * platform's own use: a feature that uses an engine a platform setting names,
	 * for every user of the feature, whether or not they have access to the engine.
	 * The access check lets the platform's own calls on such a proxy through, and
	 * still checks a project's custom code.
	 *
	 * @param realEngine     the engine the proxy stands for
	 * @param jsonFile       the engine's pipeline file, or null
	 * @param forPlatformUse true when the proxy is for the platform's own use
	 */
	PipelineInvocationHandler(IEngine realEngine, File jsonFile, boolean forPlatformUse) {
		this.forPlatformUse = forPlatformUse;
		// Capture realEngine in a closure - not accessible via reflection
		this.engineInvoker = (method, args) -> method.invoke(realEngine, args);
		this.engineId = realEngine.getEngineId();
		this.engineName = realEngine.getEngineName();
		this.catalogType = realEngine.getCatalogType();
		this.answering = new EngineGrantee(this.engineId, this.catalogType == null ? null : this.catalogType.name());
		this.engineType = this.catalogType.name();
		this.engineSubType = realEngine.getCatalogSubType(realEngine.getSmssProp());

		this.getEngineLogger = () -> realEngine.getEngineLogger("EngineLogger");
		this.keepInputOutput = () -> realEngine.keepInputOutput();
		this.targetEngineBinder = reactor -> {
			if (reactor.getClass() == GenericGuardrailInputReactor.class) {
				((GenericGuardrailInputReactor) reactor).setTargetEngine(realEngine);
			} else if (reactor.getClass() == GenericGuardrailOutputReactor.class) {
				((GenericGuardrailOutputReactor) reactor).setTargetEngine(realEngine);
			}
		};

		String pipelineJson = getJsonData(jsonFile);
		parseAndLoadPipelines(pipelineJson);
	}

	@Override
	public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
		// May this call be made? check returns why it may, and the app, agent or engine
		// whose permission it uses, or throws when it may not
		EngineAccessDecision decision;
		try {
			decision = EngineAccessGuard.check(this.engineId, this.catalogType, this.forPlatformUse, method, args);
		} catch (EngineAccessRefusedException refusal) {
			// The caller gets the refusal either way. logRefusal records it on the Activity
			// Log, and the person's first one in a session on the audit trail too
			logRefusal(method, args, refusal);
			throw refusal;
		}
		// While the engine answers, this thread remembers which engine that is and
		// whose permission the call uses. A call the engine makes to another engine is
		// then checked as this engine's, and a model knows which app's or engine's
		// limit counts the call
		RunningEngineCall.State previous = RunningEngineCall.begin(this.answering, decision.grantee());
		try {
			// Runs the engine's guardrail checks around the real method and writes the
			// Activity Log row, which carries the decision
			return invokeWithPipeline(method, args, decision);
		} finally {
			// Back to the call this one was made inside, or to none
			RunningEngineCall.restore(previous);
		}
	}

	/**
	 * Logs a call the access check refused on the Activity Log: a failed call with
	 * reason REFUSED, the level it needed and who made it, and nothing of what was
	 * sent. The first refusal of the person on the engine or project in a session
	 * is also recorded on the audit trail with what was sent
	 * ({@link EngineAccessRefusals}). Methods the log never keeps are skipped, and
	 * a failure to log is only warned about, so the caller still gets the refusal.
	 *
	 * @param method  the method called
	 * @param args    the call's arguments, or null
	 * @param refusal the refusal
	 */
	private void logRefusal(Method method, Object[] args, EngineAccessRefusedException refusal) {
		if (method.isAnnotationPresent(IgnoreEngineLogging.class)) {
			return;
		}
		try {
			User user = ThreadStore.getUser();
			// A pooled thread has no signed in user, so the row names the user of the
			// insight the call carries
			if (user == null) {
				Insight insight = contextInsight(args);
				user = insight == null ? null : insight.getUser();
			}
			// record counts the person's refusals on this engine or project in the session,
			// and writes the first one to the audit trail
			int attempt = EngineAccessRefusals.record(user, this.engineId,
					this.catalogType == IEngine.CATALOG_TYPE.PROJECT, method, args, refusal);
			try (CloseableThreadContext.Instance ctc = CloseableThreadContext
					.putAll(callContext(method.getName(), args))) {
				Instant now = Instant.now();
				logEngineCall(this.getEngineLogger.get(), refusal.decision(attempt), now, now, false,
						REQUEST_NOT_TRACKED, RESPONSE_NOT_TRACKED, null, null, null, null, null);
			}
		} catch (RuntimeException e) {
			classLogger.warn("Could not log the refused call to {} on {}", method.getName(), this.engineId, e);
		}
	}

	/**
	 * The logging context of one call to the engine: the current context, with a
	 * span id that groups the call's guardrail rows, the method, the engine, the
	 * insight and project the call runs in, and who made the call.
	 *
	 * @param methodName the method called
	 * @param args       the call's arguments, or null
	 * @return the context, a new map
	 */
	private Map<String, String> callContext(String methodName, Object[] args) {
		Map<String, String> context = new HashMap<>(ThreadContext.getImmutableContext());
		context.put(SemossLogUtils.SPAN_ID, GUID.v7().toUUID().toString());
		context.put(SemossLogUtils.METHOD_NAME, methodName);
		context.put(SemossLogUtils.ENGINE_ID, this.engineId);
		context.put(SemossLogUtils.ENGINE_NAME, this.engineName);
		context.put(SemossLogUtils.ENGINE_TYPE, this.engineType);
		context.put(SemossLogUtils.ENGINE_SUBTYPE, this.engineSubType);

		String insightId = ThreadStore.getInsightId();
		if (insightId != null) {
			context.put(SemossLogUtils.INSIGHT_ID, insightId);
			Insight insight = InsightStore.getInstance().get(insightId);
			context.put(SemossLogUtils.PROJECT_ID, insight.getContextProjectId());
			context.put(SemossLogUtils.PROJECT_NAME, insight.getContextProjectName());
			context.put(SemossLogUtils.ROOM_ID, insight.getRoomId());
		}
		// the request context has no user off a browser request (pooled threads, jobs,
		// routine steps): name the caller from the call's own insight so the audit log
		// shows who it was
		callerContext(context, contextInsight(args));
		return context;
	}

	/**
	 * Reads the arguments a pipeline reactor hands back as the value of its result,
	 * each under its name.
	 *
	 * @param value the value of the reactor's result
	 * @return the arguments by name, in the order the reactor gave them
	 * @throws IllegalStateException when the reactor handed back no arguments
	 */
	private static Map<String, Object> argumentsOf(Object value) {
		return namedValues(value, "A pipeline reactor returned no arguments");
	}

	/**
	 * Reads what a pipeline reactor found, which it leaves among its arguments:
	 * whether the call passes, whether content was masked, and the response to
	 * answer with in place of the engine's.
	 *
	 * @param arguments the arguments the reactor handed back
	 * @return what the reactor found
	 * @throws IllegalStateException when the reactor left no result
	 */
	private static Map<String, Object> interimResultOf(Map<String, Object> arguments) {
		return namedValues(arguments.get(PipelineReactorUtils.INTERIM_RESULT), "A pipeline reactor returned no result");
	}

	/**
	 * Reads a map a pipeline reactor handed back as values by name.
	 *
	 * @param value   what the reactor handed back
	 * @param missing what to say when it is not a map
	 * @return the values by name, in the order the reactor gave them
	 * @throws IllegalStateException when the value is not a map
	 */
	private static Map<String, Object> namedValues(Object value, String missing) {
		if (!(value instanceof Map<?, ?> given)) {
			throw new IllegalStateException(missing);
		}
		Map<String, Object> values = new LinkedHashMap<>();
		for (Map.Entry<?, ?> entry : given.entrySet()) {
			values.put(String.valueOf(entry.getKey()), entry.getValue());
		}
		return values;
	}

	/**
	 * Passes a call the access check let through on to the engine, with the
	 * engine's pipeline and its audit log around it.
	 *
	 * @param method   the interface method being called
	 * @param args     the call's arguments, or null
	 * @param decision why the access check let the call through, which each row the
	 *                 call writes to the Activity Log carries
	 * @return what the engine returned
	 * @throws Throwable what the engine or its pipeline threw
	 */
	private Object invokeWithPipeline(Method method, Object[] args, EngineAccessDecision decision) throws Throwable {
		// A method marked @IgnoreEngineLogging, such as reading the engine's name, goes
		// straight to the engine: no guardrail checks and no Activity Log row
		if (method.isAnnotationPresent(IgnoreEngineLogging.class)) {
			try {
				return this.engineInvoker.invoke(method, args);
			} catch (InvocationTargetException e) {
				throw e.getTargetException();
			}
		}

		Logger engineSpecificLogger = this.getEngineLogger.get();
		boolean keepInputOutput = this.keepInputOutput.get();

		String methodName = method.getName();
		Map<String, String> newMdc = callContext(methodName, args);

		boolean success = true;
		// One of this engine's own guardrail checks is calling the engine back, so its
		// checks do not run again for this call
		Set<String> enginesRunningChecks = ENGINES_RUNNING_CHECKS.get();
		boolean calledFromOwnCheck = enginesRunningChecks != null && enginesRunningChecks.contains(this.engineId);

		try (CloseableThreadContext.Instance ctc = CloseableThreadContext.putAll(newMdc)) {
			Object result = null;

			// Every call but an @IgnoreEngineLogging one is refused here for a locked
			// out user or a closed room, whether or not the method has checks, and
			// before any check runs, so a refused call costs no guardrail calls
			if (!calledFromOwnCheck && !this.hitLimits.isEmpty()) {
				Insight insight = contextInsight(args);
				this.hitLimits.refuseIfLockedOrRoomClosed(guardedCall(method, args, insight, keepInputOutput), insight,
						callerOf(insight));
			}

			// Find the correct pipeline for the called method
			Pipeline specificPipeline = null;
			if (!calledFromOwnCheck) {
				specificPipeline = this.pipelinesMap.get(methodName);
				if (specificPipeline == null) {
					specificPipeline = this.pipelinesMap.get("*");
				}
			}

			List<IInputReactor> inputPipelines = null;
			List<IOutputReactor> outputPipelines = null;
			if (specificPipeline != null) {
				inputPipelines = specificPipeline.getInputPipeline();
				outputPipelines = specificPipeline.getOutputPipeline();
			}
			Map<String, Object> processedArguments = new HashMap<>();
			if (specificPipeline == null || ((inputPipelines == null || inputPipelines.isEmpty())
					&& (outputPipelines == null || outputPipelines.isEmpty()))) {
				// No pipeline defined for this method, so just invoke the real method
				// But wrap for logging purposes
				String requestSnapshot = keepInputOutput ? serializeAuditPayload(method, args, null, false) : null;
				Instant start = Instant.now();
				try {
					result = this.engineInvoker.invoke(method, args);
					return result;
				} catch (InvocationTargetException e) {
					success = false;
					result = e.getTargetException();
					throw e.getTargetException();
				} finally {
					Instant end = Instant.now();
					String request = null;
					String response = null;
					Integer tokensInPrompt = null;
					Integer tokensInResponse = null;
					if (keepInputOutput) {
						request = requestSnapshot;
						response = result == null ? "" : GSON.toJson(result);
					} else {
						request = REQUEST_NOT_TRACKED;
						response = RESPONSE_NOT_TRACKED;
					}
					Integer cacheReadTokens = null;
					Integer cacheCreationTokens = null;
					if (result instanceof AbstractModelEngineResponse) {
						AbstractModelEngineResponse modelResponse = (AbstractModelEngineResponse) result;
						tokensInPrompt = modelResponse.getNumberOfTokensInPrompt();
						tokensInResponse = modelResponse.getNumberOfTokensInResponse();
						cacheReadTokens = modelResponse.getNumberOfCacheReadTokens();
						cacheCreationTokens = modelResponse.getNumberOfCacheCreationTokens();
					}

					logEngineCall(engineSpecificLogger, decision, start, end, success, request, response, null, null,
							tokensInPrompt, tokensInResponse, cacheReadTokens, cacheCreationTokens, null,
							billedTo(result));
				}
			}

			// === INPUT PIPELINE EXECUTION ===
			if (inputPipelines != null) {
				int size = inputPipelines.size();
				for (int pipelineIndex = 0; pipelineIndex < size; pipelineIndex++) {
					IInputReactor reactor = newInvocationReactor(inputPipelines.get(pipelineIndex),
							IInputReactor.class);
					bindTargetEngine(reactor);
					setContextInsight(reactor, args);
					// Each reactor receives only the current method arguments plus the
					// context added below. Internal state from the previous reactor must not
					// leak into this handoff or its audit record.
					processedArguments = mapArguments(reactor, method, args, new LinkedHashMap<>());

					NounStore inputNouns = new NounStore("input-pipeline");
					GenRowStruct grs = new GenRowStruct();

					// Add core context to processedArguments
					processedArguments.put(PipelineReactorUtils.INPUT_REACTOR_NAME, reactor.getClass().getSimpleName());
					processedArguments.put(PipelineReactorUtils.METHOD_NAME, method);
					processedArguments.put(PipelineReactorUtils.CONFIG,
							specificPipeline.getInputParams().get(pipelineIndex));

					grs.add(new NounMetadata(processedArguments, PixelDataType.MAP));
					inputNouns.addNoun(PipelineReactorUtils.ARGUMENTS, grs);
					reactor.setNounStore(inputNouns);

					Instant start = Instant.now();
					NounMetadata resultNoun;
					try {
						resultNoun = runCheck(reactor);
					} catch (ResponseTimeoutException e) {
						logEngineCall(engineSpecificLogger, decision, start, Instant.now(), false,
								serializeAuditPayload(method, args, null, false), e.getMessage(),
								reactor.getClass().getSimpleName(), null, null, null, GUARDRAIL_ACTION_TIMEOUT);
						throw e;
					}
					Instant end = Instant.now();

					// Reactors return a NounMetadata whose value is the
					// updated processedArguments map
					processedArguments = argumentsOf(resultNoun.getValue());

					// Fold any argument rewrites (e.g. PII masking) back into the args
					// array so they (a) survive the next input reactor's mapArguments
					// reseed and (b) are passed to the real engine method below.
					args = unmapArguments(method, processedArguments);

					Map<String, Object> resultMap = interimResultOf(processedArguments);
					boolean pass = (boolean) resultMap.get(PipelineReactorUtils.PASS);
					boolean masked = Boolean.TRUE.equals(resultMap.get(PipelineReactorUtils.MASKED));
					String cannedResponse = (String) resultMap.get(PipelineReactorUtils.SHORT_CIRCUIT_RESPONSE);
					// MASK when the guardrail neutralized content, BLOCK when it stopped the
					// request, RESPOND when it supplied the answer itself, null when it ran clean
					// - queryable via the GUARDRAIL_ACTION column
					String guardrailAction = cannedResponse != null ? GUARDRAIL_ACTION_RESPOND
							: masked ? GUARDRAIL_ACTION_MASK : (!pass ? GUARDRAIL_ACTION_BLOCK : null);

					String request = null;
					String response = null;
					if (keepInputOutput || !pass) {
						// Log the clean, possibly rewritten arguments that this guardrail sends
						// to the next input guardrail or the engine.
						request = serializeAuditPayload(method, args, null, false);
						response = GSON.toJson(resultMap);
					} else {
						request = REQUEST_NOT_TRACKED;
						response = RESPONSE_NOT_TRACKED;
					}

					logEngineCall(engineSpecificLogger, decision, start, end, pass, request, response,
							reactor.getClass().getSimpleName(), null, null, null, guardrailAction);
					if (guardrailAction != null) {
						recordGuardrailHitAndCheckLimit(method, args, "INPUT",
								specificPipeline.getInputCheckIds().get(pipelineIndex), resultMap, guardrailAction,
								keepInputOutput);
					}

					if (cannedResponse != null) {
						if (!AskModelEngineResponse.class.isAssignableFrom(method.getReturnType())) {
							throw new SemossPixelException(blockMessageOrDefault(resultMap,
									"Unable to process this request due to content policy (guardrail input exception)"));
						}
						classLogger.warn("Guardrail {} short-circuited the model call with a canned response",
								reactor.getClass().getSimpleName());
						return new AskStringModelEngineResponse(cannedResponse, 0, 0);
					}

					if (!pass) {
						throw new SemossPixelException(blockMessageOrDefault(resultMap,
								"Unable to process this request due to content policy (guardrail input exception)"));
					}
				}
			}

			// Any input-reactor rewrites (e.g. masking) have already been folded back
			// into `args` inside the input loop above, so the real method is invoked
			// with the (possibly masked) arguments.

			// === ACTUAL METHOD EXECUTION ===
			{
				String requestSnapshot = keepInputOutput ? serializeAuditPayload(method, args, null, false) : null;
				Instant start = Instant.now();
				try {
					result = this.engineInvoker.invoke(method, args);
				} catch (InvocationTargetException e) {
					success = false;
					result = e.getTargetException();
					throw e.getTargetException();
				} finally {
					Instant end = Instant.now();

					String request = null;
					String response = null;
					Integer tokensInPrompt = null;
					Integer tokensInResponse = null;
					if (keepInputOutput) {
						request = requestSnapshot;
						response = result == null ? "" : GSON.toJson(result);
					} else {
						request = REQUEST_NOT_TRACKED;
						response = RESPONSE_NOT_TRACKED;
					}
					Integer cacheReadTokens = null;
					Integer cacheCreationTokens = null;
					if (result instanceof AbstractModelEngineResponse) {
						AbstractModelEngineResponse modelResponse = (AbstractModelEngineResponse) result;
						tokensInPrompt = modelResponse.getNumberOfTokensInPrompt();
						tokensInResponse = modelResponse.getNumberOfTokensInResponse();
						cacheReadTokens = modelResponse.getNumberOfCacheReadTokens();
						cacheCreationTokens = modelResponse.getNumberOfCacheCreationTokens();
					}

					logEngineCall(engineSpecificLogger, decision, start, end, success, request, response, null, null,
							tokensInPrompt, tokensInResponse, cacheReadTokens, cacheCreationTokens, null,
							billedTo(result));
				}
			}

			// === OUTPUT PIPELINE EXECUTION ===
			if (outputPipelines != null) {
				int size = outputPipelines.size();
				for (int pipelineIndex = 0; pipelineIndex < size; pipelineIndex++) {
					IOutputReactor reactor = newInvocationReactor(outputPipelines.get(pipelineIndex),
							IOutputReactor.class);
					bindTargetEngine(reactor);
					processedArguments = mapArguments(null, method, args, new LinkedHashMap<>());
					processedArguments.put(PipelineReactorUtils.RESULT, result);
					setContextInsight(reactor, args);

					NounStore outputNouns = new NounStore("output-pipeline");
					GenRowStruct grs = new GenRowStruct();

					// Add core context to processedArguments for output reactors
					processedArguments.put(PipelineReactorUtils.OUTPUT_REACTOR_NAME,
							reactor.getClass().getSimpleName());
					processedArguments.put(PipelineReactorUtils.METHOD_NAME, method);
					processedArguments.put(PipelineReactorUtils.CONFIG,
							specificPipeline.getOutputParams().get(pipelineIndex));

					grs.add(new NounMetadata(processedArguments, PixelDataType.MAP));
					outputNouns.addNoun(PipelineReactorUtils.ARGUMENTS, grs);
					reactor.setNounStore(outputNouns);

					Instant start = Instant.now();
					NounMetadata resultNoun;
					try {
						resultNoun = runCheck(reactor);
					} catch (ResponseTimeoutException e) {
						logEngineCall(engineSpecificLogger, decision, start, Instant.now(), false,
								serializeAuditPayload(method, args, result, true), e.getMessage(), null,
								reactor.getClass().getSimpleName(), null, null, GUARDRAIL_ACTION_TIMEOUT);
						throw e;
					}
					Instant end = Instant.now();

					processedArguments = argumentsOf(resultNoun.getValue());

					Map<String, Object> resultMap = interimResultOf(processedArguments);
					boolean pass = (boolean) resultMap.get(PipelineReactorUtils.PASS);
					boolean masked = Boolean.TRUE.equals(resultMap.get(PipelineReactorUtils.MASKED));
					String guardrailAction = masked ? GUARDRAIL_ACTION_MASK : (!pass ? GUARDRAIL_ACTION_BLOCK : null);

					String request = null;
					String response = null;
					if (keepInputOutput || !pass) {
						// Log the clean response payload this guardrail sends to the next
						// output guardrail or back to the caller.
						request = serializeAuditPayload(method, args,
								processedArguments.get(PipelineReactorUtils.RESULT), true);
						response = GSON.toJson(resultMap);
					} else {
						request = REQUEST_NOT_TRACKED;
						response = RESPONSE_NOT_TRACKED;
					}

					logEngineCall(engineSpecificLogger, decision, start, end, pass, request, response, null,
							reactor.getClass().getSimpleName(), null, null, guardrailAction);
					if (guardrailAction != null) {
						recordGuardrailHitAndCheckLimit(method, args, "OUTPUT",
								specificPipeline.getOutputCheckIds().get(pipelineIndex), resultMap, guardrailAction,
								keepInputOutput);
					}

					if (!pass) {
						throw new SemossPixelException(blockMessageOrDefault(resultMap,
								"Unable to process this request due to content policy (guardrail output exception)"));
					}

					result = processedArguments.get(PipelineReactorUtils.RESULT);
				}
			}

			return result;
		}
	}

	/**
	 * Run one of this engine's guardrail checks, with the engine marked as running
	 * its checks on this thread, so that a call the check makes back into this
	 * engine runs without the pipeline instead of running the check again.
	 *
	 * @param reactor the check to run
	 * @return the check's result
	 */
	private NounMetadata runCheck(IReactor reactor) {
		Set<String> running = ENGINES_RUNNING_CHECKS.get();
		if (running == null) {
			running = new HashSet<>();
			ENGINES_RUNNING_CHECKS.set(running);
		}
		boolean marked = running.add(this.engineId);
		try {
			return reactor.execute();
		} finally {
			if (marked) {
				running.remove(this.engineId);
				if (running.isEmpty()) {
					ENGINES_RUNNING_CHECKS.remove();
				}
			}
		}
	}

	/**
	 * Records a guardrail check that flagged this call in the audit trail, and
	 * counts the hit toward the engine's hit limits that name the check.
	 *
	 * @param method          the intercepted method
	 * @param args            the call's arguments
	 * @param phase           INPUT or OUTPUT
	 * @param checkId         the check's id in the pipeline file
	 * @param resultMap       the check's interim result
	 * @param guardrailAction what the check did: BLOCK, MASK or RESPOND
	 * @param keepInputOutput whether the engine keeps its input and output
	 * @throws SemossPixelException refusing the call when the hit reaches a limit
	 */
	private void recordGuardrailHitAndCheckLimit(Method method, Object[] args, String phase, String checkId,
			Map<String, Object> resultMap, String guardrailAction, boolean keepInputOutput) {
		Insight insight = contextInsight(args);
		GuardrailAudit.Call call = guardedCall(method, args, insight, keepInputOutput);
		String guardrailEngineId = text(resultMap, PipelineReactorUtils.GUARDRAIL_ENGINE_ID);
		GuardrailAudit.recordHit(insight, call,
				new GuardrailAudit.Hit(checkId, guardrailEngineId,
						text(resultMap, PipelineReactorUtils.GUARDRAIL_ENGINE_NAME), phase,
						GuardrailAudit.Action.valueOf(guardrailAction),
						resultMap.get(PipelineReactorUtils.SCREENED_PARAMETERS)));
		if (this.hitLimits.counts(checkId)) {
			this.hitLimits.countHit(call, insight, callerOf(insight), checkId, guardrailEngineId, phase,
					guardrailAction);
		}
	}

	/**
	 * Describes a call for the audit trail and the hit limits: the engine, the
	 * method and the room.
	 *
	 * @param method          the method called
	 * @param args            the call's arguments, or null
	 * @param insight         the insight the call runs in, or null
	 * @param keepInputOutput whether the engine keeps its input and output
	 * @return the call
	 */
	private GuardrailAudit.Call guardedCall(Method method, Object[] args, Insight insight, boolean keepInputOutput) {
		return new GuardrailAudit.Call(this.engineId, this.engineName, this.catalogType, method.getName(),
				roomId(args, insight), keepInputOutput);
	}

	/**
	 * The caller, by their primary login's id and type, as the rooms they own and
	 * their hits and locks store them.
	 *
	 * @param insight the insight the call runs in, or null
	 * @return the id and login type, or null with no signed in user
	 */
	private static Pair<String, String> callerOf(Insight insight) {
		User user = insight == null ? null : insight.getUser();
		if (user == null || user.getPrimaryLogin() == null) {
			return null;
		}
		return User.getPrimaryUserIdAndTypePair(user);
	}

	/**
	 * The room a call runs in: its Room argument, or else the room of the insight
	 * it runs in, so a call an agent makes from a room into another engine is in
	 * that room too.
	 *
	 * @param args    the call's arguments
	 * @param insight the insight the call runs in, or null
	 * @return the room id, or null for a call outside any room
	 */
	static String roomId(Object[] args, Insight insight) {
		if (args != null) {
			for (Object arg : args) {
				if (arg instanceof Room room && room.getId() != null) {
					return room.getId();
				}
			}
		}
		return insight == null ? null : insight.getRoomId();
	}

	/**
	 * Reads a text value from what a guardrail check found.
	 *
	 * @param map what the check found, or null
	 * @param key the value's key
	 * @return the text, or null when it is missing or not text
	 */
	private static String text(Map<String, Object> map, String key) {
		return map != null && map.get(key) instanceof String value ? value : null;
	}

	/**
	 * The message a blocked call is answered with: the one set on the check, or
	 * else a general one.
	 *
	 * @param resultMap what the check found
	 * @param fallback  the message for a check with none set
	 * @return the message
	 */
	private String blockMessageOrDefault(Map<String, Object> resultMap, String fallback) {
		String configured = (String) resultMap.get(PipelineReactorUtils.BLOCK_ERROR_MESSAGE);
		return configured != null && !configured.isEmpty() ? configured : fallback;
	}

	/**
	 * Writes the Activity Log row of a guardrail check, which has no cached tokens
	 * and no usage limit it was billed to.
	 *
	 * @param engineSpecificLogger the engine's own logger, or null to use the
	 *                             shared one
	 * @param decision             why the access check let the call through
	 * @param start                when the check started
	 * @param end                  when it ended
	 * @param isSuccess            whether the call passed the check
	 * @param request              what the check was given, as JSON, or that it is
	 *                             not tracked
	 * @param response             what the check found, as JSON, or that it is not
	 *                             tracked
	 * @param inputReactorName     the check's class name when it checked the input,
	 *                             or null
	 * @param outputReactorName    the check's class name when it checked the
	 *                             output, or null
	 * @param tokensInPrompt       the prompt's tokens, or null
	 * @param tokensInResponse     the response's tokens, or null
	 * @param guardrailAction      what the check did, such as BLOCK or MASK, or
	 *                             null when it found nothing
	 */
	private void logEngineCall(Logger engineSpecificLogger, EngineAccessDecision decision, Instant start, Instant end,
			Boolean isSuccess, String request, String response, String inputReactorName, String outputReactorName,
			Integer tokensInPrompt, Integer tokensInResponse, String guardrailAction) {
		logEngineCall(engineSpecificLogger, decision, start, end, isSuccess, request, response, inputReactorName,
				outputReactorName, tokensInPrompt, tokensInResponse, null, null, guardrailAction, null);
	}

	/**
	 * The usage limit source a model call was billed to, from the usage limits its
	 * engine put on its response ({@code usageLimits.billedTo}, the map
	 * {@code ModelUsageBilledTo.toMap} makes).
	 *
	 * @param result what the engine method returned
	 * @return the source, or null for a result that is not a model response or a
	 *         call no limit was billed to
	 */
	static Map<?, ?> billedTo(Object result) {
		if (result instanceof AbstractModelEngineResponse<?> modelResponse) {
			Map<String, Object> usageLimits = modelResponse.getUsageLimits();
			if (usageLimits != null && usageLimits.get("billedTo") instanceof Map<?, ?> billedTo) {
				return billedTo;
			}
		}
		return null;
	}

	/**
	 * Whether an engine's calls to a method pass through guardrails: the engine is
	 * proxied by a pipeline handler, and the method, or every method ({@code *}),
	 * has an input or output pipeline.
	 *
	 * @param engine     the engine, as callers get it from the engine cache
	 * @param methodName the engine method, such as {@code insertData}
	 * @return true when the method's calls are guarded
	 */
	public static boolean guardsMethod(Object engine, String methodName) {
		if (engine == null || !Proxy.isProxyClass(engine.getClass())) {
			return false;
		}
		return Proxy.getInvocationHandler(engine) instanceof PipelineInvocationHandler handler
				&& handler.hasPipeline(methodName);
	}

	/**
	 * Whether calls to a method run any check, from the method's own pipeline or
	 * else the one for every method.
	 *
	 * @param methodName the engine method
	 * @return whether that pipeline has an input or output check
	 */
	private boolean hasPipeline(String methodName) {
		Pipeline pipeline = this.pipelinesMap.get(methodName);
		if (pipeline == null) {
			pipeline = this.pipelinesMap.get("*");
		}
		return pipeline != null && ((pipeline.getInputPipeline() != null && !pipeline.getInputPipeline().isEmpty())
				|| (pipeline.getOutputPipeline() != null && !pipeline.getOutputPipeline().isEmpty()));
	}

	/**
	 * Picks the logger that writes Activity Log rows.
	 *
	 * @param engineSpecificLogger the engine's own logger, or null
	 * @return the engine's own logger, else the shared one when it is configured,
	 *         else null, which logs nothing
	 */
	private static Logger callLogger(Logger engineSpecificLogger) {
		if (engineSpecificLogger != null) {
			return engineSpecificLogger;
		}
		return USE_ENGINE_LOGGER ? SemossLogUtils.getEngineLevelLogger() : null;
	}

	/**
	 * Writes one Activity Log row, for a call to the engine or for one of its
	 * guardrail checks. Who made the call and on which engine come from the logging
	 * context.
	 *
	 * @param engineSpecificLogger the engine's own logger, or null to use the
	 *                             shared one
	 * @param decision             why the access check let the call through or
	 *                             refused it, or null
	 * @param start                when the call or check started
	 * @param end                  when it ended
	 * @param isSuccess            whether it succeeded, or the call passed the
	 *                             check
	 * @param request              what was sent, as JSON, or that it is not tracked
	 * @param response             what came back, as JSON, or that it is not
	 *                             tracked
	 * @param inputReactorName     the class name of the input check the row is for,
	 *                             or null
	 * @param outputReactorName    the class name of the output check the row is
	 *                             for, or null
	 * @param tokensInPrompt       the prompt's tokens, or null for a call that is
	 *                             not to a model
	 * @param tokensInResponse     the response's tokens, or null for a call that is
	 *                             not to a model
	 * @param cacheReadTokens      the prompt tokens read from the provider's cache,
	 *                             or null
	 * @param cacheCreationTokens  the prompt tokens written to the provider's
	 *                             cache, or null
	 * @param guardrailAction      what the check did, such as BLOCK or MASK, or
	 *                             null
	 * @param billedTo             the usage limit source the call was billed to, as
	 *                             {@link #billedTo} reads it, or null
	 */
	private void logEngineCall(Logger engineSpecificLogger, EngineAccessDecision decision, Instant start, Instant end,
			Boolean isSuccess, String request, String response, String inputReactorName, String outputReactorName,
			Integer tokensInPrompt, Integer tokensInResponse, Integer cacheReadTokens, Integer cacheCreationTokens,
			String guardrailAction, Map<?, ?> billedTo) {
		Logger logger = callLogger(engineSpecificLogger);
		if (logger != null) {
			Map<String, Object> auditMap = new HashMap<>();
			auditMap.put(SemossLogUtils.REQUEST_START_TIME, start.atZone(UTC_ZONE_ID));
			auditMap.put(SemossLogUtils.RESPONSE_END_TIME, end.atZone(UTC_ZONE_ID));
			auditMap.put(SemossLogUtils.IS_SUCCESS, isSuccess);
			if (inputReactorName != null && !(inputReactorName = inputReactorName.trim()).isEmpty()) {
				auditMap.put(SemossLogUtils.INPUT_REACTOR_NAME, inputReactorName);
			}
			if (outputReactorName != null && !(outputReactorName = outputReactorName.trim()).isEmpty()) {
				auditMap.put(SemossLogUtils.OUTPUT_REACTOR_NAME, outputReactorName);
			}
			if (guardrailAction != null) {
				auditMap.put(SemossLogUtils.GUARDRAIL_ACTION, guardrailAction);
			}
			auditMap.put(SemossLogUtils.REQUEST, request);
			auditMap.put(SemossLogUtils.RESPONSE, response);
			auditMap.put(SemossLogUtils.NUMBER_OF_TOKENS_IN_PROMPT, tokensInPrompt);
			auditMap.put(SemossLogUtils.NUMBER_OF_TOKENS_IN_RESPONSE, tokensInResponse);
			if (cacheReadTokens != null) {
				auditMap.put(SemossLogUtils.NUMBER_OF_CACHE_READ_TOKENS, cacheReadTokens);
			}
			if (cacheCreationTokens != null) {
				auditMap.put(SemossLogUtils.NUMBER_OF_CACHE_CREATION_TOKENS, cacheCreationTokens);
			}
			if (billedTo != null) {
				putText(auditMap, SemossLogUtils.BILLED_SOURCE_TYPE, billedTo.get("sourceType"));
				putText(auditMap, SemossLogUtils.BILLED_SUBJECT_ID, billedTo.get("subjectId"));
				putText(auditMap, SemossLogUtils.BILLED_SUBJECT_TYPE, billedTo.get("subjectType"));
			}
			if (decision != null && decision.reason() != null) {
				auditMap.put(SemossLogUtils.ACCESS_REASON, decision.reason().name());
				putText(auditMap, SemossLogUtils.ACCESS_DETAILS, decision.detailsJson());
			}
			logger.info(auditMap);
		}
	}

	/**
	 * Puts a text value on the audit map, leaving out one that is missing or blank.
	 *
	 * @param auditMap the row's values, which this adds to
	 * @param key      the column
	 * @param value    the value
	 */
	private static void putText(Map<String, Object> auditMap, String key, Object value) {
		if (value instanceof String text && !text.isBlank()) {
			auditMap.put(key, text);
		}
	}

	/**
	 * Reconstructs the method arguments array from the processed arguments map.
	 * 
	 * @param method The method being invoked.
	 * @param argMap The map containing the processed arguments.
	 * @return An array of arguments.
	 */
	private Object[] unmapArguments(Method method, Map<String, Object> argMap) {
		Parameter[] parameters = method.getParameters();
		Object[] args = new Object[parameters.length];
		for (int i = 0; i < parameters.length; i++) {
			args[i] = argMap.get(parameters[i].getName());
		}
		return args;
	}

	/**
	 * Serializes only the payload crossing a pipeline boundary. Serializing at the
	 * boundary creates an immutable audit snapshot even when a later step mutates a
	 * referenced argument object.
	 *
	 * @param method        The intercepted method.
	 * @param args          The current method arguments.
	 * @param result        The current result, when logging an output boundary.
	 * @param includeResult Whether the result is part of the boundary payload.
	 * @return JSON containing method arguments and, for output boundaries, result.
	 */
	static String serializeAuditPayload(Method method, Object[] args, Object result, boolean includeResult) {
		Map<String, Object> payload = new LinkedHashMap<>();
		Parameter[] parameters = method.getParameters();
		for (int i = 0; i < parameters.length; i++) {
			payload.put(parameters[i].getName(), args[i]);
		}
		if (includeResult) {
			payload.put(PipelineReactorUtils.RESULT, result);
		}
		return GSON.toJson(payload);
	}

	/**
	 * Read an engine's pipeline configuration. A missing file is an engine with no
	 * guardrails, since a new engine names its pipeline.json before any guardrail
	 * is configured. A file that exists but cannot be read holds guardrails that
	 * cannot be applied, so the engine is refused rather than run without them.
	 *
	 * @param pipelineFile the engine's pipeline.json
	 * @return the file's contents, or an empty string when there is no file
	 * @throws IllegalStateException when the file exists but cannot be read
	 */
	private static String getJsonData(File pipelineFile) {
		if (pipelineFile == null || !pipelineFile.exists() || !pipelineFile.isFile()) {
			return "";
		}
		try {
			return FileUtils.readFileToString(pipelineFile, "UTF-8");
		} catch (IOException e) {
			classLogger.error("Unable to read pipeline configuration file '{}': {}", pipelineFile.getAbsolutePath(),
					e.getMessage(), e);
			throw new IllegalStateException(
					"Unable to read the guardrail configuration for this engine, so it will not run without its guardrails",
					e);
		}
	}

	/**
	 * Whether the logging configuration defines the shared logger for engine calls,
	 * which engines with no logger of their own use.
	 *
	 * @return whether it does; false when the configuration cannot be read
	 */
	private static boolean isEngineLoggerConfigured() {
		try {
			Configuration config = ((LoggerContext) LogManager.getContext(false)).getConfiguration();
			LoggerConfig engineLoggerConfig = config.getLoggerConfig("EngineLogger");
			return engineLoggerConfig != null && "EngineLogger".equals(engineLoggerConfig.getName());
		} catch (Exception e) {
			classLogger.warn(
					"Unable to verify whether '{}' logger is configured. Falling back to engine-specific logger only.",
					"EngineLogger", e);
			return false;
		}
	}

	/**
	 * Reads the engine's pipeline file into the checks each method runs, and the
	 * hit limits that count what the checks flag.
	 *
	 * @param pipelineJson the file's contents; blank for an engine with no
	 *                     guardrails
	 */
	private void parseAndLoadPipelines(String pipelineJson) {
		if (pipelineJson == null || pipelineJson.isBlank()) {
			return;
		}

		JSONObject root = new JSONObject(pipelineJson);
		JSONObject pipelines = root.optJSONObject("pipelines");
		if (pipelines == null) {
			// Allow no/invalid pipelines object as an empty interceptor configuration.
			return;
		}

		Set<String> checkIds = new HashSet<>();
		for (String methodName : pipelines.keySet()) {
			JSONObject pipelineConfig = pipelines.getJSONObject(methodName);
			List<IInputReactor> inputReactors = new ArrayList<>();
			List<IOutputReactor> outputReactors = new ArrayList<>();
			List<Map<String, Object>> inputParams = new ArrayList<>();
			List<Map<String, Object>> outputParams = new ArrayList<>();
			List<String> inputCheckIds = new ArrayList<>();
			List<String> outputCheckIds = new ArrayList<>();

			if (pipelineConfig.has("input")) {
				JSONArray inputArray = pipelineConfig.getJSONArray("input");
				for (int i = 0; i < inputArray.length(); i++) {
					JSONObject reactorConfig = inputArray.getJSONObject(i);
					IInputReactor inputReactor = createReactor(reactorConfig, IInputReactor.class);
					Map<String, Object> inputParam = (Map<String, Object>) inputReactor.getNounStore()
							.getGenRowStruct("param").get(0);
					inputReactors.add(inputReactor);
					inputParams.add(inputParam);
					inputCheckIds.add(readCheckId(inputParam, methodName, "input", i, checkIds));
				}
			}

			if (pipelineConfig.has("output")) {
				JSONArray outputArray = pipelineConfig.getJSONArray("output");
				for (int i = 0; i < outputArray.length(); i++) {
					JSONObject reactorConfig = outputArray.getJSONObject(i);
					IOutputReactor outputReactor = createReactor(reactorConfig, IOutputReactor.class);
					Map<String, Object> outputParam = (Map<String, Object>) outputReactor.getNounStore()
							.getGenRowStruct("param").get(0);
					outputParams.add(outputParam);
					outputReactors.add(outputReactor);
					outputCheckIds.add(readCheckId(outputParam, methodName, "output", i, checkIds));
				}
			}

			this.pipelinesMap.put(methodName, new Pipeline(inputReactors, outputReactors, inputParams, outputParams,
					inputCheckIds, outputCheckIds));
		}

		JSONArray hitLimits = root.optJSONArray(GuardrailHitLimit.HIT_LIMITS_KEY);
		this.hitLimits = new GuardrailHitLimits(
				GuardrailHitLimit.parseAll(hitLimits == null ? null : hitLimits.toList(), checkIds));
	}

	/**
	 * A check's id: the one its params hold, or for a check saved before checks had
	 * ids, its method, phase and position.
	 *
	 * @param params     the check's params
	 * @param methodName the pipeline's method
	 * @param phase      input or output
	 * @param index      the check's position in its phase
	 * @param checkIds   the ids read so far, which this adds to
	 * @return the check's id
	 */
	private static String readCheckId(Map<String, Object> params, String methodName, String phase, int index,
			Set<String> checkIds) {
		Object stored = params == null ? null : params.get(PipelineReactorUtils.CHECK_ID);
		String checkId = stored instanceof String id && !id.isBlank() ? id : methodName + "." + phase + "." + index;
		checkIds.add(checkId);
		return checkId;
	}

	/**
	 * Makes the reactor of a check from its entry in the pipeline file, with the
	 * check's params on it. Only the two generic guardrail reactors are allowed.
	 *
	 * @param config      the check's entry, with its {@code reactorClass} and
	 *                    params
	 * @param reactorType whether it is an input or an output check
	 * @return the reactor, which each call makes its own copy of
	 */
	private <T extends IReactor> T createReactor(JSONObject config, Class<T> reactorType) {
		String className = config.getString("reactorClass");
		try {
			IReactor configuredReactor;
			if (GenericGuardrailInputReactor.class.getName().equals(className)) {
				configuredReactor = new GenericGuardrailInputReactor();
			} else if (GenericGuardrailOutputReactor.class.getName().equals(className)) {
				configuredReactor = new GenericGuardrailOutputReactor();
			} else {
				throw new IllegalArgumentException("Unsupported pipeline reactor: " + className);
			}
			T reactor = reactorType.cast(configuredReactor);
			GenRowStruct grs = new GenRowStruct();
			if (config.has("params")) {
				NounStore nounStore = new NounStore("Reactor-params");
				Map<String, Object> paramMap = config.getJSONObject("params").toMap();
				grs.add(new NounMetadata(paramMap, PixelDataType.MAP));
				nounStore.addNoun("param", grs);
				reactor.setNounStore(nounStore);
			}

			return reactor;
		} catch (Exception e) {
			classLogger.error("Failed to create reactor: {}", className, e);
			throw new RuntimeException("Failed to create reactor: " + className, e);
		}
	}

	/**
	 * Makes the reactor that runs a check for one call. Pipeline definitions keep
	 * configured reactors, but each call uses a fresh instance: reactors carry
	 * mutable Insight and NounStore state and an engine proxy can serve concurrent
	 * callers, so sharing the configured instance would create cross-request state
	 * and authorization races.
	 *
	 * @param prototype   the configured reactor
	 * @param reactorType whether it is an input or an output check
	 * @return a new reactor of the same class
	 */
	private <T extends IReactor> T newInvocationReactor(T prototype, Class<T> reactorType) {
		try {
			return reactorType.cast(prototype.getClass().getDeclaredConstructor().newInstance());
		} catch (Exception e) {
			classLogger.error("Failed to create invocation-scoped reactor: {}", prototype.getClass().getName(), e);
			throw new RuntimeException("Failed to create invocation-scoped reactor: " + prototype.getClass().getName(),
					e);
		}
	}

	/**
	 * Puts the call's arguments in a map by parameter name, which is how a check
	 * receives them.
	 *
	 * @param reactor            a reactor to give the call's Insight argument, or
	 *                           null for none
	 * @param method             the method called
	 * @param args               the call's arguments
	 * @param processedArguments the map to add them to
	 * @return the same map
	 */
	private Map<String, Object> mapArguments(IReactor reactor, Method method, Object[] args,
			Map<String, Object> processedArguments) {
		Parameter[] parameters = method.getParameters();
		for (int i = 0; i < parameters.length; i++) {
			if (reactor != null && args[i] instanceof Insight) {
				reactor.setInsight((Insight) args[i]);
			}
			processedArguments.put(parameters[i].getName(), args[i]);
		}
		return processedArguments;
	}

	/**
	 * Gives a guardrail reactor the engine it guards.
	 *
	 * @param reactor the reactor that runs the check
	 */
	private void bindTargetEngine(IReactor reactor) {
		this.targetEngineBinder.accept(reactor);
	}

	/**
	 * Gives a check the insight the call runs in. Engine methods such as database
	 * execQuery do not carry an Insight argument, so it is then the one the current
	 * thread runs, and an authorization guardrail evaluates the actual caller
	 * rather than a context with no user.
	 *
	 * @param reactor the reactor that runs the check
	 * @param args    the call's arguments, or null
	 */
	private void setContextInsight(IReactor reactor, Object[] args) {
		reactor.setInsight(contextInsight(args));
	}

	/**
	 * Names the caller on the logging context from the user of the call's insight,
	 * for a call made off a browser request, such as from a job. An id or name the
	 * context has already is kept.
	 *
	 * @param mdc     the logging context, which this adds to
	 * @param insight the insight the call runs in, or null
	 */
	static void callerContext(Map<String, String> mdc, Insight insight) {
		// fills user id, type and name when the context lacks them or has the UNKNOWN
		// placeholder
		User user = insight == null ? null : insight.getUser();
		if (user == null || user.getPrimaryLogin() == null) {
			return;
		}
		AccessToken token = user.getPrimaryLoginToken();
		if (token == null || token.getId() == null) {
			return;
		}
		if (missing(mdc.get(SemossLogUtils.USER_ID))) {
			mdc.put(SemossLogUtils.USER_ID, token.getId());
			mdc.put(SemossLogUtils.USER_TYPE, token.getProvider().getLabel());
		}
		String name = token.getResolvedDisplayName();
		if (name != null && token.getId().equals(mdc.get(SemossLogUtils.USER_ID))
				&& missing(mdc.get(SemossLogUtils.USER_NAME))) {
			mdc.put(SemossLogUtils.USER_NAME, name);
		}
	}

	/**
	 * Whether the logging context has no real value for something about the caller.
	 *
	 * @param value the value, or null
	 * @return whether it is missing, blank or the UNKNOWN placeholder
	 */
	private static boolean missing(String value) {
		return value == null || value.isBlank() || "UNKNOWN".equals(value);
	}

	/**
	 * The insight a call runs in: its Insight argument, or else the one the current
	 * thread runs.
	 *
	 * @param args the call's arguments, or null
	 * @return the insight, or null when there is none
	 */
	private static Insight contextInsight(Object[] args) {
		if (args != null) {
			for (Object arg : args) {
				if (arg instanceof Insight) {
					return (Insight) arg;
				}
			}
		}
		String insightId = ThreadStore.getInsightId();
		return insightId == null ? null : InsightStore.getInstance().get(insightId);
	}

	/*
	 * Helper class to hold the input and output pipelines for a method.
	 */
	private static class Pipeline {

		private final List<IInputReactor> inputPipeline;
		private final List<IOutputReactor> outputPipeline;
		private final List<Map<String, Object>> inputParams;
		private final List<Map<String, Object>> outputParams;
		private final List<String> inputCheckIds;
		private final List<String> outputCheckIds;

		/**
		 * Holds one method's checks. The reactor, params and id of a check are at the
		 * same position of their lists.
		 *
		 * @param inputPipeline  the reactors of the input checks, in order
		 * @param outputPipeline the reactors of the output checks, in order
		 * @param inputParams    each input check's params, in order
		 * @param outputParams   each output check's params, in order
		 * @param inputCheckIds  each input check's id, in order
		 * @param outputCheckIds each output check's id, in order
		 */
		Pipeline(List<IInputReactor> inputPipeline, List<IOutputReactor> outputPipeline,
				List<Map<String, Object>> inputParams, List<Map<String, Object>> outputParams,
				List<String> inputCheckIds, List<String> outputCheckIds) {
			this.inputPipeline = inputPipeline;
			this.outputPipeline = outputPipeline;
			this.inputParams = inputParams;
			this.outputParams = outputParams;
			this.inputCheckIds = inputCheckIds;
			this.outputCheckIds = outputCheckIds;
		}

		/**
		 * The ids hits on the input checks are recorded under.
		 *
		 * @return each input check's id, in order
		 */
		List<String> getInputCheckIds() {
			return this.inputCheckIds;
		}

		/**
		 * The ids hits on the output checks are recorded under.
		 *
		 * @return each output check's id, in order
		 */
		List<String> getOutputCheckIds() {
			return this.outputCheckIds;
		}

		/**
		 * The checks that run on what is sent, before the engine is called.
		 *
		 * @return the reactors of the input checks, in order
		 */
		List<IInputReactor> getInputPipeline() {
			return inputPipeline;
		}

		/**
		 * The checks that run on what comes back, before the caller gets it.
		 *
		 * @return the reactors of the output checks, in order
		 */
		List<IOutputReactor> getOutputPipeline() {
			return outputPipeline;
		}

		/**
		 * What each input check is configured with in the pipeline file.
		 *
		 * @return each input check's params, in order
		 */
		List<Map<String, Object>> getInputParams() {
			return this.inputParams;
		}

		/**
		 * What each output check is configured with in the pipeline file.
		 *
		 * @return each output check's params, in order
		 */
		List<Map<String, Object>> getOutputParams() {
			return this.outputParams;
		}
	}

}
