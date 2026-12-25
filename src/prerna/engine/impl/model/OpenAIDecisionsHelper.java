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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import prerna.ds.py.PyUtils;
import prerna.engine.impl.model.responses.OpenAIDecisionsModelEngineResponse;
import prerna.engine.impl.model.usage.ModelUsageLimitException;
import prerna.engine.impl.model.usage.ModelUsageRequest;
import prerna.engine.impl.model.usage.AdmittedModelCall;
import prerna.engine.impl.model.workers.ModelEngineInferenceLogsWorker;
import prerna.om.Insight;
import prerna.om.ThreadStore;

/**
 * Runs a native OpenAI Decisions call for a Python model engine whose client
 * offers {@code decisions}, so every engine that serves Decisions shares one
 * implementation. The call is checked, held to the user's model usage limits,
 * billed and, when inference logs are on, recorded.
 */
final class OpenAIDecisionsHelper {

	private static final Gson GSON = new GsonBuilder().serializeNulls().create();

	private OpenAIDecisionsHelper() {
	}

	/**
	 * Asks the engine's client the questions about the input and gives back the
	 * provider's native answers. Caller data crosses the Python bridge as JSON
	 * data. A call that fails or does not fit gives back its usage reservation and
	 * is not billed.
	 *
	 * @param engine     the engine whose client answers
	 * @param input      text, or a nonempty list of native OpenAI input items
	 * @param questions  the native OpenAI question maps
	 * @param insight    the insight of the call, which must have a user
	 * @param parameters native Decisions SDK options, or null
	 * @return the provider's native response with its token usage
	 * @throws IllegalArgumentException when the input, questions, user or options
	 *                                  are not valid
	 */
	static OpenAIDecisionsModelEngineResponse decisions(AbstractPythonModelEngine engine, Object input,
			List<Map<String, Object>> questions, Insight insight, Map<String, Object> parameters) {
		if (!(input instanceof String || input instanceof List<?> items && !items.isEmpty()
				&& items.stream().allMatch(OpenAIDecisionsHelper::isJsonObject))) {
			throw new IllegalArgumentException("input must be text or a list of native OpenAI input items");
		}
		if (questions == null || questions.isEmpty()
				|| !questions.stream().allMatch(OpenAIDecisionsHelper::isJsonObject)) {
			throw new IllegalArgumentException("questions must be a nonempty list of OpenAI question maps");
		}
		if (insight == null || insight.getUser() == null) {
			throw new IllegalArgumentException("An insight with a user is required for OpenAI Decisions");
		}
		if (parameters != null) {
			if (!isJsonObject(parameters)) {
				throw new IllegalArgumentException("paramValues must be a map with string keys");
			}
			for (String key : List.of("model", "input", "questions", AdmittedModelCall.USAGE_CEILING)) {
				if (parameters.containsKey(key)
						|| parameters.get("extra_body") instanceof Map<?, ?> extra && extra.containsKey(key)) {
					throw new IllegalArgumentException("paramValues cannot override " + key);
				}
			}
		}
		Map<String, Object> request = new LinkedHashMap<>();
		if (parameters != null) {
			request.putAll(parameters);
		}
		request.put("input", input);
		request.put("questions", questions);
		AdmittedModelCall admittedCall = AbstractModelEngine.orNoLimits(
				ModelUsageRestrictionUtility.admit(insight.getUser(), engine, engine.usageRequestFor(ModelUsageRequest
						.ask(() -> ModelUsageRequest.estimateTokens(request), engine.getMaxTokens()))));
		ZonedDateTime inputTime = ZonedDateTime.now();
		OpenAIDecisionsModelEngineResponse response;
		try {
			Map<String, Object> ceiling = admittedCall.pythonCeiling();
			if (ceiling != null) {
				request.put(AdmittedModelCall.USAGE_CEILING, ceiling);
			}
			// All caller input crosses the Python bridge
			// as JSON data, never executable fragments.
			String call = engine.varName + ".decisions(**__import__('json').loads("
					+ PyUtils.determineStringType(GSON.toJson(request)) + "))";
			engine.checkSocketStatus();
			response = OpenAIDecisionsModelEngineResponse.fromObject(engine.runClientCall(insight, call));
		} catch (ModelUsageLimitException e) {
			// the call is not billed: give back the reservation, and turn a client's
			// does-not-fit refusal into one that names the limit
			admittedCall.release();
			throw e.callDoesNotFit() ? admittedCall.doesNotFit(e) : e;
		} catch (RuntimeException e) {
			admittedCall.release();
			throw e;
		}
		ZonedDateTime outputTime = ZonedDateTime.now();
		Long costMicros = ModelUsageRestrictionUtility.bill(admittedCall, response, inputTime, outputTime);
		if (engine.inferenceLogsEnbaled) {
			String messageId = UUID.randomUUID().toString();
			Thread recorder = new Thread(new ModelEngineInferenceLogsWorker(messageId, messageId,
					engine.inferenceLogMessageMethod("decisions"), engine, insight.getInsightId(),
					insight.getContextProjectId(), insight.getProjectId(), insight.getUser(),
					ThreadStore.getSessionId(), insight.getInsightId(), null, null, request,
					response.getNumberOfTokensInPrompt(), inputTime, GSON.toJson(response.getResponse()),
					response.getNumberOfTokensInResponse(), outputTime, response.getNumberOfTokensInPrompt(),
					response.getNumberOfTokensInResponse(), response.getNumberOfCacheReadTokens(),
					response.getNumberOfCacheCreationTokens(), response.getNumberOfThinkingTokens())
					.withBilling(admittedCall.billedTo(), costMicros));
			recorder.start();
		}
		return response;
	}

	/**
	 * Whether a value can be sent as a JSON object: a map whose keys are all
	 * strings.
	 *
	 * @param value the value, or null
	 * @return whether it is such a map
	 */
	private static boolean isJsonObject(Object value) {
		return value instanceof Map<?, ?> map && map.keySet().stream().allMatch(key -> key instanceof String);
	}
}
