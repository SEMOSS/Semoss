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
import java.util.List;
import java.util.Map;

import com.github.f4b6a3.uuid.alt.GUID;

import prerna.auth.User;
import prerna.ds.py.PyUtils;
import prerna.engine.api.ModelTypeEnum;
import prerna.engine.impl.model.usage.ModelUsageReport;
import prerna.engine.impl.model.usage.ModelUsageRequest;
import prerna.engine.impl.model.usage.AdmittedModelCall;
import prerna.engine.impl.model.workers.ModelEngineInferenceLogsWorker;
import prerna.om.Insight;
import prerna.om.ThreadStore;

public class EmbeddedModelEngine extends AbstractPythonModelEngine {

	@Override
	public ModelTypeEnum getModelType() {
		return ModelTypeEnum.EMBEDDED;
	}

	/**
	 * Asks the engine's Python client for the keywords of some texts, without the
	 * usage limits and logging that {@link #keywordExtraction} does around it.
	 *
	 * @param input      the texts to extract keywords from
	 * @param insight    the insight the call is made from, which is not used here
	 * @param parameters the client's options, such as {@code percentile} and
	 *                   {@code max_keywords}, or null
	 * @return the keywords, as the client returns them
	 */
	protected List<String> keywordExtractionCall(Object input, Insight insight, Map<String, Object> parameters) {
		checkSocketStatus();

		StringBuilder callMaker = new StringBuilder(varName);
		String inputAsString = PyUtils.determineStringType(input);
		callMaker.append(".keyword_extraction(input = ").append(inputAsString);
		if (parameters != null && !parameters.isEmpty()) {
			callMaker.append(", **").append(PyUtils.determineStringType(parameters));
		}
		callMaker.append(")");

		List<String> output = (List<String>) pyTranslator.runDirectPy(callMaker.toString());
		return output;
	}

	/**
	 * Extracts the keywords of some texts under the caller's usage limits. The
	 * client reports no tokens, so the call is billed for its compute time alone,
	 * and it is written to the inference logs when they are on. The logs keep each
	 * call under the user who made it, so a call with no user is not written.
	 *
	 * @param input      the texts to extract keywords from
	 * @param insight    the insight the call is made from, whose user the limits
	 *                   apply to; null for a call with no insight and no user
	 * @param parameters the client's options, such as {@code percentile} and
	 *                   {@code max_keywords}, or null
	 * @return the keywords, as the client returns them
	 */
	public List<String> keywordExtraction(Object input, Insight insight, Map<String, Object> parameters) {
		User user = insight == null ? null : insight.getUser();
		// usage limits: the call reports no tokens, so it counts its compute time;
		// the input is estimated only when a token or cost rule applies
		AdmittedModelCall admittedCall = orNoLimits(ModelUsageRestrictionUtility.admit(user, this,
				usageRequestFor(ModelUsageRequest.embeddings(() -> ModelUsageRequest.estimateTokens(input)))));
		ZonedDateTime inputTime = ZonedDateTime.now();
		List<String> keywordExtractionResponse;
		try {
			keywordExtractionResponse = keywordExtractionCall(input, insight, parameters);
		} catch (RuntimeException e) {
			admittedCall.release();
			throw e;
		}
		ZonedDateTime outputTime = ZonedDateTime.now();
		Long costMicros = admittedCall
				.bill(new ModelUsageReport(0, 0, 0, 0, 0, ModelUsageReport.millisBetween(inputTime, outputTime))
						.asEmbeddings());

		// The logs keep a call under its user's primary login, so there is a row to
		// write only for a call that has a user
		// @formatter:off
		if (inferenceLogsEnbaled && user != null) {
			String messageId = GUID.v7().toUUID().toString();
			Thread inferenceRecorder = new Thread(new ModelEngineInferenceLogsWorker (
					/*messageId*/messageId,
					/*transactionId*/messageId,
					/*messageMethod*/"textKeywords", 
					/*engine*/this,
					/*insightId*/insight.getInsightId(),
					/*projectContextId*/insight.getContextProjectId(),
					/*projectId*/insight.getProjectId(),
					/*user*/user,
					/*sessionId*/ThreadStore.getSessionId(),
					/*roomId*/ThreadStore.getInsightId(),
					/*context*/null,
					/*prompt*/input + "",
					/*fullPrompt*/null,
					/*promptTokens*/null,
					/*inputTime*/inputTime, 
					/*response*/PyUtils.determineStringType(keywordExtractionResponse),
					/*responseTokens*/null,
					/*outputTime*/outputTime
			).withBilling(admittedCall.billedTo(), costMicros));
			inferenceRecorder.start();
		}
		// @formatter:on	
		return keywordExtractionResponse;
	}

}
