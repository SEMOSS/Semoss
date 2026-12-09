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
package prerna.reactor.model.runai;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import prerna.auth.utils.AbstractSecurityUtils;
import prerna.engine.impl.model.runai.RunaiModelGuard;
import prerna.engine.impl.model.runai.RunaiModelStatus;
import prerna.om.Insight;
import prerna.reactor.model.upload.CreateModelEngineReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Creates SEMOSS OpenAI-compatible Model Engines pointing at NVIDIA Run:ai
 * inference endpoints, reusing {@link CreateModelEngineReactor} so permission
 * checks, metadata, secret store, cluster sync, and auditing apply unchanged.
 */
final class RunaiModelEngines {

	static final String INIT_SCRIPT = "import genai_client;${VAR_NAME} = genai_client.OpenAiClient("
			+ "endpoint = '${ENDPOINT}', model_name = '${MODEL}', api_key = '${OPEN_AI_KEY}')";
	/** Placeholder API key; when RUNAI_AUTH_REQUIRED=true, SEMOSS refreshes the Bearer token dynamically */
	static final String PLACEHOLDER_API_KEY = "runai";

	record Request(String engineName, String endpoint, Map<String, Object> details) {
	}

	private RunaiModelEngines() {
	}

	static Map<String, Object> create(Insight insight, RunaiModelStatus status, String engineName, String modelName,
			String endpointOverride, String templateId, Integer contextWindow, Integer maxTokens, boolean appendV1,
			boolean global, String catalogKey) {
		Request request = buildRequest(status, engineName, modelName, endpointOverride, templateId, contextWindow,
				maxTokens, appendV1, catalogKey);
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("workloadId", status.getWorkloadId());
		result.put("name", status.getName());
		result.put("endpoint", request.endpoint());
		result.put("authRequired", status.isAuthRequired());
		if (catalogKey != null && !catalogKey.isBlank()) {
			result.put("catalogKey", catalogKey.strip());
		}
		result.put("engine", createEngine(insight, request.engineName(), request.details(), global));
		return result;
	}

	static Request buildRequest(RunaiModelStatus status, String engineName, String modelName, String endpointOverride,
			String templateId, Integer contextWindow, Integer maxTokens, boolean appendV1) {
		return buildRequest(status, engineName, modelName, endpointOverride, templateId, contextWindow, maxTokens,
				appendV1, null);
	}

	static Request buildRequest(RunaiModelStatus status, String engineName, String modelName, String endpointOverride,
			String templateId, Integer contextWindow, Integer maxTokens, boolean appendV1, String catalogKey) {
		String rawEndpoint = endpointOverride != null && !endpointOverride.isBlank() ? endpointOverride.strip()
				: status.getEndpoint();
		if (rawEndpoint == null || rawEndpoint.isBlank()) {
			throw new IllegalArgumentException("Run:ai workload " + status.getName()
					+ " has no exposed endpoint yet; wait until it is running or pass endpoint explicitly");
		}
		String endpoint = normalizeOpenAiEndpoint(rawEndpoint, appendV1);

		String resolvedName = engineName != null && !engineName.isBlank() ? engineName.strip() : status.getName();
		if (resolvedName == null || !Utility.validateName(resolvedName)) {
			throw new IllegalArgumentException(
					"Invalid engine name " + resolvedName
							+ ": start with a letter, then letters, digits, spaces, '_' or '-'");
		}
		if (AbstractSecurityUtils.containsEngineName(resolvedName)) {
			throw new IllegalArgumentException(
					"An engine named " + resolvedName + " already exists; supply a different engineName");
		}

		String servedModelName = modelName != null && !modelName.isBlank() ? modelName.strip() : status.getName();
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("MODEL_TYPE", "TEXT_GENERATION");
		details.put("MODEL_BRAND", "OPEN_AI");
		details.put("MODEL", servedModelName);
		details.put(Constants.SERVING_PROVIDER, "SELF_HOSTED");
		if (catalogKey != null && !catalogKey.isBlank()) {
			details.put(Constants.CATALOG_MODEL_KEY, catalogKey.strip());
		}
		details.put("VAR_NAME", "myModel");
		details.put("ENDPOINT", endpoint);
		details.put("OPEN_AI_KEY", PLACEHOLDER_API_KEY);
		if (maxTokens != null) {
			details.put("MAX_TOKENS", maxTokens);
		}
		if (contextWindow != null) {
			details.put("CONTEXT_WINDOW", contextWindow);
		}
		details.put("KEEP_INPUT_OUTPUT", "true");
		details.put("KEEP_CONVERSATION_HISTORY", "true");
		details.put("INIT_MODEL_ENGINE", INIT_SCRIPT);

		// Run:ai link metadata for ServedModelGuard and dynamic Bearer token refresh
		if (status.getWorkloadId() != null) {
			details.put(RunaiModelGuard.WORKLOAD_ID_PROPERTY, status.getWorkloadId());
		}
		if (status.getName() != null) {
			details.put(RunaiModelGuard.WORKLOAD_NAME_PROPERTY, status.getName());
		}
		if (status.getProjectId() != null) {
			details.put(RunaiModelGuard.PROJECT_ID_PROPERTY, status.getProjectId());
		}
		if (status.getClusterId() != null) {
			details.put(RunaiModelGuard.CLUSTER_ID_PROPERTY, status.getClusterId());
		}
		String effectiveTemplate = templateId != null && !templateId.isBlank() ? templateId.strip()
				: status.getTemplateId();
		if (effectiveTemplate != null) {
			details.put(RunaiModelGuard.TEMPLATE_ID_PROPERTY, effectiveTemplate);
		}
		if (status.isAuthRequired()) {
			details.put(RunaiModelGuard.AUTH_REQUIRED_PROPERTY, "true");
		}
		return new Request(resolvedName, endpoint, details);
	}

	static String normalizeOpenAiEndpoint(String rawUrl, boolean appendV1) {
		String trimmed = rawUrl.strip().replaceAll("/+$", "");
		if (!appendV1) {
			return trimmed;
		}
		String lower = trimmed.toLowerCase(Locale.ROOT);
		if (lower.endsWith("/v1") || lower.contains("/v1/")) {
			return trimmed;
		}
		return trimmed + "/v1";
	}

	@SuppressWarnings("unchecked")
	static Map<String, Object> createEngine(Insight insight, String engineName, Map<String, Object> details,
			boolean global) {
		CreateModelEngineReactor reactor = new CreateModelEngineReactor();
		reactor.In();
		reactor.setInsight(insight);
		input(reactor, ReactorKeysEnum.MODEL.getKey(), new NounMetadata(engineName, PixelDataType.CONST_STRING));
		input(reactor, ReactorKeysEnum.MODEL_DETAILS.getKey(), new NounMetadata(details, PixelDataType.MAP));
		input(reactor, ReactorKeysEnum.GLOBAL.getKey(), new NounMetadata(global, PixelDataType.BOOLEAN));
		return (Map<String, Object>) reactor.execute().getValue();
	}

	private static void input(CreateModelEngineReactor reactor, String key, NounMetadata value) {
		GenRowStruct row = new GenRowStruct();
		row.add(value);
		reactor.getNounStore().addNoun(key, row);
	}
}
