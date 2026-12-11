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
package prerna.reactor.automation.run;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.function.Function;
import java.util.function.Supplier;

import com.google.gson.JsonParseException;

import prerna.auth.User;
import prerna.engine.impl.function.RESTFunctionEngine;
import prerna.engine.impl.function.http.HttpCallRunner;
import prerna.reactor.automation.AutomationConstants;
import prerna.reactor.automation.definition.AutomationDefinitionValidator;
import prerna.reactor.automation.utils.AutomationRuntimeUtils;
import prerna.reactor.function.RestFunctionEngineAccess;

/**
 * Makes the call an {@code api.request} node's REST engine defines.
 *
 * <p>
 * The engine owns the request: method, path, headers, body and credentials. The
 * node supplies only the parameter values, which may refer to earlier nodes'
 * outputs with {@code ${...}}. Every HTTP status code is returned as an
 * ordinary response; only a call that never receives one throws.
 */
final class AutomationApiRequestExecutor {

	private static final Pattern EMBEDDED_REFERENCE = Pattern.compile("\\$\\{([^}]+)}");

	private AutomationApiRequestExecutor() {
	}

	/**
	 * Resolves the node's parameter values, makes the call, and returns the node output.
	 *
	 * @param user caller whose view permission on the REST engine is required
	 */
	static Map<String, Object> execute(Map<String, Object> config, Map<String, Object> scope, User user,
			String nodeId) {
		AutomationDefinitionValidator.validateApiRequestConfig(nodeId, config);
		String engineId = String.valueOf(config.get(AutomationConstants.CONFIG_ENGINE_ID)).trim();
		RESTFunctionEngine.Settings engine = RestFunctionEngineAccess.load(user, engineId);
		String tokenEngineId = tokenEngineId(config);
		RESTFunctionEngine.Settings tokenEngine = tokenEngineId == null ? null
				: RestFunctionEngineAccess.load(user, tokenEngineId);
		return call(engine, tokenEngine, config, scope, nodeId, AutomationApiTokenCache.INSTANCE);
	}

	/** The token engine the node logs in with, or null when it uses none. */
	static String tokenEngineId(Map<String, Object> config) {
		Object value = config.get(AutomationConstants.CONFIG_API_TOKEN_ENGINE_ID);
		return value instanceof String text && !text.isBlank() ? text.trim() : null;
	}

	/** Whether the node's API call is turned off, so a run must not make it. */
	static boolean isSkipped(Map<String, Object> config) {
		return Boolean.TRUE.equals(config.get(AutomationConstants.CONFIG_API_SKIP_REQUEST));
	}

	/**
	 * Stands in for a turned-off node: the shape of a response with an empty body,
	 * marked {@code skipped} so a run shows no request was made. Makes no call and
	 * loads no engine.
	 */
	static Map<String, Object> skippedResponse(Map<String, Object> config, String nodeId) {
		AutomationDefinitionValidator.validateApiRequestConfig(nodeId, config);
		Map<String, Object> output = new LinkedHashMap<>();
		output.put("status", 200);
		output.put("headers", Map.of());
		output.put("body", "");
		output.put("truncated", false);
		output.put("durationMs", 0);
		output.put("skipped", true);
		return output;
	}

	static Map<String, Object> call(RESTFunctionEngine.Settings engine, Map<String, Object> config,
			Map<String, Object> scope, String nodeId) {
		return call(engine, null, config, scope, nodeId, AutomationApiTokenCache.INSTANCE);
	}

	/**
	 * Makes the call, first getting a token from {@code tokenEngine} when there is
	 * one. A cached token the API rejects (401 or 403) is replaced and the call is
	 * made once more; a token just fetched is not retried, since a new login cannot
	 * change the answer.
	 */
	static Map<String, Object> call(RESTFunctionEngine.Settings engine, RESTFunctionEngine.Settings tokenEngine,
			Map<String, Object> config, Map<String, Object> scope, String nodeId, AutomationApiTokenCache cache) {
		AutomationDefinitionValidator.validateApiArguments(nodeId, config, engine.template().parameters());
		Map<String, Object> arguments = resolveArguments(config.get(AutomationConstants.CONFIG_API_ARGUMENTS), scope,
				"API request node '" + nodeId + "' parameter");
		if (tokenEngine == null) {
			return engine.call(arguments, HttpCallRunner.NODE_MAX_RESPONSE_BYTES);
		}

		Map<String, Object> tokenArguments = resolveArguments(config.get(AutomationConstants.CONFIG_API_TOKEN_ARGUMENTS),
				scope, "API request node '" + nodeId + "' token parameter");
		AutomationDefinitionValidator.validateTokenArguments(nodeId, tokenArguments, tokenEngine.template().parameters());
		String path = text(config, AutomationConstants.CONFIG_API_TOKEN_PATH, AutomationConstants.DEFAULT_API_TOKEN_PATH);
		String headerName = text(config, AutomationConstants.CONFIG_API_TOKEN_HEADER_NAME,
				AutomationConstants.DEFAULT_API_TOKEN_HEADER_NAME);
		String prefix = config.get(AutomationConstants.CONFIG_API_TOKEN_HEADER_PREFIX) instanceof String value ? value
				: "";
		Object ttl = config.get(AutomationConstants.CONFIG_API_TOKEN_TTL_SECONDS);
		long ttlMillis = 1000L * (ttl instanceof Number number ? number.longValue()
				: AutomationConstants.DEFAULT_API_TOKEN_TTL_SECONDS);
		String key = AutomationApiTokenCache.key(tokenEngineId(config), path, tokenArguments);
		return callWithToken(headers -> engine.call(arguments, HttpCallRunner.NODE_MAX_RESPONSE_BYTES, headers),
				() -> readToken(tokenEngine.call(tokenArguments, HttpCallRunner.NODE_MAX_RESPONSE_BYTES), path, nodeId),
				cache, key, ttlMillis, headerName, prefix);
	}

	/**
	 * Sends the call with the cached token as a header. When a cached token is
	 * rejected (401 or 403) it is dropped, a new one is fetched, and the call is
	 * sent once more. A token just fetched is not retried: a new login cannot
	 * change the answer.
	 */
	static Map<String, Object> callWithToken(Function<Map<String, String>, Map<String, Object>> send,
			Supplier<String> login, AutomationApiTokenCache cache, String key, long ttlMillis, String headerName,
			String prefix) {
		AutomationApiTokenCache.Lookup lookup = cache.get(key, ttlMillis, login);
		Map<String, Object> response = send.apply(Map.of(headerName, prefix + lookup.token()));
		if (!lookup.fresh() && isRejected(response)) {
			cache.invalidate(key, lookup.token());
			lookup = cache.get(key, ttlMillis, login);
			response = send.apply(Map.of(headerName, prefix + lookup.token()));
		}
		return response;
	}

	private static String text(Map<String, Object> config, String key, String fallback) {
		return config.get(key) instanceof String value && !value.isBlank() ? value.trim() : fallback;
	}

	private static boolean isRejected(Map<String, Object> response) {
		Object status = response.get("status");
		return status instanceof Number number && (number.intValue() == 401 || number.intValue() == 403);
	}

	/**
	 * Reads the token from a token engine's response, by dot path in its JSON body.
	 * Messages never include the response, which may hold a credential.
	 */
	static String readToken(Map<String, Object> response, String path, String nodeId) {
		Object status = response.get("status");
		if (!(status instanceof Number number) || number.intValue() < 200 || number.intValue() > 299) {
			throw new IllegalStateException(
					"The token request for API request node '" + nodeId + "' returned status " + status + ".");
		}
		Object value = response.get("body");
		if (value instanceof String body) {
			try {
				value = AutomationRuntimeUtils.GSON.fromJson(body, Object.class);
			} catch (JsonParseException ignored) {
				value = null;
			}
		}
		for (String part : path.split("\\.")) {
			value = value instanceof Map<?, ?> map ? map.get(part) : null;
		}
		if (!(value instanceof String token) || token.isBlank() || token.indexOf('\r') >= 0
				|| token.indexOf('\n') >= 0) {
			throw new IllegalStateException("The token request for API request node '" + nodeId
					+ "' did not return a token at '" + path + "'.");
		}
		return token.trim();
	}

	/** Resolves each parameter value; an exact reference keeps its type. */
	static Map<String, Object> resolveArguments(Object configured, Map<String, Object> scope, String valueName) {
		Map<String, Object> arguments = new LinkedHashMap<>();
		if (configured instanceof Map<?, ?> map) {
			for (Map.Entry<?, ?> entry : map.entrySet()) {
				String name = String.valueOf(entry.getKey());
				arguments.put(name, resolve(entry.getValue(), scope, valueName + " '" + name + "'"));
			}
		}
		return arguments;
	}

	// ---- reference resolution ------------------------------------------------

	/**
	 * Resolves {@code ${path}} references inside a string. An exact reference keeps
	 * the referenced value's type; an embedded one is replaced with its text.
	 */
	static Object resolve(Object configured, Map<String, Object> scope, String valueName) {
		if (configured instanceof String text) {
			String exact = AutomationScopeResolver.exactReferencePath(text);
			if (exact != null) {
				return AutomationScopeResolver.resolveRequired(exact, scope, valueName);
			}
			return interpolate(text, scope, valueName);
		}
		if (configured instanceof Map<?, ?> map) {
			Map<String, Object> resolved = new LinkedHashMap<>();
			for (Map.Entry<?, ?> entry : map.entrySet()) {
				String key = String.valueOf(entry.getKey());
				resolved.put(key, resolve(entry.getValue(), scope, valueName + "." + key));
			}
			return resolved;
		}
		if (configured instanceof List<?> list) {
			List<Object> resolved = new java.util.ArrayList<>(list.size());
			for (int index = 0; index < list.size(); index++) {
				resolved.add(resolve(list.get(index), scope, valueName + "[" + index + "]"));
			}
			return resolved;
		}
		return configured;
	}

	static String interpolate(Object configured, Map<String, Object> scope, String valueName) {
		if (configured == null) {
			return "";
		}
		String text = String.valueOf(configured);
		Matcher matcher = EMBEDDED_REFERENCE.matcher(text);
		StringBuilder result = new StringBuilder();
		while (matcher.find()) {
			Object value = AutomationScopeResolver.resolveRequired(matcher.group(1).trim(), scope, valueName);
			if (value instanceof Map<?, ?> || value instanceof Iterable<?>) {
				throw new IllegalArgumentException(
						valueName + " reference '" + matcher.group(1) + "' must be a single value, not a list or object.");
			}
			matcher.appendReplacement(result, Matcher.quoteReplacement(value == null ? "" : String.valueOf(value)));
		}
		matcher.appendTail(result);
		return result.toString();
	}

}
