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

import prerna.auth.User;
import prerna.engine.impl.function.RESTFunctionEngine;
import prerna.engine.impl.function.http.HttpCallRunner;
import prerna.reactor.automation.AutomationConstants;
import prerna.reactor.automation.definition.AutomationDefinitionValidator;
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
		return call(engine, config, scope, nodeId);
	}

	static Map<String, Object> call(RESTFunctionEngine.Settings engine, Map<String, Object> config,
			Map<String, Object> scope, String nodeId) {
		AutomationDefinitionValidator.validateApiArguments(nodeId, config, engine.template().parameters());
		Map<String, Object> arguments = resolveArguments(config.get(AutomationConstants.CONFIG_API_ARGUMENTS), scope,
				"API request node '" + nodeId + "' parameter");
		return engine.call(arguments, HttpCallRunner.NODE_MAX_RESPONSE_BYTES);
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
