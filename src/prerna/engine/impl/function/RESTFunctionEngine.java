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
package prerna.engine.impl.function;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Pattern;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.reflect.TypeToken;

import prerna.engine.api.FunctionTypeEnum;
import prerna.engine.api.IFunctionEngine;
import prerna.engine.impl.function.http.HttpCallRunner;
import prerna.engine.impl.function.http.HttpRequestTemplate;
import prerna.engine.impl.function.http.HttpRequestTemplate.ParameterSpec;
import prerna.util.Constants;

/**
 * One reusable REST call: where it goes (a base URL), how it signs in (an auth
 * type and secret), and what it sends (a method, path, query, headers and body
 * with {@code {{placeholders}}} that become the call's parameters).
 *
 * <p>
 * The same engine can be used from an automation's API Request node, from
 * {@code function.execute}, and by an agent as a tool; each caller only supplies
 * the parameter values. The secret ({@value #AUTH_VALUE_KEY}) is a sensitive
 * SMSS key, so it is concealed whenever the engine's settings are displayed.
 */
public class RESTFunctionEngine extends AbstractFunctionEngine {

	public static final String BASE_URL_KEY = "BASE_URL";
	/** The original single-URL setting, still read for engines created before templates existed. */
	public static final String LEGACY_URL_KEY = "URL";
	public static final String LEGACY_HEADERS_KEY = "HEADERS";
	public static final String LEGACY_CONTENT_TYPE_KEY = "CONTENT_TYPE";
	public static final String AUTH_TYPE_KEY = "AUTH_TYPE";
	public static final String AUTH_VALUE_KEY = "AUTH_VALUE";
	public static final String AUTH_USERNAME_KEY = "AUTH_USERNAME";
	public static final String AUTH_HEADER_NAME_KEY = "AUTH_HEADER_NAME";

	public static final String DEFAULT_API_KEY_HEADER = "X-Api-Key";

	/** How the engine authenticates every call it makes. */
	public enum AuthType {
		NONE, BEARER, BASIC, API_KEY
	}

	/**
	 * Validated settings. {@code authHeaders} holds the secret, so it must never be
	 * returned to a client; everything else is safe to show.
	 */
	public record Settings(String baseUrl, AuthType authType, Map<String, String> authHeaders,
			HttpRequestTemplate template) {

		/**
		 * Makes the call with the given parameter values.
		 *
		 * @param maxResponseBytes how much of the response body to keep
		 */
		public Map<String, Object> call(Map<String, Object> arguments, int maxResponseBytes) {
			return HttpCallRunner.run(this.baseUrl, this.authHeaders, this.template.render(arguments),
					maxResponseBytes);
		}
	}

	private static final Pattern HEADER_NAME = Pattern.compile("^[A-Za-z0-9!#$%&'*+.^_`|~-]+$");

	private Settings settings;

	@Override
	public void open(Properties smssProp) throws Exception {
		super.open(smssProp);
		this.settings = parse(smssProp);

		if (this.settings.template().isLegacy()) {
			// An original engine keeps the parameters it declared.
			if (this.parameters == null) {
				this.parameters = new ArrayList<>();
			}
			if (this.requiredParameters == null) {
				this.requiredParameters = new ArrayList<>();
			}
			return;
		}

		// The call's parameters come from its placeholders, not from separate lists that could drift.
		List<FunctionParameter> parameterList = new ArrayList<>();
		List<String> required = new ArrayList<>();
		for (ParameterSpec spec : this.settings.template().parameters()) {
			String description = spec.description() + defaultText(
					spec.defaultValue() == null ? null : String.valueOf(spec.defaultValue()));
			parameterList.add(new FunctionParameter(spec.name(), spec.type(), description.trim()));
			if (spec.required()) {
				required.add(spec.name());
			}
		}
		this.parameters = parameterList;
		this.requiredParameters = required;
	}

	@Override
	public void close() {
		// nothing is held open
	}

	/**
	 * Reads and validates the engine's settings from its SMSS properties.
	 *
	 * @throws IllegalArgumentException when a value is missing or not allowed
	 */
	public static Settings parse(Properties smssProp) {
		if (optionalText(smssProp, BASE_URL_KEY) == null && optionalText(smssProp, LEGACY_URL_KEY) != null) {
			return parseLegacy(smssProp);
		}
		String baseUrl = requiredText(smssProp, BASE_URL_KEY);
		validateBaseUrl(baseUrl);

		AuthType authType = authType(smssProp);
		Map<String, String> authHeaders = new LinkedHashMap<>();
		switch (authType) {
		case BEARER -> authHeaders.put("Authorization", "Bearer " + requiredText(smssProp, AUTH_VALUE_KEY));
		case BASIC -> {
			String username = requiredText(smssProp, AUTH_USERNAME_KEY);
			String password = requiredText(smssProp, AUTH_VALUE_KEY);
			String encoded = Base64.getEncoder()
					.encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
			authHeaders.put("Authorization", "Basic " + encoded);
		}
		case API_KEY -> {
			String headerName = optionalText(smssProp, AUTH_HEADER_NAME_KEY);
			if (headerName == null) {
				headerName = DEFAULT_API_KEY_HEADER;
			}
			if (!HEADER_NAME.matcher(headerName).matches()) {
				throw new IllegalArgumentException(AUTH_HEADER_NAME_KEY + " has an invalid header name.");
			}
			authHeaders.put(headerName, requiredText(smssProp, AUTH_VALUE_KEY));
		}
		case NONE -> {
			// no credential
		}
		}
		for (String value : authHeaders.values()) {
			if (value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0) {
				throw new IllegalArgumentException(AUTH_VALUE_KEY + " must not contain line breaks.");
			}
		}
		return new Settings(baseUrl, authType, Collections.unmodifiableMap(authHeaders),
				HttpRequestTemplate.parse(smssProp));
	}

	/**
	 * Reads an engine created before templates existed: a single {@code URL}, its
	 * {@code HEADERS} and a {@code CONTENT_TYPE}. It behaves as it always did, so
	 * nothing about an existing engine changes until someone saves it.
	 */
	static Settings parseLegacy(Properties smssProp) {
		String method = requiredText(smssProp, HttpRequestTemplate.METHOD_KEY);
		String rawUrl = requiredText(smssProp, LEGACY_URL_KEY);
		URI uri;
		try {
			uri = new URI(rawUrl);
		} catch (URISyntaxException e) {
			throw new IllegalArgumentException(LEGACY_URL_KEY + " is not a valid URL: " + e.getMessage());
		}
		String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
		if (!scheme.equals("http") && !scheme.equals("https")) {
			throw new IllegalArgumentException(LEGACY_URL_KEY + " must start with http:// or https://.");
		}
		if (uri.getHost() == null || uri.getHost().isBlank()) {
			throw new IllegalArgumentException(LEGACY_URL_KEY + " must include a host.");
		}
		if (uri.getUserInfo() != null) {
			throw new IllegalArgumentException(LEGACY_URL_KEY + " must not contain credentials.");
		}
		String baseUrl = scheme + "://" + uri.getHost() + (uri.getPort() >= 0 ? ":" + uri.getPort() : "");
		String path = uri.getRawPath() == null || uri.getRawPath().isEmpty() ? "/" : uri.getRawPath();

		List<HttpRequestTemplate.Row> fixedQuery = new ArrayList<>();
		if (uri.getRawQuery() != null && !uri.getRawQuery().isEmpty()) {
			for (String pair : uri.getRawQuery().split("&")) {
				if (pair.isEmpty()) {
					continue;
				}
				int equals = pair.indexOf('=');
				String name = java.net.URLDecoder.decode(equals < 0 ? pair : pair.substring(0, equals),
						StandardCharsets.UTF_8);
				String value = equals < 0 ? ""
						: java.net.URLDecoder.decode(pair.substring(equals + 1), StandardCharsets.UTF_8);
				// A value written as {{x}} in the URL would be a parameter; a fixed one is sent as written.
				fixedQuery.add(new HttpRequestTemplate.Row(name, value.replace("{{", "{ {"), true, ""));
			}
		}

		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		Map<String, String> headers = new LinkedHashMap<>();
		String headersText = optionalText(smssProp, LEGACY_HEADERS_KEY);
		if (headersText != null) {
			try {
				Map<String, String> parsed = gson.fromJson(headersText, new TypeToken<LinkedHashMap<String, String>>() {
				}.getType());
				if (parsed != null) {
					headers.putAll(parsed);
				}
			} catch (RuntimeException e) {
				throw new IllegalArgumentException(LEGACY_HEADERS_KEY + " must be a JSON object of header names and values.");
			}
		}
		String contentType = optionalText(smssProp, LEGACY_CONTENT_TYPE_KEY);
		boolean jsonBody = contentType == null || contentType.equalsIgnoreCase("JSON");

		List<String> required = new ArrayList<>();
		String requiredText = optionalText(smssProp, IFunctionEngine.REQUIRED_PARAMETER_KEY);
		if (requiredText != null) {
			try {
				List<String> parsed = gson.fromJson(requiredText, new TypeToken<List<String>>() {
				}.getType());
				if (parsed != null) {
					required.addAll(parsed);
				}
			} catch (RuntimeException e) {
				// the abstract engine already logged the unreadable list
			}
		}
		List<ParameterSpec> declared = new ArrayList<>();
		String parametersText = optionalText(smssProp, IFunctionEngine.PARAMETER_KEY);
		if (parametersText != null) {
			try {
				List<FunctionParameter> parsed = gson.fromJson(parametersText, new TypeToken<List<FunctionParameter>>() {
				}.getType());
				if (parsed != null) {
					for (FunctionParameter parameter : parsed) {
						if (parameter.getParameterName() == null || parameter.getParameterName().isBlank()) {
							continue;
						}
						String name = parameter.getParameterName().trim();
						declared.add(new ParameterSpec(name, HttpRequestTemplate.legacyType(parameter.getParameterType()),
								parameter.getParameterDescription() == null ? "" : parameter.getParameterDescription(),
								required.contains(name), null));
					}
				}
			} catch (RuntimeException e) {
				// the abstract engine already logged the unreadable list
			}
		}
		return new Settings(baseUrl, AuthType.NONE, Map.of(),
				HttpRequestTemplate.fromLegacy(method, path, fixedQuery, headers, jsonBody, declared));
	}

	/** @return the validated settings of an opened engine */
	public Settings getSettings() {
		return this.settings;
	}

	@Override
	public Object execute(Map<String, Object> parameterValues) {
		Map<String, Object> arguments = new LinkedHashMap<>();
		if (parameterValues != null) {
			arguments.putAll(parameterValues);
		}
		arguments.remove(Constants.INSIGHT);
		return this.settings.call(arguments, HttpCallRunner.AGENT_MAX_RESPONSE_BYTES);
	}

	@Override
	public String getCatalogSubType(Properties smssProp) {
		return FunctionTypeEnum.REST.getFunctionName();
	}

	private static AuthType authType(Properties smssProp) {
		String raw = optionalText(smssProp, AUTH_TYPE_KEY);
		if (raw == null) {
			return AuthType.NONE;
		}
		try {
			return AuthType.valueOf(raw.toUpperCase(Locale.ROOT));
		} catch (IllegalArgumentException e) {
			throw new IllegalArgumentException(AUTH_TYPE_KEY + " must be one of none, bearer, basic, or api_key.");
		}
	}

	private static void validateBaseUrl(String baseUrl) {
		URI uri;
		try {
			uri = new URI(baseUrl);
		} catch (URISyntaxException e) {
			throw new IllegalArgumentException(BASE_URL_KEY + " is not a valid URL: " + e.getMessage());
		}
		String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
		if (!scheme.equals("http") && !scheme.equals("https")) {
			throw new IllegalArgumentException(BASE_URL_KEY + " must start with http:// or https://.");
		}
		if (uri.getHost() == null || uri.getHost().isBlank()) {
			throw new IllegalArgumentException(BASE_URL_KEY + " must include a host.");
		}
		if (uri.getUserInfo() != null) {
			throw new IllegalArgumentException(BASE_URL_KEY + " must not contain credentials.");
		}
		if (uri.getRawQuery() != null || uri.getRawFragment() != null) {
			throw new IllegalArgumentException(BASE_URL_KEY + " must not contain a query string or fragment.");
		}
	}

	private static String optionalText(Properties smssProp, String key) {
		String value = smssProp.getProperty(key);
		if (value == null || value.isBlank()) {
			return null;
		}
		return value.trim();
	}

	private static String requiredText(Properties smssProp, String key) {
		String value = optionalText(smssProp, key);
		if (value == null) {
			throw new IllegalArgumentException("Must provide " + key + ".");
		}
		return value;
	}
}
