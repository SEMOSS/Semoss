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

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonParseException;
import com.google.gson.reflect.TypeToken;

import prerna.engine.api.FunctionTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.io.connector.OAuthTokenProvider;
import prerna.security.HttpHelperUtility;
import prerna.security.HttpStatusException;
import prerna.util.Constants;
import prerna.util.ValueUtils;

/**
 * Calls one endpoint of a REST API that is protected with OAuth 2.0. The engine
 * signs in to the API's token endpoint with its own credentials, and sends the
 * token it gets back as the bearer token of the request.
 *
 * <p>
 * The endpoint has the same settings as in {@link RESTFunctionEngine}:
 * {@code URL}, {@code HTTP_METHOD}, {@code HEADERS} and {@code CONTENT_TYPE}.
 * The settings that start with {@code OAUTH_} describe the sign in. The
 * parameters of a call are sent as the query string of a GET or HEAD, and as
 * the body of a POST or PUT.
 * </p>
 */
public class OauthRestFunctionEngine extends AbstractFunctionEngine {

	private static final Logger classLogger = LogManager.getLogger(OauthRestFunctionEngine.class);

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();

	// the endpoint
	private static final String URL_KEY = "URL";
	private static final String HTTP_METHOD_KEY = "HTTP_METHOD";
	private static final String HEADERS_KEY = "HEADERS";
	private static final String CONTENT_TYPE_KEY = "CONTENT_TYPE";

	// the sign in
	private static final String OAUTH_ENDPOINT_KEY = "OAUTH_ENDPOINT";
	private static final String OAUTH_GRANT_TYPE_KEY = "OAUTH_GRANT_TYPE";
	private static final String OAUTH_CLIENT_KEY = "OAUTH_CLIENT";
	private static final String OAUTH_SECRET_KEY = "OAUTH_SECRET";
	private static final String OAUTH_CLIENT_AUTH_KEY = "OAUTH_CLIENT_AUTH";
	private static final String OAUTH_USERNAME_KEY = "OAUTH_USERNAME";
	private static final String OAUTH_PASSWORD_KEY = "OAUTH_PASSWORD";
	private static final String OAUTH_SCOPE_KEY = "OAUTH_SCOPE";
	private static final String OAUTH_PARAMETERS_KEY = "OAUTH_PARAMETERS";

	private static final String GET = "GET";
	private static final String HEAD = "HEAD";
	private static final String POST = "POST";
	private static final String PUT = "PUT";
	private static final List<String> HTTP_METHODS = List.of(GET, HEAD, POST, PUT);

	private static final String JSON_BODY = "json";
	private static final String FORM_BODY = "x-www-form-urlencoded";
	private static final List<String> CONTENT_TYPES = List.of(JSON_BODY, FORM_BODY);

	private static final String CLIENT_CREDENTIALS_GRANT = "client_credentials";
	private static final String PASSWORD_GRANT = "password";
	private static final List<String> GRANT_TYPES = List.of(CLIENT_CREDENTIALS_GRANT, PASSWORD_GRANT);

	// how the client id and secret are sent to the token endpoint: as form fields,
	// or as HTTP Basic credentials
	private static final String CLIENT_SECRET_POST = "client_secret_post";
	private static final String CLIENT_SECRET_BASIC = "client_secret_basic";
	private static final List<String> CLIENT_AUTHS = List.of(CLIENT_SECRET_POST, CLIENT_SECRET_BASIC);

	private String url = null;
	private String httpMethod = null;
	private String contentType = null;
	private Map<String, String> headers = null;
	private OAuthTokenProvider tokenProvider = null;

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);

		this.url = requireSetting(smssProp, URL_KEY);
		this.httpMethod = matchOption(HTTP_METHOD_KEY, requireSetting(smssProp, HTTP_METHOD_KEY), HTTP_METHODS);
		this.contentType = matchOption(CONTENT_TYPE_KEY,
				ValueUtils.defaultIfBlank(smssProp.getProperty(CONTENT_TYPE_KEY), JSON_BODY), CONTENT_TYPES);
		this.headers = readTextMap(smssProp, HEADERS_KEY);
		// the Authorization header carries the access token, so it cannot also be
		// configured
		if (this.headers.keySet().stream().anyMatch(HttpHeaders.AUTHORIZATION::equalsIgnoreCase)) {
			throw new IllegalArgumentException(HEADERS_KEY + " must not include " + HttpHeaders.AUTHORIZATION
					+ ", which is set to the access token");
		}
		this.tokenProvider = createTokenProvider(smssProp);
	}

	/**
	 * Sends the request with a bearer token. A request the API refuses with a 401
	 * is sent once more with a new token, since a token can be revoked before it
	 * expires.
	 *
	 * @param parameterValues the parameters to send
	 * @return the body of the response as text, or the response headers as JSON for
	 *         a HEAD request
	 */
	@Override
	public Object execute(Map<String, Object> parameterValues) {
		if (parameterValues == null) {
			parameterValues = new HashMap<>();
		}
		// the platform adds the insight to the parameters, and it is not one of the
		// values to send
		parameterValues.remove(Constants.INSIGHT);
		validateRequiredParameters(parameterValues);

		String accessToken = this.tokenProvider.getAccessToken();
		try {
			return sendRequest(parameterValues, accessToken);
		} catch (HttpStatusException e) {
			if (e.getStatusCode() != HttpStatus.SC_UNAUTHORIZED) {
				throw e;
			}
			classLogger.warn("Function engine {} got a 401 from {}, sending the request again with a new access token",
					this.engineId, this.url);
			this.tokenProvider.discard(accessToken);
		}
		return sendRequest(parameterValues, this.tokenProvider.getAccessToken());
	}

	/**
	 * Sends the request once.
	 *
	 * @param parameterValues the parameters to send
	 * @param accessToken     the bearer token to send them with
	 * @return the body of the response, or the response headers for a HEAD request
	 * @throws HttpStatusException when the API answers with a status outside 200 to
	 *                             299
	 */
	private String sendRequest(Map<String, Object> parameterValues, String accessToken) {
		Map<String, String> requestHeaders = new HashMap<>(this.headers);
		requestHeaders.put(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken);

		boolean jsonBody = JSON_BODY.equals(this.contentType);
		return switch (this.httpMethod) {
		case GET ->
			HttpHelperUtility.getRequest(HttpHelperUtility.withQueryParameters(this.url, toTextValues(parameterValues)),
					requestHeaders, null, null, null);
		case HEAD -> HttpHelperUtility.headRequest(
				HttpHelperUtility.withQueryParameters(this.url, toTextValues(parameterValues)), requestHeaders, null,
				null, null);
		case POST -> jsonBody
				? HttpHelperUtility.postRequestStringBody(this.url, requestHeaders, GSON.toJson(parameterValues),
						ContentType.APPLICATION_JSON, null, null, null)
				: HttpHelperUtility.postRequestUrlEncodedBody(this.url, requestHeaders, toTextValues(parameterValues),
						null, null, null);
		case PUT -> jsonBody
				? HttpHelperUtility.putRequestStringBody(this.url, requestHeaders, GSON.toJson(parameterValues),
						ContentType.APPLICATION_JSON, null, null, null)
				: HttpHelperUtility.putRequestUrlEncodedBody(this.url, requestHeaders, toTextValues(parameterValues),
						null, null, null);
		default -> throw new IllegalStateException("Unsupported " + HTTP_METHOD_KEY + " " + this.httpMethod);
		};
	}

	/**
	 * Builds the sign in from the settings that start with {@code OAUTH_}.
	 *
	 * @param smssProp the engine's settings
	 * @return the provider of the access tokens
	 */
	private static OAuthTokenProvider createTokenProvider(CaseInsensitiveProperties smssProp) {
		String tokenEndpoint = requireSetting(smssProp, OAUTH_ENDPOINT_KEY);
		String clientId = requireSetting(smssProp, OAUTH_CLIENT_KEY);
		String clientSecret = requireSetting(smssProp, OAUTH_SECRET_KEY);
		String grantType = matchOption(OAUTH_GRANT_TYPE_KEY,
				ValueUtils.defaultIfBlank(smssProp.getProperty(OAUTH_GRANT_TYPE_KEY), CLIENT_CREDENTIALS_GRANT),
				GRANT_TYPES);
		String clientAuth = matchOption(OAUTH_CLIENT_AUTH_KEY,
				ValueUtils.defaultIfBlank(smssProp.getProperty(OAUTH_CLIENT_AUTH_KEY), CLIENT_SECRET_POST),
				CLIENT_AUTHS);

		Map<String, String> tokenHeaders = new HashMap<>();
		tokenHeaders.put(HttpHeaders.ACCEPT, ContentType.APPLICATION_JSON.getMimeType());

		// the provider's own fields, such as audience or resource, go in first so
		// they cannot replace the standard ones
		Map<String, String> form = readTextMap(smssProp, OAUTH_PARAMETERS_KEY);
		form.put("grant_type", grantType);
		String scope = ValueUtils.trimToNull(smssProp.getProperty(OAUTH_SCOPE_KEY));
		if (scope != null) {
			form.put("scope", scope);
		}
		if (PASSWORD_GRANT.equals(grantType)) {
			form.put("username", requireSetting(smssProp, OAUTH_USERNAME_KEY));
			form.put("password", requireSetting(smssProp, OAUTH_PASSWORD_KEY));
		}
		if (CLIENT_SECRET_BASIC.equals(clientAuth)) {
			// OAuth 2.0 form encodes the id and the secret before joining them (RFC
			// 6749, section 2.3.1)
			String credentials = URLEncoder.encode(clientId, StandardCharsets.UTF_8) + ":"
					+ URLEncoder.encode(clientSecret, StandardCharsets.UTF_8);
			tokenHeaders.put(HttpHeaders.AUTHORIZATION,
					"Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
		} else {
			form.put("client_id", clientId);
			form.put("client_secret", clientSecret);
		}
		return new OAuthTokenProvider(tokenEndpoint, tokenHeaders, form);
	}

	/**
	 * Reads a setting the engine cannot open without.
	 *
	 * @param smssProp the engine's settings
	 * @param key      the setting
	 * @return its value, trimmed
	 */
	private static String requireSetting(CaseInsensitiveProperties smssProp, String key) {
		return ValueUtils.requireNonBlank(smssProp.getProperty(key), "Must have key " + key + " in SMSS");
	}

	/**
	 * Finds the option a setting names, in any case.
	 *
	 * @param key     the setting
	 * @param value   its value
	 * @param options the values it can have
	 * @return the option, written as it is in the list
	 */
	private static String matchOption(String key, String value, List<String> options) {
		for (String option : options) {
			if (option.equalsIgnoreCase(value.trim())) {
				return option;
			}
		}
		throw new IllegalArgumentException(key + " must be one of " + options);
	}

	/**
	 * Reads a setting that holds a JSON object of names and text values.
	 *
	 * @param smssProp the engine's settings
	 * @param key      the setting
	 * @return a new map of the names and values that are set, empty when the
	 *         setting is blank
	 */
	private static Map<String, String> readTextMap(CaseInsensitiveProperties smssProp, String key) {
		Map<String, String> values = null;
		try {
			values = GSON.fromJson(ValueUtils.trimToNull(smssProp.getProperty(key)),
					new TypeToken<Map<String, String>>() {
					}.getType());
		} catch (JsonParseException e) {
			throw new IllegalArgumentException(key + " must be a JSON object of names and text values", e);
		}
		Map<String, String> textMap = values == null ? new LinkedHashMap<>() : new LinkedHashMap<>(values);
		textMap.values().removeIf(Objects::isNull);
		return textMap;
	}

	/**
	 * The parameters as text, for a query string or a form body. A parameter with
	 * no value is left out.
	 *
	 * @param parameterValues the parameters of the call
	 * @return the parameters that have a value, as text
	 */
	private static Map<String, String> toTextValues(Map<String, Object> parameterValues) {
		Map<String, String> textValues = new LinkedHashMap<>();
		parameterValues.forEach((name, value) -> {
			if (value != null) {
				textValues.put(name, value.toString());
			}
		});
		return textValues;
	}

	@Override
	public String getCatalogSubType(Properties smssProp) {
		return FunctionTypeEnum.OAUTH_REST.getFunctionName();
	}

	@Override
	public void close() throws IOException {
		// each request closes its own connection, so nothing is left open
	}

}
