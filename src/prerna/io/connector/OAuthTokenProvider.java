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
package prerna.io.connector;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.util.Timeout;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.google.gson.reflect.TypeToken;

import prerna.security.HttpHelperUtility;
import prerna.security.SecretRedactor;
import prerna.util.ValueUtils;

/**
 * Gets bearer tokens from an OAuth 2.0 token endpoint and reuses each one until
 * it is about to expire. It is for grants that need no person present, such as
 * client credentials and password, where a new token is the same request sent
 * again.
 *
 * <p>
 * When the token endpoint returns a refresh token with the access token, the
 * next access token is requested with it. If that request fails, the original
 * request is sent instead, so a refresh token that expired or was revoked does
 * not fail the call.
 * </p>
 *
 * <p>
 * An instance belongs to one set of credentials and is safe to share between
 * threads. Calls that need a new token at the same time wait for one request.
 * </p>
 */
public class OAuthTokenProvider {

	private static final Logger classLogger = LogManager.getLogger(OAuthTokenProvider.class);

	private static final Gson GSON = new Gson();

	private static final ContentType FORM_CONTENT_TYPE = ContentType.APPLICATION_FORM_URLENCODED
			.withCharset(StandardCharsets.UTF_8);

	/**
	 * How long the token endpoint may stay silent. Every call that needs a token
	 * waits for the same request, so it cannot wait without a limit.
	 */
	private static final Timeout REQUEST_TIMEOUT = Timeout.ofSeconds(30);

	/**
	 * How long before its expiry a token is replaced when the caller does not say,
	 * so that it is still valid when the request it is sent with arrives.
	 */
	static final Duration DEFAULT_EXPIRY_BUFFER = Duration.ofSeconds(30);

	/**
	 * How long a token is reused when the response does not say when it expires.
	 */
	static final long DEFAULT_LIFETIME_SECONDS = 300;

	/**
	 * The name of the refresh token in a response, of its field in a request, and
	 * of the grant that uses it.
	 */
	private static final String REFRESH_TOKEN = "refresh_token";

	/**
	 * The fields a request with a refresh token leaves out: the refresh token
	 * stands in for the account, and without a scope the new token keeps the one it
	 * had (RFC 6749, section 6).
	 */
	private static final Set<String> FIELDS_NOT_REFRESHED = Set.of("username", "password", "scope");

	private final String tokenEndpoint;
	private final Map<String, String> headers;
	private final Map<String, String> form;
	private final Duration expiryBuffer;
	private final Clock clock;

	private String accessToken = null;
	private Instant renewAt = null;
	private String refreshToken = null;

	/**
	 * A provider for one set of credentials, whose tokens are replaced 30 seconds
	 * before they expire.
	 *
	 * @param tokenEndpoint the URL tokens are requested from
	 * @param headers       the headers of the token request, such as the HTTP Basic
	 *                      credentials of the client; empty for none
	 * @param form          the form fields of the token request, such as
	 *                      {@code grant_type} and {@code scope}
	 */
	public OAuthTokenProvider(String tokenEndpoint, Map<String, String> headers, Map<String, String> form) {
		this(tokenEndpoint, headers, form, DEFAULT_EXPIRY_BUFFER);
	}

	/**
	 * A provider for one set of credentials, for callers that keep using a token
	 * for a while after they ask for it, such as for an upload sent in parts.
	 *
	 * @param tokenEndpoint the URL tokens are requested from
	 * @param headers       the headers of the token request; empty for none
	 * @param form          the form fields of the token request
	 * @param expiryBuffer  how long before its expiry a token is replaced. A token
	 *                      that lives less than twice as long is used for half its
	 *                      life.
	 */
	public OAuthTokenProvider(String tokenEndpoint, Map<String, String> headers, Map<String, String> form,
			Duration expiryBuffer) {
		this(tokenEndpoint, headers, form, expiryBuffer, Clock.systemUTC());
	}

	/**
	 * A provider that reads the time from the clock given.
	 *
	 * @param tokenEndpoint the URL tokens are requested from
	 * @param headers       the headers of the token request
	 * @param form          the form fields of the token request
	 * @param expiryBuffer  how long before its expiry a token is replaced
	 * @param clock         the clock that decides when a token has to be replaced
	 */
	OAuthTokenProvider(String tokenEndpoint, Map<String, String> headers, Map<String, String> form,
			Duration expiryBuffer, Clock clock) {
		this.tokenEndpoint = tokenEndpoint;
		this.headers = Map.copyOf(headers);
		this.form = Map.copyOf(form);
		this.expiryBuffer = expiryBuffer;
		this.clock = clock;
	}

	/**
	 * A token that can be sent now: the one in hand, or a new one when there is
	 * none or it is about to expire.
	 *
	 * @return the access token
	 * @throws IllegalArgumentException when the token endpoint cannot be reached,
	 *                                  refuses the credentials, or returns no token
	 */
	public synchronized String getAccessToken() {
		if (this.accessToken == null || !this.clock.instant().isBefore(this.renewAt)) {
			requestAccessToken();
		}
		return this.accessToken;
	}

	/**
	 * Drops a token the API refused, so the next call signs in again. A token
	 * another call has already replaced is left alone.
	 *
	 * @param refusedToken the token the refused request was sent with
	 */
	public synchronized void discard(String refusedToken) {
		if (refusedToken != null && refusedToken.equals(this.accessToken)) {
			discard();
		}
	}

	/**
	 * Drops the token in hand, whichever it is, so the next call signs in again.
	 * This is for when what a new token would carry may have changed, such as the
	 * permissions of the account. The refresh token is dropped with it, since it
	 * continues the same sign in.
	 */
	public synchronized void discard() {
		this.accessToken = null;
		this.refreshToken = null;
	}

	/**
	 * Requests a new token and keeps it with the time it has to be replaced.
	 */
	private void requestAccessToken() {
		// the lifetime counts from before the request, so time spent waiting for the
		// response shortens it
		Instant requestedAt = this.clock.instant();
		Map<String, Object> response = this.refreshToken == null ? null : refresh();
		if (response == null) {
			response = requestToken(this.form);
		}

		// a response without a refresh token leaves the one in hand in use
		String newRefreshToken = ValueUtils.trimToNull(response.get(REFRESH_TOKEN));
		if (newRefreshToken != null) {
			this.refreshToken = newRefreshToken;
		}

		Long expiresIn = ValueUtils.toPositiveLongOrNull(response.get("expires_in"));
		long lifetime = expiresIn == null ? DEFAULT_LIFETIME_SECONDS : expiresIn;
		// a token that lives less than twice the buffer is used for half its life
		long usableSeconds = lifetime - Math.min(this.expiryBuffer.toSeconds(), lifetime / 2);
		this.accessToken = accessTokenOf(response);
		this.renewAt = requestedAt.plusSeconds(usableSeconds);
		classLogger.info("Got a new access token from {}, used for {} seconds", this.tokenEndpoint, usableSeconds);
	}

	/**
	 * Requests a new token with the refresh token in hand. A refresh token that
	 * does not get one is dropped.
	 *
	 * @return the fields of the response, or null when there is no new token
	 */
	private Map<String, Object> refresh() {
		Map<String, String> refreshForm = new HashMap<>(this.form);
		refreshForm.keySet().removeAll(FIELDS_NOT_REFRESHED);
		refreshForm.put("grant_type", REFRESH_TOKEN);
		refreshForm.put(REFRESH_TOKEN, this.refreshToken);
		try {
			return requestToken(refreshForm);
		} catch (IllegalArgumentException e) {
			classLogger.warn("The refresh token did not get a new access token from {}, signing in again",
					this.tokenEndpoint, e);
			this.refreshToken = null;
			return null;
		}
	}

	/**
	 * Sends a token request and checks that it got a token.
	 *
	 * @param tokenForm the form fields of the request
	 * @return the fields of the response, which include an access token
	 * @throws IllegalArgumentException when the token endpoint cannot be reached,
	 *                                  refuses the request, or returns no token
	 */
	private Map<String, Object> requestToken(Map<String, String> tokenForm) {
		Map<String, Object> response = parseResponse(sendTokenRequest(tokenForm));
		if (accessTokenOf(response) != null) {
			return response;
		}
		// some providers report a refusal with a 200 status and an error field
		String reason = ValueUtils.trimToNull(response.get("error_description"));
		if (reason == null) {
			reason = ValueUtils.trimToNull(response.get("error"));
		}
		throw new IllegalArgumentException(
				"The token endpoint " + this.tokenEndpoint + " did not return an access token"
						+ (reason == null ? "" : ": " + SecretRedactor.redactError(reason)));
	}

	/**
	 * Reads the access token of a response.
	 *
	 * @param response the fields of the response
	 * @return the access token, or null when there is none
	 */
	private static String accessTokenOf(Map<String, Object> response) {
		return ValueUtils.trimToNull(response.get("access_token"));
	}

	/**
	 * Sends a form to the token endpoint.
	 *
	 * @param tokenForm the form fields to send
	 * @return the body of the response
	 */
	private String sendTokenRequest(Map<String, String> tokenForm) {
		String body = tokenForm.entrySet().stream()
				.map(field -> URLEncoder.encode(field.getKey(), StandardCharsets.UTF_8) + "="
						+ URLEncoder.encode(field.getValue(), StandardCharsets.UTF_8))
				.collect(Collectors.joining("&"));
		try {
			// the system client checks the server's certificate before it sends the
			// credentials
			return HttpHelperUtility.postRequestBytesBody(
					HttpHelperUtility.getSystemClient(null, null, null, null, REQUEST_TIMEOUT), this.tokenEndpoint,
					this.headers, body.getBytes(StandardCharsets.UTF_8), FORM_CONTENT_TYPE);
		} catch (IllegalArgumentException e) {
			throw new IllegalArgumentException("Could not get an access token. " + e.getMessage(), e);
		}
	}

	/**
	 * Reads the token endpoint's response as a JSON object.
	 *
	 * @param response the body of the response, or null when it had none
	 * @return the fields of the response, empty when it had no body
	 */
	private Map<String, Object> parseResponse(String response) {
		try {
			Map<String, Object> fields = GSON.fromJson(response, new TypeToken<Map<String, Object>>() {
			}.getType());
			return fields == null ? Map.of() : fields;
		} catch (JsonParseException e) {
			throw new IllegalArgumentException("The token endpoint " + this.tokenEndpoint + " did not return JSON", e);
		}
	}

}
