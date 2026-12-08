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
package prerna.util.runai;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.List;

import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.entity.UrlEncodedFormEntity;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.NameValuePair;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.message.BasicNameValuePair;
import org.apache.hc.core5.net.URIBuilder;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.util.runai.RunaiSettings.TokenApiVersion;

/**
 * Thread-safe OAuth2 Bearer token cache for the NVIDIA Run:ai control plane.
 * Uses {@code POST /api/v2/token} (standard OAuth2 {@code client_credentials}
 * form request) by default, with an optional {@code v1} JSON fallback
 * ({@code POST /api/v1/token}) for older self-hosted control planes.
 */
public final class RunaiTokenProvider {

	/** Refresh tokens this many seconds before their reported expiry. */
	static final long EXPIRY_SKEW_SECONDS = 60;
	/** Fallback TTL when the server omits expires_in. */
	static final long DEFAULT_TTL_SECONDS = 300;

	private final URI baseUrl;
	private final String clientId;
	private final String clientSecret;
	private final TokenApiVersion apiVersion;
	private final CloseableHttpClient http;
	private final Clock clock;

	private volatile CachedToken cached;

	private record CachedToken(String accessToken, Instant expiresAt) {
		boolean isValid(Instant now) {
			return this.accessToken != null && !this.accessToken.isBlank() && this.expiresAt.isAfter(now);
		}
	}

	public RunaiTokenProvider(RunaiSettings.Config config, CloseableHttpClient http, Clock clock) {
		this(config.baseUrl(), config.clientId(), config.clientSecret(), config.tokenApiVersion(), http, clock);
	}

	RunaiTokenProvider(URI baseUrl, String clientId, String clientSecret, TokenApiVersion apiVersion,
			CloseableHttpClient http, Clock clock) {
		this.baseUrl = baseUrl;
		this.clientId = clientId;
		this.clientSecret = clientSecret;
		this.apiVersion = apiVersion == null ? TokenApiVersion.V2 : apiVersion;
		this.http = http;
		this.clock = clock == null ? Clock.systemUTC() : clock;
	}

	/**
	 * Return a valid Bearer token, fetching or refreshing it if missing or near
	 * expiry.
	 */
	public String getAccessToken() {
		Instant now = this.clock.instant();
		CachedToken current = this.cached;
		if (current != null && current.isValid(now)) {
			return current.accessToken();
		}
		synchronized (this) {
			now = this.clock.instant();
			current = this.cached;
			if (current != null && current.isValid(now)) {
				return current.accessToken();
			}
			CachedToken fetched = fetchToken(now);
			this.cached = fetched;
			return fetched.accessToken();
		}
	}

	/**
	 * Invalidate the cached token if it still matches {@code failedToken} (so
	 * concurrent callers do not wipe a freshly refreshed token).
	 */
	public void invalidate(String failedToken) {
		synchronized (this) {
			CachedToken current = this.cached;
			if (current != null && (failedToken == null || failedToken.equals(current.accessToken()))) {
				this.cached = null;
			}
		}
	}

	private CachedToken fetchToken(Instant now) {
		HttpPost request = this.apiVersion == TokenApiVersion.V1 ? buildV1Request() : buildV2Request();
		request.setHeader("Accept", "application/json");
		try {
			JsonObject response = this.http.execute(request, httpResponse -> {
				HttpEntity entity = httpResponse.getEntity();
				String body = entity == null ? "" : EntityUtils.toString(entity, StandardCharsets.UTF_8);
				int code = httpResponse.getCode();
				if (code < 200 || code >= 300) {
					throw RunaiApiException.fromResponse(code, body);
				}
				return parseJsonObject(body);
			});
			String token = this.apiVersion == TokenApiVersion.V1
					? firstNonBlank(RunaiJson.str(response, "accessToken"), RunaiJson.str(response, "access_token"))
					: firstNonBlank(RunaiJson.str(response, "access_token"), RunaiJson.str(response, "accessToken"));
			if (token == null || token.isBlank()) {
				throw new RunaiApiException(200, "Run:ai token response did not include an access token", null);
			}
			Long expiresIn = this.apiVersion == TokenApiVersion.V1
					? firstNonNull(RunaiJson.longVal(response, "expiresIn"), RunaiJson.longVal(response, "expires_in"))
					: firstNonNull(RunaiJson.longVal(response, "expires_in"), RunaiJson.longVal(response, "expiresIn"));
			long ttl = expiresIn == null || expiresIn <= 0 ? DEFAULT_TTL_SECONDS : expiresIn;
			long effectiveTtl = ttl > EXPIRY_SKEW_SECONDS ? ttl - EXPIRY_SKEW_SECONDS : Math.max(1, ttl / 2);
			return new CachedToken(token, now.plusSeconds(effectiveTtl));
		} catch (IOException e) {
			throw new RunaiApiException("Cannot reach Run:ai token endpoint at " + this.baseUrl + ": " + e.getMessage(),
					e);
		}
	}

	private HttpPost buildV2Request() {
		HttpPost post = new HttpPost(tokenUri("api", "v2", "token"));
		List<NameValuePair> form = List.of(new BasicNameValuePair("grant_type", "client_credentials"),
				new BasicNameValuePair("client_id", this.clientId),
				new BasicNameValuePair("client_secret", this.clientSecret));
		post.setEntity(new UrlEncodedFormEntity(form, StandardCharsets.UTF_8));
		return post;
	}

	private HttpPost buildV1Request() {
		HttpPost post = new HttpPost(tokenUri("api", "v1", "token"));
		JsonObject payload = new JsonObject();
		payload.addProperty("grantType", "client_credentials");
		payload.addProperty("clientID", this.clientId);
		payload.addProperty("clientSecret", this.clientSecret);
		post.setEntity(new StringEntity(payload.toString(), ContentType.APPLICATION_JSON));
		return post;
	}

	private URI tokenUri(String... segments) {
		try {
			return new URIBuilder(this.baseUrl).appendPathSegments(segments).build();
		} catch (URISyntaxException e) {
			throw new IllegalArgumentException("Invalid Run:ai base URL " + this.baseUrl, e);
		}
	}

	private static JsonObject parseJsonObject(String body) {
		try {
			JsonElement parsed = JsonParser.parseString(body);
			if (parsed.isJsonObject()) {
				return parsed.getAsJsonObject();
			}
		} catch (RuntimeException e) {
			// handled below
		}
		throw new RunaiApiException(200, "Expected a JSON object from the Run:ai token endpoint", null);
	}

	private static String firstNonBlank(String a, String b) {
		return a != null && !a.isBlank() ? a : (b != null && !b.isBlank() ? b : null);
	}

	private static Long firstNonNull(Long a, Long b) {
		return a != null ? a : b;
	}
}
