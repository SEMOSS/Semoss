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
package prerna.io.connector.ms;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hc.core5.util.Timeout;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonSyntaxException;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.HttpHelperUtility;
import prerna.security.HttpStatusException;
import prerna.util.SocialPropertiesUtil;
import prerna.util.ValueUtils;

/**
 * Trades the signed in user's Microsoft token for a token to another API, with
 * the OAuth 2.0 on-behalf-of flow.
 *
 * <p>
 * The token Microsoft sign-in gives Semoss is for Microsoft Graph, and another
 * API checks that a token was issued for it, so it refuses that one. This sends
 * the user's token to Microsoft's token endpoint as the {@code assertion},
 * together with Semoss's own Microsoft app credentials, and gets back a token for
 * the {@code scope} asked for (for example {@code api://<API app id>/.default}).
 * Semoss's Microsoft settings are used as they are: {@code ms_client_id},
 * {@code ms_secret_key}, and {@code ms_authority}, whose
 * {@code /oauth2/v2.0/token} is the endpoint.
 * </p>
 *
 * <p>
 * Microsoft only accepts the assertion when it was issued <em>for Semoss's own
 * app</em>, and the Graph token a user signs in with was not. So for a signed in
 * user, their refresh token is first used to get a token for Semoss's own API
 * (the scope {@code ms_api_scope}, which is
 * {@code <ms_client_id>/.default} unless set), and that token is the
 * assertion. This needs Semoss's Microsoft app to expose an API the user has
 * consented to, and permission to call the other API. Microsoft's refusal, with
 * its reason, is passed on when either is missing.
 * </p>
 *
 * <p>
 * A token is kept until a minute before it expires, for the user token and scope
 * it was traded for, so a run of calls makes one exchange. Neither token, nor
 * the secret, is ever logged.
 * </p>
 */
public final class MicrosoftOnBehalfOfUtils {

	private static final Logger classLogger = LogManager.getLogger(MicrosoftOnBehalfOfUtils.class);

	private static final String TOKEN_PATH = "/oauth2/v2.0/token";
	private static final String JWT_BEARER_GRANT = "urn:ietf:params:oauth:grant-type:jwt-bearer";

	/** Microsoft answers in seconds, so a minute early is never a token that ran out on the way. */
	private static final long EXPIRY_MARGIN_MILLIS = 60_000L;
	private static final long DEFAULT_LIFETIME_MILLIS = 5 * 60_000L;
	private static final Timeout TIMEOUT = Timeout.ofSeconds(30);
	private static final int MAX_CACHED = 500;
	private static final int MAX_REASON_CHARS = 300;

	private record Cached(String token, long expiresAtMillis) {
	}

	private static final Map<String, Cached> CACHE = new ConcurrentHashMap<>();

	private MicrosoftOnBehalfOfUtils() {
	}

	/**
	 * @param user  the user to act for, who has to be signed in to Microsoft with
	 *              a refresh token ({@code offline_access})
	 * @param scope what the token is for, such as {@code api://<API app id>/.default}
	 * @return a token for that scope, as the user
	 * @throws Exception when the user is not signed in to Microsoft or their
	 *                   sign-in cannot be refreshed, Microsoft's settings are
	 *                   incomplete, or Microsoft refuses an exchange
	 */
	public static String getTokenForUser(User user, String scope) throws Exception {
		// keeps the user's own sign-in fresh, and says to sign in again when it cannot
		MicrosoftLoginUtils.getValidAccessToken(user);
		AccessToken signedIn = user.getAccessToken(AuthProvider.MICROSOFT);
		String refreshToken = signedIn == null ? null : signedIn.getRefresh_token();
		if (ValueUtils.isBlank(refreshToken)) {
			Map<String, Object> details = new HashMap<>();
			details.put("type", AuthProvider.MICROSOFT.getLabel());
			details.put("message", "Please login to your " + AuthProvider.MICROSOFT.getDisplayName() + " account");
			MicrosoftLoginUtils.throwLoginError(details);
		}
		return getToken(getAssertion(refreshToken), scope);
	}

	/**
	 * Package-private on purpose: it adds Semoss's app secret to whatever scope it is
	 * given, so code outside this package, such as an app's reactor, has to come in
	 * through {@link #getTokenForUser}.
	 *
	 * @param microsoftToken the user's Microsoft access token, issued for Semoss's
	 *                       own app
	 * @param scope          what the token is for, such as
	 *                       {@code api://<API app id>/.default}
	 * @return a token for that scope, as the user
	 * @throws SemossPixelException when Microsoft's settings are incomplete or
	 *                              Microsoft refuses the exchange, with its reason
	 */
	static String getToken(String microsoftToken, String scope) {
		if (ValueUtils.isBlank(microsoftToken)) {
			throw new IllegalArgumentException("A Microsoft access token is required to get a token for another API.");
		}
		if (ValueUtils.isBlank(scope)) {
			throw new IllegalArgumentException("A scope is required to get a token for another API.");
		}
		return fetch(microsoftToken, scope.trim(),
				Map.of("grant_type", JWT_BEARER_GRANT, "assertion", microsoftToken, "requested_token_use",
						"on_behalf_of"));
	}

	/**
	 * Gets a token for Semoss's own API from a refresh token, which is what
	 * Microsoft accepts as the assertion of an exchange. The user's own sign-in is
	 * left as it is: this token is only for the exchange.
	 */
	private static String getAssertion(String refreshToken) {
		String apiScope = usable(
				SocialPropertiesUtil.getInstance().getProviderProperty(AuthProvider.MICROSOFT, "api_scope"));
		if (apiScope == null) {
			// the app's own client id names it as a resource, which needs no Application ID URI
			apiScope = credentials().clientId() + "/.default";
		}
		return fetch(refreshToken, apiScope, Map.of("grant_type", "refresh_token", "refresh_token", refreshToken));
	}

	/**
	 * One request to Microsoft's token endpoint, kept for the credential it was
	 * made with: the token kept for {@code credential} and {@code scope} when it
	 * is still good, otherwise a new one from Microsoft, with Semoss's app
	 * credentials and the grant given.
	 */
	private static String fetch(String credential, String scope, Map<String, String> grant) {
		String key = cacheKey(credential, scope);
		long now = System.currentTimeMillis();
		Cached cached = CACHE.get(key);
		if (cached != null && cached.expiresAtMillis() > now) {
			return cached.token();
		}

		Credentials credentials = credentials();
		Map<String, String> form = new LinkedHashMap<>();
		form.put("client_id", credentials.clientId());
		form.put("client_secret", credentials.clientSecret());
		form.putAll(grant);
		form.put("scope", scope);
		String answer;
		try {
			answer = HttpHelperUtility.postRequestUrlEncodedBody(credentials.endpoint(),
					Map.of("Accept", "application/json"), form, null, null, null, TIMEOUT);
		} catch (HttpStatusException e) {
			classLogger.error("Microsoft refused to issue a token for {} with HTTP {}", scope, e.getStatusCode());
			throw new SemossPixelException("Microsoft would not issue a token for " + scope + " (HTTP "
					+ e.getStatusCode() + ")" + reason(e.getMessage()) + ".");
		} catch (IllegalArgumentException e) {
			classLogger.error("Could not reach Microsoft to get a token for {}", scope, e);
			throw new SemossPixelException("Microsoft could not be reached to get a token for " + scope + ".");
		}

		Cached fresh = read(answer, scope, now);
		if (CACHE.size() >= MAX_CACHED) {
			CACHE.values().removeIf(entry -> entry.expiresAtMillis() <= now);
			if (CACHE.size() >= MAX_CACHED) {
				CACHE.clear();
			}
		}
		CACHE.put(key, fresh);
		return fresh.token();
	}

	/** Forgets every token kept, so the next call trades again. */
	static void clearCache() {
		CACHE.clear();
	}

	private record Credentials(String clientId, String clientSecret, String endpoint) {
	}

	/** Semoss's Microsoft app, as the sign-in is set up with it. */
	private static Credentials credentials() {
		SocialPropertiesUtil social = SocialPropertiesUtil.getInstance();
		String clientId = usable(social.getProviderProperty(AuthProvider.MICROSOFT, "client_id"));
		String clientSecret = usable(social.getProviderProperty(AuthProvider.MICROSOFT, "secret_key"));
		String authority = usable(social.getProviderProperty(AuthProvider.MICROSOFT, "authority"));
		if (clientId == null || clientSecret == null || authority == null) {
			throw new SemossPixelException("Microsoft sign-in is not set up to get a token for another API: "
					+ "ms_client_id, ms_secret_key and ms_authority are needed.");
		}
		String endpoint = (authority.endsWith("/") ? authority.substring(0, authority.length() - 1) : authority)
				+ TOKEN_PATH;
		return new Credentials(clientId, clientSecret, endpoint);
	}

	private static Cached read(String answer, String scope, long now) {
		try {
			JsonElement parsed = answer == null || answer.isBlank() ? null : JsonParser.parseString(answer);
			if (parsed != null && parsed.isJsonObject()) {
				JsonObject object = parsed.getAsJsonObject();
				JsonElement token = object.get("access_token");
				if (token != null && token.isJsonPrimitive() && !token.getAsString().isBlank()) {
					long lifetime = DEFAULT_LIFETIME_MILLIS;
					JsonElement seconds = object.get("expires_in");
					if (seconds != null && seconds.isJsonPrimitive()) {
						lifetime = Long.parseLong(seconds.getAsString().trim()) * 1000L;
					}
					return new Cached(token.getAsString(), now + Math.max(0L, lifetime - EXPIRY_MARGIN_MILLIS));
				}
			}
		} catch (JsonSyntaxException | NumberFormatException | IllegalStateException e) {
			// refused below
		}
		throw new SemossPixelException(
				"Microsoft answered the request for a token for " + scope + " with something that could not be read.");
	}

	/**
	 * @param message the failure's message, which ends with Microsoft's answer
	 * @return Microsoft's own reason (such as {@code AADSTS50013 ...}) set off with
	 *         a colon, cut short, or nothing when it gave none
	 */
	static String reason(String message) {
		if (message == null) {
			return "";
		}
		int at = message.indexOf("Response body: ");
		String body = at < 0 ? "" : message.substring(at + "Response body: ".length()).trim();
		String error;
		String description;
		try {
			JsonObject object = JsonParser.parseString(body).getAsJsonObject();
			error = string(object, "error");
			description = string(object, "error_description");
		} catch (JsonSyntaxException | IllegalStateException e) {
			// cut short on its way here, so not whole JSON: take the two fields as far as they go
			error = firstGroup(ERROR_FIELD, body);
			description = firstGroup(DESCRIPTION_FIELD, body).replace("\\r", " ").replace("\\n", " ");
		}
		String text = error.isEmpty() && description.isEmpty() ? body
				: (error.isEmpty() ? "" : error + (description.isEmpty() ? "" : ": ")) + description;
		// Microsoft ends a description with a trace and correlation id, which is not for a reader
		int trace = text.indexOf("Trace ID:");
		if (trace > 0) {
			text = text.substring(0, trace);
		}
		text = text.replaceAll("\\s+", " ").trim();
		if (text.isEmpty()) {
			return "";
		}
		return ": " + (text.length() > MAX_REASON_CHARS ? text.substring(0, MAX_REASON_CHARS) : text);
	}

	private static final Pattern ERROR_FIELD = Pattern.compile("\"error\"\\s*:\\s*\"([^\"]*)\"");
	private static final Pattern DESCRIPTION_FIELD = Pattern.compile("\"error_description\"\\s*:\\s*\"(.*)", Pattern.DOTALL);

	private static String firstGroup(Pattern pattern, String text) {
		Matcher matcher = pattern.matcher(text);
		return matcher.find() ? matcher.group(1) : "";
	}

	private static String string(JsonObject object, String key) {
		JsonElement value = object.get(key);
		return value != null && value.isJsonPrimitive() ? value.getAsString() : "";
	}

	/** @return the setting trimmed, or {@code null} when it is missing, blank or a {@code <PLACEHOLDER>} */
	private static String usable(String value) {
		return value == null || value.isBlank() || value.trim().startsWith("<") ? null : value.trim();
	}

	/** Names a token by a hash of it and the scope, so the token itself is not a map key. */
	private static String cacheKey(String microsoftToken, String scope) {
		try {
			byte[] hash = MessageDigest.getInstance("SHA-256")
					.digest((microsoftToken + "|" + scope).getBytes(StandardCharsets.UTF_8));
			return HexFormat.of().formatHex(hash);
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException("SHA-256 is not available", e);
		}
	}
}
