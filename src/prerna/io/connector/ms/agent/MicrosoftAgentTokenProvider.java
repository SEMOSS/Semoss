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
package prerna.io.connector.ms.agent;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.KeyFactory;
import java.security.Signature;
import java.security.interfaces.RSAPrivateKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.security.HttpHelperUtility;
import prerna.util.SocialPropertiesUtil;
import prerna.util.ValueUtils;

/**
 * Gets Microsoft Graph tokens for a {@link MicrosoftAgentProfile} through its
 * agent identity blueprint, as Microsoft Entra Agent ID describes.
 *
 * <p>
 * Every flow starts with the blueprint getting an exchange token, T1, for its
 * agent identity: {@code client_credentials} for
 * {@code api://AzureADTokenExchange/.default} with {@code fmi_path} naming the
 * agent identity, signed with the blueprint's own credential (a client secret,
 * a certificate, or a managed identity federated with the blueprint). The agent
 * identity then sends T1 as its {@code client_assertion}:
 * </p>
 * <ul>
 * <li>autonomous: {@code client_credentials} for Graph;</li>
 * <li>agent user: {@code client_credentials} for another exchange token, T2,
 * then {@code user_fic} with T2 as the user's federated credential and the
 * agent user as {@code username} or {@code user_id};</li>
 * <li>on behalf of: the {@code jwt-bearer} grant, with
 * {@code requested_token_use=on_behalf_of} and, as the assertion, a token for
 * the signed in user whose audience is the blueprint. SEMOSS gets that token by
 * redeeming the user's Microsoft refresh token for the profile's
 * {@code obo_user_scope}, which the SEMOSS app registration has to be allowed to
 * ask for.</li>
 * </ul>
 *
 * <p>
 * Tokens are cached in this JVM until two minutes before they expire: per
 * profile, and per user too for the on-behalf-of flow.
 * </p>
 */
public class MicrosoftAgentTokenProvider {

	private static final Logger classLogger = LogManager.getLogger(MicrosoftAgentTokenProvider.class);

	static final String EXCHANGE_SCOPE = "api://AzureADTokenExchange/.default";
	static final String EXCHANGE_RESOURCE = "api://AzureADTokenExchange";
	static final String JWT_BEARER_ASSERTION = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";
	static final String JWT_BEARER_GRANT = "urn:ietf:params:oauth:grant-type:jwt-bearer";
	static final long EXPIRY_MARGIN_MILLIS = 120_000L;
	static final long MIN_CACHE_MILLIS = 30_000L;
	private static final String IMDS = "http://169.254.169.254/metadata/identity/oauth2/token";
	private static final String MS_LOGIN_BASE = "https://login.microsoftonline.com/";
	private static final Gson GSON = new Gson();

	/** Posts a form to a token endpoint. */
	@FunctionalInterface
	public interface TokenEndpoint {
		/**
		 * @return the token, or null when the endpoint refused
		 */
		AccessToken post(String url, Map<String, String> form);
	}

	/** Reads a managed identity token endpoint. */
	@FunctionalInterface
	public interface MetadataEndpoint {
		/**
		 * @return the response body
		 */
		String get(String url, Map<String, String> headers) throws Exception;
	}

	private static final MicrosoftAgentTokenProvider INSTANCE = new MicrosoftAgentTokenProvider(
			(url, form) -> HttpHelperUtility.getAccessToken(url, form, true, true),
			(url, headers) -> HttpHelperUtility.getRequest(url, headers, null, null, null),
			key -> SocialPropertiesUtil.getInstance().getProperty(key), System::getenv);

	private final TokenEndpoint tokens;
	private final MetadataEndpoint metadata;
	private final Function<String, String> settings;
	private final Function<String, String> environment;
	private final Map<String, Cached> cache = new ConcurrentHashMap<>();

	private record Cached(String token, long usableUntil) {
	}

	/**
	 * @param tokens      posts to Entra's token endpoint
	 * @param metadata    reads the managed identity endpoint
	 * @param settings    {@code social.properties}, for the SEMOSS Microsoft
	 *                    login the on-behalf-of flow redeems
	 * @param environment the process environment, for App Service's managed
	 *                    identity endpoint
	 */
	public MicrosoftAgentTokenProvider(TokenEndpoint tokens, MetadataEndpoint metadata,
			Function<String, String> settings, Function<String, String> environment) {
		this.tokens = tokens;
		this.metadata = metadata;
		this.settings = settings;
		this.environment = environment;
	}

	/** @return the provider the reactors share */
	public static MicrosoftAgentTokenProvider getInstance() {
		return INSTANCE;
	}

	/**
	 * A Graph token for a profile, from the cache when one is still good.
	 *
	 * @param profile the profile
	 * @param user    the SEMOSS user; its Microsoft login is used by the
	 *                on-behalf-of flow only
	 * @return the Graph access token
	 * @throws IllegalStateException when Entra refuses a step
	 */
	public String getGraphToken(MicrosoftAgentProfile profile, User user) {
		String key = graphKey(profile, user);
		Cached hit = this.cache.get(key);
		if (hit != null && System.currentTimeMillis() < hit.usableUntil()) {
			return hit.token();
		}
		String token;
		switch (profile.getFlow()) {
		case AUTONOMOUS:
			token = agentClientCredentials(profile, profile.getGraphScope(), "Graph token");
			break;
		case AGENT_USER:
			token = agentUserToken(profile);
			break;
		case OBO:
			token = onBehalfOfToken(profile, user, key);
			break;
		default:
			throw new IllegalStateException("Unknown flow " + profile.getFlow());
		}
		return token;
	}

	/**
	 * Drops a profile's cached Graph token, so the next call asks Entra again.
	 *
	 * @param profile the profile
	 * @param user    the user, for the on-behalf-of flow
	 */
	public void invalidate(MicrosoftAgentProfile profile, User user) {
		this.cache.remove(graphKey(profile, user));
		this.cache.remove(exchangeKey(profile));
	}

	/** Drops every cached token. */
	public void clear() {
		this.cache.clear();
	}

	// ------------------------------------------------------------------
	// the flows
	// ------------------------------------------------------------------

	private String agentClientCredentials(MicrosoftAgentProfile profile, String scope, String step) {
		Map<String, String> form = agentForm(profile, scope);
		form.put("grant_type", "client_credentials");
		AccessToken token = request(profile, form, step);
		if (!EXCHANGE_SCOPE.equals(scope)) {
			remember(graphKeyFor(profile, null), token);
		}
		return token.getAccess_token();
	}

	private String agentUserToken(MicrosoftAgentProfile profile) {
		// T2: the agent identity's own exchange token, which stands in for the agent
		// user's credential
		Map<String, String> t2Form = agentForm(profile, EXCHANGE_SCOPE);
		t2Form.put("grant_type", "client_credentials");
		String t2 = request(profile, t2Form, "agent exchange token").getAccess_token();

		Map<String, String> form = agentForm(profile, profile.getGraphScope());
		form.put("grant_type", "user_fic");
		form.put("user_federated_identity_credential", t2);
		String agentUser = profile.getAgentUser();
		form.put(agentUser.contains("@") ? "username" : "user_id", agentUser);
		AccessToken token = request(profile, form, "agent user token");
		remember(graphKeyFor(profile, null), token);
		return token.getAccess_token();
	}

	private String onBehalfOfToken(MicrosoftAgentProfile profile, User user, String key) {
		String assertion = userAssertion(profile, user);
		Map<String, String> form = agentForm(profile, profile.getGraphScope());
		form.put("grant_type", JWT_BEARER_GRANT);
		form.put("assertion", assertion);
		form.put("requested_token_use", "on_behalf_of");
		AccessToken token = request(profile, form, "on-behalf-of token");
		remember(key, token);
		return token.getAccess_token();
	}

	/**
	 * The agent identity's side of every flow: its client id, the scope, and T1 as
	 * its client assertion.
	 */
	private Map<String, String> agentForm(MicrosoftAgentProfile profile, String scope) {
		Map<String, String> form = new LinkedHashMap<>();
		form.put("client_id", profile.getAgentIdentityId());
		form.put("scope", scope);
		form.put("client_assertion_type", JWT_BEARER_ASSERTION);
		form.put("client_assertion", blueprintExchangeToken(profile));
		return form;
	}

	/**
	 * T1: the blueprint's exchange token for its agent identity.
	 */
	String blueprintExchangeToken(MicrosoftAgentProfile profile) {
		String key = exchangeKey(profile);
		Cached hit = this.cache.get(key);
		if (hit != null && System.currentTimeMillis() < hit.usableUntil()) {
			return hit.token();
		}
		Map<String, String> form = new LinkedHashMap<>();
		form.put("client_id", profile.getBlueprintClientId());
		form.put("scope", EXCHANGE_SCOPE);
		form.put("grant_type", "client_credentials");
		form.put("fmi_path", profile.getAgentIdentityId());
		if (profile.getBlueprintSecret() != null) {
			form.put("client_secret", profile.getBlueprintSecret());
		} else {
			form.put("client_assertion_type", JWT_BEARER_ASSERTION);
			form.put("client_assertion", profile.getCertificatePath() != null ? certificateAssertion(profile)
					: managedIdentityAssertion(profile));
		}
		AccessToken token = request(profile, form, "blueprint exchange token");
		remember(key, token);
		return token.getAccess_token();
	}

	/**
	 * A token for the signed in user whose audience is the blueprint, from the
	 * user's Microsoft refresh token.
	 */
	String userAssertion(MicrosoftAgentProfile profile, User user) {
		AccessToken msToken = user == null ? null : user.getAccessToken(AuthProvider.MICROSOFT);
		if (msToken == null || ValueUtils.isBlank(msToken.getRefresh_token())) {
			throw new IllegalStateException("The Microsoft agent identity '" + profile.getName()
					+ "' acts on your behalf, which needs your Microsoft login with offline_access."
					+ " Sign in to Microsoft again.");
		}
		String clientId = firstSetting("ms_client_id", "ms_graphapi_client_id");
		String secret = firstSetting("ms_secret_key", "ms_graphapi_secret_key");
		String tokenUrl = firstSetting("ms_token_url");
		if (tokenUrl == null) {
			String tenant = firstSetting("ms_tenant");
			tokenUrl = tenant == null ? null : MS_LOGIN_BASE + tenant + "/oauth2/v2.0/token";
		}
		if (clientId == null || tokenUrl == null) {
			throw new IllegalStateException(
					"The on-behalf-of flow needs the SEMOSS Microsoft login (ms_client_id and ms_tenant).");
		}
		Map<String, String> form = new LinkedHashMap<>();
		form.put("client_id", clientId);
		form.put("grant_type", "refresh_token");
		form.put("refresh_token", msToken.getRefresh_token());
		form.put("scope", profile.getOboUserScope());
		if (secret != null) {
			form.put("client_secret", secret);
		}
		AccessToken assertion = this.tokens.post(tokenUrl, form);
		if (assertion == null || ValueUtils.isBlank(assertion.getAccess_token())) {
			throw new IllegalStateException("Microsoft would not give a token for " + profile.getOboUserScope()
					+ " to act on your behalf. Check that the SEMOSS app registration may ask for that scope and"
					+ " that it has been consented to, then sign in to Microsoft again.");
		}
		return assertion.getAccess_token();
	}

	// ------------------------------------------------------------------
	// blueprint credentials
	// ------------------------------------------------------------------

	/**
	 * A client assertion signed with the blueprint's certificate: RS256, with the
	 * certificate's SHA-1 thumbprint as {@code x5t}.
	 */
	String certificateAssertion(MicrosoftAgentProfile profile) {
		try {
			RSAPrivateKey key = readPrivateKey(profile.getCertificatePath());
			Base64.Encoder url = Base64.getUrlEncoder().withoutPadding();
			Map<String, Object> header = new LinkedHashMap<>();
			header.put("alg", "RS256");
			header.put("typ", "JWT");
			header.put("x5t", url.encodeToString(hex(profile.getCertificateThumbprint())));
			long now = System.currentTimeMillis() / 1000L;
			Map<String, Object> claims = new LinkedHashMap<>();
			claims.put("aud", profile.tokenEndpoint());
			claims.put("iss", profile.getBlueprintClientId());
			claims.put("sub", profile.getBlueprintClientId());
			claims.put("jti", UUID.randomUUID().toString());
			claims.put("nbf", now);
			claims.put("iat", now);
			claims.put("exp", now + 600);
			String signed = url.encodeToString(GSON.toJson(header).getBytes(StandardCharsets.UTF_8)) + "."
					+ url.encodeToString(GSON.toJson(claims).getBytes(StandardCharsets.UTF_8));
			Signature rsa = Signature.getInstance("SHA256withRSA");
			rsa.initSign(key);
			rsa.update(signed.getBytes(StandardCharsets.US_ASCII));
			return signed + "." + url.encodeToString(rsa.sign());
		} catch (Exception e) {
			throw new IllegalStateException("The certificate of the Microsoft agent profile '" + profile.getName()
					+ "' could not be used: " + e.getMessage(), e);
		}
	}

	static RSAPrivateKey readPrivateKey(String path) throws Exception {
		String pem = new String(Files.readAllBytes(Paths.get(path)), StandardCharsets.US_ASCII);
		int begin = pem.indexOf("-----BEGIN PRIVATE KEY-----");
		int end = pem.indexOf("-----END PRIVATE KEY-----");
		if (begin < 0 || end < begin) {
			throw new IllegalArgumentException("expected an unencrypted PKCS#8 private key (BEGIN PRIVATE KEY)");
		}
		String body = pem.substring(begin + "-----BEGIN PRIVATE KEY-----".length(), end).replaceAll("\\s", "");
		byte[] der = Base64.getDecoder().decode(body);
		return (RSAPrivateKey) KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(der));
	}

	private static byte[] hex(String value) {
		String clean = value.replace(":", "").replace(" ", "").trim();
		if (clean.length() % 2 != 0) {
			throw new IllegalArgumentException("the certificate thumbprint is not hex");
		}
		byte[] out = new byte[clean.length() / 2];
		for (int i = 0; i < out.length; i++) {
			out[i] = (byte) Integer.parseInt(clean.substring(2 * i, 2 * i + 2), 16);
		}
		return out;
	}

	/**
	 * A token from the host's managed identity, for the token exchange audience,
	 * which Entra accepts from a blueprint that federates with that identity.
	 */
	String managedIdentityAssertion(MicrosoftAgentProfile profile) {
		String identity = profile.getManagedIdentity();
		boolean userAssigned = !"system".equalsIgnoreCase(identity);
		String endpoint = this.environment.apply("IDENTITY_ENDPOINT");
		String header = this.environment.apply("IDENTITY_HEADER");
		String url;
		Map<String, String> headers = new HashMap<>();
		if (!ValueUtils.isBlank(endpoint) && !ValueUtils.isBlank(header)) {
			// App Service and Container Apps
			url = endpoint + "?api-version=2019-08-01&resource=" + encode(EXCHANGE_RESOURCE);
			headers.put("X-IDENTITY-HEADER", header);
		} else {
			url = IMDS + "?api-version=2018-02-01&resource=" + encode(EXCHANGE_RESOURCE);
			headers.put("Metadata", "true");
		}
		if (userAssigned) {
			url += "&client_id=" + encode(identity);
		}
		try {
			Map<String, Object> body = GSON.fromJson(this.metadata.get(url, headers),
					new TypeToken<Map<String, Object>>() {
					}.getType());
			Object token = body == null ? null : body.get("access_token");
			if (token == null) {
				throw new IllegalStateException("no access_token in the answer");
			}
			return token.toString();
		} catch (Exception e) {
			throw new IllegalStateException("The managed identity of the Microsoft agent profile '"
					+ profile.getName() + "' gave no token: " + e.getMessage(), e);
		}
	}

	// ------------------------------------------------------------------
	// helpers
	// ------------------------------------------------------------------

	private AccessToken request(MicrosoftAgentProfile profile, Map<String, String> form, String step) {
		AccessToken token = this.tokens.post(profile.tokenEndpoint(), form);
		if (token == null || ValueUtils.isBlank(token.getAccess_token())) {
			classLogger.warn("Entra refused the {} for Microsoft agent profile {}", step, profile.getName());
			throw new IllegalStateException("Microsoft Entra refused the " + step + " for the Microsoft agent identity '"
					+ profile.getName() + "'. Check the profile's blueprint, credential, agent identity and the"
					+ " permissions granted to it; the server log has Entra's answer.");
		}
		return token;
	}

	private void remember(String key, AccessToken token) {
		long expiresInMillis = token.getExpires_in() * 1000L;
		long usable = Math.max(MIN_CACHE_MILLIS, expiresInMillis - EXPIRY_MARGIN_MILLIS);
		this.cache.put(key, new Cached(token.getAccess_token(), System.currentTimeMillis() + usable));
	}

	private String graphKey(MicrosoftAgentProfile profile, User user) {
		return graphKeyFor(profile, profile.getFlow() == MicrosoftAgentProfile.Flow.OBO ? user : null);
	}

	private static String graphKeyFor(MicrosoftAgentProfile profile, User user) {
		String who = "";
		if (user != null) {
			AccessToken primary = user.getPrimaryLoginToken();
			who = primary == null ? String.valueOf(System.identityHashCode(user))
					: primary.getProvider() + ":" + primary.getId();
			// and which Microsoft account, should the user sign in to another
			AccessToken msToken = user.getAccessToken(AuthProvider.MICROSOFT);
			who += "|" + (msToken == null ? "" : msToken.getId());
		}
		return "graph|" + profile.cacheKey() + "|" + who;
	}

	private static String exchangeKey(MicrosoftAgentProfile profile) {
		return "exchange|" + profile.cacheKey();
	}

	private String firstSetting(String... keys) {
		for (String key : keys) {
			String value = this.settings.apply(key);
			if (!ValueUtils.isBlank(value)) {
				return value.trim();
			}
		}
		return null;
	}

	private static String encode(String value) {
		return URLEncoder.encode(value, StandardCharsets.UTF_8);
	}
}
