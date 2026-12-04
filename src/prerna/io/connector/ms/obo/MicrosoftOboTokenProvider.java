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
package prerna.io.connector.ms.obo;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.interfaces.RSAPrivateKey;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.PSSParameterSpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.LongSupplier;

import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.entity.UrlEncodedFormEntity;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.NameValuePair;
import org.apache.hc.core5.http.message.BasicNameValuePair;
import org.apache.hc.core5.util.Timeout;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.JsonSyntaxException;
import com.google.gson.reflect.TypeToken;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.security.HttpHelperUtility;
import prerna.util.SocialPropertiesUtil;
import prerna.util.ValueUtils;

/**
 * Gets a Microsoft Graph token that a Microsoft Entra agent identity holds on a
 * user's behalf.
 *
 * <ol>
 * <li>The user's assertion: the user's Microsoft refresh token, from their
 * SEMOSS Microsoft login, is redeemed by the SEMOSS app registration
 * ({@code ms_client_id}) for the blueprint's scope
 * ({@code ms_agent_obo_user_scope}). The result is a token for the user whose
 * audience is the blueprint. The refresh token Entra sends back replaces the
 * user's stored one.</li>
 * <li>T1: the blueprint gets an exchange token for its agent identity:
 * {@code client_credentials} for {@code api://AzureADTokenExchange/.default},
 * with {@code fmi_path} naming the agent identity, signed with the blueprint's
 * credential (a client secret, a certificate, or a federated managed
 * identity).</li>
 * <li>The Graph token: the agent identity uses the {@code jwt-bearer} grant with
 * {@code requested_token_use=on_behalf_of}, the user's assertion, and T1 as its
 * client assertion.</li>
 * </ol>
 *
 * <p>
 * T1 is cached per settings and the Graph token per user, in this JVM, until
 * two minutes before they expire. A refusal is logged at warn with Entra's error
 * code, description and correlation id, never with a token.
 * </p>
 */
public class MicrosoftOboTokenProvider {

	private static final Logger classLogger = LogManager.getLogger(MicrosoftOboTokenProvider.class);

	static final String EXCHANGE_SCOPE = "api://AzureADTokenExchange/.default";
	static final String EXCHANGE_RESOURCE = "api://AzureADTokenExchange";
	static final String JWT_BEARER_ASSERTION = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";
	static final String JWT_BEARER_GRANT = "urn:ietf:params:oauth:grant-type:jwt-bearer";
	static final long EXPIRY_MARGIN_MILLIS = 120_000L;
	static final long MIN_CACHE_MILLIS = 30_000L;
	/** Entra's code for a scope the user, or an admin, has not consented to. */
	static final String CONSENT_REQUIRED_CODE = "65001";
	private static final Timeout TIMEOUT = Timeout.ofSeconds(30);
	private static final String IMDS = "http://169.254.169.254/metadata/identity/oauth2/token";
	private static final String MS_LOGIN_BASE = "https://login.microsoftonline.com/";
	private static final String BEGIN_KEY = "-----BEGIN PRIVATE KEY-----";
	private static final String END_KEY = "-----END PRIVATE KEY-----";
	private static final String BEGIN_CERT = "-----BEGIN CERTIFICATE-----";
	private static final String END_CERT = "-----END CERTIFICATE-----";
	private static final Gson GSON = new Gson();

	/** What a token endpoint answered: its status and body, whatever the status. */
	public record TokenReply(int status, String body) {
	}

	/** Posts a form to a token endpoint. */
	@FunctionalInterface
	public interface TokenEndpoint {
		/**
		 * @return the endpoint's answer, a refusal included
		 * @throws IllegalStateException when the endpoint cannot be reached
		 */
		TokenReply post(String url, Map<String, String> form);
	}

	/** Reads a managed identity token endpoint. */
	@FunctionalInterface
	public interface MetadataEndpoint {
		/**
		 * @return the response body
		 */
		String get(String url, Map<String, String> headers) throws Exception;
	}

	private static final MicrosoftOboTokenProvider INSTANCE = new MicrosoftOboTokenProvider(
			MicrosoftOboTokenProvider::postForm,
			(url, headers) -> HttpHelperUtility.getRequest(
					HttpHelperUtility.getSystemClient(null, null, null, null, TIMEOUT), url, headers),
			key -> SocialPropertiesUtil.getInstance().getProperty(key), System::getenv);

	private final TokenEndpoint tokens;
	private final MetadataEndpoint metadata;
	private final Function<String, String> settings;
	private final Function<String, String> environment;
	private final Map<String, Cached> cache = new ConcurrentHashMap<>();
	private LongSupplier clock = System::currentTimeMillis;

	private record Cached(String token, long usableUntil) {
	}

	/**
	 * Why Entra refused a request, read from its error answer.
	 *
	 * @param status        the HTTP status
	 * @param error         the OAuth error, such as {@code invalid_grant}
	 * @param description   the first line of {@code error_description}
	 * @param codes         the {@code AADSTS} numbers, as Entra lists them
	 * @param suberror      Entra's {@code suberror}, such as
	 *                      {@code consent_required}
	 * @param correlationId what Microsoft support asks for
	 */
	record EntraError(int status, String error, String description, List<String> codes, String suberror,
			String correlationId) {

		static EntraError of(TokenReply reply) {
			Map<String, Object> body = json(reply == null ? null : reply.body());
			List<String> codes = new ArrayList<>();
			if (body.get("error_codes") instanceof List<?> list) {
				for (Object code : list) {
					// gson reads numbers as doubles
					codes.add(code instanceof Number n ? String.valueOf(n.longValue()) : String.valueOf(code));
				}
			}
			return new EntraError(reply == null ? 0 : reply.status(), text(body.get("error")),
					firstLine(text(body.get("error_description"))), codes, text(body.get("suberror")),
					text(body.get("correlation_id")));
		}

		/** @return whether the user's consent to a scope is what is missing */
		boolean consentRequired() {
			return "consent_required".equals(this.suberror) || this.codes.contains(CONSENT_REQUIRED_CODE);
		}

		/** @return whether signing in to Microsoft again fixes it */
		boolean needsSignIn() {
			return !consentRequired()
					&& ("invalid_grant".equals(this.error) || "interaction_required".equals(this.error));
		}

		/** @return Entra's reason, for an error message */
		String reason() {
			if (this.description != null) {
				return this.description;
			}
			if (this.error != null) {
				return this.error;
			}
			return this.status == 0 ? "no answer" : "HTTP " + this.status;
		}
	}

	/**
	 * @param tokens      posts to Entra's token endpoint
	 * @param metadata    reads the managed identity endpoint
	 * @param settings    {@code social.properties}, for the SEMOSS Microsoft
	 *                    login whose refresh token is redeemed
	 * @param environment the process environment, for App Service's managed
	 *                    identity endpoint
	 */
	public MicrosoftOboTokenProvider(TokenEndpoint tokens, MetadataEndpoint metadata,
			Function<String, String> settings, Function<String, String> environment) {
		this.tokens = tokens;
		this.metadata = metadata;
		this.settings = settings;
		this.environment = environment;
	}

	/** @return the provider the reactors share */
	public static MicrosoftOboTokenProvider getInstance() {
		return INSTANCE;
	}

	/**
	 * The agent identity's Graph token for a user, from the cache when one is
	 * still good.
	 *
	 * @param obo  the deployment's settings
	 * @param user the signed in user
	 * @return the Graph access token
	 * @throws prerna.sablecc2.om.execptions.SemossPixelException asking the user
	 *                                                            to sign in to
	 *                                                            Microsoft again,
	 *                                                            when their login
	 *                                                            cannot be redeemed
	 * @throws IllegalStateException when Entra refuses a step for another reason
	 */
	public String getGraphToken(MicrosoftOboSettings obo, User user) {
		String key = graphKey(obo, user);
		Cached hit = this.cache.get(key);
		if (hit != null && this.clock.getAsLong() < hit.usableUntil()) {
			return hit.token();
		}
		String assertion = userAssertion(obo, user);
		Map<String, String> form = new LinkedHashMap<>();
		form.put("client_id", obo.getAgentIdentityId());
		form.put("scope", obo.getGraphScope());
		form.put("client_assertion_type", JWT_BEARER_ASSERTION);
		form.put("client_assertion", blueprintExchangeToken(obo));
		form.put("grant_type", JWT_BEARER_GRANT);
		form.put("assertion", assertion);
		form.put("requested_token_use", "on_behalf_of");
		AccessToken token = request(obo, form, "on-behalf-of token");
		// the Microsoft login may have been replaced while Entra answered
		remember(graphKey(obo, user), token);
		return token.getAccess_token();
	}

	/**
	 * Drops a user's cached Graph token and the blueprint's exchange token, so the
	 * next call asks Entra again.
	 *
	 * @param obo  the deployment's settings
	 * @param user the user
	 */
	public void invalidate(MicrosoftOboSettings obo, User user) {
		this.cache.remove(graphKey(obo, user));
		this.cache.remove(exchangeKey(obo));
	}

	/** Drops every cached token. */
	public void clear() {
		this.cache.clear();
	}

	/** @return how many tokens are cached */
	int cached() {
		return this.cache.size();
	}

	/** For tests: the clock the cache reads. */
	void setClock(LongSupplier clock) {
		this.clock = clock;
	}

	/**
	 * T1: the blueprint's exchange token for its agent identity.
	 */
	String blueprintExchangeToken(MicrosoftOboSettings obo) {
		String key = exchangeKey(obo);
		Cached hit = this.cache.get(key);
		if (hit != null && this.clock.getAsLong() < hit.usableUntil()) {
			return hit.token();
		}
		Map<String, String> form = new LinkedHashMap<>();
		form.put("client_id", obo.getBlueprintClientId());
		form.put("scope", EXCHANGE_SCOPE);
		form.put("grant_type", "client_credentials");
		form.put("fmi_path", obo.getAgentIdentityId());
		if (obo.getBlueprintSecret() != null) {
			form.put("client_secret", obo.getBlueprintSecret());
		} else {
			form.put("client_assertion_type", JWT_BEARER_ASSERTION);
			form.put("client_assertion",
					obo.getCertificatePath() != null ? certificateAssertion(obo) : managedIdentityAssertion(obo));
		}
		AccessToken token = request(obo, form, "blueprint exchange token");
		remember(key, token);
		return token.getAccess_token();
	}

	/**
	 * A token for the signed in user whose audience is the blueprint, from the
	 * user's Microsoft refresh token. Entra's new refresh token replaces the
	 * stored one.
	 */
	String userAssertion(MicrosoftOboSettings obo, User user) {
		AccessToken msToken = user == null ? null : user.getAccessToken(AuthProvider.MICROSOFT);
		if (msToken == null || ValueUtils.isBlank(msToken.getRefresh_token())) {
			MicrosoftLoginUtils.throwLoginRequired("Microsoft 365 is reached through an agent acting on your behalf,"
					+ " which needs your Microsoft login with offline_access. Sign in to Microsoft again.");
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
		form.put("scope", obo.getOboUserScope());
		if (secret != null) {
			form.put("client_secret", secret);
		}
		TokenReply reply = this.tokens.post(tokenUrl, form);
		AccessToken assertion = readToken(reply);
		if (assertion == null) {
			EntraError error = EntraError.of(reply);
			logRefusal("user's assertion for " + obo.getOboUserScope(), obo, error);
			if (error.needsSignIn()) {
				// the refresh token expired or was revoked, or the tenant wants the user to
				// sign in again (MFA, conditional access)
				MicrosoftLoginUtils.throwLoginRequired("Your Microsoft login can no longer be used by the agent acting"
						+ " on your behalf (" + error.reason() + "). Sign in to Microsoft again.");
			}
			throw new IllegalStateException("Microsoft would not give a token for " + obo.getOboUserScope()
					+ " to act on your behalf: " + error.reason() + ". Check that the SEMOSS app registration may"
					+ " ask for that scope and that it has been consented to.");
		}
		String rotated = assertion.getRefresh_token();
		if (!ValueUtils.isBlank(rotated) && !rotated.equals(msToken.getRefresh_token())) {
			// Entra rotates refresh tokens; keep the newest, so the user's login lasts as
			// long as they keep using it
			msToken.setRefresh_token(rotated);
		}
		return assertion.getAccess_token();
	}

	// ------------------------------------------------------------------
	// blueprint credentials
	// ------------------------------------------------------------------

	/**
	 * A client assertion signed with the blueprint's certificate. With the
	 * certificate in the PEM file beside the key: PS256, with the certificate's
	 * SHA-256 thumbprint as {@code x5t#S256}, which Entra prefers. With the key
	 * alone: RS256, with the configured SHA-1 thumbprint as {@code x5t}.
	 */
	String certificateAssertion(MicrosoftOboSettings obo) {
		try {
			String pem = Files.readString(Paths.get(obo.getCertificatePath()), StandardCharsets.US_ASCII);
			RSAPrivateKey key = readPrivateKey(pem);
			X509Certificate certificate = readCertificate(pem);
			Base64.Encoder url = Base64.getUrlEncoder().withoutPadding();
			Map<String, Object> header = new LinkedHashMap<>();
			Signature signer;
			if (certificate != null) {
				byte[] sha1 = MessageDigest.getInstance("SHA-1").digest(certificate.getEncoded());
				if (!MessageDigest.isEqual(sha1, hex(obo.getCertificateThumbprint()))) {
					throw new IllegalArgumentException("ms_agent_blueprint_certificate_thumbprint is not the SHA-1"
							+ " thumbprint of the certificate in the PEM file, which is "
							+ HexFormat.of().withUpperCase().formatHex(sha1));
				}
				header.put("alg", "PS256");
				header.put("typ", "JWT");
				header.put("x5t#S256",
						url.encodeToString(MessageDigest.getInstance("SHA-256").digest(certificate.getEncoded())));
				signer = Signature.getInstance("RSASSA-PSS");
				signer.setParameter(new PSSParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, 32, 1));
			} else {
				header.put("alg", "RS256");
				header.put("typ", "JWT");
				header.put("x5t", url.encodeToString(hex(obo.getCertificateThumbprint())));
				signer = Signature.getInstance("SHA256withRSA");
			}
			long now = System.currentTimeMillis() / 1000L;
			Map<String, Object> claims = new LinkedHashMap<>();
			claims.put("aud", obo.tokenEndpoint());
			claims.put("iss", obo.getBlueprintClientId());
			claims.put("sub", obo.getBlueprintClientId());
			claims.put("jti", UUID.randomUUID().toString());
			claims.put("nbf", now);
			claims.put("iat", now);
			claims.put("exp", now + 600);
			String signed = url.encodeToString(GSON.toJson(header).getBytes(StandardCharsets.UTF_8)) + "."
					+ url.encodeToString(GSON.toJson(claims).getBytes(StandardCharsets.UTF_8));
			signer.initSign(key);
			signer.update(signed.getBytes(StandardCharsets.US_ASCII));
			return signed + "." + url.encodeToString(signer.sign());
		} catch (Exception e) {
			throw new IllegalStateException("The agent blueprint's certificate could not be used: " + e.getMessage(),
					e);
		}
	}

	static RSAPrivateKey readPrivateKey(String pem) throws Exception {
		byte[] der = pemBlock(pem, BEGIN_KEY, END_KEY);
		if (der == null) {
			throw new IllegalArgumentException("expected an unencrypted PKCS#8 private key (BEGIN PRIVATE KEY)");
		}
		return (RSAPrivateKey) KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(der));
	}

	/** @return the first certificate in the PEM text, or null when it has none */
	static X509Certificate readCertificate(String pem) throws Exception {
		byte[] der = pemBlock(pem, BEGIN_CERT, END_CERT);
		if (der == null) {
			return null;
		}
		return (X509Certificate) CertificateFactory.getInstance("X.509")
				.generateCertificate(new ByteArrayInputStream(der));
	}

	private static byte[] pemBlock(String pem, String begin, String end) {
		int from = pem.indexOf(begin);
		int to = from < 0 ? -1 : pem.indexOf(end, from);
		if (from < 0 || to < 0) {
			return null;
		}
		return Base64.getDecoder().decode(pem.substring(from + begin.length(), to).replaceAll("\\s", ""));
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
	String managedIdentityAssertion(MicrosoftOboSettings obo) {
		String identity = obo.getManagedIdentity();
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
			Object token = json(this.metadata.get(url, headers)).get("access_token");
			if (token == null) {
				throw new IllegalStateException("no access_token in the answer");
			}
			return token.toString();
		} catch (Exception e) {
			throw new IllegalStateException("The managed identity gave no token for the agent blueprint: "
					+ e.getMessage(), e);
		}
	}

	// ------------------------------------------------------------------
	// talking to Entra
	// ------------------------------------------------------------------

	/**
	 * Posts a form to a token endpoint and answers with whatever came back. Uses
	 * the system client, which checks Entra's certificate, and logs neither the
	 * form nor the answer.
	 */
	static TokenReply postForm(String url, Map<String, String> form) {
		HttpPost post = new HttpPost(url);
		List<NameValuePair> params = new ArrayList<>();
		form.forEach((name, value) -> params.add(new BasicNameValuePair(name, value)));
		post.setEntity(new UrlEncodedFormEntity(params, StandardCharsets.UTF_8));
		try (CloseableHttpClient client = HttpHelperUtility.getSystemClient(null, null, null, null, TIMEOUT)) {
			return client.execute(post, response -> {
				HttpEntity entity = response.getEntity();
				String body = null;
				if (entity != null) {
					try (InputStream in = entity.getContent()) {
						body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
					}
				}
				return new TokenReply(response.getCode(), body);
			});
		} catch (IOException e) {
			throw new IllegalStateException("Microsoft Entra could not be reached at " + url + ": " + e.getMessage(),
					e);
		}
	}

	/** @return the token in a successful answer, else null */
	static AccessToken readToken(TokenReply reply) {
		if (reply == null || reply.status() != 200) {
			return null;
		}
		Map<String, Object> body = json(reply.body());
		String access = text(body.get("access_token"));
		if (access == null) {
			return null;
		}
		AccessToken token = new AccessToken();
		token.setAccess_token(access);
		Object expiresIn = body.get("expires_in");
		if (expiresIn instanceof Number n) {
			token.setExpires_in(n.intValue());
		} else if (expiresIn != null) {
			try {
				token.setExpires_in(Integer.parseInt(expiresIn.toString().trim()));
			} catch (NumberFormatException e) {
				// left at 0, which caches it for the shortest time
			}
		}
		token.setRefresh_token(text(body.get("refresh_token")));
		return token;
	}

	private AccessToken request(MicrosoftOboSettings obo, Map<String, String> form, String step) {
		TokenReply reply = this.tokens.post(obo.tokenEndpoint(), form);
		AccessToken token = readToken(reply);
		if (token == null) {
			EntraError error = EntraError.of(reply);
			logRefusal(step, obo, error);
			throw new IllegalStateException("Microsoft Entra refused the " + step + " for the Microsoft agent identity: "
					+ error.reason() + ". Check the ms_agent_* settings (blueprint, credential, agent identity) and"
					+ " the permissions granted to the agent identity."
					+ (error.correlationId() == null ? "" : " Correlation id: " + error.correlationId() + "."));
		}
		return token;
	}

	private static void logRefusal(String step, MicrosoftOboSettings obo, EntraError error) {
		classLogger.warn("Entra refused the {} for agent identity {}: status {}, error {}, codes {}, suberror {},"
				+ " correlation id {}: {}", step, obo.getAgentIdentityId(), error.status(), error.error(),
				error.codes(), error.suberror(), error.correlationId(), error.description());
	}

	private void remember(String key, AccessToken token) {
		long now = this.clock.getAsLong();
		// drop what has run out, so the cache holds only the users using it now
		this.cache.values().removeIf(cached -> now >= cached.usableUntil());
		long expiresInMillis = token.getExpires_in() * 1000L;
		long usable = Math.max(MIN_CACHE_MILLIS, expiresInMillis - EXPIRY_MARGIN_MILLIS);
		this.cache.put(key, new Cached(token.getAccess_token(), now + usable));
	}

	private static String graphKey(MicrosoftOboSettings obo, User user) {
		AccessToken primary = user == null ? null : user.getPrimaryLoginToken();
		String who = primary == null ? String.valueOf(System.identityHashCode(user))
				: primary.getProvider() + ":" + primary.getId();
		// and which Microsoft account, should the user sign in to another
		AccessToken msToken = user == null ? null : user.getAccessToken(AuthProvider.MICROSOFT);
		return "graph|" + obo.cacheKey() + "|" + who + "|" + (msToken == null ? "" : msToken.getId());
	}

	private static String exchangeKey(MicrosoftOboSettings obo) {
		return "exchange|" + obo.cacheKey();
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

	private static Map<String, Object> json(String body) {
		if (ValueUtils.isBlank(body)) {
			return Map.of();
		}
		try {
			Map<String, Object> map = GSON.fromJson(body, new TypeToken<Map<String, Object>>() {
			}.getType());
			return map == null ? Map.of() : map;
		} catch (JsonSyntaxException e) {
			return Map.of();
		}
	}

	private static String text(Object value) {
		return value == null || ValueUtils.isBlank(value.toString()) ? null : value.toString();
	}

	private static String firstLine(String value) {
		if (value == null) {
			return null;
		}
		// Entra puts the trace and correlation ids and a timestamp on lines of their own
		int end = value.indexOf('\n');
		String line = (end < 0 ? value : value.substring(0, end)).trim();
		int trace = line.toLowerCase(Locale.ROOT).indexOf(" trace id:");
		return trace < 0 ? line : line.substring(0, trace).trim();
	}

	private static String encode(String value) {
		return URLEncoder.encode(value, StandardCharsets.UTF_8);
	}
}
