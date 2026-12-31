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

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.PublicKey;
import java.security.Signature;
import java.security.cert.X509Certificate;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.PSSParameterSpec;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/**
 * A stand-in for the parts of Microsoft the on-behalf-of flow talks to, served
 * over plain HTTP on the loopback address, so the flow can be run for real
 * without a tenant.
 *
 * <ul>
 * <li>Entra's token endpoint, {@code /<tenant>/oauth2/v2.0/token}, with the
 * three grants the flow uses: the SEMOSS app redeeming a user's refresh token
 * for the blueprint's scope; the blueprint's {@code client_credentials} for the
 * token exchange audience, with {@code fmi_path} naming its agent identity and
 * signed with a client secret, a certificate (RS256 with {@code x5t}, or PS256
 * with {@code x5t#S256}) or a managed identity's token; and the agent
 * identity's {@code jwt-bearer} on-behalf-of grant.</li>
 * <li>App Service's managed identity endpoint, {@code /msi/token}.</li>
 * <li>A slice of Graph: {@code /v1.0/me} and {@code /v1.0/me/messages}, which
 * answer only to the agent's Graph tokens.</li>
 * </ul>
 *
 * <p>
 * Tokens are opaque random strings the mock remembers, not signed JWTs: the
 * flow never reads a token, it only passes it on. Refusals look like Entra's
 * and Graph's: the OAuth error, {@code AADSTS} codes, a suberror, and a
 * description followed by trace and correlation id lines. Where a refusal has
 * no real {@code AADSTS} code the description starts with {@code Mock Entra:}.
 * </p>
 *
 * <p>
 * The Graph helpers in SEMOSS call {@code https://graph.microsoft.com} directly,
 * so the mock's Graph is for tests that call it themselves with the agent's
 * token; it cannot stand behind the Microsoft reactors.
 * </p>
 */
final class MockMicrosoft implements AutoCloseable {

	static final String TENANT = "contoso.onmicrosoft.com";
	static final String SEMOSS_APP = "33333333-3333-3333-3333-333333333333";
	static final String SEMOSS_SECRET = "semoss-secret";
	static final String BLUEPRINT = OboFixtures.BLUEPRINT;
	static final String BLUEPRINT_SECRET = "blueprint-secret";
	static final String AGENT = OboFixtures.AGENT;
	static final String IDENTITY_HEADER = "mock-identity-header";
	static final String EXCHANGE_AUDIENCE = "api://AzureADTokenExchange";
	static final String GRAPH_DEFAULT = "https://graph.microsoft.com/.default";
	static final long TOKEN_SECONDS = 3600;

	/** What a token the mock issued stands for. */
	enum Kind {
		/** a user's token whose audience is the blueprint */
		USER_ASSERTION,
		/** T1: the blueprint's exchange token for its agent identity */
		EXCHANGE,
		/** a managed identity's token for the exchange audience */
		MANAGED_IDENTITY,
		/** the agent identity's Graph token for a user */
		GRAPH
	}

	record Issued(Kind kind, String token, String appId, String user, Set<String> scopes, long expiresAt) {
	}

	/** One user the mock knows, and the refresh tokens their login holds. */
	record MockUser(String id, String email, String displayName) {
	}

	/** A request to the token endpoint, as it was posted. */
	record TokenRequest(String path, Map<String, String> form) {
		String grant() {
			return this.form.get("grant_type");
		}
	}

	/** A request to Graph, and whose token it carried. */
	record GraphRequest(String path, int status, String appId, String user) {
	}

	private static final Gson GSON = new Gson();

	private final HttpServer server;
	private final String baseUrl;
	private final Map<String, Issued> issued = new ConcurrentHashMap<>();
	private final Map<String, MockUser> refreshTokens = new ConcurrentHashMap<>();
	private final Set<String> deadRefreshTokens = ConcurrentHashMap.newKeySet();
	private final Map<String, MockUser> users = new ConcurrentHashMap<>();
	private final List<TokenRequest> tokenRequests = Collections.synchronizedList(new ArrayList<>());
	private final List<GraphRequest> graphRequests = Collections.synchronizedList(new ArrayList<>());

	private volatile boolean semossMayAskForBlueprint = true;
	private volatile Set<String> agentGraphScopes = Set.of("User.Read", "Mail.Read");
	private volatile boolean requireMfa;
	private volatile X509Certificate blueprintCertificate;
	private volatile PublicKey blueprintKey;
	private volatile String blueprintKeySha1;
	/** "system", or the client id of the user-assigned identity the blueprint federates with; null for none. */
	private volatile String federatedIdentity;

	private MockMicrosoft() throws IOException {
		this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		this.baseUrl = "http://" + InetAddress.getLoopbackAddress().getHostAddress() + ":"
				+ this.server.getAddress().getPort();
		this.server.createContext("/", this::handle);
		this.server.start();
	}

	/** @return a running mock on a free loopback port */
	static MockMicrosoft start() throws IOException {
		return new MockMicrosoft();
	}

	@Override
	public void close() {
		this.server.stop(0);
	}

	// ------------------------------------------------------------------
	// where things are
	// ------------------------------------------------------------------

	/** @return what {@code ms_agent_authority} points at */
	String authority() {
		return this.baseUrl;
	}

	String tokenUrl() {
		return this.baseUrl + "/" + TENANT + "/oauth2/v2.0/token";
	}

	/** @return what App Service puts in {@code IDENTITY_ENDPOINT} */
	String identityEndpoint() {
		return this.baseUrl + "/msi/token";
	}

	String graphUrl() {
		return this.baseUrl + "/v1.0";
	}

	/**
	 * @return social.properties for an obo deployment whose SEMOSS login, blueprint
	 *         and agent identity are all this mock's, with a client secret for the
	 *         blueprint; overrides as key, value pairs, a null value removing the key
	 */
	Map<String, String> settings(String... overrides) {
		Map<String, String> settings = new HashMap<>();
		settings.put("ms_agent_mode", "obo");
		settings.put("ms_tenant", TENANT);
		settings.put("ms_token_url", tokenUrl());
		settings.put("ms_client_id", SEMOSS_APP);
		settings.put("ms_secret_key", SEMOSS_SECRET);
		settings.put("ms_agent_authority", authority());
		settings.put("ms_agent_blueprint_client_id", BLUEPRINT);
		settings.put("ms_agent_blueprint_secret", BLUEPRINT_SECRET);
		settings.put("ms_agent_identity_id", AGENT);
		for (int i = 0; i + 1 < overrides.length; i += 2) {
			if (overrides[i + 1] == null) {
				settings.remove(overrides[i]);
			} else {
				settings.put(overrides[i], overrides[i + 1]);
			}
		}
		return settings;
	}

	/** @return the environment App Service gives a process with a managed identity */
	Map<String, String> appServiceEnvironment() {
		return Map.of("IDENTITY_ENDPOINT", identityEndpoint(), "IDENTITY_HEADER", IDENTITY_HEADER);
	}

	// ------------------------------------------------------------------
	// arranging the tenant
	// ------------------------------------------------------------------

	/**
	 * Signs a user in to the SEMOSS app.
	 *
	 * @return the refresh token their login holds
	 */
	String signIn(String email) {
		MockUser user = this.users.computeIfAbsent(email,
				e -> new MockUser(UUID.randomUUID().toString(), e, e.substring(0, e.indexOf('@'))));
		String refreshToken = "rt-" + UUID.randomUUID();
		this.refreshTokens.put(refreshToken, user);
		return refreshToken;
	}

	/** Expires or revokes a refresh token, as inactivity or a password reset would. */
	void expireRefreshToken(String refreshToken) {
		this.deadRefreshTokens.add(refreshToken);
	}

	/** Revokes every Graph token issued so far; Graph answers 401 to them. */
	void revokeGraphTokens() {
		this.issued.values().removeIf(token -> token.kind() == Kind.GRAPH);
	}

	/** Whether the SEMOSS app may ask for the blueprint's access_as_user scope. */
	void semossMayAskForBlueprint(boolean allowed) {
		this.semossMayAskForBlueprint = allowed;
	}

	/** The delegated Graph permissions granted to the agent identity; none means not consented. */
	void grantAgent(String... scopes) {
		this.agentGraphScopes = Set.of(scopes);
	}

	/** Conditional access wants the user to pass MFA again. */
	void requireMfa(boolean required) {
		this.requireMfa = required;
	}

	/** The certificate registered on the blueprint. */
	void registerBlueprintCertificate(X509Certificate certificate) throws Exception {
		this.blueprintCertificate = certificate;
		this.blueprintKey = certificate.getPublicKey();
		this.blueprintKeySha1 = Base64.getUrlEncoder().withoutPadding()
				.encodeToString(MessageDigest.getInstance("SHA-1").digest(certificate.getEncoded()));
	}

	/** The managed identity the blueprint federates with: "system" or a user-assigned client id. */
	void federateWith(String identity) {
		this.federatedIdentity = identity;
	}

	// ------------------------------------------------------------------
	// what happened
	// ------------------------------------------------------------------

	List<TokenRequest> tokenRequests() {
		synchronized (this.tokenRequests) {
			return List.copyOf(this.tokenRequests);
		}
	}

	List<GraphRequest> graphRequests() {
		synchronized (this.graphRequests) {
			return List.copyOf(this.graphRequests);
		}
	}

	/** @return what the mock knows of a token it issued, or null */
	Issued lookup(String token) {
		return this.issued.get(token);
	}

	MockUser user(String email) {
		return this.users.get(email);
	}

	// ------------------------------------------------------------------
	// serving
	// ------------------------------------------------------------------

	private void handle(HttpExchange exchange) throws IOException {
		try (exchange) {
			String path = exchange.getRequestURI().getPath();
			if ("POST".equals(exchange.getRequestMethod()) && path.endsWith("/oauth2/v2.0/token")) {
				token(exchange, path);
			} else if ("GET".equals(exchange.getRequestMethod()) && path.equals("/msi/token")) {
				managedIdentity(exchange);
			} else if ("GET".equals(exchange.getRequestMethod()) && path.startsWith("/v1.0/")) {
				graph(exchange, path.substring("/v1.0".length()));
			} else {
				send(exchange, 404, Map.of("error", "not_found", "error_description", "Mock: no " + path));
			}
		} catch (RuntimeException e) {
			send(exchange, 500, Map.of("error", "server_error", "error_description", "Mock: " + e));
		}
	}

	// ------------------------------------------------------------------
	// Entra's token endpoint
	// ------------------------------------------------------------------

	/** A refusal, which Entra sends as 400, or 401 for a client it cannot authenticate. */
	private static final class Refusal extends RuntimeException {
		private static final long serialVersionUID = 1L;
		final int status;
		final String error;
		final String description;
		final List<Integer> codes;
		final String suberror;

		Refusal(int status, String error, Integer code, String description, String suberror) {
			super(description);
			this.status = status;
			this.error = error;
			this.codes = code == null ? List.of() : List.of(code);
			this.description = code == null ? "Mock Entra: " + description
					: String.format("AADSTS%d: %s", code, description);
			this.suberror = suberror;
		}

		static Refusal of(String error, Integer code, String description) {
			return new Refusal("invalid_client".equals(error) ? 401 : 400, error, code, description, null);
		}
	}

	private void token(HttpExchange exchange, String path) throws IOException {
		Map<String, String> form = readForm(exchange);
		this.tokenRequests.add(new TokenRequest(path, form));
		try {
			String tenant = path.substring(1, path.indexOf("/oauth2/"));
			if (!TENANT.equals(tenant)) {
				throw Refusal.of("invalid_request", 90002, "Tenant '" + tenant + "' not found.");
			}
			String grant = form.getOrDefault("grant_type", "");
			Map<String, Object> answer = switch (grant) {
			case "refresh_token" -> redeemRefreshToken(form);
			case "client_credentials" -> blueprintExchange(form);
			case "urn:ietf:params:oauth:grant-type:jwt-bearer" -> onBehalfOf(form);
			default -> throw Refusal.of("unsupported_grant_type", 70003, "The app requested an unsupported grant"
					+ " type '" + grant + "'.");
			};
			send(exchange, 200, answer);
		} catch (Refusal refusal) {
			String correlation = UUID.randomUUID().toString();
			Map<String, Object> body = new LinkedHashMap<>();
			body.put("error", refusal.error);
			body.put("error_description", refusal.description + "\r\nTrace ID: " + UUID.randomUUID()
					+ "\r\nCorrelation ID: " + correlation + "\r\nTimestamp: " + Instant.now());
			body.put("error_codes", refusal.codes);
			body.put("timestamp", Instant.now().toString());
			body.put("trace_id", UUID.randomUUID().toString());
			body.put("correlation_id", correlation);
			if (refusal.suberror != null) {
				body.put("suberror", refusal.suberror);
			}
			send(exchange, refusal.status, body);
		}
	}

	/** The SEMOSS app redeems a user's refresh token for the blueprint's scope. */
	private Map<String, Object> redeemRefreshToken(Map<String, String> form) {
		requireSemossApp(form);
		String refreshToken = form.get("refresh_token");
		MockUser user = refreshToken == null ? null : this.refreshTokens.get(refreshToken);
		if (user == null) {
			throw Refusal.of("invalid_grant", 9002313, "Invalid request. Request is malformed or invalid.");
		}
		if (this.deadRefreshTokens.contains(refreshToken)) {
			throw Refusal.of("invalid_grant", 70008, "The provided authorization code or refresh token has expired"
					+ " due to inactivity.");
		}
		if (this.requireMfa) {
			throw Refusal.of("interaction_required", 50076, "Due to a configuration change made by your"
					+ " administrator, or because you moved to a new location, you must use multi-factor"
					+ " authentication to access '" + BLUEPRINT + "'.");
		}
		Set<String> scopes = scopes(form.get("scope"));
		String userScope = "api://" + BLUEPRINT + "/access_as_user";
		scopes.remove("offline_access");
		scopes.remove("openid");
		scopes.remove("profile");
		if (!scopes.equals(Set.of(userScope))) {
			throw Refusal.of("invalid_scope", 70011, "The provided request must include a 'scope' input parameter."
					+ " The provided value for the input parameter 'scope' is not valid: " + form.get("scope"));
		}
		if (!this.semossMayAskForBlueprint) {
			throw new Refusal(400, "invalid_grant", 65001, "The user or administrator has not consented to use the"
					+ " application with ID '" + SEMOSS_APP + "'. Send an interactive authorization request for this"
					+ " user and resource.", "consent_required");
		}
		Issued assertion = issue(Kind.USER_ASSERTION, SEMOSS_APP, user.email(), Set.of(userScope));
		String rotated = "rt-" + UUID.randomUUID();
		this.refreshTokens.put(rotated, user);
		Map<String, Object> answer = tokenAnswer(assertion);
		answer.put("refresh_token", rotated);
		return answer;
	}

	/** T1: the blueprint's exchange token for its agent identity. */
	private Map<String, Object> blueprintExchange(Map<String, String> form) {
		if (!BLUEPRINT.equals(form.get("client_id"))) {
			throw Refusal.of("unauthorized_client", 700016, "Application with identifier '" + form.get("client_id")
					+ "' was not found in the directory '" + TENANT + "'.");
		}
		authenticateBlueprint(form);
		if (!(EXCHANGE_AUDIENCE + "/.default").equals(form.get("scope"))) {
			throw Refusal.of("invalid_scope", 70011, "The provided value for the input parameter 'scope' is not"
					+ " valid: " + form.get("scope"));
		}
		if (!AGENT.equals(form.get("fmi_path"))) {
			throw Refusal.of("invalid_request", null, "fmi_path '" + form.get("fmi_path")
					+ "' is not an agent identity of blueprint " + BLUEPRINT + ".");
		}
		return tokenAnswer(issue(Kind.EXCHANGE, BLUEPRINT, AGENT, Set.of()));
	}

	/** The agent identity's Graph token for the user behind the assertion. */
	private Map<String, Object> onBehalfOf(Map<String, String> form) {
		if (!AGENT.equals(form.get("client_id"))) {
			throw Refusal.of("unauthorized_client", 700016, "Application with identifier '" + form.get("client_id")
					+ "' was not found in the directory '" + TENANT + "'.");
		}
		if (!MicrosoftOboTokenProvider.JWT_BEARER_ASSERTION.equals(form.get("client_assertion_type"))) {
			throw Refusal.of("invalid_client", 7000218, "The request body must contain the following parameter:"
					+ " 'client_assertion' or 'client_secret'.");
		}
		Issued exchange = live(form.get("client_assertion"));
		if (exchange == null || exchange.kind() != Kind.EXCHANGE || !AGENT.equals(exchange.user())) {
			throw Refusal.of("invalid_client", 700027, "Client assertion failed signature validation.");
		}
		if (!"on_behalf_of".equals(form.get("requested_token_use"))) {
			throw Refusal.of("invalid_request", 50135, "requested_token_use must be on_behalf_of.");
		}
		Issued assertion = live(form.get("assertion"));
		if (assertion == null || assertion.kind() != Kind.USER_ASSERTION) {
			throw Refusal.of("invalid_grant", 50013, "Assertion failed signature validation.");
		}
		if (!GRAPH_DEFAULT.equals(form.get("scope"))) {
			throw Refusal.of("invalid_scope", 70011, "The provided value for the input parameter 'scope' is not"
					+ " valid: " + form.get("scope"));
		}
		if (this.agentGraphScopes.isEmpty()) {
			throw new Refusal(400, "invalid_grant", 65001, "The user or administrator has not consented to use the"
					+ " application with ID '" + AGENT + "'.", "consent_required");
		}
		return tokenAnswer(issue(Kind.GRAPH, AGENT, assertion.user(), this.agentGraphScopes));
	}

	private void requireSemossApp(Map<String, String> form) {
		if (!SEMOSS_APP.equals(form.get("client_id"))) {
			throw Refusal.of("unauthorized_client", 700016, "Application with identifier '" + form.get("client_id")
					+ "' was not found in the directory '" + TENANT + "'.");
		}
		if (!SEMOSS_SECRET.equals(form.get("client_secret"))) {
			throw Refusal.of("invalid_client", 7000215, "Invalid client secret provided. Ensure the secret being"
					+ " sent in the request is the client secret value, not the client secret ID.");
		}
	}

	/** The blueprint's credential: its secret, a JWT signed with its certificate, or a federated identity's token. */
	private void authenticateBlueprint(Map<String, String> form) {
		if (form.containsKey("client_secret")) {
			if (!BLUEPRINT_SECRET.equals(form.get("client_secret"))) {
				throw Refusal.of("invalid_client", 7000215, "Invalid client secret provided. Ensure the secret being"
						+ " sent in the request is the client secret value, not the client secret ID.");
			}
			return;
		}
		if (!MicrosoftOboTokenProvider.JWT_BEARER_ASSERTION.equals(form.get("client_assertion_type"))
				|| form.get("client_assertion") == null) {
			throw Refusal.of("invalid_client", 7000218, "The request body must contain the following parameter:"
					+ " 'client_assertion' or 'client_secret'.");
		}
		String assertion = form.get("client_assertion");
		Issued federated = live(assertion);
		if (federated != null) {
			if (federated.kind() != Kind.MANAGED_IDENTITY || this.federatedIdentity == null
					|| !this.federatedIdentity.equals(federated.appId())) {
				throw Refusal.of("invalid_client", 700213, "No matching federated identity record found for"
						+ " presented assertion subject.");
			}
			return;
		}
		verifyCertificateAssertion(assertion);
	}

	private void verifyCertificateAssertion(String jwt) {
		String[] parts = jwt.split("\\.");
		if (parts.length != 3) {
			throw Refusal.of("invalid_client", 50027, "JWT token is invalid or malformed.");
		}
		Map<String, Object> header = json(decode(parts[0]));
		Map<String, Object> claims = json(decode(parts[1]));
		if (this.blueprintKey == null) {
			throw Refusal.of("invalid_client", 700027, "Client assertion contains an invalid signature. The"
					+ " blueprint has no certificate registered.");
		}
		try {
			String alg = String.valueOf(header.get("alg"));
			Signature verifier;
			String thumbprint;
			String expected;
			if ("PS256".equals(alg)) {
				thumbprint = String.valueOf(header.get("x5t#S256"));
				expected = Base64.getUrlEncoder().withoutPadding().encodeToString(
						MessageDigest.getInstance("SHA-256").digest(this.blueprintCertificate.getEncoded()));
				verifier = Signature.getInstance("RSASSA-PSS");
				verifier.setParameter(new PSSParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, 32, 1));
			} else if ("RS256".equals(alg)) {
				thumbprint = String.valueOf(header.get("x5t"));
				expected = this.blueprintKeySha1;
				verifier = Signature.getInstance("SHA256withRSA");
			} else {
				throw Refusal.of("invalid_client", 5002738, "Invalid JWT token. '" + alg + "' is not a supported"
						+ " signature algorithm.");
			}
			if (!expected.equals(thumbprint)) {
				throw Refusal.of("invalid_client", 700027, "Client assertion failed signature validation. The key"
						+ " was not found.");
			}
			verifier.initVerify(this.blueprintKey);
			verifier.update((parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII));
			if (!verifier.verify(Base64.getUrlDecoder().decode(parts[2]))) {
				throw Refusal.of("invalid_client", 700027, "Client assertion failed signature validation.");
			}
		} catch (Refusal refusal) {
			throw refusal;
		} catch (Exception e) {
			throw Refusal.of("invalid_client", 700027, "Client assertion failed signature validation: " + e);
		}
		if (!tokenUrl().equals(claims.get("aud"))) {
			throw Refusal.of("invalid_client", 700212, "No matching federated identity record found for presented"
					+ " assertion audience '" + claims.get("aud") + "'.");
		}
		if (!BLUEPRINT.equals(claims.get("iss")) || !BLUEPRINT.equals(claims.get("sub"))) {
			throw Refusal.of("invalid_client", 700023, "Client assertion audience claim does not match Realm"
					+ " issuer.");
		}
		long now = Instant.now().getEpochSecond();
		long exp = claims.get("exp") instanceof Number n ? n.longValue() : 0;
		long nbf = claims.get("nbf") instanceof Number n ? n.longValue() : 0;
		if (exp <= now || nbf > now + 300) {
			throw Refusal.of("invalid_client", 700024, "Client assertion is not within its valid time range.");
		}
	}

	// ------------------------------------------------------------------
	// App Service's managed identity endpoint
	// ------------------------------------------------------------------

	private void managedIdentity(HttpExchange exchange) throws IOException {
		Map<String, String> query = parseForm(exchange.getRequestURI().getRawQuery());
		if (!IDENTITY_HEADER.equals(exchange.getRequestHeaders().getFirst("X-IDENTITY-HEADER"))) {
			send(exchange, 401, Map.of("statusCode", 401, "message", "Mock: X-IDENTITY-HEADER is missing or wrong"));
			return;
		}
		if (!EXCHANGE_AUDIENCE.equals(query.get("resource"))) {
			send(exchange, 400, Map.of("statusCode", 400, "message", "Mock: unexpected resource " + query.get("resource")));
			return;
		}
		String identity = query.getOrDefault("client_id", "system");
		Issued token = issue(Kind.MANAGED_IDENTITY, identity, null, Set.of());
		Map<String, Object> body = new LinkedHashMap<>();
		body.put("access_token", token.token());
		body.put("expires_on", String.valueOf(token.expiresAt() / 1000));
		body.put("resource", EXCHANGE_AUDIENCE);
		body.put("token_type", "Bearer");
		body.put("client_id", identity);
		send(exchange, 200, body);
	}

	// ------------------------------------------------------------------
	// Graph
	// ------------------------------------------------------------------

	private void graph(HttpExchange exchange, String path) throws IOException {
		String authorization = exchange.getRequestHeaders().getFirst("Authorization");
		Issued token = authorization != null && authorization.startsWith("Bearer ")
				? live(authorization.substring("Bearer ".length()))
				: null;
		if (token == null || token.kind() != Kind.GRAPH) {
			this.graphRequests.add(new GraphRequest(path, 401, null, null));
			send(exchange, 401, graphError("InvalidAuthenticationToken", "Access token is empty, expired or"
					+ " revoked."));
			return;
		}
		MockUser user = this.users.get(token.user());
		if ("/me".equals(path)) {
			this.graphRequests.add(new GraphRequest(path, 200, token.appId(), token.user()));
			Map<String, Object> me = new LinkedHashMap<>();
			me.put("id", user.id());
			me.put("displayName", user.displayName());
			me.put("mail", user.email());
			me.put("userPrincipalName", user.email());
			send(exchange, 200, me);
		} else if ("/me/messages".equals(path)) {
			if (!token.scopes().contains("Mail.Read")) {
				this.graphRequests.add(new GraphRequest(path, 403, token.appId(), token.user()));
				send(exchange, 403, graphError("ErrorAccessDenied", "Access is denied. Check credentials and try"
						+ " again."));
				return;
			}
			this.graphRequests.add(new GraphRequest(path, 200, token.appId(), token.user()));
			Map<String, Object> message = new LinkedHashMap<>();
			message.put("id", "AAMk-1");
			message.put("subject", "Hello " + user.displayName());
			message.put("from", Map.of("emailAddress", Map.of("address", "grace@contoso.com")));
			send(exchange, 200, Map.of("value", List.of(message)));
		} else {
			this.graphRequests.add(new GraphRequest(path, 404, token.appId(), token.user()));
			send(exchange, 404, graphError("Request_ResourceNotFound", "Mock Graph serves /me and /me/messages."));
		}
	}

	private static Map<String, Object> graphError(String code, String message) {
		Map<String, Object> inner = new LinkedHashMap<>();
		inner.put("code", code);
		inner.put("message", message);
		inner.put("innerError", Map.of("request-id", UUID.randomUUID().toString(), "date", Instant.now().toString()));
		return Map.of("error", inner);
	}

	// ------------------------------------------------------------------
	// helpers
	// ------------------------------------------------------------------

	private Issued issue(Kind kind, String appId, String user, Set<String> scopes) {
		String token = kind.name().toLowerCase().replace('_', '-') + "-" + UUID.randomUUID();
		Issued issued = new Issued(kind, token, appId, user, scopes, System.currentTimeMillis() + TOKEN_SECONDS * 1000);
		this.issued.put(token, issued);
		return issued;
	}

	private Issued live(String token) {
		Issued found = token == null ? null : this.issued.get(token);
		return found != null && System.currentTimeMillis() < found.expiresAt() ? found : null;
	}

	private static Map<String, Object> tokenAnswer(Issued token) {
		Map<String, Object> answer = new LinkedHashMap<>();
		answer.put("token_type", "Bearer");
		answer.put("scope", String.join(" ", token.scopes()));
		answer.put("expires_in", TOKEN_SECONDS);
		answer.put("ext_expires_in", TOKEN_SECONDS);
		answer.put("access_token", token.token());
		return answer;
	}

	private static Set<String> scopes(String value) {
		Set<String> scopes = new LinkedHashSet<>();
		if (value != null) {
			for (String scope : value.trim().split("\\s+")) {
				if (!scope.isEmpty()) {
					scopes.add(scope);
				}
			}
		}
		return scopes;
	}

	private static Map<String, String> readForm(HttpExchange exchange) throws IOException {
		try (InputStream in = exchange.getRequestBody()) {
			return parseForm(new String(in.readAllBytes(), StandardCharsets.UTF_8));
		}
	}

	private static Map<String, String> parseForm(String encoded) {
		Map<String, String> form = new LinkedHashMap<>();
		if (encoded == null || encoded.isEmpty()) {
			return form;
		}
		for (String pair : encoded.split("&")) {
			int eq = pair.indexOf('=');
			String name = URLDecoder.decode(eq < 0 ? pair : pair.substring(0, eq), StandardCharsets.UTF_8);
			String value = eq < 0 ? "" : URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
			form.put(name, value);
		}
		return form;
	}

	private static String decode(String part) {
		return new String(Base64.getUrlDecoder().decode(part), StandardCharsets.UTF_8);
	}

	private static Map<String, Object> json(String text) {
		Map<String, Object> map = GSON.fromJson(text, new TypeToken<Map<String, Object>>() {
		}.getType());
		return map == null ? Map.of() : map;
	}

	private static void send(HttpExchange exchange, int status, Object body) throws IOException {
		byte[] bytes = GSON.toJson(body).getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
		exchange.sendResponseHeaders(status, bytes.length);
		exchange.getResponseBody().write(bytes);
	}
}
