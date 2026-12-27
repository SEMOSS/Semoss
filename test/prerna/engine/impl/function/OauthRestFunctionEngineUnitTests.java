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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import prerna.engine.api.IFunctionEngine;
import prerna.om.Insight;
import prerna.security.HttpStatusException;
import prerna.util.Constants;
import prerna.util.InternalUtility;

/**
 * Checks the requests {@link OauthRestFunctionEngine} sends, against a local
 * server with a token endpoint that numbers the tokens it hands out and an API
 * that answers with the statuses a test lines up.
 */
class OauthRestFunctionEngineUnitTests {

	private final List<Request> tokenRequests = new ArrayList<>();
	private final List<Request> apiRequests = new ArrayList<>();
	/** The statuses of the API's next answers; 200 once it is empty. */
	private final List<Integer> apiStatuses = new ArrayList<>();
	private final Properties settings = new Properties();
	private final OauthRestFunctionEngine engine = new OauthRestFunctionEngine();
	private Properties savedCoreProp;
	private HttpServer server;

	/**
	 * A request the server received.
	 *
	 * @param method        the HTTP method
	 * @param authorization the Authorization header, or null
	 * @param contentType   the Content-Type header, or null
	 * @param query         the raw query string, or null
	 * @param body          the body
	 */
	private record Request(String method, String authorization, String contentType, String query, String body) {

		private static Request read(HttpExchange exchange) throws IOException {
			return new Request(exchange.getRequestMethod(), exchange.getRequestHeaders().getFirst("Authorization"),
					exchange.getRequestHeaders().getFirst("Content-Type"), exchange.getRequestURI().getRawQuery(),
					new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
		}

		private Map<String, String> form() {
			Map<String, String> fields = new HashMap<>();
			for (String field : this.body.split("&")) {
				String[] parts = field.split("=", 2);
				fields.put(URLDecoder.decode(parts[0], StandardCharsets.UTF_8),
						URLDecoder.decode(parts[1], StandardCharsets.UTF_8));
			}
			return fields;
		}
	}

	@BeforeEach
	void setup() throws IOException {
		this.savedCoreProp = InternalUtility.getCoreProp();
		InternalUtility.setCoreProp(new Properties());

		this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		this.server.createContext("/token", exchange -> {
			this.tokenRequests.add(Request.read(exchange));
			reply(exchange, 200, "{\"access_token\":\"token-" + this.tokenRequests.size() + "\",\"expires_in\":3600}");
		});
		this.server.createContext("/api", exchange -> {
			this.apiRequests.add(Request.read(exchange));
			reply(exchange, this.apiStatuses.isEmpty() ? 200 : this.apiStatuses.remove(0), "{\"ok\":true}");
		});
		this.server.start();

		String baseUrl = "http://127.0.0.1:" + this.server.getAddress().getPort();
		this.settings.setProperty(Constants.ENGINE, "engine-id");
		this.settings.setProperty(Constants.ENGINE_ALIAS, "engine_name");
		this.settings.setProperty(IFunctionEngine.NAME_KEY, "function_name");
		this.settings.setProperty(IFunctionEngine.DESCRIPTION_KEY, "function_description");
		this.settings.setProperty("URL", baseUrl + "/api");
		this.settings.setProperty("HTTP_METHOD", "GET");
		this.settings.setProperty("OAUTH_ENDPOINT", baseUrl + "/token");
		this.settings.setProperty("OAUTH_CLIENT", "client-id");
		this.settings.setProperty("OAUTH_SECRET", "client secret");
	}

	@AfterEach
	void cleanup() {
		this.server.stop(0);
		InternalUtility.setCoreProp(this.savedCoreProp);
	}

	private static void reply(HttpExchange exchange, int status, String body) throws IOException {
		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		exchange.sendResponseHeaders(status, bytes.length);
		exchange.getResponseBody().write(bytes);
		exchange.close();
	}

	private void open() throws Exception {
		this.engine.setBasic(true);
		this.engine.open(this.settings);
	}

	private String openError() {
		return assertThrows(IllegalArgumentException.class, this::open).getMessage();
	}

	private static Map<String, Object> parameters(String name, Object value) {
		Map<String, Object> parameters = new HashMap<>();
		parameters.put(name, value);
		return parameters;
	}

	@Test
	void aGetSendsTheBearerTokenAndTheEncodedParameters() throws Exception {
		open();
		Map<String, Object> parameters = parameters("q", "a b&c");
		parameters.put(Constants.INSIGHT, mock(Insight.class));
		parameters.put("unset", null);

		assertEquals("{\"ok\":true}", this.engine.execute(parameters));

		Request sent = this.apiRequests.get(0);
		assertEquals("GET", sent.method());
		assertEquals("Bearer token-1", sent.authorization());
		assertEquals("q=a+b%26c", sent.query());
	}

	@Test
	void theSignInSendsTheClientCredentialsInTheForm() throws Exception {
		open();
		this.engine.execute(null);

		Request sent = this.tokenRequests.get(0);
		assertEquals("POST", sent.method());
		assertNull(sent.authorization());
		assertTrue(sent.contentType().startsWith("application/x-www-form-urlencoded"), sent.contentType());
		assertEquals(
				Map.of("grant_type", "client_credentials", "client_id", "client-id", "client_secret", "client secret"),
				sent.form());
	}

	@Test
	void theSignInCanSendTheClientCredentialsAsBasicAuth() throws Exception {
		this.settings.setProperty("OAUTH_CLIENT_AUTH", "client_secret_basic");
		open();
		this.engine.execute(null);

		Request sent = this.tokenRequests.get(0);
		assertEquals(
				"Basic " + Base64.getEncoder()
						.encodeToString("client-id:client+secret".getBytes(StandardCharsets.UTF_8)),
				sent.authorization());
		assertEquals(Map.of("grant_type", "client_credentials"), sent.form());
	}

	@Test
	void aPasswordSignInSendsTheAccountTheScopeAndTheExtraFields() throws Exception {
		this.settings.setProperty("OAUTH_GRANT_TYPE", "PASSWORD");
		this.settings.setProperty("OAUTH_USERNAME", "account");
		this.settings.setProperty("OAUTH_PASSWORD", "account password");
		this.settings.setProperty("OAUTH_SCOPE", "read write");
		this.settings.setProperty("OAUTH_PARAMETERS", "{\"audience\":\"the-api\",\"grant_type\":\"other\"}");
		open();
		this.engine.execute(null);

		assertEquals(Map.of("grant_type", "password", "username", "account", "password", "account password", "scope",
				"read write", "audience", "the-api", "client_id", "client-id", "client_secret", "client secret"),
				this.tokenRequests.get(0).form());
	}

	@Test
	void callsShareOneToken() throws Exception {
		open();

		this.engine.execute(null);
		this.engine.execute(null);

		assertEquals(1, this.tokenRequests.size());
		assertEquals("Bearer token-1", this.apiRequests.get(1).authorization());
	}

	@Test
	void aPostSendsTheParametersAsJson() throws Exception {
		this.settings.setProperty("HTTP_METHOD", "post");
		open();

		this.engine.execute(parameters("ids", List.of(1, 2)));

		Request sent = this.apiRequests.get(0);
		assertEquals("POST", sent.method());
		assertEquals("Bearer token-1", sent.authorization());
		assertTrue(sent.contentType().startsWith("application/json"), sent.contentType());
		assertEquals("{\"ids\":[1,2]}", sent.body());
	}

	@Test
	void aPutCanSendTheParametersAsAForm() throws Exception {
		this.settings.setProperty("HTTP_METHOD", "PUT");
		this.settings.setProperty("CONTENT_TYPE", "x-www-form-urlencoded");
		open();

		this.engine.execute(parameters("q", "a b"));

		Request sent = this.apiRequests.get(0);
		assertEquals("PUT", sent.method());
		assertEquals(Map.of("q", "a b"), sent.form());
	}

	@Test
	void aRefusedTokenIsReplacedAndTheRequestSentAgain() throws Exception {
		this.apiStatuses.add(401);
		open();

		assertEquals("{\"ok\":true}", this.engine.execute(null));

		assertEquals(2, this.apiRequests.size());
		assertEquals("Bearer token-1", this.apiRequests.get(0).authorization());
		assertEquals("Bearer token-2", this.apiRequests.get(1).authorization());
	}

	@Test
	void aRequestRefusedWithANewTokenIsReported() throws Exception {
		this.apiStatuses.addAll(List.of(401, 401));
		open();

		HttpStatusException error = assertThrows(HttpStatusException.class, () -> this.engine.execute(null));

		assertEquals(401, error.getStatusCode());
		assertEquals(2, this.apiRequests.size());
	}

	@Test
	void anotherErrorIsNotSentAgain() throws Exception {
		this.apiStatuses.add(500);
		open();

		HttpStatusException error = assertThrows(HttpStatusException.class, () -> this.engine.execute(null));

		assertEquals(500, error.getStatusCode());
		assertEquals(1, this.apiRequests.size());
	}

	@Test
	void aMissingRequiredParameterIsReportedBeforeTheSignIn() throws Exception {
		this.settings.setProperty(IFunctionEngine.REQUIRED_PARAMETER_KEY, "[\"id\"]");
		open();

		IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> this.engine.execute(null));

		assertEquals("Must define required keys = [id]", error.getMessage());
		assertTrue(this.tokenRequests.isEmpty());
	}

	@Test
	void openingNeedsTheEndpointAndTheClientCredentials() {
		for (String key : List.of("URL", "HTTP_METHOD", "OAUTH_ENDPOINT", "OAUTH_CLIENT", "OAUTH_SECRET")) {
			String value = this.settings.getProperty(key);
			this.settings.setProperty(key, " ");
			assertEquals("Must have key " + key + " in SMSS", openError());
			this.settings.setProperty(key, value);
		}
	}

	@Test
	void openingWithThePasswordGrantNeedsTheAccount() {
		this.settings.setProperty("OAUTH_GRANT_TYPE", "password");

		assertEquals("Must have key OAUTH_USERNAME in SMSS", openError());
	}

	@Test
	void openingRefusesAValueThatIsNotAnOption() {
		this.settings.setProperty("HTTP_METHOD", "TRACE");

		assertEquals("HTTP_METHOD must be one of [GET, HEAD, POST, PUT]", openError());
	}

	@Test
	void openingRefusesAnAuthorizationHeader() {
		this.settings.setProperty("HEADERS", "{\"authorization\":\"Basic abc\"}");

		assertEquals("HEADERS must not include Authorization, which is set to the access token", openError());
	}

	@Test
	void openingRefusesHeadersThatAreNotJson() {
		this.settings.setProperty("HEADERS", "X-Api-Version: 2");

		String error = openError();

		assertEquals("HEADERS must be a JSON object of names and text values", error);
		assertFalse(error.contains("X-Api-Version"));
	}

	@Test
	void testGetCatalogSubType() {
		assertEquals("OAUTH_REST", this.engine.getCatalogSubType(null));
	}

}
