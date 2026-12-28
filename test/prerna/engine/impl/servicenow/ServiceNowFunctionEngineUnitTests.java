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
package prerna.engine.impl.servicenow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import prerna.security.HttpStatusException;
import prerna.util.Constants;
import prerna.util.InternalUtility;

/**
 * Checks how {@link ServiceNowFunctionEngine} signs in and the table requests
 * it sends, against a local server with a token endpoint that numbers the
 * tokens it hands out and a table API that answers with the statuses a test
 * lines up.
 */
class ServiceNowFunctionEngineUnitTests {

	private final List<Request> tokenRequests = new ArrayList<>();
	private final List<Request> tableRequests = new ArrayList<>();
	/** The statuses of the table API's next answers; 200 once it is empty. */
	private final List<Integer> tableStatuses = new ArrayList<>();
	private final Properties settings = new Properties();
	private final ServiceNowFunctionEngine engine = new ServiceNowFunctionEngine();
	private int tokenStatus = 200;
	/** The fields of the token response that follow the access token. */
	private String tokenFields = "\"expires_in\":3600";
	private Properties savedCoreProp;
	private HttpServer server;

	/**
	 * A request the server received.
	 *
	 * @param path          the path
	 * @param authorization the Authorization header, or null
	 * @param fields        the query string of a GET or the form of a POST, decoded
	 */
	private record Request(String path, String authorization, Map<String, String> fields) {

		private static Request read(HttpExchange exchange) throws IOException {
			String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
			String encoded = body.isEmpty() ? exchange.getRequestURI().getRawQuery() : body;
			Map<String, String> fields = new HashMap<>();
			for (String field : encoded.split("&")) {
				String[] parts = field.split("=", 2);
				fields.put(URLDecoder.decode(parts[0], StandardCharsets.UTF_8),
						URLDecoder.decode(parts[1], StandardCharsets.UTF_8));
			}
			return new Request(exchange.getRequestURI().getPath(),
					exchange.getRequestHeaders().getFirst("Authorization"), fields);
		}
	}

	@BeforeEach
	void setup() throws IOException {
		this.savedCoreProp = InternalUtility.getCoreProp();
		InternalUtility.setCoreProp(new Properties());

		this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		this.server.createContext("/oauth_token.do", exchange -> {
			this.tokenRequests.add(Request.read(exchange));
			reply(exchange, this.tokenStatus,
					"{\"access_token\":\"token-" + this.tokenRequests.size() + "\"," + this.tokenFields + "}");
		});
		this.server.createContext("/api/now/table/", exchange -> {
			this.tableRequests.add(Request.read(exchange));
			reply(exchange, this.tableStatuses.isEmpty() ? 200 : this.tableStatuses.remove(0),
					"{\"result\":[{\"number\":\"INC001\"}]}");
		});
		this.server.start();

		this.settings.setProperty(Constants.ENGINE, "engine-id");
		this.settings.setProperty(Constants.ENGINE_ALIAS, "engine_name");
		this.settings.setProperty(IFunctionEngine.NAME_KEY, "function_name");
		this.settings.setProperty(IFunctionEngine.DESCRIPTION_KEY, "function_description");
		this.settings.setProperty("ENDPOINT", "http://127.0.0.1:" + this.server.getAddress().getPort() + "/");
		this.settings.setProperty("DEFAULT_TABLE", "incident");
		this.settings.setProperty("AUTH_TYPE", "oauth");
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

	@Test
	void aQuerySignsInAndReturnsTheRecords() throws Exception {
		open();
		Map<String, Object> parameters = new HashMap<>();
		parameters.put("state", "1");
		parameters.put("limit", 5);

		assertEquals(List.of(Map.of("number", "INC001")), this.engine.execute(parameters));

		Request signIn = this.tokenRequests.get(0);
		assertNull(signIn.authorization());
		assertEquals(
				Map.of("grant_type", "client_credentials", "client_id", "client-id", "client_secret", "client secret"),
				signIn.fields());
		Request query = this.tableRequests.get(0);
		assertEquals("/api/now/table/incident", query.path());
		assertEquals("Bearer token-1", query.authorization());
		assertEquals("state=1", query.fields().get("sysparm_query"));
		assertEquals("5", query.fields().get("sysparm_limit"));
	}

	@Test
	void thePasswordGrantSendsTheAccount() throws Exception {
		this.settings.setProperty("OAUTH_GRANT_TYPE", "PASSWORD");
		this.settings.setProperty("BASIC_USERNAME", "account");
		this.settings.setProperty("BASIC_PASSWORD", "account password");
		open();

		this.engine.execute(null);

		assertEquals(Map.of("grant_type", "password", "username", "account", "password", "account password",
				"client_id", "client-id", "client_secret", "client secret"), this.tokenRequests.get(0).fields());
	}

	@Test
	void queriesShareOneToken() throws Exception {
		open();

		this.engine.execute(null);
		this.engine.execute(null);

		assertEquals(1, this.tokenRequests.size());
		assertEquals("Bearer token-1", this.tableRequests.get(1).authorization());
	}

	@Test
	void anExpiredTokenIsRenewedWithTheRefreshToken() throws Exception {
		// the token lives one second, so it is over before the second query
		this.tokenFields = "\"expires_in\":1,\"refresh_token\":\"refresh\"";
		open();
		this.engine.execute(null);
		Thread.sleep(1100);

		this.engine.execute(null);

		assertEquals(Map.of("grant_type", "refresh_token", "refresh_token", "refresh", "client_id", "client-id",
				"client_secret", "client secret"), this.tokenRequests.get(1).fields());
		assertEquals("Bearer token-2", this.tableRequests.get(1).authorization());
	}

	@Test
	void aRefusedTokenIsReplacedByASignInAndTheQuerySentAgain() throws Exception {
		this.tokenFields = "\"expires_in\":3600,\"refresh_token\":\"refresh\"";
		this.tableStatuses.add(401);
		open();

		assertEquals(List.of(Map.of("number", "INC001")), this.engine.execute(null));

		assertEquals("client_credentials", this.tokenRequests.get(1).fields().get("grant_type"));
		assertEquals("Bearer token-2", this.tableRequests.get(1).authorization());
	}

	@Test
	void aQueryRefusedWithANewTokenIsReported() throws Exception {
		this.tableStatuses.addAll(List.of(401, 401));
		open();

		HttpStatusException error = assertThrows(HttpStatusException.class, () -> this.engine.execute(null));

		assertEquals(401, error.getStatusCode());
		assertEquals(2, this.tableRequests.size());
	}

	@Test
	void anotherErrorIsNotSentAgain() throws Exception {
		this.tableStatuses.add(500);
		open();

		HttpStatusException error = assertThrows(HttpStatusException.class, () -> this.engine.execute(null));

		assertEquals(500, error.getStatusCode());
		assertEquals(1, this.tableRequests.size());
	}

	@Test
	void aRefusedSignInIsReportedBeforeTheQuery() throws Exception {
		this.tokenStatus = 401;
		open();

		IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> this.engine.execute(null));

		assertTrue(error.getMessage().startsWith("Could not get an access token. "), error.getMessage());
		assertEquals(1, this.tokenRequests.size());
		assertTrue(this.tableRequests.isEmpty());
	}

	@Test
	void closingDropsTheToken() throws Exception {
		open();
		this.engine.execute(null);

		this.engine.close();

		assertEquals("token-2", this.engine.getAccessToken());
	}

	@Test
	void basicAuthSendsTheAccountAndNeverSignsIn() throws Exception {
		this.settings.setProperty("AUTH_TYPE", "basic");
		this.settings.setProperty("BASIC_USERNAME", "account");
		this.settings.setProperty("BASIC_PASSWORD", "account password");
		this.tableStatuses.add(401);
		open();

		assertThrows(HttpStatusException.class, () -> this.engine.execute(null));

		assertEquals(
				"Basic " + Base64.getEncoder()
						.encodeToString("account:account password".getBytes(StandardCharsets.UTF_8)),
				this.tableRequests.get(0).authorization());
		assertEquals(1, this.tableRequests.size());
		assertTrue(this.tokenRequests.isEmpty());
		assertThrows(IllegalStateException.class, this.engine::getAccessToken);
		this.engine.close();
	}

	@Test
	void openingWithOauthNeedsTheClientCredentials() {
		for (String key : List.of("OAUTH_CLIENT", "OAUTH_SECRET")) {
			String value = this.settings.getProperty(key);
			this.settings.setProperty(key, "");
			assertEquals("Must have key " + key + " in SMSS when AUTH_TYPE is oauth", openError());
			this.settings.setProperty(key, value);
		}
	}

	@Test
	void openingWithThePasswordGrantNeedsTheAccount() {
		this.settings.setProperty("OAUTH_GRANT_TYPE", "password");

		assertEquals("Must have key BASIC_USERNAME in SMSS when OAUTH_GRANT_TYPE is password", openError());
	}

	@Test
	void openingRefusesAnotherGrant() {
		this.settings.setProperty("OAUTH_GRANT_TYPE", "authorization_code");

		assertEquals(
				"ServiceNowFunctionEngine only supports client_credentials or password for the OAUTH_GRANT_TYPE key",
				openError());
	}

}
