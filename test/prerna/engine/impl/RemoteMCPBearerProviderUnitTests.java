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
package prerna.engine.impl;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import org.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

class RemoteMCPBearerProviderUnitTests {

	private static final String PATH = "/test-dap/mcp/";
	private static final RemoteMCP.RemoteMCPConfig CONFIG = new RemoteMCP.RemoteMCPConfig(5, 5, 5, 1);

	private record Request(String method, List<String> authorization) {}
	private final List<Request> requests = new CopyOnWriteArrayList<>();
	private HttpServer server;
	private String endpoint;

	@BeforeEach
	void startServer() throws IOException {
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext(PATH, this::handle);
		server.start();
		endpoint = "http://127.0.0.1:" + server.getAddress().getPort() + PATH;
	}

	@AfterEach
	void stopServer() {
		server.stop(0);
	}

	private void handle(HttpExchange exchange) throws IOException {
		try (exchange) {
			// This stateless MCP endpoint supports POST only. A standalone SSE stream is optional.
			if (!"POST".equals(exchange.getRequestMethod())) {
				exchange.getResponseHeaders().set("Allow", "POST");
				exchange.sendResponseHeaders(405, -1);
				return;
			}
			JSONObject message = new JSONObject(new String(exchange.getRequestBody().readAllBytes(), UTF_8));
			String method = message.getString("method");
			requests.add(new Request(method, List.copyOf(exchange.getRequestHeaders().getOrDefault("Authorization", List.of()))));
			if ("notifications/initialized".equals(method)) {
				exchange.sendResponseHeaders(202, -1);
				return;
			}

			JSONObject result = switch (method) {
				case "initialize" -> new JSONObject("""
						{"capabilities":{"tools":{}},"serverInfo":{"name":"test-server","version":"1"}}
						""").put("protocolVersion", message.getJSONObject("params").getString("protocolVersion"));
				case "tools/list" -> new JSONObject("""
						{"tools":[{"name":"graph.schema","inputSchema":{"type":"object","properties":{}}}]}
						""");
				case "tools/call" -> new JSONObject("""
						{"content":[{"type":"text","text":"test schema"}],"isError":false}
						""");
				default -> null;
			};
			if (result == null) {
				exchange.sendResponseHeaders(400, -1);
				return;
			}
			byte[] body = new JSONObject().put("jsonrpc", "2.0").put("id", message.get("id")).put("result", result)
					.toString().getBytes(UTF_8);
			exchange.getResponseHeaders().set("Content-Type", "application/json");
			exchange.sendResponseHeaders(200, body.length);
			exchange.getResponseBody().write(body);
		}
	}

	private void assertAuthorization(String method, List<String> expected) {
		List<Request> matching = requests.stream().filter(request -> method.equals(request.method())).toList();
		assertFalse(matching.isEmpty(), method);
		for (Request request : matching) {
			assertEquals(expected, request.authorization(), method);
		}
	}

	@Test
	void newBearerIsSentOnToolCallThroughTheAlreadyInitializedConnection() {
		AtomicReference<String> token = new AtomicReference<>("first-token");
		RemoteMCP client = RemoteMCP.withBearerTokenProvider(null, endpoint, CONFIG, token::get);
		assertEquals("graph.schema", client.getMCPTools().getJSONArray("tools").getJSONObject(0).getString("name"));

		token.set("second-token");
		assertEquals("test schema", client.callTool("graph.schema", Map.of(), null));
		assertEquals(1, requests.stream().filter(request -> "initialize".equals(request.method())).count());
		assertAuthorization("initialize", List.of("Bearer first-token"));
		assertAuthorization("notifications/initialized", List.of("Bearer first-token"));
		assertAuthorization("tools/list", List.of("Bearer first-token"));
		assertAuthorization("tools/call", List.of("Bearer second-token"));
	}

	@ParameterizedTest
	@ValueSource(booleans = { true, false })
	void existingStaticAndUnauthenticatedConnectionsKeepTheirHeaders(boolean authenticate) {
		RemoteMCP client = new RemoteMCP(null, endpoint, "Custom", authenticate ? "static-token" : null, CONFIG);
		client.getMCPTools();
		assertEquals("test schema", client.callTool("graph.schema", Map.of(), null));
		List<String> expected = authenticate ? List.of("Custom static-token") : List.of();
		assertAuthorization("initialize", expected);
		assertAuthorization("notifications/initialized", expected);
		assertAuthorization("tools/list", expected);
		assertAuthorization("tools/call", expected);
	}
}
