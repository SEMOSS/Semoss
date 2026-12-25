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
package prerna.reactor.agent.a2a;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.hc.core5.util.Timeout;
import org.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import prerna.project.impl.ProjectExternalAgent.AuthType;
import prerna.project.impl.ProjectExternalAgent.Connection;
import prerna.util.Constants;
import prerna.util.InternalUtility;

class A2AClientUnitTests {

	private Properties savedCoreProp;
	private Properties rdfMap;
	private HttpServer server;
	private String host;
	/** The headers of the last request to each path. */
	private final Map<String, Map<String, List<String>>> requests = new ConcurrentHashMap<>();

	@BeforeEach
	void start() throws IOException {
		savedCoreProp = InternalUtility.getCoreProp();
		rdfMap = new Properties();
		rdfMap.setProperty(Constants.EXTERNAL_AGENT_PRIVATE_HOSTS, "127.0.0.1");
		InternalUtility.setCoreProp(rdfMap);
		server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
		server.start();
		host = "http://127.0.0.1:" + server.getAddress().getPort();
	}

	@AfterEach
	void stop() {
		server.stop(0);
		InternalUtility.setCoreProp(savedCoreProp);
	}

	@Test
	void theCardIsFoundUnderTheAddress() throws Exception {
		answer("/one/.well-known/agent-card.json", 200, card("One", host + "/one/rpc"));

		A2AAgentCard card = readCard(none(host + "/one/"));

		assertEquals("One", card.name());
		assertEquals(host + "/one/rpc", card.url().toString());
		assertTrue(card.streaming());
		assertEquals("1.0", requests.get("/one/.well-known/agent-card.json").get("A2a-version").get(0));
	}

	@Test
	void theCardIsFoundFromTheAddressMessagesGoTo() throws Exception {
		answer("/one/.well-known/agent-card.json", 200, card("One", host + "/one/rpc"));

		assertEquals("One", readCard(none(host + "/one/rpc")).name());
	}

	@Test
	void anotherAgentOnTheHostIsNotTakenForIt() {
		answer("/.well-known/agent-card.json", 200, card("Other", host + "/other"));

		A2AException refused = assertThrows(A2AException.class, () -> readCard(none(host + "/one")));
		assertTrue(refused.getMessage().startsWith("No agent card was found"), refused.getMessage());
	}

	@Test
	void anOlderAgentIsNamedAsSuch() {
		answer("/.well-known/agent-card.json", 200,
				"{\"name\":\"Old\",\"url\":\"" + host + "\",\"protocolVersion\":\"0.3.0\"}");

		A2AException refused = assertThrows(A2AException.class, () -> readCard(none(host)));
		assertTrue(refused.getMessage().contains("0.3.0"), refused.getMessage());
	}

	@Test
	void theSignInGoesInItsHeader() throws Exception {
		answer("/.well-known/agent-card.json", 200, card("One", host + "/rpc"));

		readCard(new Connection(host, AuthType.BEARER, null, "secret-1"));
		assertEquals("Bearer secret-1", requests.get("/.well-known/agent-card.json").get("Authorization").get(0));

		readCard(new Connection(host, AuthType.API_KEY, "X-Agent-Key", "secret-2"));
		Map<String, List<String>> headers = requests.get("/.well-known/agent-card.json");
		assertEquals("secret-2", headers.get("X-agent-key").get(0));
		assertNull(headers.get("Authorization"));
	}

	@Test
	void aCardThatSendsTheSignInElsewhereIsRefused() throws Exception {
		rdfMap.setProperty(Constants.EXTERNAL_AGENT_PRIVATE_HOSTS, "127.0.0.1, localhost");
		String elsewhere = host.replace("127.0.0.1", "localhost") + "/rpc";
		answer("/.well-known/agent-card.json", 200, card("One", elsewhere));

		assertThrows(A2AException.class, () -> readCard(new Connection(host, AuthType.BEARER, null, "secret")));
		// without a sign in there is nothing to give away
		assertEquals(elsewhere, readCard(none(host)).url().toString());
	}

	@Test
	void aCardThatSendsMessagesOverPlainHttpIsRefused() {
		answer("/.well-known/agent-card.json", 200, card("One", "http://agent.example.com/rpc"));

		assertThrows(A2AException.class, () -> readCard(none(host)));
	}

	@Test
	void aRedirectIsNotFollowed() {
		server.createContext("/.well-known/agent-card.json", exchange -> {
			exchange.getResponseHeaders().set("Location", host + "/moved");
			exchange.sendResponseHeaders(302, -1);
			exchange.close();
		});
		answer("/moved", 200, card("One", host + "/rpc"));

		A2AException refused = assertThrows(A2AException.class,
				() -> readCard(new Connection(host, AuthType.BEARER, null, "secret")));
		assertTrue(refused.getMessage().contains("redirects"), refused.getMessage());
		assertFalse(requests.containsKey("/moved"));
	}

	@Test
	void anAddressInsideTheNetworkIsNotCalled() {
		answer("/.well-known/agent-card.json", 200, card("One", host + "/rpc"));
		rdfMap.remove(Constants.EXTERNAL_AGENT_PRIVATE_HOSTS);
		Connection connection = new Connection("https://localhost:" + server.getAddress().getPort(), AuthType.NONE, null,
				null);

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, () -> readCard(connection));
		assertTrue(refused.getMessage().contains("private network"), refused.getMessage());
		assertTrue(requests.isEmpty());
	}

	@Test
	void aRefusedSignInSaysSo() {
		answer("/.well-known/agent-card.json", 401, "{}");

		assertTrue(assertThrows(A2AException.class, () -> readCard(none(host))).getMessage().contains("needs a sign in"));
		assertTrue(
				assertThrows(A2AException.class, () -> readCard(new Connection(host, AuthType.BEARER, null, "secret")))
						.getMessage().contains("refused the sign in"));
	}

	@Test
	void anErrorOfTheAgentIsReadAlsoWithAnErrorStatus() throws Exception {
		answer("/.well-known/agent-card.json", 200, card("One", host + "/rpc"));
		answer("/rpc", 400, "{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-32001,\"message\":\"Task not found\"}}");

		try (A2AClient client = new A2AClient(none(host), Timeout.ofSeconds(5))) {
			A2AAgentCard card = client.readCard();
			A2AException error = assertThrows(A2AException.class, () -> client.getTask(card, "t"));
			assertTrue(error.refusesTheConversation());
			assertTrue(error.getMessage().contains("Task not found"));
		}
	}

	@Test
	void aStreamIsReadUntilTheReaderHasEnough() throws Exception {
		answer("/.well-known/agent-card.json", 200, card("One", host + "/rpc"));
		server.createContext("/rpc", exchange -> {
			exchange.getResponseHeaders().set("Content-Type", "text/event-stream;charset=UTF-8");
			exchange.sendResponseHeaders(200, 0);
			String event = "event: x\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"n\":%d}}\n\n";
			for (int i = 1; i <= 3; i++) {
				exchange.getResponseBody().write(event.formatted(i).getBytes(StandardCharsets.UTF_8));
			}
			exchange.close();
		});

		List<Integer> read = new ArrayList<>();
		try (A2AClient client = new A2AClient(none(host), Timeout.ofSeconds(5))) {
			client.streamMessage(client.readCard(), new JSONObject(), result -> {
				read.add(result.getInt("n"));
				return read.size() < 2;
			});
		}
		assertEquals(List.of(1, 2), read);
	}

	@Test
	void eventsReadWithAnyLineEndAndWithoutALastBlankLine() throws Exception {
		String stream = ": note\r\nid: 1\r\ndata: one\r\ndata: more\r\n\r\nevent: empty\n\ndata:two\n\ndata: three";
		try (A2AClient.EventReader events = new A2AClient.EventReader(
				new ByteArrayInputStream(stream.getBytes(StandardCharsets.UTF_8)))) {
			assertEquals("one\nmore", events.next());
			assertEquals("two", events.next());
			assertEquals("three", events.next());
			assertNull(events.next());
		}
	}

	private static A2AAgentCard readCard(Connection connection) throws IOException {
		try (A2AClient client = new A2AClient(connection, Timeout.ofSeconds(5))) {
			return client.readCard();
		}
	}

	private static Connection none(String address) {
		return new Connection(address, AuthType.NONE, null, null);
	}

	private void answer(String path, int status, String body) {
		server.createContext(path, exchange -> {
			// a context also takes the paths under it
			boolean exact = exchange.getRequestURI().getPath().equals(path);
			respond(exchange, exact ? status : 404, exact ? body : "");
		});
	}

	private void respond(HttpExchange exchange, int status, String body) throws IOException {
		requests.put(exchange.getRequestURI().getPath(), Map.copyOf(exchange.getRequestHeaders()));
		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().set("Content-Type", "application/json");
		exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
		if (bytes.length > 0) {
			exchange.getResponseBody().write(bytes);
		}
		exchange.close();
	}

	private static String card(String name, String url) {
		return new JSONObject().put("name", name).put("capabilities", new JSONObject().put("streaming", true))
				.append("supportedInterfaces", new JSONObject().put("url", "grpc.example.com").put("protocolBinding", "GRPC")
						.put("protocolVersion", "1.0"))
				.append("supportedInterfaces",
						new JSONObject().put("url", url).put("protocolBinding", "JSONRPC").put("protocolVersion", "1.0"))
				.toString();
	}
}
