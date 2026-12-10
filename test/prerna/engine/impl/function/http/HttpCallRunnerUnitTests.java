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
package prerna.engine.impl.function.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import prerna.engine.impl.function.http.HttpRequestTemplate.RenderedRequest;

public class HttpCallRunnerUnitTests {

	private static HttpServer server;
	private static String base;

	@BeforeAll
	public static void startServer() throws IOException {
		server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		server.createContext("/json", exchange -> {
			exchange.getResponseHeaders().add("Content-Type", "application/json");
			exchange.getResponseHeaders().add("Set-Cookie", "session=secret");
			exchange.getResponseHeaders().add("X-Echo-Method", exchange.getRequestMethod());
			respond(exchange, 200, "{\"ok\":true,\"stars\":58,\"ratio\":1.5}");
		});
		server.createContext("/missing", exchange -> respond(exchange, 404, "nope"));
		server.createContext("/boom", exchange -> respond(exchange, 500, "broken"));
		server.createContext("/redirect", exchange -> {
			exchange.getResponseHeaders().add("Location", "/json");
			respond(exchange, 302, "");
		});
		server.createContext("/echo", exchange -> {
			byte[] body = exchange.getRequestBody().readAllBytes();
			exchange.getResponseHeaders().add("Content-Type", "text/plain");
			respond(exchange, 200, exchange.getRequestHeaders().getFirst("Content-Type") + "|"
					+ new String(body, StandardCharsets.UTF_8));
		});
		server.createContext("/gzip", exchange -> {
			java.io.ByteArrayOutputStream packed = new java.io.ByteArrayOutputStream();
			try (java.util.zip.GZIPOutputStream gzip = new java.util.zip.GZIPOutputStream(packed)) {
				gzip.write("{\"zipped\":true}".getBytes(StandardCharsets.UTF_8));
			}
			exchange.getResponseHeaders().add("Content-Type", "application/json");
			exchange.getResponseHeaders().add("Content-Encoding", "gzip");
			exchange.sendResponseHeaders(200, packed.size());
			exchange.getResponseBody().write(packed.toByteArray());
			exchange.close();
		});
		server.createContext("/badgzip", exchange -> {
			exchange.getResponseHeaders().add("Content-Encoding", "gzip");
			respond(exchange, 200, "this is not gzip data");
		});
		server.createContext("/big", exchange -> {
			exchange.getResponseHeaders().add("Content-Type", "text/plain");
			respond(exchange, 200, "x".repeat(HttpCallRunner.NODE_MAX_RESPONSE_BYTES + 500));
		});
		server.start();
		base = "http://127.0.0.1:" + server.getAddress().getPort();
	}

	@AfterAll
	public static void stopServer() {
		server.stop(0);
	}

	private static void respond(HttpExchange exchange, int status, String body) throws IOException {
		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
		if (bytes.length > 0) {
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(bytes);
			}
		}
		exchange.close();
	}

	private static HttpCallRunner.PreparedRequest request(String method, String path, Map<String, String> headers,
			byte[] body) {
		return new HttpCallRunner.PreparedRequest(method, URI.create(base + path), new LinkedHashMap<>(headers), body,
				Duration.ofSeconds(5));
	}

	private static Map<String, Object> send(String method, String path) {
		return HttpCallRunner.send(request(method, path, Map.of(), null), HttpCallRunner.NODE_MAX_RESPONSE_BYTES);
	}

	@Test
	public void aGzipResponseIsDecodedAndABrokenOneIsReportedNotLeaked() {
		Map<String, Object> zipped = send("GET", "/gzip");
		assertEquals(Map.of("zipped", true), zipped.get("body"));
		IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> send("GET", "/badgzip"));
		assertTrue(thrown.getMessage().startsWith("The response could not be read"));
	}

	private static final Function<String, InetAddress[]> PUBLIC = host -> {
		try {
			return new InetAddress[] { InetAddress.getByName("8.8.8.8") };
		} catch (UnknownHostException e) {
			throw new IllegalStateException(e);
		}
	};

	private static RenderedRequest rendered(String method, String path, Map<String, String> query,
			Map<String, String> headers) {
		return new RenderedRequest(method, path, new java.util.ArrayList<>(query.entrySet()), headers, null, 30);
	}

	// ---- sending ---------------------------------------------------------

	@Test
	public void returnsParsedJsonWholeNumbersAndHidesCookies() {
		Map<String, Object> out = send("GET", "/json");
		assertEquals(200, out.get("status"));
		assertEquals(Boolean.FALSE, out.get("truncated"));
		@SuppressWarnings("unchecked")
		Map<String, Object> body = (Map<String, Object>) out.get("body");
		assertEquals(Boolean.TRUE, body.get("ok"));
		assertEquals(58L, body.get("stars"));
		assertEquals(1.5, body.get("ratio"));
		@SuppressWarnings("unchecked")
		Map<String, String> headers = (Map<String, String>) out.get("headers");
		assertFalse(headers.containsKey("set-cookie"));
		assertEquals("GET", headers.get("x-echo-method"));
	}

	@Test
	public void clientAndServerErrorsAreOrdinaryResponses() {
		assertEquals(404, send("GET", "/missing").get("status"));
		Map<String, Object> boom = send("GET", "/boom");
		assertEquals(500, boom.get("status"));
		assertEquals("broken", boom.get("body"));
	}

	@Test
	public void doesNotFollowRedirects() {
		Map<String, Object> out = send("GET", "/redirect");
		assertEquals(302, out.get("status"));
		@SuppressWarnings("unchecked")
		Map<String, String> headers = (Map<String, String>) out.get("headers");
		assertEquals("/json", headers.get("location"));
	}

	@Test
	public void sendsPatchWithBody() {
		Map<String, Object> out = HttpCallRunner.send(request("PATCH", "/echo", Map.of("Content-Type", "application/json"),
				"{\"a\":1}".getBytes(StandardCharsets.UTF_8)), HttpCallRunner.NODE_MAX_RESPONSE_BYTES);
		assertEquals("application/json|{\"a\":1}", out.get("body"));
	}

	@Test
	public void headReturnsNoBody() {
		Map<String, Object> out = send("HEAD", "/json");
		assertEquals(200, out.get("status"));
		assertNull(out.get("body"));
	}

	@Test
	public void truncatesAtTheCallersLimit() {
		Map<String, Object> out = send("GET", "/big");
		assertEquals(Boolean.TRUE, out.get("truncated"));
		assertEquals(HttpCallRunner.NODE_MAX_RESPONSE_BYTES, ((String) out.get("body")).length());
		Map<String, Object> small = HttpCallRunner.send(request("GET", "/big", Map.of(), null),
				HttpCallRunner.AGENT_MAX_RESPONSE_BYTES);
		assertEquals(HttpCallRunner.AGENT_MAX_RESPONSE_BYTES, ((String) small.get("body")).length());
	}

	@Test
	public void unreachableHostFailsTheCall() {
		HttpCallRunner.PreparedRequest unreachable = new HttpCallRunner.PreparedRequest("GET",
				URI.create("http://127.0.0.1:1/"), new LinkedHashMap<>(), null, Duration.ofSeconds(2));
		assertThrows(IllegalStateException.class,
				() -> HttpCallRunner.send(unreachable, HttpCallRunner.NODE_MAX_RESPONSE_BYTES));
	}

	// ---- destination ---------------------------------------------------------

	@Test
	public void pathAndQueryAreJoinedToTheBaseUrl() {
		assertEquals(URI.create("https://api.example.com/v2/items/7"),
				HttpCallRunner.destination("https://api.example.com/v2/", "/items/7", java.util.List.of()));
		assertEquals(URI.create("https://api.example.com/search?q=a+b&n=1"),
				HttpCallRunner.destination("https://api.example.com", "/search",
						java.util.List.of(Map.entry("q", "a b"), Map.entry("n", "1"))));
		assertEquals(URI.create("https://api.example.com/search?tag=a&tag=b"), HttpCallRunner.destination(
				"https://api.example.com", "/search", java.util.List.of(Map.entry("tag", "a"), Map.entry("tag", "b"))));
	}

	@Test
	public void theCallCannotLeaveTheEnginesHost() {
		assertThrows(IllegalArgumentException.class,
				() -> HttpCallRunner.destination("https://api.example.com", "@evil.example.net/x", java.util.List.of()));
		assertThrows(IllegalArgumentException.class,
				() -> HttpCallRunner.destination("https://api.example.com", ".evil.example.net/x", java.util.List.of()));
	}

	@Test
	public void engineCredentialsBeatTheCallsHeaders() {
		HttpCallRunner.PreparedRequest prepared = HttpCallRunner.prepare("https://api.example.com",
				Map.of("Authorization", "Bearer from-engine"),
				rendered("GET", "/x", Map.of(), Map.of("authorization", "Bearer from-call", "Accept", "text/plain")),
				PUBLIC);
		assertEquals("Bearer from-engine", prepared.headers().get("Authorization"));
		assertFalse(prepared.headers().containsKey("authorization"));
		assertEquals("text/plain", prepared.headers().get("Accept"));
	}

	// ---- addresses ---------------------------------------------------------

	@Test
	public void blocksPrivateAndInternalAddresses() throws Exception {
		for (String literal : List.of("127.0.0.1", "10.1.2.3", "172.16.0.9", "192.168.1.1", "169.254.169.254",
				"100.64.0.1", "0.0.0.0", "::1", "fc00::1", "fe80::1")) {
			assertFalse(HttpCallRunner.isPublic(InetAddress.getByName(literal)), literal);
		}
		assertTrue(HttpCallRunner.isPublic(InetAddress.getByName("8.8.8.8")));
		assertTrue(HttpCallRunner.isPublic(InetAddress.getByName("2606:4700:4700::1111")));
	}

	@Test
	public void rejectsHostThatResolvesToAnInternalAddressEvenAmongPublicOnes() throws Exception {
		InetAddress[] mixed = { InetAddress.getByName("8.8.8.8"), InetAddress.getByName("10.0.0.5") };
		assertThrows(IllegalArgumentException.class,
				() -> HttpCallRunner.checkAddresses("rebind.example.com", host -> mixed));
		InetAddress[] publicOnly = { InetAddress.getByName("8.8.8.8") };
		HttpCallRunner.checkAddresses("example.com", host -> publicOnly);
	}

	@Test
	public void anEngineOnAnInternalAddressIsStillBlocked() {
		Function<String, InetAddress[]> internal = host -> {
			try {
				return new InetAddress[] { InetAddress.getByName("10.0.0.5") };
			} catch (UnknownHostException e) {
				throw new IllegalStateException(e);
			}
		};
		assertThrows(IllegalArgumentException.class, () -> HttpCallRunner.prepare("https://api.example.com", Map.of(),
				rendered("GET", "/x", Map.of(), Map.of()), internal));
	}

	// ---- response helpers --------------------------------------------------

	@Test
	public void visibleHeadersDropSecretsAndPseudoHeaders() {
		Map<String, List<String>> raw = new LinkedHashMap<>();
		raw.put(":status", List.of("200"));
		raw.put("Content-Type", List.of("application/json"));
		raw.put("Set-Cookie", List.of("a=b"));
		raw.put("Authorization", List.of("Bearer x"));
		raw.put("X-Multi", List.of("1", "2"));
		assertEquals(Map.of("content-type", "application/json", "x-multi", "1, 2"), HttpCallRunner.visibleHeaders(raw));
	}

	@Test
	public void jsonThatCannotBeParsedIsReturnedAsText() {
		assertEquals("{not json",
				HttpCallRunner.parseBody("{not json".getBytes(StandardCharsets.UTF_8), "application/json", false));
		assertEquals(Arrays.asList(1L, 2L),
				HttpCallRunner.parseBody("[1,2]".getBytes(StandardCharsets.UTF_8), "application/json", false));
	}

	// ---- internal hosts an administrator allows ------------------------------

	@Test
	public void anAdministratorCanAllowNamedInternalHostsOnly() throws Exception {
		Function<String, InetAddress[]> loopback = host -> {
			try {
				return new InetAddress[] { InetAddress.getByName("127.0.0.1") };
			} catch (UnknownHostException e) {
				throw new IllegalStateException(e);
			}
		};
		try (org.mockito.MockedStatic<prerna.util.Utility> utility = org.mockito.Mockito
				.mockStatic(prerna.util.Utility.class)) {
			utility.when(() -> prerna.util.Utility.getDIHelperProperty(prerna.util.Constants.ALLOWED_INTERNAL_HOSTS))
					.thenReturn("Internal.Corp, other.corp");
			HttpCallRunner.checkAddresses("internal.corp", loopback);
			assertThrows(IllegalArgumentException.class, () -> HttpCallRunner.checkAddresses("evil.example.com", loopback));
		}
		// nothing is allowed when the setting is empty
		try (org.mockito.MockedStatic<prerna.util.Utility> utility = org.mockito.Mockito
				.mockStatic(prerna.util.Utility.class)) {
			assertThrows(IllegalArgumentException.class, () -> HttpCallRunner.checkAddresses("internal.corp", loopback));
		}
	}
}
