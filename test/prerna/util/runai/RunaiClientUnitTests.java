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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonObject;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import prerna.util.runai.RunaiSettings.StopMode;
import prerna.util.runai.RunaiSettings.TokenApiVersion;

class RunaiClientUnitTests {

	private HttpServer server;

	@AfterEach
	void tearDown() {
		if (this.server != null) {
			this.server.stop(0);
		}
	}

	private static final class MutableClock extends Clock {
		private Instant now;

		MutableClock(Instant start) {
			this.now = start;
		}

		void advanceSeconds(long seconds) {
			this.now = this.now.plusSeconds(seconds);
		}

		@Override
		public ZoneOffset getZone() {
			return ZoneOffset.UTC;
		}

		@Override
		public Clock withZone(java.time.ZoneId zone) {
			return this;
		}

		@Override
		public Instant instant() {
			return this.now;
		}
	}

	private RunaiSettings.Config config(URI uri, TokenApiVersion version) {
		return new RunaiSettings.Config(uri, "svc-client", "top-secret", version, null, null, null, StopMode.DELETE,
				null, 5, 10);
	}

	private static void writeJson(HttpExchange exchange, int code, String body) throws IOException {
		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", "application/json");
		exchange.sendResponseHeaders(code, bytes.length);
		try (OutputStream out = exchange.getResponseBody()) {
			out.write(bytes);
		}
	}

	@Test
	void cachesV2OAuthTokenRefreshesOnExpiryAndRetriesOnceOn401() throws Exception {
		AtomicInteger tokenCalls = new AtomicInteger();
		AtomicInteger apiCalls = new AtomicInteger();
		AtomicReference<String> lastTokenBody = new AtomicReference<>();
		AtomicReference<String> lastTokenContentType = new AtomicReference<>();

		this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		this.server.createContext("/api/v2/token", exchange -> {
			int n = tokenCalls.incrementAndGet();
			lastTokenContentType.set(exchange.getRequestHeaders().getFirst("Content-Type"));
			lastTokenBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
			writeJson(exchange, 200,
					"{\"access_token\":\"tok-" + n + "\",\"token_type\":\"Bearer\",\"expires_in\":300}");
		});
		this.server.createContext("/api/v1/workloads", exchange -> {
			int call = apiCalls.incrementAndGet();
			String auth = exchange.getRequestHeaders().getFirst("Authorization");
			if (call == 2) {
				// Simulate a revoked token -> client should invalidate and retry once with tok-2
				writeJson(exchange, 401, "{\"code\":401,\"message\":\"token expired\"}");
				return;
			}
			writeJson(exchange, 200, "{\"auth\":\"" + auth + "\",\"workloads\":[]}");
		});
		this.server.start();

		MutableClock clock = new MutableClock(Instant.parse("2026-12-08T10:00:00Z"));
		URI uri = URI.create("http://127.0.0.1:" + this.server.getAddress().getPort());
		try (RunaiClient client = new RunaiClient(config(uri, TokenApiVersion.V2), clock)) {
			JsonObject first = client.get(RunaiClient.path("api", "v1", "workloads"));
			assertEquals("Bearer tok-1", RunaiJson.str(first, "auth"));
			assertEquals(1, tokenCalls.get());
			assertTrue(lastTokenContentType.get().startsWith("application/x-www-form-urlencoded"));
			assertTrue(lastTokenBody.get().contains("grant_type=client_credentials"));
			assertTrue(lastTokenBody.get().contains("client_id=svc-client"));

			// Call 2 gets 401 -> refreshes to tok-2 and retries transparently
			JsonObject second = client.get(RunaiClient.path("api", "v1", "workloads"));
			assertEquals("Bearer tok-2", RunaiJson.str(second, "auth"));
			assertEquals(2, tokenCalls.get());

			// Within TTL -> still cached tok-2
			clock.advanceSeconds(120);
			JsonObject third = client.get(RunaiClient.path("api", "v1", "workloads"));
			assertEquals("Bearer tok-2", RunaiJson.str(third, "auth"));
			assertEquals(2, tokenCalls.get());

			// Past effective TTL (300 - 60 = 240s) -> refreshes to tok-3
			clock.advanceSeconds(130);
			JsonObject fourth = client.get(RunaiClient.path("api", "v1", "workloads"));
			assertEquals("Bearer tok-3", RunaiJson.str(fourth, "auth"));
			assertEquals(3, tokenCalls.get());
		}
	}

	@Test
	void supportsV1JsonTokenFallback() throws Exception {
		AtomicReference<String> bodyRef = new AtomicReference<>();
		this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		this.server.createContext("/api/v1/token", exchange -> {
			bodyRef.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
			writeJson(exchange, 200, "{\"accessToken\":\"legacy-tok\",\"expiresIn\":3600}");
		});
		this.server.createContext("/api/v1/clusters", exchange -> {
			assertEquals("Bearer legacy-tok", exchange.getRequestHeaders().getFirst("Authorization"));
			writeJson(exchange, 200, "[{\"uuid\":\"c-1\",\"name\":\"prod\"}]");
		});
		this.server.start();

		URI uri = URI.create("http://127.0.0.1:" + this.server.getAddress().getPort());
		try (RunaiClient client = new RunaiClient(config(uri, TokenApiVersion.V1))) {
			JsonObject clusters = client.get(RunaiClient.path("api", "v1", "clusters"));
			assertEquals("c-1", RunaiJson.str(RunaiJson.objects(clusters, "items").get(0), "uuid"));
			assertTrue(bodyRef.get().contains("\"grantType\":\"client_credentials\""));
		}
	}

	@Test
	void encodesPathSegmentsRepeatsQueryParamsAndPaginatesBothFormats() throws Exception {
		AtomicReference<String> lastRawPath = new AtomicReference<>();
		AtomicReference<String> lastQuery = new AtomicReference<>();
		this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		this.server.createContext("/api/v2/token",
				exchange -> writeJson(exchange, 200, "{\"access_token\":\"tok\",\"expires_in\":3600}"));
		this.server.createContext("/api/v1/workloads", exchange -> {
			lastRawPath.set(exchange.getRequestURI().getRawPath());
			lastQuery.set(exchange.getRequestURI().getRawQuery());
			String q = exchange.getRequestURI().getQuery();
			if (q != null && q.contains("offset=2")) {
				writeJson(exchange, 200, "{\"workloads\":[{\"id\":\"w-3\"}]}");
			} else {
				writeJson(exchange, 200, "{\"next\":2,\"workloads\":[{\"id\":\"w-1\"},{\"id\":\"w-2\"}]}");
			}
		});
		this.server.createContext("/api/v1/workload-templates/inferences", exchange -> {
			String q = exchange.getRequestURI().getQuery();
			if (q != null && q.contains("offset=1")) {
				writeJson(exchange, 200, "{\"entries\":[{\"meta\":{\"id\":\"t-2\"}}],\"pagination\":{}}");
			} else {
				writeJson(exchange, 200,
						"{\"entries\":[{\"meta\":{\"id\":\"t-1\"}}],\"pagination\":{\"nextOffset\":1}}");
			}
		});
		this.server.start();

		URI uri = URI.create("http://127.0.0.1:" + this.server.getAddress().getPort());
		try (RunaiClient client = new RunaiClient(config(uri, TokenApiVersion.V2))) {
			List<JsonObject> workloads = client.getAllPages(
					RunaiClient.path("api", "v1", "workloads").query("filterBy", "type=@Inference")
							.query("filterBy", "projectId==1"),
					"workloads", 2);
			assertEquals(3, workloads.size());
			assertTrue(lastQuery.get().contains("filterBy=type%3D%40Inference"));
			assertTrue(lastQuery.get().contains("filterBy=projectId%3D%3D1"));

			List<JsonObject> templates = client
					.getAllPages(RunaiClient.path("api", "v1", "workload-templates", "inferences"), "entries", 1);
			assertEquals(2, templates.size());

			// Encoded path segment prevents traversal
			client.get(RunaiClient.path("api", "v1", "workloads", "../secrets"));
			assertEquals("/api/v1/workloads/..%2Fsecrets", lastRawPath.get());
		}
	}

	@Test
	void mapsRunaiErrorsAndRetriesTransient503OnGet() throws Exception {
		AtomicInteger attempts = new AtomicInteger();
		this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		this.server.createContext("/api/v2/token",
				exchange -> writeJson(exchange, 200, "{\"access_token\":\"tok\",\"expires_in\":3600}"));
		this.server.createContext("/api/v1/flaky", exchange -> {
			if (attempts.incrementAndGet() == 1) {
				writeJson(exchange, 503, "{\"code\":503,\"message\":\"temporarily unavailable\"}");
			} else {
				writeJson(exchange, 200, "{\"ok\":true}");
			}
		});
		this.server.createContext("/api/v1/bad", exchange -> writeJson(exchange, 400,
				"{\"code\":400,\"message\":\"Invalid workload\",\"details\":\"name is required\"}"));
		this.server.start();

		URI uri = URI.create("http://127.0.0.1:" + this.server.getAddress().getPort());
		try (RunaiClient client = new RunaiClient(config(uri, TokenApiVersion.V2))) {
			JsonObject ok = client.get(RunaiClient.path("api", "v1", "flaky"));
			assertTrue(RunaiJson.isTrue(ok, "ok"));
			assertEquals(2, attempts.get());

			RunaiApiException err = assertThrows(RunaiApiException.class,
					() -> client.get(RunaiClient.path("api", "v1", "bad")));
			assertEquals(400, err.getCode());
			assertEquals("name is required", err.getDetails());
			assertTrue(err.getMessage().contains("Invalid workload"));
			assertTrue(err.getMessage().contains("name is required"));
		}
	}
}
