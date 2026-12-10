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
package prerna.project.impl;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPublicKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;

import org.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.nimbusds.jose.JWSVerifier;
import com.nimbusds.jose.crypto.ECDSAVerifier;
import com.nimbusds.jose.crypto.RSASSAVerifier;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpServer;

class PrivateKeyJwtTokenProviderUnitTests {

	private static final String CLIENT = "test-service";
	private static final String ASSERTION_AUDIENCE = "https://issuer.example.test/token";
	private static final Instant START = Instant.parse("2026-01-15T12:00:00Z");

	@TempDir Path directory;
	private HttpServer server;
	private final Clock clock = mock(Clock.class, CALLS_REAL_METHODS);
	private final List<Request> requests = new CopyOnWriteArrayList<>();

	private record Request(String method, String contentType, Map<String, String> form) {}
	private record Reply(int status, String body) {}

	@AfterEach
	void stopServer() {
		if (server != null) {
			server.stop(0);
		}
	}

	private static KeyPair generateKey(String type) throws Exception {
		KeyPairGenerator generator = KeyPairGenerator.getInstance(type);
		if ("EC".equals(type)) {
			generator.initialize(new ECGenParameterSpec("secp256r1"));
		} else {
			generator.initialize(2048);
		}
		return generator.generateKeyPair();
	}

	private PrivateKeyJwtTokenProvider provider(KeyPair key, String keyId, IntFunction<Reply> respond) throws IOException {
		Path pem = directory.resolve("test-key.pem");
		String encoded = Base64.getMimeEncoder(64, new byte[] { '\n' }).encodeToString(key.getPrivate().getEncoded());
		Files.writeString(pem, "-----BEGIN PRIVATE KEY-----\n" + encoded + "\n-----END PRIVATE KEY-----\n");
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/token", exchange -> {
			try (exchange) {
				String body = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
				Map<String, String> form = new HashMap<>();
				for (String field : body.split("&")) {
					String[] parts = field.split("=", 2);
					form.put(URLDecoder.decode(parts[0], UTF_8), URLDecoder.decode(parts[1], UTF_8));
				}
				requests.add(new Request(exchange.getRequestMethod(), exchange.getRequestHeaders().getFirst("Content-Type"), form));
				Reply reply = respond.apply(requests.size());
				byte[] bytes = reply.body().getBytes(UTF_8);
				exchange.getResponseHeaders().set("Content-Type", "application/json");
				exchange.sendResponseHeaders(reply.status(), bytes.length);
				exchange.getResponseBody().write(bytes);
			}
		});
		server.start();
		URI uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/token");
		when(clock.instant()).thenReturn(START);
		return new PrivateKeyJwtTokenProvider(uri, CLIENT, ASSERTION_AUDIENCE, "ascend-platform", keyId, pem, clock);
	}

	private static Reply token(int number) {
		return new Reply(200, "{\"access_token\":\"token-" + number + "\",\"expires_in\":300}");
	}

	@ParameterizedTest
	@CsvSource({ "EC,key-1", "RSA,key-1", "EC," })
	void signsFreshClientAssertionsAndPostsTheTwoAudiencesInTheirOwnFields(String type, String keyId) throws Exception {
		KeyPair key = generateKey(type);
		PrivateKeyJwtTokenProvider provider = provider(key, keyId, PrivateKeyJwtTokenProviderUnitTests::token);
		assertEquals("token-1", provider.getAccessToken());
		Request request = requests.get(0);
		assertEquals("POST", request.method());
		assertTrue(request.contentType().startsWith("application/x-www-form-urlencoded"));
		assertEquals("client_credentials", request.form().get("grant_type"));
		assertEquals(CLIENT, request.form().get("client_id"));
		assertEquals("ascend-platform", request.form().get("audience"));
		assertEquals("urn:ietf:params:oauth:client-assertion-type:jwt-bearer", request.form().get("client_assertion_type"));
		assertFalse(request.form().containsKey("client_secret"));

		SignedJWT assertion = SignedJWT.parse(request.form().get("client_assertion"));
		JWSVerifier verifier = key.getPublic() instanceof ECPublicKey ec
				? new ECDSAVerifier(ec) : new RSASSAVerifier((RSAPublicKey) key.getPublic());
		assertTrue(assertion.verify(verifier));
		assertEquals("EC".equals(type) ? "ES256" : "RS256", assertion.getHeader().getAlgorithm().getName());
		assertEquals(keyId, assertion.getHeader().getKeyID());
		assertEquals(keyId != null, new JSONObject(assertion.getParsedParts()[0].decodeToString()).has("kid"));
		JWTClaimsSet claims = assertion.getJWTClaimsSet();
		assertEquals(CLIENT, claims.getIssuer());
		assertEquals(CLIENT, claims.getSubject());
		assertEquals(List.of(ASSERTION_AUDIENCE), claims.getAudience());
		assertEquals(START, claims.getIssueTime().toInstant());
		assertEquals(START.plusSeconds(60), claims.getExpirationTime().toInstant());
		assertNotNull(claims.getJWTID());
		assertFalse(claims.getJWTID().isBlank());

		when(clock.instant()).thenReturn(START.plusSeconds(300));
		assertEquals("token-2", provider.getAccessToken());
		SignedJWT refreshed = SignedJWT.parse(requests.get(1).form().get("client_assertion"));
		assertTrue(refreshed.verify(verifier));
		assertNotNull(refreshed.getJWTClaimsSet().getJWTID());
		assertNotEquals(claims.getJWTID(), refreshed.getJWTClaimsSet().getJWTID());
	}

	@Test
	void concurrentRequestsRefreshOnceThirtySecondsBeforeExpiry() throws Exception {
		PrivateKeyJwtTokenProvider provider = provider(generateKey("EC"), null, PrivateKeyJwtTokenProviderUnitTests::token);
		assertEquals("token-1", provider.getAccessToken());
		when(clock.instant()).thenReturn(START.plusSeconds(269));
		assertEquals("token-1", provider.getAccessToken());
		assertEquals(1, requests.size());

		when(clock.instant()).thenReturn(START.plusSeconds(270));
		int callers = 8;
		CyclicBarrier start = new CyclicBarrier(callers);
		ExecutorService executor = Executors.newFixedThreadPool(callers);
		try {
			List<Future<String>> results = new ArrayList<>();
			for (int i = 0; i < callers; i++) {
				results.add(executor.submit(() -> {
					start.await(5, TimeUnit.SECONDS);
					return provider.getAccessToken();
				}));
			}
			for (Future<String> result : results) {
				assertEquals("token-2", result.get(10, TimeUnit.SECONDS));
			}
			assertEquals(2, requests.size());
		} finally {
			executor.shutdownNow();
		}
	}

	@Test
	void identityRejectionDoesNotExposeTheResponseOrCacheAnError() throws Exception {
		PrivateKeyJwtTokenProvider provider = provider(generateKey("EC"), null, n -> n == 1
				? new Reply(401, "{\"detail\":{\"error\":\"invalid_client\",\"error_description\":\"sensitive-response\"}}")
				: token(n));
		Exception error = assertThrows(Exception.class, provider::getAccessToken);
		for (Throwable cause = error; cause != null; cause = cause.getCause()) {
			String message = String.valueOf(cause.getMessage());
			assertFalse(message.contains("sensitive-response"));
			assertFalse(message.contains(requests.get(0).form().get("client_assertion")));
		}
		assertEquals("token-2", provider.getAccessToken());
	}

	@ParameterizedTest
	@ValueSource(strings = { "", ",\"expires_in\":null", ",\"expires_in\":0", ",\"expires_in\":-1", ",\"expires_in\":1.5",
			",\"expires_in\":\"unknown\"" })
	void rejectsMissingOrInvalidExpiryAndFetchesAgain(String lifetime) throws Exception {
		PrivateKeyJwtTokenProvider provider = provider(generateKey("EC"), null, n -> n == 1
				? new Reply(200, "{\"access_token\":\"sensitive-response\"" + lifetime + "}") : token(n));
		Exception error = assertThrows(Exception.class, provider::getAccessToken);
		for (Throwable cause = error; cause != null; cause = cause.getCause()) {
			assertFalse(String.valueOf(cause.getMessage()).contains("sensitive-response"));
		}
		assertEquals("token-2", provider.getAccessToken());
	}
}
