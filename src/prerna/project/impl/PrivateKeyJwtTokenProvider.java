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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.PrivateKey;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.RSAPrivateKey;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.JWSSigner;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.Curve;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;

import prerna.util.k8s.PemKeys;

/** Exchanges private_key_jwt assertions for bearer tokens for one remote MCP connection. */
final class PrivateKeyJwtTokenProvider {

	private static final Duration TIMEOUT = Duration.ofSeconds(15);
	private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(TIMEOUT)
			.followRedirects(HttpClient.Redirect.NEVER).build();
	private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
	private static final int MAX_RESPONSE_BYTES = 64 * 1024;
	private static final Pattern BEARER_TOKEN = Pattern.compile("[A-Za-z0-9._~+/-]+=*");

	private final URI tokenEndpoint;
	private final String clientId;
	private final String assertionAudience;
	private final String tokenAudience;
	private final String keyId;
	private final Path privateKeyFile;
	private final Clock clock;
	private volatile CachedToken cached;

	private record CachedToken(String value, Instant refreshAt) {
	}

	PrivateKeyJwtTokenProvider(URI tokenEndpoint, String clientId, String assertionAudience, String tokenAudience,
			String keyId, Path privateKeyFile, Clock clock) {
		this.tokenEndpoint = tokenEndpoint;
		this.clientId = clientId;
		this.assertionAudience = assertionAudience;
		this.tokenAudience = tokenAudience;
		this.keyId = keyId;
		this.privateKeyFile = privateKeyFile;
		this.clock = clock;
	}

	String getAccessToken() {
		CachedToken current = cached;
		if (current != null && clock.instant().isBefore(current.refreshAt())) {
			return current.value();
		}
		synchronized (this) {
			Instant now = clock.instant();
			current = cached;
			if (current == null || !now.isBefore(current.refreshAt())) {
				cached = null;
				current = exchange(now);
				cached = current;
			}
			return current.value();
		}
	}

	private CachedToken exchange(Instant now) {
		String form = "grant_type=client_credentials&client_id=" + URLEncoder.encode(clientId, UTF_8)
				+ "&client_assertion_type=urn%3Aietf%3Aparams%3Aoauth%3Aclient-assertion-type%3Ajwt-bearer"
				+ "&client_assertion=" + URLEncoder.encode(signAssertion(now), UTF_8);
		if (tokenAudience != null && !tokenAudience.isBlank()) {
			form += "&audience=" + URLEncoder.encode(tokenAudience, UTF_8);
		}
		byte[] body = post(form);
		try {
			JsonNode response = JSON.readTree(body);
			if (response == null || !response.isObject()) {
				throw new IllegalStateException("The MCP token endpoint returned an invalid token response.");
			}
			JsonNode token = response.path("access_token");
			JsonNode lifetime = response.path("expires_in");
			if (!token.isTextual() || !BEARER_TOKEN.matcher(token.textValue()).matches()) {
				throw new IllegalStateException("The MCP token endpoint returned an invalid access_token.");
			}
			if (!lifetime.isIntegralNumber() || !lifetime.canConvertToLong() || lifetime.longValue() <= 0) {
				throw new IllegalStateException("The MCP token endpoint returned an invalid expires_in.");
			}
			long ttl = lifetime.longValue();
			Instant expiresAt = now.plusSeconds(ttl);
			if (!clock.instant().isBefore(expiresAt)) {
				throw new IllegalStateException("The MCP access token expired during the exchange.");
			}
			return new CachedToken(token.textValue(), expiresAt.minusSeconds(Math.min(30, ttl / 2)));
		} catch (IOException | ArithmeticException | DateTimeException e) {
			throw new IllegalStateException("The MCP token endpoint returned an invalid token response.");
		}
	}

	private String signAssertion(Instant now) {
		try {
			// Reopen the mounted key on each mint so rotating it needs no JVM restart.
			String pem = Files.readString(privateKeyFile).strip();
			if (!pem.startsWith("-----BEGIN PRIVATE KEY-----") || !pem.endsWith("-----END PRIVATE KEY-----")) {
				throw new IllegalStateException("The MCP signing key must be an unencrypted PKCS#8 PEM.");
			}
			PrivateKey key = PemKeys.privateKey(pem, "MCP signing key");
			JWSAlgorithm algorithm;
			JWSSigner signer;
			if (key instanceof ECPrivateKey ec && Curve.P_256.equals(Curve.forECParameterSpec(ec.getParams()))) {
				algorithm = JWSAlgorithm.ES256;
				signer = new ECDSASigner(ec);
			} else if (key instanceof RSAPrivateKey rsa && rsa.getModulus().bitLength() >= 2048) {
				algorithm = JWSAlgorithm.RS256;
				signer = new RSASSASigner(rsa);
			} else {
				throw new IllegalStateException("The MCP signing key must be P-256 EC or at least 2048-bit RSA.");
			}
			JWSHeader.Builder header = new JWSHeader.Builder(algorithm);
			if (keyId != null && !keyId.isBlank()) {
				header.keyID(keyId);
			}
			JWTClaimsSet claims = new JWTClaimsSet.Builder().issuer(clientId).subject(clientId)
					.audience(assertionAudience).issueTime(Date.from(now)).expirationTime(Date.from(now.plusSeconds(60)))
					.jwtID(UUID.randomUUID().toString()).build();
			SignedJWT jwt = new SignedJWT(header.build(), claims);
			jwt.sign(signer);
			return jwt.serialize();
		} catch (IOException | IllegalArgumentException | JOSEException e) {
			throw new IllegalStateException("Could not read the MCP signing key or sign the client assertion.");
		}
	}

	private byte[] post(String form) {
		HttpRequest request = HttpRequest.newBuilder(tokenEndpoint).timeout(TIMEOUT)
				.header("Content-Type", "application/x-www-form-urlencoded").header("Accept", "application/json")
				.POST(HttpRequest.BodyPublishers.ofString(form)).build();
		ByteArrayOutputStream body = new ByteArrayOutputStream();
		var exchange = HTTP.sendAsync(request, info -> {
			if (info.statusCode() != 200) {
				return HttpResponse.BodySubscribers.discarding();
			}
			return HttpResponse.BodySubscribers.ofByteArrayConsumer(chunk -> chunk.ifPresent(bytes -> {
				if (bytes.length > MAX_RESPONSE_BYTES - body.size()) {
					throw new IllegalStateException("Oversized MCP token response.");
				}
				body.writeBytes(bytes);
			}));
		});
		try {
			// Bound time spent receiving the body as well as waiting for response headers.
			int status = exchange.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).statusCode();
			if (status == 401) {
				throw new IllegalStateException("The MCP token endpoint rejected client authentication (HTTP 401). "
						+ "Check the client ID, registered signing key and key ID, and assertion audience.");
			}
			if (status != 200) {
				throw new IllegalStateException("The MCP token endpoint returned HTTP " + status + ".");
			}
			return body.toByteArray();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("The MCP token exchange was interrupted.");
		} catch (TimeoutException | ExecutionException e) {
			throw new IllegalStateException("Could not complete the MCP token exchange.");
		} finally {
			exchange.cancel(true);
		}
	}
}
