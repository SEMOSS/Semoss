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
package prerna.io.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import prerna.util.InternalUtility;

/**
 * Checks when {@link OAuthTokenProvider} requests a token and when it reuses
 * one, and the requests it sends, against a token endpoint on a local server
 * that numbers the tokens it hands out.
 */
class OAuthTokenProviderUnitTests {

	private static final Map<String, String> CLIENT_FORM = Map.of("grant_type", "client_credentials");
	private static final Map<String, String> PASSWORD_FORM = Map.of("grant_type", "password", "username", "account",
			"password", "account password", "scope", "read", "client_id", "client-id", "audience", "the-api");
	private static final String WITH_REFRESH_TOKEN = "{\"access_token\":\"token-%d\",\"expires_in\":3600,"
			+ "\"refresh_token\":\"refresh-%d\"}";

	private final AtomicInteger requests = new AtomicInteger();
	/** The form of each token request, in order. */
	private final List<Map<String, String>> forms = new ArrayList<>();
	private final TestClock clock = new TestClock();
	private Properties savedCoreProp;
	private HttpServer server;
	private int status = 200;
	private String response = "{\"access_token\":\"token-%d\",\"expires_in\":3600}";
	private boolean refreshTokensRefused = false;
	private OAuthTokenProvider provider;

	/** A clock that moves only when a test moves it. */
	private static final class TestClock extends Clock {

		private Instant now = Instant.parse("2026-01-01T00:00:00Z");

		private void advance(long seconds) {
			this.now = this.now.plusSeconds(seconds);
		}

		@Override
		public Instant instant() {
			return this.now;
		}

		@Override
		public ZoneId getZone() {
			return ZoneOffset.UTC;
		}

		@Override
		public Clock withZone(ZoneId zone) {
			return this;
		}
	}

	@BeforeEach
	void setup() throws IOException {
		this.savedCoreProp = InternalUtility.getCoreProp();
		InternalUtility.setCoreProp(new Properties());

		this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		this.server.createContext("/token", this::answer);
		this.server.start();
		this.provider = provider(CLIENT_FORM, OAuthTokenProvider.DEFAULT_EXPIRY_BUFFER);
	}

	private OAuthTokenProvider provider(Map<String, String> form, Duration expiryBuffer) {
		return new OAuthTokenProvider("http://127.0.0.1:" + this.server.getAddress().getPort() + "/token", Map.of(),
				form, expiryBuffer, this.clock);
	}

	private void answer(HttpExchange exchange) throws IOException {
		Map<String, String> form = new HashMap<>();
		for (String field : new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8).split("&")) {
			String[] parts = field.split("=", 2);
			form.put(URLDecoder.decode(parts[0], StandardCharsets.UTF_8),
					URLDecoder.decode(parts[1], StandardCharsets.UTF_8));
		}
		this.forms.add(form);

		boolean refused = this.refreshTokensRefused && "refresh_token".equals(form.get("grant_type"));
		byte[] body = (refused ? "{\"error\":\"invalid_grant\"}" : this.response)
				.replace("%d", String.valueOf(this.requests.incrementAndGet())).getBytes(StandardCharsets.UTF_8);
		exchange.sendResponseHeaders(refused ? 400 : this.status, body.length);
		exchange.getResponseBody().write(body);
		exchange.close();
	}

	@AfterEach
	void cleanup() {
		this.server.stop(0);
		InternalUtility.setCoreProp(this.savedCoreProp);
	}

	@Test
	void aTokenIsReusedUntilShortlyBeforeItExpires() {
		assertEquals("token-1", this.provider.getAccessToken());

		this.clock.advance(3600 - OAuthTokenProvider.DEFAULT_EXPIRY_BUFFER.toSeconds() - 1);
		assertEquals("token-1", this.provider.getAccessToken());

		this.clock.advance(1);
		assertEquals("token-2", this.provider.getAccessToken());
		assertEquals(2, this.requests.get());
	}

	@Test
	void aTokenIsReplacedAsEarlyAsTheCallerAsks() {
		this.provider = provider(CLIENT_FORM, Duration.ofMinutes(5));
		this.provider.getAccessToken();

		this.clock.advance(3600 - 300 - 1);
		assertEquals("token-1", this.provider.getAccessToken());

		this.clock.advance(1);
		assertEquals("token-2", this.provider.getAccessToken());
	}

	@Test
	void aLifetimeSentAsTextIsRead() {
		this.response = "{\"access_token\":\"token-%d\",\"expires_in\":\"3600\"}";
		this.provider.getAccessToken();

		this.clock.advance(OAuthTokenProvider.DEFAULT_LIFETIME_SECONDS);

		assertEquals("token-1", this.provider.getAccessToken());
	}

	@Test
	void aTokenWithoutALifetimeIsReusedForTheDefaultOne() {
		this.response = "{\"access_token\":\"token-%d\"}";
		this.provider.getAccessToken();

		this.clock.advance(
				OAuthTokenProvider.DEFAULT_LIFETIME_SECONDS - OAuthTokenProvider.DEFAULT_EXPIRY_BUFFER.toSeconds() - 1);
		assertEquals("token-1", this.provider.getAccessToken());

		this.clock.advance(1);
		assertEquals("token-2", this.provider.getAccessToken());
	}

	@Test
	void aShortLivedTokenIsReusedForHalfItsLife() {
		this.response = "{\"access_token\":\"token-%d\",\"expires_in\":20}";
		this.provider.getAccessToken();

		this.clock.advance(9);
		assertEquals("token-1", this.provider.getAccessToken());

		this.clock.advance(1);
		assertEquals("token-2", this.provider.getAccessToken());
	}

	@Test
	void aDiscardedTokenIsReplaced() {
		this.provider.discard(this.provider.getAccessToken());

		assertEquals("token-2", this.provider.getAccessToken());
	}

	@Test
	void discardingATokenThatWasAlreadyReplacedKeepsTheNewOne() {
		String refused = this.provider.getAccessToken();
		this.provider.discard(refused);
		this.provider.getAccessToken();

		this.provider.discard(refused);

		assertEquals("token-2", this.provider.getAccessToken());
		assertEquals(2, this.requests.get());
	}

	@Test
	void theTokenInHandCanBeDiscardedWithoutNamingIt() {
		this.provider.getAccessToken();

		this.provider.discard();

		assertEquals("token-2", this.provider.getAccessToken());
	}

	@Test
	void aRefreshTokenGetsTheNextToken() {
		this.provider = provider(PASSWORD_FORM, OAuthTokenProvider.DEFAULT_EXPIRY_BUFFER);
		this.response = WITH_REFRESH_TOKEN;
		this.provider.getAccessToken();

		this.clock.advance(3600);

		assertEquals("token-2", this.provider.getAccessToken());
		assertEquals(PASSWORD_FORM, this.forms.get(0));
		assertEquals(Map.of("grant_type", "refresh_token", "refresh_token", "refresh-1", "client_id", "client-id",
				"audience", "the-api"), this.forms.get(1));
	}

	@Test
	void aNewRefreshTokenReplacesTheOneInHand() {
		this.response = WITH_REFRESH_TOKEN;
		this.provider.getAccessToken();
		this.clock.advance(3600);
		this.provider.getAccessToken();

		this.clock.advance(3600);
		this.provider.getAccessToken();

		assertEquals("refresh-2", this.forms.get(2).get("refresh_token"));
	}

	@Test
	void aRefreshTokenStaysInUseWhenNoNewOneIsReturned() {
		String withoutRefreshToken = this.response;
		this.response = WITH_REFRESH_TOKEN;
		this.provider.getAccessToken();
		this.response = withoutRefreshToken;
		this.clock.advance(3600);
		this.provider.getAccessToken();

		this.clock.advance(3600);
		this.provider.getAccessToken();

		assertEquals("refresh-1", this.forms.get(2).get("refresh_token"));
	}

	@Test
	void aRefusedRefreshTokenIsFollowedByASignIn() {
		this.provider = provider(PASSWORD_FORM, OAuthTokenProvider.DEFAULT_EXPIRY_BUFFER);
		this.response = WITH_REFRESH_TOKEN;
		this.provider.getAccessToken();
		this.refreshTokensRefused = true;

		this.clock.advance(3600);

		assertEquals("token-3", this.provider.getAccessToken());
		assertEquals("refresh_token", this.forms.get(1).get("grant_type"));
		assertEquals(PASSWORD_FORM, this.forms.get(2));
	}

	@Test
	void aDiscardedTokenIsReplacedByASignInAndNotItsRefreshToken() {
		this.response = WITH_REFRESH_TOKEN;

		this.provider.discard(this.provider.getAccessToken());
		this.provider.getAccessToken();

		assertEquals(CLIENT_FORM, this.forms.get(1));
	}

	@Test
	void aRefusedSignInSaysWhy() {
		this.status = 401;
		this.response = "{\"error\":\"invalid_client\"}";

		IllegalArgumentException error = assertThrows(IllegalArgumentException.class, this.provider::getAccessToken);

		assertTrue(error.getMessage().startsWith("Could not get an access token. "), error.getMessage());
		assertTrue(error.getMessage().contains("returned HTTP 401"), error.getMessage());
		assertTrue(error.getMessage().contains("invalid_client"), error.getMessage());
	}

	@Test
	void aResponseWithoutATokenGivesTheReasonInIt() {
		this.response = "{\"error\":\"invalid_scope\",\"error_description\":\"Unknown scope\"}";

		IllegalArgumentException error = assertThrows(IllegalArgumentException.class, this.provider::getAccessToken);

		assertTrue(error.getMessage().endsWith("did not return an access token: Unknown scope"), error.getMessage());
	}

	@Test
	void aResponseThatIsNotJsonIsReported() {
		this.response = "<html>Sign in</html>";

		IllegalArgumentException error = assertThrows(IllegalArgumentException.class, this.provider::getAccessToken);

		assertTrue(error.getMessage().endsWith("did not return JSON"), error.getMessage());
	}

}
