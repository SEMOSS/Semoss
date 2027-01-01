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
package prerna.io.connector.ms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hc.core5.util.Timeout;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.HttpHelperUtility;
import prerna.security.HttpStatusException;
import prerna.util.SocialPropertiesUtil;

/**
 * Checks the token trade with Microsoft's endpoint, with the settings and the
 * network replaced here.
 */
class MicrosoftOnBehalfOfUtilsUnitTests {

	private static final String SCOPE = "api://other-app/.default";

	private final Map<String, String> microsoft = new HashMap<>();
	private final List<String> endpoints = new ArrayList<>();
	private final List<Map<String, String>> forms = new ArrayList<>();
	private Object refreshAnswer = "{\"access_token\": \"api-token\", \"expires_in\": 3599}";
	private Object answer = "{\"access_token\": \"api-token\", \"expires_in\": 3599}";
	private MockedStatic<SocialPropertiesUtil> social;
	private MockedStatic<HttpHelperUtility> http;

	@BeforeEach
	void setup() {
		MicrosoftOnBehalfOfUtils.clearCache();
		microsoft.put("client_id", "semoss-app");
		microsoft.put("secret_key", "the-secret");
		microsoft.put("authority", "https://login.example.com/my-tenant");
		SocialPropertiesUtil util = mock(SocialPropertiesUtil.class);
		when(util.getProviderProperty(eq(AuthProvider.MICROSOFT), anyString()))
				.thenAnswer(call -> microsoft.get(call.<String>getArgument(1)));
		social = mockStatic(SocialPropertiesUtil.class);
		social.when(SocialPropertiesUtil::getInstance).thenReturn(util);
		http = mockStatic(HttpHelperUtility.class);
		http.when(() -> HttpHelperUtility.postRequestUrlEncodedBody(anyString(), anyMap(), anyMap(), isNull(),
				isNull(), isNull(), any(Timeout.class))).thenAnswer(call -> {
					endpoints.add(call.getArgument(0));
					forms.add(call.getArgument(2));
					if ("refresh_token".equals(forms.get(forms.size() - 1).get("grant_type"))) {
						if (refreshAnswer instanceof RuntimeException failure) {
							throw failure;
						}
						return refreshAnswer;
					}
					if (answer instanceof RuntimeException failure) {
						throw failure;
					}
					return answer;
				});
	}

	@AfterEach
	void cleanup() {
		social.close();
		http.close();
		MicrosoftOnBehalfOfUtils.clearCache();
	}

	@Test
	void aMissingTokenOrScopeIsRefusedBeforeAnythingIsSent() {
		assertThrows(IllegalArgumentException.class, () -> MicrosoftOnBehalfOfUtils.getToken(" ", SCOPE));
		assertThrows(IllegalArgumentException.class, () -> MicrosoftOnBehalfOfUtils.getToken("ms-token", null));
		assertThrows(IllegalArgumentException.class, () -> MicrosoftOnBehalfOfUtils.getToken("ms-token", " "));
		assertTrue(forms.isEmpty());
	}

	@Test
	void theUsersTokenIsTradedForOneForTheScopeWithTheMicrosoftAppsOwnCredentials() {
		assertEquals("api-token", MicrosoftOnBehalfOfUtils.getToken("ms-token", SCOPE));

		assertEquals(List.of("https://login.example.com/my-tenant/oauth2/v2.0/token"), endpoints);
		Map<String, String> form = forms.get(0);
		assertEquals("urn:ietf:params:oauth:grant-type:jwt-bearer", form.get("grant_type"));
		assertEquals("on_behalf_of", form.get("requested_token_use"));
		assertEquals("ms-token", form.get("assertion"));
		assertEquals(SCOPE, form.get("scope"));
		assertEquals("semoss-app", form.get("client_id"));
		assertEquals("the-secret", form.get("client_secret"));
	}

	private User signedIn(String refreshToken) {
		AccessToken token = new AccessToken();
		token.setAccess_token("graph-token");
		token.setRefresh_token(refreshToken);
		User user = mock(User.class);
		when(user.getAccessToken(AuthProvider.MICROSOFT)).thenReturn(token);
		return user;
	}

	@Test
	void aSignedInUserGetsATokenForSemossOwnApiFromTheirRefreshTokenAndTradesThatNotTheGraphToken() throws Exception {
		assertEquals("api-token", MicrosoftOnBehalfOfUtils.getTokenForUser(signedIn("refresh-1"), SCOPE));

		assertEquals(2, forms.size());
		Map<String, String> refresh = forms.get(0);
		assertEquals("refresh_token", refresh.get("grant_type"));
		assertEquals("refresh-1", refresh.get("refresh_token"));
		assertEquals("semoss-app/.default", refresh.get("scope"));
		assertEquals("semoss-app", refresh.get("client_id"));
		assertEquals("the-secret", refresh.get("client_secret"));
		Map<String, String> exchange = forms.get(1);
		assertEquals("on_behalf_of", exchange.get("requested_token_use"));
		// the Graph token is never the assertion
		assertEquals("api-token", exchange.get("assertion"));
		assertEquals(SCOPE, exchange.get("scope"));
	}

	@Test
	void theApiScopeSettingOverridesTheDefaultAndBothTokensAreKept() throws Exception {
		microsoft.put("api_scope", "api://custom/access_as_user");
		User user = signedIn("refresh-1");

		MicrosoftOnBehalfOfUtils.getTokenForUser(user, SCOPE);
		MicrosoftOnBehalfOfUtils.getTokenForUser(user, SCOPE);

		assertEquals("api://custom/access_as_user", forms.get(0).get("scope"));
		// one refresh and one exchange serve both calls
		assertEquals(2, forms.size());
	}

	@Test
	void aUserWithoutARefreshTokenIsAskedToSignInAgain() {
		SemossPixelException error = assertThrows(SemossPixelException.class,
				() -> MicrosoftOnBehalfOfUtils.getTokenForUser(signedIn(null), SCOPE));
		assertFalse(error.isContinueThreadOfExecution());
		assertTrue(forms.isEmpty());
	}

	@Test
	void microsoftRefusingTheTokenForSemossOwnApiIsReportedWithItsReason() {
		refreshAnswer = new HttpStatusException("POST request to https://x returned HTTP 400. Response body: "
				+ "{\"error\":\"invalid_grant\",\"error_description\":\"AADSTS65001: The user has not consented.\"}",
				400);

		SemossPixelException error = assertThrows(SemossPixelException.class,
				() -> MicrosoftOnBehalfOfUtils.getTokenForUser(signedIn("refresh-1"), SCOPE));

		assertEquals("Microsoft would not issue a token for semoss-app/.default (HTTP 400): invalid_grant: "
				+ "AADSTS65001: The user has not consented..", error.getMessage());
		// nothing was traded
		assertEquals(1, forms.size());
	}

	@Test
	void aTrailingSlashOnTheAuthorityIsFine() {
		microsoft.put("authority", "https://login.example.com/my-tenant/");
		MicrosoftOnBehalfOfUtils.getToken("ms-token", SCOPE);
		assertEquals(List.of("https://login.example.com/my-tenant/oauth2/v2.0/token"), endpoints);
	}

	@Test
	void aTokenIsKeptForTheUserTokenItWasTradedForAndNotForAnother() {
		MicrosoftOnBehalfOfUtils.getToken("ms-token", SCOPE);
		MicrosoftOnBehalfOfUtils.getToken("ms-token", SCOPE);
		assertEquals(1, forms.size());

		answer = "{\"access_token\": \"other-api-token\", \"expires_in\": 3599}";
		assertEquals("other-api-token", MicrosoftOnBehalfOfUtils.getToken("someone-elses", SCOPE));
		assertEquals(2, forms.size());
		// the first user still has their own
		assertEquals("api-token", MicrosoftOnBehalfOfUtils.getToken("ms-token", SCOPE));
		assertEquals(2, forms.size());
	}

	@Test
	void aTokenAboutToExpireIsTradedForAgain() {
		answer = "{\"access_token\": \"short\", \"expires_in\": 30}";
		assertEquals("short", MicrosoftOnBehalfOfUtils.getToken("ms-token", SCOPE));
		assertEquals("short", MicrosoftOnBehalfOfUtils.getToken("ms-token", SCOPE));
		// 30 seconds is inside the minute held back, so it is never reused
		assertEquals(2, forms.size());
	}

	@Test
	void incompleteMicrosoftSettingsAreReportedWithoutTryingMicrosoft() {
		for (String missing : List.of("client_id", "secret_key", "authority")) {
			microsoft.put("client_id", "semoss-app");
			microsoft.put("secret_key", "the-secret");
			microsoft.put("authority", "https://login.example.com/my-tenant");
			microsoft.put(missing, "<PLACEHOLDER>");
			SemossPixelException error = assertThrows(SemossPixelException.class,
					() -> MicrosoftOnBehalfOfUtils.getToken("ms-token", SCOPE), missing);
			assertTrue(error.getMessage().contains("ms_client_id, ms_secret_key and ms_authority"), missing);
		}
		assertTrue(forms.isEmpty());
	}

	@Test
	void microsoftsRefusalIsPassedOnWithItsReasonAndNeverTheSecretOrToken() {
		answer = new HttpStatusException("POST request to https://login.microsoftonline.com/x returned HTTP 400. "
				+ "Response body: {\"error\":\"invalid_grant\",\"error_description\":\"AADSTS50013: Assertion "
				+ "failed signature validation.\\r\\nTrace ID: abc\\r\\nCorrelation ID: def\"}", 400);

		SemossPixelException error = assertThrows(SemossPixelException.class, () -> MicrosoftOnBehalfOfUtils.getToken("ms-token", SCOPE));

		assertEquals("Microsoft would not issue a token for " + SCOPE + " (HTTP 400): invalid_grant: AADSTS50013: Assertion failed "
				+ "signature validation..", error.getMessage());
		assertFalse(error.getMessage().contains("the-secret"));
		assertFalse(error.getMessage().contains("ms-token"));
		assertFalse(error.getMessage().contains("Trace ID"));
	}

	@Test
	void aReasonCutShortOnTheWayHereIsStillReadAsFarAsItGoes() {
		String message = "POST request to https://x returned HTTP 400. Response body: {\"error\":\"invalid_grant\","
				+ "\"error_description\":\"AADSTS50013: Assertion failed signature validation. [Reason - Key was found, "
				+ "but use of the key to verify the signature failed., Thumbprint of key used by client: '', Found key 'Sta";
		String reason = MicrosoftOnBehalfOfUtils.reason(message);
		assertTrue(reason.startsWith(": invalid_grant: AADSTS50013: Assertion failed signature validation."), reason);
		assertFalse(reason.contains("{"), reason);
	}

	@Test
	void anUnreachableMicrosoftAndAnUnreadableAnswerAreReported() {
		answer = new IllegalArgumentException("connect timed out");
		assertEquals("Microsoft could not be reached to get a token for " + SCOPE + ".",
				assertThrows(SemossPixelException.class, () -> MicrosoftOnBehalfOfUtils.getToken("ms-token", SCOPE)).getMessage());
		for (String unreadable : new String[] { "", "not json", "{}", "{\"access_token\": \"\"}",
				"{\"access_token\": \"t\", \"expires_in\": \"soon\"}" }) {
			answer = unreadable;
			assertTrue(assertThrows(SemossPixelException.class, () -> MicrosoftOnBehalfOfUtils.getToken("ms-token", SCOPE), unreadable)
					.getMessage().contains("could not be read"), unreadable);
		}
	}

	@Test
	void aMessageWithNoReasonGivesNoReason() {
		assertEquals("", MicrosoftOnBehalfOfUtils.reason("POST request to https://x returned HTTP 400"));
		assertEquals("", MicrosoftOnBehalfOfUtils.reason(null));
		assertNotEquals("", MicrosoftOnBehalfOfUtils.reason("returned HTTP 500. Response body: plain text"));
	}
}
