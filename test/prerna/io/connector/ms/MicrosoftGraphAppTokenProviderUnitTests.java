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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mockStatic;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.security.HttpHelperUtility;

/**
 * Checks the sign in {@link MicrosoftGraphAppTokenProvider} sends and when it
 * reuses a token, with the HTTP call replaced by a static mock that numbers the
 * tokens it hands out.
 */
class MicrosoftGraphAppTokenProviderUnitTests {

	private final List<String> tokenUrls = new ArrayList<>();
	private final List<Map<String, String>> tokenForms = new ArrayList<>();
	private final MicrosoftGraphAppTokenProvider provider = new MicrosoftGraphAppTokenProvider(" tenant-id ",
			"client-id", "client secret", null);
	private String tokenPrefix = "token-";
	/** Why the token request fails, or null when it gets a token. */
	private String refusal = null;
	private MockedStatic<HttpHelperUtility> http;

	@BeforeEach
	void setup() {
		this.http = mockStatic(HttpHelperUtility.class);
		this.http.when(() -> HttpHelperUtility.postRequestBytesBody(any(), anyString(), anyMap(), any(), any()))
				.thenAnswer(call -> {
					if (this.refusal != null) {
						throw new IllegalArgumentException(this.refusal);
					}
					this.tokenUrls.add(call.getArgument(1));
					byte[] form = call.getArgument(3);
					this.tokenForms.add(decode(new String(form, StandardCharsets.UTF_8)));
					return "{\"access_token\":\"" + this.tokenPrefix + this.tokenForms.size()
							+ "\",\"expires_in\":3600}";
				});
	}

	@AfterEach
	void cleanup() {
		this.http.close();
	}

	private static Map<String, String> decode(String form) {
		Map<String, String> fields = new HashMap<>();
		for (String field : form.split("&")) {
			String[] parts = field.split("=", 2);
			fields.put(URLDecoder.decode(parts[0], StandardCharsets.UTF_8),
					URLDecoder.decode(parts[1], StandardCharsets.UTF_8));
		}
		return fields;
	}

	@Test
	void theSignInSendsTheClientCredentialsToTheTenant() {
		assertEquals("token-1", this.provider.getAccessToken());

		assertEquals(List.of("https://login.microsoftonline.com/tenant-id/oauth2/v2.0/token"), this.tokenUrls);
		assertEquals(List.of(Map.of("grant_type", "client_credentials", "client_id", "client-id", "client_secret",
				"client secret", "scope", "https://graph.microsoft.com/.default")), this.tokenForms);
	}

	@Test
	void theSignInCanAskForAnotherScope() {
		new MicrosoftGraphAppTokenProvider("tenant-id", "client-id", "client secret",
				"https://outlook.office365.com/.default").getAccessToken();

		assertEquals("https://outlook.office365.com/.default", this.tokenForms.get(0).get("scope"));
	}

	@Test
	void callsShareOneToken() {
		this.provider.getAccessToken();

		assertEquals("token-1", this.provider.getAccessToken());
		assertEquals(1, this.tokenForms.size());
	}

	@Test
	void anInvalidatedTokenIsReplaced() {
		this.provider.getAccessToken();

		this.provider.invalidate();

		assertEquals("token-2", this.provider.getAccessToken());
	}

	@Test
	void invalidatingARefusedTokenKeepsTheOneThatReplacedIt() {
		String refused = this.provider.getAccessToken();
		this.provider.invalidate(refused);
		assertEquals("token-2", this.provider.getAccessToken());

		this.provider.invalidate(refused);

		assertEquals("token-2", this.provider.getAccessToken());
	}

	@Test
	void aRefusedSignInGivesMicrosoftsReason() {
		this.refusal = "AADSTS7000215: Invalid client secret provided";

		IllegalStateException error = assertThrows(IllegalStateException.class, this.provider::getAccessToken);

		assertTrue(
				error.getMessage()
						.startsWith("Unable to acquire an app-only Microsoft Graph token for tenant tenant-id."),
				error.getMessage());
		assertTrue(error.getMessage().endsWith("AADSTS7000215: Invalid client secret provided"), error.getMessage());
	}

	@Test
	void theGrantedRolesAreReadFromTheToken() {
		this.tokenPrefix = "header." + Base64.getUrlEncoder().withoutPadding()
				.encodeToString("{\"roles\":[\"Mail.Send\",\"Mail.Read\"]}".getBytes(StandardCharsets.UTF_8)) + ".";

		assertEquals(Set.of("Mail.Send", "Mail.Read"), this.provider.getGrantedRoles());
	}

	@Test
	void everyCredentialIsRequired() {
		assertEquals("A tenant is required to request an app-only Microsoft Graph token.",
				createError(" ", "client-id", "client secret"));
		assertEquals("A client id is required to request an app-only Microsoft Graph token.",
				createError("tenant-id", null, "client secret"));
		assertEquals("A client secret is required to request an app-only Microsoft Graph token.",
				createError("tenant-id", "client-id", ""));
	}

	private static String createError(String tenantId, String clientId, String clientSecret) {
		return assertThrows(IllegalArgumentException.class,
				() -> new MicrosoftGraphAppTokenProvider(tenantId, clientId, clientSecret, null)).getMessage();
	}

}
