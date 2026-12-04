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
package prerna.io.connector.ms.agent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static prerna.io.connector.ms.agent.AgentFixtures.AGENT;
import static prerna.io.connector.ms.agent.AgentFixtures.BLUEPRINT;
import static prerna.io.connector.ms.agent.AgentFixtures.ENDPOINT;
import static prerna.io.connector.ms.agent.AgentFixtures.msLogin;
import static prerna.io.connector.ms.agent.AgentFixtures.profile;
import static prerna.io.connector.ms.agent.AgentFixtures.provider;
import static prerna.io.connector.ms.agent.AgentFixtures.user;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

import prerna.auth.User;
import prerna.io.connector.ms.agent.AgentFixtures.FakeEntra;

class MicrosoftAgentTokenProviderUnitTests {

	private static final String EXCHANGE = "api://AzureADTokenExchange/.default";
	private static final String JWT_BEARER = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";

	@Test
	void autonomousExchangesTheBlueprintTokenForAnAgentToken() {
		FakeEntra entra = new FakeEntra();
		assertEquals("T2", provider(entra).getGraphToken(profile(), null));
		assertEquals(List.of(ENDPOINT, ENDPOINT), entra.urls);
		assertEquals(Map.of("client_id", BLUEPRINT, "scope", EXCHANGE, "grant_type", "client_credentials",
				"fmi_path", AGENT, "client_secret", "s3cret"), entra.forms.get(0));
		assertEquals(Map.of("client_id", AGENT, "scope", "https://graph.microsoft.com/.default", "grant_type",
				"client_credentials", "client_assertion_type", JWT_BEARER, "client_assertion", "T1"),
				entra.forms.get(1));
	}

	@Test
	void agentUserSendsBothExchangeTokens() {
		FakeEntra entra = new FakeEntra();
		MicrosoftAgentProfile profile = profile("ms_agent_ops_flow", "agent_user", "ms_agent_ops_agent_user",
				"33333333-3333-3333-3333-333333333333");
		assertEquals("T3", provider(entra).getGraphToken(profile, null));
		Map<String, String> t2 = entra.forms.get(1);
		assertEquals(EXCHANGE, t2.get("scope"));
		assertEquals("T1", t2.get("client_assertion"));
		Map<String, String> fic = entra.forms.get(2);
		assertEquals("user_fic", fic.get("grant_type"));
		assertEquals("T1", fic.get("client_assertion"));
		assertEquals("T2", fic.get("user_federated_identity_credential"));
		assertEquals("33333333-3333-3333-3333-333333333333", fic.get("user_id"));
		assertFalse(fic.containsKey("username"));

		FakeEntra byName = new FakeEntra();
		provider(byName).getGraphToken(profile("ms_agent_ops_flow", "agent_user", "ms_agent_ops_agent_user",
				"agent@contoso.com"), null);
		assertEquals("agent@contoso.com", byName.forms.get(2).get("username"));
	}

	@Test
	void onBehalfOfRedeemsTheUsersRefreshTokenForTheBlueprint() {
		FakeEntra entra = new FakeEntra();
		Map<String, String> social = new HashMap<>();
		social.put("ms_client_id", "semoss-app");
		social.put("ms_secret_key", "semoss-secret");
		social.put("ms_tenant", "contoso.onmicrosoft.com");
		MicrosoftAgentTokenProvider tokens = provider(entra, social, new HashMap<>(), null);
		User ada = user("ada@contoso.com", msLogin("ada-refresh"));

		assertEquals("T3", tokens.getGraphToken(profile("ms_agent_ops_flow", "obo"), ada));
		Map<String, String> redeem = entra.forms.get(0);
		assertEquals(Map.of("client_id", "semoss-app", "grant_type", "refresh_token", "refresh_token",
				"ada-refresh", "scope", "api://" + BLUEPRINT + "/access_as_user", "client_secret", "semoss-secret"),
				redeem);
		Map<String, String> obo = entra.forms.get(2);
		assertEquals("urn:ietf:params:oauth:grant-type:jwt-bearer", obo.get("grant_type"));
		assertEquals("T1", obo.get("assertion"));
		assertEquals("on_behalf_of", obo.get("requested_token_use"));
		assertEquals("T2", obo.get("client_assertion"));
		assertEquals(AGENT, obo.get("client_id"));
	}

	@Test
	void onBehalfOfNeedsARefreshToken() {
		Map<String, String> social = Map.of("ms_client_id", "semoss-app", "ms_tenant", "contoso.onmicrosoft.com");
		MicrosoftAgentTokenProvider tokens = provider(new FakeEntra(), social, Map.of(), null);
		IllegalStateException e = assertThrows(IllegalStateException.class,
				() -> tokens.getGraphToken(profile("ms_agent_ops_flow", "obo"), user("ada@contoso.com", msLogin(null))));
		assertTrue(e.getMessage().contains("offline_access"));
	}

	@Test
	void onBehalfOfTokensAreCachedPerUser() {
		FakeEntra entra = new FakeEntra();
		Map<String, String> social = Map.of("ms_client_id", "semoss-app", "ms_tenant", "contoso.onmicrosoft.com");
		MicrosoftAgentTokenProvider tokens = provider(entra, social, Map.of(), null);
		MicrosoftAgentProfile obo = profile("ms_agent_ops_flow", "obo");
		User ada = user("ada@contoso.com", msLogin("r1"));
		User bob = user("bob@contoso.com", msLogin("r2"));
		String adaToken = tokens.getGraphToken(obo, ada);
		assertEquals(adaToken, tokens.getGraphToken(obo, ada));
		int asked = entra.forms.size();
		tokens.getGraphToken(obo, bob);
		// bob's assertion and token; the blueprint's exchange token is shared
		assertEquals(asked + 2, entra.forms.size());
	}

	@Test
	void tokensAreCachedUntilInvalidated() {
		FakeEntra entra = new FakeEntra();
		MicrosoftAgentTokenProvider tokens = provider(entra);
		MicrosoftAgentProfile profile = profile();
		assertEquals(tokens.getGraphToken(profile, null), tokens.getGraphToken(profile, null));
		assertEquals(2, entra.forms.size());
		tokens.invalidate(profile, null);
		tokens.getGraphToken(profile, null);
		assertEquals(4, entra.forms.size());
		// a changed setting is a different profile, so not served from the cache
		tokens.getGraphToken(profile("ms_agent_ops_agent_identity_id", "other-agent"), null);
		assertEquals(6, entra.forms.size());
	}

	@Test
	void aRefusalNamesTheStep() {
		FakeEntra entra = new FakeEntra();
		entra.refuseAt = 1;
		IllegalStateException e = assertThrows(IllegalStateException.class,
				() -> provider(entra).getGraphToken(profile(), null));
		assertTrue(e.getMessage().contains("blueprint exchange token"), e.getMessage());
		assertTrue(e.getMessage().contains("'ops'"));
	}

	@Test
	void aManagedIdentityTokenIsTheBlueprintsAssertion() {
		FakeEntra entra = new FakeEntra();
		Map<String, Object> seen = new LinkedHashMap<>();
		MicrosoftAgentTokenProvider tokens = provider(entra, Map.of(), Map.of(), (url, headers) -> {
			seen.put("url", url);
			seen.put("headers", headers);
			return "{\"access_token\":\"MI\"}";
		});
		tokens.getGraphToken(profile("ms_agent_ops_blueprint_secret", null, "ms_agent_ops_blueprint_managed_identity",
				"aaaa-uami"), null);
		assertTrue(seen.get("url").toString().startsWith("http://169.254.169.254/metadata/identity/oauth2/token"));
		assertTrue(seen.get("url").toString().contains("resource=api%3A%2F%2FAzureADTokenExchange"));
		assertTrue(seen.get("url").toString().endsWith("&client_id=aaaa-uami"));
		assertEquals(Map.of("Metadata", "true"), seen.get("headers"));
		assertEquals("MI", entra.forms.get(0).get("client_assertion"));
		assertEquals(JWT_BEARER, entra.forms.get(0).get("client_assertion_type"));
		assertFalse(entra.forms.get(0).containsKey("client_secret"));
	}

	@Test
	void appServiceManagedIdentityUsesItsOwnEndpoint() {
		Map<String, Object> seen = new LinkedHashMap<>();
		MicrosoftAgentTokenProvider tokens = provider(new FakeEntra(), Map.of(),
				Map.of("IDENTITY_ENDPOINT", "http://localhost:4141/msi/token", "IDENTITY_HEADER", "h"),
				(url, headers) -> {
					seen.put("url", url);
					seen.put("headers", headers);
					return "{\"access_token\":\"MI\"}";
				});
		tokens.getGraphToken(profile("ms_agent_ops_blueprint_secret", null, "ms_agent_ops_blueprint_managed_identity",
				"system"), null);
		assertTrue(seen.get("url").toString().startsWith("http://localhost:4141/msi/token?api-version=2019-08-01"));
		assertFalse(seen.get("url").toString().contains("client_id"));
		assertEquals(Map.of("X-IDENTITY-HEADER", "h"), seen.get("headers"));
	}

	@Test
	void aCertificateSignsTheBlueprintsAssertion(@TempDir Path dir) throws Exception {
		KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
		generator.initialize(2048);
		KeyPair pair = generator.generateKeyPair();
		Path pem = dir.resolve("blueprint.pem");
		Files.writeString(pem, "-----BEGIN PRIVATE KEY-----\n"
				+ Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII))
						.encodeToString(pair.getPrivate().getEncoded())
				+ "\n-----END PRIVATE KEY-----\n");

		FakeEntra entra = new FakeEntra();
		provider(entra).getGraphToken(profile("ms_agent_ops_blueprint_secret", null,
				"ms_agent_ops_blueprint_certificate_path", pem.toString(), "ms_agent_ops_blueprint_certificate_thumbprint",
				"0A:1B:2C:3D"), null);
		String assertion = entra.forms.get(0).get("client_assertion");
		String[] parts = assertion.split("\\.");
		assertEquals(3, parts.length);
		Signature rsa = Signature.getInstance("SHA256withRSA");
		rsa.initVerify(pair.getPublic());
		rsa.update((parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII));
		assertTrue(rsa.verify(Base64.getUrlDecoder().decode(parts[2])));
		Map<String, Object> header = json(parts[0]);
		Map<String, Object> claims = json(parts[1]);
		assertEquals("RS256", header.get("alg"));
		assertEquals("ChssPQ", header.get("x5t"));
		assertEquals(BLUEPRINT, claims.get("iss"));
		assertEquals(BLUEPRINT, claims.get("sub"));
		assertEquals(ENDPOINT, claims.get("aud"));
		assertEquals(JWT_BEARER, entra.forms.get(0).get("client_assertion_type"));
	}

	private static Map<String, Object> json(String part) {
		return new Gson().fromJson(new String(Base64.getUrlDecoder().decode(part), StandardCharsets.UTF_8),
				new TypeToken<Map<String, Object>>() {
				}.getType());
	}
}
