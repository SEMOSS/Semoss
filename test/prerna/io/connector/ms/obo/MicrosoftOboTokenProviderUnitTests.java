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
package prerna.io.connector.ms.obo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static prerna.io.connector.ms.obo.OboFixtures.AGENT;
import static prerna.io.connector.ms.obo.OboFixtures.BLUEPRINT;
import static prerna.io.connector.ms.obo.OboFixtures.ENDPOINT;
import static prerna.io.connector.ms.obo.OboFixtures.obo;
import static prerna.io.connector.ms.obo.OboFixtures.provider;
import static prerna.io.connector.ms.obo.OboFixtures.user;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.X509Certificate;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.PSSParameterSpec;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.io.connector.ms.obo.OboFixtures.FakeEntra;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.execptions.SemossPixelException;

class MicrosoftOboTokenProviderUnitTests {

	private static final String EXCHANGE = "api://AzureADTokenExchange/.default";
	private static final String JWT_BEARER = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";

	@Test
	void redeemsTheUsersLoginThenExchangesItThroughTheAgent() {
		FakeEntra entra = new FakeEntra();
		User ada = user("ada@contoso.com", "ada-refresh");
		assertEquals("T3", provider(entra).getGraphToken(obo(), ada));
		assertEquals(List.of(ENDPOINT, ENDPOINT, ENDPOINT), entra.urls);
		// the user's assertion, from the SEMOSS app registration
		assertEquals(Map.of("client_id", "semoss-app", "grant_type", "refresh_token", "refresh_token", "ada-refresh",
				"scope", "api://" + BLUEPRINT + "/access_as_user", "client_secret", "semoss-secret"),
				entra.forms.get(0));
		// T1, the blueprint's exchange token for its agent identity
		assertEquals(Map.of("client_id", BLUEPRINT, "scope", EXCHANGE, "grant_type", "client_credentials",
				"fmi_path", AGENT, "client_secret", "s3cret"), entra.forms.get(1));
		// the agent's Graph token for ada
		assertEquals(Map.of("client_id", AGENT, "scope", "https://graph.microsoft.com/.default",
				"client_assertion_type", JWT_BEARER, "client_assertion", "T2", "grant_type",
				"urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion", "T1", "requested_token_use",
				"on_behalf_of"), entra.forms.get(2));
	}

	@Test
	void needsARefreshToken() {
		SemossPixelException e = assertThrows(SemossPixelException.class,
				() -> provider(new FakeEntra()).getGraphToken(obo(), user("ada@contoso.com", null)));
		assertLoginRequired(e, "offline_access");
	}

	@Test
	void anExpiredLoginAsksTheUserToSignInAgain() {
		FakeEntra entra = new FakeEntra();
		entra.refuseAt = 1;
		entra.refusal = "{\"error\":\"invalid_grant\",\"error_description\":\"AADSTS70008: The refresh token has"
				+ " expired due to inactivity.\\r\\nTrace ID: t\",\"error_codes\":[70008]}";
		SemossPixelException e = assertThrows(SemossPixelException.class,
				() -> provider(entra).getGraphToken(obo(), user("ada@contoso.com", "old")));
		assertLoginRequired(e, "AADSTS70008");
		assertEquals(1, entra.forms.size());
	}

	@Test
	void missingConsentIsNotFixedBySigningIn() {
		FakeEntra entra = new FakeEntra();
		entra.refuseAt = 1;
		entra.refusal = "{\"error\":\"invalid_grant\",\"error_description\":\"AADSTS65001: The user or"
				+ " administrator has not consented.\",\"error_codes\":[65001],\"suberror\":\"consent_required\"}";
		IllegalStateException e = assertThrows(IllegalStateException.class,
				() -> provider(entra).getGraphToken(obo(), user("ada@contoso.com", "r")));
		assertTrue(e.getMessage().contains("AADSTS65001"), e.getMessage());
		assertTrue(e.getMessage().contains("consented to"), e.getMessage());
	}

	@Test
	void theRotatedRefreshTokenReplacesTheStoredOne() {
		FakeEntra entra = new FakeEntra();
		entra.rotateRefreshTokens = true;
		User ada = user("ada@contoso.com", "first");
		provider(entra).getGraphToken(obo(), ada);
		assertEquals("R1", ada.getAccessToken(AuthProvider.MICROSOFT).getRefresh_token());
	}

	@Test
	void expiredTokensLeaveTheCache() {
		FakeEntra entra = new FakeEntra();
		MicrosoftOboTokenProvider tokens = provider(entra);
		long[] now = { 1_000_000L };
		tokens.setClock(() -> now[0]);
		tokens.getGraphToken(obo(), user("ada@contoso.com", "r1"));
		// ada's Graph token and the shared exchange token
		assertEquals(2, tokens.cached());
		now[0] += 3_600_000L;
		tokens.getGraphToken(obo(), user("bob@contoso.com", "r2"));
		// ada's is gone; bob's and a new exchange token are kept
		assertEquals(2, tokens.cached());
	}

	@Test
	void tokensAreCachedPerUserAndTheExchangeTokenIsShared() {
		FakeEntra entra = new FakeEntra();
		MicrosoftOboTokenProvider tokens = provider(entra);
		User ada = user("ada@contoso.com", "r1");
		String first = tokens.getGraphToken(obo(), ada);
		assertEquals(first, tokens.getGraphToken(obo(), ada));
		assertEquals(3, entra.forms.size());
		tokens.getGraphToken(obo(), user("bob@contoso.com", "r2"));
		assertEquals(5, entra.forms.size());
		tokens.invalidate(obo(), ada);
		tokens.getGraphToken(obo(), ada);
		assertEquals(8, entra.forms.size());
	}

	@Test
	void aRefusalNamesTheStep() {
		FakeEntra entra = new FakeEntra();
		entra.refuseAt = 2;
		IllegalStateException e = assertThrows(IllegalStateException.class,
				() -> provider(entra).getGraphToken(obo(), user("ada@contoso.com", "r")));
		assertTrue(e.getMessage().contains("blueprint exchange token"), e.getMessage());
		// Entra's reason and correlation id, without the trace lines
		assertTrue(e.getMessage().contains("AADSTS7000215: Invalid client secret provided."), e.getMessage());
		assertTrue(e.getMessage().contains("c0rr"), e.getMessage());
		assertFalse(e.getMessage().contains("Trace ID"), e.getMessage());

		FakeEntra noAssertion = new FakeEntra();
		noAssertion.refuseAt = 1;
		IllegalStateException redeem = assertThrows(IllegalStateException.class,
				() -> provider(noAssertion).getGraphToken(obo(), user("ada@contoso.com", "r")));
		assertTrue(redeem.getMessage().contains("access_as_user"), redeem.getMessage());
	}

	@Test
	void aManagedIdentityTokenIsTheBlueprintsAssertion() {
		FakeEntra entra = new FakeEntra();
		Map<String, Object> seen = new LinkedHashMap<>();
		MicrosoftOboTokenProvider tokens = provider(entra, Map.of(), (url, headers) -> {
			seen.put("url", url);
			seen.put("headers", headers);
			return "{\"access_token\":\"MI\"}";
		});
		tokens.blueprintExchangeToken(
				obo("ms_agent_blueprint_secret", null, "ms_agent_blueprint_managed_identity", "aaaa-uami"));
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
		MicrosoftOboTokenProvider tokens = provider(new FakeEntra(),
				Map.of("IDENTITY_ENDPOINT", "http://localhost:4141/msi/token", "IDENTITY_HEADER", "h"),
				(url, headers) -> {
					seen.put("url", url);
					seen.put("headers", headers);
					return "{\"access_token\":\"MI\"}";
				});
		tokens.blueprintExchangeToken(
				obo("ms_agent_blueprint_secret", null, "ms_agent_blueprint_managed_identity", "system"));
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
		provider(entra).blueprintExchangeToken(obo("ms_agent_blueprint_secret", null,
				"ms_agent_blueprint_certificate_path", pem.toString(), "ms_agent_blueprint_certificate_thumbprint",
				"0A:1B:2C:3D"));
		String[] parts = entra.forms.get(0).get("client_assertion").split("\\.");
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

	@Test
	void aCertificateBesideTheKeySignsWithPss(@TempDir Path dir) throws Exception {
		Path p12 = dir.resolve("blueprint.p12");
		Process keytool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
				"-genkeypair", "-alias", "b", "-keyalg", "RSA", "-keysize", "2048", "-dname", "CN=blueprint",
				"-validity", "2", "-storetype", "PKCS12", "-keystore", p12.toString(), "-storepass", "changeit")
				.redirectErrorStream(true).start();
		assertEquals(0, keytool.waitFor());
		KeyStore store = KeyStore.getInstance("PKCS12");
		try (InputStream in = Files.newInputStream(p12)) {
			store.load(in, "changeit".toCharArray());
		}
		PrivateKey key = (PrivateKey) store.getKey("b", "changeit".toCharArray());
		X509Certificate certificate = (X509Certificate) store.getCertificate("b");
		Base64.Encoder mime = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII));
		Path pem = dir.resolve("blueprint.pem");
		Files.writeString(pem, "-----BEGIN PRIVATE KEY-----\n" + mime.encodeToString(key.getEncoded())
				+ "\n-----END PRIVATE KEY-----\n-----BEGIN CERTIFICATE-----\n"
				+ mime.encodeToString(certificate.getEncoded()) + "\n-----END CERTIFICATE-----\n");
		String sha1 = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-1").digest(certificate.getEncoded()));

		FakeEntra entra = new FakeEntra();
		provider(entra).blueprintExchangeToken(obo("ms_agent_blueprint_secret", null,
				"ms_agent_blueprint_certificate_path", pem.toString(), "ms_agent_blueprint_certificate_thumbprint",
				sha1));
		String[] parts = entra.forms.get(0).get("client_assertion").split("\\.");
		Map<String, Object> header = json(parts[0]);
		assertEquals("PS256", header.get("alg"));
		assertEquals(Base64.getUrlEncoder().withoutPadding()
				.encodeToString(MessageDigest.getInstance("SHA-256").digest(certificate.getEncoded())),
				header.get("x5t#S256"));
		Signature pss = Signature.getInstance("RSASSA-PSS");
		pss.setParameter(new PSSParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, 32, 1));
		pss.initVerify(certificate.getPublicKey());
		pss.update((parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII));
		assertTrue(pss.verify(Base64.getUrlDecoder().decode(parts[2])));

		// a thumbprint of some other certificate is caught here, not by Entra
		IllegalStateException wrong = assertThrows(IllegalStateException.class,
				() -> provider(new FakeEntra()).blueprintExchangeToken(obo("ms_agent_blueprint_secret", null,
						"ms_agent_blueprint_certificate_path", pem.toString(),
						"ms_agent_blueprint_certificate_thumbprint", "0A1B2C3D")));
		assertTrue(wrong.getMessage().contains("thumbprint"), wrong.getMessage());
	}

	private static void assertLoginRequired(SemossPixelException e, String says) {
		assertTrue(e.getNoun().getOpType().contains(PixelOperationType.LOGGIN_REQUIRED_ERROR));
		String message = String.valueOf(((Map<?, ?>) e.getNoun().getValue()).get("message"));
		assertTrue(message.contains(says), message);
	}

	private static Map<String, Object> json(String part) {
		return new Gson().fromJson(new String(Base64.getUrlDecoder().decode(part), StandardCharsets.UTF_8),
				new TypeToken<Map<String, Object>>() {
				}.getType());
	}
}
