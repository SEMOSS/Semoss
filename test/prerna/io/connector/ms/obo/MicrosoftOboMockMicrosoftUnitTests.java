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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;
import static prerna.io.connector.ms.obo.OboFixtures.user;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.io.connector.AbstractConnectorReactor;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.io.connector.ms.obo.MockMicrosoft.GraphRequest;
import prerna.io.connector.ms.obo.MockMicrosoft.Kind;
import prerna.io.connector.ms.obo.MockMicrosoft.TokenRequest;
import prerna.om.Insight;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.security.HttpHelperUtility;
import prerna.security.HttpStatusException;
import prerna.util.SocialPropertiesUtil;

/**
 * The on-behalf-of flow run for real, over HTTP, against {@link MockMicrosoft}:
 * the provider's own form posts and managed identity reads, with Entra's
 * answers and refusals as Entra sends them.
 */
class MicrosoftOboMockMicrosoftUnitTests {

	private static final String JWT_BEARER_GRANT = "urn:ietf:params:oauth:grant-type:jwt-bearer";

	private MockMicrosoft microsoft;

	@BeforeEach
	void start() throws Exception {
		this.microsoft = MockMicrosoft.start();
	}

	@AfterEach
	void stop() {
		this.microsoft.close();
	}

	/** The provider as the reactors use it, with its real HTTP, reading these settings and environment. */
	private static MicrosoftOboTokenProvider provider(Map<String, String> settings, Map<String, String> env) {
		return new MicrosoftOboTokenProvider(MicrosoftOboTokenProvider::postForm,
				(url, headers) -> HttpHelperUtility.getRequest(HttpHelperUtility.getSystemClient(), url, headers),
				settings::get, env::get);
	}

	private MicrosoftOboTokenProvider provider() {
		return provider(this.microsoft.settings(), Map.of());
	}

	private MicrosoftOboSettings obo(String... overrides) {
		return new MicrosoftOboSettings(this.microsoft.settings(overrides)::get);
	}

	/** A user signed in to SEMOSS and, through the mock, to Microsoft. */
	private User signedIn(String email) {
		return user(email, this.microsoft.signIn(email));
	}

	private Map<String, Object> graph(String path, String token) {
		String body = HttpHelperUtility.getRequest(HttpHelperUtility.getSystemClient(),
				this.microsoft.graphUrl() + path, Map.of("Authorization", "Bearer " + token));
		return new Gson().fromJson(body, new TypeToken<Map<String, Object>>() {
		}.getType());
	}

	private List<String> grants() {
		return this.microsoft.tokenRequests().stream().map(TokenRequest::grant).toList();
	}

	// ------------------------------------------------------------------
	// the flow
	// ------------------------------------------------------------------

	@Test
	void theAgentReachesGraphAsTheSignedInUser() {
		User ada = signedIn("ada@contoso.com");
		String token = provider().getGraphToken(obo(), ada);

		assertEquals(List.of("refresh_token", "client_credentials", JWT_BEARER_GRANT), grants());
		MockMicrosoft.Issued issued = this.microsoft.lookup(token);
		assertEquals(Kind.GRAPH, issued.kind());
		assertEquals(MockMicrosoft.AGENT, issued.appId());

		Map<String, Object> me = graph("/me", token);
		assertEquals("ada@contoso.com", me.get("mail"));
		List<?> mail = (List<?>) graph("/me/messages", token).get("value");
		assertEquals(1, mail.size());
		assertEquals(List.of(new GraphRequest("/me", 200, MockMicrosoft.AGENT, "ada@contoso.com"),
				new GraphRequest("/me/messages", 200, MockMicrosoft.AGENT, "ada@contoso.com")),
				this.microsoft.graphRequests());
	}

	@Test
	void eachUserGetsTheirOwnTokenAndTheExchangeTokenIsShared() {
		MicrosoftOboTokenProvider tokens = provider();
		User ada = signedIn("ada@contoso.com");
		User bob = signedIn("bob@contoso.com");
		String adas = tokens.getGraphToken(obo(), ada);
		assertEquals(adas, tokens.getGraphToken(obo(), ada));
		assertEquals(3, this.microsoft.tokenRequests().size());

		String bobs = tokens.getGraphToken(obo(), bob);
		assertNotEquals(adas, bobs);
		// bob's login and his Graph token; the blueprint's exchange token is reused
		assertEquals(List.of("refresh_token", "client_credentials", JWT_BEARER_GRANT, "refresh_token",
				JWT_BEARER_GRANT), grants());
		assertEquals("bob@contoso.com", graph("/me", bobs).get("mail"));
	}

	@Test
	void theRotatedRefreshTokenKeepsTheLoginAlive() {
		MicrosoftOboTokenProvider tokens = provider();
		User ada = signedIn("ada@contoso.com");
		String first = ada.getAccessToken(AuthProvider.MICROSOFT).getRefresh_token();
		tokens.getGraphToken(obo(), ada);
		String rotated = ada.getAccessToken(AuthProvider.MICROSOFT).getRefresh_token();
		assertNotEquals(first, rotated);

		// the refresh token from her sign in dies; the rotated one still works
		this.microsoft.expireRefreshToken(first);
		tokens.invalidate(obo(), ada);
		String token = tokens.getGraphToken(obo(), ada);
		assertEquals("ada@contoso.com", graph("/me", token).get("mail"));
	}

	// ------------------------------------------------------------------
	// the blueprint's credential
	// ------------------------------------------------------------------

	@Test
	void aCertificateBesideTheKeySignsWithPss(@TempDir Path dir) throws Exception {
		OboFixtures.Certificate certificate = OboFixtures.selfSignedCertificate(dir, "blueprint");
		this.microsoft.registerBlueprintCertificate(certificate.certificate());
		MicrosoftOboSettings obo = obo("ms_agent_blueprint_secret", null, "ms_agent_blueprint_certificate_path",
				certificate.pem().toString(), "ms_agent_blueprint_certificate_thumbprint", certificate.sha1());

		String token = provider().getGraphToken(obo, signedIn("ada@contoso.com"));
		assertEquals("ada@contoso.com", graph("/me", token).get("mail"));
		assertFalse(this.microsoft.tokenRequests().get(1).form().containsKey("client_secret"));
	}

	@Test
	void aKeyAloneSignsWithRs256(@TempDir Path dir) throws Exception {
		OboFixtures.Certificate certificate = OboFixtures.selfSignedCertificate(dir, "blueprint");
		this.microsoft.registerBlueprintCertificate(certificate.certificate());
		MicrosoftOboSettings obo = obo("ms_agent_blueprint_secret", null, "ms_agent_blueprint_certificate_path",
				certificate.keyOnly().toString(), "ms_agent_blueprint_certificate_thumbprint", certificate.sha1());

		String token = provider().getGraphToken(obo, signedIn("ada@contoso.com"));
		assertEquals("ada@contoso.com", graph("/me", token).get("mail"));
	}

	@Test
	void aCertificateEntraDoesNotKnowIsRefused(@TempDir Path dir) throws Exception {
		this.microsoft.registerBlueprintCertificate(OboFixtures.selfSignedCertificate(dir, "registered").certificate());
		OboFixtures.Certificate other = OboFixtures.selfSignedCertificate(dir, "other");
		MicrosoftOboSettings obo = obo("ms_agent_blueprint_secret", null, "ms_agent_blueprint_certificate_path",
				other.pem().toString(), "ms_agent_blueprint_certificate_thumbprint", other.sha1());

		IllegalStateException e = assertThrows(IllegalStateException.class,
				() -> provider().getGraphToken(obo, signedIn("ada@contoso.com")));
		assertTrue(e.getMessage().contains("blueprint exchange token"), e.getMessage());
		assertTrue(e.getMessage().contains("AADSTS700027"), e.getMessage());
	}

	@Test
	void anAppServiceManagedIdentityStandsInForTheCredential() {
		this.microsoft.federateWith("aaaa-uami");
		Map<String, String> settings = this.microsoft.settings("ms_agent_blueprint_secret", null,
				"ms_agent_blueprint_managed_identity", "aaaa-uami");
		MicrosoftOboSettings obo = new MicrosoftOboSettings(settings::get);

		String token = provider(settings, this.microsoft.appServiceEnvironment()).getGraphToken(obo,
				signedIn("ada@contoso.com"));
		assertEquals("ada@contoso.com", graph("/me", token).get("mail"));
	}

	@Test
	void aManagedIdentityTheBlueprintDoesNotTrustIsRefused() {
		this.microsoft.federateWith("aaaa-uami");
		Map<String, String> settings = this.microsoft.settings("ms_agent_blueprint_secret", null,
				"ms_agent_blueprint_managed_identity", "system");
		MicrosoftOboSettings obo = new MicrosoftOboSettings(settings::get);

		IllegalStateException e = assertThrows(IllegalStateException.class,
				() -> provider(settings, this.microsoft.appServiceEnvironment()).getGraphToken(obo,
						signedIn("ada@contoso.com")));
		assertTrue(e.getMessage().contains("AADSTS700213"), e.getMessage());
	}

	// ------------------------------------------------------------------
	// refusals
	// ------------------------------------------------------------------

	@Test
	void anExpiredLoginAsksTheUserToSignInAgain() {
		User ada = signedIn("ada@contoso.com");
		this.microsoft.expireRefreshToken(ada.getAccessToken(AuthProvider.MICROSOFT).getRefresh_token());
		SemossPixelException e = assertThrows(SemossPixelException.class,
				() -> provider().getGraphToken(obo(), ada));
		assertLoginRequired(e, "AADSTS70008");
	}

	@Test
	void mfaAsksTheUserToSignInAgain() {
		this.microsoft.requireMfa(true);
		SemossPixelException e = assertThrows(SemossPixelException.class,
				() -> provider().getGraphToken(obo(), signedIn("ada@contoso.com")));
		assertLoginRequired(e, "AADSTS50076");
	}

	@Test
	void theSemossAppMayNotAskForTheBlueprintsScope() {
		this.microsoft.semossMayAskForBlueprint(false);
		IllegalStateException e = assertThrows(IllegalStateException.class,
				() -> provider().getGraphToken(obo(), signedIn("ada@contoso.com")));
		assertTrue(e.getMessage().contains("AADSTS65001"), e.getMessage());
		assertTrue(e.getMessage().contains("access_as_user"), e.getMessage());
	}

	@Test
	void theAgentHasNoGraphPermissions() {
		this.microsoft.grantAgent();
		IllegalStateException e = assertThrows(IllegalStateException.class,
				() -> provider().getGraphToken(obo(), signedIn("ada@contoso.com")));
		assertTrue(e.getMessage().contains("on-behalf-of token"), e.getMessage());
		assertTrue(e.getMessage().contains("AADSTS65001"), e.getMessage());
	}

	@Test
	void aWrongBlueprintSecretSaysSoWithEntrasCorrelationId() {
		IllegalStateException e = assertThrows(IllegalStateException.class, () -> provider()
				.getGraphToken(obo("ms_agent_blueprint_secret", "wrong"), signedIn("ada@contoso.com")));
		assertTrue(e.getMessage().contains("AADSTS7000215"), e.getMessage());
		assertTrue(e.getMessage().contains("Correlation id: "), e.getMessage());
		assertFalse(e.getMessage().contains("Trace ID"), e.getMessage());
	}

	@Test
	void theAgentNeedsOnlyTheMailPermissionItWasGranted() {
		this.microsoft.grantAgent("User.Read");
		String token = provider().getGraphToken(obo(), signedIn("ada@contoso.com"));
		assertEquals("ada@contoso.com", graph("/me", token).get("mail"));
		HttpStatusException e = assertThrows(HttpStatusException.class, () -> graph("/me/messages", token));
		assertEquals(403, e.getStatusCode());
	}

	// ------------------------------------------------------------------
	// through a reactor
	// ------------------------------------------------------------------

	/** A Microsoft reactor that reads /me with whatever token the login helper gives it. */
	private final class MeReactor extends AbstractConnectorReactor {
		@Override
		protected AuthProvider getAuthProvider() {
			return AuthProvider.MICROSOFT;
		}

		@Override
		protected NounMetadata executeAuthenticated() {
			try {
				String token = MicrosoftLoginUtils.getValidAccessToken(this.insight.getUser());
				return new NounMetadata(graph("/me", token).get("mail"), PixelDataType.CONST_STRING);
			} catch (RuntimeException e) {
				throw e;
			} catch (Exception e) {
				throw new IllegalStateException(e);
			}
		}
	}

	@Test
	void aRevokedGraphTokenIsReplacedOnTheNextRun() {
		User ada = signedIn("ada@contoso.com");
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(ada);
		MeReactor reactor = new MeReactor();
		reactor.setInsight(insight);
		MicrosoftOboTokenProvider tokens = provider();
		Map<String, String> settings = new HashMap<>(this.microsoft.settings());
		SocialPropertiesUtil social = mock(SocialPropertiesUtil.class);
		when(social.getProperty(anyString())).thenAnswer(call -> settings.get(call.getArgument(0)));

		try (MockedStatic<SocialPropertiesUtil> socialStatic = mockStatic(SocialPropertiesUtil.class);
				MockedStatic<MicrosoftOboTokenProvider> provider = mockStatic(MicrosoftOboTokenProvider.class,
						Mockito.CALLS_REAL_METHODS)) {
			socialStatic.when(SocialPropertiesUtil::getInstance).thenReturn(social);
			provider.when(MicrosoftOboTokenProvider::getInstance).thenReturn(tokens);

			assertEquals("ada@contoso.com", reactor.execute().getValue());
			this.microsoft.revokeGraphTokens();
			// the cached token is refused; the 401 drops it
			HttpStatusException refused = assertThrows(HttpStatusException.class, reactor::execute);
			assertEquals(401, refused.getStatusCode());
			assertEquals("ada@contoso.com", reactor.execute().getValue());
		}
		assertEquals(List.of(200, 401, 200),
				this.microsoft.graphRequests().stream().map(GraphRequest::status).toList());
		assertEquals(List.of("refresh_token", "client_credentials", JWT_BEARER_GRANT, "refresh_token",
				"client_credentials", JWT_BEARER_GRANT), grants());
	}

	private static void assertLoginRequired(SemossPixelException e, String says) {
		assertTrue(e.getNoun().getOpType().contains(PixelOperationType.LOGGIN_REQUIRED_ERROR));
		String message = String.valueOf(((Map<?, ?>) e.getNoun().getValue()).get("message"));
		assertTrue(message.contains(says), message);
	}
}
