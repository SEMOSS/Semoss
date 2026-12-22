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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static prerna.io.connector.ms.obo.OboFixtures.obo;
import static prerna.io.connector.ms.obo.OboFixtures.settings;
import static prerna.io.connector.ms.obo.OboFixtures.user;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.io.connector.AbstractConnectorReactor;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.om.Insight;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.security.HttpStatusException;
import prerna.util.SocialPropertiesUtil;

class MicrosoftOboScopeUnitTests {

	@AfterEach
	void nothingLeftOpen() {
		assertNull(MicrosoftOboScope.current());
	}

	private static MicrosoftOboTokenProvider tokens(String token) {
		MicrosoftOboTokenProvider tokens = mock(MicrosoftOboTokenProvider.class);
		when(tokens.getGraphToken(any(), any())).thenReturn(token);
		return tokens;
	}

	@Test
	void theLoginHelperAnswersWithTheAgentForTheSameUserOnly() throws Exception {
		User ada = user("ada@contoso.com", "r");
		User bob = user("bob@contoso.com", "r");
		try (MicrosoftOboScope scope = MicrosoftOboScope.enter(obo(), ada, tokens("agent-token"))) {
			assertEquals("agent-token", MicrosoftLoginUtils.getValidAccessToken(ada));
			assertEquals("bob@contoso.com-own-token", MicrosoftLoginUtils.getValidAccessToken(bob));
			assertSame(scope, MicrosoftOboScope.forUser(ada));
			assertNull(MicrosoftOboScope.forUser(bob));
		}
		assertEquals("ada@contoso.com-own-token", MicrosoftLoginUtils.getValidAccessToken(ada));
	}

	@Test
	void aCopyOfTheSameUserGetsTheAgentToo() throws Exception {
		User ada = user("ada@contoso.com", "r");
		// a sub agent or a room may hold its own User for the same person
		User adaCopy = user("ada@contoso.com", "r");
		try (MicrosoftOboScope scope = MicrosoftOboScope.enter(obo(), ada, tokens("agent-token"))) {
			assertEquals("agent-token", MicrosoftLoginUtils.getValidAccessToken(adaCopy));
		}
		assertFalse(MicrosoftOboScope.sameUser(ada, null));
		assertFalse(MicrosoftOboScope.sameUser(ada, user("bob@contoso.com", "r")));
	}

	@Test
	void a401FromGraphDropsTheCachedTokens() {
		User ada = user("ada@contoso.com", "r");
		MicrosoftOboTokenProvider tokens = tokens("agent-token");
		MicrosoftOboSettings settings = obo();
		try (MicrosoftOboScope scope = MicrosoftOboScope.enter(settings, ada, tokens)) {
			MicrosoftOboScope.onFailure(new IllegalStateException("x", new HttpStatusException("forbidden", 403)));
			verify(tokens, never()).invalidate(any(), any());
			MicrosoftOboScope.onFailure(new IllegalStateException("x", new HttpStatusException("expired", 401)));
			verify(tokens).invalidate(settings, ada);
		}
		// with no scope open, nothing to drop
		MicrosoftOboScope.onFailure(new HttpStatusException("expired", 401));
	}

	@Test
	void aReactorThatFailsWith401DropsTheCachedTokens() {
		User ada = user("ada@contoso.com", "r");
		MicrosoftOboTokenProvider tokens = tokens("agent-token");
		AbstractConnectorReactor reactor = new AbstractConnectorReactor() {
			@Override
			protected AuthProvider getAuthProvider() {
				return AuthProvider.MICROSOFT;
			}

			@Override
			protected NounMetadata executeAuthenticated() {
				throw new HttpStatusException("expired", 401);
			}
		};
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(ada);
		reactor.setInsight(insight);
		MicrosoftOboTokenProvider shared = MicrosoftOboTokenProvider.getInstance();
		try (MockedStatic<SocialPropertiesUtil> mocked = social(settings());
				MockedStatic<MicrosoftOboTokenProvider> provider = mockStatic(MicrosoftOboTokenProvider.class)) {
			provider.when(MicrosoftOboTokenProvider::getInstance).thenReturn(tokens);
			assertThrows(HttpStatusException.class, reactor::execute);
		}
		verify(tokens).invalidate(any(), org.mockito.ArgumentMatchers.eq(ada));
		assertSame(shared, MicrosoftOboTokenProvider.getInstance());
	}

	@Test
	void closingRestoresTheOuterScope() {
		User ada = user("ada@contoso.com", "r");
		try (MicrosoftOboScope outer = MicrosoftOboScope.enter(obo(), ada, tokens("a"))) {
			MicrosoftOboScope inner = MicrosoftOboScope.enter(obo(), ada, tokens("b"));
			inner.close();
			inner.close();
			assertSame(outer, MicrosoftOboScope.current());
		}
	}

	// ------------------------------------------------------------------
	// the connector reactor hook
	// ------------------------------------------------------------------

	/** Records whether it ran inside an on-behalf-of scope. */
	private static final class ProbeReactor extends AbstractConnectorReactor {
		private final AuthProvider provider;
		final List<Boolean> inScope = new ArrayList<>();

		ProbeReactor(AuthProvider provider) {
			this.provider = provider;
		}

		@Override
		protected AuthProvider getAuthProvider() {
			return this.provider;
		}

		@Override
		protected NounMetadata executeAuthenticated() {
			this.inScope.add(MicrosoftOboScope.current() != null);
			return new NounMetadata(true, PixelDataType.BOOLEAN);
		}
	}

	private static ProbeReactor probe(AuthProvider provider, User user) {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		ProbeReactor reactor = new ProbeReactor(provider);
		reactor.setInsight(insight);
		return reactor;
	}

	private static MockedStatic<SocialPropertiesUtil> social(Map<String, String> settings) {
		SocialPropertiesUtil social = mock(SocialPropertiesUtil.class);
		when(social.getProperty(anyString())).thenAnswer(call -> settings.get(call.getArgument(0)));
		MockedStatic<SocialPropertiesUtil> mocked = mockStatic(SocialPropertiesUtil.class);
		mocked.when(SocialPropertiesUtil::getInstance).thenReturn(social);
		return mocked;
	}

	@Test
	void userModeRunsTheReactorAsBefore() {
		ProbeReactor reactor = probe(AuthProvider.MICROSOFT, user("ada@contoso.com", "r"));
		try (MockedStatic<SocialPropertiesUtil> mocked = social(settings("ms_agent_mode", null))) {
			reactor.execute();
		}
		assertEquals(List.of(false), reactor.inScope);
	}

	@Test
	void unreadableSettingsMeanTheUsersOwnLogin() {
		ProbeReactor reactor = probe(AuthProvider.MICROSOFT, user("ada@contoso.com", "r"));
		SocialPropertiesUtil social = mock(SocialPropertiesUtil.class);
		when(social.getProperty(anyString())).thenThrow(new NullPointerException("not loaded"));
		try (MockedStatic<SocialPropertiesUtil> mocked = mockStatic(SocialPropertiesUtil.class)) {
			mocked.when(SocialPropertiesUtil::getInstance).thenReturn(social);
			reactor.execute();
		}
		assertEquals(List.of(false), reactor.inScope);
	}

	@Test
	void oboModeRunsMicrosoftReactorsThroughTheAgent() {
		ProbeReactor reactor = probe(AuthProvider.MICROSOFT, user("ada@contoso.com", "r"));
		try (MockedStatic<SocialPropertiesUtil> mocked = social(settings())) {
			reactor.execute();
		}
		assertEquals(List.of(true), reactor.inScope);
	}

	@Test
	void oboModeStillNeedsTheUsersMicrosoftLogin() {
		User ada = mock(User.class);
		ProbeReactor reactor = probe(AuthProvider.MICROSOFT, ada);
		try (MockedStatic<SocialPropertiesUtil> mocked = social(settings())) {
			assertThrows(SemossPixelException.class, reactor::execute);
		}
		assertTrue(reactor.inScope.isEmpty());
	}

	@Test
	void oboModeThatIsNotSetUpSaysWhatIsMissing() {
		ProbeReactor reactor = probe(AuthProvider.MICROSOFT, user("ada@contoso.com", "r"));
		try (MockedStatic<SocialPropertiesUtil> mocked = social(settings("ms_agent_identity_id", null))) {
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, reactor::execute);
			assertTrue(e.getMessage().contains("ms_agent_identity_id"));
		}
		assertTrue(reactor.inScope.isEmpty());
	}

	@Test
	void otherProvidersAreUntouched() {
		User ada = mock(User.class);
		when(ada.getAccessToken(AuthProvider.GOOGLE)).thenReturn(googleLogin());
		ProbeReactor reactor = probe(AuthProvider.GOOGLE, ada);
		try (MockedStatic<SocialPropertiesUtil> mocked = social(settings())) {
			reactor.execute();
			mocked.verifyNoInteractions();
		}
		assertEquals(List.of(false), reactor.inScope);
	}

	private static prerna.auth.AccessToken googleLogin() {
		prerna.auth.AccessToken token = new prerna.auth.AccessToken();
		token.setProvider(AuthProvider.GOOGLE);
		token.setAccess_token("google-token");
		return token;
	}
}
