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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;
import static prerna.io.connector.ms.agent.AgentFixtures.msLogin;
import static prerna.io.connector.ms.agent.AgentFixtures.profile;
import static prerna.io.connector.ms.agent.AgentFixtures.settings;
import static prerna.io.connector.ms.agent.AgentFixtures.user;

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
import prerna.util.SocialPropertiesUtil;

class MicrosoftGraphIdentityUnitTests {

	private static final String GRAPH = "https://graph.microsoft.com/v1.0";

	@AfterEach
	void nothingLeftOpen() {
		assertNull(MicrosoftGraphIdentity.current());
	}

	private static MicrosoftAgentTokenProvider tokens(String token) {
		MicrosoftAgentTokenProvider tokens = mock(MicrosoftAgentTokenProvider.class);
		when(tokens.getGraphToken(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any()))
				.thenReturn(token);
		return tokens;
	}

	@Test
	void withNoAgentItIsTheSignedInUser() {
		assertEquals(GRAPH + "/me", MicrosoftGraphIdentity.userPath(GRAPH, null));
		assertEquals(GRAPH + "/users/ceo@contoso.com", MicrosoftGraphIdentity.userPath(GRAPH, " ceo@contoso.com "));
		assertTrue(MicrosoftGraphIdentity.actsAsSignedInUser());
	}

	@Test
	void anAppOnlyAgentIsItsTargetUserAndOnlyReachesListedMailboxes() {
		User ada = user("ada@contoso.com", null);
		try (MicrosoftGraphIdentity agent = MicrosoftGraphIdentity.enter(
				profile("ms_agent_ops_allowed_mailboxes", "shared@contoso.com"), ada, tokens("agent"))) {
			assertEquals(GRAPH + "/users/ops@contoso.com", MicrosoftGraphIdentity.userPath(GRAPH, null));
			assertEquals(GRAPH + "/users/shared@contoso.com",
					MicrosoftGraphIdentity.userPath(GRAPH, "shared@contoso.com"));
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
					() -> MicrosoftGraphIdentity.userPath(GRAPH, "ceo@contoso.com"));
			assertTrue(e.getMessage().contains("ops@contoso.com"));
			assertFalse(MicrosoftGraphIdentity.actsAsSignedInUser());
			assertEquals("ops@contoso.com", agent.email());
		}
	}

	@Test
	void delegatedAgentsKeepMe() {
		User ada = user("ada@contoso.com", msLogin("r"));
		try (MicrosoftGraphIdentity agent = MicrosoftGraphIdentity.enter(
				profile("ms_agent_ops_flow", "agent_user", "ms_agent_ops_agent_user", "agent@contoso.com"), ada,
				tokens("agent"))) {
			assertEquals(GRAPH + "/me", MicrosoftGraphIdentity.userPath(GRAPH, null));
			assertEquals(GRAPH + "/users/x@contoso.com", MicrosoftGraphIdentity.userPath(GRAPH, "x@contoso.com"));
			assertFalse(MicrosoftGraphIdentity.actsAsSignedInUser());
			assertEquals("agent@contoso.com", agent.email());
		}
		try (MicrosoftGraphIdentity agent = MicrosoftGraphIdentity.enter(profile("ms_agent_ops_flow", "obo"), ada,
				tokens("agent"))) {
			assertTrue(MicrosoftGraphIdentity.actsAsSignedInUser());
			assertEquals("ada@contoso.com", agent.email());
		}
	}

	@Test
	void theLoginHelpersAnswerWithTheAgentForTheSameUserOnly() throws Exception {
		User ada = user("ada@contoso.com", msLogin("r"));
		User bob = user("bob@contoso.com", msLogin("r"));
		try (MicrosoftGraphIdentity agent = MicrosoftGraphIdentity.enter(profile(), ada, tokens("agent-token"))) {
			assertEquals("agent-token", MicrosoftLoginUtils.getValidAccessToken(ada));
			assertEquals("ops@contoso.com", MicrosoftLoginUtils.getMicrosoftEmail(ada));
			assertEquals("ada-graph-token", MicrosoftLoginUtils.getValidAccessToken(bob));
			assertSame(agent, MicrosoftGraphIdentity.forUser(ada));
			assertNull(MicrosoftGraphIdentity.forUser(bob));
		}
		assertEquals("ada-graph-token", MicrosoftLoginUtils.getValidAccessToken(ada));
	}

	@Test
	void closingRestoresTheOuterIdentity() {
		User ada = user("ada@contoso.com", null);
		try (MicrosoftGraphIdentity outer = MicrosoftGraphIdentity.enter(profile(), ada, tokens("a"))) {
			MicrosoftGraphIdentity inner = MicrosoftGraphIdentity.enter(profile("ms_agent_ops_flow", "obo"), ada,
					tokens("b"));
			inner.close();
			inner.close();
			assertSame(outer, MicrosoftGraphIdentity.current());
		}
	}

	// ------------------------------------------------------------------
	// the connector reactor hook
	// ------------------------------------------------------------------

	/** Records what identity it ran with. */
	private static final class ProbeReactor extends AbstractConnectorReactor {
		private final AuthProvider provider;
		final List<String> seen = new ArrayList<>();

		ProbeReactor(AuthProvider provider) {
			this.provider = provider;
		}

		@Override
		protected AuthProvider getAuthProvider() {
			return this.provider;
		}

		@Override
		protected NounMetadata executeAuthenticated() {
			this.seen.add(MicrosoftGraphIdentity.userPath(GRAPH, null));
			return new NounMetadata(true, PixelDataType.BOOLEAN);
		}
	}

	private static Insight insight(User user, String projectId) {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		when(insight.getContextProjectId()).thenReturn(projectId);
		return insight;
	}

	private static MockedStatic<SocialPropertiesUtil> social(Map<String, String> settings) {
		SocialPropertiesUtil social = mock(SocialPropertiesUtil.class);
		when(social.getProperty(anyString())).thenAnswer(call -> settings.get(call.getArgument(0)));
		MockedStatic<SocialPropertiesUtil> mocked = mockStatic(SocialPropertiesUtil.class);
		mocked.when(SocialPropertiesUtil::getInstance).thenReturn(social);
		return mocked;
	}

	@Test
	void aBoundProjectRunsMicrosoftReactorsAsTheAgentWithoutAMicrosoftLogin() {
		ProbeReactor reactor = new ProbeReactor(AuthProvider.MICROSOFT);
		reactor.setInsight(insight(user("ada@contoso.com", null), "p1"));
		try (MockedStatic<SocialPropertiesUtil> mocked = social(settings("ms_agent_ops_bind_projects", "p1"))) {
			reactor.execute();
		}
		assertEquals(List.of(GRAPH + "/users/ops@contoso.com"), reactor.seen);
	}

	@Test
	void withoutAProfileTheMicrosoftLoginIsStillRequired() {
		ProbeReactor reactor = new ProbeReactor(AuthProvider.MICROSOFT);
		reactor.setInsight(insight(user("ada@contoso.com", null), "p2"));
		try (MockedStatic<SocialPropertiesUtil> mocked = social(settings("ms_agent_ops_bind_projects", "p1"))) {
			assertThrows(SemossPixelException.class, reactor::execute);
		}
		assertTrue(reactor.seen.isEmpty());
	}

	@Test
	void otherProvidersAreUntouched() {
		ProbeReactor reactor = new ProbeReactor(AuthProvider.GOOGLE);
		reactor.setInsight(insight(user("ada@contoso.com", null), "p1"));
		try (MockedStatic<SocialPropertiesUtil> mocked = social(settings("ms_agent_ops_bind_projects", "p1"))) {
			assertThrows(SemossPixelException.class, reactor::execute);
		}
	}

	@Test
	void anAgentErrorClosesNothingItDidNotOpen() {
		ProbeReactor reactor = new ProbeReactor(AuthProvider.MICROSOFT);
		reactor.setInsight(insight(user("bob@contoso.com", null), "p1"));
		try (MockedStatic<SocialPropertiesUtil> mocked = social(settings("ms_agent_ops_bind_projects", "p1"))) {
			assertThrows(IllegalArgumentException.class, reactor::execute);
		}
	}
}
