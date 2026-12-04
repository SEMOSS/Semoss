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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static prerna.io.connector.ms.agent.AgentFixtures.settings;
import static prerna.io.connector.ms.agent.AgentFixtures.user;

import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.om.Insight;

class MicrosoftAgentProfilesUnitTests {

	private static final User ADA = user("ada@contoso.com", null);

	private static Insight insight(String chosen, String projectId, User user) {
		Insight insight = mock(Insight.class);
		when(insight.getMicrosoftIdentity()).thenReturn(chosen);
		when(insight.getContextProjectId()).thenReturn(projectId);
		when(insight.getUser()).thenReturn(user);
		return insight;
	}

	private static MicrosoftAgentProfiles profiles(String... overrides) {
		Map<String, String> settings = settings(overrides);
		return new MicrosoftAgentProfiles(settings::get);
	}

	@Test
	void theUsersOwnLoginIsTheDefault() {
		assertNull(profiles().resolve(insight(null, "p1", ADA)));
		assertNull(profiles().resolve(null));
		assertNull(new MicrosoftAgentProfiles(key -> null).resolve(insight(null, "p1", ADA)));
	}

	@Test
	void aChosenProfileIsUsed() {
		assertEquals("ops", profiles().resolve(insight("ops", "p1", ADA)).getName());
	}

	@Test
	void aBoundProjectUsesItsProfileUnlessTheUserChoseTheirOwn() {
		MicrosoftAgentProfiles profiles = profiles("ms_agent_ops_bind_projects", "p1");
		assertEquals("ops", profiles.resolve(insight(null, "p1", ADA)).getName());
		assertNull(profiles.resolve(insight(null, "p2", ADA)));
		assertNull(profiles.resolve(insight("user", "p1", ADA)));
	}

	@Test
	void aProfileTheUserMayNotUseIsAnErrorNotAFallBack() {
		User bob = user("bob@contoso.com", null);
		IllegalArgumentException chosen = assertThrows(IllegalArgumentException.class,
				() -> profiles().resolve(insight("ops", "p1", bob)));
		assertTrue(chosen.getMessage().contains("not allowed"));
		assertThrows(IllegalArgumentException.class,
				() -> profiles("ms_agent_ops_bind_projects", "p1").resolve(insight(null, "p1", bob)));
		IllegalArgumentException project = assertThrows(IllegalArgumentException.class,
				() -> profiles("ms_agent_ops_allowed_projects", "p9").resolve(insight("ops", "p1", ADA)));
		assertTrue(project.getMessage().contains("project"));
	}

	@Test
	void anUnknownOrIncompleteProfileIsAnError() {
		assertThrows(IllegalArgumentException.class, () -> profiles().resolve(insight("sales", "p1", ADA)));
		IllegalArgumentException incomplete = assertThrows(IllegalArgumentException.class,
				() -> profiles("ms_agent_ops_agent_identity_id", null).resolve(insight("ops", "p1", ADA)));
		assertTrue(incomplete.getMessage().contains("ms_agent_ops_agent_identity_id"));
	}

	@Test
	void aProjectBoundTwiceIsAnError() {
		MicrosoftAgentProfiles profiles = profiles("ms_agent_profiles", "ops,ops2", "ms_agent_ops_bind_projects", "p1",
				"ms_agent_ops2_bind_projects", "p1");
		assertThrows(IllegalArgumentException.class, () -> profiles.resolve(insight(null, "p1", ADA)));
	}

	@Test
	void onlyCompleteAllowedProfilesAreOffered() {
		MicrosoftAgentProfiles profiles = profiles("ms_agent_profiles", "ops,half", "ms_agent_half_tenant", "x");
		assertEquals(1, profiles.availableTo(ADA, "p1").size());
		assertEquals(0, profiles.availableTo(user("bob@contoso.com", null), "p1").size());
	}
}
