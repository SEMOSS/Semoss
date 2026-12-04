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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static prerna.io.connector.ms.agent.AgentFixtures.BLUEPRINT;
import static prerna.io.connector.ms.agent.AgentFixtures.ENDPOINT;
import static prerna.io.connector.ms.agent.AgentFixtures.profile;
import static prerna.io.connector.ms.agent.AgentFixtures.settings;
import static prerna.io.connector.ms.agent.AgentFixtures.user;

import java.util.List;

import org.junit.jupiter.api.Test;

import prerna.auth.User;

class MicrosoftAgentProfileUnitTests {

	@Test
	void readsACompleteAutonomousProfile() {
		MicrosoftAgentProfile profile = profile();
		assertEquals(List.of(), profile.missingSettings());
		assertEquals(MicrosoftAgentProfile.Flow.AUTONOMOUS, profile.getFlow());
		assertTrue(profile.isAppOnly());
		assertEquals(ENDPOINT, profile.tokenEndpoint());
		assertEquals("https://graph.microsoft.com/.default", profile.getGraphScope());
		assertEquals("api://" + BLUEPRINT + "/access_as_user", profile.getOboUserScope());
		assertEquals("ops@contoso.com", profile.actsAsAddress());
	}

	@Test
	void namesWhatIsMissing() {
		MicrosoftAgentProfile empty = MicrosoftAgentProfile.read("ops", key -> null);
		String missing = String.join(", ", empty.missingSettings());
		assertTrue(missing.contains("ms_agent_ops_tenant"));
		assertTrue(missing.contains("ms_agent_ops_blueprint_client_id"));
		assertTrue(missing.contains("ms_agent_ops_agent_identity_id"));
		assertTrue(missing.contains("ms_agent_ops_blueprint_secret"));
		assertTrue(missing.contains("ms_agent_ops_target_user"));
		assertTrue(missing.contains("ms_agent_ops_allowed_users"));

		MicrosoftAgentProfile agentUser = profile("ms_agent_ops_flow", "agent_user", "ms_agent_ops_target_user", null);
		assertEquals(List.of("ms_agent_ops_agent_user"), agentUser.missingSettings());
		assertFalse(agentUser.isAppOnly());

		MicrosoftAgentProfile halfCertificate = profile("ms_agent_ops_blueprint_secret", null,
				"ms_agent_ops_blueprint_certificate_path", "/keys/bp.pem");
		assertEquals(1, halfCertificate.missingSettings().size());
	}

	@Test
	void tenantFallsBackToTheSemossMicrosoftTenant() {
		MicrosoftAgentProfile profile = MicrosoftAgentProfile.read("ops",
				settings("ms_agent_ops_tenant", null, "ms_tenant", "fabrikam.com")::get);
		assertEquals("fabrikam.com", profile.getTenantId());
	}

	@Test
	void flowAndNameAreChecked() {
		assertEquals(MicrosoftAgentProfile.Flow.AGENT_USER, profile("ms_agent_ops_flow", "Agent-User").getFlow());
		assertEquals(MicrosoftAgentProfile.Flow.OBO, profile("ms_agent_ops_flow", "obo").getFlow());
		assertThrows(IllegalArgumentException.class, () -> profile("ms_agent_ops_flow", "impersonate"));
		assertThrows(IllegalArgumentException.class, () -> MicrosoftAgentProfile.read("Ops", key -> null));
		assertThrows(IllegalArgumentException.class, () -> MicrosoftAgentProfile.read("a_b", key -> null));
	}

	@Test
	void onlyListedUsersMayUseIt() {
		MicrosoftAgentProfile profile = profile();
		assertTrue(profile.allows(user("ADA@contoso.com", null), "any-project"));
		assertFalse(profile.allows(user("bob@contoso.com", null), "any-project"));
		assertFalse(profile.allows(null, "any-project"));

		User signedOut = user("ada@contoso.com", null);
		org.mockito.Mockito.when(signedOut.isLoggedIn()).thenReturn(false);
		assertFalse(profile.allows(signedOut, "any-project"));

		assertTrue(profile("ms_agent_ops_allowed_users", "*").allows(user("bob@contoso.com", null), null));
	}

	@Test
	void projectsCanBeLimitedAndBound() {
		MicrosoftAgentProfile profile = profile("ms_agent_ops_allowed_projects", "p1",
				"ms_agent_ops_bind_projects", "p2");
		User ada = user("ada@contoso.com", null);
		assertTrue(profile.allows(ada, "p1"));
		assertTrue(profile.allows(ada, "p2"));
		assertFalse(profile.allows(ada, "p3"));
		assertFalse(profile.allows(ada, null));
		assertTrue(profile.isBoundTo("p2"));
		assertFalse(profile.isBoundTo("p1"));
	}

	@Test
	void appOnlyMailboxesAreTheTargetAndTheListedOnes() {
		MicrosoftAgentProfile profile = profile("ms_agent_ops_allowed_mailboxes", "shared@contoso.com");
		assertTrue(profile.allowsMailbox("OPS@contoso.com"));
		assertTrue(profile.allowsMailbox("shared@contoso.com"));
		assertFalse(profile.allowsMailbox("ceo@contoso.com"));
		assertFalse(profile.allowsMailbox(null));
	}

	@Test
	void anAgentUserGivenByIdHasNoAddress() {
		assertNull(profile("ms_agent_ops_flow", "agent_user", "ms_agent_ops_agent_user", "3333").actsAsAddress());
		assertEquals("agent@contoso.com",
				profile("ms_agent_ops_flow", "agent_user", "ms_agent_ops_agent_user", "agent@contoso.com")
						.actsAsAddress());
	}
}
