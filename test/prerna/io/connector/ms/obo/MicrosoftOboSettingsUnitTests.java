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
import static prerna.io.connector.ms.obo.OboFixtures.BLUEPRINT;
import static prerna.io.connector.ms.obo.OboFixtures.ENDPOINT;
import static prerna.io.connector.ms.obo.OboFixtures.obo;

import java.util.List;

import org.junit.jupiter.api.Test;

class MicrosoftOboSettingsUnitTests {

	@Test
	void theUsersOwnLoginIsTheDefault() {
		assertFalse(new MicrosoftOboSettings(key -> null).isObo());
		assertFalse(obo("ms_agent_mode", "user").isObo());
		assertFalse(obo("ms_agent_mode", " ").isObo());
		assertTrue(obo("ms_agent_mode", "OBO").isObo());
		assertThrows(IllegalArgumentException.class, () -> obo("ms_agent_mode", "autonomous"));
	}

	@Test
	void readsACompleteSetup() {
		MicrosoftOboSettings obo = obo();
		assertEquals(List.of(), obo.missingSettings());
		assertEquals(ENDPOINT, obo.tokenEndpoint());
		assertEquals("api://" + BLUEPRINT + "/access_as_user", obo.getOboUserScope());
		assertEquals("https://graph.microsoft.com/.default", obo.getGraphScope());
		assertEquals("custom", obo("ms_agent_obo_user_scope", "custom").getOboUserScope());
		assertEquals("fabrikam.com", obo("ms_agent_tenant", "fabrikam.com").getTenantId());
		assertEquals("https://login.microsoftonline.us/" + OboFixtures.TENANT + "/oauth2/v2.0/token",
				obo("ms_agent_authority", "https://login.microsoftonline.us/").tokenEndpoint());
	}

	@Test
	void namesWhatIsMissing() {
		String missing = String.join(", ",
				obo("ms_tenant", null, "ms_agent_blueprint_client_id", null, "ms_agent_identity_id", null,
						"ms_agent_blueprint_secret", null).missingSettings());
		assertTrue(missing.contains("ms_agent_tenant"));
		assertTrue(missing.contains("ms_agent_blueprint_client_id"));
		assertTrue(missing.contains("ms_agent_identity_id"));
		assertTrue(missing.contains("ms_agent_blueprint_secret"));
		assertEquals(1, obo("ms_agent_blueprint_secret", null, "ms_agent_blueprint_certificate_path", "/k.pem")
				.missingSettings().size());
		assertEquals(List.of(), obo("ms_agent_blueprint_secret", null, "ms_agent_blueprint_managed_identity",
				"system").missingSettings());
	}

	@Test
	void aTenantThatNamesNoOneTenantIsRefused() {
		for (String shared : List.of("common", "organizations", "Consumers")) {
			String missing = String.join(", ", obo("ms_tenant", shared).missingSettings());
			assertTrue(missing.contains("ms_agent_tenant") && missing.contains(shared), missing);
		}
		// the SEMOSS login may stay multi tenant when the agent's tenant is set
		assertEquals(List.of(), obo("ms_tenant", "common", "ms_agent_tenant", "fabrikam.com").missingSettings());
	}
}
