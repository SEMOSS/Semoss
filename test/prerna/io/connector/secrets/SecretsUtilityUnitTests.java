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
package prerna.io.connector.secrets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.engine.api.IEngine.CATALOG_TYPE;

class SecretsUtilityUnitTests {

	private static final String ENGINE_ID = "7d4c8f2e";
	private static final String ENGINE_NAME = "Sales";

	@Test
	void theSettingsAreHeldTheWayAnSmssFileHoldsThem() {
		Map<String, Object> secrets = new HashMap<>();
		secrets.put("PASSWORD", "p\"w");
		secrets.put("hostname", "db.example.com");
		secrets.put("port", 5432L);
		secrets.put("Use_Ssl", true);
		secrets.put("scopes", List.of("read", "<all>"));
		secrets.put("SCHEMA", null);

		assertEquals(Map.of("PASSWORD", "p\"w", "HOSTNAME", "db.example.com", "PORT", "5432", "USE_SSL", "true",
				"SCOPES", "[\"read\",\"<all>\"]"), settingsFrom(secrets));
	}

	@Test
	void anEngineWithoutSecretsHasNoSettings() {
		assertEquals(Map.of(), settingsFrom(Map.of()));
		assertEquals(Map.of(), settingsFrom(null));
	}

	@Test
	void thereAreNoSettingsWithoutASecretStore() {
		try (MockedStatic<SecretsFactory> factory = mockStatic(SecretsFactory.class)) {
			assertEquals(Map.of(), SecretsUtility.getEngineSettings(CATALOG_TYPE.DATABASE, ENGINE_ID, ENGINE_NAME));
		}
	}

	private static Map<String, String> settingsFrom(Map<String, Object> secrets) {
		ISecrets store = mock(ISecrets.class);
		when(store.getEngineSecrets(CATALOG_TYPE.DATABASE, ENGINE_ID, ENGINE_NAME)).thenReturn(secrets);
		try (MockedStatic<SecretsFactory> factory = mockStatic(SecretsFactory.class)) {
			factory.when(SecretsFactory::getSecretConnector).thenReturn(store);
			return SecretsUtility.getEngineSettings(CATALOG_TYPE.DATABASE, ENGINE_ID, ENGINE_NAME);
		}
	}
}
