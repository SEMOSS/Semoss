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
package prerna.engine.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.engine.api.IEngine;
import prerna.engine.impl.function.AbstractReactorFunctionEngine;
import prerna.engine.impl.guardrail.AbstractGuardrailReactorFunctionEngine;
import prerna.engine.impl.storage.AbstractStorageEngine;
import prerna.engine.impl.venv.AbstractVenvEngine;
import prerna.io.connector.secrets.ISecrets;
import prerna.io.connector.secrets.SecretsFactory;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.EngineUtility;

/**
 * The settings an engine reads when it opens, for each of the classes engines
 * extend.
 */
class EngineOpenUnitTests {

	@TempDir
	Path folder;

	@ParameterizedTest
	@ValueSource(classes = { AbstractStorageEngine.class, AbstractReactorFunctionEngine.class,
			AbstractGuardrailReactorFunctionEngine.class, AbstractVenvEngine.class })
	void theArgumentAndTheEnginesSettingsAreOneObject(Class<? extends IEngine> type) throws Exception {
		Properties smss = new Properties();
		smss.setProperty(Constants.ENGINE, "id");
		smss.setProperty(Constants.ENGINE_ALIAS, "name");
		smss.setProperty("region", "us-east-1");
		ISecrets secretStore = mock(ISecrets.class);
		when(secretStore.getEngineSecrets(any(), eq("id"), eq("name"))).thenReturn(Map.of("api_key", "a-stored-key"));

		IEngine engine = mock(type, CALLS_REAL_METHODS);
		try (var secrets = mockStatic(SecretsFactory.class);
				var folders = mockStatic(EngineUtility.class, call -> this.folder.toString());
				var git = mockStatic(AssetUtility.class)) {
			secrets.when(SecretsFactory::getSecretConnector).thenReturn(secretStore);
			git.when(() -> AssetUtility.isGit(any())).thenReturn(true);
			engine.open(smss);
		}

		Properties received = mockingDetails(engine).getInvocations().stream()
				.filter(call -> call.getMethod().getName().equals("openEngine")).findFirst().orElseThrow()
				.getArgument(0);
		assertSame(engine.getSmssProp(), received);
		assertEquals("us-east-1", received.getProperty("REGION"));
		assertEquals("a-stored-key", received.getProperty("api_key"));
	}
}
