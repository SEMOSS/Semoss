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
package prerna.reactor.automation.definition;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.engine.impl.function.http.HttpRequestTemplate.ParameterSpec;
import prerna.reactor.automation.AutomationConstants;

public class AutomationApiRequestValidationUnitTests {

	private static Map<String, Object> config() {
		Map<String, Object> config = new LinkedHashMap<>();
		config.put(AutomationConstants.CONFIG_ENGINE_ID, "engine-1");
		config.put(AutomationConstants.CONFIG_API_ARGUMENTS, Map.of("owner", "SEMOSS"));
		return config;
	}

	private static final List<ParameterSpec> PARAMETERS = List.of(
			new ParameterSpec("owner", "string", "", true, null),
			new ParameterSpec("repo", "string", "", true, null),
			new ParameterSpec("page", "integer", "", false, 1L));

	@Test
	public void acceptsAnEngineAndArguments() {
		assertDoesNotThrow(() -> AutomationDefinitionValidator.validateApiRequestConfig("call", config()));
	}

	@Test
	public void skipRequestMustBeABoolean() {
		Map<String, Object> config = config();
		config.put(AutomationConstants.CONFIG_API_SKIP_REQUEST, true);
		assertDoesNotThrow(() -> AutomationDefinitionValidator.validateApiRequestConfig("call", config));
		config.put(AutomationConstants.CONFIG_API_SKIP_REQUEST, "yes");
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.validateApiRequestConfig("call", config));
	}

	@Test
	public void requiresAnEngine() {
		Map<String, Object> config = config();
		config.remove(AutomationConstants.CONFIG_ENGINE_ID);
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.validateApiRequestConfig("call", config));
	}

	@Test
	public void requiresArgumentsToBeAnObject() {
		Map<String, Object> missing = config();
		missing.remove(AutomationConstants.CONFIG_API_ARGUMENTS);
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.validateApiRequestConfig("call", missing));
		Map<String, Object> wrong = config();
		wrong.put(AutomationConstants.CONFIG_API_ARGUMENTS, "owner=SEMOSS");
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.validateApiRequestConfig("call", wrong));
	}

	@Test
	public void argumentsMustMatchTheEnginesParameters() {
		Map<String, Object> config = config();
		config.put(AutomationConstants.CONFIG_API_ARGUMENTS, Map.of("owner", "SEMOSS", "repo", "Semoss"));
		assertDoesNotThrow(() -> AutomationDefinitionValidator.validateApiArguments("call", config, PARAMETERS));
	}

	@Test
	public void aMissingRequiredArgumentIsNamed() {
		IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.validateApiArguments("call", config(), PARAMETERS));
		org.junit.jupiter.api.Assertions.assertTrue(error.getMessage().contains("repo"));
	}

	@Test
	public void anUnknownArgumentNamesWhatTheEngineAccepts() {
		Map<String, Object> config = config();
		config.put(AutomationConstants.CONFIG_API_ARGUMENTS, Map.of("owner", "a", "repo", "b", "oops", "c"));
		IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.validateApiArguments("call", config, PARAMETERS));
		org.junit.jupiter.api.Assertions.assertTrue(error.getMessage().contains("oops")
				&& error.getMessage().contains("owner"));
	}

	@Test
	public void aScopeReferenceCountsAsProvided() {
		Map<String, Object> config = config();
		config.put(AutomationConstants.CONFIG_API_ARGUMENTS, Map.of("owner", "${prev.owner}", "repo", "${prev.repo}"));
		assertDoesNotThrow(() -> AutomationDefinitionValidator.validateApiArguments("call", config, PARAMETERS));
	}

	@Test
	public void tokenSettingsAreIgnoredWithoutATokenEngineAndCheckedWithOne() {
		Map<String, Object> config = config();
		config.put(AutomationConstants.CONFIG_API_TOKEN_HEADER_NAME, "bad name");
		assertDoesNotThrow(() -> AutomationDefinitionValidator.validateApiRequestConfig("call", config));
		config.put(AutomationConstants.CONFIG_API_TOKEN_ENGINE_ID, "login-1");
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.validateApiRequestConfig("call", config));
		config.put(AutomationConstants.CONFIG_API_TOKEN_HEADER_NAME, "x-access-token");
		config.put(AutomationConstants.CONFIG_API_TOKEN_TTL_SECONDS, 840);
		assertDoesNotThrow(() -> AutomationDefinitionValidator.validateApiRequestConfig("call", config));
		config.put(AutomationConstants.CONFIG_API_TOKEN_TTL_SECONDS, 5);
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.validateApiRequestConfig("call", config));
	}

	@Test
	public void tokenArgumentsAreCheckedAgainstTheTokenEngine() {
		assertDoesNotThrow(() -> AutomationDefinitionValidator.validateTokenArguments("call",
				Map.of("owner", "u", "repo", "r"), PARAMETERS));
		IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.validateTokenArguments("call", Map.of("owner", "u"), PARAMETERS));
		org.junit.jupiter.api.Assertions.assertTrue(error.getMessage().contains("token engine"));
	}

	@Test
	public void aBlankRequiredArgumentIsNotProvided() {
		Map<String, Object> config = config();
		config.put(AutomationConstants.CONFIG_API_ARGUMENTS, Map.of("owner", "a", "repo", "  "));
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.validateApiArguments("call", config, PARAMETERS));
	}
}
