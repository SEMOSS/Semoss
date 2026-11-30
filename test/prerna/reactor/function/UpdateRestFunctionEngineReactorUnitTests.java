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
package prerna.reactor.function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.Test;

import prerna.engine.impl.function.RESTFunctionEngine;
import prerna.util.Constants;

public class UpdateRestFunctionEngineReactorUnitTests {

	private static Properties current() {
		Properties props = new Properties();
		props.setProperty("ENGINE", "id-1");
		props.setProperty("ENGINE_ALIAS", "My API");
		props.setProperty("ENGINE_TYPE", "prerna.engine.impl.function.RESTFunctionEngine");
		props.setProperty("PIPELINE", "pipeline.json");
		props.setProperty("FUNCTION_NAME", "My API");
		props.setProperty("FUNCTION_DESCRIPTION", "old");
		props.setProperty("BASE_URL", "https://api.example.com");
		props.setProperty("AUTH_TYPE", "bearer");
		props.setProperty("AUTH_VALUE", "old-secret");
		props.setProperty("REQUEST_PATH", "/old");
		props.setProperty("REQUEST_HEADERS", "{\"X-Old\":\"1\"}");
		return props;
	}

	private static Map<String, String> details(String... keyValues) {
		Map<String, String> details = new LinkedHashMap<>();
		for (int i = 0; i < keyValues.length; i += 2) {
			details.put(keyValues[i], keyValues[i + 1]);
		}
		return details;
	}

	@Test
	public void identityAndOtherSettingsAreKept() {
		Properties merged = UpdateRestFunctionEngineReactor.merge(current(), null,
				details("BASE_URL", "https://api.example.com", "AUTH_TYPE", "bearer", "REQUEST_PATH", "/new"));
		assertEquals("id-1", merged.getProperty("ENGINE"));
		assertEquals("My API", merged.getProperty("ENGINE_ALIAS"));
		assertEquals("pipeline.json", merged.getProperty("PIPELINE"));
		assertEquals("/new", merged.getProperty("REQUEST_PATH"));
		assertNull(merged.getProperty("REQUEST_HEADERS"));
	}

	@Test
	public void aBlankOrMaskedSecretKeepsTheStoredOne() {
		for (String given : new String[] { "", "  ", Constants.SENSITIVE_INFO_MASK }) {
			Properties merged = UpdateRestFunctionEngineReactor.merge(current(), null,
					details("BASE_URL", "https://api.example.com", "AUTH_TYPE", "bearer", "AUTH_VALUE", given));
			assertEquals("old-secret", merged.getProperty("AUTH_VALUE"), "given: '" + given + "'");
		}
		Properties omitted = UpdateRestFunctionEngineReactor.merge(current(), null,
				details("BASE_URL", "https://api.example.com", "AUTH_TYPE", "bearer"));
		assertEquals("old-secret", omitted.getProperty("AUTH_VALUE"));
	}

	@Test
	public void aNewSecretReplacesTheOldOne() {
		Properties merged = UpdateRestFunctionEngineReactor.merge(current(), null,
				details("BASE_URL", "https://api.example.com", "AUTH_TYPE", "bearer", "AUTH_VALUE", "fresh"));
		assertEquals("fresh", merged.getProperty("AUTH_VALUE"));
	}

	@Test
	public void switchingToNoAuthDropsTheSecret() {
		Properties merged = UpdateRestFunctionEngineReactor.merge(current(), null,
				details("BASE_URL", "https://api.example.com", "AUTH_TYPE", "none"));
		assertNull(merged.getProperty("AUTH_VALUE"));
		assertEquals(RESTFunctionEngine.AuthType.NONE, RESTFunctionEngine.parse(merged).authType());
	}

	@Test
	public void secretsFromTheSecretStoreAreKept() {
		Properties fileOnly = new Properties();
		fileOnly.setProperty("ENGINE", "id-1");
		Properties merged = UpdateRestFunctionEngineReactor.merge(fileOnly,
				Map.of("BASE_URL", "https://api.example.com", "AUTH_TYPE", "bearer", "AUTH_VALUE", "stored-secret"),
				details("BASE_URL", "https://api.example.com", "AUTH_TYPE", "bearer"));
		assertEquals("stored-secret", merged.getProperty("AUTH_VALUE"));
	}

	@Test
	public void onlyTheEnginesCallSettingsMayBeChanged() {
		assertThrows(IllegalArgumentException.class, () -> UpdateRestFunctionEngineReactor
				.normalize(Map.of("ENGINE_ALIAS", "Stolen", "BASE_URL", "https://api.example.com")));
		assertThrows(IllegalArgumentException.class,
				() -> UpdateRestFunctionEngineReactor.normalize(Map.of("pipeline", "x")));
		Map<String, String> ok = UpdateRestFunctionEngineReactor.normalize(new LinkedHashMap<>(Map.of("base_url",
				"https://api.example.com", "FUNCTION_TYPE", "HTTP", "timeout_seconds", 45.0)));
		assertEquals("45", ok.get("TIMEOUT_SECONDS"));
		assertFalse(ok.containsKey("FUNCTION_TYPE"));
	}

	@Test
	public void theFileKeepsUnmanagedLinesAndReplacesManagedOnes() {
		String text = "ENGINE\tid-1\nENGINE_ALIAS\tMy API\n# note\nAUTH_VALUE\told-secret\nREQUEST_PATH\t/old\n"
				+ "REQUEST_HEADERS\t{\"X-Old\":\\\n\t\"1\"}\nPIPELINE\tpipeline.json\n";
		Properties merged = new Properties();
		merged.setProperty("REQUEST_PATH", "/new");
		merged.setProperty("AUTH_VALUE", "fresh");
		String rewritten = UpdateRestFunctionEngineReactor.rewrite(text, merged);
		assertTrue(rewritten.contains("ENGINE\tid-1\n"));
		assertTrue(rewritten.contains("# note\n"));
		assertTrue(rewritten.contains("PIPELINE\tpipeline.json\n"));
		assertFalse(rewritten.contains("old-secret"));
		assertFalse(rewritten.contains("X-Old"));
		assertTrue(rewritten.contains("REQUEST_PATH\t/new\n"));
		assertTrue(rewritten.contains("AUTH_VALUE\tfresh\n"));
		assertEquals(1, rewritten.split("REQUEST_PATH", -1).length - 1);
	}

	@Test
	public void aSecretIsNotCarriedOverToADifferentAuthType() {
		// bearer -> api_key with a blank key must not reuse the bearer token as the key
		Properties merged = UpdateRestFunctionEngineReactor.merge(current(), null,
				details("BASE_URL", "https://api.example.com", "AUTH_TYPE", "api_key"));
		assertNull(merged.getProperty("AUTH_VALUE"));
		assertThrows(IllegalArgumentException.class, () -> RESTFunctionEngine.parse(merged));
	}

	@Test
	public void savingAnOriginalEngineReplacesItsOldSettings() {
		Properties original = new Properties();
		original.setProperty("ENGINE", "id-2");
		original.setProperty("FUNCTION_NAME", "Old");
		original.setProperty("FUNCTION_DESCRIPTION", "old");
		original.setProperty("HTTP_METHOD", "GET");
		original.setProperty("URL", "https://api.example.com/v1/search");
		original.setProperty("HEADERS", "{\"X-Trace\":\"t\"}");
		original.setProperty("CONTENT_TYPE", "JSON");
		Properties merged = UpdateRestFunctionEngineReactor.merge(original, null,
				details("BASE_URL", "https://api.example.com", "REQUEST_PATH", "/v1/search", "HTTP_METHOD", "GET"));
		assertNull(merged.getProperty("URL"));
		assertNull(merged.getProperty("HEADERS"));
		assertNull(merged.getProperty("CONTENT_TYPE"));
		assertEquals("id-2", merged.getProperty("ENGINE"));
		assertEquals("https://api.example.com", RESTFunctionEngine.parse(merged).baseUrl());
	}
}
