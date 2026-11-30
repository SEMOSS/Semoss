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
package prerna.engine.impl.function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.Test;

import prerna.engine.impl.SmssUtilities;

public class RESTFunctionEngineTemplateUnitTests {

	private static Properties props(String... keyValues) {
		Properties props = new Properties();
		props.setProperty(RESTFunctionEngine.BASE_URL_KEY, "https://api.example.com/v2");
		for (int i = 0; i < keyValues.length; i += 2) {
			props.setProperty(keyValues[i], keyValues[i + 1]);
		}
		return props;
	}

	@Test
	public void noAuthByDefault() {
		RESTFunctionEngine.Settings settings = RESTFunctionEngine.parse(props());
		assertEquals("https://api.example.com/v2", settings.baseUrl());
		assertEquals(RESTFunctionEngine.AuthType.NONE, settings.authType());
		assertTrue(settings.authHeaders().isEmpty());
		assertEquals("GET", settings.template().method());
	}

	@Test
	public void bearerSendsAuthorizationHeader() {
		RESTFunctionEngine.Settings settings = RESTFunctionEngine
				.parse(props("AUTH_TYPE", "bearer", "AUTH_VALUE", "tok123"));
		assertEquals(Map.of("Authorization", "Bearer tok123"), settings.authHeaders());
	}

	@Test
	public void basicEncodesUsernameAndPassword() {
		RESTFunctionEngine.Settings settings = RESTFunctionEngine
				.parse(props("AUTH_TYPE", "BASIC", "AUTH_USERNAME", "ada", "AUTH_VALUE", "pw"));
		String expected = Base64.getEncoder().encodeToString("ada:pw".getBytes(StandardCharsets.UTF_8));
		assertEquals(Map.of("Authorization", "Basic " + expected), settings.authHeaders());
	}

	@Test
	public void apiKeyUsesNamedHeaderOrTheDefault() {
		assertEquals(Map.of("X-Api-Key", "k1"),
				RESTFunctionEngine.parse(props("AUTH_TYPE", "api_key", "AUTH_VALUE", "k1")).authHeaders());
		assertEquals(Map.of("api-token", "k2"), RESTFunctionEngine
				.parse(props("AUTH_TYPE", "api_key", "AUTH_VALUE", "k2", "AUTH_HEADER_NAME", "api-token"))
				.authHeaders());
	}

	@Test
	public void authFieldsAreRequiredForTheirType() {
		assertThrows(IllegalArgumentException.class, () -> RESTFunctionEngine.parse(props("AUTH_TYPE", "bearer")));
		assertThrows(IllegalArgumentException.class,
				() -> RESTFunctionEngine.parse(props("AUTH_TYPE", "basic", "AUTH_VALUE", "pw")));
		assertThrows(IllegalArgumentException.class,
				() -> RESTFunctionEngine.parse(props("AUTH_TYPE", "api_key")));
	}

	@Test
	public void unknownAuthTypeIsRejected() {
		assertThrows(IllegalArgumentException.class, () -> RESTFunctionEngine.parse(props("AUTH_TYPE", "oauth")));
	}

	@Test
	public void baseUrlMustBeAPlainHttpUrl() {
		for (String bad : new String[] { "", "api.example.com", "ftp://api.example.com", "https://",
				"https://user:pw@api.example.com", "https://api.example.com/v2?x=1", "https://api.example.com/#top" }) {
			Properties props = props();
			props.setProperty(RESTFunctionEngine.BASE_URL_KEY, bad);
			assertThrows(IllegalArgumentException.class, () -> RESTFunctionEngine.parse(props), bad);
		}
		Properties missing = new Properties();
		assertThrows(IllegalArgumentException.class, () -> RESTFunctionEngine.parse(missing));
	}

	@Test
	public void theCallIsPartOfTheEngine() {
		RESTFunctionEngine.Settings settings = RESTFunctionEngine.parse(props("HTTP_METHOD", "DELETE",
				"REQUEST_PATH", "/items/{{id}}"));
		assertEquals("DELETE", settings.template().method());
		assertEquals("id", settings.template().parameters().get(0).name());
	}

	@Test
	public void callingWithBadParametersFailsBeforeAnyRequest() {
		RESTFunctionEngine.Settings settings = RESTFunctionEngine.parse(props("REQUEST_PATH", "/items/{{id}}"));
		assertThrows(IllegalArgumentException.class, () -> settings.call(Map.of(), 1000));
		assertThrows(IllegalArgumentException.class, () -> settings.call(Map.of("id", "1", "extra", "2"), 1000));
	}

	@Test
	public void subtypeIsRest() {
		assertEquals("REST", new RESTFunctionEngine().getCatalogSubType(new Properties()));
	}

	@Test
	public void theSecretIsConcealedWhenSettingsAreShown() {
		String smss = "ENGINE\tabc\nBASE_URL\thttps://api.example.com\nAUTH_VALUE\ttop-secret\n";
		String shown = SmssUtilities.concealSmssSensitiveInfo(smss);
		assertFalse(shown.contains("top-secret"));
		assertTrue(shown.contains("https://api.example.com"));
	}
}
