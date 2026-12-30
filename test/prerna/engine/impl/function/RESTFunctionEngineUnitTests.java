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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.nio.file.Path;
import java.util.Map.Entry;
import java.util.Properties;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.engine.api.IFunctionEngine;
import prerna.om.Insight;
import prerna.util.Constants;
import prerna.util.Utility;

public class RESTFunctionEngineUnitTests {
	private Insight insight;
	private User user;
	private RESTFunctionEngine engine;

	@BeforeEach
	void setUp() {
		user = mock(User.class);
		// using inner class to access abstract methods
		engine = new RESTFunctionEngine();
		insight = mock(Insight.class);
	}

	@Test
	void testOpen(@TempDir Path baseFolder) throws Exception {
		Properties testProps = new Properties();
		String testEngine = "asdf-1234";
		String testEngineName = "engine_name";
		String functionName = "function_name";
		String functionDescription = "function_description";
		String httpMethod = "GET";
		String url = "http://test.url";

		testProps.setProperty(Constants.ENGINE, testEngine);
		testProps.setProperty(Constants.ENGINE_ALIAS, testEngineName);
		testProps.setProperty(IFunctionEngine.NAME_KEY, functionName);
		testProps.setProperty(IFunctionEngine.DESCRIPTION_KEY, functionDescription);
		testProps.setProperty("HTTP_METHOD", httpMethod);
		testProps.setProperty("URL", url);

		try (MockedStatic<Utility> u = Mockito.mockStatic(Utility.class);) {
			u.when(Utility::getBaseFolder).thenReturn(baseFolder.toString());
			engine.open(testProps);
			Properties engineProps = engine.getSmssProp();
			for (Entry<Object, Object> testProp : testProps.entrySet()) {
				assertTrue(engineProps.containsKey(testProp.getKey()));
				assertTrue(engineProps.containsValue(testProp.getValue()));
			}
		}
	}

	@Test
	void testOpenNoHTTPMethod(@TempDir Path baseFolder) throws Exception {
		Properties testProps = new Properties();
		String testEngine = "asdf-1234";
		String testEngineName = "engine_name";
		String functionName = "function_name";
		String functionDescription = "function_description";
		String httpMethod = "GET";
		String url = "http://test.url";

		testProps.setProperty(Constants.ENGINE, testEngine);
		testProps.setProperty(Constants.ENGINE_ALIAS, testEngineName);
		testProps.setProperty(IFunctionEngine.NAME_KEY, functionName);
		testProps.setProperty(IFunctionEngine.DESCRIPTION_KEY, functionDescription);
//		testProps.setProperty("HTTP_METHOD", httpMethod);
		testProps.setProperty("URL", url);

		try (MockedStatic<Utility> u = Mockito.mockStatic(Utility.class, Mockito.CALLS_REAL_METHODS)) {
			u.when(Utility::getBaseFolder).thenReturn(baseFolder.toString());
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> engine.open(testProps));
			assertEquals("Must provide HTTP_METHOD.", e.getMessage());
		}
	}

	@Test
	void testOpenNoURL(@TempDir Path baseFolder) throws Exception {
		Properties testProps = new Properties();
		String testEngine = "asdf-1234";
		String testEngineName = "engine_name";
		String functionName = "function_name";
		String functionDescription = "function_description";
		String httpMethod = "GET";
		String url = "http://test.url";

		testProps.setProperty(Constants.ENGINE, testEngine);
		testProps.setProperty(Constants.ENGINE_ALIAS, testEngineName);
		testProps.setProperty(IFunctionEngine.NAME_KEY, functionName);
		testProps.setProperty(IFunctionEngine.DESCRIPTION_KEY, functionDescription);
		testProps.setProperty("HTTP_METHOD", httpMethod);
//		testProps.setProperty("URL", url);

		try (MockedStatic<Utility> u = Mockito.mockStatic(Utility.class, Mockito.CALLS_REAL_METHODS)) {
			u.when(Utility::getBaseFolder).thenReturn(baseFolder.toString());
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> engine.open(testProps));
			assertEquals("Must provide BASE_URL.", e.getMessage());
		}
	}

	@Test
	void testGetCatalogSubType() {
		assertEquals("REST", engine.getCatalogSubType(null));
	}

	private static Properties legacyProps(String method, String url) {
		Properties props = new Properties();
		props.setProperty(Constants.ENGINE, "asdf-1234");
		props.setProperty(Constants.ENGINE_ALIAS, "engine_name");
		props.setProperty(IFunctionEngine.NAME_KEY, "function_name");
		props.setProperty(IFunctionEngine.DESCRIPTION_KEY, "function_description");
		props.setProperty("HTTP_METHOD", method);
		props.setProperty("URL", url);
		return props;
	}

	@Test
	void anOriginalEngineIsReadAsAHostPathAndFixedQuery() {
		Properties props = legacyProps("GET", "https://api.example.com:8443/v1/search?key=abc&mode=fast");
		props.setProperty("HEADERS", "{\"X-Trace\":\"t\"}");
		RESTFunctionEngine.Settings settings = RESTFunctionEngine.parse(props);
		assertEquals("https://api.example.com:8443", settings.baseUrl());
		assertEquals(RESTFunctionEngine.AuthType.NONE, settings.authType());
		assertEquals("/v1/search", settings.template().path());
		assertTrue(settings.template().isLegacy());
		assertEquals(2, settings.template().query().size());
		assertEquals("key", settings.template().query().get(0).name());
		assertEquals("X-Trace", settings.template().headers().get(0).name());
	}

	@Test
	void anOriginalEngineKeepsItsDeclaredParameters(@TempDir Path baseFolder) throws Exception {
		Properties props = legacyProps("POST", "http://test.url/items");
		props.setProperty(IFunctionEngine.PARAMETER_KEY,
				"[{\"parameterName\":\"name\",\"parameterType\":\"String\",\"parameterDescription\":\"Who\"},"
						+ "{\"parameterName\":\"count\",\"parameterType\":\"Integer\"}]");
		props.setProperty(IFunctionEngine.REQUIRED_PARAMETER_KEY, "[\"name\"]");
		props.setProperty("CONTENT_TYPE", "JSON");
		try (MockedStatic<Utility> u = Mockito.mockStatic(Utility.class)) {
			u.when(Utility::getBaseFolder).thenReturn(baseFolder.toString());
			engine.open(props);
		}
		RESTFunctionEngine.Settings settings = engine.getSettings();
		assertEquals(2, settings.template().parameters().size());
		assertEquals("integer", settings.template().parameters().get(1).type());
		assertTrue(settings.template().parameters().get(0).required());
		assertTrue(!settings.template().parameters().get(1).required());
		assertEquals("{\"name\":\"x\"}", new String(
				settings.template().render(java.util.Map.of("name", "x")).body(), java.nio.charset.StandardCharsets.UTF_8));
	}

	@Test
	void anOriginalEngineWithABadUrlIsRejected() {
		assertThrows(IllegalArgumentException.class,
				() -> RESTFunctionEngine.parse(legacyProps("GET", "ftp://test.url/x")));
		assertThrows(IllegalArgumentException.class,
				() -> RESTFunctionEngine.parse(legacyProps("GET", "https://user:pw@test.url/x")));
	}
}
