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

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.sun.net.httpserver.HttpServer;

import prerna.auth.User;
import prerna.engine.api.IFunctionEngine;
import prerna.om.Insight;
import prerna.util.Constants;
import prerna.util.InternalUtility;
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

	/**
	 * Runs the engine against a local server and returns the query string the
	 * server received.
	 *
	 * @param httpMethod the engine's HTTP method
	 * @param path       the path of the engine's URL, with its query if it has one
	 * @param parameters the parameters of the call
	 * @return the query string as it was sent, or null when there was none
	 */
	private String sentQuery(String httpMethod, String path, Map<String, Object> parameters) throws Exception {
		AtomicReference<String> method = new AtomicReference<>();
		AtomicReference<String> query = new AtomicReference<>();
		Properties savedCoreProp = InternalUtility.getCoreProp();
		InternalUtility.setCoreProp(new Properties());
		HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		try {
			server.createContext("/api", exchange -> {
				method.set(exchange.getRequestMethod());
				query.set(exchange.getRequestURI().getRawQuery());
				exchange.sendResponseHeaders(200, -1);
				exchange.close();
			});
			server.start();

			Properties testProps = new Properties();
			testProps.setProperty(Constants.ENGINE, "asdf-1234");
			testProps.setProperty(Constants.ENGINE_ALIAS, "engine_name");
			testProps.setProperty(IFunctionEngine.NAME_KEY, "function_name");
			testProps.setProperty(IFunctionEngine.DESCRIPTION_KEY, "function_description");
			testProps.setProperty("HTTP_METHOD", httpMethod);
			testProps.setProperty("URL", "http://127.0.0.1:" + server.getAddress().getPort() + path);
			engine.setBasic(true);
			engine.open(testProps);
			engine.execute(parameters);
			assertEquals(httpMethod, method.get());
			return query.get();
		} finally {
			server.stop(0);
			InternalUtility.setCoreProp(savedCoreProp);
		}
	}

	/**
	 * Reads a query string the way a server does.
	 *
	 * @param query the query string as it was sent
	 * @return the parameters by name
	 */
	private static Map<String, String> decode(String query) {
		Map<String, String> parameters = new HashMap<>();
		for (String parameter : query.split("&")) {
			String[] parts = parameter.split("=", 2);
			parameters.put(URLDecoder.decode(parts[0], StandardCharsets.UTF_8),
					URLDecoder.decode(parts[1], StandardCharsets.UTF_8));
		}
		return parameters;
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
			assertEquals("RESTFunctionEngine only supports GET, HEAD, POST, or PUT requests", e.getMessage());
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
			assertEquals("Must provide a URL", e.getMessage());
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "GET", "HEAD" })
	void everyParameterArrivesAsItWasGiven(String httpMethod) throws Exception {
		Map<String, Object> parameters = new HashMap<>();
		parameters.put("q", "a b&c#d%+e=f");
		parameters.put("filter name", "{\"id\":1}");
		parameters.put("limit", 5);

		assertEquals(Map.of("q", "a b&c#d%+e=f", "filter name", "{\"id\":1}", "limit", "5"),
				decode(sentQuery(httpMethod, "/api", parameters)));
	}

	@Test
	void aPlainValueIsSentUnchanged() throws Exception {
		Map<String, Object> parameters = new HashMap<>();
		parameters.put("q", "chicago");

		assertEquals("q=chicago", sentQuery("GET", "/api", parameters));
	}

	@Test
	void theParametersFollowTheQueryOfTheUrl() throws Exception {
		Map<String, Object> parameters = new HashMap<>();
		parameters.put("q", "new york");

		assertEquals("version=2&q=new+york", sentQuery("GET", "/api?version=2", parameters));
	}

	@Test
	void testGetCatalogSubType() {
		assertEquals("REST", engine.getCatalogSubType(null));
	}
}
