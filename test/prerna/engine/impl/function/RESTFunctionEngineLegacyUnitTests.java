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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpServer;

/**
 * An engine written before templates existed (a single {@code URL}) must keep
 * calling, and answering, the way it always did.
 */
public class RESTFunctionEngineLegacyUnitTests {

	private HttpServer server;
	private final AtomicReference<String> lastRequest = new AtomicReference<>();
	private final AtomicReference<String> lastBody = new AtomicReference<>();
	private volatile int status = 200;
	private volatile String response = "plain text, not json";

	@BeforeEach
	public void start() throws IOException {
		this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		this.server.createContext("/", exchange -> {
			this.lastRequest.set(exchange.getRequestMethod() + " " + exchange.getRequestURI());
			this.lastBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
			byte[] bytes = this.response.getBytes(StandardCharsets.UTF_8);
			exchange.sendResponseHeaders(this.status, bytes.length == 0 ? -1 : bytes.length);
			if (bytes.length > 0) {
				exchange.getResponseBody().write(bytes);
			}
			exchange.close();
		});
		this.server.start();
	}

	@AfterEach
	public void stop() {
		this.server.stop(0);
	}

	private Properties legacy(String method, String... extra) {
		Properties props = new Properties();
		props.setProperty("HTTP_METHOD", method);
		props.setProperty("URL", "http://127.0.0.1:" + this.server.getAddress().getPort() + "/weather");
		for (int i = 0; i < extra.length; i += 2) {
			props.setProperty(extra[i], extra[i + 1]);
		}
		return props;
	}

	@Test
	public void anOriginalEngineIsRecognisedAndKeepsItsCall() {
		RESTFunctionEngine.Settings settings = RESTFunctionEngine.parse(legacy("GET"));
		assertNotNull(settings.legacy());
		assertTrue(settings.template().isLegacy());
	}

	@Test
	public void getSendsEveryGivenValueAndReturnsTheBodyAsText() {
		Properties props = legacy("GET", "FUNCTION_PARAMETERS",
				"[{\"parameterName\":\"city\",\"parameterType\":\"STRING\"}]");
		RESTFunctionEngine.Settings settings = RESTFunctionEngine.parse(props);
		Object body = RESTFunctionEngine.runLegacy(settings.legacy(), List.of(),
				new java.util.LinkedHashMap<>(Map.of("city", "Paris")));
		assertEquals("plain text, not json", body);
		assertEquals("GET /weather?city=Paris", this.lastRequest.get());

		// a value the engine never declared is still sent, as it always was
		RESTFunctionEngine.runLegacy(settings.legacy(), List.of(),
				new java.util.LinkedHashMap<>(Map.of("unit", "metric")));
		assertEquals("GET /weather?unit=metric", this.lastRequest.get());
	}

	@Test
	public void getEncodesNamesAndValuesSoReservedAndNonAsciiCharactersSurvive() {
		Properties props = legacy("GET", "FUNCTION_PARAMETERS",
				"[{\"parameterName\":\"city\",\"parameterType\":\"STRING\"}]");
		RESTFunctionEngine.Settings settings = RESTFunctionEngine.parse(props);
		RESTFunctionEngine.runLegacy(settings.legacy(), List.of(),
				new java.util.LinkedHashMap<>(Map.of("city", "S\u00e3o Paulo & co=1")));
		assertEquals("GET /weather?city=S%C3%A3o+Paulo+%26+co%3D1", this.lastRequest.get());
	}

	@Test
	public void jsonBodyIsReturnedAsTheOriginalTextNotParsed() {
		this.response = "{\"temp\": 21}";
		RESTFunctionEngine.Settings settings = RESTFunctionEngine.parse(legacy("POST"));
		Map<String, Object> given = new java.util.LinkedHashMap<>();
		given.put("city", "Paris");
		given.put("days", 3);
		Object body = RESTFunctionEngine.runLegacy(settings.legacy(), List.of(), given);
		assertEquals("{\"temp\": 21}", body);
		assertEquals("POST /weather", this.lastRequest.get());
		assertEquals("{\"city\":\"Paris\",\"days\":3}", this.lastBody.get());
	}

	@Test
	public void aStatusOutsideTwoHundredThrowsAsItAlwaysDid() {
		this.status = 500;
		this.response = "boom";
		RESTFunctionEngine.Settings settings = RESTFunctionEngine.parse(legacy("GET"));
		assertThrows(IllegalArgumentException.class,
				() -> RESTFunctionEngine.runLegacy(settings.legacy(), List.of(), Map.of()));
	}

	@Test
	public void requiredValuesAreStillChecked() {
		RESTFunctionEngine.Settings settings = RESTFunctionEngine.parse(legacy("GET", "FUNCTION_PARAMETERS",
				"[{\"parameterName\":\"city\",\"parameterType\":\"STRING\"}]", "FUNCTION_REQUIRED_PARAMETERS",
				"[\"city\"]"));
		IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
				() -> RESTFunctionEngine.runLegacy(settings.legacy(), List.of("city"), Map.of()));
		assertTrue(error.getMessage().contains("city"));
	}

	@Test
	public void theNodeStillGetsTheUsualResultShape() {
		RESTFunctionEngine.Settings settings = RESTFunctionEngine.parse(legacy("GET"));
		Map<String, Object> result = settings.call(Map.of(), 1000);
		assertEquals(200, result.get("status"));
		assertEquals("plain text, not json", result.get("body"));
	}

	@Test
	public void onlyTheOriginalMethodsAreAccepted() {
		assertThrows(IllegalArgumentException.class, () -> RESTFunctionEngine.parse(legacy("DELETE")));
	}
}
