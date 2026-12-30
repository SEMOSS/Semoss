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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.Test;

public class GetRestFunctionEngineInfoReactorUnitTests {

	@Test
	@SuppressWarnings("unchecked")
	public void describesTheCallButNeverTheSecret() {
		Properties props = new Properties();
		props.setProperty("FUNCTION_NAME", "Get repo");
		props.setProperty("FUNCTION_DESCRIPTION", "Reads one repository");
		props.setProperty("BASE_URL", "https://api.github.com");
		props.setProperty("AUTH_TYPE", "basic");
		props.setProperty("AUTH_USERNAME", "ada");
		props.setProperty("AUTH_VALUE", "top-secret");
		props.setProperty("REQUEST_PATH", "/repos/{{owner}}/{{repo}}");
		props.setProperty("REQUEST_QUERY", "{\"page\":\"{{page}}\"}");
		props.setProperty("PARAMETER_DEFAULTS", "{\"page\":1}");
		props.setProperty("FUNCTION_PARAMETERS", "[{\"parameterName\":\"page\",\"parameterType\":\"integer\"}]");

		Map<String, Object> info = GetRestFunctionEngineInfoReactor.describe("engine-1", props);

		assertFalse(info.toString().contains("top-secret"));
		assertEquals("basic", info.get("authType"));
		assertEquals("ada", info.get("authUsername"));
		assertEquals("https://api.github.com", info.get("baseUrl"));
		assertEquals("GET", info.get("method"));
		assertEquals("/repos/{{owner}}/{{repo}}", info.get("path"));
		List<Map<String, Object>> parameters = (List<Map<String, Object>>) info.get("parameters");
		assertEquals(List.of("owner", "repo", "page"), parameters.stream().map(p -> p.get("name")).toList());
		assertTrue((Boolean) parameters.get(0).get("required"));
		assertFalse((Boolean) parameters.get(2).get("required"));
		assertEquals(1L, parameters.get(2).get("defaultValue"));
	}

	@Test
	@SuppressWarnings("unchecked")
	public void anOriginalEnginesCredentialHeadersAreNeverShown() {
		Properties props = new Properties();
		props.setProperty("HTTP_METHOD", "GET");
		props.setProperty("URL", "https://api.example.com/weather");
		props.setProperty("HEADERS",
				"{\"Authorization\":\"Bearer top-secret\",\"X-Custom-Token\":\"also-secret\",\"Accept\":\"application/json\"}");

		Map<String, Object> info = GetRestFunctionEngineInfoReactor.describe("engine-2", props);

		assertFalse(info.toString().contains("top-secret"));
		assertFalse(info.toString().contains("also-secret"));
		assertEquals(Boolean.TRUE, info.get("legacy"));
		List<Map<String, Object>> headers = (List<Map<String, Object>>) info.get("headers");
		assertEquals(3, headers.size());
		assertEquals("", headers.get(0).get("value"));
		assertEquals(Boolean.TRUE, headers.get(0).get("masked"));
		assertEquals(Boolean.TRUE, headers.get(1).get("masked"));
		assertEquals("application/json", headers.get(2).get("value"));
		assertFalse(headers.get(2).containsKey("masked"));
	}
}
