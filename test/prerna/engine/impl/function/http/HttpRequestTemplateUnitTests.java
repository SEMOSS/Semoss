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
package prerna.engine.impl.function.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.Test;

import prerna.engine.impl.function.http.HttpRequestTemplate.ParameterSpec;
import prerna.engine.impl.function.http.HttpRequestTemplate.RenderedRequest;

public class HttpRequestTemplateUnitTests {

	private static Properties props(String... keyValues) {
		Properties props = new Properties();
		for (int i = 0; i < keyValues.length; i += 2) {
			props.setProperty(keyValues[i], keyValues[i + 1]);
		}
		return props;
	}

	private static HttpRequestTemplate parse(String... keyValues) {
		return HttpRequestTemplate.parse(props(keyValues));
	}

	private static String queryValue(RenderedRequest request, String name) {
		return request.query().stream().filter(entry -> entry.getKey().equals(name)).map(Map.Entry::getValue)
				.findFirst().orElse(null);
	}

	private static String body(RenderedRequest request) {
		return new String(request.body(), StandardCharsets.UTF_8);
	}

	// ---- parsing ---------------------------------------------------------

	@Test
	public void aBareTemplateIsAGetOfTheRoot() {
		HttpRequestTemplate template = parse();
		assertEquals("GET", template.method());
		assertEquals("/", template.path());
		assertEquals(HttpRequestTemplate.BodyType.NONE, template.bodyType());
		assertEquals(HttpRequestTemplate.DEFAULT_TIMEOUT_SECONDS, template.timeoutSeconds());
		assertTrue(template.parameters().isEmpty());
	}

	@Test
	public void parametersAreTheDistinctPlaceholdersInFirstUseOrder() {
		HttpRequestTemplate template = parse("REQUEST_PATH", "/repos/{{owner}}/{{repo}}", "REQUEST_QUERY",
				"{\"page\":\"{{ page }}\",\"again\":\"{{owner}}\"}", "REQUEST_HEADERS", "{\"X-Team\":\"{{team}}\"}");
		assertEquals(List.of("owner", "repo", "page", "team"),
				template.parameters().stream().map(ParameterSpec::name).toList());
	}

	@Test
	public void aParameterIsRequiredUnlessItHasADefault() {
		HttpRequestTemplate template = parse("REQUEST_PATH", "/x/{{id}}", "REQUEST_QUERY", "{\"n\":\"{{n}}\"}",
				"PARAMETER_DEFAULTS", "{\"n\":10}", "FUNCTION_PARAMETERS",
				"[{\"parameterName\":\"n\",\"parameterType\":\"integer\",\"parameterDescription\":\"Page size\"}]");
		ParameterSpec id = template.parameters().get(0);
		ParameterSpec n = template.parameters().get(1);
		assertTrue(id.required());
		assertEquals("string", id.type());
		assertEquals(false, n.required());
		assertEquals("integer", n.type());
		assertEquals(10L, n.defaultValue());
		assertEquals("Page size", n.description());
	}

	@Test
	public void rejectsBadSettings() {
		for (String[] bad : new String[][] { { "HTTP_METHOD", "TRACE" }, { "REQUEST_PATH", "items" },
				{ "REQUEST_PATH", "//evil.example.net" }, { "REQUEST_PATH", "/a?b=1" }, { "REQUEST_PATH", "/a b" },
				{ "REQUEST_PATH", "/x/{{ bad name }}" }, { "BODY_TYPE", "multipart" }, { "TIMEOUT_SECONDS", "0" },
				{ "TIMEOUT_SECONDS", "121" }, { "TIMEOUT_SECONDS", "soon" }, { "REQUEST_QUERY", "not json" } }) {
			assertThrows(IllegalArgumentException.class, () -> parse(bad), String.join("=", bad));
		}
	}

	@Test
	public void credentialsCannotBeTypedIntoHeaders() {
		for (String name : new String[] { "Authorization", "cookie", "X-Api-Key" }) {
			assertThrows(IllegalArgumentException.class,
					() -> parse("REQUEST_HEADERS", "{\"" + name + "\":\"abc\"}"), name);
		}
		assertThrows(IllegalArgumentException.class, () -> parse("REQUEST_HEADERS", "{\"Bad Name\":\"a\"}"));
	}

	@Test
	public void aBodyNeedsABodyTypeAndAMethodThatCanSendOne() {
		assertThrows(IllegalArgumentException.class, () -> parse("HTTP_METHOD", "GET", "BODY_TYPE", "json",
				"REQUEST_BODY", "{}"));
		assertThrows(IllegalArgumentException.class, () -> parse("HTTP_METHOD", "POST", "BODY_TYPE", "json"));
		assertThrows(IllegalArgumentException.class, () -> parse("HTTP_METHOD", "POST", "BODY_TYPE", "json",
				"REQUEST_BODY", "{\"a\": }"));
	}

	@Test
	public void declaredOrDefaultedParametersMustBeUsed() {
		assertThrows(IllegalArgumentException.class, () -> parse("REQUEST_PATH", "/x", "FUNCTION_PARAMETERS",
				"[{\"parameterName\":\"ghost\",\"parameterType\":\"string\"}]"));
		assertThrows(IllegalArgumentException.class,
				() -> parse("REQUEST_PATH", "/x", "PARAMETER_DEFAULTS", "{\"ghost\":1}"));
		assertThrows(IllegalArgumentException.class, () -> parse("REQUEST_PATH", "/x/{{a}}", "FUNCTION_PARAMETERS",
				"[{\"parameterName\":\"a\",\"parameterType\":\"date\"}]"));
	}

	// ---- rendering ---------------------------------------------------------

	@Test
	public void pathValuesAreEncodedAndCannotChangeThePathStructure() {
		HttpRequestTemplate template = parse("REQUEST_PATH", "/repos/{{owner}}/{{repo}}");
		RenderedRequest request = template.render(Map.of("owner", "a/b", "repo", "x y?z#w"));
		assertEquals("/repos/a%2Fb/x%20y%3Fz%23w", request.path());
	}

	@Test
	public void queryAndHeaderValuesAreFilledIn() {
		HttpRequestTemplate template = parse("REQUEST_PATH", "/s", "REQUEST_QUERY",
				"{\"q\":\"{{term}}\",\"fixed\":\"1\"}", "REQUEST_HEADERS", "{\"X-Team\":\"team-{{team}}\"}");
		RenderedRequest request = template.render(Map.of("term", "cats & dogs", "team", "data"));
		assertEquals(java.util.List.of(Map.entry("q", "cats & dogs"), Map.entry("fixed", "1")), request.query());
		assertEquals("team-data", request.headers().get("X-Team"));
	}

	@Test
	public void aHeaderValueWithALineBreakIsRefused() {
		HttpRequestTemplate template = parse("REQUEST_PATH", "/s", "REQUEST_HEADERS", "{\"X-A\":\"{{a}}\"}");
		assertThrows(IllegalArgumentException.class, () -> template.render(Map.of("a", "one\r\nX-Evil: 1")));
	}

	@Test
	public void missingRequiredAndUnknownParametersAreNamed() {
		HttpRequestTemplate template = parse("REQUEST_PATH", "/x/{{id}}");
		IllegalArgumentException missing = assertThrows(IllegalArgumentException.class, () -> template.render(Map.of()));
		assertTrue(missing.getMessage().contains("id"));
		assertThrows(IllegalArgumentException.class, () -> template.render(Map.of("id", "")));
		IllegalArgumentException unknown = assertThrows(IllegalArgumentException.class,
				() -> template.render(Map.of("id", "1", "oops", "2")));
		assertTrue(unknown.getMessage().contains("oops") && unknown.getMessage().contains("id"));
	}

	@Test
	public void defaultsFillInMissingValues() {
		HttpRequestTemplate template = parse("REQUEST_PATH", "/x", "REQUEST_QUERY", "{\"n\":\"{{n}}\"}",
				"PARAMETER_DEFAULTS", "{\"n\":\"10\"}", "FUNCTION_PARAMETERS",
				"[{\"parameterName\":\"n\",\"parameterType\":\"integer\"}]");
		assertEquals("10", queryValue(template.render(Map.of()), "n"));
		assertEquals("25", queryValue(template.render(Map.of("n", "25")), "n"));
	}

	@Test
	public void valuesAreConvertedToTheirDeclaredType() {
		HttpRequestTemplate template = parse("REQUEST_PATH", "/x/{{id}}", "FUNCTION_PARAMETERS",
				"[{\"parameterName\":\"id\",\"parameterType\":\"integer\"}]");
		assertEquals("/x/42", template.render(Map.of("id", "42")).path());
		assertEquals("/x/42", template.render(Map.of("id", 42.0)).path());
		assertThrows(IllegalArgumentException.class, () -> template.render(Map.of("id", "forty")));
		assertThrows(IllegalArgumentException.class, () -> template.render(Map.of("id", 4.5)));
	}

	@Test
	public void aJsonBodyInsertsEscapedTextInsideQuotesAndTypedValuesWhenBare() {
		HttpRequestTemplate template = parse("HTTP_METHOD", "POST", "REQUEST_PATH", "/items", "BODY_TYPE", "json",
				"REQUEST_BODY", "{\"name\":\"{{name}}\",\"count\":{{count}},\"tags\":{{tags}},\"on\":{{on}}}",
				"FUNCTION_PARAMETERS",
				"[{\"parameterName\":\"count\",\"parameterType\":\"integer\"},{\"parameterName\":\"tags\",\"parameterType\":\"array\"},"
						+ "{\"parameterName\":\"on\",\"parameterType\":\"boolean\"}]");
		RenderedRequest request = template.render(
				Map.of("name", "say \"hi\"\nnow", "count", "3", "tags", "[\"a\",\"b\"]", "on", "true"));
		assertEquals("{\"name\":\"say \\\"hi\\\"\\nnow\",\"count\":3,\"tags\":[\"a\",\"b\"],\"on\":true}", body(request));
		assertEquals("application/json", request.headers().get("Content-Type"));
	}

	@Test
	public void aFormBodyIsEncodedFromItsFields() {
		HttpRequestTemplate template = parse("HTTP_METHOD", "POST", "REQUEST_PATH", "/login", "BODY_TYPE", "form",
				"REQUEST_BODY", "{\"user\":\"{{user}}\",\"grant\":\"password\"}");
		RenderedRequest request = template.render(Map.of("user", "ada lovelace"));
		assertEquals("user=ada+lovelace&grant=password", body(request));
		assertEquals("application/x-www-form-urlencoded", request.headers().get("Content-Type"));
	}

	@Test
	public void aRawBodyKeepsTheCallersContentType() {
		HttpRequestTemplate template = parse("HTTP_METHOD", "POST", "REQUEST_PATH", "/t", "BODY_TYPE", "raw",
				"REQUEST_BODY", "hello {{who}}", "REQUEST_HEADERS", "{\"content-type\":\"text/csv\"}");
		RenderedRequest request = template.render(Map.of("who", "world"));
		assertEquals("hello world", body(request));
		assertEquals("text/csv", request.headers().get("content-type"));
		assertNull(request.headers().get("Content-Type"));
	}

	@Test
	public void noBodyMeansNoBytes() {
		assertNull(parse("REQUEST_PATH", "/x").render(new LinkedHashMap<>()).body());
	}

	// ---- rows ------------------------------------------------------------

	@Test
	public void rowsCanBeSwitchedOffAndStopBeingParameters() {
		HttpRequestTemplate template = parse("REQUEST_PATH", "/x", "REQUEST_QUERY",
				"[{\"name\":\"q\",\"value\":\"{{q}}\"},"
						+ "{\"name\":\"debug\",\"value\":\"{{debug}}\",\"enabled\":false,\"description\":\"off\"}]");
		assertEquals(2, template.query().size());
		assertFalse(template.query().get(1).enabled());
		assertEquals("off", template.query().get(1).description());
		assertEquals(java.util.List.of("q"), template.parameters().stream().map(p -> p.name()).toList());
		RenderedRequest request = template.render(Map.of("q", "cats"));
		assertEquals(java.util.List.of(Map.entry("q", "cats")), request.query());
	}

	@Test
	public void theSameQueryNameCanRepeat() {
		HttpRequestTemplate template = parse("REQUEST_PATH", "/x", "REQUEST_QUERY",
				"[{\"name\":\"tag\",\"value\":\"a\"},{\"name\":\"tag\",\"value\":\"b\"}]");
		assertEquals(java.util.List.of(Map.entry("tag", "a"), Map.entry("tag", "b")),
				template.render(Map.of()).query());
	}

	@Test
	public void theOlderObjectFormStillReads() {
		HttpRequestTemplate template = parse("REQUEST_PATH", "/x", "REQUEST_QUERY", "{\"a\":\"1\"}",
				"REQUEST_HEADERS", "{\"X-Trace\":\"t\"}");
		assertTrue(template.query().get(0).enabled());
		assertEquals("1", queryValue(template.render(Map.of()), "a"));
		assertEquals("t", template.render(Map.of()).headers().get("X-Trace"));
	}

	@Test
	public void aSwitchedOffCredentialHeaderIsHarmlessButAnEnabledOneIsRejected() {
		parse("REQUEST_PATH", "/x", "REQUEST_HEADERS",
				"[{\"name\":\"Authorization\",\"value\":\"x\",\"enabled\":false}]");
		assertThrows(IllegalArgumentException.class, () -> parse("REQUEST_PATH", "/x", "REQUEST_HEADERS",
				"[{\"name\":\"Authorization\",\"value\":\"x\"}]"));
		assertThrows(IllegalArgumentException.class, () -> parse("REQUEST_PATH", "/x", "REQUEST_HEADERS",
				"[{\"name\":\"X-A\",\"value\":\"1\"},{\"name\":\"x-a\",\"value\":\"2\"}]"));
	}

	@Test
	public void formRowsAreEncodedAndSwitchedOffRowsAreSkipped() {
		HttpRequestTemplate template = parse("HTTP_METHOD", "POST", "REQUEST_PATH", "/x", "BODY_TYPE", "form",
				"REQUEST_BODY", "[{\"name\":\"a b\",\"value\":\"{{v}}\"},"
						+ "{\"name\":\"skip\",\"value\":\"1\",\"enabled\":false}]");
		assertEquals(2, template.formRows().size());
		assertEquals("a+b=x+%26+y", body(template.render(Map.of("v", "x & y"))));
		assertThrows(IllegalArgumentException.class, () -> parse("HTTP_METHOD", "POST", "REQUEST_PATH", "/x",
				"BODY_TYPE", "form", "REQUEST_BODY", "[{\"name\":\"skip\",\"value\":\"1\",\"enabled\":false}]"));
	}

	// ---- engines written before templates existed ------------------------

	private static HttpRequestTemplate legacy(String method, boolean json, String... names) {
		java.util.List<HttpRequestTemplate.ParameterSpec> declared = new java.util.ArrayList<>();
		for (int index = 0; index < names.length; index++) {
			declared.add(new HttpRequestTemplate.ParameterSpec(names[index], "string", "", index == 0, null));
		}
		return HttpRequestTemplate.fromLegacy(method, "/search",
				java.util.List.of(new HttpRequestTemplate.Row("fixed", "1", true, "")), Map.of("X-Trace", "t"), json,
				declared);
	}

	@Test
	public void aLegacyGetSendsItsParametersInTheQueryAndLeavesOutOptionalOnes() {
		HttpRequestTemplate template = legacy("GET", true, "q", "page");
		assertTrue(template.isLegacy());
		RenderedRequest request = template.render(Map.of("q", "cats"));
		assertEquals(java.util.List.of(Map.entry("fixed", "1"), Map.entry("q", "cats")), request.query());
		assertEquals("t", request.headers().get("X-Trace"));
		assertNull(request.body());
	}

	@Test
	public void aPlaceholderWithNoValueIsNeverSentAsTheTextNull() {
		// Defensive: render() drops unsupplied optional rows, so nothing reaches this today, but a path or quoted
		// value has no row to drop and must not become "/repos/null".
		Map<String, Object> values = new LinkedHashMap<>();
		values.put("owner", "octocat");
		HttpRequestTemplate.requireValue("owner", values);
		IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
				() -> HttpRequestTemplate.requireValue("repo", values));
		assertTrue(thrown.getMessage().contains("'repo' has no value"));
		values.put("repo", null);
		assertThrows(IllegalArgumentException.class, () -> HttpRequestTemplate.requireValue("repo", values));
	}

	@Test
	public void aLegacyEngineIgnoresArgumentsItNeverDeclaredButStillRequiresDeclaredOnes() {
		HttpRequestTemplate template = legacy("GET", true, "q");
		assertEquals("cats", queryValue(template.render(Map.of("q", "cats", "extra", "1")), "q"));
		assertThrows(IllegalArgumentException.class, () -> template.render(Map.of()));
	}

	@Test
	public void aLegacyPostSendsAllParametersAsJsonOrAsAForm() {
		RenderedRequest asJson = legacy("POST", true, "q", "page").render(Map.of("q", "cats", "page", "2"));
		assertEquals("{\"q\":\"cats\",\"page\":\"2\"}", body(asJson));
		assertEquals("application/json", asJson.headers().get("Content-Type"));
		RenderedRequest asForm = legacy("PUT", false, "q", "page").render(Map.of("q", "cats"));
		assertEquals("q=cats", body(asForm));
		assertEquals("application/x-www-form-urlencoded", asForm.headers().get("Content-Type"));
	}

	@Test
	public void looseLegacyTypeNamesMapOntoTheSupportedOnes() {
		assertEquals("integer", HttpRequestTemplate.legacyType("Int"));
		assertEquals("number", HttpRequestTemplate.legacyType("Double"));
		assertEquals("boolean", HttpRequestTemplate.legacyType("BOOL"));
		assertEquals("array", HttpRequestTemplate.legacyType("List"));
		assertEquals("object", HttpRequestTemplate.legacyType("map"));
		assertEquals("string", HttpRequestTemplate.legacyType("whatever"));
		assertEquals("string", HttpRequestTemplate.legacyType(null));
	}
}
