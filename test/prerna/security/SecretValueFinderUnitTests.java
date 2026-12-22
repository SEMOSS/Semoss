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
package prerna.security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.google.gson.JsonParser;

import prerna.security.SecretValueFinder.SecretValue;

class SecretValueFinderUnitTests {

	private static final String MASK = "********";

	@Test
	void findsAnAssignment() {
		assertEquals("password=" + MASK + ", user=a", maskText("password=abc, user=a"));
		assertEquals("Login(password=" + MASK + ", user=\"a\");",
				maskText("Login(password=\"two words\", user=\"a\");"));
		assertEquals("Login(password=" + MASK + ", user=[\"a\"]);",
				maskText("Login(password=[\"two words\"], user=[\"a\"]);"));
	}

	@Test
	void findsAKeyAfterAnEscapedLineBreakOrTab() {
		assertEquals("{\"q\":\"a\\npass=" + MASK + " b\\n\\tpin=" + MASK + "\"}",
				maskText("{\"q\":\"a\\npass=abc b\\n\\tpin=1234\"}"));
		assertEquals("C:\\token=" + MASK + " x", maskText("C:\\token=abc x"));
		assertEquals("C:\\names=abc", maskText("C:\\names=abc"));
	}

	@Test
	void aPasswordInAConnectionStringCanHoldASemicolon() {
		assertEquals("User=a;Password=" + MASK + " refused", maskText("User=a;Password=ab;cd/ef;Schema=x refused"));
	}

	@Test
	void findsTheSecretAfterAnAuthorizationScheme() {
		assertEquals("Authorization: " + MASK + " was refused",
				maskText("Authorization: Basic YWJjOmRlZg== was refused"));
		assertEquals("Authorization: " + MASK + " was refused", maskText("Authorization: Bearer abc.def was refused"));
		assertEquals("Authorization: " + MASK + " was refused",
				maskText("Authorization: Bearer [REDACTED] was refused"));
	}

	@Test
	void findsAQueryParameterAndKeepsTheRestOfTheUrl() {
		assertEquals("GET https://x/f?api_key=" + MASK + "&user=1", maskText("GET https://x/f?api_key=abc&user=1"));
		assertEquals("GET https://x/f?$skiptoken=" + MASK + "&$top=5",
				maskText("GET https://x/f?$skiptoken=abc&$top=5"));
		assertEquals("{\\\"url\\\":\\\"https://x/f?tempauth=" + MASK + "\\\"}",
				maskText("{\\\"url\\\":\\\"https://x/f?tempauth=abc\\\"}"));
	}

	@Test
	void findsJsonAndPythonValuesAndKeepsTheirQuotes() {
		assertEquals("{\"apiKey\":\"" + MASK + "\",\"id\":1}", maskText("{\"apiKey\":\"abc\",\"id\":1}"));
		assertEquals("{'api_key': '" + MASK + "', 'id': 1}", maskText("{'api_key': 'abc', 'id': 1}"));
		assertEquals("{\"pin\":\"" + MASK + "\"}", maskText("{\"pin\":12345}"));
	}

	@Test
	void aQuoteInsideAValueDoesNotEndIt() {
		assertEquals("{\"token\":\"" + MASK + "\",\"id\":1}", maskText("{\"token\":\"first\\\"second\",\"id\":1}"));
		assertEquals("{\"token\":\"" + MASK + "\",\"id\":1}",
				maskText("{\"token\":\"ends in a backslash\\\\\",\"id\":1}"));
	}

	@Test
	void findsJsonInsideAStringAtAnyDepth() {
		String inner = "{\"apiKey\":\"a\\\"b\",\"id\":1}";
		for (int depth = 1; depth <= 3; depth++) {
			String text = "{\"detail\":" + quoted(inner, depth) + "}";

			String masked = maskText(text);

			assertEquals("{\"detail\":" + quoted("{\"apiKey\":\"" + MASK + "\",\"id\":1}", depth) + "}", masked);
			assertTrue(SecretValueFinder.findInText(text).get(0).isInNestedJson());
		}
		assertFalse(SecretValueFinder.findInText(inner).get(0).isInNestedJson());
	}

	@Test
	void findsASecretInsideTheValueOfAnotherKey() {
		assertEquals("{\"detail\":\"login failed with password=" + MASK + "\",\"code\":401}",
				maskText("{\"detail\":\"login failed with password=abc\",\"code\":401}"));
		assertEquals("{\"message\":\"bad config {'api_key': '" + MASK + "'}\"}",
				maskText("{\"message\":\"bad config {'api_key': 'abc'}\"}"));
	}

	@Test
	void aListOrObjectUnderASecretKeyIsFoundWhole() {
		String masked = maskText("{\"headers\":{\"X-Vendor\":\"a}b\",\"Accept\":[\"json\"]},\"ok\":1}");

		assertEquals("{\"headers\":\"" + MASK + "\",\"ok\":1}", masked);
		assertTrue(JsonParser.parseString(masked).isJsonObject());
		assertEquals("{\"tokens\":[\"kept\"],\"token\":\"" + MASK + "\"}",
				maskText("{\"tokens\":[\"kept\"],\"token\":[\"a]b\",\"c\"]}"));
	}

	@Test
	void aValueThatIsCutShortRunsToTheEndOfItsText() {
		assertEquals("client_secret=" + MASK, maskText("client_secret='abc and more"));
		assertEquals("{\"headers\":\"" + MASK + "\"", maskText("{\"headers\":{\"X-Vendor\":\"abc"));
		assertEquals("{\"a\":\"{\\\"token\\\":\\\"" + MASK + "\\\"\",\"b\":\"kept\"}",
				maskText("{\"a\":\"{\\\"token\\\":\\\"abc\",\"b\":\"kept\"}"));
	}

	@Test
	void valuesThatOnlySayWhetherThereIsASecretStay() {
		String text = "{\"token\":false,\"password\":null} {'secret': None} api_key=true password:";

		assertSame(text, maskText(text));
	}

	@Test
	void otherTextComesBackAsTheSameString() {
		String text = "Opened ENGINE=abc with MAX_TOKENS=1000, \"model\":\"gpt\" and {\"a\":[1,{\"b\":'c'}]} \\";

		assertSame(text, maskText(text));
	}

	@Test
	void aLogMessageNeedsQuotesAroundAKeyBeforeAColon() {
		String sentence = "unexpected token: FROM required: ) in statement";

		assertSame(sentence, maskLogMessage(sentence));
		assertEquals("unexpected token: " + MASK + " required: ) in statement", maskText(sentence));
		assertEquals("{\"token\":\"" + MASK + "\"} password=" + MASK,
				maskLogMessage("{\"token\":\"abc\"} password=abc"));
	}

	@Test
	void aLogMessageNeedsNoQuotesAroundTheKeyOfAnAuthorizationHeader() {
		String message = "curl -H 'Authorization: Bearer abc.def' -H 'Accept: text/csv'";

		assertEquals("curl -H 'Authorization: " + MASK + "' -H 'Accept: text/csv'", maskLogMessage(message));
	}

	@Test
	void textOfAnySizeIsReadInFull() {
		int size = 1_000_000;
		String longToken = "{\"access_token\":\"" + "A".repeat(size) + "\",\"expires_in\":3600}";
		List<String> repeated = List.of("a", "\\", "\"", " ", "name=value;", "token=[", "token=\\\"", "{\"a\":",
				"token:", "\"token\":", "bearer");

		assertTimeout(Duration.ofSeconds(10), () -> {
			assertEquals("{\"access_token\":\"" + MASK + "\",\"expires_in\":3600}", maskText(longToken));
			for (String part : repeated) {
				String text = part.repeat(size / part.length()) + " password=abc";
				assertFalse(maskText(text).contains("abc"), part);
				assertFalse(maskLogMessage(text).contains("abc"), part);
			}
		});
	}

	@Test
	void whatEverySearchFindsIsMaskedOnceAndInOrder() {
		String text = "0123456789";
		List<SecretValue> combined = SecretValueFinder.combine(List.of(List.of(new SecretValue(6, 8)), List.of(),
				List.of(new SecretValue(1, 3), new SecretValue(7, 9)), List.of(new SecretValue(1, 2))));

		assertEquals("0" + MASK + "345" + MASK + "9", SecretValueFinder.replace(text, combined, MASK));
	}

	private static String maskText(String text) {
		List<SecretValue> values = SecretValueFinder.findInText(text);
		return SecretValueFinder.replace(text, values, MASK);
	}

	private static String maskLogMessage(String message) {
		return SecretValueFinder.replace(message, SecretValueFinder.findInLogMessage(message), MASK);
	}

	/**
	 * JSON written as a string inside JSON, the given number of times.
	 *
	 * @param json  the JSON
	 * @param depth how many times it is put in a string
	 * @return the string, with its quotes
	 */
	private static String quoted(String json, int depth) {
		String text = json;
		for (int i = 0; i < depth; i++) {
			text = "\"" + text.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
		}
		return text;
	}
}
