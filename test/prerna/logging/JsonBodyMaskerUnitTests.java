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
package prerna.logging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.Test;

import prerna.security.SecretRedactor;
import prerna.util.Constants;

/**
 * What the Activity Log keeps of the request and response of an engine call.
 */
class JsonBodyMaskerUnitTests {

	private static final String MASK = Constants.SENSITIVE_INFO_MASK;

	@Test
	void theValueOfASecretKeyIsMaskedWhole() {
		assertEquals("{\"apiKey\":\"" + MASK + "\",\"id\":1}", JsonBodyMasker.mask("{\"apiKey\":\"abc\",\"id\":1}"));
		assertEquals("{\"headers\":\"" + MASK + "\",\"id\":1}",
				JsonBodyMasker.mask("{\"headers\":{\"X-Vendor\":[\"abc\"]},\"id\":1}"));
		assertEquals("[{\"pin\":\"" + MASK + "\"}]", JsonBodyMasker.mask("[{\"pin\":1234}]"));
	}

	@Test
	void aSecretInTheTextOfAnotherFieldIsMasked() {
		assertEquals("{\"question\":\"connect with password=" + MASK + " please\"}",
				JsonBodyMasker.mask("{\"question\":\"connect with password=abc please\"}"));
		assertEquals("{\"response\":\"{\\\"api_key\\\":\\\"" + MASK + "\\\"}\"}",
				JsonBodyMasker.mask("{\"response\":\"{\\\"api_key\\\":\\\"abc\\\"}\"}"));
	}

	@Test
	void aValueAnEngineRecordedIsMaskedInAnyField() {
		Properties settings = new Properties();
		settings.setProperty("API_KEY", "opaque/key\"1234");
		SecretRedactor.recordSecrets("activity-engine", settings);
		try {
			assertEquals("{\"question\":\"is " + MASK + " still valid\",\"id\":1}",
					JsonBodyMasker.mask("{\"question\":\"is opaque/key\\\"1234 still valid\",\"id\":1}"));
		} finally {
			SecretRedactor.forgetSecrets("activity-engine");
		}
	}

	@Test
	void eachLineOfATextIsReadAsALine() {
		assertEquals("{\"question\":\"USER=bob\\npass=" + MASK + "\\npin=" + MASK + "\\nREGION=west\"}",
				JsonBodyMasker.mask("{\"question\":\"USER=bob\\npass=abc\\npin=1234\\nREGION=west\"}"));
	}

	@Test
	void aValueWithNoEndIsHiddenToTheEndOfItsOwnField() {
		Map.of("headers={abc", "headers=" + MASK, "pwd=[\\\"abc", "pwd=" + MASK, "'token': 'abc",
				"'token': '" + MASK + "'")
				.forEach((typed, kept) -> assertEquals("{\"question\":\"" + kept + "\",\"id\":1}",
						JsonBodyMasker.mask("{\"question\":\"" + typed + " and more\",\"id\":1}")));
	}

	@Test
	void aBodyWithoutSecretsIsStoredAsItIs() {
		for (String body : List.of("", "{}", "\"hello\"", "REQUEST NOT TRACKED", "[0.1, 12345678901234567890, 1e5]",
				"{ \"password\" : null, \"token\": true, \"text\": \"caf\u00e9 <b>\" }")) {
			assertSame(body, JsonBodyMasker.mask(body), body);
		}
		assertNull(JsonBodyMasker.mask(null));
	}

	@Test
	void numbersKeepTheirDigitsNextToAMaskedValue() {
		assertEquals("{\"token\":\"" + MASK + "\",\"values\":[0.10,12345678901234567890,1e5]}",
				JsonBodyMasker.mask("{\"token\":\"abc\",\"values\":[0.10,12345678901234567890,1e5]}"));
	}

	@Test
	void textThatIsNotJsonIsMaskedLikeALogMessage() {
		assertEquals("{ refused, password=" + MASK + " }", JsonBodyMasker.mask("{ refused, password=abc }"));
		assertEquals("refused, password=" + MASK, JsonBodyMasker.mask("refused, password=abc"));
	}
}
