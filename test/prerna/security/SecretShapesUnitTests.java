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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTimeout;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;

class SecretShapesUnitTests {

	private static final String MASK = "********";

	@Test
	void theSignInOfAUrlIsReplacedAndItsAddressStays() {
		assertEquals("GET https://" + MASK + "@api.example.com/v1 failed",
				mask("GET https://svc:hunter22@api.example.com/v1 failed"));
		assertEquals("jdbc:mariadb://" + MASK + "@db:3306/sales", mask("jdbc:mariadb://bob:hunter22@db:3306/sales"));
	}

	@Test
	void theSignInOfAnOracleConnectionIsReplacedAndItsAddressStays() {
		assertEquals("cannot open jdbc:oracle:thin:" + MASK + "@//db:1521/sales",
				mask("cannot open jdbc:oracle:thin:scott/tiger@//db:1521/sales"));
		String withoutSignIn = "jdbc:oracle:thin:@//db:1521/sales";
		assertSame(withoutSignIn, mask(withoutSignIn));
	}

	@Test
	void aBearerTokenIsReplacedAndAnOrdinaryWordStays() {
		assertEquals("sent Bearer " + MASK + " to the api", mask("sent Bearer abc.def-123 to the api"));
		String sentence = "the bearer token expired, so get a new bearer token.";
		assertSame(sentence, mask(sentence));
	}

	@Test
	void aJsonWebTokenAndAPrivateKeyAreReplaced() {
		assertEquals("token " + MASK + " expired",
				mask("token eyJhbGciOiJub25lIn0.eyJzdWIiOiJ0ZXN0In0.c2lnbmF0dXJl expired"));
		assertEquals("key " + MASK + " end",
				mask("key -----BEGIN PRIVATE KEY-----\nMIIE\nabc\n-----END PRIVATE KEY----- end"));
	}

	@Test
	void textWithoutASecretComesBackAsTheSameString() {
		String text = "see https://example.com:8443/a@b?c=1 and mailto:bob@example.com";

		assertSame(text, mask(text));
	}

	@Test
	void thePasswordsInUrlsAreFound() {
		assertEquals(List.of("hunter22", "s3cret"),
				SecretShapes.findUrlPasswords("http://a:hunter22@proxy:80 then jdbc:mysql://b:s3cret@db/x"));
		assertEquals(List.of(), SecretShapes.findUrlPasswords("https://example.com:8443/v1"));
	}

	@Test
	void textOfAnySizeIsReadInFull() {
		List<String> repeated = List.of("://", "://a:", "a://b:", "jdbc:oracle:", "jdbc:oracle:a:", "jdbc:oracle:a:b/",
				"bearer ", "eyJ", "eyJ-", "-----BEGIN ");

		assertTimeout(Duration.ofSeconds(20), () -> {
			for (String part : repeated) {
				String text = part.repeat(1_000_000 / part.length()) + " https://svc:hunter22@host";
				String replaced = mask(text);
				assertEquals(" https://" + MASK + "@host", replaced.substring(replaced.lastIndexOf(' ')), part);
			}
		});
	}

	private static String mask(String text) {
		return SecretValueFinder.replace(text, SecretShapes.find(text), MASK);
	}
}
