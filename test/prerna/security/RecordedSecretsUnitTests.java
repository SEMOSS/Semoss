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
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

class RecordedSecretsUnitTests {

	private static final String MASK = "********";

	@Test
	void everyValueInATextIsReplaced() {
		RecordedSecrets secrets = new RecordedSecrets(List.of("sk-live-1234", "another-key"));

		assertEquals(MASK + " and " + MASK + ", then " + MASK,
				mask(secrets, "sk-live-1234 and another-key, then sk-live-1234"));
	}

	@Test
	void textWithoutAValueComesBackAsTheSameString() {
		String text = "sk-live-9999 is not a recorded key";

		assertSame(text, mask(new RecordedSecrets(List.of("sk-live-1234")), text));
		assertSame(text, mask(RecordedSecrets.NONE, text));
		assertEquals("", mask(new RecordedSecrets(List.of("sk-live-1234")), ""));
	}

	@Test
	void theLongestOfTheValuesThatStartTheSameIsReplaced() {
		RecordedSecrets secrets = new RecordedSecrets(List.of("sk-live-1", "sk-live-1234", "sk-live-1299"));

		assertEquals("key " + MASK + ".", mask(secrets, "key sk-live-1234."));
		assertEquals("key " + MASK + "25.", mask(secrets, "key sk-live-125."));
	}

	@Test
	void valuesThatOverlapLeaveNoPartOfEither() {
		RecordedSecrets secrets = new RecordedSecrets(List.of("1234abcd", "abcd56789"));

		assertEquals("<" + MASK + ">", mask(secrets, "<1234abcd56789>"));
	}

	@Test
	void aValueThatCanBeAWordIsReplacedOnlyOnItsOwn() {
		RecordedSecrets secrets = new RecordedSecrets(List.of("postgres"));

		assertEquals("login failed for " + MASK + ".", mask(secrets, "login failed for postgres."));
		String driver = "org.postgresql.Driver, mypostgres, postgres14";
		assertSame(driver, mask(secrets, driver));
	}

	@Test
	void aLongValueIsReplacedByOneMaskAndFoundWhenItIsCutShort() {
		StringBuilder value = new StringBuilder();
		IntStream.range(0, 1_000).forEach(i -> value.append(i).append('/'));
		RecordedSecrets secrets = new RecordedSecrets(List.of(value.toString()));

		assertEquals("key " + MASK + " end", mask(secrets, "key " + value + " end"));
		assertEquals("key " + MASK, mask(secrets, "key " + value.substring(0, 512)));
	}

	@Test
	void textOfAnySizeIsReadInFull() {
		RecordedSecrets secrets = new RecordedSecrets(
				List.of("a".repeat(10_000), "eyJhbGciOiJub25lIn0", "eyJhbGciOiJIUzI1NiJ9"));

		assertTimeout(Duration.ofSeconds(20), () -> {
			for (String part : List.of("a", "eyJhbGci", "eyJhbGciOiJ", "x")) {
				String replaced = mask(secrets, part.repeat(1_000_000 / part.length()) + " eyJhbGciOiJub25lIn0");
				assertEquals(" " + MASK, replaced.substring(replaced.lastIndexOf(' ')), part);
			}
		});
	}

	private static String mask(RecordedSecrets secrets, String text) {
		return SecretValueFinder.replace(text, secrets.find(text), MASK);
	}
}
