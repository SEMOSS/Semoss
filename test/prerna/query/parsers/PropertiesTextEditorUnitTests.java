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
package prerna.query.parsers;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * How {@link PropertiesTextEditor} changes the values of a properties text and
 * leaves every other line as it is.
 */
class PropertiesTextEditorUnitTests {

	/**
	 * Every separator Properties takes is found, and the key keeps its place.
	 */
	@ParameterizedTest
	@ValueSource(strings = { "OWL\told.owl", "OWL=old.owl", "OWL:old.owl", "OWL old.owl", "  OWL = old.owl", "OWL" })
	void aKeyKeepsItsPlaceHoweverItsLineIsWritten(String line) {
		assertEquals("ENGINE\tid\nOWL\tSales.owl\nURL\tone\n",
				set("ENGINE\tid\n" + line + "\nURL\tone\n", "OWL", "Sales.owl"));
	}

	/**
	 * Only a line that holds the key itself is changed.
	 */
	@Test
	void aLineThatOnlyLooksLikeTheKeyIsLeftAlone() {
		String text = "# OWL old.owl\nOWL_NOTE\tkeep\nNOTE\tfirst \\\nOWL second\n";

		assertEquals(text + "OWL\tSales.owl\n", set(text, "OWL", "Sales.owl"));
	}

	/**
	 * A value on several lines is replaced or removed with all of them.
	 */
	@Test
	void aValueOnSeveralLinesIsChangedWhole() {
		String text = "ENGINE\tid\nNOTE\tfirst \\\n  second \\\n  third\nURL\tone\n";

		assertEquals("ENGINE\tid\nNOTE\tnew\nURL\tone\n", set(text, "NOTE", "new"));
		assertEquals("ENGINE\tid\nURL\tone\n", remove(text, "NOTE"));
	}

	/**
	 * An engine reads its keys without case, so the text keeps one spelling of a
	 * key.
	 */
	@Test
	void aKeyMatchesWithoutCase() {
		assertEquals("OWL\tnew.owl\n", set("owl\told.owl\n", "OWL", "new.owl"));
		assertEquals("", remove("owl\told.owl\n", "OWL"));
	}

	/**
	 * A key the text holds twice has the new value whichever place is read.
	 */
	@Test
	void aKeyInTwoPlacesIsChangedInBoth() {
		assertEquals("OWL\tnew\nURL\tone\nOWL\tnew\n", set("OWL\ta\nURL\tone\nOWL\tb\n", "OWL", "new"));
		assertEquals("URL\tone\n", remove("OWL\ta\nURL\tone\nOWL\tb\n", "OWL"));
	}

	/**
	 * A new key starts on a line of its own, also after a text that ends without a
	 * line break or in the middle of a value.
	 */
	@Test
	void aNewKeyGoesAtTheEndOnItsOwnLine() throws IOException {
		assertEquals("OWL\ta\n", set("", "OWL", "a"));
		assertEquals("ENGINE\tid\nOWL\ta\n", set("ENGINE\tid\n", "OWL", "a"));
		assertEquals("ENGINE\tid\nOWL\ta\n", set("ENGINE\tid", "OWL", "a"));

		for (String text : List.of("FOLDER\tdata\\", "FOLDER\tdata\\\n")) {
			Properties read = read(set(text, "OWL", "a"));
			assertEquals("data", read.getProperty("FOLDER"));
			assertEquals("a", read.getProperty("OWL"));
		}
	}

	/**
	 * Changed and new lines end the way the text does, and the other lines keep
	 * their own ending.
	 */
	@Test
	void lineEndingsAreKept() {
		assertEquals("ENGINE\tid\r\nOWL\tnew\r\n", set("ENGINE\tid\r\nOWL\told\r\n", "OWL", "new"));
		assertEquals("ENGINE\tid\r\nOWL\tnew\r\n", set("ENGINE\tid\r\n", "OWL", "new"));
		assertEquals("ENGINE\tid\r\nURL\tone\nOWL\tnew\r\n", set("ENGINE\tid\r\nURL\tone\n", "OWL", "new"));
	}

	/**
	 * Values are plain text, so none of them can add a line or lose a character.
	 */
	@Test
	void aValueReadsBackExactlyAndAddsNoKey() throws IOException {
		for (String value : List.of("Caf\u00e9 \\ Sales\nURL\tother", "=equals", ":colon", " space", "C:\\semoss\\",
				"\u65e5\u672c", "{\"a\":\"b=c\"}", "")) {
			Properties read = read(set("ENGINE\tid\nNAME\told\nURL\tone\n", "NAME", value));

			assertEquals(value, read.getProperty("NAME"));
			assertEquals("one", read.getProperty("URL"));
			assertEquals(3, read.size());
		}
		assertEquals("NAME\t\n", set("NAME\told\n", "NAME", null));
	}

	/**
	 * The function sees each entry in the plain form, and an entry it leaves alone
	 * keeps its lines as they are written.
	 */
	@Test
	void replacingValuesRewritesOnlyTheOnesThatChange() {
		PropertiesTextEditor editor = new PropertiesTextEditor(
				"# =Sales__1\nFOLDER = db/\\=Sales__1\nNOTE : \\u00e9 \\\n  two\nURL one\n");
		List<String> seen = new ArrayList<>();

		editor.replaceValues((key, value) -> {
			seen.add(key + "|" + value);
			return value.replace("=Sales__1", "=Sales__2");
		});

		assertEquals("# =Sales__1\nFOLDER\tdb/=Sales__2\nNOTE : \\u00e9 \\\n  two\nURL one\n", editor.text());
		assertEquals(List.of("FOLDER|db/=Sales__1", "NOTE|\u00e9 two", "URL|one"), seen.reversed());
	}

	/**
	 * A text with nothing to change comes back as it was.
	 */
	@Test
	void aTextWithNoChangeStaysAsItWas() {
		String text = "ENGINE = id\r\n\r\n! note\nURL\tone";

		assertEquals(text, new PropertiesTextEditor(text).text());
		assertEquals(text, remove(text, "OWL"));
		assertEquals("URL\tone\n", set("URL\tone\n", "URL", "one"));
	}

	private static String set(String text, String key, Object value) {
		PropertiesTextEditor editor = new PropertiesTextEditor(text);
		editor.set(key, value);
		return editor.text();
	}

	private static String remove(String text, String key) {
		PropertiesTextEditor editor = new PropertiesTextEditor(text);
		editor.remove(key);
		return editor.text();
	}

	private static Properties read(String text) throws IOException {
		Properties properties = new Properties();
		properties.load(new StringReader(text));
		return properties;
	}
}
