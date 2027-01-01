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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * How {@link PropertiesTextParser} reads the entries of a properties text in
 * order, and writes an entry {@link java.util.Properties} reads back exactly.
 */
class PropertiesTextParserUnitTests {

	/**
	 * Comments and blank lines are not entries, and every separator Properties
	 * takes is read.
	 */
	@Test
	void readsTheEntriesInOrderSkippingCommentsAndBlankLines() {
		List<PropertiesTextParser.Entry> entries = PropertiesTextParser
				.parse("# a comment\nB\tb\n\n! another\nA=a\nC : c\n");

		assertEquals(List.of(new PropertiesTextParser.Entry("B", "b", 1, 1),
				new PropertiesTextParser.Entry("A", "a", 4, 4), new PropertiesTextParser.Entry("C", "c", 5, 5)),
				entries);
	}

	/**
	 * A value that ends in a backslash goes on onto the next line, and the entry
	 * takes both lines.
	 */
	@Test
	void readsAValueThatContinuesOntoTheNextLine() {
		List<PropertiesTextParser.Entry> entries = PropertiesTextParser.parse("A\tone \\\n    two\nB\tb\n");

		assertEquals(List.of(new PropertiesTextParser.Entry("A", "one two", 0, 1),
				new PropertiesTextParser.Entry("B", "b", 2, 2)), entries);
	}

	/**
	 * A comment ending in a backslash does not take the next line with it.
	 */
	@Test
	void aCommentEndingInABackslashDoesNotContinue() {
		List<PropertiesTextParser.Entry> entries = PropertiesTextParser.parse("# a note \\\nA\ta\n");

		assertEquals(List.of(new PropertiesTextParser.Entry("A", "a", 1, 1)), entries);
	}

	/**
	 * Escapes are read the way Properties reads them.
	 */
	@Test
	void readsEscapesAsPropertiesDoes() {
		List<PropertiesTextParser.Entry> entries = PropertiesTextParser.parse("A\ta\\tb\\u00e9\\\\c\n");

		assertEquals("a\tb\u00e9\\c", entries.get(0).value());
	}

	/**
	 * A carriage return before a line feed ends the line, as in a file saved on
	 * Windows.
	 */
	@Test
	void readsLinesThatEndInACarriageReturn() {
		List<PropertiesTextParser.Entry> entries = PropertiesTextParser.parse("A\ta\r\nB\tb\r\n");

		assertEquals(List.of(new PropertiesTextParser.Entry("A", "a", 0, 0),
				new PropertiesTextParser.Entry("B", "b", 1, 1)), entries);
	}

	/**
	 * Whatever a value or key holds, the line written for it reads back the same.
	 */
	@Test
	void aFormattedLineReadsBackExactly() {
		String[] values = { "plain", " a leading space", "=starts with an equals sign", ":starts with a colon",
				"a\ttab", "a\nline break", "a back\\slash", "caf\u00e9", "#not a comment", "",
				"genai_client.OpenAiClient(api_key = '${OPEN_AI_KEY}', endpoint = 'https://host:443')" };
		for (String value : values) {
			PropertiesTextParser.Entry entry = PropertiesTextParser.parse(PropertiesTextParser.format("KEY", value))
					.get(0);
			assertEquals("KEY", entry.key());
			assertEquals(value, entry.value());
		}
		for (String key : new String[] { "a key", "a=b", "a:b", "#a", "!a" }) {
			assertEquals(key, PropertiesTextParser.parse(PropertiesTextParser.format(key, "v")).get(0).key());
		}
	}

	/**
	 * A value is written as printable ASCII on one line, so it can neither add a
	 * line nor read differently in another encoding.
	 */
	@Test
	void anEscapedValueIsPrintableAsciiOnOneLine() {
		String escaped = PropertiesTextParser
				.escapeValue("token\nCONNECTION_URL\tjdbc:h2:mem:other\u0000\b\f\rcaf\u00e9 \uD83D\uDE00");

		assertTrue(escaped.chars().allMatch(character -> character >= 0x20 && character <= 0x7e), escaped);
	}

	/**
	 * A value with nothing to escape is written as it is, and a null value is
	 * written empty.
	 */
	@Test
	void aPlainValueIsWrittenAsItIs() {
		String value = "https://mcp.example.com/mcp?user=a:b#top \"quoted\" 'single' !";

		assertEquals(value, PropertiesTextParser.escapeValue(value));
		assertEquals("true", PropertiesTextParser.escapeValue(true));
		assertEquals("", PropertiesTextParser.escapeValue(null));
	}

	/**
	 * A file is read in the encoding it was saved in, UTF-8 or ISO-8859-1.
	 */
	@Test
	void aFileIsReadInTheEncodingItWasSavedIn() {
		String anyLanguage = "# \u65e5\u672c\nNAME\tCaf\u00e9 \u65e5\u672c \uD83D\uDE00\n";
		String accented = "NAME\tCaf\u00e9\nCITY\tK\u00f6ln\n";

		assertEquals(anyLanguage, PropertiesTextParser.decode(anyLanguage.getBytes(StandardCharsets.UTF_8)));
		assertEquals(accented, PropertiesTextParser.decode(accented.getBytes(StandardCharsets.UTF_8)));
		assertEquals(accented, PropertiesTextParser.decode(accented.getBytes(StandardCharsets.ISO_8859_1)));
		assertEquals("", PropertiesTextParser.decode(new byte[0]));
	}

	/**
	 * An entry Properties cannot read is still found, so its value can be masked or
	 * replaced.
	 */
	@Test
	void anEntryWithABrokenEscapeIsGivenAsWritten() {
		List<PropertiesTextParser.Entry> entries = PropertiesTextParser
				.parse("A\ta\nPASSWORD = abc\\u12\nPATH:C:\\users \\\n  more\nB\tb\n");

		assertEquals(List.of(new PropertiesTextParser.Entry("A", "a", 0, 0),
				new PropertiesTextParser.Entry("PASSWORD", "abc\\u12", 1, 1),
				new PropertiesTextParser.Entry("PATH", "C:\\users \\\n  more", 2, 3),
				new PropertiesTextParser.Entry("B", "b", 4, 4)), entries);
	}

	/**
	 * Equals signs, colons and quotes inside a value are written as they are, so a
	 * start script stays readable in the smss.
	 */
	@Test
	void aStartScriptIsWrittenAsItReads() {
		String script = "import genai_client;x = genai_client.Client(model_name = '${MODEL}', url = 'http://h:1')";

		assertEquals("INIT_MODEL_ENGINE\t" + script, PropertiesTextParser.format("INIT_MODEL_ENGINE", script));
	}
}
