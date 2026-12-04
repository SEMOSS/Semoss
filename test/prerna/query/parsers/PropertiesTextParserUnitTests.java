package prerna.query.parsers;

import static org.junit.jupiter.api.Assertions.assertEquals;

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
	 * Equals signs, colons and quotes inside a value are written as they are, so a
	 * start script stays readable in the smss.
	 */
	@Test
	void aStartScriptIsWrittenAsItReads() {
		String script = "import genai_client;x = genai_client.Client(model_name = '${MODEL}', url = 'http://h:1')";

		assertEquals("INIT_MODEL_ENGINE\t" + script, PropertiesTextParser.format("INIT_MODEL_ENGINE", script));
	}
}
