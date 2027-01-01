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

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

/**
 * Reads the entries of a properties text, such as an smss, in the order the
 * text holds them, with the lines each entry takes, and writes an entry as a
 * line such a text can hold. This class only finds where each entry starts and
 * ends: the key and value of each entry are read by
 * {@link Properties#load(java.io.Reader)} itself, one entry at a time, so they
 * are exactly what an engine reading the text gets. Comments and blank lines
 * are not entries.
 *
 * <p>
 * This is the one place that knows how a properties text is written: which
 * encoding its file is in, how a key or value is escaped, and how a value goes
 * on onto the next line. Use {@link PropertiesTextEditor} to change some of the
 * values of a text.
 */
public final class PropertiesTextParser {

	private static final String LINE_BREAK = "\n";
	private static final String SEPARATOR = "\t";

	/**
	 * One entry of a properties text and the lines it takes.
	 *
	 * @param key       the key, as {@link Properties} reads it
	 * @param value     the value, as {@link Properties} reads it, not trimmed
	 * @param firstLine the index of the entry's first line in
	 *                  {@link PropertiesTextParser#lines(String)}
	 * @param lastLine  the index of its last line, past the first when the value
	 *                  continues onto more lines
	 */
	public record Entry(String key, String value, int firstLine, int lastLine) {
	}

	private PropertiesTextParser() {

	}

	/**
	 * Read the content of a properties file as text: as UTF-8, or as ISO-8859-1
	 * when it is not valid UTF-8, such as a file another program saved in that
	 * encoding. Both give the same text for a file that is plain ASCII.
	 *
	 * @param content the content of the file
	 * @return its text
	 */
	public static String decode(byte[] content) {
		try {
			// A decoder of its own fails on bytes that are not UTF-8, where new String
			// would replace them and lose what they were
			return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(content)).toString();
		} catch (CharacterCodingException e) {
			// ISO-8859-1 has a character for every byte, so it can read any file
			return new String(content, StandardCharsets.ISO_8859_1);
		}
	}

	/**
	 * Split a properties text into its lines at each line feed. A carriage return
	 * before a line feed stays at the end of its line, and a text that ends with a
	 * line feed ends with an empty line.
	 *
	 * @param text the properties text
	 * @return its lines, the indexes {@link Entry} counts in
	 */
	public static String[] lines(String text) {
		return text.split(LINE_BREAK, -1);
	}

	/**
	 * Read the entries of a properties text in the order it holds them. A key that
	 * appears twice gives two entries; {@link Properties} keeps the later value. An
	 * entry {@link Properties} cannot read, such as one with a broken unicode
	 * escape, is given with its key and value as the text writes them, so it can
	 * still be found, masked or replaced. An entry with an empty key gives no
	 * entry.
	 *
	 * @param text the properties text
	 * @return its entries, in order
	 */
	public static List<Entry> parse(String text) {
		List<Entry> entries = new ArrayList<>();
		if (text == null || text.isEmpty()) {
			return entries;
		}
		String[] lines = lines(text);
		int index = 0;
		while (index < lines.length) {
			if (isCommentOrBlank(lines[index])) {
				index++;
				continue;
			}
			int firstLine = index;
			while (continuesOnNextLine(lines[index]) && index + 1 < lines.length) {
				index++;
			}
			int lastLine = index;
			index++;
			String entryText = String.join(LINE_BREAK, Arrays.copyOfRange(lines, firstLine, lastLine + 1));
			Properties properties = new Properties();
			try {
				properties.load(new StringReader(entryText));
			} catch (IllegalArgumentException e) {
				Entry unreadable = unreadableEntry(entryText, firstLine, lastLine);
				if (!unreadable.key().isEmpty()) {
					entries.add(unreadable);
				}
				continue;
			} catch (IOException e) {
				throw new UncheckedIOException(e);
			}
			for (String key : properties.stringPropertyNames()) {
				if (!key.isEmpty()) {
					entries.add(new Entry(key, properties.getProperty(key), firstLine, lastLine));
				}
			}
		}
		return entries;
	}

	/**
	 * Write an entry as one line of a properties text: the key, a tab and the
	 * value, escaped so {@link Properties} reads them back exactly.
	 *
	 * @param key   the key
	 * @param value the value, whose text is written, or null for an empty one
	 * @return the line, without a line break
	 * @see #escapeValue(Object)
	 */
	public static String format(String key, Object value) {
		return escape(key, true) + SEPARATOR + escapeValue(value);
	}

	/**
	 * Escape a whole value the way {@link #format(String, Object)} writes it after
	 * its key, for a template that already holds the key. Line breaks, tabs and
	 * backslashes are escaped, so a value can never end its line early or add a
	 * line of its own, and so is every character outside printable ASCII, so the
	 * line reads the same in any encoding. Equals signs, colons and spaces stay as
	 * they are, except as the first character, so a start script stays readable.
	 *
	 * @param value the value, whose text is escaped, or null for an empty one
	 * @return the escaped value
	 */
	public static String escapeValue(Object value) {
		return value == null ? "" : escape(value.toString(), false);
	}

	private static String escape(String text, boolean isKey) {
		StringBuilder escaped = new StringBuilder(text.length());
		for (int i = 0; i < text.length(); i++) {
			char c = text.charAt(i);
			switch (c) {
			case '\\' -> escaped.append("\\\\");
			case '\t' -> escaped.append("\\t");
			case '\n' -> escaped.append("\\n");
			case '\r' -> escaped.append("\\r");
			case '\f' -> escaped.append("\\f");
			case ' ' -> escaped.append(isKey || i == 0 ? "\\ " : " ");
			case '=', ':' -> escaped.append(isKey || i == 0 ? "\\" + c : String.valueOf(c));
			case '#', '!' -> escaped.append(isKey ? "\\" + c : String.valueOf(c));
			default -> {
				if (c < 0x20 || c > 0x7e) {
					appendUnicodeEscape(escaped, c);
				} else {
					escaped.append(c);
				}
			}
			}
		}
		return escaped.toString();
	}

	private static void appendUnicodeEscape(StringBuilder text, char c) {
		text.append(String.format("\\u%04X", (int) c));
	}

	/**
	 * An entry {@link Properties} cannot read, with its key and value as the text
	 * writes them: the key ends at the first unescaped {@code =}, {@code :} or
	 * white space, and the value is what follows the separator.
	 */
	private static Entry unreadableEntry(String entryText, int firstLine, int lastLine) {
		String text = entryText.strip();
		int keyEnd = 0;
		while (keyEnd < text.length() && !isSeparator(text.charAt(keyEnd))) {
			// A backslash takes the character after it into the key
			keyEnd += text.charAt(keyEnd) == '\\' ? 2 : 1;
		}
		keyEnd = Math.min(keyEnd, text.length());
		int valueStart = keyEnd;
		while (valueStart < text.length() && isSeparator(text.charAt(valueStart))) {
			valueStart++;
		}
		return new Entry(text.substring(0, keyEnd), text.substring(valueStart), firstLine, lastLine);
	}

	private static boolean isSeparator(char c) {
		return c == '=' || c == ':' || Character.isWhitespace(c);
	}

	private static boolean isCommentOrBlank(String line) {
		for (int i = 0; i < line.length(); i++) {
			char c = line.charAt(i);
			if (c == ' ' || c == '\t' || c == '\f') {
				continue;
			}
			return c == '#' || c == '!' || c == '\r';
		}
		return true;
	}

	/**
	 * Whether a value goes on past the end of a line, which it does when the line
	 * ends in a backslash that is not itself escaped.
	 *
	 * @param line a line of the text, with or without its carriage return
	 * @return true when the next line is part of this line's value
	 */
	static boolean continuesOnNextLine(String line) {
		return endsWithOpenBackslash(line.endsWith("\r") ? line.substring(0, line.length() - 1) : line);
	}

	private static boolean endsWithOpenBackslash(CharSequence text) {
		int backslashes = 0;
		while (backslashes < text.length() && text.charAt(text.length() - backslashes - 1) == '\\') {
			backslashes++;
		}
		// Two backslashes are one escaped backslash, so only an odd one is open
		return backslashes % 2 == 1;
	}
}
