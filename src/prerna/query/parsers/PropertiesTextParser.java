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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

/**
 * Reads the entries of a properties text, such as an smss, in the order the text
 * holds them, with the lines each entry takes, and writes an entry as a line such
 * a text can hold. This class only finds where each entry starts and ends: the
 * key and value of each entry are read by {@link Properties#load(java.io.Reader)}
 * itself, one entry at a time, so they are exactly what an engine reading the
 * text gets. Comments and blank lines are not entries.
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
	 * escape, and an entry with an empty key, give no entry.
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
	 * value, escaped so {@link Properties} reads them back exactly. Line breaks,
	 * tabs and backslashes are escaped, and so is every character outside printable
	 * ASCII, since an smss file is read as ISO-8859-1. Equals signs and colons in
	 * the value stay as they are, except as its first character, so a start script
	 * stays readable.
	 *
	 * @param key   the key
	 * @param value the value, or null for an empty one
	 * @return the line, without a line break
	 */
	public static String format(String key, String value) {
		return escape(key, true) + SEPARATOR + escape(value == null ? "" : value, false);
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
					escaped.append(String.format("\\u%04X", (int) c));
				} else {
					escaped.append(c);
				}
			}
			}
		}
		return escaped.toString();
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

	private static boolean continuesOnNextLine(String line) {
		int end = line.endsWith("\r") ? line.length() - 1 : line.length();
		int backslashes = 0;
		while (end - backslashes > 0 && line.charAt(end - backslashes - 1) == '\\') {
			backslashes++;
		}
		return backslashes % 2 == 1;
	}
}
