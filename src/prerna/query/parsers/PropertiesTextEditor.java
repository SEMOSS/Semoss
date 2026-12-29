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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiFunction;

import prerna.query.parsers.PropertiesTextParser.Entry;

/**
 * Changes some of the values of a properties text, such as an smss, and leaves
 * the rest of the text as it is: every other line, comments and blank lines
 * included, keeps its place, its spelling and its line ending.
 *
 * <p>
 * A change works on whole entries, so a value that goes on over several lines
 * is replaced or removed with all of them, and a line that only looks like a
 * key, such as a comment or a later line of a value, is never taken for one.
 * Values are given as plain text and written escaped
 * ({@link PropertiesTextParser#format(String, Object)}).
 *
 * <p>
 * Keys match without case, the way an engine reads its smss
 * ({@link prerna.engine.impl.CaseInsensitiveProperties}), so a text never ends
 * up with two spellings of one key.
 */
public final class PropertiesTextEditor {

	private static final String LINE_BREAK = "\n";
	private static final String CARRIAGE_RETURN = "\r";

	// The text split at each line feed. A text that ends in a line break ends in an
	// empty line here
	private final List<String> lines;

	/**
	 * Starts an edit of a properties text.
	 *
	 * @param text the properties text, which is not changed itself
	 */
	public PropertiesTextEditor(String text) {
		this.lines = new ArrayList<>(Arrays.asList(PropertiesTextParser.lines(text)));
	}

	/**
	 * Gives a key a new value. The key keeps its place, on one line; a key the text
	 * holds more than once gets the value in every place, and a key the text does
	 * not hold is added at the end.
	 *
	 * @param key   the key, written as given here
	 * @param value the new value as plain text, or null for an empty one
	 */
	public void set(String key, Object value) {
		String newLine = PropertiesTextParser.format(key, value);
		List<Entry> entries = entriesOf(key);
		if (entries.isEmpty()) {
			addLine(newLine);
			return;
		}
		// From the last entry to the first, so the line numbers of the entries still to
		// change stay right
		for (Entry entry : entries.reversed()) {
			replaceEntry(entry, newLine);
		}
	}

	/**
	 * Removes a key, with every line its value takes, from every place the text
	 * holds it. Nothing happens for a key the text does not hold.
	 *
	 * @param key the key
	 */
	public void remove(String key) {
		for (Entry entry : entriesOf(key).reversed()) {
			replaceEntry(entry, null);
		}
	}

	/**
	 * Runs a function on each entry of the text and writes the values it changes. A
	 * key the text holds more than once is asked about once for each place.
	 *
	 * @param newValue gives the value to keep for a key and its current value, or
	 *                 null for an empty one. An entry whose value it returns
	 *                 unchanged keeps its lines as they are
	 */
	public void replaceValues(BiFunction<String, String, ?> newValue) {
		for (Entry entry : PropertiesTextParser.parse(text()).reversed()) {
			Object value = newValue.apply(entry.key(), entry.value());
			if (!entry.value().equals(value)) {
				replaceEntry(entry, PropertiesTextParser.format(entry.key(), value));
			}
		}
	}

	/**
	 * The text with the changes made so far.
	 *
	 * @return the properties text
	 */
	public String text() {
		return String.join(LINE_BREAK, this.lines);
	}

	private List<Entry> entriesOf(String key) {
		return PropertiesTextParser.parse(text()).stream().filter(entry -> entry.key().equalsIgnoreCase(key)).toList();
	}

	/**
	 * Puts one line in place of every line an entry takes.
	 *
	 * @param entry   the entry, as the text holds it now
	 * @param newLine the line, without its line ending, or null to only take the
	 *                entry out
	 */
	private void replaceEntry(Entry entry, String newLine) {
		int lastLine = entry.lastLine();
		// A backslash at the very end of the text takes the empty line after the last
		// line break into the entry. That line stays, so the text still ends in a line
		// break
		if (lastLine > entry.firstLine() && lastLine == this.lines.size() - 1 && this.lines.get(lastLine).isEmpty()) {
			lastLine--;
		}
		String lineEnding = this.lines.get(lastLine).endsWith(CARRIAGE_RETURN) ? CARRIAGE_RETURN : "";
		this.lines.subList(entry.firstLine(), lastLine + 1).clear();
		if (newLine != null) {
			this.lines.add(entry.firstLine(), newLine + lineEnding);
		}
	}

	/**
	 * Adds a line at the end of the text, which ends in a line break after it.
	 *
	 * @param newLine the line, without its line ending
	 */
	private void addLine(String newLine) {
		String lineEnding = text().contains(CARRIAGE_RETURN + LINE_BREAK) ? CARRIAGE_RETURN : "";
		if (this.lines.isEmpty()) {
			this.lines.add("");
		}

		// Close the last line when the text ends without a line break
		String lastLine = this.lines.getLast();
		if (!lastLine.isEmpty()) {
			if (!lastLine.endsWith(lineEnding)) {
				this.lines.set(this.lines.size() - 1, lastLine + lineEnding);
			}
			this.lines.add("");
		}

		// The line goes before the empty line that stands for the last line break
		int position = this.lines.size() - 1;
		// A value that ends in a backslash would go on into the new line, so an empty
		// line ends it first
		if (position > 0 && PropertiesTextParser.continuesOnNextLine(this.lines.get(position - 1))) {
			this.lines.add(position++, lineEnding);
		}
		this.lines.add(position, newLine + lineEnding);
	}
}
