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
package prerna.engine.impl.model.desktop;

/**
 * Reads the message out of an answer that can call tools while the program is
 * still writing it. The answer arrives in parts that can end anywhere, inside a
 * word or an escaped character included:
 *
 * <pre>
 * {"message": "Loo
 * king it up.\nOne mom
 * ent.", "tool_calls": [{"name": "ReadTable", "arguments": {"message": "not this one"}}]}
 * </pre>
 */
final class DesktopPartialMessageReader {

	private static final int UNICODE_DIGITS = 4;

	/** How many objects and lists are open. The fields of the answer are at 1 */
	private int depth;
	/** Whether the next text at the answer's own level names a field */
	private boolean fieldNext;
	private final StringBuilder field = new StringBuilder();

	private boolean inText;
	private boolean inField;
	private boolean inMessage;
	private boolean escaped;
	private int unicodeDigitsLeft;
	private int unicode;
	private boolean done;

	/**
	 * Reads the next part of the answer.
	 *
	 * @param part what the program wrote since the last part
	 * @return the text of the message in it, or an empty text when it has none
	 */
	String read(String part) {
		// Where the last part ended is kept in the fields, so this one
		// goes on from there
		StringBuilder message = new StringBuilder();
		for (int i = 0; i < part.length() && !this.done; i++) {
			char next = part.charAt(i);
			if (this.inText) {
				readText(next, message);
			} else {
				readStructure(next);
			}
		}
		return message.toString();
	}

	private void readStructure(char next) {
		switch (next) {
		case '"' -> {
			// A text begins. At the answer's own level it is the name of a field or its
			// value. Deeper down it belongs to a tool call, and is passed over
			this.inText = true;
			this.inField = this.depth == 1 && this.fieldNext;
			this.inMessage = this.depth == 1 && !this.fieldNext
					&& DesktopParsedAnswer.MESSAGE.contentEquals(this.field);
			if (this.inField) {
				this.field.setLength(0);
			}
		}
		case '{', '[' -> {
			// The answer itself opens, and the name of its first field comes next
			this.depth++;
			this.fieldNext = this.fieldNext || this.depth == 1;
		}
		case '}', ']' -> this.depth--;
		case ',' -> this.fieldNext = this.fieldNext || this.depth == 1;
		default -> {
			// a number, a word such as true, a colon or a space
		}
		}
	}

	private void readText(char next, StringBuilder message) {
		if (this.unicodeDigitsLeft > 0) {
			// One of the four hex digits of a character that is written as its code
			this.unicode = this.unicode * 16 + Character.digit(next, 16);
			this.unicodeDigitsLeft--;
			if (this.unicodeDigitsLeft == 0) {
				add((char) this.unicode, message);
			}
		} else if (this.escaped) {
			// The character after a backslash
			this.escaped = false;
			if (next == 'u') {
				this.unicode = 0;
				this.unicodeDigitsLeft = UNICODE_DIGITS;
			} else {
				add(unescape(next), message);
			}
		} else if (next == '\\') {
			this.escaped = true;
		} else if (next == '"') {
			// The text ends. After a name comes its value, and after the message there is
			// nothing left to read
			this.inText = false;
			this.fieldNext = this.fieldNext && !this.inField;
			this.done = this.inMessage;
		} else {
			add(next, message);
		}
	}

	private void add(char read, StringBuilder message) {
		if (this.inField) {
			this.field.append(read);
		} else if (this.inMessage) {
			message.append(read);
		}
	}

	private static char unescape(char escaped) {
		return switch (escaped) {
		case 'n' -> '\n';
		case 't' -> '\t';
		case 'r' -> '\r';
		case 'b' -> '\b';
		case 'f' -> '\f';
		default -> escaped;
		};
	}
}
