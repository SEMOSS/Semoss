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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Finds the values written under a secret key in free text, such as an error
 * body or a log message. {@link SensitiveKeys#isSensitiveKey(String)} decides
 * which keys are secret. A value is found in:
 * <ul>
 * <li>JSON and Python text: {@code "key":"value"} and
 * {@code 'key': 'value'}</li>
 * <li>JSON inside a string, at any depth: {@code \"key\":\"value\"}</li>
 * <li>an assignment: {@code key=value}, {@code key="a value"} and the pixel
 * {@code key=["a value"]}</li>
 * <li>the query string of a url: {@code ?key=value&other=1}</li>
 * </ul>
 * The text is read once, from start to end. The value of a key that is not
 * secret is read like the rest of the text, so a secret inside it is found too,
 * as in {@code {"detail":"login failed with password=abc"}}. When the end of a
 * value cannot be told, as in a message that was cut short, the value runs to
 * the end of the text.
 */
public final class SecretValueFinder {

	/**
	 * The schemes of an {@code Authorization} header that put the secret after a
	 * space
	 */
	private static final Set<String> AUTHORIZATION_SCHEMES = Set.of("basic", "bearer", "negotiate");
	/** Values that say whether there is a secret and are never one themselves */
	private static final Set<String> NEVER_SECRET = Set.of("true", "false", "null", "none");
	/** What closes the text around an unquoted value, so it is not part of it */
	private static final String CLOSING_CHARACTERS = "\\\"'}])";
	/** What follows the backslash of a line break, a tab and the like in JSON */
	private static final String ESCAPE_LETTERS = "nrtbf";

	/**
	 * Where a secret is in a text.
	 *
	 * @param start    the index of its first character, its opening quote or
	 *                 bracket when it is the value of a key and has one
	 * @param end      the index after its last character
	 * @param keyQuote the quote its key is written in, with the backslashes before
	 *                 it, or empty for a key without quotes and a secret with no
	 *                 key
	 */
	public record SecretValue(int start, int end, String keyQuote) {

		/**
		 * A secret with no key.
		 *
		 * @param start the index of its first character
		 * @param end   the index after its last character
		 */
		SecretValue(int start, int end) {
			this(start, end, "");
		}

		/**
		 * Whether the value is in JSON that is itself inside a string.
		 *
		 * @return true when the quotes around its key are escaped
		 */
		public boolean isInNestedJson() {
			return this.keyQuote.length() > 1;
		}
	}

	private SecretValueFinder() {

	}

	/**
	 * Finds the value of every secret key, including {@code key: value}.
	 *
	 * @param text the text
	 * @return the values, in order
	 */
	public static List<SecretValue> findInText(String text) {
		return find(text, true);
	}

	/**
	 * Finds the value of every secret key in a log message. A key before a colon
	 * must be in quotes, because log messages use {@code word: detail} in ordinary
	 * sentences, such as {@code unexpected token: FROM}. The key of a header needs
	 * none, as the scheme after it says what it is:
	 * {@code Authorization: Bearer abc}.
	 *
	 * @param message the log message
	 * @return the values, in order
	 */
	public static List<SecretValue> findInLogMessage(String message) {
		return find(message, false);
	}

	/**
	 * Puts the secrets that different searches found in the same text together.
	 * Every search reads the text as it was written, so what one finds never hides
	 * a secret from another. Secrets that overlap become one.
	 *
	 * @param searches what each search found
	 * @return the secrets, in order
	 */
	public static List<SecretValue> combine(List<List<SecretValue>> searches) {
		List<SecretValue> all = new ArrayList<>();
		for (List<SecretValue> found : searches) {
			all.addAll(found);
		}
		all.sort(Comparator.comparingInt(SecretValue::start)
				.thenComparing(Comparator.comparingInt(SecretValue::end).reversed()));
		List<SecretValue> combined = new ArrayList<>();
		for (SecretValue next : all) {
			SecretValue last = combined.isEmpty() ? null : combined.getLast();
			if (last == null || next.start() >= last.end()) {
				combined.add(next);
			} else if (next.end() > last.end()) {
				combined.set(combined.size() - 1, new SecretValue(last.start(), next.end(), last.keyQuote()));
			}
		}
		return combined;
	}

	/**
	 * Replaces values with a mask. The mask of a key in quotes is written in the
	 * same quotes, as JSON needs.
	 *
	 * @param text   the text
	 * @param values the values found in it
	 * @param mask   what to write in place of each
	 * @return the text with the values masked; the same text when there are none
	 */
	public static String replace(String text, List<SecretValue> values, String mask) {
		if (values.isEmpty()) {
			return text;
		}
		StringBuilder replaced = new StringBuilder(text.length());
		int copiedTo = 0;
		for (SecretValue value : values) {
			replaced.append(text, copiedTo, value.start()).append(value.keyQuote()).append(mask)
					.append(value.keyQuote());
			copiedTo = value.end();
		}
		return replaced.append(text, copiedTo, text.length()).toString();
	}

	private static List<SecretValue> find(String text, boolean colonAfterUnquotedKey) {
		List<SecretValue> found = new ArrayList<>();
		int position = 0;
		while (position < text.length()) {
			if (!isKeyCharacter(text.charAt(position))) {
				position++;
				continue;
			}
			int keyStart = position;
			int keyEnd = keyStart;
			while (keyEnd < text.length() && isKeyCharacter(text.charAt(keyEnd))) {
				keyEnd++;
			}
			position = keyEnd;

			int quoteAt = skipBackslashes(text, keyEnd);
			boolean quoted = isQuoteAt(text, quoteAt);
			int separatorAt = skipWhitespace(text, quoted ? quoteAt + 1 : keyEnd);
			if (separatorAt == text.length()) {
				continue;
			}
			char separator = text.charAt(separatorAt);
			if ((separator != '=' && separator != ':') || !isSecretKey(text, keyStart, keyEnd)) {
				continue;
			}

			int valueStart = separatorAt + 1;
			if (separator == ':' && !quoted && !colonAfterUnquotedKey
					&& !startsWithAuthorizationScheme(text, valueStart)) {
				continue;
			}
			int valueEnd;
			if (separator == '=' && separatorAt == keyEnd && isQueryParameter(text, keyStart)) {
				valueEnd = endOfQueryValue(text, valueStart);
			} else {
				valueStart = skipWhitespace(text, valueStart);
				valueEnd = endOfValue(text, valueStart, quoted ? quoteAt - keyEnd : 0);
			}
			if (valueEnd > valueStart && !isNeverSecret(text, valueStart, valueEnd)) {
				found.add(new SecretValue(valueStart, valueEnd, quoted ? text.substring(keyEnd, quoteAt + 1) : ""));
				position = valueEnd;
			}
		}
		return found;
	}

	/**
	 * Whether a key is secret. In JSON, a line break or a tab before a key is
	 * written {@code \n} or {@code \t}, and its letter is not part of the key.
	 *
	 * @param text  the text
	 * @param start where the key starts
	 * @param end   the index after the key
	 * @return true when the key is secret, with or without such a letter
	 */
	private static boolean isSecretKey(String text, int start, int end) {
		return SensitiveKeys.isSensitiveKey(text.substring(start, end))
				|| (start > 0 && text.charAt(start - 1) == '\\' && ESCAPE_LETTERS.indexOf(text.charAt(start)) >= 0
						&& SensitiveKeys.isSensitiveKey(text.substring(start + 1, end)));
	}

	/**
	 * The end of a value after {@code =} or {@code :}. A quoted value, a list and
	 * an object are taken whole. Any other value ends at a space, a comma or an
	 * ampersand, so a password in a connection string can hold a semicolon.
	 *
	 * @param text           the text
	 * @param start          where the value starts
	 * @param keyBackslashes how many backslashes are before the quotes around the
	 *                       key
	 * @return the index after the value
	 */
	private static int endOfValue(String text, int start, int keyBackslashes) {
		int secretStart = skipAuthorizationScheme(text, start);
		if (isQuoteAt(text, skipBackslashes(text, secretStart))) {
			return endOfQuotedValue(text, secretStart);
		}
		if (secretStart < text.length() && (text.charAt(secretStart) == '[' || text.charAt(secretStart) == '{')) {
			return endOfListOrObject(text, secretStart, keyBackslashes);
		}
		int end = endOfWord(text, secretStart);
		while (end > secretStart && CLOSING_CHARACTERS.indexOf(text.charAt(end - 1)) >= 0) {
			end--;
		}
		return end;
	}

	private static boolean startsWithAuthorizationScheme(String text, int start) {
		int valueStart = skipWhitespace(text, start);
		return skipAuthorizationScheme(text, valueStart) > valueStart;
	}

	/**
	 * Where the secret of a value starts, which is after the scheme when the value
	 * has one, as in {@code Authorization: Basic abc}.
	 *
	 * @param text  the text
	 * @param start where the value starts
	 * @return the index after the scheme and its space, or {@code start}
	 */
	private static int skipAuthorizationScheme(String text, int start) {
		for (String scheme : AUTHORIZATION_SCHEMES) {
			int end = start + scheme.length();
			if (end < text.length() && Character.isWhitespace(text.charAt(end))
					&& text.regionMatches(true, start, scheme, 0, scheme.length())) {
				return skipWhitespace(text, end);
			}
		}
		return start;
	}

	/**
	 * The end of a value in quotes. In JSON inside a string, every quote has
	 * backslashes before it: one at the first level, three at the next, and so on,
	 * doubled plus one each time. A quote that belongs to the value has more of
	 * them than the one that opened it, except that a value ending in a backslash
	 * adds whole escaped backslashes before its closing quote. A quote with fewer
	 * closes the string around the value, which was cut short.
	 *
	 * @param text  the text
	 * @param start where the value starts, at its opening quote or the backslashes
	 *              before it
	 * @return the index after the closing quote, or where the value is cut short
	 */
	private static int endOfQuotedValue(String text, int start) {
		int openingQuoteAt = skipBackslashes(text, start);
		char quote = text.charAt(openingQuoteAt);
		int opening = openingQuoteAt - start;
		int position = openingQuoteAt + 1;
		while (position < text.length()) {
			int next = skipBackslashes(text, position);
			if (next < text.length() && text.charAt(next) == quote) {
				int backslashes = next - position;
				if (backslashes < opening) {
					return position;
				}
				if (backslashes % (2 * (opening + 1)) == opening) {
					return next + 1;
				}
			}
			position = next + 1;
		}
		return text.length();
	}

	/**
	 * The end of a list or an object, at the bracket that closes it. Brackets in
	 * its quoted values do not count.
	 *
	 * @param text           the text
	 * @param start          where its opening bracket is
	 * @param keyBackslashes how many backslashes are before the quotes around its
	 *                       key; a quote with fewer closes the string around it
	 * @return the index after the closing bracket, or where the value is cut short
	 */
	private static int endOfListOrObject(String text, int start, int keyBackslashes) {
		int open = 0;
		int position = start;
		while (position < text.length()) {
			char character = text.charAt(position);
			if (character == '[' || character == '{') {
				open++;
			} else if (character == ']' || character == '}') {
				open--;
				if (open == 0) {
					return position + 1;
				}
			}
			int quoteAt = skipBackslashes(text, position);
			if (!isQuoteAt(text, quoteAt)) {
				position = quoteAt + 1;
			} else if (quoteAt - position < keyBackslashes) {
				return position;
			} else {
				position = endOfQuotedValue(text, position);
			}
		}
		return text.length();
	}

	/**
	 * Whether a key is a parameter in the query string of a url, such as
	 * {@code ?token=} or {@code &$skiptoken=}.
	 *
	 * @param text     the text
	 * @param keyStart where the key starts
	 * @return true when the key follows a question mark or an ampersand
	 */
	private static boolean isQueryParameter(String text, int keyStart) {
		int before = keyStart - 1;
		if (before > 0 && text.charAt(before) == '$') {
			before--;
		}
		return before >= 0 && (text.charAt(before) == '?' || text.charAt(before) == '&');
	}

	private static int endOfQueryValue(String text, int start) {
		int end = start;
		while (end < text.length() && text.charAt(end) != '&' && !isQuoteAt(text, end)
				&& !Character.isWhitespace(text.charAt(end))) {
			end++;
		}
		// the backslashes before a quote belong to the string around the url
		while (end > start && text.charAt(end - 1) == '\\') {
			end--;
		}
		return end;
	}

	private static int endOfWord(String text, int start) {
		int end = start;
		while (end < text.length() && text.charAt(end) != ',' && text.charAt(end) != '&'
				&& !Character.isWhitespace(text.charAt(end))) {
			end++;
		}
		return end;
	}

	private static int skipBackslashes(String text, int position) {
		while (position < text.length() && text.charAt(position) == '\\') {
			position++;
		}
		return position;
	}

	private static int skipWhitespace(String text, int position) {
		while (position < text.length() && Character.isWhitespace(text.charAt(position))) {
			position++;
		}
		return position;
	}

	private static boolean isNeverSecret(String text, int start, int end) {
		return end - start <= 5 && NEVER_SECRET.contains(text.substring(start, end).toLowerCase(Locale.ROOT));
	}

	private static boolean isQuoteAt(String text, int position) {
		return position < text.length() && (text.charAt(position) == '"' || text.charAt(position) == '\'');
	}

	private static boolean isKeyCharacter(char character) {
		return (character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z')
				|| (character >= '0' && character <= '9') || character == '_' || character == '.' || character == '-';
	}
}
