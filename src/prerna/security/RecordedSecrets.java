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
import java.util.BitSet;
import java.util.Collection;
import java.util.List;
import java.util.TreeSet;

import prerna.security.SecretValueFinder.SecretValue;

/**
 * The secret values that engines and projects recorded, and the search for them
 * in a text. The text is read once, however many values there are: a value is
 * only looked up where eight characters of the text match the start of one. A
 * long value, such as a private key, is searched for in pieces, so each place
 * in a text is compared with a few hundred characters at most, and a value that
 * is cut short is found up to its last whole piece. The values never change, so
 * every thread can search with the same object.
 */
final class RecordedSecrets {

	/** Shorter values match ordinary words too often to be replaced on sight */
	static final int MIN_LENGTH = 8;
	static final RecordedSecrets NONE = new RecordedSecrets(List.of());

	/** A value of only letters that is shorter than this can be a word */
	private static final int MIN_LETTERS_NOT_A_WORD = 16;
	private static final int PIECE_LENGTH = 256;
	private static final int HASH_BASE = 31;
	private static final int HASH_BASE_OF_FIRST = firstCharacterFactor();

	/** The values, the long ones in pieces */
	private final TreeSet<String> pieces = new TreeSet<>();
	/** The hash of the first {@link #MIN_LENGTH} characters of every piece */
	private final BitSet startHashes = new BitSet();

	/**
	 * The search for a set of values.
	 *
	 * @param values the secret values, each at least {@link #MIN_LENGTH} characters
	 *               long
	 */
	RecordedSecrets(Collection<String> values) {
		for (String value : values) {
			int start = 0;
			// the last piece takes what is left over, so no piece is too short to find
			while (value.length() - start >= 2 * PIECE_LENGTH) {
				addPiece(value.substring(start, start + PIECE_LENGTH));
				start += PIECE_LENGTH;
			}
			addPiece(value.substring(start));
		}
	}

	private void addPiece(String piece) {
		this.pieces.add(piece);
		this.startHashes.set(bitOf(hashOfStart(piece)));
	}

	/**
	 * Finds every recorded value in a text. Values that touch or overlap are found
	 * as one, so no part of either is left out. A value that can be a word, such as
	 * the password {@code postgres}, is found only where it stands on its own.
	 * Inside {@code org.postgresql.Driver} a mask would give the password away.
	 *
	 * @param text the text
	 * @return the values, in order
	 */
	List<SecretValue> find(String text) {
		List<SecretValue> found = new ArrayList<>();
		if (this.pieces.isEmpty() || text.length() < MIN_LENGTH) {
			return found;
		}
		int hash = hashOfStart(text);
		int lastStart = text.length() - MIN_LENGTH;
		for (int start = 0; start <= lastStart; start++) {
			if (this.startHashes.get(bitOf(hash))) {
				int end = endOfPieceAt(text, start);
				SecretValue last = found.isEmpty() ? null : found.getLast();
				if (last != null && start <= last.end()) {
					if (end > last.end()) {
						found.set(found.size() - 1, new SecretValue(last.start(), end));
					}
				} else if (end > start) {
					found.add(new SecretValue(start, end));
				}
			}
			if (start < lastStart) {
				hash = (hash - text.charAt(start) * HASH_BASE_OF_FIRST) * HASH_BASE + text.charAt(start + MIN_LENGTH);
			}
		}
		return found;
	}

	/**
	 * The end of the longest piece that starts at a place in a text.
	 *
	 * @param text  the text
	 * @param start where the piece starts
	 * @return the index after the piece, or -1 when none starts there
	 */
	private int endOfPieceAt(String text, int start) {
		String rest = text.substring(start, Math.min(text.length(), start + 2 * PIECE_LENGTH));
		while (rest.length() >= MIN_LENGTH) {
			// in sorted order, every piece that the rest of the text starts with comes
			// before it, and the longest of them is the closest. When the closest piece is
			// another one, a match can only be in the characters it shares with the rest
			String closest = this.pieces.floor(rest);
			if (closest == null) {
				return -1;
			}
			int shared = sharedLength(closest, rest);
			if (shared == closest.length()) {
				int end = start + shared;
				return canBeAWord(closest) && isPartOfALongerWord(text, start, end) ? -1 : end;
			}
			rest = rest.substring(0, shared);
		}
		return -1;
	}

	private static int sharedLength(String one, String other) {
		int length = Math.min(one.length(), other.length());
		int shared = 0;
		while (shared < length && one.charAt(shared) == other.charAt(shared)) {
			shared++;
		}
		return shared;
	}

	private static boolean canBeAWord(String value) {
		return value.length() < MIN_LETTERS_NOT_A_WORD && value.chars().allMatch(Character::isLetter);
	}

	private static boolean isPartOfALongerWord(String text, int start, int end) {
		return (start > 0 && Character.isLetterOrDigit(text.charAt(start - 1)))
				|| (end < text.length() && Character.isLetterOrDigit(text.charAt(end)));
	}

	private static int hashOfStart(String text) {
		int hash = 0;
		for (int i = 0; i < MIN_LENGTH; i++) {
			hash = hash * HASH_BASE + text.charAt(i);
		}
		return hash;
	}

	/**
	 * What the first of the {@link #MIN_LENGTH} characters is multiplied by in
	 * their hash, so it can be taken out again when the search moves on by one.
	 */
	private static int firstCharacterFactor() {
		int factor = 1;
		for (int i = 1; i < MIN_LENGTH; i++) {
			factor *= HASH_BASE;
		}
		return factor;
	}

	/**
	 * One of about a million bits for a hash, so a place in a text that starts no
	 * value is rarely looked up.
	 */
	private static int bitOf(int hash) {
		return (hash * 0x9E3779B9) >>> 12;
	}
}
