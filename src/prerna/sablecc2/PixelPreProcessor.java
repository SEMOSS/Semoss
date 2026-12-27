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
package prerna.sablecc2;

import java.util.List;
import java.util.Map;

import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.util.Utility;

/**
 * Replaces the encode blocks in a pixel with their URI-encoded text before the
 * lexer reads it.
 * <p>
 * An encode block carries text the grammar cannot hold as written, such as code
 * with quotes and semicolons: {@code Py("<encode>print("a; b")</encode>")}.
 * Inside a quoted value, a block is read only when its opening tag starts the
 * value and its closing tag ends it, so text that only mentions a tag, such as
 * {@code "what does </encode> do?"}, stays plain text. Each value can be its
 * own block, so one pixel can carry any number of them. Quoted values are found
 * with the lexer's rules: a backslash and the character after it are one
 * escape, and comments are skipped.
 * <p>
 * Three tags are read: {@code <encode>}, its short form {@code <e>}, and
 * {@code <sEncode>}, which wraps a recipe step that has encode blocks of its
 * own. The saved recipe shows an {@code <encode>} or {@code <e>} block as it
 * was written and keeps an {@code <sEncode>} block encoded.
 */
public class PixelPreProcessor {

	private static final EncodeTag S_ENCODE = new EncodeTag("<sEncode>", "</sEncode>", false);
	private static final EncodeTag ENCODE = new EncodeTag("<encode>", "</encode>", true);
	private static final EncodeTag E = new EncodeTag("<e>", "</e>", true);
	private static final List<EncodeTag> TAGS = List.of(S_ENCODE, ENCODE, E);

	/**
	 * The tags of one kind of encode block.
	 *
	 * @param start         the opening tag
	 * @param end           the closing tag
	 * @param shownInRecipe whether the saved recipe shows the block as it was
	 *                      written rather than its encoded text
	 */
	private record EncodeTag(String start, String end, boolean shownInRecipe) {
	}

	/**
	 * Replaces each encode block in a pixel with its URI-encoded text, so the lexer
	 * reads the block as an ordinary value.
	 *
	 * @param expression            the pixel
	 * @param encodingList          receives the encoded text of each block the
	 *                              saved recipe shows as it was written
	 * @param encodedTextToOriginal receives the encoded text of each block, mapped
	 *                              to the block as it was written, tags included
	 * @return the pixel with each encode block replaced by its encoded text
	 * @throws SemossPixelException when a block outside a quoted value has no
	 *                              closing tag
	 */
	public static String preProcessPixel(String expression, List<String> encodingList,
			Map<String, String> encodedTextToOriginal) {
		String pixel = expression.trim();
		StringBuilder processed = new StringBuilder(pixel.length());
		int index = 0;
		while (index < pixel.length()) {
			char current = pixel.charAt(index);
			if (current == '"' || current == '\'') {
				index = processQuotedValue(pixel, index, processed, encodingList, encodedTextToOriginal);
				continue;
			}
			// a comment is copied as it is, so a quote inside it does not start a value
			int commentEnd = commentEnd(pixel, index);
			if (commentEnd > index) {
				processed.append(pixel, index, commentEnd);
				index = commentEnd;
				continue;
			}
			EncodeTag tag = tagAt(pixel, index);
			if (tag != null) {
				index = processBareBlock(pixel, index, tag, processed, encodingList, encodedTextToOriginal);
				continue;
			}
			processed.append(current);
			index++;
		}
		return processed.toString();
	}

	/**
	 * Copies the quoted value that starts at the given quote. A value that is one
	 * encode block, from its opening tag right after the quote to its closing tag
	 * right before the closing quote, is copied as its encoded text instead.
	 *
	 * @param pixel                 the pixel
	 * @param quoteIndex            the index of the value's opening quote
	 * @param processed             receives the value
	 * @param encodingList          receives the block's encoded text when the
	 *                              recipe shows the block as written
	 * @param encodedTextToOriginal receives the block's encoded text and the block
	 * @return the index just past the value's closing quote
	 */
	private static int processQuotedValue(String pixel, int quoteIndex, StringBuilder processed,
			List<String> encodingList, Map<String, String> encodedTextToOriginal) {
		char quote = pixel.charAt(quoteIndex);
		int valueStart = quoteIndex + 1;
		EncodeTag tag = tagAt(pixel, valueStart);
		if (tag != null) {
			int closeIndex = quotedBlockClose(pixel, valueStart, tag, quote);
			if (closeIndex >= 0) {
				int blockEnd = closeIndex + tag.end().length();
				String encodedText = recordBlock(tag, pixel.substring(valueStart, blockEnd),
						pixel.substring(valueStart + tag.start().length(), closeIndex), encodingList,
						encodedTextToOriginal);
				processed.append(quote).append(encodedText).append(quote);
				return blockEnd + 1;
			}
		}
		// a value that is not one whole block is plain text, tags and all
		int valueEnd = Math.min(closingQuote(pixel, valueStart, quote) + 1, pixel.length());
		processed.append(pixel, quoteIndex, valueEnd);
		return valueEnd;
	}

	/**
	 * Finds the closing tag of a block that starts a quoted value: the closing tag
	 * followed by the value's quote. A block nested inside, such as a recipe step
	 * with encode blocks of its own, is skipped with its closing tag. A closing tag
	 * that is not followed by the quote is part of the text.
	 *
	 * @param pixel      the pixel
	 * @param valueStart the index of the block's opening tag
	 * @param tag        the block's tags
	 * @param quote      the value's quote character
	 * @return the index of the closing tag, or -1 when no closing tag is followed
	 *         by the quote
	 */
	private static int quotedBlockClose(String pixel, int valueStart, EncodeTag tag, char quote) {
		int contentStart = valueStart + tag.start().length();
		int depth = 1;
		int index = contentStart;
		while (index < pixel.length()) {
			if (pixel.startsWith(tag.start(), index)) {
				depth++;
				index += tag.start().length();
			} else if (pixel.startsWith(tag.end(), index)) {
				if (depth > 1) {
					depth--;
				} else if (isQuoteAt(pixel, index + tag.end().length(), quote)) {
					return index;
				}
				index += tag.end().length();
			} else {
				index++;
			}
		}
		// the text has an opening tag of its own that nothing closes, such as
		// "<encode>use <encode> tags</encode>", so the block ends at the first
		// closing tag followed by the quote
		int closeIndex = pixel.indexOf(tag.end(), contentStart);
		while (closeIndex >= 0 && !isQuoteAt(pixel, closeIndex + tag.end().length(), quote)) {
			closeIndex = pixel.indexOf(tag.end(), closeIndex + 1);
		}
		return closeIndex;
	}

	/**
	 * Replaces an encode block that is not inside a quoted value with its encoded
	 * text. A block nested inside it is part of its text.
	 *
	 * @param pixel                 the pixel
	 * @param blockStart            the index of the block's opening tag
	 * @param tag                   the block's tags
	 * @param processed             receives the encoded text
	 * @param encodingList          receives the encoded text when the recipe shows
	 *                              the block as written
	 * @param encodedTextToOriginal receives the encoded text and the block
	 * @return the index just past the block's closing tag
	 * @throws SemossPixelException when the block has no closing tag
	 */
	private static int processBareBlock(String pixel, int blockStart, EncodeTag tag, StringBuilder processed,
			List<String> encodingList, Map<String, String> encodedTextToOriginal) {
		int contentStart = blockStart + tag.start().length();
		int depth = 1;
		int index = contentStart;
		while (index < pixel.length()) {
			if (pixel.startsWith(tag.start(), index)) {
				depth++;
				index += tag.start().length();
			} else if (pixel.startsWith(tag.end(), index)) {
				depth--;
				if (depth == 0) {
					int blockEnd = index + tag.end().length();
					processed.append(recordBlock(tag, pixel.substring(blockStart, blockEnd),
							pixel.substring(contentStart, index), encodingList, encodedTextToOriginal));
					return blockEnd;
				}
				index += tag.end().length();
			} else {
				index++;
			}
		}
		throw new SemossPixelException("Mismatched " + tag.start() + " tags: the one at character " + blockStart
				+ " has no closing " + tag.end(), false);
	}

	/**
	 * URI-encodes a block's text and records the encoded text with the block as it
	 * was written. The lexer then reads only plain characters, and the reactor gets
	 * the text back.
	 *
	 * @param tag                   the block's tags
	 * @param block                 the block as written, tags included
	 * @param text                  the text between the tags
	 * @param encodingList          receives the encoded text when the recipe shows
	 *                              the block as written
	 * @param encodedTextToOriginal receives the encoded text and the block
	 * @return the encoded text
	 */
	private static String recordBlock(EncodeTag tag, String block, String text, List<String> encodingList,
			Map<String, String> encodedTextToOriginal) {
		String encodedText = Utility.encodeURIComponent(text);
		encodedTextToOriginal.put(encodedText, block);
		if (tag.shownInRecipe()) {
			encodingList.add(encodedText);
		}
		return encodedText;
	}

	/**
	 * Finds the quote that closes a quoted value, reading a backslash and the
	 * character after it as one escape, as the lexer does.
	 *
	 * @param pixel      the pixel
	 * @param valueStart the index just past the opening quote
	 * @param quote      the value's quote character
	 * @return the index of the closing quote, or the pixel's length when the value
	 *         is never closed
	 */
	private static int closingQuote(String pixel, int valueStart, char quote) {
		int index = valueStart;
		while (index < pixel.length()) {
			char current = pixel.charAt(index);
			if (current == quote) {
				return index;
			}
			index += current == '\\' ? 2 : 1;
		}
		return pixel.length();
	}

	/**
	 * Finds the end of a comment that starts at the given index. The lexer reads
	 * two kinds: a slash and a star through the next star and slash, and two
	 * hashes, text, and the next two hashes.
	 *
	 * @param pixel the pixel
	 * @param index the index to check
	 * @return the index just past the comment, or the given index when no comment
	 *         starts there
	 */
	private static int commentEnd(String pixel, int index) {
		if (pixel.startsWith("/*", index)) {
			int close = pixel.indexOf("*/", index + 2);
			return close < 0 ? index : close + 2;
		}
		if (pixel.startsWith("##", index) && index + 2 < pixel.length() && pixel.charAt(index + 2) != '#') {
			int close = pixel.indexOf("##", index + 3);
			return close < 0 ? index : close + 2;
		}
		return index;
	}

	/**
	 * Finds the encode tag that opens at the given index.
	 *
	 * @param pixel the pixel
	 * @param index the index to check
	 * @return the tags whose opening tag starts there, or null when none does
	 */
	private static EncodeTag tagAt(String pixel, int index) {
		for (EncodeTag tag : TAGS) {
			if (pixel.startsWith(tag.start(), index)) {
				return tag;
			}
		}
		return null;
	}

	/**
	 * Checks whether the character at the given index is the given quote.
	 *
	 * @param pixel the pixel
	 * @param index the index to check, which may be past the end
	 * @param quote the quote character
	 * @return whether the quote is at that index
	 */
	private static boolean isQuoteAt(String pixel, int index, char quote) {
		return index < pixel.length() && pixel.charAt(index) == quote;
	}

}
