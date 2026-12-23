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
package prerna.collaboration;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Edits one list item of a Markdown page at a time, for CollaborationLearning: a skill or note is changed line by
 * line and never rewritten, so nothing the owner wrote is lost and each change can be undone on its own. Front matter
 * and code blocks are left alone.
 */
final class LearnedLines {

	private static final Pattern ITEM = Pattern.compile("^(\\s{0,3}(?:[-*+]|\\d+[.)])\\s+)(.*\\S)\\s*$");

	private LearnedLines() {
	}

	/** The text of each top-level list item, in order. */
	static List<String> items(String page) {
		List<String> items = new ArrayList<>();
		List<String> lines = split(page);
		boolean[] skip = skipped(lines);
		for (int i = 0; i < lines.size(); i++) {
			Matcher item = ITEM.matcher(lines.get(i));
			if (!skip[i] && item.matches()) {
				items.add(item.group(2));
			}
		}
		return items;
	}

	/** The page with one more item at the end of the heading's section; the section is added when it is missing. */
	static String add(String page, String heading, String text) {
		List<String> lines = split(page);
		boolean[] skip = skipped(lines);
		int start = -1;
		int end = lines.size();
		for (int i = 0; i < lines.size(); i++) {
			if (skip[i] || !lines.get(i).startsWith("## ")) {
				continue;
			}
			if (start >= 0) {
				end = i;
				break;
			}
			if (lines.get(i).substring(3).trim().equalsIgnoreCase(heading)) {
				start = i;
			}
		}
		if (start < 0) {
			return page.stripTrailing() + "\n\n## " + heading + "\n\n- " + text + "\n";
		}
		int last = end;
		while (last > start + 1 && lines.get(last - 1).isBlank()) {
			last--;
		}
		List<String> added = new ArrayList<>(lines.subList(0, last));
		// an item joins the list above it; after prose or the heading it starts a new one
		if (last == start + 1 || !ITEM.matcher(lines.get(last - 1)).matches()) {
			added.add("");
		}
		added.add("- " + text);
		if (end < lines.size()) {
			added.add("");
			added.addAll(lines.subList(end, lines.size()));
		}
		return String.join("\n", added).stripTrailing() + "\n";
	}

	/** The page with the item's text swapped; null when no item has the old text. */
	static String replace(String page, String oldText, String text) {
		List<String> lines = split(page);
		int at = find(lines, oldText);
		if (at < 0) {
			return null;
		}
		Matcher item = ITEM.matcher(lines.get(at));
		item.matches();
		lines.set(at, item.group(1) + text);
		return String.join("\n", lines);
	}

	/** The page without the item; null when no item has this text. */
	static String remove(String page, String text) {
		List<String> lines = split(page);
		int at = find(lines, text);
		if (at < 0) {
			return null;
		}
		lines.remove(at);
		return String.join("\n", lines);
	}

	private static int find(List<String> lines, String text) {
		boolean[] skip = skipped(lines);
		for (int i = 0; i < lines.size(); i++) {
			Matcher item = ITEM.matcher(lines.get(i));
			if (!skip[i] && item.matches() && item.group(2).equals(text)) {
				return i;
			}
		}
		return -1;
	}

	private static List<String> split(String page) {
		return new ArrayList<>(List.of((page == null ? "" : page).replace("\r\n", "\n").split("\n", -1)));
	}

	// front matter and fenced code
	private static boolean[] skipped(List<String> lines) {
		boolean[] skip = new boolean[lines.size()];
		int from = 0;
		if ("---".equals(lines.get(0).trim())) {
			for (int i = 1; i < lines.size(); i++) {
				if ("---".equals(lines.get(i).trim())) {
					for (int j = 0; j <= i; j++) {
						skip[j] = true;
					}
					from = i + 1;
					break;
				}
			}
		}
		boolean fence = false;
		for (int i = from; i < lines.size(); i++) {
			boolean marker = lines.get(i).stripLeading().startsWith("```");
			skip[i] = fence || marker;
			fence ^= marker;
		}
		return skip;
	}
}
