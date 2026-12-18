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
package prerna.reactor.agent.screenshot;

import java.util.ArrayList;
import java.util.List;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

/**
 * Decides which stored screenshots the model still sees as images.
 *
 * <p>
 * The decision is made from the stored history on every model call, so it needs
 * no state and gives the same answer for the same history. Nothing stored is
 * changed; a screenshot that is not visible is sent as a short text note.
 *
 * <p>
 * Screenshots from earlier user requests ("previous") keep only the newest
 * {@code keepPrevious}. Screenshots of the current request drop only in chunks
 * of {@code batch}, so the start of the conversation, which a provider caches,
 * changes once per chunk and not on every call. A byte limit is a last resort,
 * and never hides the newest screenshot.
 */
public final class ScreenshotContextPolicy {

	/** The key of a multimodal tool result. */
	private static final String ENVELOPE_KEY = "SEMOSSMultimodalToolResponse";

	/** One stored screenshot, oldest first. */
	public record Shot(boolean previous, long bytes) {
	}

	private ScreenshotContextPolicy() {
	}

	/**
	 * Which screenshots stay images.
	 *
	 * @param shots        every screenshot of the history, oldest first
	 * @param keep         newest screenshots of the current request that always stay
	 * @param batch        chunk size in which older current screenshots drop
	 * @param keepPrevious newest screenshots of earlier requests that stay
	 * @param maxBytes     the most bytes of visible screenshots
	 * @return one flag per screenshot, true when it stays an image
	 */
	public static boolean[] visible(List<Shot> shots, int keep, int batch, int keepPrevious, long maxBytes) {
		int total = shots.size();
		boolean[] visible = new boolean[total];
		int safeBatch = Math.max(1, batch);

		List<Integer> previous = new ArrayList<>();
		List<Integer> current = new ArrayList<>();
		for (int i = 0; i < total; i++) {
			(shots.get(i).previous() ? previous : current).add(i);
		}

		// Earlier requests: only the newest few stay
		int previousHidden = Math.max(0, previous.size() - Math.max(0, keepPrevious));
		for (int i = previousHidden; i < previous.size(); i++) {
			visible[previous.get(i)] = true;
		}

		// This request: older ones drop in whole chunks
		int hidden = Math.max(0, current.size() - Math.max(0, keep));
		hidden -= hidden % safeBatch;
		for (int i = hidden; i < current.size(); i++) {
			visible[current.get(i)] = true;
		}

		// Last resort: drop the oldest visible one until the bytes fit, but keep the newest
		long bytes = 0;
		int count = 0;
		for (int i = 0; i < total; i++) {
			if (visible[i]) {
				bytes += Math.max(0, shots.get(i).bytes());
				count++;
			}
		}
		for (int i = 0; i < total && bytes > maxBytes && count > 1; i++) {
			if (visible[i]) {
				visible[i] = false;
				bytes -= Math.max(0, shots.get(i).bytes());
				count--;
			}
		}
		return visible;
	}

	/** The relative paths of the screenshots in a tool result, in order; empty for any other output. */
	public static List<String> screenshotPaths(String output, String dirPrefix) {
		List<String> paths = new ArrayList<>();
		JsonArray blocks = blocks(output);
		if (blocks == null) {
			return paths;
		}
		for (JsonElement element : blocks) {
			if (!element.isJsonObject()) {
				continue;
			}
			JsonObject block = element.getAsJsonObject();
			if (!"image".equals(string(block, "type")) || !block.has("image")) {
				continue;
			}
			JsonElement image = block.get("image");
			if (image.isJsonArray()) {
				for (JsonElement path : image.getAsJsonArray()) {
					addIfScreenshot(paths, path, dirPrefix);
				}
			} else {
				addIfScreenshot(paths, image, dirPrefix);
			}
		}
		return paths;
	}

	/**
	 * The tool result with each screenshot image replaced by a text note; the
	 * result's other blocks stay. Returns the output as it is when it holds no
	 * screenshot.
	 */
	public static String withScreenshotsStubbed(String output, String dirPrefix) {
		JsonArray blocks = blocks(output);
		if (blocks == null) {
			return output;
		}
		JsonArray rewritten = new JsonArray();
		boolean changed = false;
		for (JsonElement element : blocks) {
			if (element.isJsonObject() && "image".equals(string(element.getAsJsonObject(), "type"))) {
				List<String> paths = screenshotPaths(wrap(element), dirPrefix);
				if (!paths.isEmpty()) {
					for (String path : paths) {
						JsonObject note = new JsonObject();
						note.addProperty("type", "text");
						note.addProperty("text", stubText(path));
						rewritten.add(note);
					}
					changed = true;
					continue;
				}
			}
			rewritten.add(element);
		}
		if (!changed) {
			return output;
		}
		JsonObject out = new JsonObject();
		out.add(ENVELOPE_KEY, rewritten);
		return out.toString();
	}

	/** The note sent in place of a screenshot that is no longer visible. */
	public static String stubText(String path) {
		return "[Earlier screenshot omitted from context: " + path
				+ ". Call ScreenshotApp again to see the current UI.]";
	}

	private static String wrap(JsonElement block) {
		JsonArray one = new JsonArray();
		one.add(block);
		JsonObject envelope = new JsonObject();
		envelope.add(ENVELOPE_KEY, one);
		return envelope.toString();
	}

	private static void addIfScreenshot(List<String> paths, JsonElement path, String dirPrefix) {
		if (path.isJsonPrimitive() && path.getAsJsonPrimitive().isString()
				&& path.getAsString().startsWith(dirPrefix)) {
			paths.add(path.getAsString());
		}
	}

	private static JsonArray blocks(String output) {
		if (output == null || !output.contains(ENVELOPE_KEY)) {
			return null;
		}
		try {
			JsonElement parsed = JsonParser.parseString(output);
			if (!parsed.isJsonObject()) {
				return null;
			}
			JsonElement blocks = parsed.getAsJsonObject().get(ENVELOPE_KEY);
			return blocks != null && blocks.isJsonArray() ? blocks.getAsJsonArray() : null;
		} catch (RuntimeException e) {
			return null;
		}
	}

	private static String string(JsonObject object, String key) {
		JsonElement value = object.get(key);
		return value != null && value.isJsonPrimitive() ? value.getAsString() : null;
	}
}
