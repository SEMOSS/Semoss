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
package prerna.engine.impl.model.message;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.engine.impl.model.Room;

/**
 * The screenshots a model call still sees as images, through the real
 * serialization path. Settings are the defaults: keep 2, batch 3, keep 1 from
 * earlier requests.
 */
class MessageUtilsScreenshotPruningUnitTests {

	private static final String ENVELOPE_KEY = "SEMOSSMultimodalToolResponse";
	// the PNG signature, so the type is detected from the content as well as the name
	private static final byte[] PNG = { (byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A };

	@TempDir
	Path roomFolder;

	private final Room room = roomWithId("screenshot-pruning-test");

	private static Room roomWithId(String id) {
		Room room = new Room();
		room.setId(id);
		return room;
	}

	private InputMessage user(String text) {
		InputMessage message = InputMessage.builder(room).withText(text).build();
		message.roomFolderPath = roomFolder.toString();
		return message;
	}

	/** A ScreenshotApp result with its image saved in the room folder. */
	private InputMessage screenshot(int number) throws IOException {
		Path dir = Files.createDirectories(roomFolder.resolve("screenshots"));
		Files.write(dir.resolve("shot-" + number + ".png"), PNG);
		JsonArray blocks = new JsonArray();
		JsonObject text = new JsonObject();
		text.addProperty("type", "text");
		text.addProperty("text", "ScreenshotApp OK #" + number);
		blocks.add(text);
		JsonObject image = new JsonObject();
		image.addProperty("type", "image");
		JsonArray paths = new JsonArray();
		paths.add("screenshots/shot-" + number + ".png");
		image.add("image", paths);
		blocks.add(image);
		JsonObject envelope = new JsonObject();
		envelope.add(ENVELOPE_KEY, blocks);

		InputMessage message = InputMessage.builder(room)
				.withToolResult("call-" + number, "ScreenshotApp", envelope.toString(), new HashMap<>(), "success", false)
				.build();
		message.roomFolderPath = roomFolder.toString();
		return message;
	}

	/** For each screenshot result, in order, whether the model gets its image or a text note. */
	private static List<Boolean> imagesSent(List<AbstractMessage> messages) {
		List<Boolean> sent = new ArrayList<>();
		JsonArray serialized = JsonParser.parseString(MessageUtils.toJsonArrayWithImageData(messages)).getAsJsonArray();
		for (JsonElement message : serialized) {
			for (JsonElement part : message.getAsJsonObject().getAsJsonArray("parts")) {
				JsonObject toolResult = part.getAsJsonObject().getAsJsonObject("toolResult");
				if (toolResult == null || !toolResult.get("output").getAsString().contains("ScreenshotApp OK")) {
					continue;
				}
				JsonArray blocks = JsonParser.parseString(toolResult.get("output").getAsString()).getAsJsonObject()
						.getAsJsonArray(ENVELOPE_KEY);
				boolean hasImage = false;
				for (JsonElement block : blocks) {
					JsonObject object = block.getAsJsonObject();
					if ("image".equals(object.get("type").getAsString()) && object.has("filePath")) {
						hasImage = true;
					}
				}
				// the diagnostics text is always kept
				assertTrue(blocks.get(0).getAsJsonObject().get("text").getAsString().startsWith("ScreenshotApp OK"));
				sent.add(hasImage);
			}
		}
		return sent;
	}

	private static List<Boolean> flags(String pattern) {
		List<Boolean> flags = new ArrayList<>();
		for (char c : pattern.toCharArray()) {
			flags.add(c == 'Y');
		}
		return flags;
	}

	@Test
	void theCurrentRequestFollowsTheBatchTable() throws IOException {
		String[] expected = { "Y", "YY", "YYY", "YYYY", "NNNYY", "NNNYYY", "NNNYYYY", "NNNNNNYY" };
		for (int count = 1; count <= expected.length; count++) {
			List<AbstractMessage> history = new ArrayList<>();
			history.add(user("make the page nicer"));
			for (int i = 1; i <= count; i++) {
				history.add(screenshot(i));
			}
			assertEquals(flags(expected[count - 1]), imagesSent(history), "after " + count + " screenshots");
		}
	}

	@Test
	void anEarlierRequestKeepsOnlyItsNewestScreenshot() throws IOException {
		List<AbstractMessage> history = new ArrayList<>();
		history.add(user("build the app"));
		history.add(screenshot(1));
		history.add(screenshot(2));
		history.add(user("now change the colours"));
		history.add(screenshot(3));
		assertEquals(flags("NYY"), imagesSent(history));
	}

	@Test
	void aPrunedScreenshotIsSentAsATextNoteWithItsFileName() throws IOException {
		List<AbstractMessage> history = new ArrayList<>();
		history.add(user("go"));
		for (int i = 1; i <= 5; i++) {
			history.add(screenshot(i));
		}
		String sent = MessageUtils.toJsonArrayWithImageData(history);
		assertTrue(sent.contains("Earlier screenshot omitted from context: screenshots/shot-1.png"));
		assertTrue(sent.contains("screenshots/shot-3.png"));
	}

	@Test
	void theStoredHistoryIsNeverChanged() throws IOException {
		List<AbstractMessage> history = new ArrayList<>();
		history.add(user("go"));
		for (int i = 1; i <= 6; i++) {
			history.add(screenshot(i));
		}
		String before = stored(history);
		MessageUtils.toJsonArrayWithImageData(history);
		assertEquals(before, stored(history));
	}

	private static String stored(List<AbstractMessage> history) {
		return history.stream().map(MessageUtils::toJson).collect(java.util.stream.Collectors.joining("|"));
	}

	@Test
	void aScreenshotWhoseFileWasDeletedIsSentAsTextOnly() throws IOException {
		List<AbstractMessage> history = new ArrayList<>();
		history.add(user("go"));
		history.add(screenshot(1));
		Files.delete(roomFolder.resolve("screenshots/shot-1.png"));
		assertEquals(flags("N"), imagesSent(history));
	}

	@Test
	void imagesOutsideTheScreenshotFolderAreNeverPruned() throws IOException {
		Files.write(roomFolder.resolve("chart.png"), PNG);
		JsonObject image = new JsonObject();
		image.addProperty("type", "image");
		image.addProperty("image", "chart.png");
		JsonArray blocks = new JsonArray();
		blocks.add(image);
		JsonObject envelope = new JsonObject();
		envelope.add(ENVELOPE_KEY, blocks);
		InputMessage chart = InputMessage.builder(room)
				.withToolResult("call-chart", "Other", envelope.toString(), new HashMap<>(), "success", false).build();
		chart.roomFolderPath = roomFolder.toString();

		List<AbstractMessage> history = new ArrayList<>();
		history.add(chart);
		history.add(user("go"));
		for (int i = 1; i <= 8; i++) {
			history.add(screenshot(i));
		}
		String sent = MessageUtils.toJsonArrayWithImageData(history);
		assertTrue(sent.contains("chart.png"));
		assertEquals(flags("NNNNNNYY"), imagesSent(history));
	}
}
