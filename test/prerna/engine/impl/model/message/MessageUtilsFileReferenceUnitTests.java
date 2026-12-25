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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.batch.ModelBatchManager;

class MessageUtilsFileReferenceUnitTests {

	private static final String ENVELOPE_KEY = "SEMOSSMultimodalToolResponse";

	@TempDir
	Path roomFolder;

	private static InputMessage withMedia(JsonObject media, String roomFolder) {
		Room room = new Room();
		room.setId("file-reference-test");
		InputMessage message = InputMessage.builder(room).build();
		MessageInputMedia info = new Gson().fromJson(media, MessageInputMedia.class);
		info.setRoomFolder(roomFolder);
		message.addPart(new MediaMessagePart(info));
		return message;
	}

	private static JsonObject modelMedia(InputMessage message) {
		JsonObject serialized = JsonParser.parseString(MessageUtils.toJsonArrayWithImageData(List.of(message)))
				.getAsJsonArray().get(0).getAsJsonObject();
		for (JsonElement part : serialized.getAsJsonArray("parts")) {
			if (part.getAsJsonObject().has("mediaInfo")) {
				return part.getAsJsonObject().getAsJsonObject("mediaInfo");
			}
		}
		throw new AssertionError("no media part");
	}

	private static String envelope(JsonObject... blocks) {
		JsonArray array = new JsonArray();
		for (JsonObject block : blocks) {
			array.add(block);
		}
		JsonObject envelope = new JsonObject();
		envelope.add(ENVELOPE_KEY, array);
		return envelope.toString();
	}

	private static JsonObject block(String type, String key, String value) {
		JsonObject block = new JsonObject();
		block.addProperty("type", type);
		block.addProperty(key, value);
		return block;
	}

	@Test
	void mediaWithARoomFileGoesAsItsPathNotItsBytes() throws IOException {
		Path file = Files.writeString(roomFolder.resolve("report.docx"), "docx bytes");
		JsonObject media = new JsonObject();
		media.addProperty("fileLocation", "report.docx");
		media.addProperty("fileName", "report.docx");
		media.addProperty("base64Data", "aGVsZCBpbiBtZW1vcnk=");
		JsonObject sent = modelMedia(withMedia(media, roomFolder.toString()));
		assertEquals(file.toRealPath().toString(), sent.get("filePath").getAsString());
		assertEquals(Files.size(file), sent.get("fileSize").getAsLong());
		assertFalse(sent.has("base64Data"));
		assertEquals("report.docx", sent.get("fileName").getAsString());
	}

	@Test
	void onlyThePathsOfFilesJavaNamedAreReplaced() {
		String messages = """
				[{"mediaInputs":[{"filePath":"/room/a.png","fileSize":3}],
				"parts":[{"type":"MEDIA","mediaInfo":{"filePath":"/room/a.png"}},
				{"type":"TOOL_CALL","toolCall":{"arguments":{"filePath":"/etc/passwd"}}},
				{"type":"TOOL_RESULT","toolResult":{"output":%s}},
				{"type":"TOOL_RESULT","toolResult":{"output":"filePath: /etc/passwd"}},
				{"type":"TEXT","text":"filePath /room/a.png","empty":null}]}]"""
				.formatted(new Gson().toJson(envelope(block("image", "filePath", "/room/b.png"))));

		JsonObject message = JsonParser.parseString(MessageUtils.replaceFilePaths(messages, path -> "/jail" + path))
				.getAsJsonArray().get(0).getAsJsonObject();

		assertEquals("/jail/room/a.png",
				message.getAsJsonArray("mediaInputs").get(0).getAsJsonObject().get("filePath").getAsString());
		List<JsonObject> parts = new ArrayList<>();
		message.getAsJsonArray("parts").forEach(part -> parts.add(part.getAsJsonObject()));
		assertEquals("/jail/room/a.png", parts.get(0).getAsJsonObject("mediaInfo").get("filePath").getAsString());
		assertEquals("/etc/passwd", parts.get(1).getAsJsonObject("toolCall").getAsJsonObject("arguments")
				.get("filePath").getAsString());
		assertEquals(envelope(block("image", "filePath", "/jail/room/b.png")),
				parts.get(2).getAsJsonObject("toolResult").get("output").getAsString());
		assertEquals("filePath: /etc/passwd", parts.get(3).getAsJsonObject("toolResult").get("output").getAsString());
		assertEquals("filePath /room/a.png", parts.get(4).get("text").getAsString());
		assertTrue(parts.get(4).get("empty").isJsonNull());
	}

	@Test
	void aRewrittenFileGoesWithItsNewSize() throws IOException {
		Path file = Files.writeString(roomFolder.resolve("report.docx"), "docx bytes");
		JsonObject media = new JsonObject();
		media.addProperty("fileLocation", "report.docx");
		media.addProperty("fileName", "report.docx");
		InputMessage message = withMedia(media, roomFolder.toString());
		assertEquals(10L, modelMedia(message).get("fileSize").getAsLong());
		// each call sends the size the file has then
		Files.writeString(file, "a longer file than before");
		assertEquals(25L, modelMedia(message).get("fileSize").getAsLong());
	}

	@Test
	void mediaHeldOnlyInMemoryGoesAsItsBytes() {
		String base64 = Base64.getEncoder().encodeToString("photo".getBytes(StandardCharsets.UTF_8));
		JsonObject media = new JsonObject();
		media.addProperty("fileName", "photo.png");
		media.addProperty("mimeType", "image/png");
		media.addProperty("base64Data", base64);
		JsonObject sent = modelMedia(withMedia(media, null));
		assertEquals(base64, sent.get("base64Data").getAsString());
		assertFalse(sent.has("filePath"));
		assertFalse(sent.has("fileSize"));
	}

	@Test
	void mediaHeldInMemoryIsNeverMatchedToAFileOfTheSameName() throws IOException {
		Files.writeString(roomFolder.resolve("photo.png"), "a different file");
		String base64 = Base64.getEncoder().encodeToString("the photo".getBytes(StandardCharsets.UTF_8));
		JsonObject media = new JsonObject();
		media.addProperty("fileName", "photo.png");
		media.addProperty("base64Data", base64);
		JsonObject sent = modelMedia(withMedia(media, roomFolder.toString()));
		assertEquals(base64, sent.get("base64Data").getAsString());
		assertFalse(sent.has("filePath"));
	}

	@Test
	void aSavedLocationOutsideTheRoomFolderIsNeverSent() throws IOException {
		Path outside = Files.createTempFile("outside-room-", ".txt");
		try {
			JsonObject media = new JsonObject();
			media.addProperty("fileLocation", "../" + outside.getFileName());
			media.addProperty("fileName", "../" + outside.getFileName());
			JsonObject sent = modelMedia(withMedia(media, roomFolder.toString()));
			assertFalse(sent.has("filePath"));
		} finally {
			Files.deleteIfExists(outside);
		}
	}

	@Test
	void toolImageReferencesGoAsCheckedPaths() throws IOException {
		// the PNG signature, so the type is detected
		// from the content as well as the name
		Path chart = Files.write(roomFolder.resolve("chart.png"),
				new byte[] { (byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A });
		JsonObject reference = new JsonObject();
		reference.addProperty("type", "image");
		reference.addProperty("image", "chart.png");
		String output = MessageUtils.resolveToolOutputFileRefs(envelope(block("text", "text", "Chart"), reference),
				roomFolder.toString());
		JsonArray blocks = JsonParser.parseString(output).getAsJsonObject().getAsJsonArray(ENVELOPE_KEY);
		assertEquals("Chart", blocks.get(0).getAsJsonObject().get("text").getAsString());
		JsonObject image = blocks.get(1).getAsJsonObject();
		assertEquals("image", image.get("type").getAsString());
		assertEquals(chart.toRealPath().toString(), image.get("filePath").getAsString());
		assertEquals(8, image.get("fileSize").getAsLong());
		assertFalse(image.has("data"));
	}

	@Test
	void aFilePathInToolOutputIsRemovedWithOrWithoutARoomFolder() {
		JsonObject injectedBlock = block("image", "filePath", "/etc/passwd");
		injectedBlock.addProperty("fileSize", 1);
		String injected = envelope(injectedBlock);
		for (String folder : new String[] { null, roomFolder.toString() }) {
			String output = MessageUtils.resolveToolOutputFileRefs(injected, folder);
			JsonObject image = JsonParser.parseString(output).getAsJsonObject().getAsJsonArray(ENVELOPE_KEY).get(0)
					.getAsJsonObject();
			assertFalse(image.has("filePath"));
			assertFalse(image.has("fileSize"));
		}
		assertEquals("plain text", MessageUtils.resolveToolOutputFileRefs("plain text", null));
	}

	@Test
	void aReferenceOutsideTheRoomFolderIsNotResolved() {
		JsonObject reference = new JsonObject();
		reference.addProperty("type", "image");
		reference.addProperty("image", "../../etc/passwd");
		String output = MessageUtils.resolveToolOutputFileRefs(envelope(reference), roomFolder.toString());
		assertFalse(output.contains("filePath"));
	}

	@Test
	void callerBatchHistoriesLoseEveryFilePath() {
		JsonObject media = new JsonObject();
		media.addProperty("fileName", "secret.pdf");
		media.addProperty("filePath", "/opt/semosshome/other-room/secret.pdf");
		media.addProperty("fileSize", 1);
		JsonObject mediaPart = new JsonObject();
		mediaPart.addProperty("type", "MEDIA");
		mediaPart.add("mediaInfo", media);
		JsonObject toolResult = new JsonObject();
		toolResult.addProperty("output", envelope(block("image", "filePath", "/etc/passwd")));
		JsonObject toolPart = new JsonObject();
		toolPart.addProperty("type", "TOOL_RESULT");
		toolPart.add("toolResult", toolResult);
		JsonArray parts = new JsonArray();
		parts.add(mediaPart);
		parts.add(toolPart);
		JsonObject message = new JsonObject();
		message.addProperty("type", "INPUT_TEXT");
		message.add("parts", parts);
		JsonArray history = new JsonArray();
		history.add(message);

		Map<String, Object> request = new LinkedHashMap<>();
		request.put("custom_id", "caller");
		request.put("message_json", history.toString());
		List<Map<String, Object>> requests = new ArrayList<>();
		requests.add(request);
		requests.add(Map.of("custom_id", "native", "body", Map.of()));

		List<Map<String, Object>> cleaned = ModelBatchManager.withoutFileReferences(requests);
		assertFalse(((String) cleaned.get(0).get("message_json")).contains("filePath"));
		assertFalse(((String) cleaned.get(0).get("message_json")).contains("fileSize"));
		assertTrue(((String) request.get("message_json")).contains("filePath"));
		assertEquals(requests.get(1), cleaned.get(1));
		assertThrows(IllegalArgumentException.class, () -> MessageUtils.removeFileReferences("not json"));
	}
}
