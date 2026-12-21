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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.Gson;
import com.google.gson.JsonObject;

/**
 * Media restored from the database holds no bytes. They are read again from
 * the room folder the first time they are asked for.
 */
class MessageInputMediaUnitTests {

	@TempDir
	Path roomFolder;

	@TempDir
	Path elsewhere;

	/** Media as the database gives it back: where it is and its name, without its bytes. */
	private MessageInputMedia restored(String fileLocation, String fileName) {
		JsonObject saved = new JsonObject();
		saved.addProperty("fileLocation", fileLocation);
		saved.addProperty("fileName", fileName);
		saved.addProperty("mediaInputType", "FILE");
		MessageInputMedia media = new Gson().fromJson(saved, MessageInputMedia.class);
		media.setRoomFolder(roomFolder.toString());
		return media;
	}

	private static String base64(String text) {
		return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
	}

	@Test
	void readsAFileInASubfolderFromWhereItIs() throws IOException {
		Files.createDirectories(roomFolder.resolve("sub"));
		Files.writeString(roomFolder.resolve("sub").resolve("logo.png"), "in the subfolder");
		// Another file of the same name at the top is not the one the message holds
		Files.writeString(roomFolder.resolve("logo.png"), "at the top");

		assertEquals(base64("in the subfolder"), restored("sub/logo.png", "logo.png").getBase64Data());
		assertEquals(base64("in the subfolder"), restored("/sub/logo.png", "logo.png").getBase64Data());
	}

	@Test
	void readsByNameWhenNoLocationWasSavedOrItHoldsNoFile() throws IOException {
		Files.writeString(roomFolder.resolve("logo.png"), "at the top");

		assertEquals(base64("at the top"), restored(null, "logo.png").getBase64Data());
		assertEquals(base64("at the top"), restored("gone/logo.png", "logo.png").getBase64Data());
	}

	@Test
	void readsNothingFromOutsideTheRoomFolder() throws IOException {
		Path secret = Files.writeString(elsewhere.resolve("secret.txt"), "not the room's");
		String climb = roomFolder.relativize(secret).toString();

		assertEquals("", restored(climb, "missing.png").getBase64Data());
		assertEquals("", restored(secret.toString(), "missing.png").getBase64Data());
		assertEquals("", restored(null, climb).getBase64Data());
	}

	@Test
	void givesNoBytesForAFileThatIsGone() {
		assertEquals("", restored("logo.png", "logo.png").getBase64Data());
	}
}
