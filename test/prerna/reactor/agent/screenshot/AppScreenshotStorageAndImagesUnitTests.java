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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.List;
import java.util.stream.Stream;

import javax.imageio.ImageIO;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AppScreenshotStorageAndImagesUnitTests {

	@TempDir
	Path temp;

	private static byte[] image(int width, int height, String format) throws IOException {
		BufferedImage image = new BufferedImage(width, height, BufferedImage.TYPE_INT_RGB);
		for (int x = 0; x < width; x++) {
			for (int y = 0; y < height; y++) {
				image.setRGB(x, y, (x * 7 + y * 13) & 0xFFFFFF);
			}
		}
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		ImageIO.write(image, format, out);
		return out.toByteArray();
	}

	private long count(Path dir) throws IOException {
		try (Stream<Path> files = Files.list(dir)) {
			return files.count();
		}
	}

	@Test
	void aLargeImageIsShrunkToTheLongestEdgeAndStaysReadable() throws IOException {
		AppScreenshotImages.Image fitted = AppScreenshotImages.fit(image(2000, 1000, "png"), false, 75, 1000);
		assertEquals(1000, fitted.width());
		assertEquals(500, fitted.height());
		BufferedImage decoded = ImageIO.read(new ByteArrayInputStream(fitted.bytes()));
		assertEquals(1000, decoded.getWidth());
		assertEquals(500, decoded.getHeight());
	}

	@Test
	void aTallImageIsShrunkByItsHeight() throws IOException {
		AppScreenshotImages.Image fitted = AppScreenshotImages.fit(image(400, 3000, "png"), true, 75, 1500);
		assertEquals(200, fitted.width());
		assertEquals(1500, fitted.height());
	}

	@Test
	void anImageThatFitsIsReturnedUntouched() throws IOException {
		byte[] original = image(300, 200, "png");
		AppScreenshotImages.Image fitted = AppScreenshotImages.fit(original, false, 75, 1568);
		assertEquals(300, fitted.width());
		assertEquals(200, fitted.height());
		assertTrue(java.util.Arrays.equals(original, fitted.bytes()));
	}

	@Test
	void bytesThatAreNotAnImageAreRefused() {
		assertThrows(IOException.class, () -> AppScreenshotImages.fit(new byte[] { 1, 2, 3 }, false, 75, 100));
	}

	@Test
	void aScreenshotIsSavedUnderTheRoomFolderAndNamedRelativeToIt() throws IOException {
		AppScreenshotStorage.Saved saved = AppScreenshotStorage.save(temp.toString(), "screenshots",
				image(50, 50, "jpg"), false, 40, 1_000_000);
		assertTrue(saved.relativePath().startsWith("screenshots/shot-"));
		assertTrue(saved.relativePath().endsWith(".jpg"));
		assertTrue(Files.isRegularFile(temp.resolve(saved.relativePath())));
		assertEquals(Files.size(temp.resolve(saved.relativePath())), saved.bytes());
		assertTrue(AppScreenshotStorage.save(temp.toString(), "screenshots", image(50, 50, "png"), true, 40,
				1_000_000).relativePath().endsWith(".png"));
	}

	@Test
	void theOldestFilesGoFirstWhenThereAreTooMany() throws IOException {
		Path dir = Files.createDirectories(temp.resolve("screenshots"));
		for (int i = 0; i < 5; i++) {
			Path old = Files.write(dir.resolve("old-" + i + ".jpg"), new byte[10]);
			Files.setLastModifiedTime(old, FileTime.fromMillis(1_000_000L + i * 1000L));
		}
		AppScreenshotStorage.Saved saved = AppScreenshotStorage.save(temp.toString(), "screenshots", new byte[10],
				false, 3, Long.MAX_VALUE);
		assertEquals(3, count(dir));
		assertTrue(Files.exists(temp.resolve(saved.relativePath())));
		assertFalse(Files.exists(dir.resolve("old-0.jpg")));
		assertFalse(Files.exists(dir.resolve("old-1.jpg")));
		assertFalse(Files.exists(dir.resolve("old-2.jpg")));
		assertTrue(Files.exists(dir.resolve("old-4.jpg")));
	}

	@Test
	void theOldestFilesGoFirstWhenTheyHoldTooManyBytesAndTheNewOneStays() throws IOException {
		Path dir = Files.createDirectories(temp.resolve("screenshots"));
		for (int i = 0; i < 3; i++) {
			Path old = Files.write(dir.resolve("old-" + i + ".jpg"), new byte[100]);
			Files.setLastModifiedTime(old, FileTime.fromMillis(1_000_000L + i * 1000L));
		}
		// the new file alone is over the byte limit and is still kept
		AppScreenshotStorage.Saved saved = AppScreenshotStorage.save(temp.toString(), "screenshots", new byte[500],
				false, 40, 250);
		assertEquals(List.of(temp.resolve(saved.relativePath()).getFileName().toString()),
				Files.list(dir).map(p -> p.getFileName().toString()).toList());
	}

	@Test
	void aFolderNameThatEscapesTheRoomIsRefused() {
		assertThrows(IOException.class, () -> AppScreenshotStorage.save(temp.toString(), "../outside", new byte[1],
				false, 5, 100));
		assertThrows(IOException.class, () -> AppScreenshotStorage.save("", "screenshots", new byte[1], false, 5,
				100));
	}

	@Test
	void freshnessSeesSourceChangedAfterThePublish() throws IOException {
		Path assets = Files.createDirectories(temp.resolve("assets"));
		Path portals = Files.createDirectories(assets.resolve("portals"));
		Path index = Files.writeString(portals.resolve("index.html"), "<html></html>");
		Path client = Files.createDirectories(assets.resolve("client/src"));
		Path source = Files.writeString(client.resolve("App.tsx"), "x");
		Files.setLastModifiedTime(index, FileTime.fromMillis(2_000_000L));
		Files.setLastModifiedTime(source, FileTime.fromMillis(1_000_000L));
		AppScreenshotFreshness.Freshness fresh = AppScreenshotFreshness.check(index, assets.resolve("client"));
		assertEquals(2_000_000L, fresh.publishedAtMs());
		assertFalse(fresh.sourceNewer());

		Files.setLastModifiedTime(source, FileTime.fromMillis(3_000_000L));
		assertTrue(AppScreenshotFreshness.check(index, assets.resolve("client")).sourceNewer());

		// a dependency folder does not count as source
		Files.delete(source);
		Path module = Files.createDirectories(assets.resolve("client/node_modules/lib"));
		Path noise = Files.writeString(module.resolve("index.js"), "x");
		Files.setLastModifiedTime(noise, FileTime.fromMillis(9_000_000L));
		assertFalse(AppScreenshotFreshness.check(index, assets.resolve("client")).sourceNewer());
	}

	@Test
	void anAppWithoutASourceFolderIsNeverStale() throws IOException {
		Path index = Files.writeString(Files.createDirectories(temp.resolve("portals")).resolve("index.html"), "x");
		assertFalse(AppScreenshotFreshness.check(index, temp.resolve("client")).sourceNewer());
		assertEquals(0, AppScreenshotFreshness.check(temp.resolve("missing.html"), null).publishedAtMs());
	}
}
