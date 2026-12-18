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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Writes screenshots into a sub-folder of the room folder and keeps that folder
 * within its limits by deleting the oldest files.
 *
 * <p>
 * A deleted file that an old message still names is harmless: the history is
 * then sent as text for that screenshot, not as an image.
 */
public final class AppScreenshotStorage {

	private static final Logger classLogger = LogManager.getLogger(AppScreenshotStorage.class);
	private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");

	/** A saved screenshot: its room-relative path and size. */
	public record Saved(String relativePath, long bytes) {
	}

	private AppScreenshotStorage() {
	}

	/**
	 * Saves the image and removes the oldest files beyond the limits. The new file
	 * is never removed.
	 *
	 * @param roomFolder the room's folder
	 * @param dirName    the sub-folder name
	 * @param bytes      the encoded image
	 * @param png        whether the image is PNG, else JPEG
	 * @param maxFiles   most files the folder may hold
	 * @param maxBytes   most bytes the folder may hold
	 * @throws IOException when the file cannot be written
	 */
	public static Saved save(String roomFolder, String dirName, byte[] bytes, boolean png, int maxFiles,
			long maxBytes) throws IOException {
		if (roomFolder == null || roomFolder.isBlank()) {
			throw new IOException("The room has no folder");
		}
		Path dir = Path.of(roomFolder).toAbsolutePath().normalize().resolve(dirName).normalize();
		if (!dir.startsWith(Path.of(roomFolder).toAbsolutePath().normalize())) {
			throw new IOException("The screenshot folder is outside the room folder");
		}
		Files.createDirectories(dir);
		String name = "shot-" + STAMP.format(LocalDateTime.now()) + "-" + UUID.randomUUID().toString().substring(0, 6)
				+ (png ? ".png" : ".jpg");
		Path file = dir.resolve(name);
		Files.write(file, bytes, StandardOpenOption.CREATE_NEW);
		enforceLimits(dir, file, maxFiles, maxBytes);
		return new Saved(dirName + "/" + name, bytes.length);
	}

	/** Deletes the oldest files until the folder fits; the file just written stays. */
	static void enforceLimits(Path dir, Path keep, int maxFiles, long maxBytes) {
		List<Path> files = new ArrayList<>();
		try (Stream<Path> stream = Files.list(dir)) {
			stream.filter(Files::isRegularFile).forEach(files::add);
		} catch (IOException e) {
			classLogger.warn("Could not list the screenshot folder {}: {}", dir, e.getMessage());
			return;
		}
		files.sort(Comparator.comparingLong(AppScreenshotStorage::modified).thenComparing(Path::getFileName));
		long total = 0;
		for (Path file : files) {
			total += size(file);
		}
		int count = files.size();
		for (Path file : files) {
			if (count <= maxFiles && total <= maxBytes) {
				return;
			}
			if (file.equals(keep)) {
				continue;
			}
			long length = size(file);
			try {
				Files.deleteIfExists(file);
				count--;
				total -= length;
			} catch (IOException e) {
				classLogger.warn("Could not delete the old screenshot {}: {}", file, e.getMessage());
			}
		}
	}

	private static long modified(Path path) {
		try {
			return Files.getLastModifiedTime(path).toMillis();
		} catch (IOException e) {
			return 0;
		}
	}

	private static long size(Path path) {
		try {
			return Files.size(path);
		} catch (IOException e) {
			return 0;
		}
	}
}
