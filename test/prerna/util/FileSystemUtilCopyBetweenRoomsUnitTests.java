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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.util.FileSystemUtil.SavedAsset;

class FileSystemUtilCopyBetweenRoomsUnitTests {

	@TempDir
	Path temp;
	Path source;
	Path dest;
	Path outside;

	@BeforeEach
	void rooms() throws IOException {
		source = Files.createDirectories(temp.resolve("roomA"));
		dest = Files.createDirectories(temp.resolve("roomB"));
		outside = Files.createDirectories(temp.resolve("elsewhere"));
		Files.createDirectories(source.resolve("reports"));
		Files.writeString(source.resolve("reports/q3.csv"), "a,b\n1,2\n", StandardCharsets.UTF_8);
		Files.writeString(outside.resolve("secret.txt"), "not yours", StandardCharsets.UTF_8);
	}

	private SavedAsset copy(String path, String destName, boolean override) {
		return FileSystemUtil.copyAssetBetweenRooms(source.toString(), path, dest.toString(), destName, override);
	}

	@Test
	void copiesAFileUnderItsOwnNameAndNumbersATakenName() throws IOException {
		SavedAsset first = copy("reports/q3.csv", null, false);
		assertEquals("q3.csv", first.savedPath());
		assertEquals("a,b\n1,2\n", Files.readString(dest.resolve("q3.csv")));

		SavedAsset second = copy("/reports/q3.csv", null, false);
		assertFalse("q3.csv".equals(second.savedPath()));
		assertTrue(Files.exists(dest.resolve(second.savedPath())));
	}

	@Test
	void overrideReplacesAndANewPathIsUsed() throws IOException {
		Files.writeString(dest.resolve("copy.csv"), "old", StandardCharsets.UTF_8);
		SavedAsset saved = copy("reports/q3.csv", "copy.csv", true);
		assertEquals("copy.csv", saved.savedPath());
		assertEquals("a,b\n1,2\n", Files.readString(dest.resolve("copy.csv")));

		copy("reports/q3.csv", "nested/dir/q.csv", false);
		assertTrue(Files.exists(dest.resolve("nested/dir/q.csv")));
	}

	@Test
	void refusesPathsOutOfTheRoom() {
		assertThrows(IllegalArgumentException.class, () -> copy("../elsewhere/secret.txt", null, false));
		assertThrows(IllegalArgumentException.class, () -> copy("reports/../../elsewhere/secret.txt", null, false));
		// a leading slash is relative to the room, so this names no file in it
		assertThrows(IllegalArgumentException.class, () -> copy(outside.resolve("secret.txt").toString(), null, false));
		assertThrows(IllegalArgumentException.class, () -> copy("", null, false));
		assertFalse(Files.exists(dest.resolve("secret.txt")));
	}

	@Test
	void refusesLinksFoldersAndLargeFiles() throws IOException {
		Files.createSymbolicLink(source.resolve("link.txt"), outside.resolve("secret.txt"));
		Files.createSymbolicLink(source.resolve("linked"), outside);
		assertThrows(IllegalArgumentException.class, () -> copy("link.txt", null, false));
		assertThrows(IllegalArgumentException.class, () -> copy("linked/secret.txt", null, false));
		assertThrows(IllegalArgumentException.class, () -> copy("reports", null, false));

		try (RandomAccessFile big = new RandomAccessFile(source.resolve("big.bin").toFile(), "rw")) {
			big.setLength(FileSystemUtil.CROSS_ROOM_COPY_MAX_BYTES + 1);
		}
		assertThrows(IllegalArgumentException.class, () -> copy("big.bin", null, false));
		assertFalse(Files.exists(dest.resolve("secret.txt")));
		assertFalse(Files.exists(dest.resolve("big.bin")));
	}
}
