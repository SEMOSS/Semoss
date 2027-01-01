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
package prerna.engine.impl.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * An upload of a folder holds the files of that folder, and never a file from
 * elsewhere on the server that a symbolic link in it points to.
 */
class UploadedFilesUnitTests {

	@TempDir
	Path server;

	@Test
	void everyFileBelowTheFolderIsUploaded() throws Exception {
		Path folder = Files.createDirectories(this.server.resolve("folder"));
		Path top = Files.writeString(folder.resolve("top.txt"), "top");
		Path nested = Files.writeString(Files.createDirectories(folder.resolve("nested")).resolve("deep.txt"), "deep");

		assertEquals(Set.of(top, nested), Set.copyOf(AbstractStorageEngine.listFilesToUpload(folder)));
	}

	@Test
	void aLinkOutOfTheFolderIsLeftOut() throws Exception {
		Path secret = Files.writeString(this.server.resolve("secret.txt"), "hidden");
		Path folder = Files.createDirectories(this.server.resolve("folder"));
		Path kept = Files.writeString(folder.resolve("kept.txt"), "kept");
		Path linkInside = Files.createSymbolicLink(folder.resolve("inside.txt"), kept);
		Files.createSymbolicLink(folder.resolve("outside.txt"), secret);

		assertEquals(Set.of(kept, linkInside), Set.copyOf(AbstractStorageEngine.listFilesToUpload(folder)));
	}

	@Test
	void oneFileIsUploadedAlone() throws Exception {
		Path file = Files.writeString(this.server.resolve("one.txt"), "one");

		assertEquals(List.of(file), AbstractStorageEngine.listFilesToUpload(file));
	}

	@Test
	void aCommaIsPartOfTheNameOfAFile() throws Exception {
		LocalFileSystemStorageEngine storage = openStorage();
		Path file = Files.writeString(this.server.resolve("report, final.txt"), "report");

		storage.copyToStorage(file.toString(), "/", null);

		assertEquals("report", Files.readString(this.server.resolve("storage/report, final.txt")));
	}

	@Test
	void aPathAfterACommaIsNotUploaded() throws Exception {
		LocalFileSystemStorageEngine storage = openStorage();
		Path file = Files.writeString(this.server.resolve("one.txt"), "one");
		Path secret = Files.writeString(this.server.resolve("secret.txt"), "hidden");
		String both = file + "," + secret;

		assertThrows(IOException.class, () -> storage.copyToStorage(both, "/", null));
		assertThrows(IOException.class, () -> storage.syncLocalToStorage(both, "/", null));

		assertFalse(Files.exists(this.server.resolve("storage/secret.txt")));
	}

	@ParameterizedTest
	@NullSource
	@ValueSource(strings = { "", " " })
	void aBlankPathIsRefused(String blank) throws Exception {
		LocalFileSystemStorageEngine storage = openStorage();

		assertThrows(IllegalArgumentException.class, () -> storage.copyToStorage(blank, "/", null));
	}

	/**
	 * A storage engine that keeps its files in a folder of the server.
	 */
	private LocalFileSystemStorageEngine openStorage() throws Exception {
		Properties smss = new Properties();
		smss.setProperty(LocalFileSystemStorageEngine.PATH_PREFIX, this.server.resolve("storage").toString());
		LocalFileSystemStorageEngine storage = new LocalFileSystemStorageEngine();
		storage.setBasic(true);
		storage.open(smss);
		return storage;
	}

}
