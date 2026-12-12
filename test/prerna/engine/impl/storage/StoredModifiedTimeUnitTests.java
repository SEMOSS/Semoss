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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.engine.impl.storage.AbstractStorageEngine.StoredObjectStat;

/**
 * A file pulled from storage keeps the stored object's modified time, so that a
 * pull followed by a push skips the unchanged file, a second pull skips it too, and
 * anything comparing the local time (such as the local master's check for a
 * changed OWL) sees no change.
 */
class StoredModifiedTimeUnitTests {

	// whole seconds, as S3 reports them
	private static final long STORED_MILLIS = 1_700_000_000_000L;

	@TempDir
	Path temporaryDirectory;

	private final AbstractStorageEngine engine = new S3StorageEngine();

	private Path pulledFile(String content) throws Exception {
		Path file = this.temporaryDirectory.resolve("pulled.txt");
		Files.writeString(file, content);
		return file;
	}

	@Test
	void stampsTheStoredTime() throws Exception {
		Path file = pulledFile("data");

		this.engine.applyStoredLastModified(file, STORED_MILLIS);

		assertEquals(STORED_MILLIS, Files.getLastModifiedTime(file).toMillis());
	}

	@Test
	void leavesTheLocalTimeWhenStorageGaveNone() throws Exception {
		Path file = pulledFile("data");
		FileTime before = Files.getLastModifiedTime(file);

		this.engine.applyStoredLastModified(file, null);

		assertEquals(before, Files.getLastModifiedTime(file));
	}

	@Test
	void pushAfterPullSkipsTheUnchangedFile() throws Exception {
		Path file = pulledFile("data");
		StoredObjectStat stored = new StoredObjectStat(Files.size(file), STORED_MILLIS);

		// stamped with the download time, the file looks newer than storage
		assertTrue(this.engine.needsUpload(file, stored));

		this.engine.applyStoredLastModified(file, STORED_MILLIS);
		assertFalse(this.engine.needsUpload(file, stored));
	}

	@Test
	void secondPullSkipsTheFileUntilStorageChanges() throws Exception {
		Path file = pulledFile("data");
		this.engine.applyStoredLastModified(file, STORED_MILLIS);

		assertFalse(this.engine.needsDownload(file, STORED_MILLIS));
		assertTrue(this.engine.needsDownload(file, STORED_MILLIS + 1_000L));
	}

	@Test
	void editAfterPullIsStillUploaded() throws Exception {
		Path file = pulledFile("data");
		StoredObjectStat stored = new StoredObjectStat(Files.size(file), STORED_MILLIS);
		this.engine.applyStoredLastModified(file, STORED_MILLIS);

		// same size, so only the newer local time marks it as changed
		Files.writeString(file, "edit");

		assertTrue(this.engine.needsUpload(file, stored));
	}
}
