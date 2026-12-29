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
package prerna.engine.impl;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.util.Utility;

/**
 * How {@link SmssFile} changes an smss file on disk.
 */
class SmssFileUnitTests {

	@TempDir
	Path folder;

	@Test
	void setChangesTheLineOfOneKey() throws IOException {
		Path smss = write("ENGINE\tengine-1\nENGINE_TYPE\tprerna.Engine\nOWL db/old.owl\n");

		assertTrue(SmssFile.update(smss, "OWL", "Sales.owl"));
		assertTrue(SmssFile.update(smss, "ENGINE", "engine-2"));

		assertEquals("ENGINE\tengine-2\nENGINE_TYPE\tprerna.Engine\nOWL\tSales.owl\n", SmssFile.read(smss));
	}

	@Test
	void updateMakesSeveralChangesInOneWrite() throws IOException {
		Path smss = write("ENGINE\tengine-1\nENGINE_ALIAS\tSales\nOWL\told.owl\n");

		assertTrue(SmssFile.update(smss, text -> {
			text.set("ENGINE_ALIAS", "Revenue");
			text.remove("OWL");
			text.set("URL", "jdbc:h2:mem:revenue");
		}));

		assertEquals("ENGINE\tengine-1\nENGINE_ALIAS\tRevenue\nURL\tjdbc:h2:mem:revenue\n", SmssFile.read(smss));
	}

	@Test
	void aValueReadsBackExactlyAndAddsNoKey() throws IOException {
		Path smss = write("ENGINE\tengine-1\nENGINE_DISPLAY_NAME\tSales\nCONNECTION_URL\tjdbc:h2:mem:sales\n");
		// A name that tries to end its line and set the connection of its own
		String displayName = "Caf\u00e9 \u65e5\u672c \\ Sales\nCONNECTION_URL\tjdbc:h2:mem:other";

		SmssFile.update(smss, "ENGINE_DISPLAY_NAME", displayName);

		Properties read = Utility.loadProperties(smss.toFile());
		assertEquals(displayName, read.getProperty("ENGINE_DISPLAY_NAME"));
		assertEquals("jdbc:h2:mem:sales", read.getProperty("CONNECTION_URL"));
		assertEquals(3, read.size());
	}

	@Test
	void theLinesAChangeDoesNotTouchKeepTheirBytes() throws IOException {
		// A comment, an escape, a value on two lines and a blank line
		String otherLines = "# Caf\u00e9 \u65e5\u672c \uD83D\uDE00\r\n"
				+ "NAME = Caf\\u00e9 \u65e5\u672c \\\r\n  \u00fc\r\n\r\n";
		Path smss = this.folder.resolve("engine.smss");
		Files.write(smss, (otherLines + "OWL\told.owl\n").getBytes(StandardCharsets.UTF_8));

		SmssFile.update(smss, "OWL", "Sales.owl");

		assertArrayEquals((otherLines + "OWL\tSales.owl\n").getBytes(StandardCharsets.UTF_8), Files.readAllBytes(smss));
	}

	@Test
	void aLatin1FileKeepsItsTextAndIsSavedAsUtf8() throws IOException {
		Path smss = this.folder.resolve("engine.smss");
		byte[] latin1 = "# K\u00f6ln\nNAME\tCaf\u00e9\nOWL\told.owl\n".getBytes(StandardCharsets.ISO_8859_1);
		Files.write(smss, latin1);
		assertEquals("Caf\u00e9", Utility.loadProperties(smss.toFile()).getProperty("NAME"));

		// Nothing to change, so the file is left alone
		assertFalse(SmssFile.update(smss, "OWL", "old.owl"));
		assertArrayEquals(latin1, Files.readAllBytes(smss));

		assertTrue(SmssFile.update(smss, "OWL", "Sales.owl"));
		assertEquals("# K\u00f6ln\nNAME\tCaf\u00e9\nOWL\tSales.owl\n", Files.readString(smss, StandardCharsets.UTF_8));
		assertEquals("Caf\u00e9", Utility.loadProperties(smss.toFile()).getProperty("NAME"));
	}

	@Test
	void aWholeTextReadsBackAsItWasTyped() throws IOException {
		Path smss = write("NAME\told\n");

		assertTrue(SmssFile.write(smss, "NAME\tCaf\u00e9 \u65e5\u672c\n"));

		assertEquals("Caf\u00e9 \u65e5\u672c", Utility.loadProperties(smss.toFile()).getProperty("NAME"));
		assertEquals("NAME\tCaf\u00e9 \u65e5\u672c\n", Files.readString(smss, StandardCharsets.UTF_8));
	}

	@Test
	void theBytesFromBeforeASaveCanBePutBack() throws IOException {
		Path smss = this.folder.resolve("engine.smss");
		byte[] latin1 = "NAME\tCaf\u00e9\n".getBytes(StandardCharsets.ISO_8859_1);
		Files.write(smss, latin1);
		SmssFile.write(smss, "NAME\tnew\n");

		assertTrue(SmssFile.write(smss, latin1));

		assertArrayEquals(latin1, Files.readAllBytes(smss));
	}

	@Test
	void aFileThatAlreadySaysSoIsNotWritten() throws IOException {
		Path smss = write("ENGINE\tengine-1\nOWL\tSales.owl\n");
		Object fileBefore = Files.readAttributes(smss, "lastModifiedTime,fileKey");

		assertFalse(SmssFile.update(smss, "OWL", "Sales.owl"));
		assertFalse(SmssFile.update(smss, text -> text.remove("URL")));
		assertFalse(SmssFile.write(smss, "ENGINE\tengine-1\nOWL\tSales.owl\n"));
		assertFalse(SmssFile.write(smss, Files.readAllBytes(smss)));

		assertEquals(fileBefore, Files.readAttributes(smss, "lastModifiedTime,fileKey"));
	}

	@Test
	void aFileThatIsNotThereIsReportedAndNotMade() {
		Path missing = this.folder.resolve("missing.smss");

		assertThrows(IOException.class, () -> SmssFile.update(missing, "OWL", "Sales.owl"));
		assertThrows(IOException.class, () -> SmssFile.write(missing, "OWL\tSales.owl\n"));
		assertFalse(Files.exists(missing));
	}

	@Test
	void aWriteLeavesOnlyTheFileInItsFolder() throws IOException {
		Path smss = write("OWL\told.owl\n");

		SmssFile.update(smss, "OWL", "Sales.owl");

		try (Stream<Path> files = Files.list(this.folder)) {
			assertEquals(List.of(smss), files.toList());
		}
	}

	@Test
	void theFileKeepsItsPermissions() throws IOException {
		Path smss = write("OWL\told.owl\n");
		assumeTrue(hasPosixPermissions(smss));
		Set<PosixFilePermission> ownerWriteGroupRead = PosixFilePermissions.fromString("rw-r-----");
		Files.setPosixFilePermissions(smss, ownerWriteGroupRead);

		SmssFile.update(smss, "OWL", "Sales.owl");

		assertEquals(ownerWriteGroupRead, Files.getPosixFilePermissions(smss));
	}

	@Test
	void aSymbolicLinkStaysALinkToTheChangedFile() throws IOException {
		Path smss = write("OWL\told.owl\n");
		assumeTrue(hasPosixPermissions(smss));
		Path link = Files.createSymbolicLink(this.folder.resolve("link.smss"), smss);

		SmssFile.update(link, "OWL", "Sales.owl");

		assertTrue(Files.isSymbolicLink(link));
		assertEquals("OWL\tSales.owl\n", SmssFile.read(smss));
	}

	@Test
	void aWriteThatFailsLeavesTheFileAsItWas() throws IOException {
		Path smss = write("OWL\told.owl\n");
		assumeTrue(hasPosixPermissions(smss));
		// A folder that takes no new files stops the replacement
		Files.setPosixFilePermissions(this.folder, PosixFilePermissions.fromString("r-x------"));
		try {
			// A user that ignores permissions, such as root, can still write there
			assumeTrue(!Files.isWritable(this.folder));

			assertThrows(IOException.class, () -> SmssFile.update(smss, "OWL", "Sales.owl"));
			assertEquals("OWL\told.owl\n", SmssFile.read(smss));
		} finally {
			Files.setPosixFilePermissions(this.folder, PosixFilePermissions.fromString("rwx------"));
		}
	}

	private Path write(String content) throws IOException {
		return Files.writeString(this.folder.resolve("engine.smss"), content);
	}

	private static boolean hasPosixPermissions(Path file) {
		return file.getFileSystem().supportedFileAttributeViews().contains("posix");
	}
}
