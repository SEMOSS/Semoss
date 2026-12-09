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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Properties;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class UtilityUnitTests {

	@TempDir
	Path tempDir;

	private Path folder;

	@BeforeEach
	void createTheFolderAndAFileOutsideIt() throws IOException {
		this.folder = Files.createDirectories(this.tempDir.resolve("insight"));
		Files.createDirectories(this.folder.resolve("sub"));
		Files.writeString(this.folder.resolve("audio.mp3"), "audio");
		Files.writeString(this.tempDir.resolve("outside.txt"), "secret");
	}

	private String folderPath() {
		return this.folder.toString();
	}

	@Test
	void resolvesAFileInsideTheFolderToItsRealLocation() throws IOException {
		Path expected = this.folder.resolve("audio.mp3").toRealPath();

		for (String relativePath : new String[] { "audio.mp3", "./audio.mp3", "sub/../audio.mp3" }) {
			assertEquals(expected, Utility.resolveContainedFile(folderPath(), relativePath), relativePath);
		}
	}

	@Test
	void followsALinkThatStaysInsideTheFolder() throws IOException {
		Files.createSymbolicLink(this.folder.resolve("sub/copy.mp3"), this.folder.resolve("audio.mp3"));

		assertEquals(this.folder.resolve("audio.mp3").toRealPath(),
				Utility.resolveContainedFile(folderPath(), "sub/copy.mp3"));
	}

	@Test
	void resolvesAFileInsideAFolderThatIsALink() throws IOException {
		Path link = Files.createSymbolicLink(this.tempDir.resolve("linked"), this.folder);

		assertEquals(this.folder.resolve("audio.mp3").toRealPath(),
				Utility.resolveContainedFile(link.toString(), "audio.mp3"));
	}

	@Test
	void refusesABlankFolderOrFilePath() {
		assertEquals("The folder must not be blank",
				assertThrows(IllegalArgumentException.class, () -> Utility.resolveContainedFile(" ", "audio.mp3"))
						.getMessage());
		for (String relativePath : new String[] { null, "", " " }) {
			assertEquals("The file path must not be blank", assertThrows(IllegalArgumentException.class,
					() -> Utility.resolveContainedFile(folderPath(), relativePath)).getMessage());
		}
	}

	@Test
	void refusesAnAbsolutePathEvenInsideTheFolder() {
		String absolute = this.folder.resolve("audio.mp3").toAbsolutePath().toString();

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> Utility.resolveContainedFile(folderPath(), absolute));
		assertEquals("The file path " + absolute + " must be relative to its folder", e.getMessage());
	}

	@Test
	void refusesAPathThatClimbsOutOfTheFolder() {
		for (String relativePath : new String[] { "../outside.txt", "sub/../../outside.txt", "../missing.txt" }) {
			IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
					() -> Utility.resolveContainedFile(folderPath(), relativePath));
			assertEquals("The file path " + relativePath + " is outside its folder", e.getMessage());
		}
	}

	@Test
	void refusesALinkThatLeadsOutOfTheFolder() throws IOException {
		Files.createSymbolicLink(this.folder.resolve("link.mp3"), this.tempDir.resolve("outside.txt"));

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> Utility.resolveContainedFile(folderPath(), "link.mp3"));
		assertEquals("The file path link.mp3 links outside its folder", e.getMessage());
	}

	@Test
	void refusesAFolder() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> Utility.resolveContainedFile(folderPath(), "sub"));
		assertEquals("The file path sub is not a file", e.getMessage());
	}

	@Test
	void reportsAMissingFileOrFolder() {
		assertThrows(NoSuchFileException.class, () -> Utility.resolveContainedFile(folderPath(), "missing.mp3"));
		assertThrows(NoSuchFileException.class,
				() -> Utility.resolveContainedFile(this.tempDir.resolve("gone").toString(), "audio.mp3"));
	}

	@Test
	void anEscapedPropertyValueReadsBackExactly() throws IOException {
		// line breaks, a tab, a backslash before a placeholder, a backspace, an
		// accented letter and an emoji
		String value = "First line\nSecond line with \\${PLACEHOLDER}\tand\r\f\b caf\u00e9 \uD83D\uDE00 end";
		Path file = this.tempDir.resolve("escaped.smss");
		Files.writeString(file, "PROPERTY\t" + Utility.escapePropertyValue(value) + "\nNEXT\tnext\n");

		Properties read = Utility.loadProperties(file.toFile());

		assertEquals(value, read.getProperty("PROPERTY"));
		assertEquals("next", read.getProperty("NEXT"));
		assertEquals(2, read.size());
	}

	@Test
	void anEscapedPropertyValueIsPrintableAsciiOnOneLine() {
		String escaped = Utility.escapePropertyValue("token\nCONNECTION_URL\tjdbc:h2:mem:other\u0000caf\u00e9");

		assertTrue(escaped.chars().allMatch(character -> character >= 0x20 && character <= 0x7e), escaped);
	}

	@Test
	void aPlainPropertyValueIsWrittenAsItIs() {
		String value = "https://mcp.example.com/mcp?user=a:b#top \"quoted\" 'single' !";

		assertEquals(value, Utility.escapePropertyValue(value));
	}

	@Test
	void aNullPropertyValueIsWrittenEmpty() {
		assertEquals("", Utility.escapePropertyValue(null));
	}

	@Test
	void textBecomesANameWithoutTheCharactersANameCannotHold() {
		assertEquals("Sales 2024 v2", Utility.toValidName("Sales (2024).v2"));
		assertEquals("Sales Data", Utility.toValidName("2024 Sales/Data"));
		assertEquals("my_db-v2", Utility.toValidName("my_db-v2"));
		assertEquals("Caf", Utility.toValidName("Caf\u00e9"));
	}

	@Test
	void everyNameMadeFromTextIsAValidName() {
		for (String text : new String[] { "Sales (2024).v2", "  ..Sales  ", "-_9 Sales", "a/b\\c", "x\ny" }) {
			String name = Utility.toValidName(text);
			assertTrue(Utility.validateName(name), text + " became " + name);
		}
	}

	@Test
	void aCloneIsNamedAfterItsSourceWithoutTheCharactersANameCannotHold() {
		assertEquals("Sales 2024 v2 Copy", Utility.defaultCloneName("Sales (2024).v2"));
		assertEquals("Sales Data Copy", Utility.defaultCloneName("2024 Sales/Data"));
	}

	@Test
	void aCloneOfASourceWithNoLetterIsNamedCopy() {
		assertEquals("Copy", Utility.defaultCloneName(null));
		assertEquals("Copy", Utility.defaultCloneName("2024 (1)"));
		assertTrue(Utility.validateName(Utility.defaultCloneName("2024 (1)")));
	}

	@Test
	void textWithNoLetterBecomesAnEmptyName() {
		assertEquals("", Utility.toValidName(null));
		assertEquals("", Utility.toValidName("2024 (1)"));
		assertEquals("", Utility.toValidName("\u65e5\u672c"));
	}

	@Test
	void textWrittenAsItIsKeepsEveryPercentSignAndPlus() {
		String query = "Query(\"select * from t where c like '%F23r2%' and d = 'a+b'\");";
		assertEquals(query, Utility.decodeURIComponentWhenEncoded(query));
		assertEquals("50% off", Utility.decodeURIComponentWhenEncoded("50% off"));
		assertEquals("{\"a\":\"%41\"}", Utility.decodeURIComponentWhenEncoded("{\"a\":\"%41\"}"));
		String presignedUrl = "https://bucket.example.com/a%20b.png?X-Amz-Signature=ab%2Fcd%2Bef";
		assertEquals(presignedUrl, Utility.decodeURIComponentWhenEncoded(presignedUrl));
		assertNull(Utility.decodeURIComponentWhenEncoded(null));
		assertEquals("", Utility.decodeURIComponentWhenEncoded(""));
	}

	@Test
	void textThatIsEntirelyUriEncodedIsDecoded() {
		String query = "Query(\"select * from t where c like '%F23r2%' and d = 'a+b'\");";
		assertEquals(query, Utility.decodeURIComponentWhenEncoded(
				"Query(%22select%20*%20from%20t%20where%20c%20like%20'%25F23r2%25'%20and%20d%20%3D%20'a%2Bb'%22)%3B"));
		assertEquals(query, Utility.decodeURIComponentWhenEncoded(Utility.encodeURIComponent(query)));
		assertEquals("caf\u00e9 = 1", Utility.decodeURIComponentWhenEncoded("caf%C3%A9%20%3D%201"));
		assertEquals("https://example.com/a b.png",
				Utility.decodeURIComponentWhenEncoded("https%3A%2F%2Fexample.com%2Fa%20b.png"));
	}

	@Test
	void textThatOnlyLooksEncodedIsKept() {
		// a byte that is not UTF-8, or a percent sign without two hex digits
		assertEquals("Run%F2()", Utility.decodeURIComponentWhenEncoded("Run%F2()"));
		assertEquals("Run%2()", Utility.decodeURIComponentWhenEncoded("Run%2()"));
		assertEquals("Run%", Utility.decodeURIComponentWhenEncoded("Run%"));
		// a plus sign is not something encodeURIComponent writes
		assertEquals("a+b%20c", Utility.decodeURIComponentWhenEncoded("a+b%20c"));
	}
}
