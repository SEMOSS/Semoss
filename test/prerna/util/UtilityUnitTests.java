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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Properties;
import java.util.TimeZone;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests the path, name, text and date methods of {@link Utility}.
 */
class UtilityUnitTests {

	@TempDir
	Path tempDir;

	private Path folder;

	/**
	 * Creates a folder with a file and an empty folder in it, and a file next to it
	 * that a path in the folder must not reach.
	 */
	@BeforeEach
	void createTheFolderAndAFileOutsideIt() throws IOException {
		this.folder = Files.createDirectories(this.tempDir.resolve("insight"));
		Files.createDirectories(this.folder.resolve("sub"));
		Files.writeString(this.folder.resolve("audio.mp3"), "audio");
		Files.writeString(this.tempDir.resolve("outside.txt"), "secret");
	}

	/** Gives the folder as text, for the methods that take a path as text. */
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
	void aPropertiesFileIsReadWithItsEscapesAndWithoutTheSpacesAroundAValue() throws IOException {
		Path file = this.tempDir.resolve("engine.smss");
		Files.writeString(file, "FOLDER\t C:\\\\data  \nNAME\tCaf\\u00e9\n");

		Properties read = Utility.loadProperties(file.toFile());

		assertEquals("C:\\data", read.getProperty("FOLDER"));
		assertEquals("Caf\u00e9", read.getProperty("NAME"));
	}

	@Test
	void aPropertiesFileIsReadInTheEncodingItWasSavedIn() throws IOException {
		Path file = this.tempDir.resolve("engine.smss");
		for (Charset savedAs : List.of(StandardCharsets.UTF_8, StandardCharsets.ISO_8859_1)) {
			Files.write(file, "NAME\tCaf\u00e9\n".getBytes(savedAs));

			assertEquals("Caf\u00e9", Utility.loadProperties(file.toFile()).getProperty("NAME"));
			assertEquals("Caf\u00e9", Utility.loadProperties(file.toString()).getProperty("NAME"));
		}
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

	/** Links out of the folder, to a folder and to a file that does not exist. */
	private void linkOutOfTheFolder() throws IOException {
		Files.createDirectories(this.tempDir.resolve("insight-other"));
		Files.createSymbolicLink(this.folder.resolve("linked"), this.tempDir.resolve("insight-other"));
		Files.createSymbolicLink(this.folder.resolve("broken.txt"), this.tempDir.resolve("new.txt"));
	}

	@ParameterizedTest
	@CsvSource({ "audio.mp3, audio.mp3", "new/q1.txt, new/q1.txt", "new\\q1.txt, new/q1.txt", "sub/../q1.txt, q1.txt" })
	void aPathInsideTheFolderIsResolved(String relative, String resolved) throws IOException {
		Path expected = this.folder.toRealPath().resolve(resolved);

		assertEquals(expected, Utility.resolveWithin(this.folder, relative));
		assertEquals(expected.toString(), Utility.pathWithin(folderPath(), relative, "file"));
	}

	@ParameterizedTest
	@NullSource
	@ValueSource(strings = { "", " ", ".", "sub/..", "../outside.txt", "..\\outside.txt", "sub/../../outside.txt",
			"../insight-other/q1.txt", "/q1.txt", "linked/q1.txt", "broken.txt" })
	void aPathThatIsNotInsideTheFolderIsRefused(String relative) throws IOException {
		linkOutOfTheFolder();

		assertThrows(IllegalArgumentException.class, () -> Utility.resolveWithin(this.folder, relative));
		assertThrows(IllegalArgumentException.class, () -> Utility.pathWithin(folderPath(), relative, "file"));
	}

	@Test
	void textThatIsNotAPathIsRefusedLikeAPathOutOfTheFolder() {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> Utility.resolveWithin(this.folder, "q1\u0000.txt"));

		assertEquals("Not a path inside the folder: q1\u0000.txt", refused.getMessage());
	}

	@ParameterizedTest
	@CsvSource({ "sub/q1.txt, sub/q1.txt", "/sub/q1.txt, sub/q1.txt", "\\sub\\q1.txt, sub/q1.txt",
			"sub/../q1.txt, q1.txt", "' q1.txt ', q1.txt", "sub, sub" })
	void aLeadingSlashIsTheRootOfTheFolder(String path, String found) {
		assertEquals(this.folder.resolve(found).toFile(), Utility.fileInFolder(folderPath(), path));
	}

	@ParameterizedTest
	@NullSource
	@ValueSource(strings = { "", " ", "/", "sub/.." })
	void aPathThatNamesNothingIsTheFolderItself(String path) {
		assertEquals(this.folder.toFile(), Utility.fileInFolder(folderPath(), path));
	}

	@ParameterizedTest
	// the last two hold full-width dots and a full-width slash, which tidying turns
	// into plain ones
	@ValueSource(strings = { "../outside.txt", "/../outside.txt", "..\\outside.txt", "sub/../../outside.txt", "linked",
			"linked/q1.txt", "broken.txt", "\uFF0E\uFF0E/outside.txt", "sub/..\uFF0F../outside.txt" })
	void aFileOutsideTheFolderIsRefused(String path) throws IOException {
		linkOutOfTheFolder();

		assertThrows(IllegalArgumentException.class, () -> Utility.fileInFolder(folderPath(), path));
	}

	@Test
	void aFileIsNamedBelowTheFolderAsItWasGiven() throws IOException {
		Path mounted = Files.createSymbolicLink(this.tempDir.resolve("mounted"), this.folder);

		assertEquals(mounted.resolve("audio.mp3").toFile(), Utility.fileInFolder(mounted.toString(), "audio.mp3"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "audio.mp3", "sub", "sub/new.txt", "copy.mp3" })
	void aFullPathBelowTheFolderIsInIt(String path) throws IOException {
		Files.createSymbolicLink(this.folder.resolve("copy.mp3"), this.folder.resolve("audio.mp3"));

		assertTrue(Utility.isFullPathInFolder(folderPath(), folderPath() + "/" + path));
	}

	@ParameterizedTest
	// the last four would be tidied into the path of another file
	@ValueSource(strings = { "", "/", "/../outside.txt", "-other/audio.mp3", "/linked", "/linked/q1.txt", "/broken.txt",
			"/sub/../audio.mp3", "/audio.mp3 ", "/sub\\audio.mp3", "/sub/\uFF0E\uFF0E/audio.mp3" })
	void aFullPathThatOpensAnythingElseIsNotInTheFolder(String path) throws IOException {
		linkOutOfTheFolder();

		assertFalse(Utility.isFullPathInFolder(folderPath(), folderPath() + path));
	}

	@ParameterizedTest
	@ValueSource(strings = { "audio.mp3", "~/audio.mp3", "/audio.mp3", "q1\u0000.txt" })
	void aPathThatIsNotAFullOneBelowTheFolderIsNotInIt(String path) {
		assertFalse(Utility.isFullPathInFolder(folderPath(), path));
	}

	@Test
	void onlyALinkThatLeadsOutOfTheFolderIsLeftOut() throws IOException {
		linkOutOfTheFolder();
		Path inside = Files.createSymbolicLink(this.folder.resolve("copy.mp3"), this.folder.resolve("audio.mp3"));

		assertTrue(Utility.isLinkOutOfFolder(this.folder, this.folder.resolve("linked")));
		assertTrue(Utility.isLinkOutOfFolder(this.folder, this.folder.resolve("broken.txt")));
		assertFalse(Utility.isLinkOutOfFolder(this.folder, inside));
		assertFalse(Utility.isLinkOutOfFolder(this.folder, this.folder.resolve("audio.mp3")));
		assertFalse(Utility.isLinkOutOfFolder(this.folder, this.folder.resolve("sub")));
	}

	@ParameterizedTest
	@CsvSource({ "https://example.com/a, true", "' HTTP://localhost:9090/ ', true", "file:///etc/hosts, false",
			"view-source:http://example.com, false", "/etc/hosts, false", "httpfile:///etc/hosts, false", ", false" })
	void onlyHttpAndHttpsAreWebAddresses(String address, boolean web) {
		assertEquals(web, Utility.isWebAddress(address));
	}

	@Test
	void theFolderOfAPathMayNotExistYet() throws IOException {
		Path missing = this.tempDir.resolve("missing/folder");
		Path expected = this.tempDir.toRealPath().resolve("missing/folder/q1.txt");

		assertEquals(expected, Utility.resolveWithin(missing, "q1.txt"));
		assertEquals(expected.toString(), Utility.pathWithin(missing.toString(), "q1.txt", "file"));
	}

	@ParameterizedTest
	// full-width brackets, and an accent that is stored as its own character
	@ValueSource(strings = { "report\uFF081\uFF09.txt", "re\u0301sume\u0301.txt" })
	void onlyAPlainPathMayNotHoldCharactersThatNormalizingChanges(String name) throws IOException {
		assertThrows(IllegalArgumentException.class, () -> Utility.pathWithin(folderPath(), name, "file"));

		assumeTrue(canNameAFile(name), "The locale of this system has no such characters for a file name");
		assertEquals(this.folder.toRealPath().resolve(name), Utility.resolveWithin(this.folder, name));
	}

	/**
	 * Tells whether this system can use a name for a file. The locale decides which
	 * characters a path can hold, and a container often has no UTF-8 locale.
	 */
	private static boolean canNameAFile(String name) {
		try {
			Path.of(name);
			return true;
		} catch (InvalidPathException e) {
			return false;
		}
	}

	@ParameterizedTest
	@CsvSource(nullValues = "none", value = { "q1.txt, q1.txt", "' q1.txt ', q1.txt", "reports/q1.txt, q1.txt",
			"..\\..\\q1.txt, q1.txt", "/etc/q1.txt, q1.txt", "reports/, none", "reports/.., none", "., none",
			"'', none", "' ', none", "none, none" })
	void aNameIsReducedToItsLastPart(String fileName, String baseName) {
		assertEquals(baseName, Utility.baseName(fileName));
	}

	@ParameterizedTest
	@CsvSource(nullValues = "none", value = { "2020-01-05, 2020-01-05", "2020/1/5, 2020-01-05",
			"2020-01-05 10:11:12.0, 2020-01-05", "1/2/2020, 2020-01-02", "01/02/2020, 2020-01-02",
			"13/02/2020, 2020-02-13", "02/13/2020, 2020-02-13", "15-01-2020, 2020-01-15", "'Jan 5, 2020', 2020-01-05",
			"'Jan_05,_2020', 2020-01-05", "05 Jan 2020, 2020-01-05", "2020-13-45, none", "2020-01-05 junk, none",
			"junk, none", "'', none", "none, none" })
	void aDateIsWrittenWithTheYearFirst(String input, String expected) {
		assertEquals(expected, Utility.getDate(input));
	}

	@ParameterizedTest
	@CsvSource({ "-1, 0 B", "0, 0 B", "1, 1 B", "1023, '1,023 B'", "1024, 1 KB", "1536, 1.5 KB", "1048576, 1 MB",
			"1073741824, 1 GB", "1099511627776, 1 TB", "1125899906842624, 1 PB", "9223372036854775807, 8 EB" })
	void everyFileSizeHasAUnit(long size, String readable) {
		assertEquals(readable, Utility.getReadableFileSize(size));
	}

	@ParameterizedTest
	@CsvSource({ "/files/movies_2020_01_02_03_04_05_0006.csv, movies.csv", "a_2020_01_02_03_04_05_0006.csv, a.csv",
			"PastedData2020_01_02_03_04_05_0006.csv, PastedData.csv", "movies.csv, movies.csv",
			"movies.csv.csv, movies.csv.csv", "movies_2020.csv, movies_2020.csv", "movies, movies",
			"2020_01_02_03_04_05_0006.csv, 2020_01_02_03_04_05_0006.csv" })
	void theTimeAddedToAnUploadedFileIsLeftOut(String location, String original) {
		assertEquals(original, Utility.getOriginalFileName(location));
	}

	@ParameterizedTest
	@CsvSource(nullValues = "none", value = { "none, cmd", "' ', cmd", "cmd, cmd", "CMD, cmd", "PowerShell, powershell",
			"bash, cmd" })
	void theTerminalIsAlwaysOneThatWindowsHas(String setting, String terminal) {
		try (MockedDIHelper settings = MockedDIHelper.start().withProperty(Constants.TERMINAL_MODE, setting)) {
			assertEquals(terminal, Utility.getDefaultTerminalMode());
		}
	}

	@Test
	void aResponseValueCannotStartALineOfItsOwn() {
		assertEquals("a_b_c_d_e_f_g_h_&lt;b&gt;", Utility.cleanHttpResponse("a\nb\rc\td%0ae%0Af%0dg%0Dh%09<b>"));
		assertEquals("50%25", Utility.cleanHttpResponse("50%25"));
		assertNull(Utility.cleanHttpResponse(null));
	}

	@Test
	void aTimeOnTheServerIsConvertedToUtc() {
		TimeZone serverZone = TimeZone.getDefault();
		try {
			TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));

			assertEquals(LocalDateTime.parse("2020-01-02T01:30:00"),
					Utility.getLocalDateTimeUTC(LocalDateTime.parse("2020-01-01T20:30:00")));
		} finally {
			TimeZone.setDefault(serverZone);
		}
	}
}
