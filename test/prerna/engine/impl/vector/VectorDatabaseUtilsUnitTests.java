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
package prerna.engine.impl.vector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertLinesMatch;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.SemossUnitTest;

public class VectorDatabaseUtilsUnitTests extends SemossUnitTest {
	public static final String SOURCE = "Source";
	public static final String MODALITY = "Modality";
	public static final String DIVIDER = "Divider";
	public static final String PART = "Part";
	public static final String TOKENS = "Tokens";
	public static final String CONTENT = "Content";

	final private String source = "source";
	final private String modality = "modality";
	final private String divider = "divider";
	final private String part = "part";
	final private int tokens = 10;
	final private String content = "content";

	@Test
	void aCallThatNamesNoIndexClassUsesTheDefault() {
		assertEquals("default", VectorDatabaseUtils.getIndexClass(null, "default"));
		assertEquals("default", VectorDatabaseUtils.getIndexClass(Map.of(), "default"));
		assertEquals("default", VectorDatabaseUtils.getIndexClass(Map.of("indexClass", " "), "default"));
		assertEquals(List.of("default"), VectorDatabaseUtils.getIndexClasses(Map.of(), "default"));
		assertEquals(List.of("default"),
				VectorDatabaseUtils.getIndexClasses(Map.of("indexClass", List.of()), "default"));
	}

	@Test
	void anIndexClassIsReadAsItWasSent() {
		assertEquals("Q1 reports", VectorDatabaseUtils.getIndexClass(Map.of("indexClass", "Q1 reports"), "default"));
		assertEquals(List.of("one"), VectorDatabaseUtils.getIndexClasses(Map.of("indexClass", "one"), "default"));
		assertEquals(List.of("one", "two"),
				VectorDatabaseUtils.getIndexClasses(Map.of("indexClass", List.of("one", "two")), "default"));
	}

	@Test
	void anEmptyDefaultMeansTheSchemaFolderItself() {
		assertEquals("", VectorDatabaseUtils.getIndexClass(Map.of(), ""));
		assertEquals(List.of(""), VectorDatabaseUtils.getIndexClasses(Map.of(), ""));
		assertEquals("one", VectorDatabaseUtils.getIndexClass(Map.of("indexClass", "one"), ""));
	}

	@ParameterizedTest
	@ValueSource(strings = { "..", ".", "../other", "..\\other", "sub/folder", "/etc" })
	void anIndexClassThatIsNotOneFolderNameIsRefused(String indexClass) {
		assertThrows(IllegalArgumentException.class,
				() -> VectorDatabaseUtils.getIndexClass(Map.of("indexClass", indexClass), "default"));
		assertThrows(IllegalArgumentException.class, () -> VectorDatabaseUtils.getIndexClass(Map.of(), indexClass));
		assertThrows(IllegalArgumentException.class,
				() -> VectorDatabaseUtils.getIndexClasses(Map.of("indexClass", List.of("one", indexClass)), "default"));
	}

	@Test
	void anIndexClassThatIsNotTextIsRefused() {
		assertThrows(IllegalArgumentException.class,
				() -> VectorDatabaseUtils.getIndexClass(Map.of("indexClass", List.of("one")), "default"));
		assertThrows(IllegalArgumentException.class,
				() -> VectorDatabaseUtils.getIndexClasses(Map.of("indexClass", 1), "default"));
	}

	@Test
	void testConvertFilesToCSV() throws Exception {
		String mainDir = tempDir.toString();
		Path mainDirPath = Paths.get(mainDir);
		String fileName = "newFile1.txt";
		Path newFilePath = mainDirPath.resolve(fileName);
		Files.createFile(newFilePath);
		String titleStr = String.join(",", Arrays.asList(SOURCE, MODALITY, DIVIDER, PART, CONTENT));
		String contentStr = String.join(",", Arrays.asList(source, modality, divider, part, content));
		List<String> lines = Arrays.asList(titleStr, contentStr);
		Files.write(newFilePath, lines);
		File newFile = newFilePath.toFile();
		assertLinesMatch(lines, Files.readAllLines(newFilePath));

		String processedFileName = "processedFile.csv";
		Path processedFilePath = mainDirPath.resolve(processedFileName);

		int rowsWritten = VectorDatabaseUtils.convertFilesToCSV(processedFilePath.toString(), newFile);

		assertTrue(Files.exists(processedFilePath));
		String updatedContentStr = String.join("\",\"",
				Arrays.asList(fileName, "text", "1", "0", titleStr + " " + contentStr));
		updatedContentStr = "\"" + updatedContentStr + "\"";
		lines = Arrays.asList(titleStr, updatedContentStr);
		assertLinesMatch(lines, Files.readAllLines(processedFilePath));
		assertEquals(1, rowsWritten);
	}

	@Test
	void theTextOfAMarkdownFileKeepsItsLineBreaks() throws Exception {
		for (String name : List.of("guide.md", "guide.markdown")) {
			Path file = Files.writeString(tempDir.resolve(name), "# Title\r\n\r\nsome text\n");
			Path extracted = tempDir.resolve(name + ".csv");
			Files.deleteIfExists(extracted);

			int rows = VectorDatabaseUtils.convertFilesToCSV(extracted.toString(), file.toFile());

			assertEquals(1, rows);
			assertEquals("Source,Modality,Divider,Part,Content\r\n\"" + name
					+ "\",\"text\",\"1\",\"0\",\"# Title\n\nsome text\"\r\n", Files.readString(extracted));
		}
	}

	@Test
	void aChunkingStrategyThatDoesNotExistIsReadAsTheDefault() {
		assertEquals("ALL", VectorDatabaseUtils.readChunkingStrategy(null, "id"));
		assertEquals("ALL", VectorDatabaseUtils.readChunkingStrategy(" ", "id"));
		assertEquals("ALL", VectorDatabaseUtils.readChunkingStrategy("BY_CHAPTER", "id"));
		assertEquals("PAGE_BY_PAGE", VectorDatabaseUtils.readChunkingStrategy("Page_by_page", "id"));
	}
}
