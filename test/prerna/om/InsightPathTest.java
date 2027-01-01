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
package prerna.om;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests how {@link Insight} turns a path that starts with the insight folder
 * token into a path on disk, and which exported files it hands out.
 */
class InsightPathTest {

	@TempDir
	Path directory;

	@Test
	void expandsOnlyLeadingTokenAndPreservesSpecialCharacters() {
		Insight insight = insightWithFolder("C:\\data\\$1\\insight");
		for (String suffix : new String[] { "", "/file.csv", "\\file.csv", "/INSIGHT_FOLDER/file.csv", "_suffix" }) {
			assertEquals("C:\\data\\$1\\insight" + suffix,
					insight.getAbsoluteInsightFolderPath("INSIGHT_FOLDER" + suffix));
		}
	}

	@Test
	void preservesExistingPaths() throws Exception {
		Path file = Files.createFile(directory.resolve("existing.csv"));
		assertEquals(file.toString(),
				insightWithFolder(directory.toString()).getAbsoluteInsightFolderPath(file.toString()));
	}

	@Test
	void prefixesRelativePathsWithoutExpandingEmbeddedToken() {
		String relative = "missing-" + directory.getFileName() + "/INSIGHT_FOLDER/file.csv";
		assertEquals(directory + File.separator + relative,
				insightWithFolder(directory.toString()).getAbsoluteInsightFolderPath(relative));
	}

	@Test
	void findsTheFileThatWasExported() throws Exception {
		Path folder = Files.createDirectories(directory.resolve("insight/reports"));
		Path inside = Files.writeString(folder.resolve("sales.csv"), "rows");
		Path elsewhere = Files.writeString(directory.resolve("project.zip"), "zip");
		Insight insight = insightWithFolder(directory.resolve("insight").toString());

		for (Path exported : new Path[] { inside, elsewhere }) {
			assertEquals(exported.toString(), insight.getInsightFileLocation(insightFile(exported)));
		}
	}

	@Test
	void refusesAnExportThatWasReplacedWithALink() throws Exception {
		Path insightFolder = Files.createDirectories(directory.resolve("insight"));
		Path server = Files.createDirectories(directory.resolve("server"));
		Path secret = Files.writeString(server.resolve("sales.csv"), "secret");
		Path replacedFile = Files.createSymbolicLink(insightFolder.resolve("sales.csv"), secret);
		Path replacedFolder = Files.createSymbolicLink(insightFolder.resolve("reports"), server);
		Path elsewhere = Files.createSymbolicLink(directory.resolve("project.zip"), secret);
		Insight insight = insightWithFolder(insightFolder.toString());

		for (Path exported : new Path[] { replacedFile, replacedFolder.resolve("sales.csv"), elsewhere }) {
			InsightFile file = insightFile(exported);
			assertThrows(IllegalArgumentException.class, () -> insight.getInsightFileLocation(file),
					exported.toString());
		}
	}

	private static InsightFile insightFile(Path path) {
		InsightFile file = new InsightFile();
		file.setFilePath(path.toString());
		return file;
	}

	private static Insight insightWithFolder(String folder) {
		Insight insight = mock(Insight.class, CALLS_REAL_METHODS);
		doReturn(folder).when(insight).getInsightFolder();
		return insight;
	}
}
