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
package prerna.logging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SearchAppLogsReactorTest {

	@TempDir
	Path tempDir;

	@Test
	void searchesNewestFirstAndStopsAfterPage() throws Exception {
		File active = write("app.log", "[INFO ] newest\n[ERROR] latest error\n");
		File rotated = write("app.log.1", "[WARN ] oldest\n[INFO ] older\n");

		SearchAppLogsReactor.SearchResult result = SearchAppLogsReactor.searchFiles(
				List.of(active, rotated), "", Set.of(), 0, 2);

		assertEquals(List.of("[ERROR] latest error", "[INFO ] newest"), result.lines());
		assertTrue(result.hasMore());
	}

	@Test
	void appliesOffsetTextAndLevelFilters() throws Exception {
		File active = write("app.log",
				"[ERROR] timeout old\n[INFO ] healthy\n[ERROR] timeout new\n[WARN ] timeout warning\n");

		SearchAppLogsReactor.SearchResult result = SearchAppLogsReactor.searchFiles(
				List.of(active), "timeout", Set.of("ERROR"), 1, 5);

		assertEquals(List.of("[ERROR] timeout old"), result.lines());
		assertFalse(result.hasMore());
	}

	@Test
	void groupsStackTraceLinesWithTheirEventAndFiltersByUser() throws Exception {
		File active = write("app.log",
				"[INFO ] 2026-12-07 10:00:00 a.B:1 [user=bob@x.com] fine\n"
						+ "[ERROR] 2026-12-07 10:00:01 a.B:2 [user=amy@x.com] boom\n"
						+ "java.lang.IllegalStateException: x\n"
						+ "\tat a.B.run(B.java:2)\n"
						+ "[WARN ] 2026-12-07 10:00:02 a.B:3 [user=bob@x.com] careful\n");

		SearchAppLogsReactor.SearchResult all = SearchAppLogsReactor.searchFiles(
				List.of(active), "", Set.of(), "", 0, 10);
		assertEquals(3, all.lines().size());
		assertEquals("[ERROR] 2026-12-07 10:00:01 a.B:2 [user=amy@x.com] boom\n"
				+ "java.lang.IllegalStateException: x\n\tat a.B.run(B.java:2)", all.lines().get(1));

		SearchAppLogsReactor.SearchResult amy = SearchAppLogsReactor.searchFiles(
				List.of(active), "", Set.of(), "AMY", 0, 10);
		assertEquals(1, amy.lines().size());
		assertTrue(amy.lines().get(0).contains("IllegalStateException"));

		SearchAppLogsReactor.SearchResult paged = SearchAppLogsReactor.searchFiles(
				List.of(active), "", Set.of(), "", 1, 1);
		assertTrue(paged.lines().get(0).startsWith("[ERROR]"));
		assertTrue(paged.hasMore());
	}

	private File write(String name, String content) throws Exception {
		Path file = tempDir.resolve(name);
		Files.writeString(file, content);
		return file.toFile();
	}
}
