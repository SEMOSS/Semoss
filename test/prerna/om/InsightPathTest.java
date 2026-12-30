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
import static org.mockito.Mockito.mockStatic;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.engine.impl.model.Room;
import prerna.util.Utility;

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
	void roomFolderMustBeDirectlyUnderRoomRoot() throws Exception {
		Path roomRoot = Files.createDirectory(directory.resolve("room"));
		Path validRoomFolder = Files.createDirectory(roomRoot.resolve("room-123"));
		Room room = mock(Room.class);
		doReturn("room-123").when(room).getId();
		doReturn(directory.resolve("outside").toString()).when(room).getRoomFolderPath();
		Insight insight = mock(Insight.class, CALLS_REAL_METHODS);

		try (MockedStatic<Utility> utility = mockStatic(Utility.class)) {
			utility.when(Utility::getBaseFolder).thenReturn(directory.toString());
			insight.setRoomForInsight(room);

			doReturn("../outside").when(room).getId();
			assertThrows(IllegalArgumentException.class, () -> insight.setRoomForInsight(room));
		}
		assertEquals(validRoomFolder.toFile().getCanonicalPath(), insight.getInsightFolder());
	}

	private static Insight insightWithFolder(String folder) {
		Insight insight = mock(Insight.class, CALLS_REAL_METHODS);
		doReturn(folder).when(insight).getInsightFolder();
		return insight;
	}
}
