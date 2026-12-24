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
package prerna.poi.main.helper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.SemossUnitTest;
import prerna.algorithm.api.SemossDataType;

class CSVFileHelperUnitTests extends SemossUnitTest {

	@TempDir
	Path folder;

	@Test
	void predictTypes_aColumnOfDates_hasThePatternThatReadsThemAll() throws IOException {
		Object[][] types = predict("""
				dayFirst,mixedTimes,differentFormats,name,amount
				03/04/2024,2024-03-15,2024-03-15,a,1
				05/04/2024,2024-03-15 10:30:00,3/15/2024,b,2.5
				25/04/2024,2024-03-16,15-Mar-2024,c,3
				""");

		assertType(SemossDataType.DATE, "dd/MM/yyyy", types[0]);
		assertType(SemossDataType.TIMESTAMP, "yyyy-MM-dd HH:mm:ss", types[1]);
		assertType(SemossDataType.STRING, null, types[2]);
		assertType(SemossDataType.STRING, null, types[3]);
		assertType(SemossDataType.DOUBLE, null, types[4]);
	}

	private Object[][] predict(String csv) throws IOException {
		Path file = Files.writeString(folder.resolve("dates.csv"), csv);
		CSVFileHelper helper = new CSVFileHelper();
		helper.setDelimiter(',');
		helper.parse(file.toString());
		try {
			return helper.predictTypes();
		} finally {
			helper.clear();
		}
	}

	private static void assertType(SemossDataType type, String pattern, Object[] prediction) {
		assertEquals(type, prediction[0]);
		if (pattern == null) {
			assertNull(prediction[1]);
		} else {
			assertEquals(pattern, prediction[1]);
		}
	}
}
