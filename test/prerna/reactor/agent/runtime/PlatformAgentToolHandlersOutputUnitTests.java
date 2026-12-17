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
package prerna.reactor.agent.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class PlatformAgentToolHandlersOutputUnitTests {

	@Test
	void stripsMatplotlibBase64ImgTagAndPreservesSurroundingStdout() {
		String fakeBase64 = "iVBORw0KGgoAAAANSUhEUgAA".repeat(2000); // 48,000 chars (> MAX_PYTHON_OUTPUT_LENGTH)
		String raw = "cell 1: OK\n<img src='data:image/png;base64," + fakeBase64 + "'>\ncell 2: OK";

		String formatted = PlatformAgentToolHandlers.formatPythonOutput(raw);

		assertTrue(formatted.contains("cell 1: OK"));
		assertTrue(formatted.contains("cell 2: OK"));
		assertTrue(formatted.contains("[inline image/png omitted: ~35 KB base64]"),
				"Expected compact placeholder, got: " + formatted);
		assertFalse(formatted.contains("iVBORw0KGgo"));
		assertFalse(formatted.contains("[output truncated"),
				"Stripping base64 before truncation should keep surrounding stdout intact");
		assertTrue(formatted.length() < 200);
	}

	@Test
	void stripsDoubleQuotedImgTagsAndStandaloneDataUris() {
		String pngB64 = "A".repeat(2048);
		String jpegB64 = "B".repeat(4096);
		String raw = "Header\n<img alt=\"chart\" src=\"data:image/jpeg;base64," + jpegB64
				+ "\" />\n{\"preview\":\"data:image/png;base64," + pngB64 + "\"}\nFooter";

		String formatted = PlatformAgentToolHandlers.formatPythonOutput(raw);

		assertTrue(formatted.contains("Header"));
		assertTrue(formatted.contains("Footer"));
		assertTrue(formatted.contains("[inline image/jpeg omitted: ~3 KB base64]"));
		assertTrue(formatted.contains("[inline image/png omitted: ~2 KB base64]"));
		assertFalse(formatted.contains("AAAAAAAA"));
		assertFalse(formatted.contains("BBBBBBBB"));
	}

	@Test
	void preservesNormalAndShortOutputs() {
		assertEquals("(no output)", PlatformAgentToolHandlers.formatPythonOutput(null));
		assertEquals("(no output)", PlatformAgentToolHandlers.formatPythonOutput("\"\""));
		assertEquals("Mean return: 0.042", PlatformAgentToolHandlers.formatPythonOutput("Mean return: 0.042"));

		String tiny = "<img src='data:image/png;base64,short123'>";
		assertEquals(tiny, PlatformAgentToolHandlers.formatPythonOutput(tiny));
	}
}
