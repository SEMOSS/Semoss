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
package prerna.collaboration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;

/** The page-text rules that keep unattended note edits small and safe. */
class CollaborationWikiPatchUnitTests {

	private static final List<String> PAGE = List.of("---", "title: Apollo", "---", "", "# Apollo", "", "## Status", "",
			"Launch is in March.", "", "## Notes", "", "```", "## Status", "```", "", "More.", "", "[^a]: mail, 2026-12-01",
			"[^b]: chat, 2026-12-03", "");

	@Test
	void aSectionIsMeasuredWithoutItsFrontmatterOrCodeFences() {
		assertTrue(CollaborationWikiUtils.sectionChars(PAGE, "status") > 0);
		assertEquals(-1, CollaborationWikiUtils.sectionChars(PAGE, "Missing"));
		// the heading inside the code fence does not start a second section or end the first
		assertEquals("Launch is in March.".length() + 3, CollaborationWikiUtils.sectionChars(PAGE, "Status"));
	}

	@Test
	void closingFootnotesAreFoundSoAnEditToTheLastSectionKeepsThem() {
		int start = CollaborationWikiUtils.footnotesStart(PAGE, 10, PAGE.size());
		assertEquals("[^a]: mail, 2026-12-01", PAGE.get(start));
		assertEquals(10, CollaborationWikiUtils.footnotesStart(PAGE, 6, 10));
	}

	@Test
	void secretsAreRecognizedBeforeAnAutomaticEdit() {
		assertFalse(CollaborationWikiUtils.looksSecret("Launch moved to January 5."));
		assertTrue(CollaborationWikiUtils.looksSecret("password: hunter2hunter2hunter2"));
	}
}
