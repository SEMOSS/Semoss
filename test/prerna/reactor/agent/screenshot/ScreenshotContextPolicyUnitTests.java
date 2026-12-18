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
package prerna.reactor.agent.screenshot;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.reactor.agent.screenshot.ScreenshotContextPolicy.Shot;

class ScreenshotContextPolicyUnitTests {

	private static List<Shot> current(int count, long bytes) {
		List<Shot> shots = new ArrayList<>();
		for (int i = 0; i < count; i++) {
			shots.add(new Shot(false, bytes));
		}
		return shots;
	}

	private static boolean[] flags(String pattern) {
		boolean[] flags = new boolean[pattern.length()];
		for (int i = 0; i < flags.length; i++) {
			flags[i] = pattern.charAt(i) == 'Y';
		}
		return flags;
	}

	@Test
	void theCurrentRequestDropsInBatchesWithTheDefaults() {
		// keep 2, batch 3: the table from the implementation plan
		String[] expected = { "Y", "YY", "YYY", "YYYY", "NNNYY", "NNNYYY", "NNNYYYY", "NNNNNNYY" };
		for (int count = 1; count <= expected.length; count++) {
			boolean[] visible = ScreenshotContextPolicy.visible(current(count, 100), 2, 3, 1, Long.MAX_VALUE);
			assertArrayEquals(flags(expected[count - 1]), visible, "after " + count + " screenshots");
		}
	}

	@Test
	void theStartOfTheHistoryChangesOnlyOncePerBatch() {
		// each call sees the same hidden prefix until the next whole batch is due
		int lastHidden = -1;
		int changes = 0;
		for (int count = 1; count <= 30; count++) {
			boolean[] visible = ScreenshotContextPolicy.visible(current(count, 100), 2, 3, 1, Long.MAX_VALUE);
			int hidden = 0;
			while (hidden < visible.length && !visible[hidden]) {
				hidden++;
			}
			if (hidden != lastHidden) {
				changes++;
				lastHidden = hidden;
			}
			assertTrue(visible.length - hidden >= Math.min(count, 2));
		}
		// 0, 3, 6, ... 27: ten different prefixes in thirty calls, not thirty
		assertEquals(10, changes);
	}

	@Test
	void screenshotsOfEarlierRequestsKeepOnlyTheNewest() {
		List<Shot> shots = new ArrayList<>();
		shots.add(new Shot(true, 100));
		shots.add(new Shot(true, 100));
		shots.add(new Shot(true, 100));
		shots.add(new Shot(false, 100));
		assertArrayEquals(flags("NNYY"), ScreenshotContextPolicy.visible(shots, 2, 3, 1, Long.MAX_VALUE));
		assertArrayEquals(flags("NNNY"), ScreenshotContextPolicy.visible(shots, 2, 3, 0, Long.MAX_VALUE));
		assertArrayEquals(flags("YYYY"), ScreenshotContextPolicy.visible(shots, 2, 3, 5, Long.MAX_VALUE));
	}

	@Test
	void keepingNoneHidesEveryScreenshotOnceABatchIsDue() {
		assertArrayEquals(flags("NNN"), ScreenshotContextPolicy.visible(current(3, 10), 0, 3, 0, Long.MAX_VALUE));
		assertArrayEquals(flags("YY"), ScreenshotContextPolicy.visible(current(2, 10), 0, 3, 0, Long.MAX_VALUE));
	}

	@Test
	void theByteLimitDropsTheOldestButNeverTheNewest() {
		// four visible at 1 MB each against a 2.5 MB limit
		assertArrayEquals(flags("NNYY"),
				ScreenshotContextPolicy.visible(current(4, 1_000_000), 2, 3, 1, 2_500_000));
		// one image alone is over the limit and is still sent
		assertArrayEquals(flags("Y"), ScreenshotContextPolicy.visible(current(1, 9_000_000), 2, 3, 1, 1_000));
	}

	@Test
	void noScreenshotsGivesNothingToDecide() {
		assertEquals(0, ScreenshotContextPolicy.visible(List.of(), 2, 3, 1, 1).length);
	}

	private static String output(String... blocks) {
		JsonArray array = new JsonArray();
		for (String block : blocks) {
			array.add(JsonParser.parseString(block));
		}
		JsonObject envelope = new JsonObject();
		envelope.add("SEMOSSMultimodalToolResponse", array);
		return envelope.toString();
	}

	@Test
	void onlyImagesInTheScreenshotFolderAreFound() {
		String output = output("{\"type\":\"text\",\"text\":\"diagnostics\"}",
				"{\"type\":\"image\",\"image\":[\"screenshots/a.jpg\"]}",
				"{\"type\":\"image\",\"image\":\"chart.png\"}");
		assertEquals(List.of("screenshots/a.jpg"), ScreenshotContextPolicy.screenshotPaths(output, "screenshots/"));
		assertTrue(ScreenshotContextPolicy.screenshotPaths("plain text", "screenshots/").isEmpty());
		assertTrue(ScreenshotContextPolicy.screenshotPaths("{\"not\":\"an envelope\"}", "screenshots/").isEmpty());
		assertTrue(ScreenshotContextPolicy.screenshotPaths(null, "screenshots/").isEmpty());
	}

	@Test
	void aStubbedResultKeepsItsTextAndOtherImages() {
		String output = output("{\"type\":\"text\",\"text\":\"diagnostics\"}",
				"{\"type\":\"image\",\"image\":[\"screenshots/a.jpg\"]}",
				"{\"type\":\"image\",\"image\":\"chart.png\"}");
		JsonArray blocks = JsonParser.parseString(ScreenshotContextPolicy.withScreenshotsStubbed(output, "screenshots/"))
				.getAsJsonObject().getAsJsonArray("SEMOSSMultimodalToolResponse");
		assertEquals(3, blocks.size());
		assertEquals("diagnostics", blocks.get(0).getAsJsonObject().get("text").getAsString());
		assertEquals("text", blocks.get(1).getAsJsonObject().get("type").getAsString());
		assertTrue(blocks.get(1).getAsJsonObject().get("text").getAsString().contains("screenshots/a.jpg"));
		assertEquals("image", blocks.get(2).getAsJsonObject().get("type").getAsString());
	}

	@Test
	void anOutputWithoutScreenshotsIsReturnedAsItIs() {
		String other = output("{\"type\":\"image\",\"image\":\"chart.png\"}");
		assertEquals(other, ScreenshotContextPolicy.withScreenshotsStubbed(other, "screenshots/"));
		assertEquals("plain", ScreenshotContextPolicy.withScreenshotsStubbed("plain", "screenshots/"));
		assertFalse(ScreenshotContextPolicy.stubText("screenshots/a.jpg").isBlank());
	}
}
