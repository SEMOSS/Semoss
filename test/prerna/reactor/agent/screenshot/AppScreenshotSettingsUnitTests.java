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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AppScreenshotSettingsUnitTests {

	private final Map<String, String> values = new HashMap<>();

	@BeforeEach
	void useTestValues() {
		values.clear();
		AppScreenshotSettings.setSourceForTests(values::get);
	}

	@AfterEach
	void restoreRdfMap() {
		AppScreenshotSettings.setSourceForTests(null);
	}

	@Test
	void everySettingHasADefaultWhenRdfMapHasNone() {
		assertFalse(AppScreenshotSettings.isEnabled());
		assertEquals("", AppScreenshotSettings.baseUrl());
		assertEquals(AppScreenshotSettings.AuthMode.SESSION, AppScreenshotSettings.authMode());
		assertEquals("monolith", AppScreenshotSettings.sessionCookieName());
		assertTrue(AppScreenshotSettings.disabledModelIds().isEmpty());
		assertEquals(1280, AppScreenshotSettings.viewportWidth());
		assertEquals(800, AppScreenshotSettings.viewportHeight());
		assertEquals(390, AppScreenshotSettings.mobileWidth());
		assertEquals(844, AppScreenshotSettings.mobileHeight());
		assertFalse(AppScreenshotSettings.pngFormat());
		assertEquals(75, AppScreenshotSettings.jpegQuality());
		assertEquals(1568, AppScreenshotSettings.maxLongEdgePx());
		assertEquals(2400, AppScreenshotSettings.maxFullPageHeightPx());
		assertEquals(30_000, AppScreenshotSettings.navTimeoutMs());
		assertEquals(5_000, AppScreenshotSettings.networkIdleMs());
		assertEquals(500, AppScreenshotSettings.settleMs());
		assertEquals(60_000, AppScreenshotSettings.totalTimeoutMs());
		assertEquals(30, AppScreenshotSettings.maxConsoleEntries());
		assertEquals(20, AppScreenshotSettings.maxFailedRequests());
		assertEquals(1_500, AppScreenshotSettings.maxVisibleTextChars());
		assertEquals(6_000, AppScreenshotSettings.maxDiagnosticChars());
		assertEquals(2, AppScreenshotSettings.maxConcurrent());
		assertEquals(1, AppScreenshotSettings.maxConcurrentPerUser());
		assertEquals(15_000, AppScreenshotSettings.queueWaitMs());
		assertEquals(12, AppScreenshotSettings.maxPerRun());
		assertEquals(10, AppScreenshotSettings.browserIdleMinutes());
		assertEquals(200, AppScreenshotSettings.browserRecycleAfter());
		assertEquals(5, AppScreenshotSettings.breakerMinutes());
		assertEquals("screenshots", AppScreenshotSettings.dirName());
		assertEquals(40, AppScreenshotSettings.maxFilesPerRoom());
		assertEquals(40L * 1024 * 1024, AppScreenshotSettings.maxBytesPerRoom());
		assertEquals(2, AppScreenshotSettings.contextKeep());
		assertEquals(3, AppScreenshotSettings.contextPruneBatch());
		assertEquals(1, AppScreenshotSettings.contextKeepPrevious());
		assertEquals(4_194_304L, AppScreenshotSettings.contextMaxBytes());
		assertTrue(AppScreenshotSettings.allowedHosts().isEmpty());
		assertFalse(AppScreenshotSettings.allowPrivateNetwork());
	}

	@Test
	void theMasterSwitchIsOffUnlessExplicitlyTrue() {
		assertFalse(AppScreenshotSettings.isEnabled());
		values.put(AppScreenshotSettings.ENABLED, "  ");
		assertFalse(AppScreenshotSettings.isEnabled());
		values.put(AppScreenshotSettings.ENABLED, "yes");
		assertFalse(AppScreenshotSettings.isEnabled());
		values.put(AppScreenshotSettings.ENABLED, " TRUE ");
		assertTrue(AppScreenshotSettings.isEnabled());
		values.put(AppScreenshotSettings.ENABLED, "false");
		assertFalse(AppScreenshotSettings.isEnabled());
	}

	@Test
	void numbersAreClampedAndBadNumbersTakeTheDefault() {
		values.put(AppScreenshotSettings.VIEWPORT_WIDTH, "99999");
		assertEquals(3840, AppScreenshotSettings.viewportWidth());
		values.put(AppScreenshotSettings.VIEWPORT_WIDTH, "10");
		assertEquals(320, AppScreenshotSettings.viewportWidth());
		values.put(AppScreenshotSettings.VIEWPORT_WIDTH, "wide");
		assertEquals(1280, AppScreenshotSettings.viewportWidth());
		values.put(AppScreenshotSettings.MAX_CONCURRENT, "0");
		assertEquals(1, AppScreenshotSettings.maxConcurrent());
		values.put(AppScreenshotSettings.MAX_CONCURRENT, "500");
		assertEquals(8, AppScreenshotSettings.maxConcurrent());
		values.put(AppScreenshotSettings.CONTEXT_KEEP, "0");
		assertEquals(0, AppScreenshotSettings.contextKeep());
	}

	@Test
	void textSettingsAreValidated() {
		values.put(AppScreenshotSettings.FORMAT, "PNG");
		assertTrue(AppScreenshotSettings.pngFormat());
		values.put(AppScreenshotSettings.FORMAT, "gif");
		assertFalse(AppScreenshotSettings.pngFormat());
		values.put(AppScreenshotSettings.AUTH_MODE, "None");
		assertEquals(AppScreenshotSettings.AuthMode.NONE, AppScreenshotSettings.authMode());
		values.put(AppScreenshotSettings.AUTH_MODE, "magic");
		assertEquals(AppScreenshotSettings.AuthMode.SESSION, AppScreenshotSettings.authMode());
		values.put(AppScreenshotSettings.DIR_NAME, "../etc");
		assertEquals("screenshots", AppScreenshotSettings.dirName());
		values.put(AppScreenshotSettings.DIR_NAME, "Shots_2");
		assertEquals("shots_2", AppScreenshotSettings.dirName());
	}

	@Test
	void listsAreSplitTrimmedAndLowerCasedWhereNeeded() {
		values.put(AppScreenshotSettings.ALLOWED_HOSTS, " Fonts.Googleapis.com , ,cdn.example.com ");
		assertEquals(List.of("fonts.googleapis.com", "cdn.example.com"), AppScreenshotSettings.allowedHosts());
		values.put(AppScreenshotSettings.DISABLED_MODEL_IDS, "a1,b2");
		assertEquals(List.of("a1", "b2"), AppScreenshotSettings.disabledModelIds());
		values.put(AppScreenshotSettings.BROWSER_ARGS, "--no-sandbox");
		assertEquals(List.of("--no-sandbox"), AppScreenshotSettings.browserArgs());
	}
}
