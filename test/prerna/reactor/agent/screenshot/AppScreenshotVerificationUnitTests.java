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
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AppScreenshotVerificationUnitTests {

	private final Map<String, String> values = new HashMap<>();
	private final AppScreenshotVerification verification = new AppScreenshotVerification();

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
	void aRunThatChangedNothingIsNotAsked() {
		verification.observe("ReadFile", Map.of("path", "portals/index.html"), true);
		assertFalse(verification.shouldAsk(1));
	}

	@Test
	void aSuccessfulWriteToAUiFileIsAsked() {
		verification.observe("EditFile", Map.of("path", "portals/index.html"), true);
		assertTrue(verification.shouldAsk(1));
	}

	@Test
	void editsThatAreNotUiOrDidNotSucceedAreNotAsked() {
		verification.observe("WriteFile", Map.of("path", "py/mcp_driver.py"), true);
		verification.observe("WriteFile", Map.of("path", "client/node_modules/x/index.js"), true);
		verification.observe("WriteFile", Map.of("path", "client/src/App.test.tsx"), true);
		verification.observe("EditFile", Map.of("path", "portals/index.html"), false);
		assertFalse(verification.shouldAsk(1));
	}

	@Test
	void aBuildOrPublishDoesNotAskByItself() {
		verification.observe("a1b2c3_BuildAndPublishApp", new HashMap<>(), true);
		verification.observe("PublishProject", new HashMap<>(), true);
		assertFalse(verification.shouldAsk(1));
	}

	@Test
	void publishingIsHeldUntilBothViewportsWereCaptured() {
		assertTrue(AppScreenshotVerification.publishes("a1b2c3_BuildAndPublishApp"));
		assertTrue(AppScreenshotVerification.publishes("PublishProject"));
		assertFalse(AppScreenshotVerification.publishes("ScreenshotApp"));
		// nothing was captured, so a publish is not ready and the run is asked to look
		assertFalse(verification.readyToPublish("BuildAndPublishApp"));
		assertTrue(verification.shouldAsk(1));
	}

	@Test
	void aScreenshotCallAloneDoesNotClearTheRequest() {
		verification.observe("EditFile", Map.of("path", "portals/app.css"), true);
		// only completed desktop and mobile captures clear it
		verification.observe("ScreenshotApp", new HashMap<>(), false);
		assertTrue(verification.shouldAsk(1));
	}

	@Test
	void aRunIsAskedNoMoreOftenThanTheLimit() {
		verification.observe("EditFile", Map.of("path", "portals/index.html"), true);
		assertTrue(verification.shouldAsk(1));
		verification.asked();
		assertFalse(verification.shouldAsk(1));
		assertTrue(verification.shouldAsk(2));
		assertFalse(verification.shouldAsk(0));
		assertEquals(1, verification.rounds());
	}

	@Test
	void theSettingsDefaultToAskingOnce() {
		assertTrue(AppScreenshotSettings.verifyBeforeFinish());
		assertEquals(1, AppScreenshotSettings.verifyMaxRounds());
		values.put(AppScreenshotSettings.VERIFY_BEFORE_FINISH, "false");
		values.put(AppScreenshotSettings.VERIFY_MAX_ROUNDS, "9");
		assertFalse(AppScreenshotSettings.verifyBeforeFinish());
		assertEquals(3, AppScreenshotSettings.verifyMaxRounds());
	}
}
