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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.List;
import java.util.Properties;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.engine.api.ToolExecutionResult;
import prerna.reactor.agent.AgentRunContext;
import prerna.reactor.agent.screenshot.AppScreenshotSettings;
import prerna.reactor.agent.screenshot.AppScreenshotTool;
import prerna.util.RdfMapTestAccess;

/** The master switch of the screenshot tool, through the real default-tool registry. */
class PlatformAgentToolsScreenshotUnitTests {

	private Properties original;

	@BeforeEach
	void useACopyOfRdfMap() {
		original = RdfMapTestAccess.useCopy();
		RdfMapTestAccess.remove(AppScreenshotSettings.ENABLED);
	}

	@AfterEach
	void restoreRdfMap() {
		RdfMapTestAccess.restore(original);
	}

	private static List<String> toolNames() {
		return PlatformAgentTools.getDefaultToolDefinitions().stream().map(tool -> String.valueOf(tool.get("name")))
				.toList();
	}

	private void turn(String value) {
		RdfMapTestAccess.set(AppScreenshotSettings.ENABLED, value);
	}

	@Test
	void theToolIsNotListedUntilTheSwitchIsTurnedOn() {
		assertFalse(toolNames().contains(AppScreenshotTool.NAME));
		turn("true");
		assertTrue(toolNames().contains(AppScreenshotTool.NAME));
		turn("false");
		assertFalse(toolNames().contains(AppScreenshotTool.NAME));
	}

	@Test
	void theOtherDefaultToolsAreUnaffected() {
		List<String> before = toolNames();
		turn("true");
		List<String> after = toolNames();
		assertTrue(after.containsAll(before));
		assertEquals(before.size() + 1, after.size());
	}

	@Test
	void aCallAfterTheSwitchWasTurnedOffIsRefusedByName() {
		AgentRunContext ctx = mock(AgentRunContext.class);
		ToolExecutionResult denial = PlatformAgentTools.policyDenialResult(AppScreenshotTool.NAME, ctx);
		assertNotNull(denial);
		assertFalse(denial.isSuccess());
		assertTrue(denial.getError().contains("turned off"));
	}

	@Test
	void theToolHasAHandlerEvenWhenItIsHidden() {
		// registered once, so a resumed run's call reaches the refusal and not "unknown tool"
		assertTrue(PlatformAgentTools.isDefaultTool(AppScreenshotTool.NAME));
	}
}
