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
package prerna.reactor.insights.save;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.engine.impl.InsightAdministrator;
import prerna.usertracking.UserTrackingUtils;

/**
 * What DeleteInsight removes, and who it works for: the editors of the insight.
 */
class DeleteInsightReactorUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final Map<String, Object> THE_INSIGHT = Map.of("project", PROJECT, "id", INSIGHT);

	@TempDir
	private Path versionFolder;

	@Test
	void anEditorDeletesTheInsightItsFolderAndItsUsage() throws Exception {
		Path insightFolder = Files.createDirectory(this.versionFolder.resolve(INSIGHT));
		Files.writeString(insightFolder.resolve("recipe.json"), "{}");

		try (MockedStatic<UserTrackingUtils> tracking = mockStatic(UserTrackingUtils.class)) {
			InsightAdministrator insightsDatabase = delete(anEditorWhoIsNotAnAdmin(), THE_INSIGHT);

			verify(insightsDatabase).dropInsight(List.of(INSIGHT));
			tracking.verify(() -> UserTrackingUtils.deleteInsight(PROJECT, INSIGHT));
		}
		assertFalse(Files.exists(insightFolder));
		assertEquals(0L, insightRows("INSIGHT", PROJECT, INSIGHT));
	}

	@Test
	void aUserWhoCannotViewTheProjectIsRefused() throws Exception {
		assertThrows(IllegalArgumentException.class, () -> delete(this.requester, THE_INSIGHT));

		assertEquals(1L, insightRows("INSIGHT", PROJECT, INSIGHT));
	}

	@Test
	void theInsightsToDeleteHaveToBeNamed() {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> delete(anEditorWhoIsNotAnAdmin(), Map.of("project", PROJECT)));

		assertEquals("Must define the insights to delete", refusal.getMessage());
	}

	/** Runs the reactor and returns the insights database it used. */
	private InsightAdministrator delete(User user, Map<String, Object> inputs) throws Exception {
		return withProjectFolder(PROJECT, this.versionFolder, () -> run(new DeleteInsightReactor(), user, inputs));
	}

}
