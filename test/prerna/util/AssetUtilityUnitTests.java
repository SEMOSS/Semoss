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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import prerna.auth.utils.SecurityInsightUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.om.Insight;

/**
 * What a space a caller names stands for, and who may use it.
 */
class AssetUtilityUnitTests {

	private static final String PROJECT_ID = "4f1c1d1e-7c1e-4a55-9e0f-1f0f6a3b2c10";
	private static final String INSIGHT_FOLDER = "/insights/insight-1";

	private Insight insight;

	@BeforeEach
	void setUpInsight() {
		this.insight = mock(Insight.class);
		when(this.insight.getInsightFolder()).thenReturn(INSIGHT_FOLDER);
	}

	@ParameterizedTest
	@NullAndEmptySource
	@ValueSource(strings = { "INSIGHT", "insight", "USER", "user" })
	void theInsightAndTheAssetsOfTheUserAreNotProjects(String space) {
		assertFalse(AssetUtility.isProject(space));
	}

	@Test
	void anyOtherSpaceIsAProject() {
		assertTrue(AssetUtility.isProject(PROJECT_ID));
	}

	@ParameterizedTest
	@NullAndEmptySource
	@ValueSource(strings = { "INSIGHT", "insight" })
	void changingASavedInsightNeedsEditPermission(String space) {
		when(this.insight.isSavedInsight()).thenReturn(true);
		try (MockedStatic<SecurityInsightUtils> insights = mockStatic(SecurityInsightUtils.class)) {
			assertEquals(INSIGHT_FOLDER, AssetUtility.getRootFolderPath(this.insight, space, false));
			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> AssetUtility.getRootFolderPath(this.insight, space, true));
			assertEquals("User does not have permission for this insight", refused.getMessage());

			insights.when(() -> SecurityInsightUtils.userCanEditInsight(any(), any(), any())).thenReturn(true);
			assertEquals(INSIGHT_FOLDER, AssetUtility.getRootFolderPath(this.insight, space, true));
		}
	}

	@Test
	void changingAProjectNeedsEditPermission() {
		try (MockedStatic<SecurityProjectUtils> projects = mockStatic(SecurityProjectUtils.class)) {
			projects.when(() -> SecurityProjectUtils.userCanViewProject(any(), eq(PROJECT_ID))).thenReturn(true);

			IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
					() -> AssetUtility.getRootFolderPath(this.insight, PROJECT_ID, true));

			assertEquals("User does not have permission for this project", refused.getMessage());
		}
	}

	@Test
	void theRepositoryOfAProjectAndOfTheUserIsTheVersionFolder() {
		assertEquals("/project/app_root/version", AssetUtility.getRepositoryFolder("/project/app_root", PROJECT_ID));
		assertEquals("/user/app_root/version",
				AssetUtility.getRepositoryFolder("/user/app_root", AssetUtility.USER_SPACE_KEY));
	}

	@ParameterizedTest
	@NullAndEmptySource
	@ValueSource(strings = { "INSIGHT", "insight" })
	void aSavedInsightIsAFolderInTheRepositoryOfItsProject(String space) {
		assertEquals("/project/app_root/version",
				AssetUtility.getRepositoryFolder("/project/app_root/version/insight-1", space));
	}

}
