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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.util.AssetUtility;
import prerna.util.CmdExecUtil;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.sandbox.ISandbox;

class InsightSetContextTest {

	private static final String PROJECT_ID = "p1";
	private static final String PROJECT_NAME = "Project One";

	@AfterEach
	void clearTheThread() {
		ThreadStore.remove();
	}

	@Test
	void anInsightWithoutItsOwnUserMountsTheProjectForTheThreadsUserOnce() {
		User user = mock(User.class);
		ISandbox sandbox = mock(ISandbox.class);
		when(user.getSandbox()).thenReturn(sandbox);

		try (MockedStatic<Utility> utility = mockStatic(Utility.class);
				MockedStatic<SecurityProjectUtils> projects = mockStatic(SecurityProjectUtils.class);
				MockedStatic<AssetUtility> assets = mockStatic(AssetUtility.class);
				MockedConstruction<CmdExecUtil> shells = mockConstruction(CmdExecUtil.class)) {
			utility.when(() -> Utility.getDIHelperProperty(Constants.CHROOT_ENABLE)).thenReturn("true");
			projects.when(() -> SecurityProjectUtils.userCanViewProject(any(), anyString())).thenReturn(true);
			projects.when(() -> SecurityProjectUtils.getProjectAliasForId(PROJECT_ID)).thenReturn(PROJECT_NAME);
			assets.when(() -> AssetUtility.getProjectAssetsFolder(PROJECT_NAME, PROJECT_ID))
					.thenReturn("/project/p1/app_root");

			Insight insight = new Insight();
			ThreadStore.setUser(user);

			assertTrue(insight.setContext(PROJECT_ID));
			assertEquals(1, shells.constructed().size());
			verify(shells.constructed().get(0)).setWorkingDir("/project/p1/app_root");
		}

		verify(sandbox, times(1)).grantProject(user, PROJECT_ID);
	}

	@Test
	void anInsightWithItsOwnUserMountsTheProjectForThatUserOnce() {
		User user = mock(User.class);
		ISandbox sandbox = mock(ISandbox.class);
		when(user.getSandbox()).thenReturn(sandbox);

		try (MockedStatic<Utility> utility = mockStatic(Utility.class);
				MockedStatic<SecurityProjectUtils> projects = mockStatic(SecurityProjectUtils.class);
				MockedStatic<AssetUtility> assets = mockStatic(AssetUtility.class);
				MockedConstruction<CmdExecUtil> shells = mockConstruction(CmdExecUtil.class)) {
			utility.when(() -> Utility.getDIHelperProperty(Constants.CHROOT_ENABLE)).thenReturn("true");
			projects.when(() -> SecurityProjectUtils.userCanViewProject(user, PROJECT_ID)).thenReturn(true);
			projects.when(() -> SecurityProjectUtils.getProjectAliasForId(PROJECT_ID)).thenReturn(PROJECT_NAME);
			assets.when(() -> AssetUtility.getProjectAssetsFolder(any(), any())).thenReturn("/project/p1/app_root");

			Insight insight = new Insight();
			insight.setUser(user);

			assertTrue(insight.setContext(PROJECT_ID));
			assertEquals(1, shells.constructed().size());
			verify(shells.constructed().get(0)).setWorkingDir("/project/p1/app_root");
		}

		verify(sandbox, times(1)).grantProject(user, PROJECT_ID);
	}
}
