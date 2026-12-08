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
package prerna.ds.py;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.om.Insight;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.sandbox.ISandbox;
import prerna.util.sandbox.SandboxResultFolder;

/**
 * A query export is written by the Python worker and read back by Java. With a sandbox the worker
 * reaches only folders it was granted, so the export goes in the user's own session folder, granted
 * to the sandbox and still under the insight cache.
 */
class PandasFrameExportFolderUnitTests {

	@TempDir
	Path cache;

	private MockedStatic<Utility> utility(boolean chroot) {
		MockedStatic<Utility> mocked = Mockito.mockStatic(Utility.class);
		mocked.when(Utility::getInsightCacheDir).thenReturn(this.cache.toString());
		mocked.when(() -> Utility.getDIHelperProperty(Constants.CHROOT_ENABLE)).thenReturn(String.valueOf(chroot));
		mocked.when(() -> Utility.normalizePath(anyString())).thenAnswer(i -> i.getArgument(0));
		return mocked;
	}

	@Test
	void withASandboxTheExportGoesInAGrantedFolderOfTheUsersSessionUnderTheCache() {
		try (MockedStatic<Utility> mocked = utility(true)) {
			ISandbox sandbox = mock(ISandbox.class);
			User user = mock(User.class);
			when(user.getSandbox()).thenReturn(sandbox);
			Insight insight = mock(Insight.class);
			when(insight.getUser()).thenReturn(user);
			when(insight.getInsightId()).thenReturn("insight-1");
			PyTranslator translator = mock(PyTranslator.class);
			when(translator.getGlobalStoreInsight()).thenReturn(insight);
			PandasFrame frame = new PandasFrame(translator);

			File folder = frame.exportFolder();
			frame.exportFolder();

			assertTrue(folder.isDirectory());
			assertEquals(SandboxResultFolder.FOLDER_NAME, folder.getName());
			assertEquals(this.cache.toFile(), folder.getParentFile().getParentFile());
			verify(sandbox, times(2)).grantFolder(folder.getAbsolutePath());
			// no session on the thread: the folder belongs to the insight, never to a name every user shares
			assertEquals("no-session-insight-1", folder.getParentFile().getName());
		}
	}

	@Test
	void withoutASandboxTheExportGoesInTheCacheAsItAlwaysDid() {
		try (MockedStatic<Utility> mocked = utility(false)) {
			User user = mock(User.class);
			Insight insight = mock(Insight.class);
			when(insight.getUser()).thenReturn(user);
			PyTranslator translator = mock(PyTranslator.class);
			when(translator.getGlobalStoreInsight()).thenReturn(insight);

			assertEquals(this.cache.toFile(), new PandasFrame(translator).exportFolder());
			verify(user, never()).getSandbox();
		}
	}

	@Test
	void withNoUserTheExportGoesInTheCache() {
		try (MockedStatic<Utility> mocked = utility(true)) {
			Insight insight = mock(Insight.class);
			PyTranslator translator = mock(PyTranslator.class);
			when(translator.getGlobalStoreInsight()).thenReturn(insight);

			assertEquals(this.cache.toFile(), new PandasFrame(translator).exportFolder());
		}
	}
}
