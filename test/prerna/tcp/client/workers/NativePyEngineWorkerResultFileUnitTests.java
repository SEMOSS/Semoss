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
package prerna.tcp.client.workers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.ClientProcessWrapper;
import prerna.om.IStringExportProcessor;
import prerna.om.Insight;
import prerna.tcp.PayloadStruct;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.sandbox.ISandbox;
import prerna.util.sandbox.SandboxResultFolder;

/**
 * A database query a Python worker asks for is written to a file the worker then reads and
 * deletes. With a sandbox on, a saved insight's folder is inside its project, and a user who can
 * only view the project sees a read-only snapshot of it that never has the file. So the file goes
 * in the user's result folder under the insight cache, granted read-write to the sandbox.
 */
class NativePyEngineWorkerResultFileUnitTests {

	@TempDir
	Path cache;

	@TempDir
	Path project;

	private MockedStatic<Utility> utility(boolean chroot) {
		MockedStatic<Utility> mocked = Mockito.mockStatic(Utility.class);
		mocked.when(Utility::getInsightCacheDir).thenReturn(this.cache.toString());
		mocked.when(() -> Utility.getDIHelperProperty(Constants.CHROOT_ENABLE)).thenReturn(String.valueOf(chroot));
		mocked.when(() -> Utility.normalizePath(anyString())).thenAnswer(i -> i.getArgument(0));
		mocked.when(() -> Utility.getRandomString(5)).thenReturn("abcde");
		return mocked;
	}

	/** A saved insight: its folder is inside a project's version folder. */
	private Insight savedInsight() {
		Insight insight = mock(Insight.class);
		when(insight.getInsightId()).thenReturn("insight-1");
		when(insight.getInsightFolder()).thenReturn(this.project.resolve("version/rdbms-1").toString());
		return insight;
	}

	private static String writtenPath(PayloadStruct ps) {
		return (String) ps.payload[0];
	}

	private static void verifyWritten(MockedStatic<Utility> mocked, String path) {
		mocked.verify(() -> Utility.writeResultToJson(Mockito.eq(path), any(IRawSelectWrapper.class),
				Mockito.isNull(), any(IStringExportProcessor.class)));
	}

	@Test
	void withASandboxTheResultGoesInTheUsersGrantedFolderNotTheProject() throws Exception {
		try (MockedStatic<Utility> mocked = utility(true)) {
			ISandbox sandbox = mock(ISandbox.class);
			when(sandbox.grantFolder(anyString())).thenReturn(true);
			User user = mock(User.class);
			when(user.getSandbox()).thenReturn(sandbox);
			Insight insight = savedInsight();
			PayloadStruct ps = new PayloadStruct();
			NativePyEngineWorker worker = new NativePyEngineWorker(user, ps, insight);
			// a namespace or fakechroot worker: neither OpenShell nor nono
			worker.setSandbox(mock(ClientProcessWrapper.class));

			worker.writeResultFile(mock(IRawSelectWrapper.class));

			String path = writtenPath(ps);
			File folder = new File(path).getParentFile();
			assertEquals(SandboxResultFolder.FOLDER_NAME, folder.getName());
			assertEquals(this.cache.toFile(), folder.getParentFile().getParentFile());
			assertEquals("a_abcde.json", new File(path).getName());
			assertFalse(path.startsWith(this.project.toString().replace("\\", "/")),
					"the result must never be written into the project");
			verify(sandbox).grantFolder(folder.getAbsolutePath());
			verify(insight, never()).getInsightFolder();
			verifyWritten(mocked, path);
		}
	}

	@Test
	void withASandboxAndNoProcessWrapperTheResultStillGoesInTheGrantedFolder() throws Exception {
		try (MockedStatic<Utility> mocked = utility(true)) {
			User user = mock(User.class);
			when(user.getSandbox()).thenReturn(mock(ISandbox.class));
			Insight insight = savedInsight();
			PayloadStruct ps = new PayloadStruct();

			new NativePyEngineWorker(user, ps, insight).writeResultFile(mock(IRawSelectWrapper.class));

			assertEquals(SandboxResultFolder.FOLDER_NAME, new File(writtenPath(ps)).getParentFile().getName());
			verify(insight, never()).getInsightFolder();
		}
	}

	@Test
	void withoutASandboxTheResultGoesInTheInsightFolderAsItAlwaysDid() throws Exception {
		try (MockedStatic<Utility> mocked = utility(false)) {
			User user = mock(User.class);
			Insight insight = savedInsight();
			PayloadStruct ps = new PayloadStruct();

			new NativePyEngineWorker(user, ps, insight).writeResultFile(mock(IRawSelectWrapper.class));

			String path = writtenPath(ps);
			assertEquals(this.project.resolve("version/rdbms-1").toString().replace("\\", "/"),
					new File(path).getParent().replace("\\", "/"));
			verify(user, never()).getSandbox();
			verifyWritten(mocked, path);
		}
	}

	@Test
	void withNoUserTheResultGoesInTheInsightFolder() throws Exception {
		try (MockedStatic<Utility> mocked = utility(true)) {
			Insight insight = savedInsight();
			PayloadStruct ps = new PayloadStruct();

			new NativePyEngineWorker(null, ps, insight).writeResultFile(mock(IRawSelectWrapper.class));

			assertEquals(this.project.resolve("version/rdbms-1").toString().replace("\\", "/"),
					new File(writtenPath(ps)).getParent().replace("\\", "/"));
		}
	}
}
