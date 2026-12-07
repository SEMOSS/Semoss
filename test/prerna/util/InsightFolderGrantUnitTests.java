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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.auth.User;
import prerna.om.Insight;
import prerna.util.sandbox.ISandbox;

/**
 * An insight's own folder under the shared insight cache is the only part of the cache a user's
 * sandbox is given. An insight is built before its user is set, so the grant happens when the
 * folder is first asked for with a user known.
 */
class InsightFolderGrantUnitTests {

	@TempDir
	Path folder;

	private Properties saved;

	private void chrootOn() throws Exception {
		this.saved = DIHelper.getInstance().getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.INSIGHT_CACHE_DIR,
				Files.createDirectories(this.folder.toRealPath().resolve("InsightCache")).toString());
		settings.setProperty(Constants.CHROOT_ENABLE, "true");
		DIHelper.getInstance().setCoreProp(settings);
	}

	private void restore() {
		DIHelper.getInstance().setCoreProp(this.saved);
	}

	@Test
	void theFolderIsGrantedOnceWhenItIsFirstAskedForWithAUserKnown() throws Exception {
		chrootOn();
		try {
			ISandbox sandbox = mock(ISandbox.class);
			when(sandbox.grantFolder(org.mockito.ArgumentMatchers.anyString())).thenReturn(true);
			User user = mock(User.class);
			when(user.getSandbox()).thenReturn(sandbox);

			Insight insight = new Insight();
			insight.getInsightFolder();
			verify(sandbox, never()).grantFolder(org.mockito.ArgumentMatchers.anyString());

			insight.setUser(user);
			String path = insight.getInsightFolder();
			insight.getInsightFolder();
			verify(sandbox, times(1)).grantFolder(path);
			assertEquals(this.folder.toRealPath().resolve("InsightCache").toString(),
					Path.of(path).getParent().getParent().toString());
		} finally {
			restore();
		}
	}

	@Test
	void aGrantThatFailedIsTriedAgainTheNextTimeTheFolderIsAskedFor() throws Exception {
		chrootOn();
		try {
			ISandbox sandbox = mock(ISandbox.class);
			when(sandbox.grantFolder(org.mockito.ArgumentMatchers.anyString())).thenReturn(false, true);
			User user = mock(User.class);
			when(user.getSandbox()).thenReturn(sandbox);
			Insight insight = new Insight();
			insight.setUser(user);

			String path = insight.getInsightFolder();
			insight.getInsightFolder();
			insight.getInsightFolder();

			// once failed, once succeeded, then remembered
			verify(sandbox, times(2)).grantFolder(path);
		} finally {
			restore();
		}
	}

	@Test
	void nothingIsGrantedWhenTheSandboxIsOff() throws Exception {
		chrootOn();
		try {
			DIHelper.getInstance().getCoreProp().setProperty(Constants.CHROOT_ENABLE, "false");
			User user = mock(User.class);
			Insight insight = new Insight();
			insight.setUser(user);
			insight.getInsightFolder();
			verify(user, never()).getSandbox();
		} finally {
			restore();
		}
	}

	@Test
	void aSavedInsightFolderIsLeftToTheProjectGrant() throws Exception {
		chrootOn();
		try {
			User user = mock(User.class);
			Insight insight = new Insight("project-id", "Orders", "rdbms-id", false, -1, null, false, 10);
			insight.setUser(user);
			insight.setInsightFolder(this.folder.resolve("project/version/rdbms-id").toString());
			insight.getInsightFolder();
			verify(user, never()).getSandbox();
		} finally {
			restore();
		}
	}
}
