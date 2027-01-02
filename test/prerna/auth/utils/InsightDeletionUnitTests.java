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
package prerna.auth.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.revwalk.RevCommit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.engine.impl.InsightAdministrator;
import prerna.om.ThreadStore;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.usertracking.UserTrackingUtils;

/**
 * What is left after insights are deleted, by a user and by an admin. The
 * project's version folder is a real git repository with two insights and an
 * assets folder.
 */
class InsightDeletionUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String OTHER_INSIGHT = "insight-2";
	private static final String ASSETS = "assets";

	@TempDir
	private Path versionFolder;

	@BeforeEach
	void addTheProjectsFiles() throws Exception {
		UnitTestSecurityAuthUtils.createInsight(PROJECT, OTHER_INSIGHT, "another insight", "grid");
		for (String folder : List.of(INSIGHT, OTHER_INSIGHT, ASSETS)) {
			Path images = Files.createDirectories(this.versionFolder.resolve(folder).resolve("images"));
			Files.writeString(images.getParent().resolve("recipe.json"), "{}");
			Files.writeString(images.resolve("image.txt"), "an image");
		}
	}

	@Test
	void aUsersDeleteLeavesNothingOfTheInsight() throws Exception {
		assertNothingIsLeftOfTheInsight(this.owner,
				() -> SecurityInsightUtils.deleteInsights(this.owner, PROJECT, List.of(INSIGHT)));
	}

	@Test
	void anAdminsDeleteLeavesNothingOfTheInsight() throws Exception {
		User anAdmin = anAdminWhoHoldsNothing();
		// As the web layer does for each request
		ThreadStore.setUser(anAdmin);

		assertNothingIsLeftOfTheInsight(anAdmin,
				() -> SecurityAdminUtils.getInstance(anAdmin).deleteProjectInsights(PROJECT, List.of(INSIGHT)));
	}

	@Test
	void theFolderIsDeletedWithoutAGitRepository() throws Exception {
		withProjectFolder(PROJECT, this.versionFolder,
				() -> SecurityInsightUtils.deleteInsights(this.owner, PROJECT, List.of(INSIGHT)));

		assertFalse(Files.exists(this.versionFolder.resolve(INSIGHT)));
		assertEquals(0L, insightRows("INSIGHT", PROJECT, INSIGHT));
	}

	@Test
	void nothingIsDeletedWhenAnIdIsNotAnInsightOfTheProject() throws Exception {
		List<String> ids = List.of(INSIGHT, ASSETS);

		assertRefusedWithNothingDeleted(() -> SecurityInsightUtils.deleteInsights(this.owner, PROJECT, ids));
		assertRefusedWithNothingDeleted(
				() -> SecurityAdminUtils.getInstance(this.admin).deleteProjectInsights(PROJECT, ids));
	}

	@Test
	void nothingIsDeletedWhenTheUserCannotEditOneOfTheInsights() throws Exception {
		SecurityInsightUtils.addInsightUser(this.owner, REQUESTER_ID, null, PROJECT, INSIGHT, "EDIT", null);
		assertTrue(SecurityInsightUtils.userCanEditInsight(this.requester, PROJECT, INSIGHT));

		assertRefusedWithNothingDeleted(
				() -> SecurityInsightUtils.deleteInsights(this.requester, PROJECT, List.of(INSIGHT, OTHER_INSIGHT)));
	}

	/**
	 * Commits the project's files, runs a delete of {@link #INSIGHT}, and checks
	 * that all of that insight is gone, the delete is in the audit trail and the
	 * other insight is as it was.
	 *
	 * @param user   the user the commit and the audit trail have to name
	 * @param delete the delete
	 */
	private void assertNothingIsLeftOfTheInsight(User user, Executable delete) throws Exception {
		try (Git git = Git.init().setDirectory(this.versionFolder.toFile()).call();
				MockedStatic<UserTrackingUtils> usage = mockStatic(UserTrackingUtils.class);
				MockedStatic<UserAuditTrailUtils> auditTrail = mockStatic(UserAuditTrailUtils.class)) {
			git.add().addFilepattern(".").call();
			git.commit().setSign(false).setMessage("The project's files").setAuthor("owner", "owner@test.com").call();
			// A file git does not track
			Files.writeString(this.versionFolder.resolve(INSIGHT).resolve("new.txt"), "new");

			InsightAdministrator insightsDatabase = withProjectFolder(PROJECT, this.versionFolder, delete);

			verify(insightsDatabase).dropInsight(List.of(INSIGHT));
			usage.verify(() -> UserTrackingUtils.deleteInsight(PROJECT, INSIGHT));
			usage.verifyNoMoreInteractions();
			auditTrail.verify(() -> UserAuditTrailUtils.recordInsightLifecycle(user, AuditEventType.INSIGHT_DELETE,
					PROJECT, INSIGHT, "an insight", null));
			auditTrail.verifyNoMoreInteractions();
			RevCommit commit = git.log().setMaxCount(1).call().iterator().next();
			assertTrue(commit.getFullMessage().startsWith("Deleted insight '" + INSIGHT + "' on"),
					commit.getFullMessage());
			assertEquals(user.getAccessToken(user.getPrimaryLogin()).getEmail(),
					commit.getAuthorIdent().getEmailAddress());
			assertTrue(git.status().call().isClean());
		}
		assertFalse(Files.exists(this.versionFolder.resolve(INSIGHT)));
		for (String table : SecurityUserInsightUtils.INSIGHT_TABLES) {
			assertEquals(0L, insightRows(table, PROJECT, INSIGHT), table);
		}
		assertTrue(Files.exists(this.versionFolder.resolve(OTHER_INSIGHT).resolve("images").resolve("image.txt")));
		assertEquals(1L, insightRows("INSIGHT", PROJECT, OTHER_INSIGHT));
	}

	private void assertRefusedWithNothingDeleted(Executable delete) throws Exception {
		assertThrows(IllegalArgumentException.class, () -> withProjectFolder(PROJECT, this.versionFolder, delete));

		for (String folder : List.of(INSIGHT, OTHER_INSIGHT, ASSETS)) {
			assertTrue(Files.exists(this.versionFolder.resolve(folder).resolve("recipe.json")), folder);
		}
		assertEquals(1L, insightRows("INSIGHT", PROJECT, INSIGHT));
		assertEquals(1L, insightRows("INSIGHT", PROJECT, OTHER_INSIGHT));
	}

}
