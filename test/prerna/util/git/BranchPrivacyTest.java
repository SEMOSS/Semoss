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
package prerna.util.git;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.zip.ZipFile;

import org.eclipse.jgit.api.Git;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.om.Insight;
import prerna.om.InsightFile;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.project.git.ProjectGitBranchesReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.util.AssetUtility;
import prerna.util.UploadInputUtility;
import prerna.util.Utility;
import prerna.util.git.reactors.BrowseAssetReactor;
import prerna.util.git.reactors.DeleteAssetReactor;
import prerna.util.git.reactors.DownloadAssetReactor;
import prerna.util.git.reactors.GetAssetReactor;
import prerna.util.git.reactors.SaveAssetReactor;

/** What someone who can only view an app can reach of its other branches. */
class BranchPrivacyTest {

	private static final String BRANCH = "p1::feature/look";

	@TempDir
	Path temp;

	private boolean canEdit;
	private Path projectFolder;
	private Insight insight;
	private MockedStatic<Utility> utility;
	private MockedStatic<AssetUtility> assets;
	private MockedStatic<SecurityProjectUtils> security;

	@BeforeEach
	void setUp() throws Exception {
		Path base = this.temp.toRealPath().resolve("home");
		this.projectFolder = base.resolve("project/app__p1");
		File main = this.projectFolder.resolve("app_root/version").toFile();
		Git.init().setDirectory(main).setInitialBranch("main").call().close();
		Files.createDirectories(main.toPath().resolve("assets/py"));
		Files.writeString(main.toPath().resolve("assets/py/helper.py"), "live");
		commit(main);
		GitBranchWorkspace.createBranch(main, "feature/look", "HEAD");

		IProject project = mock(IProject.class);
		when(project.getProjectId()).thenReturn("p1");
		when(project.getProjectName()).thenReturn("app");
		when(project.getEngineName()).thenReturn("app");
		this.utility = mockStatic(Utility.class, Mockito.CALLS_REAL_METHODS);
		this.utility.when(() -> Utility.getProject("p1")).thenReturn(project);
		this.utility.when(Utility::getBaseFolder).thenReturn(base.toString());
		this.utility.when(() -> Utility.getDIHelperProperty(anyString())).thenReturn(null);
		this.assets = mockStatic(AssetUtility.class, Mockito.CALLS_REAL_METHODS);
		this.assets.when(() -> AssetUtility.getProjectAppRootFolder("app", "p1"))
				.thenReturn(this.projectFolder.resolve("app_root").toString());
		this.security = mockStatic(SecurityProjectUtils.class);
		this.security.when(() -> SecurityProjectUtils.userCanViewProject(any(), anyString())).thenReturn(true);
		this.security.when(() -> SecurityProjectUtils.userCanEditProject(any(), anyString()))
				.thenAnswer(call -> this.canEdit);
		this.insight = mock(Insight.class);
		User user = new User();
		when(this.insight.getUser()).thenReturn(user);
		when(this.insight.getInsightFolder())
				.thenReturn(Files.createDirectories(base.resolve("InsightCache/i1")).toString());

		// an editor has worked on the branch
		File branchFolder = new File(ProjectSpace.parse(BRANCH).versionFolder());
		Files.writeString(branchFolder.toPath().resolve("assets/py/helper.py"), "secret");
		commit(branchFolder);
		ProjectSpace.parse(BRANCH).commitBack();
	}

	@AfterEach
	void tearDown() {
		this.security.close();
		this.assets.close();
		this.utility.close();
	}

	@Test
	void aBranchIsNotKeptInTheFolderThatIsOpenToViewers() throws Exception {
		Path branchFolder = Path.of(ProjectSpace.parse(BRANCH).versionFolder());

		assertTrue(branchFolder.startsWith(this.projectFolder.resolve("branches")), branchFolder.toString());
		assertEquals("secret", Files.readString(branchFolder.resolve("assets/py/helper.py")));
		assertFalse(Files.exists(this.projectFolder.resolve("app_root/branches")));
	}

	@Test
	void everyFileCommandChecksForEditRightsOnABranch() {
		for (AbstractReactor reactor : List.of(new GetAssetReactor(), new BrowseAssetReactor(),
				new DownloadAssetReactor())) {
			assertThrows(IllegalArgumentException.class, () -> run(reactor, "version/assets/py/helper.py", BRANCH),
					reactor.getClass().getSimpleName());
		}
		assertThrows(IllegalArgumentException.class,
				() -> UploadInputUtility.getFilePath(this.insight, "py/helper.py", BRANCH));
	}

	@Test
	void anEditorReadsTheFileOfTheBranchAndAViewerThePublishedOne() throws Exception {
		assertEquals("live", run(new GetAssetReactor(), "version/assets/py/helper.py", "p1"));
		assertEquals("live", Files.readString(Path.of(UploadInputUtility.getFilePath(this.insight, "py/helper.py", "p1"))));

		this.canEdit = true;
		assertEquals("secret", run(new GetAssetReactor(), "version/assets/py/helper.py", BRANCH));
		assertEquals("secret",
				Files.readString(Path.of(UploadInputUtility.getFilePath(this.insight, "py/helper.py", BRANCH))));
	}

	@ParameterizedTest
	@ValueSource(strings = { "../branches/x/version/assets/py/helper.py", "version/../../branches", "/../branches",
			"version\\..\\..\\branches", "version/.git", "version/.git/refs/heads/feature/look", "/version/./.GIT/config",
			"version//.git/packed-refs" })
	void noPathLeadsFromTheAppToItsBranchesOrGitData(String path) {
		for (AbstractReactor reactor : List.of(new GetAssetReactor(), new BrowseAssetReactor(),
				new DownloadAssetReactor())) {
			assertThrows(IllegalArgumentException.class, () -> run(reactor, path, "p1"),
					reactor.getClass().getSimpleName());
		}
		assertThrows(IllegalArgumentException.class, () -> UploadInputUtility.getFilePath(this.insight, path, "p1"));
		assertThrows(IllegalArgumentException.class,
				() -> UploadInputUtility.getFilePath(this.insight, "INSIGHT_FOLDER/" + path, null));
	}

	@ParameterizedTest
	@ValueSource(strings = { "data.csv", "/sub folder/a..b.csv", ".gitignore", "version/assets/git/notes.md", "" })
	void ordinaryPathsAreLeftAlone(String path) {
		AssetUtility.checkReadPath(path);
	}

	@ParameterizedTest
	@ValueSource(strings = { "", "version" })
	void aDownloadedFolderHasNoGitData(String folder) throws Exception {
		run(new DownloadAssetReactor(), folder.isEmpty() ? null : folder, "p1");

		ArgumentCaptor<InsightFile> file = ArgumentCaptor.forClass(InsightFile.class);
		Mockito.verify(this.insight).addExportFile(anyString(), file.capture());
		try (ZipFile zip = new ZipFile(file.getValue().getFilePath())) {
			String names = zip.stream().map(entry -> entry.getName()).collect(Collectors.joining("\n"));
			assertTrue(names.contains("helper.py"), names);
			assertFalse(names.contains(".git/"), names);
			assertFalse(names.contains("branches"), names);
		}
	}

	@Test
	void savingAndDeletingOnABranchStaysOnTheBranch() throws Exception {
		this.canEdit = true;
		AccessToken login = new AccessToken();
		login.setProvider(AuthProvider.NATIVE);
		login.setId("editor");
		login.setUsername("editor");
		login.setEmail("editor@example.com");
		this.insight.getUser().setAccessToken(login);
		Path branchFolder = Path.of(ProjectSpace.parse(BRANCH).versionFolder());
		Path main = this.projectFolder.resolve("app_root/version");

		SaveAssetReactor save = new SaveAssetReactor();
		save.setInsight(this.insight);
		NounStore nouns = new NounStore("SaveAsset");
		nouns.makeGenRowStruct("fileName").add("version/assets/py/new.py", PixelDataType.CONST_STRING);
		nouns.makeGenRowStruct("content").add("draft", PixelDataType.CONST_STRING);
		nouns.makeGenRowStruct("space").add(BRANCH, PixelDataType.CONST_STRING);
		save.setNounStore(nouns);
		save.execute();
		assertEquals("draft", Files.readString(branchFolder.resolve("assets/py/new.py")));
		assertFalse(Files.exists(main.resolve("assets/py/new.py")));
		assertEquals(tip(branchFolder), tip(main));

		run(new DeleteAssetReactor(), "version/assets/py/helper.py", BRANCH);
		assertFalse(Files.exists(branchFolder.resolve("assets/py/helper.py")));
		assertEquals("live", Files.readString(main.resolve("assets/py/helper.py")));
		assertEquals(tip(branchFolder), tip(main));
	}

	/** The commit the branch is on in a repository. */
	private static String tip(Path folder) throws Exception {
		try (Git git = Git.open(folder.toFile())) {
			return git.getRepository().resolve("refs/heads/feature/look").name();
		}
	}

	@Test
	void onlyEditorsSeeWhichBranchesThereAre() {
		assertThrows(RuntimeException.class, this::branches);

		this.canEdit = true;
		assertEquals(2, ((List<?>) branches().get("branches")).size());
	}

	@SuppressWarnings("unchecked")
	private Map<String, Object> branches() {
		ProjectGitBranchesReactor reactor = new ProjectGitBranchesReactor();
		reactor.setInsight(this.insight);
		NounStore nouns = new NounStore("ProjectGitBranches");
		nouns.makeGenRowStruct("project").add("p1", PixelDataType.CONST_STRING);
		reactor.setNounStore(nouns);
		return (Map<String, Object>) reactor.execute().getValue();
	}

	private Object run(AbstractReactor reactor, String path, String space) {
		reactor.setInsight(this.insight);
		NounStore nouns = new NounStore("asset");
		if (path != null) {
			nouns.makeGenRowStruct("filePath").add(path, PixelDataType.CONST_STRING);
		}
		nouns.makeGenRowStruct("space").add(space, PixelDataType.CONST_STRING);
		reactor.setNounStore(nouns);
		return reactor.execute().getValue();
	}

	private static void commit(File folder) throws Exception {
		try (Git git = Git.open(folder)) {
			git.add().addFilepattern(".").call();
			git.commit().setMessage("work").setAuthor("a", "a@example.com").setSign(false).call();
		}
	}
}
