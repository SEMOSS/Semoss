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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.cache.InsightCacheUtility;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.impl.InsightAdministrator;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.project.api.IProject;
import prerna.project.api.IProject.PROJECT_TYPE;
import prerna.reactor.insights.AbstractInsightReactor;
import prerna.sablecc2.PixelUtility;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.VarStore;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.FileSystemUtil;
import prerna.util.MosfetSyncHelper;
import prerna.util.Utility;
import prerna.util.git.GitRepoUtils;

/**
 * What happens when an insight is saved but a file that belongs to it, or its
 * git history, is not: the user is told about the files, and the insight still
 * goes to cloud storage.
 */
class InsightSaveWarningsUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String NO_RECIPE_FILE = "The insight is saved, but its recipe file could not be written";
	private static final String NO_FILES = "The insight is saved, but its files could not be copied to it";

	@TempDir
	private Path folder;

	private boolean recipeFileFails;
	private boolean copyFails;
	private boolean gitFails;

	@BeforeEach
	void addTheFoldersOfTheInsights() throws Exception {
		Files.createDirectories(this.folder.resolve("version").resolve(INSIGHT));
		Files.createDirectories(this.folder.resolve("open insight"));
	}

	@Test
	void aSavedInsightHasNoWarnings() throws Exception {
		assertEquals(List.of(), warningsOf(new SaveInsightReactor(), "a new insight"));
		assertEquals(List.of(), warningsOf(new UpdateInsightReactor(), "an insight"));
	}

	@Test
	void theUserIsToldThatTheRecipeFileOfANewInsightIsMissing() throws Exception {
		this.recipeFileFails = true;

		assertEquals(List.of(NO_RECIPE_FILE), warningsOf(new SaveInsightReactor(), "a new insight"));
	}

	@Test
	void theUserIsToldThatTheRecipeFileOfAnUpdatedInsightIsOld() throws Exception {
		this.recipeFileFails = true;

		assertEquals(List.of(NO_RECIPE_FILE), warningsOf(new UpdateInsightReactor(), "an insight"));
	}

	@Test
	void theUserIsToldThatTheFilesOfANewInsightAreMissing() throws Exception {
		this.copyFails = true;

		assertEquals(List.of(NO_FILES), warningsOf(new SaveInsightReactor(), "a new insight"));
	}

	@Test
	void anInsightIsSavedWhenTheProjectsGitRepositoryCannotBeOpened() throws Exception {
		this.gitFails = true;

		assertEquals(List.of(), warningsOf(new SaveInsightReactor(), "a new insight"));
		assertEquals(List.of(), warningsOf(new UpdateInsightReactor(), "an insight"));
	}

	/**
	 * Saves an insight as its owner, checks that it goes to cloud storage, and
	 * reads the warnings that come back with it. The security database is real; the
	 * insights database, git and cloud storage are mocks.
	 */
	private List<Object> warningsOf(AbstractInsightReactor reactor, String insightName) throws Exception {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(this.owner);
		when(insight.getVarStore()).thenReturn(mock(VarStore.class));
		when(insight.getInsightFolder()).thenReturn(this.folder.resolve("open insight").toString());
		IProject project = mock(IProject.class);
		when(project.getProjectId()).thenReturn(PROJECT);
		when(project.getProjectName()).thenReturn(PROJECT);
		when(project.getProjectType()).thenReturn(PROJECT_TYPE.INSIGHTS);

		NounStore nouns = new NounStore("all");
		Map.of(ReactorKeysEnum.PROJECT, PROJECT, ReactorKeysEnum.ID, INSIGHT, ReactorKeysEnum.INSIGHT_NAME, insightName,
				ReactorKeysEnum.RECIPE, "1 + 1;").forEach((key, value) -> {
					GenRowStruct values = nouns.makeGenRowStruct(key.getKey());
					values.add(value, PixelDataType.CONST_STRING);
				});
		reactor.setInsight(insight);
		reactor.setNounStore(nouns);
		ThreadStore.setUser(this.owner);

		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				MockedStatic<AssetUtility> assets = mockStatic(AssetUtility.class);
				MockedStatic<ClusterUtil> cloud = mockStatic(ClusterUtil.class);
				MockedStatic<GitRepoUtils> git = mockStatic(GitRepoUtils.class);
				MockedStatic<InsightCacheUtility> cache = mockStatic(InsightCacheUtility.class);
				MockedStatic<PixelUtility> pixels = mockStatic(PixelUtility.class);
				MockedStatic<MosfetSyncHelper> recipeFile = mockStatic(MosfetSyncHelper.class);
				MockedStatic<FileSystemUtil> files = mockStatic(FileSystemUtil.class, CALLS_REAL_METHODS);
				MockedConstruction<InsightAdministrator> databases = mockConstruction(InsightAdministrator.class)) {
			utility.when(() -> Utility.getProject(PROJECT)).thenReturn(project);
			assets.when(() -> AssetUtility.getProjectVersionFolder(PROJECT, PROJECT))
					.thenReturn(this.folder.resolve("version").toString());
			pixels.when(() -> PixelUtility.getDatabaseIds(any(), any(List.class))).thenReturn(Set.of());
			pixels.when(() -> PixelUtility.appendPreAppliedParameter(any(), any()))
					.thenAnswer(call -> call.getArgument(1));
			if (this.recipeFileFails) {
				recipeFile.when(() -> MosfetSyncHelper.makeMosfitFile(anyString(), anyString(), anyString(),
						anyString(), anyString(), any(), anyBoolean(), anyBoolean(), anyInt(), any(), any(),
						anyBoolean(), any(), any(), any(), anyBoolean())).thenThrow(new IOException("Disk full"));
			}
			if (this.gitFails) {
				git.when(() -> GitRepoUtils.addSpecificFiles(anyString(), any(List.class)))
						.thenThrow(new IllegalArgumentException("Unable to connect to the Git repository"));
			}
			if (this.copyFails) {
				files.when(() -> FileSystemUtil.copyDirectory(any(), any(), anyString()))
						.thenThrow(new IOException("Disk full"));
			}

			NounMetadata saved = reactor.execute();

			cloud.verify(() -> ClusterUtil.pushProjectFolder(eq(project), anyString(), anyString()));
			return saved.getAdditionalReturn().stream()
					.filter(each -> each.getOpType().contains(PixelOperationType.WARNING)).map(NounMetadata::getValue)
					.toList();
		}
	}

}
