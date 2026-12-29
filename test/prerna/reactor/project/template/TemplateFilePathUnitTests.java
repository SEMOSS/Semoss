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
package prerna.reactor.project.template;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.AssetUtility;
import prerna.util.Utility;

/**
 * Checks that the template reactors only touch files of the project, whether
 * the path comes from the caller or from the template properties file.
 */
class TemplateFilePathUnitTests {

	private static final String PROJECT_ID = "project-1";
	private static final String PROJECT_NAME = "Reports";

	@TempDir
	Path tempDir;

	private Path assets;
	private Path outside;
	private Insight insight;
	private final List<MockedStatic<?>> mocks = new ArrayList<>();

	@BeforeEach
	void aProjectWithOneTemplateAndAFileOutsideIt() throws IOException {
		Path appRoot = Files.createDirectories(this.tempDir.resolve("project/app_root"));
		this.assets = Files.createDirectories(appRoot.resolve("version/assets"));
		Files.createDirectories(this.assets.resolve("template"));
		this.outside = Files.writeString(this.tempDir.resolve("outside.xlsx"), "secret");
		Files.writeString(this.assets.resolve("template/sales.xlsx"), "sales");
		writeTemplates("sales=/template/sales.xlsx");

		IProject project = mock(IProject.class);
		when(project.getProjectName()).thenReturn(PROJECT_NAME);
		MockedStatic<Utility> utility = opened(mockStatic(Utility.class, CALLS_REAL_METHODS));
		utility.when(() -> Utility.getProject(PROJECT_ID)).thenReturn(project);
		MockedStatic<AssetUtility> folders = opened(mockStatic(AssetUtility.class));
		folders.when(() -> AssetUtility.getProjectAssetsFolder(PROJECT_NAME, PROJECT_ID))
				.thenReturn(this.assets.toString());
		folders.when(() -> AssetUtility.getProjectAppRootFolder(PROJECT_ID)).thenReturn(appRoot.toString());
		folders.when(() -> AssetUtility.getProjectAppRootFolder(PROJECT_NAME, PROJECT_ID))
				.thenReturn(appRoot.toString());
		opened(mockStatic(ClusterUtil.class));
		opened(mockStatic(SecurityProjectUtils.class))
				.when(() -> SecurityProjectUtils.userCanEditProject(any(), eq(PROJECT_ID))).thenReturn(true);

		User user = mock(User.class);
		String insightFolder = Files.createDirectories(this.tempDir.resolve("insight")).toString();
		this.insight = mock(Insight.class);
		when(this.insight.getUser()).thenReturn(user);
		when(this.insight.getInsightFolder()).thenReturn(insightFolder);
	}

	/** Keeps a static mock to close after the test. */
	private <T> MockedStatic<T> opened(MockedStatic<T> mock) {
		this.mocks.add(mock);
		return mock;
	}

	@AfterEach
	void closeMocks() {
		this.mocks.reversed().forEach(MockedStatic::close);
	}

	private void writeTemplates(String line) throws IOException {
		Files.writeString(this.assets.resolve("template/template.properties"), line + "\n");
	}

	private Object run(AbstractReactor reactor, String templateName, String templateFile) {
		NounStore store = new NounStore("all");
		store.makeNoun(ReactorKeysEnum.PROJECT.getKey()).addLiteral(PROJECT_ID);
		store.makeNoun(ReactorKeysEnum.TEMPLATE_NAME.getKey()).addLiteral(templateName);
		store.makeNoun(ReactorKeysEnum.TEMPLATE_FILE.getKey()).addLiteral(templateFile);
		reactor.setNounStore(store);
		reactor.setInsight(this.insight);
		return reactor.execute().getValue();
	}

	@ParameterizedTest
	@ValueSource(strings = { "../../../../outside.xlsx", "/../../../../outside.xlsx", "..\\..\\..\\..\\outside.xlsx" })
	void aPathOutOfTheProjectIsRefused(String templateFile) {
		for (AbstractReactor reactor : List.of(new UpdateTemplateReactor(), new DeleteTemplateReactor())) {
			assertThrows(IllegalArgumentException.class, () -> run(reactor, "sales", templateFile));
		}

		assertTrue(Files.exists(this.outside));
		assertTrue(Files.exists(this.assets.resolve("template/sales.xlsx")));
	}

	@ParameterizedTest
	@ValueSource(strings = { "../../outside.xlsx", "/../../outside.xlsx", "..\\..\\outside.xlsx" })
	void aFileOutOfTheProjectIsNotAddedAsATemplate(String templateFile) {
		// a new template is named from the project folder, two folders below the file
		assertThrows(IllegalArgumentException.class, () -> run(new AddTemplateReactor(), "costs", templateFile));

		assertTrue(Files.exists(this.outside));
		assertEquals(List.of("sales"), List.copyOf(TemplateUtility.getTemplateList(PROJECT_ID).keySet()));
	}

	@Test
	void aStoredPathOutOfTheProjectIsNeitherDeletedNorRead() throws IOException {
		writeTemplates("sales=../../../../outside.xlsx");
		Files.writeString(this.assets.resolve("template/new.xlsx"), "new");

		assertThrows(IllegalArgumentException.class,
				() -> run(new UpdateTemplateReactor(), "sales", "/template/new.xlsx"));
		assertThrows(IllegalArgumentException.class, () -> TemplateUtility.getTemplateFile(PROJECT_ID, "sales"));

		assertTrue(Files.exists(this.outside));
	}

	@ParameterizedTest
	@ValueSource(strings = { "/template/sales.xlsx", "template/sales.xlsx" })
	void aTemplateOfTheProjectIsDeleted(String templateFile) {
		run(new DeleteTemplateReactor(), "sales", templateFile);

		assertFalse(Files.exists(this.assets.resolve("template/sales.xlsx")));
		assertTrue(TemplateUtility.getTemplateList(PROJECT_ID).isEmpty());
	}

	@Test
	void anUpdatedTemplateReplacesTheOldFile() throws IOException {
		Files.writeString(this.assets.resolve("template/new.xlsx"), "new");

		run(new UpdateTemplateReactor(), "sales", "/template/new.xlsx");

		assertFalse(Files.exists(this.assets.resolve("template/sales.xlsx")));
		assertTrue(Files.exists(this.assets.resolve("template/new.xlsx")));
		assertEquals("/template/new.xlsx", TemplateUtility.getTemplateList(PROJECT_ID).get("sales"));
	}

	@Test
	void anAddedTemplateIsFoundFromTheProjectFolder() throws IOException {
		run(new AddTemplateReactor(), "costs", "version/assets/template/sales.xlsx");

		assertEquals(this.assets.toRealPath().resolve("template/sales.xlsx").toString(),
				TemplateUtility.getTemplateFile(PROJECT_ID, "costs"));
	}
}
