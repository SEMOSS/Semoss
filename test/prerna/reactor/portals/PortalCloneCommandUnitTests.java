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
package prerna.reactor.portals;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import prerna.auth.utils.SecurityProjectUtils;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.CmdExecUtil;
import prerna.util.Utility;

/**
 * Checks the git command a portal is cloned with, and what a template from the
 * cloned repository can do.
 */
class PortalCloneCommandUnitTests {

	private static final String PROJECT_ID = "project-1";

	@TempDir
	Path tempDir;

	private Path assets;
	private Insight insight;
	private String template = "<artifactId>${portalName}</artifactId>";
	private MockedConstruction<CmdExecUtil> shells;
	private final List<String> commands = new ArrayList<>();
	private final List<MockedStatic<?>> mocks = new ArrayList<>();

	@BeforeEach
	void aProjectTheUserCanEdit() throws IOException {
		this.assets = Files.createDirectories(this.tempDir.resolve("assets"));
		Path insightFolder = Files.createDirectories(this.tempDir.resolve("insight"));

		IProject project = mock(IProject.class);
		opened(mockStatic(Utility.class,
				call -> "getProject".equals(call.getMethod().getName()) ? project : call.callRealMethod()));
		opened(mockStatic(AssetUtility.class)).when(() -> AssetUtility.getProjectAssetsFolder(PROJECT_ID))
				.thenReturn(this.assets.toString());
		opened(mockStatic(SecurityProjectUtils.class))
				.when(() -> SecurityProjectUtils.userCanEditProject(any(), eq(PROJECT_ID))).thenReturn(true);
		this.shells = mockConstruction(CmdExecUtil.class,
				(shell, context) -> when(shell.executeCommand(anyString())).thenAnswer(call -> {
					this.commands.add(call.getArgument(0));
					cloneTemplates();
					return "";
				}));

		this.insight = mock(Insight.class);
		when(this.insight.getInsightFolder()).thenReturn(insightFolder.toString());
	}

	@AfterEach
	void closeMocks() {
		this.shells.close();
		this.mocks.reversed().forEach(MockedStatic::close);
	}

	@Test
	void theAddressOfThePortalTemplateIsOneArgument() throws IOException {
		NounMetadata made = run(new MakePortalReactor(), Map.of(ReactorKeysEnum.PROJECT.getKey(), PROJECT_ID,
				"portalName", "sales", "client", "org", "archetype", "https://example.com/a.git; id"));

		assertEquals(List.of("git clone -- 'https://example.com/a.git; id' sales"), this.commands);
		assertEquals(PixelDataType.CONST_STRING, made.getNounType());
		assertEquals("<artifactId>sales</artifactId>", Files.readString(this.assets.resolve("portals/sales/pom.xml")));
	}

	@Test
	void aNameOfAPortalTemplateIsOneOfThePlatform() {
		run(new MakePortalReactor(), Map.of(ReactorKeysEnum.PROJECT.getKey(), PROJECT_ID, "portalName", "sales",
				"client", "org", "archetype", "--upload-pack=id"));

		assertEquals(List.of("git clone -- https://github.com/semoss/--upload-pack=id sales"), this.commands);
	}

	@Test
	void aTemplateOfTheRepositoryCannotCreateJavaObjects() {
		this.template = "<#assign run=\"freemarker.template.utility.ObjectConstructor\"?new()>";

		NounMetadata refused = run(new MakePortalReactor(), Map.of(ReactorKeysEnum.PROJECT.getKey(), PROJECT_ID,
				"portalName", "sales", "client", "org", "archetype", "https://example.com/a.git"));

		assertEquals(PixelDataType.ERROR, refused.getNounType());
	}

	private NounMetadata run(AbstractReactor reactor, Map<String, String> inputs) {
		reactor.In();
		inputs.forEach((key, value) -> reactor.getNounStore().makeNoun(key).addLiteral(value));
		reactor.setInsight(this.insight);
		return reactor.execute();
	}

	/** Puts the files of the portal template where git would have cloned them. */
	private void cloneTemplates() throws IOException {
		for (String part : List.of("", "be", "fe")) {
			Path folder = Files.createDirectories(this.assets.resolve("portals/sales").resolve(part));
			Files.writeString(folder.resolve("pom.xml"), this.template);
		}
	}

	/** Keeps a static mock to close after the test. */
	private <T> MockedStatic<T> opened(MockedStatic<T> mock) {
		this.mocks.add(mock);
		return mock;
	}
}
