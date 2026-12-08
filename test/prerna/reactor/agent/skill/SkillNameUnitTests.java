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
package prerna.reactor.agent.skill;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.project.impl.ProjectHelper;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.AssetUtility;

/**
 * The names CreateSkill and CloneSkill give a skill: a name given for it
 * follows the rule for a new project's name, and a clone's default name, made
 * from the source skill's name, always follows it.
 */
class SkillNameUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String INVALID_NAME = "Invalid Name: It must start with a letter and can only contain "
			+ "letters, numbers, and spaces.";

	@TempDir
	Path folder;

	@ParameterizedTest
	@ValueSource(strings = { "Sales.v2", "2024 report", "Sales/Data", "Summarize (v2)" })
	void createSkillRefusesANameAProjectCannotHaveBeforeMakingAnything(String name) {
		assertCreateRefused(name, "Summarize the file.\n");
	}

	@Test
	void createSkillRefusesAFrontmatterNameAProjectCannotHave() {
		assertCreateRefused(null, "---\nname: 2024 report\ndescription: Reports\n---\nWrite the report.\n");
	}

	@ParameterizedTest
	@ValueSource(strings = { "Sales.v2", "2024 report", "Sales/Data", "Summarize (v2)" })
	void cloneSkillRefusesANameAProjectCannotHaveBeforeCopyingAnything(String name) throws Exception {
		try (MockedStatic<SkillProjects> skills = theProjectIsASkillNamed("Sales");
				MockedStatic<ProjectHelper> projects = Mockito.mockStatic(ProjectHelper.class)) {
			IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
					() -> run(new CloneSkillReactor(), anOwnerWhoIsNotAnAdmin(),
							Map.of("skillId", PROJECT, "catalogName", name)));

			assertEquals(INVALID_NAME, refusal.getMessage());
			projects.verifyNoInteractions();
		}
	}

	@Test
	void cloneSkillLeavesOutOfTheDefaultNameTheCharactersANameCannotHold() throws Exception {
		User user = anOwnerWhoIsNotAnAdmin();
		String expectedName = "Q3 report draft v2 Copy";
		try (MockedStatic<SkillProjects> skills = theProjectIsASkillNamed("Q3 report (draft).v2");
				MockedStatic<ProjectHelper> projects = Mockito.mockStatic(ProjectHelper.class);
				MockedStatic<AssetUtility> assets = Mockito.mockStatic(AssetUtility.class);
				MockedStatic<UserAuditTrailUtils> audit = Mockito.mockStatic(UserAuditTrailUtils.class)) {
			assets.when(() -> AssetUtility.getProjectAssetsFolder(anyString()))
					.thenReturn(this.folder.resolve("clone").toString());

			NounMetadata result = run(new CloneSkillReactor(), user, Map.of("skillId", PROJECT));

			assertEquals(expectedName, ((Map<?, ?>) result.getValue()).get("name"));
			projects.verify(() -> ProjectHelper.createSkillProject(anyString(), eq(expectedName), eq(false), isNull(),
					isNull(), eq(user), any()));
		}
	}

	/**
	 * Checks that CreateSkill refuses the name with the message the create reactors
	 * give, before any project is made.
	 *
	 * @param name    the name given, or null to use the frontmatter's
	 * @param content the skill's SKILL.md
	 */
	private void assertCreateRefused(String name, String content) {
		User user = anOwnerWhoIsNotAnAdmin();
		try (MockedStatic<ProjectHelper> projects = Mockito.mockStatic(ProjectHelper.class)) {
			IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
					() -> CreateSkillReactor.create(user, content, name, "Summaries"));

			assertEquals(INVALID_NAME, refusal.getMessage());
			projects.verifyNoInteractions();
		}
	}

	/**
	 * Makes the test project a skill with the given name, whose SKILL.md is in a
	 * folder of its own.
	 *
	 * @param name the skill's name
	 * @return the mocked skill projects, to close after the test
	 * @throws Exception when the skill's folder cannot be written
	 */
	private MockedStatic<SkillProjects> theProjectIsASkillNamed(String name) throws Exception {
		Path skillDir = Files.createDirectories(this.folder.resolve("source"));
		Files.writeString(skillDir.resolve(Skill.SKILL_FILE), "Write the report.\n");
		SkillProjects.SkillInfo source = new SkillProjects.SkillInfo(PROJECT, name, name, "Reports", name, skillDir,
				true);
		MockedStatic<SkillProjects> skills = Mockito.mockStatic(SkillProjects.class);
		skills.when(() -> SkillProjects.isSkillProject(PROJECT)).thenReturn(true);
		skills.when(() -> SkillProjects.resolve(PROJECT)).thenReturn(source);
		return skills;
	}
}
