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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import prerna.auth.User;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.CatalogAdminSettings.Resource;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.project.api.IProject;
import prerna.util.SystemEngineRegistry;

public class CatalogAdminSettingsUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();
	private CatalogAdminSettings.Loaded settingsBefore;

	@BeforeEach
	void setup() {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertNotNull(securityDb);
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		// The settings are static, so the ones in place are saved here and put back
		// after the test
		settingsBefore = CatalogAdminSettings.loaded;
	}

	@AfterEach
	void cleanup() throws SQLException {
		CatalogAdminSettings.loaded = settingsBefore;
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	@Test
	void testNothingIsKeptForAdminsByDefault() {
		for (Resource resource : Resource.values()) {
			for (Operation operation : Operation.values()) {
				assertFalse(CatalogAdminSettings.adminOnly(resource, operation), resource.setting(operation));
			}
		}
		assertFalse(CatalogAdminSettings.adminOnlyExternalMcp());
	}

	@Test
	void testSettingNames() {
		assertEquals("ADMIN_ONLY_PROJECT_ADD", Resource.PROJECT.setting(Operation.ADD));
		assertEquals("ADMIN_ONLY_SKILL_SET_DISCOVERABLE", Resource.SKILL.setting(Operation.SET_DISCOVERABLE));
		assertEquals("ADMIN_ONLY_AUTOMATION_ADD_ACCESS", Resource.AUTOMATION.setting(Operation.ADD_ACCESS));
		assertEquals("ADMIN_ONLY_DB_SET_PUBLIC", Resource.DATABASE.setting(Operation.SET_PUBLIC));
		assertEquals("ADMIN_ONLY_VENV_DELETE", Resource.VENV.setting(Operation.DELETE));
	}

	@Test
	void testLoadReadsEachSetting() {
		// Only true, in any case and with spaces around it, turns a setting on;
		// false, yes and blank leave it off
		Map<String, String> settings = new HashMap<>();
		settings.put("ADMIN_ONLY_SKILL_ADD", "true");
		settings.put("ADMIN_ONLY_DB_DELETE", " TRUE ");
		settings.put("ADMIN_ONLY_MODEL_ADD_ACCESS", "false");
		settings.put("ADMIN_ONLY_VECTOR_SET_PUBLIC", "yes");
		settings.put("ADMIN_ONLY_STORAGE_SET_DISCOVERABLE", "");

		CatalogAdminSettings.load(settings::get);

		for (Resource resource : Resource.values()) {
			for (Operation operation : Operation.values()) {
				boolean expected = (resource == Resource.SKILL && operation == Operation.ADD)
						|| (resource == Resource.DATABASE && operation == Operation.DELETE);
				assertEquals(expected, CatalogAdminSettings.adminOnly(resource, operation),
						resource.setting(operation));
			}
		}
		assertFalse(CatalogAdminSettings.adminOnlyExternalMcp());
	}

	@Test
	void testLoadReadsTheExternalMcpSetting() {
		assertEquals("ADMIN_ONLY_PROJECT_EXTERNAL_MCP", CatalogAdminSettings.EXTERNAL_MCP_SETTING);

		CatalogAdminSettings.load(Map.of("ADMIN_ONLY_PROJECT_EXTERNAL_MCP", " true ")::get);

		assertTrue(CatalogAdminSettings.adminOnlyExternalMcp());
		// it keeps no operation on any resource for admins
		for (Resource resource : Resource.values()) {
			for (Operation operation : Operation.values()) {
				assertFalse(CatalogAdminSettings.adminOnly(resource, operation), resource.setting(operation));
			}
		}

		CatalogAdminSettings.load(Map.of("ADMIN_ONLY_PROJECT_EXTERNAL_MCP", "false")::get);

		assertFalse(CatalogAdminSettings.adminOnlyExternalMcp());
	}

	@Test
	void testLoadReadsTheExternalAgentSetting() {
		assertFalse(CatalogAdminSettings.adminOnlyExternalAgent());

		CatalogAdminSettings.load(Map.of("ADMIN_ONLY_WORKSPACE_EXTERNAL_AGENT", "true")::get);

		assertTrue(CatalogAdminSettings.adminOnlyExternalAgent());
		assertFalse(CatalogAdminSettings.adminOnlyExternalMcp());
		assertFalse(CatalogAdminSettings.adminOnly(Resource.WORKSPACE, Operation.ADD));
	}

	@Test
	void testProjectTypesUseTheirResource() {
		assertEquals(Resource.PROJECT, Resource.of(IProject.PROJECT_TYPE.BLOCKS));
		assertEquals(Resource.PROJECT, Resource.of(IProject.PROJECT_TYPE.CODE));
		assertEquals(Resource.PROJECT, Resource.of(IProject.PROJECT_TYPE.INSIGHTS));
		assertEquals(Resource.PROJECT, Resource.of(IProject.PROJECT_TYPE.NOTEBOOK));
		assertEquals(Resource.WORKSPACE, Resource.of(IProject.PROJECT_TYPE.WORKSPACE));
		assertEquals(Resource.SKILL, Resource.of(IProject.PROJECT_TYPE.SKILL));
		assertEquals(Resource.AUTOMATION, Resource.of(IProject.PROJECT_TYPE.AUTOMATION));
		// a project with no type is an INSIGHTS project
		assertEquals(Resource.PROJECT, Resource.of((IProject.PROJECT_TYPE) null));
	}

	@Test
	void testProjectSettingsLeaveWorkspacesSkillsAndAutomationsAlone() {
		Map<String, String> settings = new HashMap<>();
		for (Operation operation : Operation.values()) {
			settings.put(Resource.PROJECT.setting(operation), "true");
		}
		settings.put("ADMIN_ONLY_SKILL_DELETE", "true");

		CatalogAdminSettings.load(settings::get);

		for (Operation operation : Operation.values()) {
			assertTrue(CatalogAdminSettings.adminOnly(IProject.PROJECT_TYPE.CODE, operation));
			assertTrue(CatalogAdminSettings.adminOnly(IProject.PROJECT_TYPE.BLOCKS, operation));
			assertTrue(CatalogAdminSettings.adminOnly(IProject.PROJECT_TYPE.INSIGHTS, operation));
			assertTrue(CatalogAdminSettings.adminOnly(IProject.PROJECT_TYPE.NOTEBOOK, operation));
			assertTrue(CatalogAdminSettings.adminOnly((IProject.PROJECT_TYPE) null, operation));
			assertFalse(CatalogAdminSettings.adminOnly(IProject.PROJECT_TYPE.WORKSPACE, operation));
			assertFalse(CatalogAdminSettings.adminOnly(IProject.PROJECT_TYPE.AUTOMATION, operation));
			assertEquals(operation == Operation.DELETE,
					CatalogAdminSettings.adminOnly(IProject.PROJECT_TYPE.SKILL, operation));
		}
	}

	@ParameterizedTest
	@EnumSource(IEngine.CATALOG_TYPE.class)
	void testEngineTypes(IEngine.CATALOG_TYPE type) {
		for (Operation operation : Operation.values()) {
			if (type == IEngine.CATALOG_TYPE.PROJECT) {
				IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
						() -> CatalogAdminSettings.adminOnly(type, operation));
				assertEquals("Admin only configuration must be defined for catalog type = " + type, e.getMessage());
			} else {
				assertFalse(CatalogAdminSettings.adminOnly(type, operation));
			}
		}
	}

	@Test
	void testEachEngineTypeReadsItsOwnSettings() {
		CatalogAdminSettings.load(Map.of("ADMIN_ONLY_GUARDRAIL_SET_PUBLIC", "true")::get);

		assertTrue(CatalogAdminSettings.adminOnly(IEngine.CATALOG_TYPE.GUARDRAIL, Operation.SET_PUBLIC));
		assertFalse(CatalogAdminSettings.adminOnly(IEngine.CATALOG_TYPE.GUARDRAIL, Operation.ADD));
		assertFalse(CatalogAdminSettings.adminOnly(IEngine.CATALOG_TYPE.MODEL, Operation.SET_PUBLIC));
	}

	@Test
	void testAdminOnlyForEngineReadsTheEnginesType() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createEngine("testEngine", "testName", user);
		UnitTestSecurityAuthUtils.createEngine("testModel", "testModelName", IEngine.CATALOG_TYPE.MODEL, user);

		for (Operation operation : Operation.values()) {
			assertFalse(CatalogAdminSettings.adminOnlyForEngine("testEngine", operation));
		}

		CatalogAdminSettings.load(Map.of("ADMIN_ONLY_MODEL_DELETE", "true")::get);

		assertTrue(CatalogAdminSettings.adminOnlyForEngine("testModel", Operation.DELETE));
		assertFalse(CatalogAdminSettings.adminOnlyForEngine("testEngine", Operation.DELETE));
	}

	@Test
	void testAdminOnlyForProjectReadsTheProjectsType() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProjectOfType("codeProject", "Code Project", "CODE", user);
		UnitTestSecurityAuthUtils.createProjectOfType("skillProject", "Skill Project", "SKILL", user);
		// createProject gives the project the type APP, which is not a project type
		UnitTestSecurityAuthUtils.createProject("unknownTypeProject", "Unknown Type Project", user);

		CatalogAdminSettings.load(Map.of("ADMIN_ONLY_PROJECT_ADD_ACCESS", "true")::get);

		assertTrue(CatalogAdminSettings.adminOnlyForProject("codeProject", Operation.ADD_ACCESS));
		assertFalse(CatalogAdminSettings.adminOnlyForProject("skillProject", Operation.ADD_ACCESS));
		// a type this server does not know is an INSIGHTS project
		assertTrue(CatalogAdminSettings.adminOnlyForProject("unknownTypeProject", Operation.ADD_ACCESS));
	}
}
