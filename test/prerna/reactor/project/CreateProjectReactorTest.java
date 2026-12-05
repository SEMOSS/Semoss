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
/*******************************************************************************
 * Copyright 2015 Defense Health Agency (DHA)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 *******************************************************************************/
package prerna.reactor.project;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.project.impl.ProjectRemoteMCP;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.UploadUtilities;

/**
 * Verifies that {@link CreateProjectReactor} accepts only CODE / BLOCKS /
 * INSIGHTS project types and rejects WORKSPACE / SKILL / NOTEBOOK with a clear
 * error directing the caller at the type-specific reactor.
 *
 * <p>
 * WORKSPACE and SKILL projects have additional persistence requirements
 * (inference-tracking WORKSPACE row + WORKSPACE_RESOURCE links for workspaces;
 * skill-metadata wiring for skills) that {@code CreateProject} does not
 * perform. Leaving those paths open let callers create half-materialized
 * projects that downstream readers couldn't see — see the AgentPicker bug
 * that motivated this guard.
 *
 * <p>
 * It also covers the external MCP a project can be created with: the endpoint
 * and the user's right to set it are checked before the project exists.
 */
class CreateProjectReactorTest {

	private static final String ENDPOINT = "https://mcp.example.com/mcp";

	private CreateProjectReactor reactor;
	private Insight insight;
	private User user;

	@BeforeEach
	void setUp() {
		reactor = new CreateProjectReactor();
		reactor.setNounStore(new NounStore("test"));
		insight = mock(Insight.class);
		user = mock(User.class);
		reactor.setInsight(insight);
		// organizeKeys keeps the values already in keyValue, so the tests put their
		// inputs there directly
		reactor.keyValue = new HashMap<>();
		when(insight.getUser()).thenReturn(user);
	}

	private void setKeys(String name, String projectType) {
		reactor.keyValue.put(ReactorKeysEnum.CATALOG_NAME.getKey(), name);
		if (projectType != null) {
			reactor.keyValue.put(ReactorKeysEnum.PROJECT_TYPE.getKey(), projectType);
		}
		reactor.keyValue.put(ReactorKeysEnum.GLOBAL.getKey(), "false");
	}

	// ---------- rejected types ----------

	@Test
	void rejectsWorkspaceType() {
		setKeys("MyProject", "WORKSPACE");
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> reactor.execute());
		assertTrue(ex.getMessage().contains("WORKSPACE"),
				"error must name the rejected type — actual: " + ex.getMessage());
		assertTrue(ex.getMessage().contains("AddWorkspace"),
				"error must point caller at AddWorkspace — actual: " + ex.getMessage());
	}

	@Test
	void rejectsSkillType() {
		setKeys("MyProject", "SKILL");
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> reactor.execute());
		assertTrue(ex.getMessage().contains("SKILL"),
				"error must name the rejected type — actual: " + ex.getMessage());
		assertTrue(ex.getMessage().contains("CreateSkill"),
				"error must point caller at CreateSkill — actual: " + ex.getMessage());
	}

	@Test
	void rejectsNotebookType() {
		setKeys("MyProject", "NOTEBOOK");
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> reactor.execute());
		assertTrue(ex.getMessage().contains("NOTEBOOK"),
				"error must name the rejected type — actual: " + ex.getMessage());
		assertTrue(ex.getMessage().contains("CreateNotebook"),
				"error must point caller at CreateNotebook — actual: " + ex.getMessage());
	}

	@Test
	void rejectsUnknownProjectTypeWithAllowedListInMessage() {
		setKeys("MyProject", "NOT_A_REAL_TYPE");
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> reactor.execute());
		assertTrue(ex.getMessage().contains("NOT_A_REAL_TYPE"));
		assertTrue(ex.getMessage().contains("CODE"));
		assertTrue(ex.getMessage().contains("BLOCKS"));
		assertTrue(ex.getMessage().contains("INSIGHTS"));
	}

	@Test
	void rejectsWorkspaceTypeRegardlessOfCasing() {
		// PROJECT_TYPE.valueOf is case-sensitive; lowercase falls through to
		// the unknown-type catch and still rejects. Confirms callers can't
		// sneak WORKSPACE through with a casing trick.
		setKeys("MyProject", "workspace");
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> reactor.execute());
		assertTrue(ex.getMessage().contains("workspace") || ex.getMessage().contains("Invalid"),
				"error must reject the lowercase variant — actual: " + ex.getMessage());
	}

	// ---------- name validation precedes type checks ----------

	@Test
	void invalidNameStillRejectedBeforeTypeCheck() {
		// Name validation lives upstream of the type check; confirm the
		// bad-name path still triggers and we haven't reordered it.
		setKeys("123 bad name starts with digit", "WORKSPACE");
		IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> reactor.execute());
		assertTrue(ex.getMessage().contains("Invalid Name"));
	}

	// ---------- external MCP ----------

	@Test
	void anExternalMcpFromANonAdminIsRefusedBeforeTheProjectIsCreated() {
		setKeys("MyProject", "CODE");
		reactor.keyValue.put(ReactorKeysEnum.MCP_ENDPOINT.getKey(), ENDPOINT);
		// ProjectHelper is mocked so the test can check that no project is created
		try (MockedStatic<CatalogAdminSettings> settings = Mockito.mockStatic(CatalogAdminSettings.class);
				MockedStatic<SecurityAdminUtils> admins = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<ProjectHelper> helper = Mockito.mockStatic(ProjectHelper.class)) {
			settings.when(CatalogAdminSettings::adminOnlyExternalMcp).thenReturn(true);
			admins.when(() -> SecurityAdminUtils.userIsAdmin(user)).thenReturn(false);

			SemossPixelException refusal = assertThrows(SemossPixelException.class, () -> reactor.execute());

			assertEquals("Only admins can point a project at an external MCP server", refusal.getMessage());
			helper.verifyNoInteractions();
		}
	}

	@Test
	void anExternalMcpEndpointThatIsNotAUrlIsRefusedBeforeTheProjectIsCreated() {
		setKeys("MyProject", "CODE");
		reactor.keyValue.put(ReactorKeysEnum.MCP_ENDPOINT.getKey(), "ftp://mcp.example.com/mcp");
		// The mocked settings leave the external MCP open to everyone, so only the
		// url check can refuse the call
		try (MockedStatic<CatalogAdminSettings> settings = Mockito.mockStatic(CatalogAdminSettings.class);
				MockedStatic<ProjectHelper> helper = Mockito.mockStatic(ProjectHelper.class)) {
			assertThrows(IllegalArgumentException.class, () -> reactor.execute());

			helper.verifyNoInteractions();
		}
	}

	@Test
	void anExternalMcpCredentialWithoutAnEndpointIsRefused() {
		setKeys("MyProject", "CODE");
		reactor.keyValue.put(ReactorKeysEnum.MCP_AUTH_TOKEN.getKey(), "secret-token");
		try (MockedStatic<ProjectHelper> helper = Mockito.mockStatic(ProjectHelper.class)) {
			IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class, () -> reactor.execute());

			assertTrue(refusal.getMessage().contains("mcpEndpoint"), refusal.getMessage());
			helper.verifyNoInteractions();
		}
	}

	@Test
	void aProjectIsCreatedWithItsExternalMcpInOneCall() {
		setKeys("MyProject", "CODE");
		reactor.keyValue.put(ReactorKeysEnum.MCP_ENDPOINT.getKey(), ENDPOINT);
		reactor.keyValue.put(ReactorKeysEnum.MCP_AUTH_SCHEME.getKey(), "Basic");
		reactor.keyValue.put(ReactorKeysEnum.MCP_AUTH_TOKEN.getKey(), "secret-token");
		IProject project = newProject();
		// generateNewProject returns the mocked project, ProjectRemoteMCP only
		// records its calls, and the return data and audit row need no database
		try (MockedStatic<ProjectHelper> helper = Mockito.mockStatic(ProjectHelper.class);
				MockedStatic<ProjectRemoteMCP> remote = Mockito.mockStatic(ProjectRemoteMCP.class);
				MockedStatic<UploadUtilities> uploads = Mockito.mockStatic(UploadUtilities.class);
				MockedStatic<UserAuditTrailUtils> audit = Mockito.mockStatic(UserAuditTrailUtils.class)) {
			helper.when(() -> ProjectHelper.generateNewProject(eq("MyProject"), eq(IProject.PROJECT_TYPE.CODE),
					eq(false), any(), any(), eq(user), any())).thenReturn(project);

			NounMetadata result = reactor.execute();

			remote.verify(() -> ProjectRemoteMCP.requireUserCanSet(user, ENDPOINT, null));
			remote.verify(() -> ProjectRemoteMCP.save(project, ENDPOINT, "Basic", "secret-token"));
			assertTrue(result.getAdditionalReturn().isEmpty());
		}
	}

	@Test
	void aProjectWhoseExternalMcpCannotBeSavedIsReturnedWithAWarning() {
		setKeys("MyProject", "CODE");
		reactor.keyValue.put(ReactorKeysEnum.MCP_ENDPOINT.getKey(), ENDPOINT);
		IProject project = newProject();
		try (MockedStatic<ProjectHelper> helper = Mockito.mockStatic(ProjectHelper.class);
				MockedStatic<ProjectRemoteMCP> remote = Mockito.mockStatic(ProjectRemoteMCP.class);
				MockedStatic<UploadUtilities> uploads = Mockito.mockStatic(UploadUtilities.class);
				MockedStatic<UserAuditTrailUtils> audit = Mockito.mockStatic(UserAuditTrailUtils.class)) {
			helper.when(() -> ProjectHelper.generateNewProject(eq("MyProject"), eq(IProject.PROJECT_TYPE.CODE),
					eq(false), any(), any(), eq(user), any())).thenReturn(project);
			remote.when(() -> ProjectRemoteMCP.save(project, ENDPOINT, null, null))
					.thenThrow(new IllegalArgumentException("disk full"));

			NounMetadata result = reactor.execute();

			assertEquals(1, result.getAdditionalReturn().size());
			NounMetadata warning = result.getAdditionalReturn().get(0);
			assertTrue(warning.getOpType().contains(PixelOperationType.WARNING));
			assertTrue(String.valueOf(warning.getValue()).contains("could not be saved"));
			assertTrue(String.valueOf(warning.getValue()).contains("disk full"));
		}
	}

	private static IProject newProject() {
		IProject project = mock(IProject.class);
		when(project.getProjectId()).thenReturn("newProject");
		return project;
	}
}
