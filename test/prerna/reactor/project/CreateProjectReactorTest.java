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
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.project.impl.ProjectRemoteMCP;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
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
 * It also covers the external MCP a project can be created with: the reactor
 * checks the endpoint before the project exists and hands the server to
 * {@link ProjectHelper}, which writes it into the project's first smss.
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
	void anExternalMcpEndpointThatIsNotAUrlIsRefusedBeforeTheProjectIsCreated() {
		setKeys("MyProject", "CODE");
		reactor.keyValue.put(ReactorKeysEnum.MCP_ENDPOINT.getKey(), "ftp://mcp.example.com/mcp");
		try (MockedStatic<ProjectHelper> helper = Mockito.mockStatic(ProjectHelper.class)) {
			IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class, () -> reactor.execute());

			assertEquals("The remote MCP endpoint must be an absolute http or https url", refusal.getMessage());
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
		reactor.keyValue.put(ReactorKeysEnum.MCP_ENDPOINT.getKey(), " " + ENDPOINT + " ");
		reactor.keyValue.put(ReactorKeysEnum.MCP_AUTH_SCHEME.getKey(), "Basic");
		reactor.keyValue.put(ReactorKeysEnum.MCP_AUTH_TOKEN.getKey(), "secret-token");
		IProject project = newProject();
		// generateNewProject returns the mocked project only when it is handed the
		// trimmed server, and the return data and audit row need no database
		try (MockedStatic<ProjectHelper> helper = Mockito.mockStatic(ProjectHelper.class);
				MockedStatic<UploadUtilities> uploads = Mockito.mockStatic(UploadUtilities.class);
				MockedStatic<UserAuditTrailUtils> audit = Mockito.mockStatic(UserAuditTrailUtils.class)) {
			helper.when(() -> ProjectHelper.generateNewProject(eq("MyProject"), eq(IProject.PROJECT_TYPE.CODE),
					eq(false), any(), any(), eq(new ProjectRemoteMCP.ExternalServer(ENDPOINT, "Basic", "secret-token")),
					eq(user), any())).thenReturn(project);

			NounMetadata result = reactor.execute();

			assertEquals(PixelOperationType.MARKET_PLACE_ADDITION, result.getOpType().get(0));
			assertTrue(result.getAdditionalReturn().isEmpty());
		}
	}

	@Test
	void aProjectWithoutAnExternalMcpIsCreatedWithNone() {
		setKeys("MyProject", "CODE");
		IProject project = newProject();
		try (MockedStatic<ProjectHelper> helper = Mockito.mockStatic(ProjectHelper.class);
				MockedStatic<UploadUtilities> uploads = Mockito.mockStatic(UploadUtilities.class);
				MockedStatic<UserAuditTrailUtils> audit = Mockito.mockStatic(UserAuditTrailUtils.class)) {
			helper.when(() -> ProjectHelper.generateNewProject(eq("MyProject"), eq(IProject.PROJECT_TYPE.CODE),
					eq(false), any(), any(), isNull(), eq(user), any())).thenReturn(project);

			NounMetadata result = reactor.execute();

			assertTrue(result.getAdditionalReturn().isEmpty());
		}
	}

	private static IProject newProject() {
		IProject project = mock(IProject.class);
		when(project.getProjectId()).thenReturn("newProject");
		return project;
	}
}
