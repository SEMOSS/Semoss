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
package prerna.engine.impl.model.inferencetracking.reactors.workspaces;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.PersonaWorkspaces;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.reactor.security.CatalogDependencySync;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.UserAuditTrailUtils;

/**
 * Checks that a user can make multiple Digital Twins and each agent is marked,
 * so it can only be shared with named people. The project, workspace and
 * security writes are static mocks.
 */
class AddDigitalTwinReactorUnitTests {

	private User user;
	private MockedStatic<PersonaWorkspaces> personas;
	private MockedStatic<SecurityProjectUtils> security;
	private MockedStatic<SecurityCatalogDependencyUtils> dependencies;
	private MockedStatic<CatalogDependencySync> sync;
	private MockedStatic<ProjectHelper> projects;
	private MockedStatic<ModelInferenceLogsUtils> workspaces;
	private MockedStatic<UserAuditTrailUtils> audit;

	@BeforeEach
	void setup() {
		user = new User();
		user.setPrimaryLogin(AuthProvider.NATIVE);
		AccessToken token = new AccessToken();
		token.setId("ownerid");
		token.setProvider(AuthProvider.NATIVE);
		user.setAccessToken(token);

		personas = mockStatic(PersonaWorkspaces.class);
		security = mockStatic(SecurityProjectUtils.class);
		dependencies = mockStatic(SecurityCatalogDependencyUtils.class);
		dependencies.when(() -> SecurityCatalogDependencyUtils.recordAfterSave(any(), any())).thenCallRealMethod();
		sync = mockStatic(CatalogDependencySync.class);
		projects = mockStatic(ProjectHelper.class);
		workspaces = mockStatic(ModelInferenceLogsUtils.class);
		audit = mockStatic(UserAuditTrailUtils.class);
	}

	@AfterEach
	void cleanup() {
		audit.close();
		workspaces.close();
		projects.close();
		sync.close();
		dependencies.close();
		security.close();
		personas.close();
	}

	@Test
	void theNewAgentIsMarkedAsATwin() {
		NounMetadata created = twinNamed("My Twin").execute();

		assertEquals(PixelDataType.CONST_STRING, created.getNounType());
		String twinId = (String) created.getValue();
		// made as any agent is: a private workspace project
		projects.verify(() -> ProjectHelper.createWorkspaceProject(eq(twinId), eq("My Twin"),
				eq(IProject.PROJECT_TYPE.WORKSPACE), eq(false), isNull(), isNull(), eq(user), any()));
		security.verify(() -> SecurityProjectUtils.markDigitalTwin(any(), eq(twinId)));
		InOrder order = inOrder(ModelInferenceLogsUtils.class, CatalogDependencySync.class);
		order.verify(workspaces, () -> ModelInferenceLogsUtils.createNewWorkspaceEntry(eq(twinId), any(), any(), any(),
				any(), any(), any()));
		order.verify(sync, () -> CatalogDependencySync.syncWorkspace(user, twinId));
	}

	@Test
	void aUserCanCreateMultipleIndependentTwins() {
		NounMetadata second = twinNamed("Another Twin").execute();
		NounMetadata third = twinNamed("Research Twin").execute();

		assertEquals(PixelDataType.CONST_STRING, second.getNounType());
		assertEquals(PixelDataType.CONST_STRING, third.getNounType());
		assertNotEquals(second.getValue(), third.getValue());
		for (NounMetadata created : List.of(second, third)) {
			String twinId = (String) created.getValue();
			projects.verify(() -> ProjectHelper.createWorkspaceProject(eq(twinId), any(),
					eq(IProject.PROJECT_TYPE.WORKSPACE), eq(false), isNull(), isNull(), eq(user), any()));
			security.verify(() -> SecurityProjectUtils.markDigitalTwin(any(), eq(twinId)));
		}
	}

	@Test
	void atCapacityNothingIsCreated() {
		personas.when(() -> PersonaWorkspaces.requireCapacity(user)).thenThrow(new IllegalArgumentException("Full"));
		assertThrows(IllegalArgumentException.class, () -> twinNamed("Sixth Twin").execute());
		projects.verifyNoInteractions();
		workspaces.verifyNoInteractions();
		security.verifyNoInteractions();
	}

	@Test
	void losingTheLastSlotDuringCreationRollsBackTheUnmarkedProject() throws Exception {
		IProject project = mock(IProject.class);
		projects.when(() -> ProjectHelper.createWorkspaceProject(any(), any(), any(), anyBoolean(), any(), any(), any(),
				any())).thenReturn(project);
		security.when(() -> SecurityProjectUtils.markDigitalTwin(eq(user), any()))
				.thenThrow(new IllegalArgumentException("Full"));
		assertEquals(PixelDataType.ERROR, twinNamed("Another Twin").execute().getNounType());
		security.verify(() -> SecurityProjectUtils.deleteProject(eq(user), any()));
		workspaces.verify(() -> ModelInferenceLogsUtils.deleteWorkspaceEntry(any()));
		verify(project).delete();
		sync.verifyNoInteractions();
	}

	@Test
	void anAgentThatCouldNotBeMadeIsNotMarked() {
		projects.when(() -> ProjectHelper.createWorkspaceProject(any(), any(), any(), anyBoolean(), any(), any(), any(),
				any())).thenThrow(new IllegalStateException("No room left"));

		NounMetadata failed = twinNamed("My Twin").execute();

		assertEquals(PixelDataType.ERROR, failed.getNounType());
		security.verify(() -> SecurityProjectUtils.markDigitalTwin(any(), any()), never());
		sync.verifyNoInteractions();
	}

	@Test
	void creatingATwinStillRequiresASignedInUser() {
		user = null;
		assertThrows(SemossPixelException.class, () -> twinNamed("My Twin").execute());
		projects.verifyNoInteractions();
		security.verifyNoInteractions();
	}

	private AddDigitalTwinReactor twinNamed(String name) {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		NounStore store = new NounStore("add-digital-twin-test");
		store.makeGenRowStruct(AbstractWorkspaceReactor.NAME).addLiteral(name);
		AddDigitalTwinReactor reactor = new AddDigitalTwinReactor();
		reactor.setInsight(insight);
		reactor.setNounStore(store);
		return reactor;
	}
}
