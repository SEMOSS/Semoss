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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.usertracking.UserTrackingUtils;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

/**
 * The reactor deletes a workspace its user owns, and refuses any other kind of
 * project the user owns. The security, workspace and project lookups are static
 * mocks.
 */
class DeleteWorkspaceReactorUnitTests {

	private static final String PROJECT_ID = "project1";

	private final IProject project = mock(IProject.class);
	private User user;
	private MockedStatic<SecurityProjectUtils> projects;
	private MockedStatic<AbstractSecurityUtils> security;
	private MockedStatic<Utility> utility;
	private MockedStatic<ModelInferenceLogsUtils> workspaces;
	private MockedStatic<UploadUtilities> uploads;
	private MockedStatic<UserTrackingUtils> tracking;
	private MockedStatic<UserAuditTrailUtils> audit;

	@BeforeEach
	void setup() {
		user = new User();
		user.setPrimaryLogin(AuthProvider.NATIVE);
		AccessToken token = new AccessToken();
		token.setId("ownerid");
		token.setProvider(AuthProvider.NATIVE);
		user.setAccessToken(token);

		when(project.getProjectId()).thenReturn(PROJECT_ID);
		projects = mockStatic(SecurityProjectUtils.class);
		projects.when(() -> SecurityProjectUtils.userIsOwner(user, PROJECT_ID)).thenReturn(true);
		security = mockStatic(AbstractSecurityUtils.class);
		security.when(() -> AbstractSecurityUtils.containsProjectId(PROJECT_ID)).thenReturn(true);
		// Only getProject is replaced, so the reactor's other Utility calls run as
		// they do on the server
		utility = mockStatic(Utility.class,
				invocation -> "getProject".equals(invocation.getMethod().getName()) ? project
						: invocation.callRealMethod());
		workspaces = mockStatic(ModelInferenceLogsUtils.class);
		uploads = mockStatic(UploadUtilities.class);
		tracking = mockStatic(UserTrackingUtils.class);
		audit = mockStatic(UserAuditTrailUtils.class);
	}

	@AfterEach
	void cleanup() {
		audit.close();
		tracking.close();
		uploads.close();
		workspaces.close();
		utility.close();
		security.close();
		projects.close();
	}

	@Test
	void anOwnedProjectThatIsNotAWorkspaceIsNotDeleted() throws Exception {
		when(project.getProjectType()).thenReturn(IProject.PROJECT_TYPE.CODE);

		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> deleteWorkspace().execute());

		assertEquals("Project " + PROJECT_ID + " is not a workspace", refusal.getMessage());
		workspaces.verify(() -> ModelInferenceLogsUtils.deleteWorkspaceEntry(any()), never());
		projects.verify(() -> SecurityProjectUtils.deleteProject(any(), any()), never());
		verify(project, never()).delete();
	}

	@Test
	void anOwnedWorkspaceIsDeleted() throws Exception {
		when(project.getProjectType()).thenReturn(IProject.PROJECT_TYPE.WORKSPACE);

		NounMetadata deleted = deleteWorkspace().execute();

		assertEquals(true, deleted.getValue());
		workspaces.verify(() -> ModelInferenceLogsUtils.deleteWorkspaceEntry(PROJECT_ID));
		projects.verify(() -> SecurityProjectUtils.deleteProject(user, PROJECT_ID));
		verify(project).delete();
	}

	private DeleteWorkspaceReactor deleteWorkspace() {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		NounStore store = new NounStore("delete-workspace-test");
		store.makeGenRowStruct(ReactorKeysEnum.WORKSPACE_ID.getKey()).addLiteral(PROJECT_ID);
		DeleteWorkspaceReactor reactor = new DeleteWorkspaceReactor();
		reactor.setInsight(insight);
		reactor.setNounStore(store);
		return reactor;
	}
}
