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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.om.Insight;
import prerna.reactor.security.CatalogDependencySync;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.ValueUtils;

/**
 * An edit of an agent records the agent's dependencies from what the edit
 * saved, once it is saved, and an edit that saves nothing records none. The
 * workspace and security writes are static mocks.
 */
class EditWorkspaceReactorUnitTests {

	private static final String AGENT = "agent1";

	private User user;
	private MockedStatic<SecurityProjectUtils> security;
	private MockedStatic<SecurityCatalogDependencyUtils> dependencies;
	private MockedStatic<CatalogDependencySync> sync;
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

		security = mockStatic(SecurityProjectUtils.class);
		security.when(() -> SecurityProjectUtils.userCanEditProject(user, AGENT)).thenReturn(true);
		dependencies = mockStatic(SecurityCatalogDependencyUtils.class);
		dependencies.when(() -> SecurityCatalogDependencyUtils.recordAfterSave(any(), any())).thenCallRealMethod();
		dependencies.when(() -> SecurityCatalogDependencyUtils.getDependencies(AGENT)).thenReturn(List.of());
		sync = mockStatic(CatalogDependencySync.class);
		workspaces = mockStatic(ModelInferenceLogsUtils.class);
		workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceEntry(AGENT))
				.thenReturn(Map.of("workspace_id", AGENT, "is_active", true));
		workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceResources(AGENT,
				AbstractWorkspaceReactor.SKILL_RESOURCE_TYPE, null)).thenReturn(List.of());
		audit = mockStatic(UserAuditTrailUtils.class);
	}

	@AfterEach
	void cleanup() {
		audit.close();
		workspaces.close();
		sync.close();
		dependencies.close();
		security.close();
	}

	@Test
	void theDependenciesAreRecordedOnceTheAgentIsSaved() {
		NounMetadata saved = edit(Map.of()).execute();

		assertEquals(true, saved.getValue());
		InOrder order = inOrder(ModelInferenceLogsUtils.class, CatalogDependencySync.class);
		order.verify(workspaces, () -> ModelInferenceLogsUtils.updateWorkspaceEntry(eq(AGENT), eq("Research"), any(),
				any(), eq(true), any()));
		order.verify(workspaces, () -> ModelInferenceLogsUtils.updateWorkspaceConfigJson(eq(AGENT), any()));
		order.verify(sync, () -> CatalogDependencySync.syncWorkspace(user, AGENT));
		sync.verify(() -> CatalogDependencySync.syncWorkspace(any(), any()), times(1));
	}

	/**
	 * An edit refused for a value that comes after the tools in the request leaves
	 * the agent, and so its dependencies, as they were.
	 */
	@Test
	void anEditThatIsRefusedRecordsNoDependencies() {
		NounMetadata refused = edit(Map.of(AbstractWorkspaceReactor.USE_DEFAULT_AGENT_TOOLS, "maybe")).execute();

		assertEquals(PixelDataType.ERROR, refused.getNounType());
		workspaces.verify(
				() -> ModelInferenceLogsUtils.updateWorkspaceEntry(any(), any(), any(), any(), anyBoolean(), any()),
				never());
		sync.verifyNoInteractions();
	}

	@Test
	void anEditThatCannotBeSavedRecordsNoDependencies() {
		workspaces.when(
				() -> ModelInferenceLogsUtils.updateWorkspaceEntry(any(), any(), any(), any(), anyBoolean(), any()))
				.thenThrow(new IllegalStateException("The workspace table is locked"));

		NounMetadata failed = edit(Map.of()).execute();

		assertEquals(PixelDataType.ERROR, failed.getNounType());
		sync.verifyNoInteractions();
	}

	/**
	 * The tools and skills are saved before the config json, so they are recorded
	 * when the config json cannot be written.
	 */
	@Test
	void anEditWhoseConfigJsonCannotBeWrittenStillRecordsWhatWasSaved() {
		workspaces.when(() -> ModelInferenceLogsUtils.updateWorkspaceConfigJson(any(), any()))
				.thenThrow(new SQLException("The config json column is too small"));

		NounMetadata saved = edit(Map.of()).execute();

		Map<String, Object> answer = ValueUtils.toStringKeyMap(saved.getValue());
		assertEquals(true, answer.get("success"));
		sync.verify(() -> CatalogDependencySync.syncWorkspace(user, AGENT), times(1));
	}

	@Test
	void dependenciesThatCannotBeRecordedDoNotFailTheEdit() {
		sync.when(() -> CatalogDependencySync.syncWorkspace(any(), any()))
				.thenThrow(new IllegalStateException("Unable to save the dependencies of " + AGENT));

		NounMetadata saved = edit(Map.of()).execute();

		assertEquals(true, saved.getValue());
	}

	/**
	 * An edit of the agent with a name and the values given.
	 *
	 * @param values the other keys of the request, by key
	 * @return the reactor, ready to run
	 */
	private EditWorkspaceReactor edit(Map<String, String> values) {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		NounStore store = new NounStore("edit-workspace-test");
		store.makeNoun(ReactorKeysEnum.WORKSPACE_ID.getKey()).addLiteral(AGENT);
		store.makeNoun(AbstractWorkspaceReactor.NAME).addLiteral("Research");
		values.forEach((key, value) -> store.makeNoun(key).addLiteral(value));
		EditWorkspaceReactor reactor = new EditWorkspaceReactor();
		reactor.setInsight(insight);
		reactor.setNounStore(store);
		return reactor;
	}
}
