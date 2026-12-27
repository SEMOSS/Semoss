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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

import org.json.JSONObject;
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
				any(), eq(true), any(), any()));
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
		workspaces.verify(() -> ModelInferenceLogsUtils.updateWorkspaceEntry(any(), any(), any(), any(), anyBoolean(),
				any(), any()), never());
		sync.verifyNoInteractions();
	}

	@Test
	void anEditThatCannotBeSavedRecordsNoDependencies() {
		workspaces.when(() -> ModelInferenceLogsUtils.updateWorkspaceEntry(any(), any(), any(), any(), anyBoolean(),
				any(), any())).thenThrow(new IllegalStateException("The workspace table is locked"));

		NounMetadata failed = edit(Map.of()).execute();

		assertEquals(PixelDataType.ERROR, failed.getNounType());
		sync.verifyNoInteractions();
	}

	/**
	 * The config json is saved in the same write as the workspace row, as a change
	 * to the stored config: the fields the edit names are written and the others
	 * are kept.
	 */
	@Test
	void theConfigJsonIsSavedWithTheEditAndKeepsTheFieldsTheEditDoesNotName() {
		JSONObject stored = new JSONObject(
				"{\"schema_version\":1,\"keep\":1,\"system_prompt\":\"Old\",\"platform_skills\":[\"x\"]}");
		AtomicReference<JSONObject> written = new AtomicReference<>();
		workspaces.when(() -> ModelInferenceLogsUtils.updateWorkspaceEntry(any(), any(), any(), any(), anyBoolean(),
				any(), any())).thenAnswer(invocation -> {
					UnaryOperator<JSONObject> change = invocation.getArgument(6);
					written.set(change.apply(stored));
					return null;
				});

		edit(Map.of(AbstractWorkspaceReactor.SYSTEM_PROMPT, "Be brief", AbstractWorkspaceReactor.GREETING, " Hello "))
				.execute();

		JSONObject config = written.get();
		assertEquals(1, config.getInt("keep"));
		assertEquals("Be brief", config.getString("system_prompt"));
		assertEquals("Hello", config.getString("greeting"));
		assertEquals(0, config.getJSONArray("mcps").length());
		assertEquals(0, config.getJSONArray("skills").length());
		assertFalse(config.has("platform_skills"));
		assertFalse(config.has("model_id"));
	}

	@Test
	void anOwnerTurnsTheAgentOffInTheSameSave() {
		security.when(() -> SecurityProjectUtils.userIsOwner(user, AGENT)).thenReturn(true);

		NounMetadata saved = edit(Map.of(AbstractWorkspaceReactor.IS_ACTIVE, "false")).execute();

		assertEquals(true, saved.getValue());
		workspaces.verify(() -> ModelInferenceLogsUtils.updateWorkspaceEntry(eq(AGENT), eq("Research"), any(), any(),
				eq(false), any(), any()), times(1));
	}

	@Test
	void evenAnOwnerMustUseThePersonaActionToChangeItsState() {
		security.when(() -> SecurityProjectUtils.isDigitalTwin(AGENT)).thenReturn(true);
		security.when(() -> SecurityProjectUtils.userIsOwner(user, AGENT)).thenReturn(true);
		for (boolean active : List.of(true, false)) {
			workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceEntry(AGENT))
					.thenReturn(Map.of("workspace_id", AGENT, "is_active", active));
			var refused = assertThrows(IllegalArgumentException.class,
					() -> edit(Map.of(AbstractWorkspaceReactor.IS_ACTIVE, String.valueOf(!active))).execute());
			assertEquals("Use WorkSetPersonaActive to activate or deactivate a persona", refused.getMessage());
		}
		dependencies.verifyNoInteractions();
		sync.verifyNoInteractions();
	}

	@Test
	void aPersonaProfileEditNeverWritesTheStateEvenWhenTheFormEchoesIt() {
		security.when(() -> SecurityProjectUtils.isDigitalTwin(AGENT)).thenReturn(true);
		assertEquals(true, edit(Map.of(AbstractWorkspaceReactor.IS_ACTIVE, "true")).execute().getValue());

		workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceEntry(AGENT))
				.thenReturn(Map.of("workspace_id", AGENT, "is_active", false));
		assertEquals(true, edit(Map.of()).execute().getValue());
		workspaces.verify(() -> ModelInferenceLogsUtils.updateWorkspaceEntry(eq(AGENT), eq("Research"), any(), any(),
				isNull(), any(), any()), times(2));
	}

	@Test
	void aUserWhoIsNotTheOwnerCannotTurnTheAgentOff() {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> edit(Map.of(AbstractWorkspaceReactor.IS_ACTIVE, "false")).execute());

		assertEquals("User must be an owner to set the workspace to inactive", refused.getMessage());
		workspaces.verify(() -> ModelInferenceLogsUtils.updateWorkspaceEntry(any(), any(), any(), any(), anyBoolean(),
				any(), any()), never());
		sync.verifyNoInteractions();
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
		store.makeGenRowStruct(ReactorKeysEnum.WORKSPACE_ID.getKey()).addLiteral(AGENT);
		store.makeGenRowStruct(AbstractWorkspaceReactor.NAME).addLiteral("Research");
		values.forEach((key, value) -> store.makeGenRowStruct(key).addLiteral(value));
		EditWorkspaceReactor reactor = new EditWorkspaceReactor();
		reactor.setInsight(insight);
		reactor.setNounStore(store);
		return reactor;
	}
}
