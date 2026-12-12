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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IVectorDatabaseEngine;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

/**
 * An agent's knowledge base lists the documents of its vector databases, and a
 * knowledge base that cannot be read is an error, not an empty list. The
 * workspace reads, the access check and the vector lookup are static mocks.
 */
class GetWorkspaceKnowledgeBaseReactorUnitTests {

	private static final String AGENT = "agent1";
	private static final String VECTOR = "vector1";

	private User user;
	private MockedStatic<SecurityProjectUtils> security;
	private MockedStatic<ModelInferenceLogsUtils> workspaces;
	private MockedStatic<Utility> utility;

	@BeforeEach
	void setup() {
		user = new User();
		user.setPrimaryLogin(AuthProvider.NATIVE);
		AccessToken token = new AccessToken();
		token.setId("viewerid");
		token.setProvider(AuthProvider.NATIVE);
		user.setAccessToken(token);
		security = mockStatic(SecurityProjectUtils.class);
		security.when(() -> SecurityProjectUtils.userCanViewProject(user, AGENT)).thenReturn(true);
		workspaces = mockStatic(ModelInferenceLogsUtils.class);
		workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceEntry(AGENT))
				.thenReturn(Map.of("workspace_id", AGENT, "is_active", true));
		utility = mockStatic(Utility.class);
	}

	@AfterEach
	void cleanup() {
		utility.close();
		workspaces.close();
		security.close();
	}

	@Test
	void listsTheDocumentsOfTheVectorDatabasesTheAgentKnows() {
		workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceResourcesByType(AGENT, List.of("VECTOR")))
				.thenReturn(List.of(Map.of("resource_id", VECTOR)));
		IVectorDatabaseEngine vector = mock(IVectorDatabaseEngine.class);
		Map<String, Object> document = Map.of("fileName", "handbook.pdf");
		when(vector.listDocuments(Map.of())).thenReturn(List.of(document));
		utility.when(() -> Utility.getVectorDatabase(VECTOR)).thenReturn(vector);

		NounMetadata result = knowledgeBase().execute();

		assertEquals(List.of(document), result.getValue());
	}

	@Test
	void aKnowledgeBaseThatCannotBeReadIsAnError() {
		workspaces.when(() -> ModelInferenceLogsUtils.getWorkspaceResourcesByType(AGENT, List.of("VECTOR")))
				.thenReturn(null);

		IllegalStateException e = assertThrows(IllegalStateException.class, () -> knowledgeBase().execute());

		assertEquals("Could not read the knowledge base of workspace " + AGENT, e.getMessage());
	}

	private GetWorkspaceKnowledgeBaseReactor knowledgeBase() {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		NounStore store = new NounStore("knowledge-base-test");
		store.makeGenRowStruct(ReactorKeysEnum.WORKSPACE_ID.getKey()).addLiteral(AGENT);
		store.makeGenRowStruct(ReactorKeysEnum.PARAM_VALUES_MAP.getKey())
				.add(new NounMetadata(Map.of(), PixelDataType.MAP));
		GetWorkspaceKnowledgeBaseReactor reactor = new GetWorkspaceKnowledgeBaseReactor();
		reactor.setInsight(insight);
		reactor.setNounStore(store);
		return reactor;
	}
}
