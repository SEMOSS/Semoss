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
package prerna.reactor.agent.mcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectRemoteMCP;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.Utility;

class SetRemoteMCPReactorUnitTests {

	private static final String PROJECT_ID = "p1";
	private static final String CURRENT_ENDPOINT = "https://current.example.com/mcp";
	private static final String NEW_ENDPOINT = "https://new.example.com/mcp";

	private final User user = mock(User.class);
	private final IProject project = mock(IProject.class);
	private final Properties smssProp = new Properties();
	private SetRemoteMCPReactor reactor;
	private MockedStatic<SecurityProjectUtils> projects;
	private MockedStatic<Utility> utility;

	@BeforeEach
	void setUp() {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		reactor = new SetRemoteMCPReactor();
		reactor.setNounStore(new NounStore("test"));
		reactor.setInsight(insight);
		// organizeKeys keeps the values already in keyValue, so the tests put their
		// inputs there directly
		reactor.keyValue = new HashMap<>();
		reactor.keyValue.put(ReactorKeysEnum.PROJECT.getKey(), PROJECT_ID);

		smssProp.setProperty(IProject.MCP_ENDPOINT, CURRENT_ENDPOINT);
		smssProp.setProperty(IProject.MCP_AUTH_TOKEN, "stored-token");
		when(project.getSmssProp()).thenReturn(smssProp);
		when(project.getRemoteMCPEndpoint()).thenReturn(CURRENT_ENDPOINT);

		// The user owns the project and Utility.getProject returns the mock, with
		// no security database or loaded project behind them
		projects = Mockito.mockStatic(SecurityProjectUtils.class);
		projects.when(() -> SecurityProjectUtils.userIsOwner(user, PROJECT_ID)).thenReturn(true);
		utility = Mockito.mockStatic(Utility.class);
		utility.when(() -> Utility.getProject(PROJECT_ID)).thenReturn(project);
	}

	@AfterEach
	void closeMocks() {
		utility.close();
		projects.close();
	}

	@Test
	void aNonAdminOwnerCannotSetANewEndpointWhenOnlyAdminsCan() {
		reactor.keyValue.put(ReactorKeysEnum.MCP_ENDPOINT.getKey(), NEW_ENDPOINT);
		try (MockedStatic<CatalogAdminSettings> settings = Mockito.mockStatic(CatalogAdminSettings.class);
				MockedStatic<SecurityAdminUtils> admins = Mockito.mockStatic(SecurityAdminUtils.class)) {
			settings.when(CatalogAdminSettings::adminOnlyExternalMcp).thenReturn(true);
			admins.when(() -> SecurityAdminUtils.userIsAdmin(user)).thenReturn(false);

			SemossPixelException refusal = assertThrows(SemossPixelException.class, () -> reactor.execute());

			assertEquals("Only admins can point a project at an external MCP server", refusal.getMessage());
			verify(project, never()).getSmssFilePath();
			verify(project, never()).resetMCP();
		}
	}

	@Test
	void theCheckIsAskedAboutTheEndpointTheProjectHas() {
		reactor.keyValue.put(ReactorKeysEnum.MCP_ENDPOINT.getKey(), NEW_ENDPOINT);
		reactor.keyValue.put(ReactorKeysEnum.MCP_AUTH_SCHEME.getKey(), "Basic");
		reactor.keyValue.put(ReactorKeysEnum.MCP_AUTH_TOKEN.getKey(), "new-token");
		// With ProjectRemoteMCP mocked, the check passes and the save writes
		// nothing; the test reads what each was asked
		try (MockedStatic<ProjectRemoteMCP> remote = Mockito.mockStatic(ProjectRemoteMCP.class)) {
			NounMetadata result = reactor.execute();

			remote.verify(() -> ProjectRemoteMCP.requireUserCanSet(user, NEW_ENDPOINT, CURRENT_ENDPOINT));
			remote.verify(() -> ProjectRemoteMCP.save(project, NEW_ENDPOINT, "Basic", "new-token"));
			Map<?, ?> returned = (Map<?, ?>) result.getValue();
			assertEquals(NEW_ENDPOINT, returned.get("project_remote_mcp_endpoint"));
			assertEquals(Constants.SENSITIVE_INFO_MASK, returned.get("project_remote_mcp_auth_token"));
		}
	}

	@Test
	void theMaskedTokenKeepsTheStoredToken() {
		reactor.keyValue.put(ReactorKeysEnum.MCP_ENDPOINT.getKey(), CURRENT_ENDPOINT);
		reactor.keyValue.put(ReactorKeysEnum.MCP_AUTH_TOKEN.getKey(), Constants.SENSITIVE_INFO_MASK);
		try (MockedStatic<ProjectRemoteMCP> remote = Mockito.mockStatic(ProjectRemoteMCP.class)) {
			reactor.execute();

			remote.verify(() -> ProjectRemoteMCP.save(project, CURRENT_ENDPOINT, null, "stored-token"));
		}
	}

	@Test
	void switchingToManagedSigningClearsThePreviousStaticToken() {
		reactor.keyValue.put(ReactorKeysEnum.MCP_ENDPOINT.getKey(), CURRENT_ENDPOINT);
		reactor.keyValue.put(ReactorKeysEnum.MCP_AUTH_SCHEME.getKey(), "private_key_jwt");
		reactor.keyValue.put(ReactorKeysEnum.MCP_AUTH_TOKEN.getKey(), Constants.SENSITIVE_INFO_MASK);
		try (MockedStatic<ProjectRemoteMCP> remote = Mockito.mockStatic(ProjectRemoteMCP.class)) {
			remote.when(() -> ProjectRemoteMCP.usesPrivateKeyJwt("private_key_jwt")).thenCallRealMethod();
			NounMetadata result = reactor.execute();
			remote.verify(() -> ProjectRemoteMCP.save(project, CURRENT_ENDPOINT, "private_key_jwt", null));
			assertEquals("", ((Map<?, ?>) result.getValue()).get("project_remote_mcp_auth_token"));
		}
	}

	@Test
	void aBlankEndpointClearsTheExternalMcp() {
		reactor.keyValue.put(ReactorKeysEnum.MCP_ENDPOINT.getKey(), " ");
		try (MockedStatic<ProjectRemoteMCP> remote = Mockito.mockStatic(ProjectRemoteMCP.class)) {
			NounMetadata result = reactor.execute();

			remote.verify(() -> ProjectRemoteMCP.save(project, null, null, null));
			Map<?, ?> returned = (Map<?, ?>) result.getValue();
			assertEquals(false, returned.get("project_remote_mcp"));
		}
	}
}
