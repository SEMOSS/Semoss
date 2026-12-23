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
package prerna.reactor.project.git;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import prerna.auth.utils.SecurityExternalConnectorsUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IEngine.CATALOG_TYPE;
import prerna.io.connector.secrets.ISecrets;
import prerna.io.connector.secrets.SecretsFactory;
import prerna.project.api.IProject;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.git.GitRemoteSync;

/** Connecting an app to a Git server with a token of its own. */
class ProjectGitConnectionTest {

	private static final String REPO = "https://git.example.com/team/app.git";

	private final ISecrets secrets = mock(ISecrets.class);
	private String hosts = "git.example.com, git.example.com:8443, http://localhost:3000";
	private String blocked;
	private boolean owner = true;
	private MockedStatic<Utility> utility;
	private MockedStatic<SecurityProjectUtils> security;
	private MockedStatic<SecurityExternalConnectorsUtils> connectors;
	private MockedStatic<SecretsFactory> stores;
	private MockedStatic<GitRemoteSync> git;
	private MockedStatic<AssetUtility> assets;
	private MockedStatic<UserAuditTrailUtils> audit;

	@BeforeEach
	void setUp() {
		this.utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
		this.utility.when(() -> Utility.getDIHelperProperty(anyString())).thenReturn(null);
		this.utility.when(() -> Utility.getDIHelperProperty(Constants.GIT_REMOTE_HOSTS)).thenAnswer(call -> this.hosts);
		this.utility.when(() -> Utility.getDIHelperProperty(Constants.BLACK_LIST_DOMAINS))
				.thenAnswer(call -> this.blocked);
		this.utility.when(() -> Utility.getProject("p1")).thenReturn(mock(IProject.class));
		this.security = mockStatic(SecurityProjectUtils.class);
		this.security.when(() -> SecurityProjectUtils.userIsOwner(any(), anyString())).thenAnswer(call -> this.owner);
		this.connectors = mockStatic(SecurityExternalConnectorsUtils.class);
		this.connectors.when(() -> SecurityExternalConnectorsUtils.getGitHubProjectLink(anyString())).thenReturn(null);
		this.connectors.when(() -> SecurityExternalConnectorsUtils.getProjectGitRemote(anyString())).thenReturn(null);
		this.stores = mockStatic(SecretsFactory.class);
		this.stores.when(SecretsFactory::getSecretConnector).thenReturn(this.secrets);
		this.assets = mockStatic(AssetUtility.class);
		this.assets.when(() -> AssetUtility.getProjectVersionFolder(any(), anyString())).thenReturn("version");
		this.git = mockStatic(GitRemoteSync.class);
		this.audit = mockStatic(UserAuditTrailUtils.class);
		when(this.secrets.writeEngineSecrets(any(), anyString(), anyString(), any())).thenReturn(true);
	}

	@AfterEach
	void tearDown() {
		this.audit.close();
		this.git.close();
		this.assets.close();
		this.stores.close();
		this.connectors.close();
		this.security.close();
		this.utility.close();
	}

	@ParameterizedTest
	@ValueSource(strings = { REPO, "https://GIT.example.com/team/app", "https://git.example.com:8443/scm/app.git",
			"http://localhost:3000/a/b.git" })
	void aListedServerIsAllowed(String url) {
		assertEquals(url, ProjectGitConnection.checkUrl(url));
	}

	@ParameterizedTest
	@ValueSource(strings = { "", "git.example.com/team/app.git", "https://git.example.com", "https://git.example.com/",
			"http://git.example.com/team/app.git", "https://git.example.com:9443/team/app.git",
			"https://other.git.example.com/team/app.git", "https://git.example.com.evil.com/a/b",
			"https://169.254.169.254/latest", "http://localhost:3001/a/b", "file:///etc/passwd",
			"ssh://git.example.com/a/b", "https://user:pass@git.example.com/team/app.git",
			"https://git.example.com/team/app.git?token=x", "https://git.example.com@evil.com/a/b" })
	void anythingElseIsRefused(String url) {
		assertThrows(SemossPixelException.class, () -> ProjectGitConnection.checkUrl(url));
	}

	@Test
	void theAdminsBlockListStillApplies() {
		this.blocked = "example.com";
		assertThrows(IllegalArgumentException.class, () -> ProjectGitConnection.checkUrl(REPO));
	}

	@Test
	void nothingCanBeConnectedUntilAnAdminListsServers() {
		assertTrue(ProjectGitConnection.isAvailable());
		this.hosts = null;
		assertFalse(ProjectGitConnection.isAvailable());
		assertThrows(SemossPixelException.class, () -> connect("tok"));
		this.git.verify(() -> GitRemoteSync.test(any(), any()), never());
	}

	@Test
	void theTokenGoesToTheSecretStoreAndNowhereElse() {
		when(this.secrets.getEngineSecrets(CATALOG_TYPE.PROJECT, "p1", "semoss-git-remote"))
				.thenReturn(Map.of("token", "s3cret"));
		connect(" s3cret ");
		verify(this.secrets).writeEngineSecrets(CATALOG_TYPE.PROJECT, "p1", "semoss-git-remote",
				Map.of("token", "s3cret"));
		this.connectors.verify(() -> SecurityExternalConnectorsUtils.setProjectGitRemote("p1", REPO, "git"));

		this.connectors.when(() -> SecurityExternalConnectorsUtils.getProjectGitRemote("p1"))
				.thenReturn(Map.of("url", REPO, "username", "git"));
		assertFalse(ProjectGitConnection.describe("p1").toString().contains("s3cret"));
		assertFalse(ProjectGitRemote.find("p1").toString().contains("s3cret"));
		assertEquals("team/app", ProjectGitRemote.find("p1").name());
	}

	@Test
	void aTokenTheServerRefusesIsNotSaved() {
		this.git.when(() -> GitRemoteSync.test(any(), any())).thenThrow(new IllegalStateException("not accepted"));
		assertThrows(SemossPixelException.class, () -> connect("bad"));
		verify(this.secrets, never()).writeEngineSecrets(any(), anyString(), anyString(), any());
		this.connectors.verify(() -> SecurityExternalConnectorsUtils.setProjectGitRemote(any(), any(), any()), never());
	}

	@Test
	void aTokenTheStoreDidNotKeepIsNotCalledSaved() {
		SemossPixelException refused = assertThrows(SemossPixelException.class, () -> connect("tok"));
		assertTrue(refused.getMessage().contains("could not be saved"), refused.getMessage());
		this.connectors.verify(() -> SecurityExternalConnectorsUtils.setProjectGitRemote(any(), any(), any()), never());
	}

	@Test
	void onlyAnOwnerConnectsAndDisconnects() {
		this.owner = false;
		assertThrows(SemossPixelException.class, () -> connect("tok"));
		assertThrows(SemossPixelException.class, () -> ProjectGitConnection.disconnect(null, "p1"));
		verify(this.secrets, never()).deleteEngineSecrets(any(), anyString(), anyString());
	}

	@Test
	void disconnectingDeletesTheToken() {
		this.connectors.when(() -> SecurityExternalConnectorsUtils.getProjectGitRemote("p1"))
				.thenReturn(Map.of("url", REPO, "username", "git"));
		assertFalse(ProjectGitConnection.disconnect(null, "p1"), "the store did not delete it");
		when(this.secrets.deleteEngineSecrets(any(), anyString(), anyString())).thenReturn(true);
		assertTrue(ProjectGitConnection.disconnect(null, "p1"));
		verify(this.secrets, times(2)).deleteEngineSecrets(CATALOG_TYPE.PROJECT, "p1", "semoss-git-remote");
		this.connectors.verify(() -> SecurityExternalConnectorsUtils.setProjectGitRemote("p1", null, null), times(2));
	}

	@Test
	void aServerTakenOffTheListIsNotCalledAnymore() throws Exception {
		this.connectors.when(() -> SecurityExternalConnectorsUtils.getProjectGitRemote("p1"))
				.thenReturn(Map.of("url", REPO, "username", "git"));
		when(this.secrets.getEngineSecrets(CATALOG_TYPE.PROJECT, "p1", "semoss-git-remote"))
				.thenReturn(Map.of("token", "tok"));
		assertEquals(REPO, ProjectGitRemote.find("p1").remote().url());
		this.hosts = "elsewhere.example.com";
		assertThrows(SemossPixelException.class, () -> ProjectGitRemote.find("p1").remote());
	}

	@Test
	void anAppWithoutAConnectionHasNone() {
		assertNull(ProjectGitRemote.find("p1"));
		assertEquals(false, ProjectGitConnection.describe("p1").get("linked"));
	}

	private static void connect(String token) {
		ProjectGitConnection.connect(null, "p1", REPO, "", token);
	}
}
