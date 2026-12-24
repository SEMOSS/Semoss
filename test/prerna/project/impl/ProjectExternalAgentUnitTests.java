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
package prerna.project.impl;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.Set;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectExternalAgent.AuthType;
import prerna.project.impl.ProjectExternalAgent.Connection;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.SecretRedactor;
import prerna.util.Constants;
import prerna.util.InternalUtility;

class ProjectExternalAgentUnitTests {

	private static final String PROJECT_ID = "projectExternalAgentUnitTests";
	private static final String ADDRESS = "https://agent.example.com/a2a";
	private static final String TOKEN = "a-token-value";

	private final User user = mock(User.class);
	private Properties savedCoreProp;
	private Properties rdfMap;

	@TempDir
	Path folder;

	@BeforeEach
	void setRdfMap() {
		savedCoreProp = InternalUtility.getCoreProp();
		rdfMap = new Properties();
		InternalUtility.setCoreProp(rdfMap);
	}

	@AfterEach
	void restore() {
		InternalUtility.setCoreProp(savedCoreProp);
		SecretRedactor.forgetSecrets(PROJECT_ID);
	}

	@ParameterizedTest
	@ValueSource(strings = { "http://agent.example.com", "ftp://agent.example.com", "agent.example.com", "/a2a",
			"https:///a2a", "https://user:pass@agent.example.com", "https://agent.example.com/?key=1",
			"https://agent.example.com/#a", "not a url" })
	void anAddressThatCannotBeUsedIsRefused(String address) {
		assertThrows(IllegalArgumentException.class, () -> ProjectExternalAgent.requireUsableAddress(address));
	}

	@Test
	void plainHttpIsOnlyForHostsAnAdminListed() {
		rdfMap.setProperty(Constants.EXTERNAL_AGENT_PRIVATE_HOSTS, "127.0.0.1");

		assertDoesNotThrow(() -> ProjectExternalAgent.requireUsableAddress("http://127.0.0.1:9600/a"));
		assertThrows(IllegalArgumentException.class,
				() -> ProjectExternalAgent.requireUsableAddress("http://127.0.0.2:9600/a"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "Host", "content-length", "A2A-Version", "bad header", "x:y", "" })
	void anApiKeyNeedsAHeaderItCanGoIn(String header) {
		assertThrows(IllegalArgumentException.class,
				() -> new Connection(ADDRESS, AuthType.API_KEY, header, TOKEN));
	}

	@Test
	void aTokenCannotAddAHeaderOfItsOwn() {
		assertThrows(IllegalArgumentException.class,
				() -> new Connection(ADDRESS, AuthType.BEARER, null, "a\r\nX-Other: b"));
	}

	@Test
	void aConnectionIsNeverWrittenWithItsToken() {
		assertFalse(new Connection(ADDRESS, AuthType.BEARER, null, TOKEN).toString().contains(TOKEN));
	}

	@Test
	void theSavedTokenIsKeptForTheSameAddressAndSignIn() {
		Connection saved = new Connection(ADDRESS, AuthType.BEARER, null, TOKEN);

		assertSame(saved, ProjectExternalAgent.resolve(saved, ADDRESS, "bearer", null, Constants.SENSITIVE_INFO_MASK));
		assertSame(saved, ProjectExternalAgent.resolve(saved, ADDRESS, "bearer", null, null));
		assertEquals("new", ProjectExternalAgent.resolve(saved, ADDRESS, "bearer", null, "new").authToken());
	}

	@Test
	void theSavedTokenNeverGoesToAnotherAddressOrHeader() {
		Connection saved = new Connection(ADDRESS, AuthType.API_KEY, "X-Key", TOKEN);

		assertThrows(IllegalArgumentException.class, () -> ProjectExternalAgent.resolve(saved,
				"https://other.example.com/a2a", "api_key", "X-Key", Constants.SENSITIVE_INFO_MASK));
		assertThrows(IllegalArgumentException.class,
				() -> ProjectExternalAgent.resolve(saved, ADDRESS, "api_key", "X-Other", null));
		assertThrows(IllegalArgumentException.class,
				() -> ProjectExternalAgent.resolve(saved, ADDRESS, "bearer", null, null));
		assertNull(ProjectExternalAgent.resolve(saved, "https://other.example.com", "none", null, null).authToken());
	}

	@Test
	void onlyAdminsConnectWhenTheSettingIsOn() {
		try (MockedStatic<CatalogAdminSettings> settings = Mockito.mockStatic(CatalogAdminSettings.class);
				MockedStatic<SecurityAdminUtils> admins = Mockito.mockStatic(SecurityAdminUtils.class)) {
			settings.when(CatalogAdminSettings::adminOnlyExternalAgent).thenReturn(true);
			admins.when(() -> SecurityAdminUtils.userIsAdmin(user)).thenReturn(false);

			assertThrows(SemossPixelException.class, () -> ProjectExternalAgent.requireUserCanSet(user, ADDRESS, null));
			assertDoesNotThrow(() -> ProjectExternalAgent.requireUserCanSet(user, ADDRESS, ADDRESS));

			Properties uploaded = smss(ADDRESS, "none", "", "");
			assertThrows(SemossPixelException.class,
					() -> ProjectExternalAgent.requireUserCanUpload(user, uploaded, null));

			admins.when(() -> SecurityAdminUtils.userIsAdmin(user)).thenReturn(true);
			assertDoesNotThrow(() -> ProjectExternalAgent.requireUserCanSet(user, ADDRESS, null));
			assertTrue(ProjectExternalAgent.requireUserCanUpload(user, uploaded, null));
		}
	}

	@Test
	void onlyAnAgentCanBeUploadedWithAnAddress() {
		Properties app = smss(ADDRESS, "none", "", "");
		app.setProperty(Constants.PROJECT_ENUM_TYPE, "CODE");

		assertThrows(IllegalArgumentException.class, () -> ProjectExternalAgent.requireUserCanUpload(user, app, null));
		assertFalse(ProjectExternalAgent.requireUserCanUpload(user, new Properties(), null));
	}

	@Test
	void theSmssEditorCannotChangeTheConnection() {
		IProject project = mock(IProject.class);
		when(project.getSmssProp()).thenReturn(smss(ADDRESS, "bearer", "", TOKEN));

		assertDoesNotThrow(
				() -> ProjectExternalAgent.requireSmssKeepsConnection(project, smss(ADDRESS, "bearer", "", TOKEN)));
		for (Properties changed : new Properties[] { smss("https://other.example.com", "bearer", "", TOKEN),
				smss(ADDRESS, "api_key", "X-Key", TOKEN), smss(ADDRESS, "bearer", "", "other"), new Properties() }) {
			assertThrows(IllegalAccessException.class,
					() -> ProjectExternalAgent.requireSmssKeepsConnection(project, changed));
		}
	}

	@Test
	void savedValuesReadBack() throws Exception {
		Path file = folder.resolve("agent.smss");
		Files.writeString(file, "PROJECT\t" + PROJECT_ID + "\n");
		Properties loaded = new Properties();
		IProject project = mock(IProject.class);
		when(project.getProjectId()).thenReturn(PROJECT_ID);
		when(project.getSmssFilePath()).thenReturn(file.toString());
		when(project.getExternalAgentSettings()).thenCallRealMethod();
		when(project.getSmssProp()).thenReturn(loaded);

		Connection connection = new Connection(ADDRESS, AuthType.API_KEY, "X-Key", "back\\slash=1");
		ProjectExternalAgent.save(project, connection);

		assertEquals(connection, ProjectExternalAgent.read(project));
		Properties written = new Properties();
		try (var reader = Files.newBufferedReader(file)) {
			written.load(reader);
		}
		assertEquals("back\\slash=1", written.getProperty(IProject.A2A_AUTH_TOKEN));
		assertEquals(PROJECT_ID, written.getProperty("PROJECT"));
	}

	@Test
	void onlyTheConnectionIsReadFromTheSettings() {
		IProject project = mock(IProject.class);
		Properties smss = smss(ADDRESS, "bearer", "", TOKEN);
		smss.setProperty("OTHER_SECRET", "x");
		when(project.getSmssProp()).thenReturn(smss);
		when(project.getExternalAgentSettings()).thenCallRealMethod();

		assertEquals(Set.of(IProject.A2A_ENDPOINT, IProject.A2A_AUTH_TYPE, IProject.A2A_AUTH_HEADER,
				IProject.A2A_AUTH_TOKEN), project.getExternalAgentSettings().stringPropertyNames());
	}

	@Test
	void anExportLeavesTheTokenOut() throws Exception {
		Path file = folder.resolve("Agent__1.smss");
		String content = "PROJECT\t1\nA2A_ENDPOINT\t" + ADDRESS + "\nA2A_AUTH_TYPE\tbearer\nA2A_AUTH_TOKEN\t" + TOKEN
				+ "\n";
		Files.writeString(file, content);
		Path zip = folder.resolve("export.zip");
		try (OutputStream out = Files.newOutputStream(zip); ZipOutputStream zos = new ZipOutputStream(out)) {
			ProjectExternalAgent.addSmssToZip(file.toFile(), zos);
		}

		try (ZipFile exported = new ZipFile(zip.toFile())) {
			assertEquals(1, exported.size());
			String smss = new String(exported.getInputStream(exported.getEntry("Agent__1.smss")).readAllBytes(),
					StandardCharsets.UTF_8);
			assertFalse(smss.contains(TOKEN));
			assertTrue(smss.contains(ADDRESS));
		}
		// the agent itself keeps it
		assertEquals(content, Files.readString(file));
	}

	private static Properties smss(String address, String authType, String header, String token) {
		Properties smss = new Properties();
		smss.setProperty(Constants.PROJECT_ENUM_TYPE, "WORKSPACE");
		smss.setProperty(IProject.A2A_ENDPOINT, address);
		smss.setProperty(IProject.A2A_AUTH_TYPE, authType);
		smss.setProperty(IProject.A2A_AUTH_HEADER, header);
		smss.setProperty(IProject.A2A_AUTH_TOKEN, token);
		return smss;
	}
}
