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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.zip.ZipInputStream;
import java.util.zip.ZipOutputStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.SecretRedactor;
import prerna.util.InternalUtility;

class ProjectRemoteMCPUnitTests {

	private static final String PROJECT_ID = "projectRemoteMCPUnitTests";
	private static final String ENDPOINT = "https://mcp.example.com/mcp";

	private final User user = mock(User.class);
	private MockedStatic<CatalogAdminSettings> settings;
	private MockedStatic<SecurityAdminUtils> admins;

	@TempDir
	Path folder;

	@BeforeEach
	void mockSettings() {
		// Each test picks the setting and whether the user is an admin, with no
		// security database; the user starts as not an admin
		settings = Mockito.mockStatic(CatalogAdminSettings.class);
		admins = Mockito.mockStatic(SecurityAdminUtils.class);
		admins.when(() -> SecurityAdminUtils.userIsAdmin(user)).thenReturn(false);
	}

	@AfterEach
	void closeMocks() {
		admins.close();
		settings.close();
		// save records the token for redaction under the project id
		SecretRedactor.forgetSecrets(PROJECT_ID);
	}

	@ParameterizedTest
	@ValueSource(strings = { "secret-token", "" })
	void anExportLeavesTheTokenOut(String token) throws IOException {
		Path smss = folder.resolve("App__id.smss");
		String original = "#Base Properties\nMCP_ENDPOINT\t" + ENDPOINT + "\nMCP_AUTH_TOKEN\t" + token
				+ "\nOTHER_AUTH_TOKEN\t" + token + "\nPROJECT_ALIAS\tApp\n";
		Files.writeString(smss, original);

		ByteArrayOutputStream zip = new ByteArrayOutputStream();
		try (ZipOutputStream zos = new ZipOutputStream(zip)) {
			ProjectRemoteMCP.addSmssToZip(smss.toFile(), zos);
		}

		Properties exported = new Properties();
		try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(zip.toByteArray()))) {
			assertEquals("App__id.smss", zis.getNextEntry().getName());
			exported.load(zis);
			assertNull(zis.getNextEntry());
		}
		assertEquals("", exported.getProperty("MCP_AUTH_TOKEN"));
		assertEquals("", exported.getProperty("OTHER_AUTH_TOKEN"));
		assertEquals(ENDPOINT, exported.getProperty("MCP_ENDPOINT"));
		assertEquals("App", exported.getProperty("PROJECT_ALIAS"));
		assertEquals(original, Files.readString(smss));
	}

	@ParameterizedTest
	@ValueSource(strings = { "https://mcp.example.com/mcp", "http://localhost:8080/mcp", "HTTPS://MCP.EXAMPLE.COM" })
	void anAbsoluteHttpUrlIsAnEndpoint(String endpoint) {
		assertDoesNotThrow(() -> ProjectRemoteMCP.validateEndpoint(endpoint));
	}

	@ParameterizedTest
	@ValueSource(strings = { "ftp://mcp.example.com/mcp", "/mcp", "localhost:8080/mcp", "http:///mcp",
			"http://mcp example.com" })
	void anythingElseIsRefusedAsAnEndpoint(String endpoint) {
		assertThrows(IllegalArgumentException.class, () -> ProjectRemoteMCP.validateEndpoint(endpoint));
	}

	@Test
	void anyoneCanSetAnEndpointWhenTheSettingIsOff() {
		settings.when(CatalogAdminSettings::adminOnlyExternalMcp).thenReturn(false);

		assertDoesNotThrow(() -> ProjectRemoteMCP.requireUserCanSet(user, ENDPOINT, null));
	}

	@Test
	void onlyAnAdminCanSetANewEndpointWhenTheSettingIsOn() {
		settings.when(CatalogAdminSettings::adminOnlyExternalMcp).thenReturn(true);

		SemossPixelException refusal = assertThrows(SemossPixelException.class,
				() -> ProjectRemoteMCP.requireUserCanSet(user, ENDPOINT, "https://other.example.com/mcp"));
		assertEquals("Only admins can point a project at an external MCP server", refusal.getMessage());

		admins.when(() -> SecurityAdminUtils.userIsAdmin(user)).thenReturn(true);
		assertDoesNotThrow(() -> ProjectRemoteMCP.requireUserCanSet(user, ENDPOINT, null));
	}

	@Test
	void aUserCanClearOrKeepTheEndpointWhenTheSettingIsOn() {
		settings.when(CatalogAdminSettings::adminOnlyExternalMcp).thenReturn(true);

		assertDoesNotThrow(() -> ProjectRemoteMCP.requireUserCanSet(user, null, ENDPOINT));
		assertDoesNotThrow(() -> ProjectRemoteMCP.requireUserCanSet(user, ENDPOINT, ENDPOINT));
	}

	@Test
	void anyoneCanAddExternalMcpKeysToTheSmssWhenTheSettingIsOff() {
		settings.when(CatalogAdminSettings::adminOnlyExternalMcp).thenReturn(false);

		assertDoesNotThrow(() -> ProjectRemoteMCP.requireUserCanSaveSmss(user, projectWith(null, smss()),
				smss(IProject.MCP_ENDPOINT, ENDPOINT)));
	}

	@Test
	void onlyAnAdminCanAddExternalMcpKeysToTheSmssOfAProjectWithoutAnEndpoint() {
		settings.when(CatalogAdminSettings::adminOnlyExternalMcp).thenReturn(true);
		// The blank endpoint in the current smss counts as no value
		IProject project = projectWith(null, smss("OTHER_KEY", "other value", IProject.MCP_ENDPOINT, " "));
		Properties withEndpoint = smss("OTHER_KEY", "other value", IProject.MCP_ENDPOINT, ENDPOINT,
				IProject.MCP_AUTH_TOKEN, "secret-token");

		IllegalAccessException refusal = assertThrows(IllegalAccessException.class,
				() -> ProjectRemoteMCP.requireUserCanSaveSmss(user, project, withEndpoint));
		assertEquals("Only admins can point a project at an external MCP server, so the smss cannot add "
				+ "MCP_ENDPOINT, MCP_AUTH_TOKEN", refusal.getMessage());
		// Any external MCP key counts, not only the endpoint
		assertThrows(IllegalAccessException.class, () -> ProjectRemoteMCP.requireUserCanSaveSmss(user, project,
				smss(IProject.MCP_TRANSPORT_MAX_RESPONSE_SIZE_MB, "500")));
		assertThrows(IllegalAccessException.class, () -> ProjectRemoteMCP.requireUserCanSaveSmss(user, project,
				smss(IProject.MCP_PRIVATE_KEY_FILE, "/keys/client.pem")));

		admins.when(() -> SecurityAdminUtils.userIsAdmin(user)).thenReturn(true);
		assertDoesNotThrow(() -> ProjectRemoteMCP.requireUserCanSaveSmss(user, project, withEndpoint));
	}

	@Test
	void aNonAdminCanKeepTheEndpointAndEditTheOtherExternalMcpValues() {
		settings.when(CatalogAdminSettings::adminOnlyExternalMcp).thenReturn(true);

		// The token already has a value and the blank endpoint gives none, so the
		// new smss adds no external MCP key
		IProject withoutEndpoint = projectWith(null, smss(IProject.MCP_AUTH_TOKEN, "stored-token"));
		assertDoesNotThrow(() -> ProjectRemoteMCP.requireUserCanSaveSmss(user, withoutEndpoint,
				smss("OTHER_KEY", "new value", IProject.MCP_AUTH_TOKEN, "new-token", IProject.MCP_ENDPOINT, "")));

		IProject withEndpoint = projectWith(ENDPOINT, smss(IProject.MCP_ENDPOINT, ENDPOINT));
		assertDoesNotThrow(() -> ProjectRemoteMCP.requireUserCanSaveSmss(user, withEndpoint, smss(IProject.MCP_ENDPOINT,
				ENDPOINT, IProject.MCP_AUTH_SCHEME, "Basic", IProject.MCP_AUTH_TOKEN, "new-token")));
		assertDoesNotThrow(() -> ProjectRemoteMCP.requireUserCanSaveSmss(user, withEndpoint,
				smss(IProject.MCP_ENDPOINT, " ", IProject.MCP_AUTH_TOKEN, "new-token")));
	}

	@Test
	void onlyAnAdminCanChangeTheEndpointOfAProjectThatHasOne() {
		settings.when(CatalogAdminSettings::adminOnlyExternalMcp).thenReturn(true);
		IProject project = projectWith(ENDPOINT, smss(IProject.MCP_ENDPOINT, ENDPOINT));
		Properties otherEndpoint = smss(IProject.MCP_ENDPOINT, "https://other.example.com/mcp");

		IllegalAccessException refusal = assertThrows(IllegalAccessException.class,
				() -> ProjectRemoteMCP.requireUserCanSaveSmss(user, project, otherEndpoint));
		assertEquals("Only admins can point a project at an external MCP server, so the smss cannot change "
				+ "MCP_ENDPOINT", refusal.getMessage());

		admins.when(() -> SecurityAdminUtils.userIsAdmin(user)).thenReturn(true);
		assertDoesNotThrow(() -> ProjectRemoteMCP.requireUserCanSaveSmss(user, project, otherEndpoint));
	}

	@Test
	void savingWritesTheSmssAndResetsTheMCP() throws IOException {
		Path smss = folder.resolve("project.smss");
		Files.writeString(smss, "OTHER_KEY\tother value\n");
		Properties smssProp = new Properties();
		IProject project = project(smss, smssProp);

		ProjectRemoteMCP.save(project, ENDPOINT, "Basic", "secret-token");

		Properties written = read(smss);
		assertEquals(ENDPOINT, written.getProperty(IProject.MCP_ENDPOINT));
		assertEquals("Basic", written.getProperty(IProject.MCP_AUTH_SCHEME));
		assertEquals("secret-token", written.getProperty(IProject.MCP_AUTH_TOKEN));
		assertEquals("other value", written.getProperty("OTHER_KEY"));
		assertEquals(ENDPOINT, smssProp.getProperty(IProject.MCP_ENDPOINT));
		assertEquals("secret-token", smssProp.getProperty(IProject.MCP_AUTH_TOKEN));
		verify(project).resetMCP();
	}

	@Test
	void savingNoEndpointClearsAllThree() throws IOException {
		Path smss = folder.resolve("project.smss");
		Files.writeString(smss, IProject.MCP_ENDPOINT + "\t" + ENDPOINT + "\n" + IProject.MCP_AUTH_SCHEME + "\tBasic\n"
				+ IProject.MCP_AUTH_TOKEN + "\tsecret-token\n");
		IProject project = project(smss, new Properties());

		ProjectRemoteMCP.save(project, null, "Basic", "secret-token");

		Properties written = read(smss);
		assertEquals("", written.getProperty(IProject.MCP_ENDPOINT));
		assertEquals("", written.getProperty(IProject.MCP_AUTH_SCHEME));
		assertEquals("", written.getProperty(IProject.MCP_AUTH_TOKEN));
		verify(project).resetMCP();
	}

	@Test
	void anEndpointThatIsNotAUrlIsNeverSaved() throws IOException {
		Path smss = folder.resolve("project.smss");
		String before = "OTHER_KEY\tother value\n";
		Files.writeString(smss, before);
		IProject project = project(smss, new Properties());

		assertThrows(IllegalArgumentException.class, () -> ProjectRemoteMCP.save(project, "/mcp", null, null));

		assertEquals(before, Files.readString(smss));
		verify(project, never()).resetMCP();
	}

	@Test
	void aTokenThatTriesToAddALineIsSavedAsOneValue() throws IOException {
		Path smss = folder.resolve("project.smss");
		Files.writeString(smss, "CONNECTION_URL\tjdbc:h2:mem:project\n");
		Properties smssProp = new Properties();
		IProject project = project(smss, smssProp);
		String token = "secret\\token\nCONNECTION_URL\tjdbc:h2:mem:other";

		ProjectRemoteMCP.save(project, ENDPOINT, null, token);

		Properties written = read(smss);
		assertEquals(token, written.getProperty(IProject.MCP_AUTH_TOKEN));
		assertEquals("jdbc:h2:mem:project", written.getProperty("CONNECTION_URL"));
		assertEquals(token, smssProp.getProperty(IProject.MCP_AUTH_TOKEN));
	}

	@Test
	void anExternalServerIsTrimmedAndABlankSchemeOrTokenIsNone() {
		ProjectRemoteMCP.ExternalServer server = new ProjectRemoteMCP.ExternalServer(" " + ENDPOINT + " ", " ",
				" secret-token ");

		assertEquals(new ProjectRemoteMCP.ExternalServer(ENDPOINT, null, "secret-token"), server);
	}

	@Test
	void noExternalServerIsNamedWhenAllThreeAreBlank() {
		assertNull(ProjectRemoteMCP.ExternalServer.of(null, " ", ""));
	}

	@Test
	void anExternalMcpSchemeOrTokenWithoutAnEndpointIsRefused() {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> ProjectRemoteMCP.ExternalServer.of(" ", "Basic", null));

		assertTrue(refusal.getMessage().contains("mcpEndpoint"), refusal.getMessage());
	}

	@Test
	void anExternalServerWhoseEndpointIsNotAUrlIsRefused() {
		assertThrows(IllegalArgumentException.class,
				() -> ProjectRemoteMCP.ExternalServer.of("ftp://mcp.example.com/mcp", null, "secret-token"));
	}

	@Test
	void anExternalServerGivesItsSmssValuesWithEmptyValuesForNone() {
		Map<String, String> values = new ProjectRemoteMCP.ExternalServer(ENDPOINT, null, null).smssValues();

		assertEquals(List.of(IProject.MCP_ENDPOINT, IProject.MCP_AUTH_SCHEME, IProject.MCP_AUTH_TOKEN),
				List.copyOf(values.keySet()));
		assertEquals(Map.of(IProject.MCP_ENDPOINT, ENDPOINT, IProject.MCP_AUTH_SCHEME, "", IProject.MCP_AUTH_TOKEN, ""),
				values);
	}

	@Test
	void anExternalServerAsTextHidesItsToken() {
		String text = new ProjectRemoteMCP.ExternalServer(ENDPOINT, "Basic", "secret-token").toString();

		assertTrue(text.contains(ENDPOINT), text);
		assertFalse(text.contains("secret-token"), text);
	}

	@Test
	void switchingToPrivateKeyJwtDropsTheOldStaticToken() throws IOException {
		Path smss = folder.resolve("project.smss");
		Files.writeString(smss, IProject.MCP_AUTH_TOKEN + "\told-static-token\n");
		IProject project = project(smss, smss(IProject.MCP_AUTH_TOKEN, "old-static-token"));

		ProjectRemoteMCP.save(project, ENDPOINT, " PRIVATE_KEY_JWT ", "old-static-token");

		assertEquals("", read(smss).getProperty(IProject.MCP_AUTH_TOKEN));
		assertEquals("", project.getSmssProp().getProperty(IProject.MCP_AUTH_TOKEN));
	}

	@Nested
	class PrivateKeyJwtBinding {
		private final String prefix = "MCP_PRIVATE_KEY_JWT." + PROJECT_ID + ".";
		private final Properties profile = new Properties();
		private final Project project = mock(Project.class);
		private MockedStatic<InternalUtility> registryAccess;

		@BeforeEach
		void registerProjectAndProfile() {
			registryAccess = Mockito.mockStatic(InternalUtility.class);
			when(project.getProjectId()).thenReturn(PROJECT_ID);
			when(project.getCatalogType()).thenReturn(IEngine.CATALOG_TYPE.PROJECT);
			registryAccess.when(() -> InternalUtility.isLoadedProject(PROJECT_ID, project)).thenReturn(true);
			registryAccess.when(InternalUtility::getCoreProp).thenReturn(profile);
			profile.setProperty(prefix + "MCP_ENDPOINT", ENDPOINT);
			profile.setProperty(prefix + "TOKEN_ENDPOINT", "https://issuer.example.test/token");
			profile.setProperty(prefix + "CLIENT_ID", "test-client");
			profile.setProperty(prefix + "ASSERTION_AUDIENCE", "https://issuer.example.test/audience");
			profile.setProperty(prefix + "KEY_ID", "test-key");
			profile.setProperty(prefix + "PRIVATE_KEY_FILE", folder.resolve("private.pem").toString());
		}

		@AfterEach
		void closeRegistry() {
			registryAccess.close();
		}

		@Test
		void onlyTheRegisteredProjectCanUseItsProfile() {
			assertDoesNotThrow(() -> connect(ENDPOINT));
			registryAccess.when(() -> InternalUtility.isLoadedProject(PROJECT_ID, project)).thenReturn(false);
			assertThrows(IllegalStateException.class, () -> connect(ENDPOINT));
		}

		@Test
		void anOrdinaryBearerConnectionDoesNotConsultTheSigningProfile() {
			assertDoesNotThrow(() -> ProjectRemoteMCP.connect(project, "http://localhost/mcp", "Bearer", "test", null));
			registryAccess.verifyNoInteractions();
		}

		@ParameterizedTest
		@ValueSource(strings = { "https://other.example/mcp", ENDPOINT + "/", ENDPOINT + "?token=untrusted" })
		void anyOtherDestinationIsRefusedWithoutEchoingItsUrl(String endpoint) {
			IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> connect(endpoint));
			assertFalse(failure.getMessage().contains(endpoint));
		}

		@ParameterizedTest
		@ValueSource(strings = { "http://mcp.example.com/mcp", "https://user@mcp.example.com/mcp",
				"https://mcp.example.com/mcp#fragment", "://invalid" })
		void bothManagedEndpointsRequireHttpsAndExcludeCredentialsAndFragments(String unsafe) {
			profile.setProperty(prefix + "TOKEN_ENDPOINT", unsafe);
			assertThrows(IllegalArgumentException.class, () -> connect(ENDPOINT));
			profile.setProperty(prefix + "MCP_ENDPOINT", unsafe);
			profile.setProperty(prefix + "TOKEN_ENDPOINT", "https://issuer.example.test/token");
			assertThrows(IllegalArgumentException.class, () -> connect(unsafe));
		}

		@Test
		void anImplicitMcpPathAndARelativeKeyFileAreRefused() {
			profile.setProperty(prefix + "MCP_ENDPOINT", "https://mcp.example.com/");
			assertThrows(IllegalArgumentException.class, () -> connect("https://mcp.example.com/"));
			profile.setProperty(prefix + "MCP_ENDPOINT", ENDPOINT);
			profile.setProperty(prefix + "PRIVATE_KEY_FILE", "relative.pem");
			assertThrows(IllegalArgumentException.class, () -> connect(ENDPOINT));
		}

		@Test
		void theSigningProfileAcceptsAnOmittedOrBlankKeyId() {
			profile.remove(prefix + "KEY_ID");
			assertDoesNotThrow(() -> connect(ENDPOINT));
			profile.setProperty(prefix + "KEY_ID", "  ");
			assertDoesNotThrow(() -> connect(ENDPOINT));
		}

		@ParameterizedTest
		@ValueSource(strings = { "MCP_ENDPOINT", "TOKEN_ENDPOINT", "CLIENT_ID", "ASSERTION_AUDIENCE", "PRIVATE_KEY_FILE" })
		void aProfileMustSupplyItsOwnSettings(String key) {
			profile.remove(prefix + key);
			when(project.getSmssProp()).thenReturn(smss(key, "user-supplied"));
			assertThrows(IllegalArgumentException.class, () -> connect(ENDPOINT));
		}

		@Nested
		class SmssProfile {
			private Properties values;

			@BeforeEach
			void moveProfileToSmss() {
				values = smss(IProject.MCP_ENDPOINT, ENDPOINT, IProject.MCP_AUTH_SCHEME, "private_key_jwt",
						IProject.MCP_TOKEN_ENDPOINT, "https://issuer.example.test/token", IProject.MCP_CLIENT_ID,
						"test-client", IProject.MCP_ASSERTION_AUDIENCE, "https://issuer.example.test/audience",
						IProject.MCP_PRIVATE_KEY_FILE, folder.resolve("private.pem").toString(),
						IProject.MCP_TOKEN_AUDIENCE, "test-platform", IProject.MCP_KEY_ID, "test-key");
				when(project.getSmssProp()).thenReturn(values);
				profile.clear();
				registryAccess.when(InternalUtility::getRDFMapFileLocation)
						.thenReturn(folder.resolve("RDF_Map.prop").toString());
			}

			private void approve() throws IOException {
				Files.writeString(folder.resolve(PrivateKeyJwtProfile.APPROVAL_FILE),
						PrivateKeyJwtProfile.fingerprint(PROJECT_ID, values) + "\n");
			}

			@Test
			void existingApprovalsRemainValidAcrossUpgrades() {
				values.setProperty(IProject.MCP_PRIVATE_KEY_FILE, "/run/secrets/mcp/client.pem");
				assertEquals("46520f13670f20ba5b9f99e6aca15b962043df9ad116f36aef76259fc2daf32e",
						PrivateKeyJwtProfile.fingerprint(PROJECT_ID, values));
			}

			@Test
			void aCompleteSmssRequiresApprovalEvenWhenThereIsNoRdfProfile() throws IOException {
				IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class, () -> connect(ENDPOINT));
				for (String key : values.stringPropertyNames()) {
					if (!IProject.MCP_AUTH_SCHEME.equals(key)) {
						assertFalse(refusal.getMessage().contains(values.getProperty(key)), key);
					}
				}
				approve();
				assertDoesNotThrow(() -> connect(ENDPOINT));
			}

			@Test
			void anApprovedSmssNeedsNeitherTokenAudienceNorKeyId() throws IOException {
				values.remove(IProject.MCP_TOKEN_AUDIENCE);
				values.remove(IProject.MCP_KEY_ID);
				approve();
				assertDoesNotThrow(() -> connect(ENDPOINT));
			}

			@Test
			void unrelatedSmssEditsDoNotRequireReapproval() throws IOException {
				approve();
				values.setProperty(IProject.MCP_CLIENT_REQUEST_TIMEOUT_SECONDS, "30");
				assertDoesNotThrow(() -> connect(ENDPOINT));
			}

			@Test
			void aCompleteRdfProfileIgnoresUnapprovedSmssSettings() {
				profile.setProperty(prefix + "MCP_ENDPOINT", ENDPOINT);
				profile.setProperty(prefix + "TOKEN_ENDPOINT", "https://issuer.example.test/token");
				profile.setProperty(prefix + "CLIENT_ID", "server-client");
				profile.setProperty(prefix + "ASSERTION_AUDIENCE", "server-audience");
				profile.setProperty(prefix + "PRIVATE_KEY_FILE", folder.resolve("server.pem").toString());
				values.setProperty(IProject.MCP_TOKEN_ENDPOINT, "invalid");
				values.setProperty(IProject.MCP_PRIVATE_KEY_FILE, "relative.pem");
				assertDoesNotThrow(() -> connect(ENDPOINT));
			}

			@ParameterizedTest
			@ValueSource(strings = { IProject.MCP_ENDPOINT, IProject.MCP_TOKEN_ENDPOINT, IProject.MCP_CLIENT_ID,
					IProject.MCP_ASSERTION_AUDIENCE, IProject.MCP_PRIVATE_KEY_FILE })
			void approvalDoesNotSupplyMissingValues(String key) throws IOException {
				values.remove(key);
				approve();
				assertThrows(IllegalArgumentException.class, () -> connect(ENDPOINT));
			}

			@ParameterizedTest
			@ValueSource(strings = { IProject.MCP_ENDPOINT, IProject.MCP_TOKEN_ENDPOINT, IProject.MCP_CLIENT_ID,
					IProject.MCP_ASSERTION_AUDIENCE, IProject.MCP_TOKEN_AUDIENCE, IProject.MCP_PRIVATE_KEY_FILE,
					IProject.MCP_KEY_ID })
			void changingAnySigningSettingInvalidatesApproval(String key) throws IOException {
				approve();
				String changed = values.getProperty(key) + "-changed";
				values.setProperty(key, changed);
				IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
						() -> connect(values.getProperty(IProject.MCP_ENDPOINT)));
				assertFalse(refusal.getMessage().contains(changed));
			}

			@Test
			void approvalIsBoundToTheRegisteredProjectAndItsExactEndpoint() throws IOException {
				approve();
				assertThrows(IllegalArgumentException.class, () -> connect(ENDPOINT + "/"));
				registryAccess.when(() -> InternalUtility.isLoadedProject(PROJECT_ID, project)).thenReturn(false);
				assertThrows(IllegalStateException.class, () -> connect(ENDPOINT));
				when(project.getProjectId()).thenReturn("other-project");
				registryAccess.when(() -> InternalUtility.isLoadedProject("other-project", project)).thenReturn(true);
				assertThrows(IllegalArgumentException.class, () -> connect(ENDPOINT));
			}

			@ParameterizedTest
			@ValueSource(strings = { "MCP_ENDPOINT", "TOKEN_ENDPOINT", "KEY_ID" })
			void evenAPartialRdfProfileTakesPrecedenceOverAnApprovedSmss(String key) throws IOException {
				approve();
				profile.setProperty(prefix + key, values.getProperty(key.equals("MCP_ENDPOINT") ? key : "MCP_" + key));
				assertThrows(IllegalArgumentException.class, () -> connect(ENDPOINT));
			}

			@Test
			void approvalDoesNotPermitHttpOrRelativeKeyPaths() throws IOException {
				values.setProperty(IProject.MCP_TOKEN_ENDPOINT, "http://issuer.example.test/token");
				approve();
				assertThrows(IllegalArgumentException.class, () -> connect(ENDPOINT));
				values.setProperty(IProject.MCP_TOKEN_ENDPOINT, "https://issuer.example.test/token");
				values.setProperty(IProject.MCP_PRIVATE_KEY_FILE, "relative.pem");
				approve();
				assertThrows(IllegalArgumentException.class, () -> connect(ENDPOINT));
			}
		}

		private void connect(String endpoint) {
			ProjectRemoteMCP.connect(project, endpoint, " PRIVATE_KEY_JWT ", null, null);
		}
	}

	private static IProject project(Path smss, Properties smssProp) {
		IProject project = mock(IProject.class);
		when(project.getProjectId()).thenReturn(PROJECT_ID);
		when(project.getSmssFilePath()).thenReturn(smss.toString());
		when(project.getSmssProp()).thenReturn(smssProp);
		return project;
	}

	private static IProject projectWith(String endpoint, Properties smssProp) {
		IProject project = mock(IProject.class);
		when(project.getRemoteMCPEndpoint()).thenReturn(endpoint);
		when(project.getSmssProp()).thenReturn(smssProp);
		return project;
	}

	private static Properties smss(String... keysAndValues) {
		Properties smss = new Properties();
		for (int i = 0; i < keysAndValues.length; i += 2) {
			smss.setProperty(keysAndValues[i], keysAndValues[i + 1]);
		}
		return smss;
	}

	private static Properties read(Path smss) throws IOException {
		Properties properties = new Properties();
		try (Reader reader = Files.newBufferedReader(smss)) {
			properties.load(reader);
		}
		return properties;
	}
}
