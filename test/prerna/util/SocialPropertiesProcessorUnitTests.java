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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.auth.AuthProvider;
import prerna.security.SecretRedactor;
import prerna.usertracking.AuditSanitizer;

class SocialPropertiesProcessorUnitTests {

	@TempDir
	Path folder;

	private Path file() {
		return folder.resolve("social.properties");
	}

	private SocialPropertiesProcessor processor(String... lines) throws IOException {
		Files.write(file(), String.join("\n", lines).getBytes(StandardCharsets.UTF_8));
		return new SocialPropertiesProcessor(file().toString());
	}

	@Test
	void readsAProviderSettingUnderItsNameBeforeItsAlias() throws IOException {
		SocialPropertiesProcessor processor = processor("microsoft_userinfo_url=https://graph.example/microsoft",
				"ms_userinfo_url=https://graph.example/ms");

		assertEquals("https://graph.example/microsoft",
				processor.getProviderProperty(AuthProvider.MICROSOFT, "userinfo_url"));
	}

	@Test
	void readsTheAliasWhenTheNameKeyIsMissingOrBlank() throws IOException {
		SocialPropertiesProcessor processor = processor("ms_jsonPattern=[displayName, id, mail]",
				"microsoft_beanProps=", "ms_beanProps=name,id,email");

		assertEquals("[displayName, id, mail]", processor.getProviderProperty(AuthProvider.MICROSOFT, "jsonPattern"));
		assertEquals("name,id,email", processor.getProviderProperty(AuthProvider.MICROSOFT, "beanProps"));
	}

	@Test
	void givesNullOrTheDefaultWhenNeitherKeyHasAValue() throws IOException {
		SocialPropertiesProcessor processor = processor("microsoft_auto_add=", "ms_auto_add=");

		assertNull(processor.getProviderProperty(AuthProvider.MICROSOFT, "auto_add"));
		assertEquals("true", processor.getProviderProperty(AuthProvider.MICROSOFT, "auto_add", "true"));
		assertNull(processor.getProviderProperty(AuthProvider.MICROSOFT, "userinfo_url"));
	}

	@Test
	void readsOneKeyForAProviderWhosePrefixIsItsName() throws IOException {
		SocialPropertiesProcessor processor = processor("google_userinfo_url=https://google.example/userinfo",
				"ms_userinfo_url=https://graph.example/ms");

		assertEquals("https://google.example/userinfo",
				processor.getProviderProperty(AuthProvider.GOOGLE, "userinfo_url"));
		assertNull(processor.getProviderProperty(AuthProvider.GOOGLE, "jsonPattern"));
	}

	@Test
	void readsAProviderSettingByAnyOfTheProvidersKeys() throws IOException {
		SocialPropertiesProcessor processor = processor("microsoft_tenant=contoso", "ms_tenant=fabrikam");

		for (String key : List.of("microsoft", "ms", "MS", " Microsoft ")) {
			assertEquals("contoso", processor.getProviderProperty(key, "tenant"), key);
		}
	}

	@Test
	void readsOnlyTheOwnKeyOfAProviderThePlatformDoesNotKnow() throws IOException {
		SocialPropertiesProcessor processor = processor("acme_client_id=acme-client", "ms_client_id=ms-client");

		assertEquals("acme-client", processor.getProviderProperty("acme", "client_id"));
		assertEquals("acme-client", processor.getProviderProperty("ACME", "client_id"));
		assertNull(processor.getProviderProperty("acme", "tenant"));
		assertEquals("none", processor.getProviderProperty("acme", "tenant", "none"));
	}

	@Test
	void allowsAccessKeysFromEitherMicrosoftKeyWithTheNameKeyFirst() throws IOException {
		assertTrue(processor("ms_access_keys_allowed=true").accessKeyAllowed(AuthProvider.MICROSOFT));
		assertTrue(processor("microsoft_access_keys_allowed=true").accessKeyAllowed(AuthProvider.MICROSOFT));
		assertFalse(processor("microsoft_access_keys_allowed=false", "ms_access_keys_allowed=true")
				.accessKeyAllowed(AuthProvider.MICROSOFT));
		assertFalse(processor("ms_access_keys_allowed=true").accessKeyAllowed(AuthProvider.GOOGLE));
	}

	@Test
	void allowsTheMicrosoftLoginUnderBothKeysFromEitherSetting() throws IOException {
		for (String setting : List.of("microsoft_login=true", "ms_login=true")) {
			Map<String, Boolean> allowed = processor(setting).getLoginsAllowed();
			assertTrue(allowed.get("microsoft"), setting);
			assertTrue(allowed.get("ms"), setting);
		}

		Map<String, Boolean> allowed = processor("microsoft_login=false", "ms_login=true").getLoginsAllowed();
		assertFalse(allowed.get("microsoft"));
		assertFalse(allowed.get("ms"));
		assertFalse(processor("google_login=true").getLoginsAllowed().get("microsoft"));
	}

	@Test
	void listsTheMicrosoftLoginOnceUnderItsName() throws IOException {
		SocialPropertiesProcessor processor = processor("microsoft_login=true", "ms_login=true",
				"ms_display_name= Contoso Account ");

		List<Map<String, Object>> providers = processor.getAvailableProviders();
		assertEquals(1, providers.size());
		assertEquals("microsoft", providers.get(0).get("provider"));
		assertEquals("Contoso Account", providers.get(0).get("name"));
		assertEquals(AuthProvider.MICROSOFT.getLabel(), providers.get(0).get("label"));
	}

	@Test
	void skipsALoginSettingThatNamesNoProvider() throws IOException {
		SocialPropertiesProcessor processor = processor("acme_login=true", "google_login=true");

		List<Map<String, Object>> providers = processor.getAvailableProviders();
		assertEquals(1, providers.size());
		assertEquals("google", providers.get(0).get("provider"));
		assertTrue(processor.getLoginsAllowed().get("acme"));
	}

	@Test
	void recordsTheSecretsOfTheFileAndOfEveryUpdate() throws Exception {
		try {
			SocialPropertiesProcessor processor = processor("ms_secret_key=zq9xwv7kplm2",
					"ms_client_id=contoso-client");
			assertEquals("contoso-client sent " + AuditSanitizer.REDACTED,
					SecretRedactor.redactError("contoso-client sent zq9xwv7kplm2"));

			processor.updateProviderProperties("ms", Map.of("secret_key", "ab3cde9fgh1j"));
			assertEquals("sent " + AuditSanitizer.REDACTED, SecretRedactor.redactError("sent ab3cde9fgh1j"));
		} finally {
			SecretRedactor.forgetSecrets(file().toString());
		}
	}

	@Test
	void writesProviderSettingsUnderTheProvidersName() throws Exception {
		SocialPropertiesProcessor processor = processor("ms_tenant=fabrikam");

		processor.updateProviderProperties("ms", Map.of("tenant", "contoso"));

		assertEquals("contoso", processor.getProperty("microsoft_tenant"));
		assertEquals("contoso", processor.getProviderProperty(AuthProvider.MICROSOFT, "tenant"));
		assertTrue(Files.readString(file()).contains("microsoft_tenant"));
	}
}
