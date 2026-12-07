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
	void writesProviderSettingsUnderTheProvidersName() throws Exception {
		SocialPropertiesProcessor processor = processor("ms_tenant=fabrikam");

		processor.updateProviderProperties("ms", Map.of("tenant", "contoso"));

		assertEquals("contoso", processor.getProperty("microsoft_tenant"));
		assertEquals("contoso", processor.getProviderProperty(AuthProvider.MICROSOFT, "tenant"));
		assertTrue(Files.readString(file()).contains("microsoft_tenant"));
	}
}
