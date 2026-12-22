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
package prerna.io.connector.ms.obo;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;

/** Settings, users and a fake Entra shared by the on-behalf-of tests. */
final class OboFixtures {

	static final String BLUEPRINT = "11111111-1111-1111-1111-111111111111";
	static final String AGENT = "22222222-2222-2222-2222-222222222222";
	static final String TENANT = "contoso.onmicrosoft.com";
	static final String ENDPOINT = "https://login.microsoftonline.com/" + TENANT + "/oauth2/v2.0/token";

	private OboFixtures() {

	}

	/** A complete obo deployment, with the SEMOSS Microsoft login, plus overrides. */
	static Map<String, String> settings(String... overrides) {
		Map<String, String> settings = new HashMap<>();
		settings.put("ms_agent_mode", "obo");
		settings.put("ms_tenant", TENANT);
		settings.put("ms_client_id", "semoss-app");
		settings.put("ms_secret_key", "semoss-secret");
		settings.put("ms_agent_blueprint_client_id", BLUEPRINT);
		settings.put("ms_agent_blueprint_secret", "s3cret");
		settings.put("ms_agent_identity_id", AGENT);
		for (int i = 0; i + 1 < overrides.length; i += 2) {
			if (overrides[i + 1] == null) {
				settings.remove(overrides[i]);
			} else {
				settings.put(overrides[i], overrides[i + 1]);
			}
		}
		return settings;
	}

	static MicrosoftOboSettings obo(String... overrides) {
		return new MicrosoftOboSettings(settings(overrides)::get);
	}

	/** A signed in user with this email and, unless null, a Microsoft login with this refresh token. */
	static User user(String email, String refreshToken) {
		User user = mock(User.class);
		AccessToken primary = new AccessToken();
		primary.setProvider(AuthProvider.NATIVE);
		primary.setId(email);
		primary.setEmail(email);
		AccessToken ms = new AccessToken();
		ms.setProvider(AuthProvider.MICROSOFT);
		ms.setId("ms-" + email);
		ms.setEmail(email);
		ms.setAccess_token(email + "-own-token");
		ms.setRefresh_token(refreshToken);
		when(user.isLoggedIn()).thenReturn(true);
		when(user.getPrimaryLoginToken()).thenReturn(primary);
		when(user.getAccessToken(AuthProvider.MICROSOFT)).thenReturn(ms);
		return user;
	}

	/**
	 * Answers each token request with T1, T2, ... and a rotated refresh token R1,
	 * R2, ..., and records it.
	 */
	static final class FakeEntra implements MicrosoftOboTokenProvider.TokenEndpoint {
		final List<String> urls = new ArrayList<>();
		final List<Map<String, String>> forms = new ArrayList<>();
		int refuseAt = -1;
		/** What a refusal says; Entra's answer to an unknown client by default. */
		String refusal = "{\"error\":\"invalid_client\",\"error_description\":\"AADSTS7000215: Invalid client"
				+ " secret provided.\\r\\nTrace ID: abc\\r\\nCorrelation ID: c0rr\",\"error_codes\":[7000215],"
				+ "\"correlation_id\":\"c0rr\"}";
		boolean rotateRefreshTokens;

		@Override
		public MicrosoftOboTokenProvider.TokenReply post(String url, Map<String, String> form) {
			this.urls.add(url);
			this.forms.add(new LinkedHashMap<>(form));
			int n = this.forms.size();
			if (n == this.refuseAt) {
				return new MicrosoftOboTokenProvider.TokenReply(400, this.refusal);
			}
			String refresh = this.rotateRefreshTokens ? ",\"refresh_token\":\"R" + n + "\"" : "";
			return new MicrosoftOboTokenProvider.TokenReply(200,
					"{\"access_token\":\"T" + n + "\",\"expires_in\":3600" + refresh + "}");
		}
	}

	/** A blueprint's certificate: its PEM file (key, then certificate) and the certificate itself. */
	record Certificate(Path pem, X509Certificate certificate, PrivateKey key) {
		/** @return the certificate's SHA-1 thumbprint, as the Entra portal shows it */
		String sha1() throws Exception {
			return HexFormat.of().withUpperCase()
					.formatHex(MessageDigest.getInstance("SHA-1").digest(this.certificate.getEncoded()));
		}

		/** @return a PEM file holding only the private key */
		Path keyOnly() throws Exception {
			Path keyOnly = this.pem.resolveSibling(this.pem.getFileName() + ".key-only.pem");
			Files.writeString(keyOnly, pemBlock("PRIVATE KEY", this.key.getEncoded()));
			return keyOnly;
		}
	}

	/** A new self-signed RSA certificate, made with the JDK's keytool, written as PEM into dir. */
	static Certificate selfSignedCertificate(Path dir, String name) throws Exception {
		Path p12 = dir.resolve(name + ".p12");
		Process keytool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
				"-genkeypair", "-alias", name, "-keyalg", "RSA", "-keysize", "2048", "-dname", "CN=" + name,
				"-validity", "2", "-storetype", "PKCS12", "-keystore", p12.toString(), "-storepass", "changeit")
				.redirectErrorStream(true).start();
		keytool.getInputStream().readAllBytes();
		if (keytool.waitFor() != 0) {
			throw new IllegalStateException("keytool could not make a certificate");
		}
		KeyStore store = KeyStore.getInstance("PKCS12");
		try (InputStream in = Files.newInputStream(p12)) {
			store.load(in, "changeit".toCharArray());
		}
		PrivateKey key = (PrivateKey) store.getKey(name, "changeit".toCharArray());
		X509Certificate certificate = (X509Certificate) store.getCertificate(name);
		Path pem = dir.resolve(name + ".pem");
		Files.writeString(pem, pemBlock("PRIVATE KEY", key.getEncoded()) + pemBlock("CERTIFICATE", certificate.getEncoded()));
		return new Certificate(pem, certificate, key);
	}

	private static String pemBlock(String type, byte[] der) {
		return "-----BEGIN " + type + "-----\n"
				+ Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(der)
				+ "\n-----END " + type + "-----\n";
	}

	static MicrosoftOboTokenProvider provider(FakeEntra entra, Map<String, String> env,
			MicrosoftOboTokenProvider.MetadataEndpoint metadata) {
		Map<String, String> social = settings();
		return new MicrosoftOboTokenProvider(entra, metadata, social::get, env::get);
	}

	static MicrosoftOboTokenProvider provider(FakeEntra entra) {
		return provider(entra, new HashMap<>(), (url, headers) -> {
			throw new AssertionError("no managed identity call expected");
		});
	}
}
