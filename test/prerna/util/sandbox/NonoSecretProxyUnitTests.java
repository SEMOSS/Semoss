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
package prerna.util.sandbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyFactory;
import java.security.Signature;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.util.sandbox.NonoSecrets.SecretSpec;

/**
 * The standalone nono secret proxy: its CA, the profile it is started with, and the command line of
 * a worker that may reach only that proxy. The live restart behavior is in
 * {@link NonoSecretProxyLiveTests}.
 */
class NonoSecretProxyUnitTests {

	private static final Function<String, List<InetAddress>> PUBLIC_DNS = host -> {
		try {
			return List.of(InetAddress.getByAddress(new byte[] { 93, (byte) 184, (byte) 216, 34 }));
		} catch (Exception e) {
			throw new IllegalStateException(e);
		}
	};

	private static SecretSpec spec(String project, String name, String value, String... hosts) {
		return new SecretSpec(project, name, value, List.of(hosts), "header", null, "X-Api-Key", null);
	}

	private static NonoWorkspace workspace(Path temp) throws Exception {
		return new NonoWorkspace(temp.resolve("root"), temp.resolve("io"));
	}

	// ------------------------------------------------------------------ the CA

	@Test
	void theCaIsASelfSignedCaWhoseKeyMatchesItsCertificate(@TempDir Path temp) throws Exception {
		NonoProxyCa.Material ca = NonoProxyCa.ensure(temp.resolve("ca"));

		X509Certificate cert = NonoProxyCa.parse(Files.readString(ca.certPem()));
		cert.verify(cert.getPublicKey()); // signed by its own key
		assertTrue(cert.getBasicConstraints() >= 0, "must be a CA");
		boolean[] usage = cert.getKeyUsage();
		assertTrue(usage[5] && usage[6], "keyCertSign and cRLSign");

		String pem = Files.readString(ca.keyPem()).replaceAll("-----[A-Z ]+-----", "").replaceAll("\\s", "");
		var key = KeyFactory.getInstance("EC")
				.generatePrivate(new PKCS8EncodedKeySpec(Base64.getDecoder().decode(pem)));
		Signature sig = Signature.getInstance("SHA256withECDSA");
		sig.initSign(key);
		sig.update(new byte[] { 1, 2, 3 });
		byte[] signed = sig.sign();
		Signature check = Signature.getInstance("SHA256withECDSA");
		check.initVerify(cert.getPublicKey());
		check.update(new byte[] { 1, 2, 3 });
		assertTrue(check.verify(signed), "the key must belong to the certificate");
	}

	@Test
	void theCaKeyIsOwnerOnlyAndTheDirectoryIsPrivate(@TempDir Path temp) throws Exception {
		NonoProxyCa.Material ca = NonoProxyCa.ensure(temp.resolve("ca"));

		assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(ca.keyPem())));
		assertEquals("rwx------", PosixFilePermissions.toString(Files.getPosixFilePermissions(ca.keyPem().getParent())));
	}

	@Test
	void theCaIsKeptWhileValidAndRenewedBeforeItExpires(@TempDir Path temp) throws Exception {
		Path dir = temp.resolve("ca");
		NonoProxyCa.Material first = NonoProxyCa.ensure(dir);
		String firstCert = Files.readString(first.certPem());

		NonoProxyCa.ensure(dir);
		assertEquals(firstCert, Files.readString(first.certPem()), "a valid CA is reused, so workers keep trusting it");

		Instant nearExpiry = Instant.now().plus(Duration.ofDays(NonoProxyCa.VALIDITY_DAYS - 5));
		NonoProxyCa.ensure(dir, nearExpiry);
		assertNotEquals(firstCert, Files.readString(first.certPem()), "renewed once it is close to expiring");
	}

	// ------------------------------------------------------------------ the profile

	@Test
	void theProfileHasARouteForEachAdmittedHostAndNeverAnInternalOne(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = workspace(temp);
		var profile = NonoSecrets.prepareProxyProfile(ws, List.of("p1"), List.of("*.ncbi.nlm.nih.gov"), PUBLIC_DNS,
				id -> List.of(spec("p1", "NCBI_API_KEY", "v1", "eutils.ncbi.nlm.nih.gov", "127.0.0.1", "localhost")));

		JsonObject network = JsonParser.parseString(Files.readString(profile.profilePath())).getAsJsonObject()
				.getAsJsonObject("network");
		assertEquals(1, network.getAsJsonObject("custom_credentials").size(), "only the public host gets a route");
		String routes = network.getAsJsonObject("custom_credentials").toString();
		assertTrue(routes.contains("https://eutils.ncbi.nlm.nih.gov"));
		assertFalse(routes.contains("127.0.0.1") || routes.contains("localhost"));
		assertEquals(Map.of("p1", Map.of("NCBI_API_KEY", NonoSecrets.PROXY_PLACEHOLDER)), profile.secretMap());
	}

	@Test
	void aSecretHostOutsideTheAdminAllowlistGetsNoRoute(@TempDir Path temp) throws Exception {
		var profile = NonoSecrets.prepareProxyProfile(workspace(temp), List.of("p1"), List.of("api.example.com"),
				PUBLIC_DNS, id -> List.of(spec("p1", "KEY", "v", "evil.example.org")));

		assertTrue(profile.secretMap().isEmpty());
		JsonObject network = JsonParser.parseString(Files.readString(profile.profilePath())).getAsJsonObject()
				.getAsJsonObject("network");
		assertEquals(0, network.getAsJsonObject("custom_credentials").size());
		assertEquals("[\"api.example.com\"]", network.getAsJsonArray("allow_domain").toString());
	}

	@Test
	void theProxyAlwaysHasAProfileEvenWithNoSecretsSoAProjectCanBeAddedLater(@TempDir Path temp) throws Exception {
		var profile = NonoSecrets.prepareProxyProfile(workspace(temp), List.of(), List.of("api.example.com"),
				PUBLIC_DNS, id -> List.of());

		assertTrue(Files.isRegularFile(profile.profilePath()));
		assertTrue(profile.secretMap().isEmpty());
	}

	@Test
	void aProxyWithoutAnAllowlistIsRefused(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = workspace(temp);
		assertThrows(IllegalArgumentException.class,
				() -> NonoSecrets.prepareProxyProfile(ws, List.of("p1"), List.of(), PUBLIC_DNS, id -> List.of()));
	}

	@Test
	void theFingerprintChangesWhenAProjectIsAddedOrAValueIsRotatedButNotOtherwise(@TempDir Path temp)
			throws Exception {
		NonoWorkspace ws = workspace(temp);
		List<String> admin = List.of("a.example.com", "b.example.com");
		var one = NonoSecrets.prepareProxyProfile(ws, List.of("p1"), admin, PUBLIC_DNS,
				id -> List.of(spec("p1", "A_KEY", "v1", "a.example.com")));
		var same = NonoSecrets.prepareProxyProfile(ws, List.of("p1"), admin, PUBLIC_DNS,
				id -> List.of(spec("p1", "A_KEY", "v1", "a.example.com")));
		var rotated = NonoSecrets.prepareProxyProfile(ws, List.of("p1"), admin, PUBLIC_DNS,
				id -> List.of(spec("p1", "A_KEY", "v2", "a.example.com")));
		var added = NonoSecrets.prepareProxyProfile(ws, List.of("p1", "p2"), admin, PUBLIC_DNS,
				id -> id.equals("p1") ? List.of(spec("p1", "A_KEY", "v1", "a.example.com"))
						: List.of(spec("p2", "B_KEY", "w", "b.example.com")));

		assertEquals(one.fingerprint(), same.fingerprint(), "nothing changed, so the proxy is not restarted");
		assertNotEquals(one.fingerprint(), rotated.fingerprint(), "a rotated value restarts the proxy");
		assertNotEquals(one.fingerprint(), added.fingerprint(), "a newly loaded project restarts the proxy");
	}

	@Test
	void secretFilesAreOwnerOnlyAndHoldTheRealValue(@TempDir Path temp) throws Exception {
		var profile = NonoSecrets.prepareProxyProfile(workspace(temp), List.of("p1"), List.of("a.example.com"),
				PUBLIC_DNS, id -> List.of(spec("p1", "A_KEY", "the-real-value", "a.example.com")));

		Path secret = profile.files().stream().filter(f -> f.toString().endsWith(".secret")).findFirst().orElseThrow();
		assertEquals("the-real-value", Files.readString(secret));
		assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(secret)));
		assertFalse(Files.readString(profile.profilePath()).contains("the-real-value"),
				"the profile names the file, never the value");
	}

	// ------------------------------------------------------------------ the worker's command

	@Test
	void aWorkerViaTheProxyMayConnectOnlyToTheProxyPort(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = workspace(temp);
		Path pki = ws.root().resolve("pki");
		Path profile = temp.resolve("base.json");
		var opts = new NonoCommandBuilder.Options("nono", false, List.of("api.example.com"), List.of(), profile, true);

		List<String> cmd = NonoCommandBuilder.forPythonWorker(opts, ws, temp.resolve("srv"), "/usr/bin/python3",
				"/opt/py", "1234", "p_x", "60", "INFO", temp.resolve("w.sock"), null,
				new NonoCommandBuilder.ProxyAccess(18777, pki));

		int block = cmd.indexOf("--block-net");
		assertTrue(block > 0, "all direct network is blocked");
		assertEquals("--allow-connect-port", cmd.get(block + 1));
		assertEquals("18777", cmd.get(block + 2));
		assertTrue(cmd.contains(pki.toString()), "the public trust files are readable");
		assertFalse(cmd.contains("--allow-domain"), "the proxy, not nono run, owns the allowlist");
		assertFalse(cmd.contains("--allow-net"));
		assertTrue(cmd.contains("--profile") && cmd.contains(profile.toString()));
		assertTrue(block < cmd.indexOf("--"), "network flags come before the command");
	}

	@Test
	void aWorkerWithoutAProxyIsUnchanged(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = workspace(temp);
		var opts = new NonoCommandBuilder.Options("nono", false, List.of(), List.of());

		List<String> cmd = NonoCommandBuilder.forPythonWorker(opts, ws, temp.resolve("srv"), "/usr/bin/python3",
				"/opt/py", "1234", "p_x", "60", "INFO", temp.resolve("w.sock"), null, null);

		assertTrue(cmd.contains("--block-net"));
		assertFalse(cmd.contains("--allow-connect-port"));
		assertNotNull(cmd.get(0));
	}

	@Test
	void aShellExecViaTheProxyMayConnectOnlyToTheProxyPort(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = workspace(temp);
		Path pki = ws.root().resolve("pki");
		Path profile = temp.resolve("base.json");
		var opts = new NonoCommandBuilder.Options("nono", false, List.of("api.example.com"), List.of(), profile, true);

		List<String> cmd = NonoCommandBuilder.forShellExec(opts, ws, ws.rwRoot(), "echo hi",
				new NonoCommandBuilder.ProxyAccess(18778, pki));

		int block = cmd.indexOf("--block-net");
		assertTrue(block > 0, "all direct network is blocked");
		assertEquals("--allow-connect-port", cmd.get(block + 1));
		assertEquals("18778", cmd.get(block + 2));
		assertTrue(cmd.contains(pki.toString()), "the public trust files are readable");
		assertFalse(cmd.contains("--allow-domain"), "the proxy, not nono run, owns the allowlist");
		assertFalse(cmd.contains("--allow-net"));
		assertTrue(block < cmd.indexOf("--"), "network flags come before the command");
	}
}
