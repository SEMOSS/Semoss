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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NonoSandboxUnitTests {

	@Test
	void workspaceCreatesLayoutAndMapsPathsSafely(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("user-nono"), temp.resolve("io"));
		assertTrue(Files.isDirectory(ws.rwRoot()));
		assertTrue(Files.isDirectory(ws.roRoot()));
		assertTrue(Files.isDirectory(ws.tmpDir()));
		assertTrue(Files.isDirectory(ws.ioDir()));

		Path host = temp.resolve("project/Foo");
		Path rwDest = ws.depositPath(host.toString(), false);
		Path roDest = ws.depositPath(host.toString(), true);
		assertTrue(rwDest.startsWith(ws.rwRoot()));
		assertTrue(roDest.startsWith(ws.roRoot()));
		assertNull(ws.resolveDeposited(host.toString()));

		assertThrows(IllegalArgumentException.class, () -> ws.depositPath("/", false));
	}

	@Test
	void transporterDepositsViewOnlyAndUpgradesToEditorAndRevokes(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("nono"), temp.resolve("io"));
		NonoTransporter transporter = new NonoTransporter(ws);

		Path proj = temp.resolve("project/App1");
		Files.createDirectories(proj.resolve("version/assets"));
		Files.createDirectories(proj.resolve("version/.git"));
		Files.writeString(proj.resolve("version/assets/app.py"), "print('hi')\n");
		Files.writeString(proj.resolve("version/.git/HEAD"), "ref: refs/heads/main\n");

		// View-only deposit goes into ro/ and omits .git
		assertTrue(transporter.transport(proj.toString(), true));
		Path roCopy = ws.depositPath(proj.toString(), true);
		assertTrue(Files.exists(roCopy.resolve("version/assets/app.py")));
		assertFalse(Files.exists(roCopy.resolve("version/.git/HEAD")));
		assertEquals(roCopy, ws.resolveDeposited(proj.toString()));

		// Upgrade to editor moves deposit into rw/ and removes ro/ copy
		assertTrue(transporter.transport(proj.toString(), false));
		Path rwCopy = ws.depositPath(proj.toString(), false);
		assertTrue(Files.exists(rwCopy.resolve("version/assets/app.py")));
		assertTrue(Files.exists(rwCopy.resolve("version/.git/HEAD")));
		assertFalse(Files.exists(roCopy));
		assertEquals(rwCopy, ws.resolveDeposited(proj.toString()));

		// Revoke removes the deposit
		assertTrue(transporter.revoke(proj.toString()));
		assertFalse(Files.exists(rwCopy));
		assertNull(ws.resolveDeposited(proj.toString()));
	}

	@Test
	void transporterSyncBackCopiesEditsAndSkipsSymlinks(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("nono"), temp.resolve("io"));
		NonoTransporter transporter = new NonoTransporter(ws);

		Path proj = temp.resolve("project/App2");
		Files.createDirectories(proj);
		Files.writeString(proj.resolve("data.txt"), "v1");

		Path outsideSecret = temp.resolve("outside.txt");
		Files.writeString(outsideSecret, "do-not-overwrite");

		assertTrue(transporter.transport(proj.toString(), false));
		Path rwCopy = ws.depositPath(proj.toString(), false);

		// Simulate worker modifying existing file, creating new file, and planting a symlink
		Files.writeString(rwCopy.resolve("data.txt"), "v2-edited-by-worker");
		Files.writeString(rwCopy.resolve("new_output.csv"), "a,b\n1,2\n");
		Files.createSymbolicLink(rwCopy.resolve("evil_link.txt"), outsideSecret);

		int synced = transporter.syncBack(proj.toString());
		assertEquals(2, synced);
		assertEquals("v2-edited-by-worker", Files.readString(proj.resolve("data.txt")));
		assertEquals("a,b\n1,2\n", Files.readString(proj.resolve("new_output.csv")));
		assertFalse(Files.exists(proj.resolve("evil_link.txt")));
		assertEquals("do-not-overwrite", Files.readString(outsideSecret));
	}

	@Test
	void commandBuilderEnforcesNetworkAndTmpdirPolicy(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("nono"), temp.resolve("io"));
		Path serverDir = Files.createDirectories(ws.rwRoot().resolve("a1"));
		Path pyBase = Files.createDirectories(temp.resolve("py"));
		Path uds = ws.ioDir().resolve("w.sock");

		// Default: fail-closed --block-net
		NonoCommandBuilder.Options blocked = new NonoCommandBuilder.Options("nono", false, List.of(), List.of());
		List<String> cmd = NonoCommandBuilder.forPythonWorker(blocked, ws, serverDir, "/usr/bin/python3",
				pyBase.toString(), "9999", "p_test", "-1", "INFO", uds);
		assertEquals("nono", cmd.get(0));
		assertEquals("run", cmd.get(1));
		assertTrue(cmd.contains("--block-net"));
		assertFalse(cmd.contains("--allow-net"));
		assertTrue(cmd.contains("--allow-unix-socket-dir-bind"));
		assertTrue(cmd.contains(ws.ioDir().toString()));
		assertTrue(cmd.contains("--uds-path"));
		assertTrue(cmd.contains(uds.toString()));

		// Domain allowlist overrides --block-net and --allow-net
		NonoCommandBuilder.Options domains = new NonoCommandBuilder.Options("nono", false,
				List.of("pypi.org", "api.openweathermap.org"), List.of());
		List<String> domainCmd = NonoCommandBuilder.forShellExec(domains, ws, serverDir, "echo hi");
		assertFalse(domainCmd.contains("--block-net"));
		assertTrue(domainCmd.contains("--allow-domain"));
		assertTrue(domainCmd.contains("pypi.org"));
		assertTrue(domainCmd.contains("api.openweathermap.org"));

		// Environment scrubbing pins TMPDIR and HOME inside workspace and sets secrets file when given
		Path secretsDir = Files.createDirectories(temp.resolve("sandbox-secrets"));
		Map<String, String> env = new HashMap<>();
		env.put("PATH", "/usr/bin:/bin");
		env.put("AWS_SECRET_ACCESS_KEY", "super-secret");
		env.put("TMPDIR", "/tmp");
		NonoCommandBuilder.configureEnvironment(env, ws, true, null, secretsDir);
		assertNull(env.get("AWS_SECRET_ACCESS_KEY"));
		assertEquals(ws.tmpDir().toString(), env.get("TMPDIR"));
		assertEquals(ws.homeDir().toString(), env.get("HOME"));
		assertEquals(secretsDir.resolve(JailSecrets.FILE).toString(), env.get("SEMOSS_SANDBOX_SECRETS_FILE"));

		List<String> cmdWithSecrets = NonoCommandBuilder.forPythonWorker(blocked, ws, serverDir, "/usr/bin/python3",
				pyBase.toString(), "9999", "p_test", "-1", "INFO", uds, secretsDir);
		assertTrue(cmdWithSecrets.contains(secretsDir.toString()));
	}

	@Test
	void liveNonoEnforcesLandlockReadWriteReadOnlyAndBlockNet(@TempDir Path temp) throws Exception {
		Assumptions.assumeTrue(isNonoAvailable(), "nono CLI or Landlock not available in this environment");

		// Use a workspace under user home cache (not /tmp) to avoid host /tmp implicit grants
		Path base = Files.createTempDirectory(
				Files.createDirectories(Path.of(System.getProperty("user.home"), ".cache")), "nono-junit-");
		try {
			NonoWorkspace ws = new NonoWorkspace(base.resolve("ws"), base.resolve("io"));
			NonoTransporter transporter = new NonoTransporter(ws);

			Path secretFile = base.resolve("host-secret.txt");
			Files.writeString(secretFile, "HOST-SECRET-VALUE");

			Path rwProj = Files.createDirectories(base.resolve("proj-rw"));
			Files.writeString(rwProj.resolve("in.txt"), "hello-rw");
			Path roProj = Files.createDirectories(base.resolve("proj-ro"));
			Files.writeString(roProj.resolve("readme.txt"), "hello-ro");

			assertTrue(transporter.transport(rwProj.toString(), false));
			assertTrue(transporter.transport(roProj.toString(), true));
			Path rwDeposited = ws.depositPath(rwProj.toString(), false);
			Path roDeposited = ws.depositPath(roProj.toString(), true);

			String script = String.join("\n",
					"set -u",
					// 1. Secret outside grants must fail
					"if cat '" + secretFile + "' >/dev/null 2>&1; then echo FAIL_SECRET_READ; exit 10; fi",
					"echo OK_SECRET_BLOCKED",
					// 2. Read deposited RO file succeeds, write to RO dir fails
					"RO_VAL=$(cat '" + roDeposited.resolve("readme.txt") + "')",
					"test \"$RO_VAL\" = 'hello-ro' || { echo FAIL_RO_READ; exit 11; }",
					"if echo bad > '" + roDeposited.resolve("mut.txt") + "' 2>/dev/null; then echo FAIL_RO_WRITE; exit 12; fi",
					"echo OK_RO_ENFORCED",
					// 3. Read + write in deposited RW dir succeeds
					"RW_VAL=$(cat '" + rwDeposited.resolve("in.txt") + "')",
					"test \"$RW_VAL\" = 'hello-rw' || { echo FAIL_RW_READ; exit 13; }",
					"printf 'from-nono' > '" + rwDeposited.resolve("out.txt") + "'",
					"echo OK_RW_WRITE");

			NonoCommandBuilder.Options opts = new NonoCommandBuilder.Options("nono", false, List.of(), List.of());
			List<String> cmd = NonoCommandBuilder.forShellExec(opts, ws, ws.rwRoot(), script);
			ProcessBuilder pb = new ProcessBuilder(cmd);
			pb.directory(ws.rwRoot().toFile());
			NonoCommandBuilder.configureEnvironment(pb.environment(), ws, true, null);
			// Keep stderr separate so nono's startup banner does not mix into Python's stdout protocol.
			Process p = pb.start();
			String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
			assertTrue(p.waitFor(15, TimeUnit.SECONDS), "nono command timed out: " + out);
			assertEquals(0, p.exitValue(), "nono probe failed:\n" + out);
			assertTrue(out.contains("OK_SECRET_BLOCKED"), out);
			assertTrue(out.contains("OK_RO_ENFORCED"), out);
			assertTrue(out.contains("OK_RW_WRITE"), out);

			// Sync back should bring out.txt to the host project directory
			assertEquals(1, transporter.syncBack(rwProj.toString()));
			assertEquals("from-nono", Files.readString(rwProj.resolve("out.txt")));
			assertNotNull(ws.resolveDeposited(rwProj.toString()));
		} finally {
			org.apache.commons.io.FileUtils.deleteQuietly(base.toFile());
		}
	}

	@Test
	void transporterResolveSandboxPathAndFetchBack(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("nono"), temp.resolve("io"));
		NonoTransporter transporter = new NonoTransporter(ws);
		Path proj = Files.createDirectories(temp.resolve("project/App3"));
		Files.writeString(proj.resolve("note.txt"), "initial");

		// Before deposit, resolves to host path unchanged
		assertEquals(proj.toString(), transporter.resolveSandboxPath(proj.toString()));

		assertTrue(transporter.transport(proj.toString(), false));
		String mapped = transporter.resolveSandboxPath(proj.toString());
		assertEquals(ws.depositPath(proj.toString(), false).toString(), mapped);

		// Existing subpath and not-yet-created output subpath both resolve under the deposit
		assertEquals(Path.of(mapped, "note.txt").toString(),
				transporter.resolveSandboxPath(proj.resolve("note.txt").toString()));
		assertEquals(Path.of(mapped, "subdir/new.output").toString(),
				transporter.resolveSandboxPath(proj.resolve("subdir/new.output").toString()));

		Files.writeString(Path.of(mapped).resolve("note.txt"), "updated");
		assertEquals(1, transporter.fetchBack(proj.toString()));
		assertEquals("updated", Files.readString(proj.resolve("note.txt")));
	}

	@Test
	void liveNonoStatefulPythonWorkerMidSessionDepositAndRevoke() throws Exception {
		Assumptions.assumeTrue(isNonoAvailable(), "nono CLI or Landlock not available in this environment");
		Assumptions.assumeTrue(Files.exists(Path.of("/usr/bin/python3")), "/usr/bin/python3 required");

		Path base = Files.createTempDirectory(
				Files.createDirectories(Path.of(System.getProperty("user.home"), ".cache")), "nono-py-");
		try {
			NonoWorkspace ws = new NonoWorkspace(base.resolve("ws"), base.resolve("io"));
			NonoTransporter transporter = new NonoTransporter(ws);
			Path dynProj = Files.createDirectories(base.resolve("dyn-proj"));
			Files.writeString(dynProj.resolve("dyn_helper.py"), "ANSWER = 99\n");

			String pyScript = String.join("\n",
					"import os, socket, sys",
					"x = 123",
					"print('READY', flush=True)",
					"dep = sys.stdin.readline().strip()",
					"sys.path.insert(0, dep)",
					"import dyn_helper",
					"assert x == 123 and dyn_helper.ANSWER == 99",
					"with open(os.path.join(dep, 'created.txt'), 'w') as f: f.write('live-edit')",
					"try:",
					"    s = socket.create_connection(('1.1.1.1', 443), timeout=1)",
					"    s.close()",
					"    print('FAIL_NET', flush=True); sys.exit(20)",
					"except OSError:",
					"    pass",
					"print('PHASE2_OK', flush=True)",
					"sys.stdin.readline()",
					"assert not os.path.exists(os.path.join(dep, 'dyn_helper.py'))",
					"print('REVOKE_OK', flush=True)");

			NonoCommandBuilder.Options opts = new NonoCommandBuilder.Options("nono", false, List.of(), List.of());
			List<String> cmd = NonoCommandBuilder.forShellExec(opts, ws, ws.rwRoot(),
					"/usr/bin/python3 -u -c " + shellQuote(pyScript));
			ProcessBuilder pb = new ProcessBuilder(cmd);
			pb.directory(ws.rwRoot().toFile());
			NonoCommandBuilder.configureEnvironment(pb.environment(), ws, true, null);
			// Keep stderr separate so nono's startup banner does not mix into Python's stdout protocol.
			Process p = pb.start();
			try (var reader = new java.io.BufferedReader(
					new java.io.InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8));
					var writer = new java.io.BufferedWriter(
							new java.io.OutputStreamWriter(p.getOutputStream(), StandardCharsets.UTF_8))) {
				assertEquals("READY", reader.readLine());

				// Mid-session deposit while Python is alive
				assertTrue(transporter.transport(dynProj.toString(), false));
				String deposited = transporter.resolveSandboxPath(dynProj.toString());
				writer.write(deposited + "\n");
				writer.flush();

				assertEquals("PHASE2_OK", reader.readLine());
				assertEquals(1, transporter.fetchBack(dynProj.toString()));
				assertEquals("live-edit", Files.readString(dynProj.resolve("created.txt")));

				// Mid-session revoke
				assertTrue(transporter.revoke(dynProj.toString()));
				writer.write("CHECK_REVOKE\n");
				writer.flush();

				assertEquals("REVOKE_OK", reader.readLine());
			}
			assertTrue(p.waitFor(10, TimeUnit.SECONDS));
			assertEquals(0, p.exitValue());
		} finally {
			org.apache.commons.io.FileUtils.deleteQuietly(base.toFile());
		}
	}

	@Test
	void nonoSecretsGeneratesHostOnlyFilesAndProfileWithPhantomEnvMap(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("ws"), temp.resolve("io"));
		java.util.Properties props = new java.util.Properties();
		props.setProperty("SANDBOX_SECRETS",
				"[{\"name\":\"OPENWEATHER_API_KEY\",\"hosts\":[\"api.openweathermap.org\"],\"inject_mode\":\"query_param\",\"query_param_name\":\"appid\"}]");
		props.setProperty("SANDBOX_SECRET_OPENWEATHER_API_KEY", "super-real-api-key-999");

		List<NonoSecrets.SecretSpec> specs = NonoSecrets.parseProjectSecrets("c6643a1d-6a21-486c-a534-7c4b582438e1",
				props);
		assertEquals(1, specs.size());
		assertEquals("query_param", specs.get(0).injectMode());
		assertEquals("appid", specs.get(0).queryParamName());

		NonoSecrets.Bundle bundle = NonoSecrets.prepare(ws, "test1", specs, List.of("pypi.org"));
		assertTrue(bundle.hasSecrets());
		assertTrue(Files.exists(bundle.profilePath()));
		String profileJson = Files.readString(bundle.profilePath());
		assertTrue(profileJson.contains("api.openweathermap.org"));
		assertTrue(profileJson.contains("pypi.org"));
		assertTrue(profileJson.contains("\"query_param_name\": \"appid\""));
		assertFalse(profileJson.contains("super-real-api-key-999"), "real secret must stay in 0600 file, not profile");
		assertEquals("{\"c6643a1d\":{\"OPENWEATHER_API_KEY\":\"OPENWEATHER_API_KEY__c6643a1d\"}}",
				bundle.phantomEnvJson());
	}

	@Test
	void configureEnvironmentPrependsSandboxPathAndShellExecIsSilent(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("ws"), temp.resolve("io"));
		java.util.Map<String, String> env = new java.util.HashMap<>();
		env.put("PATH", "/usr/bin:/bin");
		env.put("SECRET_TOKEN", "should-be-scrubbed");

		NonoCommandBuilder.configureEnvironment(env, ws, true, "/usr/lib/python/semossvenv/bin");
		assertFalse(env.containsKey("SECRET_TOKEN"));
		assertEquals("/usr/lib/python/semossvenv/bin:/usr/bin:/bin", env.get("PATH"));

		List<String> shellCmd = NonoCommandBuilder.forShellExec(
				new NonoCommandBuilder.Options("nono", false, List.of(), List.of()), ws, ws.rwRoot(), "ls -la");
		assertTrue(shellCmd.contains("--silent"), "shell exec should suppress nono startup banner");
	}

	@Test
	void syncBackNeverOverwritesNewerHostEditAndRefreshFromHostSyncsForward(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("ws"), temp.resolve("io"));
		NonoTransporter transporter = new NonoTransporter(ws);

		Path hostDir = temp.resolve("proj");
		Files.createDirectories(hostDir.resolve("portals"));
		Path hostIndex = hostDir.resolve("portals/index.html");
		Files.writeString(hostIndex, "<html>old template (short)</html>");
		Files.setLastModifiedTime(hostIndex, java.nio.file.attribute.FileTime.fromMillis(1_700_000_000_000L));

		assertTrue(transporter.transport(hostDir.toString(), false));
		Path sandboxIndex = Path.of(transporter.resolveSandboxPath(hostIndex.toString()));
		assertEquals("<html>old template (short)</html>", Files.readString(sandboxIndex));

		// Simulate WriteFile editing the host file directly with newer mtime and different size
		String updated = "<html>brand new prime sieve app with much more content</html>";
		Files.writeString(hostIndex, updated);
		Files.setLastModifiedTime(hostIndex, java.nio.file.attribute.FileTime.fromMillis(1_700_000_010_000L));

		// Post-Python syncBack must NOT revert the newer host file
		assertEquals(0, transporter.syncBack(hostDir.toString()));
		assertEquals(updated, Files.readString(hostIndex));
		assertEquals(updated, Files.readString(sandboxIndex));

		// Simulate WriteObjectToFile creating a new host file after initial deposit
		Path tempPy = hostDir.resolve("temp_script.py");
		Files.writeString(tempPy, "x = 42\n");
		transporter.refreshFromHost();
		Path sandboxTempPy = Path.of(transporter.resolveSandboxPath(tempPy.toString()));
		assertTrue(Files.exists(sandboxTempPy));
		assertEquals("x = 42\n", Files.readString(sandboxTempPy));
	}

	private static String shellQuote(String s) {
		return "'" + s.replace("'", "'\"'\"'") + "'";
	}

	private static boolean isNonoAvailable() {
		try {
			Process p = new ProcessBuilder("nono", "--version").redirectErrorStream(true).start();
			if (!p.waitFor(5, TimeUnit.SECONDS) || p.exitValue() != 0) {
				return false;
			}
			// Verify Landlock is actually usable in this test environment
			Process probe = new ProcessBuilder("nono", "run", "--no-diagnostics", "--no-rollback", "--block-net", "--",
					"/bin/true").redirectErrorStream(true).start();
			return probe.waitFor(10, TimeUnit.SECONDS) && probe.exitValue() == 0;
		} catch (Exception e) {
			return false;
		}
	}
}
