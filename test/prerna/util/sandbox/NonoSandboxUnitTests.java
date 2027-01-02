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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.util.SymlinkHelper;
import prerna.util.Utility;

/**
 * Tests the folders, the copies and the command line that run a script under
 * nono. The tests that start nono are skipped where it is not installed.
 */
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
		Path hostData = Files.writeString(proj.resolve("data.txt"), "v1");
		// the worker edits a file that is older than its deposit
		Files.setLastModifiedTime(hostData, FileTime.fromMillis(1_700_000_000_000L));

		Path outsideSecret = temp.resolve("outside.txt");
		Files.writeString(outsideSecret, "do-not-overwrite");

		assertTrue(transporter.transport(proj.toString(), false));
		Path rwCopy = ws.depositPath(proj.toString(), false);

		// Simulate worker modifying existing file,
		// creating new file, and planting a symlink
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

		// Domain allowlist overrides --block-net when NONO_ALLOW_ALL_NETWORK is false
		NonoCommandBuilder.Options domains = new NonoCommandBuilder.Options("nono", false,
				List.of("pypi.org", "api.openweathermap.org"), List.of());
		List<String> domainCmd = NonoCommandBuilder.forShellExec(domains, ws, serverDir, "echo hi");
		assertFalse(domainCmd.contains("--block-net"));
		assertTrue(domainCmd.contains("--allow-domain"));
		assertTrue(domainCmd.contains("pypi.org"));
		assertTrue(domainCmd.contains("api.openweathermap.org"));

		// NONO_ALLOW_ALL_NETWORK=true wins over NONO_ALLOW_DOMAINS
		NonoCommandBuilder.Options allNet = new NonoCommandBuilder.Options("nono", true, List.of("pypi.org"),
				List.of());
		List<String> allNetCmd = NonoCommandBuilder.forShellExec(allNet, ws, serverDir, "echo hi");
		assertTrue(allNetCmd.contains("--allow-net"));
		assertFalse(allNetCmd.contains("--allow-domain"));
		assertFalse(allNetCmd.contains("--block-net"));

		// Environment scrubbing pins TMPDIR and HOME inside
		// workspace and sets secrets file when given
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
	void liveNonoEnforcesLandlockReadWriteReadOnlyAndBlockNet() throws Exception {
		Assumptions.assumeTrue(isNonoAvailable(), "nono is not installed or cannot run a sandboxed command here");

		Path base = createLiveTestFolder("nono-junit-");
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

			String script = String.join("\n", "set -u",
					// 1. Secret outside grants must fail
					"if cat '" + secretFile + "' >/dev/null 2>&1; then echo FAIL_SECRET_READ; exit 10; fi",
					"echo OK_SECRET_BLOCKED",
					// 2. Read deposited RO file succeeds, write to RO dir fails
					"RO_VAL=$(cat '" + roDeposited.resolve("readme.txt") + "')",
					"test \"$RO_VAL\" = 'hello-ro' || { echo FAIL_RO_READ; exit 11; }",
					"if echo bad > '" + roDeposited.resolve("mut.txt")
							+ "' 2>/dev/null; then echo FAIL_RO_WRITE; exit 12; fi",
					"echo OK_RO_ENFORCED",
					// 3. Read + write in deposited RW dir succeeds
					"RW_VAL=$(cat '" + rwDeposited.resolve("in.txt") + "')",
					"test \"$RW_VAL\" = 'hello-rw' || { echo FAIL_RW_READ; exit 13; }",
					"printf 'from-nono' > '" + rwDeposited.resolve("out.txt") + "'", "echo OK_RW_WRITE");

			NonoCommandBuilder.Options opts = new NonoCommandBuilder.Options("nono", false, List.of(), List.of());
			List<String> cmd = NonoCommandBuilder.forShellExec(opts, ws, ws.rwRoot(), script);
			ProcessBuilder pb = new ProcessBuilder(cmd);
			pb.directory(ws.rwRoot().toFile());
			NonoCommandBuilder.configureEnvironment(pb.environment(), ws, true, null);
			// stderr goes to its own file: nono's startup banner stays out of the stdout
			// the test reads, and a failure can still show why nono stopped
			Path errors = base.resolve("nono-errors.txt");
			pb.redirectError(errors.toFile());
			Process p = pb.start();
			String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
			assertTrue(p.waitFor(15, TimeUnit.SECONDS), "nono command timed out: " + out);
			assertEquals(0, p.exitValue(), "nono probe failed:\n" + out + Files.readString(errors));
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
		Path hostNote = Files.writeString(proj.resolve("note.txt"), "initial");
		// "initial" and "updated" have the same length, so only the
		// modified time tells the edit apart. A fixed past time
		// keeps the two writes from landing in the same millisecond.
		Files.setLastModifiedTime(hostNote, FileTime.fromMillis(1_700_000_000_000L));

		// Before deposit, resolves to host path unchanged
		assertEquals(proj.toString(), transporter.resolveSandboxPath(proj.toString()));

		assertTrue(transporter.transport(proj.toString(), false));
		String mapped = transporter.resolveSandboxPath(proj.toString());
		assertEquals(ws.depositPath(proj.toString(), false).toString(), mapped);

		// Existing subpath and not-yet-created output
		// subpath both resolve under the deposit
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
		Assumptions.assumeTrue(isNonoAvailable(), "nono is not installed or cannot run a sandboxed command here");
		Assumptions.assumeTrue(Files.exists(Path.of("/usr/bin/python3")), "/usr/bin/python3 required");

		Path base = createLiveTestFolder("nono-py-");
		try {
			NonoWorkspace ws = new NonoWorkspace(base.resolve("ws"), base.resolve("io"));
			NonoTransporter transporter = new NonoTransporter(ws);
			Path dynProj = Files.createDirectories(base.resolve("dyn-proj"));
			Files.writeString(dynProj.resolve("dyn_helper.py"), "ANSWER = 99\n");

			String pyScript = String.join("\n", "import os, socket, sys", "x = 123", "print('READY', flush=True)",
					"dep = sys.stdin.readline().strip()", "sys.path.insert(0, dep)", "import dyn_helper",
					"assert x == 123 and dyn_helper.ANSWER == 99",
					"with open(os.path.join(dep, 'created.txt'), 'w') as f: f.write('live-edit')", "try:",
					"    s = socket.create_connection(('1.1.1.1', 443), timeout=1)", "    s.close()",
					"    print('FAIL_NET', flush=True); sys.exit(20)", "except OSError:", "    pass",
					"print('PHASE2_OK', flush=True)", "sys.stdin.readline()",
					"assert not os.path.exists(os.path.join(dep, 'dyn_helper.py'))", "print('REVOKE_OK', flush=True)");

			NonoCommandBuilder.Options opts = new NonoCommandBuilder.Options("nono", false, List.of(), List.of());
			List<String> cmd = NonoCommandBuilder.forShellExec(opts, ws, ws.rwRoot(),
					"/usr/bin/python3 -u -c " + shellQuote(pyScript));
			ProcessBuilder pb = new ProcessBuilder(cmd);
			pb.directory(ws.rwRoot().toFile());
			NonoCommandBuilder.configureEnvironment(pb.environment(), ws, true, null);
			// stderr goes to its own file: nono's startup banner stays out of the stdout
			// the test reads, and a failure can still show why nono stopped
			Path errors = base.resolve("nono-errors.txt");
			pb.redirectError(errors.toFile());
			Process p = pb.start();
			try (var reader = new BufferedReader(
					new java.io.InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8));
					var writer = new java.io.BufferedWriter(
							new java.io.OutputStreamWriter(p.getOutputStream(), StandardCharsets.UTF_8))) {
				assertNextLine("READY", reader, errors);

				// Mid-session deposit while Python is alive
				assertTrue(transporter.transport(dynProj.toString(), false));
				String deposited = transporter.resolveSandboxPath(dynProj.toString());
				writer.write(deposited + "\n");
				writer.flush();

				assertNextLine("PHASE2_OK", reader, errors);
				assertEquals(1, transporter.fetchBack(dynProj.toString()));
				assertEquals("live-edit", Files.readString(dynProj.resolve("created.txt")));

				// Mid-session revoke
				assertTrue(transporter.revoke(dynProj.toString()));
				writer.write("CHECK_REVOKE\n");
				writer.flush();

				assertNextLine("REVOKE_OK", reader, errors);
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

		NonoSecrets.Bundle bundle = NonoSecrets.prepare(ws, "test1", specs, false,
				List.of("api.openweathermap.org", "pypi.org"));
		assertTrue(bundle.hasSecrets());
		assertTrue(Files.exists(bundle.profilePath()));
		String profileJson = Files.readString(bundle.profilePath());
		assertTrue(profileJson.contains("api.openweathermap.org"));
		assertTrue(profileJson.contains("pypi.org"));
		assertTrue(profileJson.contains("\"query_param_name\": \"appid\""));
		assertFalse(profileJson.contains("super-real-api-key-999"), "real secret must stay in 0600 file, not profile");
		assertEquals("{\"c6643a1d\":{\"OPENWEATHER_API_KEY\":\"OPENWEATHER_API_KEY__c6643a1d\"}}",
				bundle.phantomEnvJson());
		// Cleanup deletes both secret files and generated profile
		NonoSecrets.cleanup(bundle);
		assertFalse(Files.exists(bundle.profilePath()));
		for (Path p : bundle.managedFiles()) {
			assertFalse(Files.exists(p));
		}
	}

	@Test
	void nonoSecretsBlocksSsrfAndEnforcesAdminNetworkPolicy(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("ws"), temp.resolve("io"));

		// SSRF syntax rejection: loopback, IMDS,
		// RFC1918, raw IP, localhost, .local, .internal
		for (String bad : List.of("127.0.0.1", "169.254.169.254", "10.0.0.1", "192.168.1.5", "localhost",
				"db.localhost", "vault.internal", "printer.local", "singlelabel", "::1")) {
			assertFalse(NonoSecrets.isSafePublicHost(bad, h -> List.of()), "must reject " + bad);
		}
		// DNS-resolved private/loopback/IMDS rejection
		assertFalse(NonoSecrets.isSafePublicHost("rebind.example.com",
				h -> List.of(java.net.InetAddress.getLoopbackAddress())));
		assertFalse(NonoSecrets.isSafePublicHost("imds.example.com", h -> {
			try {
				return List.of(java.net.InetAddress
						.getByAddress(new byte[] { (byte) 169, (byte) 254, (byte) 169, (byte) 254 }));
			} catch (Exception e) {
				throw new RuntimeException(e);
			}
		}));
		assertTrue(NonoSecrets.isSafePublicHost("api.openweathermap.org", h -> List.of()));

		NonoSecrets.SecretSpec spec = new NonoSecrets.SecretSpec("abc12345", "API_KEY", "secret-val",
				List.of("api.openweathermap.org", "evil.example.com"), "header", null, null, null);

		// Admin --block-net (allowNetwork=false, empty allowDomains) must NOT be
		// overridden by project secrets
		NonoSecrets.Bundle blocked = NonoSecrets.prepare(ws, "blocked", List.of(spec), false, List.of(),
				h -> List.of());
		assertFalse(blocked.hasSecrets());

		// Admin NONO_ALLOW_DOMAINS restricts secret
		// hosts when NONO_ALLOW_ALL_NETWORK=false
		NonoSecrets.Bundle subset = NonoSecrets.prepare(ws, "subset", List.of(spec), false,
				List.of("api.openweathermap.org"), h -> List.of());
		assertTrue(subset.hasSecrets());
		String subsetJson = Files.readString(subset.profilePath());
		assertTrue(subsetJson.contains("api.openweathermap.org"));
		assertFalse(subsetJson.contains("evil.example.com"));
		NonoSecrets.cleanup(subset);

		// When NONO_ALLOW_ALL_NETWORK=true, NONO_ALLOW_DOMAINS is ignored for secrets
		// too (SSRF still enforced)
		NonoSecrets.SecretSpec mixedSpec = new NonoSecrets.SecretSpec("abc12345", "API_KEY", "secret-val",
				List.of("api.openweathermap.org", "bar.example.com", "127.0.0.1"), "header", null, null, null);
		NonoSecrets.Bundle allNetSecrets = NonoSecrets.prepare(ws, "allnet", List.of(mixedSpec), true,
				List.of("api.openweathermap.org"), h -> List.of());
		assertTrue(allNetSecrets.hasSecrets());
		String allNetJson = Files.readString(allNetSecrets.profilePath());
		assertTrue(allNetJson.contains("api.openweathermap.org"));
		assertTrue(allNetJson.contains("bar.example.com"));
		assertFalse(allNetJson.contains("127.0.0.1"));
		NonoSecrets.cleanup(allNetSecrets);
	}

	@Test
	void execFailsClosedOutsideWorkspaceAndCapsRunawayOutput(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("ws"), temp.resolve("io"));
		Path outsideHostDir = Files.createDirectories(temp.resolve("host-outside"));

		// Un-deposited host directory must fail closed (never granted --allow)
		assertNull(NonoSandbox.resolveExecWorkingDir(ws, outsideHostDir.toString()));
		assertThrows(IllegalArgumentException.class, () -> NonoCommandBuilder.forShellExec(
				new NonoCommandBuilder.Options("nono", false, List.of(), List.of()), ws, outsideHostDir, "ls"));

		// Python worker command must pass
		// --allowed-client-pid for SO_PEERCRED verification
		List<String> pyCmd = NonoCommandBuilder.forPythonWorker(
				new NonoCommandBuilder.Options("nono", false, List.of(), List.of()), ws, ws.rwRoot(),
				"/usr/bin/python3", "/opt/semosshome/py", "9999", "p_1", "15", "INFO", ws.ioDir().resolve("w.sock"));
		int pidIdx = pyCmd.indexOf("--allowed-client-pid");
		assertTrue(pidIdx > 0 && pidIdx + 1 < pyCmd.size());
		assertEquals(Long.toString(ProcessHandle.current().pid()), pyCmd.get(pidIdx + 1));

		// Runaway output (yes) must be bounded in RAM
		// and terminated quickly (no OOM, no 20s stall)
		Assumptions.assumeTrue(Files.exists(Path.of("/usr/bin/yes")), "/usr/bin/yes required");
		Process proc = new ProcessBuilder("/usr/bin/yes").redirectErrorStream(true).start();
		long startMs = System.currentTimeMillis();
		NonoSandbox.BoundedOutputCollector collector = new NonoSandbox.BoundedOutputCollector(proc, 4096, 1024 * 1024);
		Thread t = new Thread(collector);
		t.start();
		assertTrue(proc.waitFor(5, TimeUnit.SECONDS), "runaway yes was not killed promptly");
		t.join(1000);
		assertTrue(collector.killedForFlood());
		assertTrue(collector.output().length() < 8192, "captured output must stay bounded");
		assertTrue(System.currentTimeMillis() - startMs < 5000);
	}

	@Test
	void transporterRejectsSymlinkDirectoryAndLeafTraversal(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("ws"), temp.resolve("io"));
		Path hostSecret = temp.resolve("host-secret.txt");
		Files.writeString(hostSecret, "TOP_SECRET");
		Path hostTargetDir = Files.createDirectories(temp.resolve("host-target"));
		Path hostOrig = Files.createDirectories(temp.resolve("proj"));
		Files.writeString(hostOrig.resolve("a.txt"), "hello");

		// Leaf symlink inside sandbox must be rejected by copyFromSandboxNoFollow
		Path linkLeaf = ws.rwRoot().resolve("leak.txt");
		Files.createSymbolicLink(linkLeaf, hostSecret);
		assertThrows(java.io.IOException.class, () -> NonoTransporter.copyFromSandboxNoFollow(ws.rwRoot(),
				Path.of("leak.txt"), hostOrig.resolve("leak.txt")));

		// Parent directory symlink inside sandbox
		// must be rejected by copyToSandboxNoFollow
		Path linkDir = ws.rwRoot().resolve("sub");
		Files.createSymbolicLink(linkDir, hostTargetDir);
		assertThrows(java.io.IOException.class, () -> NonoTransporter.copyToSandboxNoFollow(hostOrig.resolve("a.txt"),
				ws.rwRoot(), Path.of("sub/a.txt")));
		assertFalse(Files.exists(hostTargetDir.resolve("a.txt")));
	}

	@Test
	void aLinkInPlaceOfAFolderAboveADepositIsNotFollowed(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("ws"), temp.resolve("io"));
		NonoTransporter transporter = new NonoTransporter(ws);
		Path proj = Files.createDirectories(temp.resolve("project/App"));
		Files.writeString(proj.resolve("note.txt"), "mine");
		assertTrue(transporter.transport(proj.toString(), false));

		// the worker replaces the folder above its
		// copy with a link to a folder of the server
		Path server = Files.createDirectories(temp.resolve("server/App"));
		Files.writeString(server.resolve("secret.txt"), "secret");
		Path above = ws.depositPath(proj.toString(), false).getParent();
		org.apache.commons.io.FileUtils.deleteDirectory(above.toFile());
		Files.createSymbolicLink(above, server.getParent());
		Files.writeString(proj.resolve("later.txt"), "added on the host");

		assertEquals(0, transporter.syncBack(proj.toString()));
		assertFalse(Files.exists(proj.resolve("secret.txt")));
		transporter.refreshFromHost();
		assertFalse(transporter.transport(proj.toString(), false));
		assertFalse(Files.exists(server.resolve("later.txt")));
		transporter.revoke(proj.toString());
		assertEquals("secret", Files.readString(server.resolve("secret.txt")));
	}

	@Test
	void oneFileIsFetchedWithoutFollowingALink(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("ws"), temp.resolve("io"));
		NonoTransporter transporter = new NonoTransporter(ws);
		Path folder = Files.createDirectories(temp.resolve("insight"));
		Files.writeString(folder.resolve("data.csv"), "a,b");
		assertTrue(transporter.transport(folder.toString(), false));
		Path host = folder.resolve("plot.png");
		Path copy = Path.of(transporter.resolveSandboxPath(host.toString()));

		assertFalse(transporter.fetchFile(host.toString()));
		Files.writeString(copy, "picture");
		assertTrue(transporter.fetchFile(host.toString()));
		assertEquals("picture", Files.readString(host));

		Files.delete(host);
		Files.delete(copy);
		Files.createSymbolicLink(copy, Files.writeString(temp.resolve("secret.txt"), "secret"));
		assertFalse(transporter.fetchFile(host.toString()));
		assertFalse(Files.exists(host));
	}

	@Test
	@EnabledOnOs(value = OS.LINUX, disabledReason = "the /tmp hardening profile is for Linux")
	void liveNonoBaseHardeningProfileBlocksHostTmpWrite() throws Exception {
		Assumptions.assumeTrue(isNonoAvailable(), "nono is not installed or cannot run a sandboxed command here");

		Path base = createLiveTestFolder("nono-tmp-");
		try {
			NonoWorkspace ws = new NonoWorkspace(base.resolve("ws"), base.resolve("io"));
			Path baseProfile = NonoSecrets.writeBaseHardeningProfile(ws, "tmptest");
			assertNotNull(baseProfile);
			NonoCommandBuilder.Options opts = new NonoCommandBuilder.Options("nono", false, List.of(), List.of(),
					baseProfile, false);
			String probeFile = "/tmp/nono-hardening-probe-" + ProcessHandle.current().pid();
			List<String> cmd = NonoCommandBuilder.forShellExec(opts, ws, ws.rwRoot(),
					"touch " + probeFile + " 2>/dev/null && echo FAIL_TMP || echo OK_TMP_BLOCKED; "
							+ "echo hi > /dev/null && echo OK_DEVNULL");
			ProcessBuilder pb = new ProcessBuilder(cmd);
			pb.directory(ws.rwRoot().toFile());
			NonoCommandBuilder.configureEnvironment(pb.environment(), ws, true, null);
			Process p = pb.start();
			String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
			assertTrue(p.waitFor(10, TimeUnit.SECONDS));
			assertEquals(0, p.exitValue(), out);
			assertTrue(out.contains("OK_TMP_BLOCKED"), out);
			assertTrue(out.contains("OK_DEVNULL"), out);
			assertFalse(Files.exists(Path.of(probeFile)));
			NonoSecrets.cleanupFile(baseProfile);
		} finally {
			org.apache.commons.io.FileUtils.deleteQuietly(base.toFile());
		}
	}

	@Test
	void liveNonoCommandHasTheNameAndEmailOfTheUser() throws Exception {
		Assumptions.assumeTrue(isNonoAvailable(), "nono is not installed or cannot run a sandboxed command here");

		Path base = createLiveTestFolder("nono-git-");
		try (MockedStatic<Utility> utility = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			utility.when(() -> Utility.getDIHelperProperty(anyString())).thenReturn(null);
			utility.when(() -> Utility.getDIHelperProperty("NONO_ROOT_DIR")).thenReturn(base.toString());
			AccessToken login = new AccessToken();
			login.setProvider(AuthProvider.GITHUB);
			login.setId("user");
			login.setUsername("Sam Smith");
			login.setEmail("sam@example.com");
			User user = new User();
			user.setAccessToken(login);
			SymlinkHelper helper = mock(SymlinkHelper.class);
			when(helper.getUser()).thenReturn(user);
			when(helper.getUserChrootFolder()).thenReturn(base.resolve("user").toString());
			when(helper.getTransporter())
					.thenReturn(new NonoTransporter(new NonoWorkspace(base.resolve("user"), base.resolve("user/io"))));

			ExecResult result = new NonoSandbox(helper).exec(null,
					"echo \"$GIT_AUTHOR_NAME <$GIT_AUTHOR_EMAIL>, $GIT_COMMITTER_NAME <$GIT_COMMITTER_EMAIL>\"", 30);

			assertTrue(result.success(), result.output());
			assertEquals("Sam Smith <sam@example.com>, Sam Smith <sam@example.com>", result.output().trim());
		} finally {
			org.apache.commons.io.FileUtils.deleteQuietly(base.toFile());
		}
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
		Files.setLastModifiedTime(hostIndex, FileTime.fromMillis(1_700_000_000_000L));

		assertTrue(transporter.transport(hostDir.toString(), false));
		Path sandboxIndex = Path.of(transporter.resolveSandboxPath(hostIndex.toString()));
		assertEquals("<html>old template (short)</html>", Files.readString(sandboxIndex));

		// Simulate WriteFile editing the host file
		// directly with newer mtime and different size
		String updated = "<html>brand new prime sieve app with much more content</html>";
		Files.writeString(hostIndex, updated);
		Files.setLastModifiedTime(hostIndex, FileTime.fromMillis(1_700_000_010_000L));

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

	@Test
	void refreshFromHostPrunesHostDeletedFilesSoSyncBackNeverResurrectsThem(@TempDir Path temp) throws Exception {
		NonoWorkspace ws = new NonoWorkspace(temp.resolve("ws"), temp.resolve("io"));
		NonoTransporter transporter = new NonoTransporter(ws);

		Path hostDir = temp.resolve("room");
		Files.createDirectories(hostDir.resolve("legacy/sub"));
		Path hostA = hostDir.resolve("legacy/a.txt");
		Path hostB = hostDir.resolve("legacy/sub/b.txt");
		Path hostKeep = hostDir.resolve("keep.txt");
		Files.writeString(hostA, "alpha");
		Files.writeString(hostB, "beta");
		Files.writeString(hostKeep, "stay");

		assertTrue(transporter.transport(hostDir.toString(), false));
		Path sandboxA = Path.of(transporter.resolveSandboxPath(hostA.toString()));
		Path sandboxB = Path.of(transporter.resolveSandboxPath(hostB.toString()));
		assertTrue(Files.exists(sandboxA));
		assertTrue(Files.exists(sandboxB));

		// Simulate DeleteFile / MoveFile removing files on host and moving one to archive/
		Files.delete(hostA);
		Files.createDirectories(hostDir.resolve("archive"));
		Files.move(hostB, hostDir.resolve("archive/b_v2.txt"));
		Files.delete(hostDir.resolve("legacy/sub"));
		Files.delete(hostDir.resolve("legacy"));

		// Pre-BashCommand refresh must mirror host deletions into the sandbox
		transporter.refreshFromHost();
		assertFalse(Files.exists(sandboxA), "Deleted host file should be pruned from sandbox");
		assertFalse(Files.exists(sandboxB), "Moved host file should be pruned from sandbox");
		assertTrue(Files.exists(Path.of(transporter.resolveSandboxPath(hostDir.resolve("archive/b_v2.txt").toString()))));

		// Post-BashCommand syncBack must NOT resurrect the deleted/moved files on host
		assertEquals(0, transporter.syncBack(hostDir.toString()));
		assertFalse(Files.exists(hostA), "syncBack must not resurrect deleted file");
		assertFalse(Files.exists(hostB), "syncBack must not resurrect moved file");
		assertEquals("stay", Files.readString(hostKeep));
		assertEquals("beta", Files.readString(hostDir.resolve("archive/b_v2.txt")));
	}

	@Test
	void refreshKeepsAFileTheWorkerMadeThatIsNotCopiedBackYet(@TempDir Path temp) throws Exception {
		NonoTransporter transporter = new NonoTransporter(
				new NonoWorkspace(temp.resolve("ws"), temp.resolve("io")));
		Path hostDir = temp.resolve("room");
		Files.createDirectories(hostDir.resolve("out"));
		Files.writeString(hostDir.resolve("out/old.txt"), "old");
		assertTrue(transporter.transport(hostDir.toString(), false));

		// a script is still writing while the host drops the folder and another command
		// starts
		Path result = Path.of(transporter.resolveSandboxPath(hostDir.resolve("out/result.csv").toString()));
		Files.writeString(result, "a,b");
		Files.delete(hostDir.resolve("out/old.txt"));
		Files.delete(hostDir.resolve("out"));
		transporter.refreshFromHost();

		assertFalse(Files.exists(result.resolveSibling("old.txt")));
		assertEquals("a,b", Files.readString(result));
		assertEquals(1, transporter.syncBack(hostDir.toString()));
		assertEquals("a,b", Files.readString(hostDir.resolve("out/result.csv")));

		// once the host has had it, deleting it there removes the copy too
		Files.delete(hostDir.resolve("out/result.csv"));
		transporter.refreshFromHost();
		assertFalse(Files.exists(result));
	}

	@Test
	void refreshNeverDeletesThroughALinkTheWorkerMade(@TempDir Path temp) throws Exception {
		NonoTransporter transporter = new NonoTransporter(
				new NonoWorkspace(temp.resolve("ws"), temp.resolve("io")));
		Path hostDir = temp.resolve("room");
		Files.createDirectories(hostDir.resolve("data"));
		Files.writeString(hostDir.resolve("data/a.txt"), "a");
		assertTrue(transporter.transport(hostDir.toString(), false));

		// the worker swaps its folder for a link to one outside that has a file of the
		// same name
		Path outside = Files.createDirectories(temp.resolve("outside"));
		Files.writeString(outside.resolve("a.txt"), "not yours");
		Path sandboxData = Path.of(transporter.resolveSandboxPath(hostDir.resolve("data").toString()));
		Files.delete(sandboxData.resolve("a.txt"));
		Files.delete(sandboxData);
		Files.createSymbolicLink(sandboxData, outside);

		Files.delete(hostDir.resolve("data/a.txt"));
		Files.delete(hostDir.resolve("data"));
		transporter.refreshFromHost();
		assertEquals("not yours", Files.readString(outside.resolve("a.txt")));
	}

	/** Puts a value in single quotes, so that a shell reads it as one word. */
	private static String shellQuote(String s) {
		return "'" + s.replace("'", "'\"'\"'") + "'";
	}

	/**
	 * The {@code true} program on this machine: macOS has it only in /usr/bin, some
	 * Linux images only in /bin.
	 */
	private static String trueProgram() {
		return Files.isExecutable(Path.of("/usr/bin/true")) ? "/usr/bin/true" : "/bin/true";
	}

	/**
	 * Creates the folder a live test works in, under {@code user.home}, which the
	 * Maven test run points at the build folder. It is not a {@code @TempDir},
	 * because nono grants access to the system's temporary folders on its own.
	 *
	 * <p>
	 * The sandboxed command gets a {@code HOME} inside this folder, and nono keeps
	 * its own state under {@code HOME}. On macOS nono lets every command read
	 * {@code /private}, where {@code /tmp} and {@code /var} really are, and it
	 * refuses to start when its state would be in there. The test is skipped when
	 * this folder is in {@code /private}.
	 */
	private static Path createLiveTestFolder(String prefix) throws IOException {
		Path parent = Files.createDirectories(Path.of(System.getProperty("user.home"), ".cache")).toRealPath();
		Assumptions.assumeFalse(OS.MAC.isCurrentOs() && parent.startsWith("/private"),
				() -> "nono does not start on macOS with its HOME under /private: " + parent);
		return Files.createTempDirectory(parent, prefix);
	}

	/**
	 * Reads the next line the sandboxed command printed and checks it. A failure
	 * shows what the command wrote to its error file.
	 */
	private static void assertNextLine(String expected, BufferedReader reader, Path errors) throws IOException {
		String line = reader.readLine();
		assertEquals(expected, line, "the sandboxed command wrote these errors:\n" + Files.readString(errors));
	}

	/**
	 * Tells whether nono is installed and can run a command in its sandbox on this
	 * machine.
	 */
	private static boolean isNonoAvailable() {
		try {
			Process p = new ProcessBuilder("nono", "--version").redirectErrorStream(true).start();
			if (!p.waitFor(5, TimeUnit.SECONDS) || p.exitValue() != 0) {
				return false;
			}
			// Run a command that does nothing, to verify the sandbox (Landlock on Linux,
			// Seatbelt on macOS) works here
			Process probe = new ProcessBuilder("nono", "run", "--no-diagnostics", "--no-rollback", "--block-net", "--",
					trueProgram()).redirectErrorStream(true).start();
			return probe.waitFor(10, TimeUnit.SECONDS) && probe.exitValue() == 0;
		} catch (Exception e) {
			return false;
		}
	}
}
