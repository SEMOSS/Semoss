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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.util.sandbox.NonoSecrets.SecretSpec;

/**
 * The standalone secret proxy against a real {@code nono} and the real network: a route added after
 * the proxy started is served after only the proxy is restarted, on the same port, with the same CA.
 * Skipped when {@code nono}, {@code curl} or the two echo hosts are not reachable.
 */
class NonoSecretProxyLiveTests {

	private static final String HOST_ONE = "httpbin.org";
	private static final String HOST_TWO = "postman-echo.com";

	private Path dir;
	private NonoSecretProxy proxy;

	@BeforeEach
	void requireNonoAndNetwork() throws Exception {
		Assumptions.assumeTrue(runs("nono", "--version"), "nono is not installed");
		Assumptions.assumeTrue(runs("curl", "--version"), "curl is not installed");
		for (String host : List.of(HOST_ONE, HOST_TWO)) {
			try (Socket s = new Socket()) {
				s.connect(new InetSocketAddress(host, 443), 4000);
			} catch (IOException e) {
				Assumptions.abort(host + " is not reachable");
			}
		}
		// outside /tmp, where nono's own grants would otherwise interfere with a workspace
		dir = Files.createTempDirectory(Path.of(System.getProperty("user.home")), ".nono-live-");
	}

	@AfterEach
	void tearDown() {
		NonoSecretProxy.release(proxy);
		if (dir != null) {
			FileUtils.deleteQuietly(dir.toFile());
		}
	}

	private static SecretSpec spec(String project, String name, String value, String host) {
		return new SecretSpec(project, name, value, List.of(host), "header", null, "X-Api-Key", null);
	}

	private static List<SecretSpec> specsFor(String projectId) {
		return switch (projectId) {
		case "p1" -> List.of(spec("p1", "KEY_ONE", "SECRET-ONE", HOST_ONE));
		case "p2" -> List.of(spec("p2", "KEY_TWO", "SECRET-TWO", HOST_TWO));
		default -> List.of();
		};
	}

	/** What the upstream saw as X-Api-Key, asking through the proxy exactly as a worker would. */
	private String upstreamSawKey(String host) throws Exception {
		ProcessBuilder pb = new ProcessBuilder("curl", "-s", "-m", "20", "https://" + host + "/headers");
		pb.environment().putAll(proxy.workerEnv());
		pb.redirectErrorStream(true);
		Process p = pb.start();
		String body = new String(p.getInputStream().readAllBytes());
		assertTrue(p.waitFor(30, TimeUnit.SECONDS));
		JsonObject headers = JsonParser.parseString(body).getAsJsonObject().getAsJsonObject("headers");
		for (var e : headers.entrySet()) {
			if (e.getKey().equalsIgnoreCase("x-api-key")) {
				return e.getValue().getAsString();
			}
		}
		return null;
	}

	private static boolean runs(String... cmd) {
		try {
			Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
			p.getInputStream().readAllBytes();
			return p.waitFor(10, TimeUnit.SECONDS) && p.exitValue() == 0;
		} catch (Exception e) {
			return false;
		}
	}

	@Test
	void aRouteAddedLaterIsServedAfterOnlyTheProxyIsRestarted() throws Exception {
		NonoWorkspace ws = new NonoWorkspace(dir.resolve("root"), dir.resolve("io"));
		proxy = NonoSecretProxy.acquire(ws, "nono", List.of(HOST_ONE, HOST_TWO), List.of("p1"),
				NonoSecretProxyLiveTests::specsFor, NonoSecrets::resolveAddresses);
		int port = proxy.port();
		long firstPid = proxy.pid();

		assertEquals("SECRET-ONE", upstreamSawKey(HOST_ONE), "route one injects its secret");
		assertEquals(null, upstreamSawKey(HOST_TWO), "no route yet, so the host is reached with no secret");

		proxy.refresh(List.of("p1"));
		assertEquals(firstPid, proxy.pid(), "nothing changed, so nothing restarts");

		proxy.refresh(List.of("p1", "p2")); // project two was loaded after the worker started
		assertEquals(port, proxy.port(), "same port, so a worker's frozen network rule still applies");
		assertNotEquals(firstPid, proxy.pid(), "the proxy was restarted");
		assertEquals("SECRET-TWO", upstreamSawKey(HOST_TWO), "the late route injects its secret");
		assertEquals("SECRET-ONE", upstreamSawKey(HOST_ONE), "the first route still works");

		Map<String, Map<String, String>> map = new com.google.gson.Gson().fromJson(
				Files.readString(proxy.secretMapFile()), new com.google.gson.reflect.TypeToken<Map<String, Map<String, String>>>() {
				}.getType());
		assertEquals(Map.of("p1", Map.of("KEY_ONE", NonoSecrets.PROXY_PLACEHOLDER), "p2",
				Map.of("KEY_TWO", NonoSecrets.PROXY_PLACEHOLDER)), map, "the worker is told the names, never the values");
	}

	@Test
	void releasingTheLastWorkerStopsTheProxyAndRemovesTheSecretFiles() throws Exception {
		NonoWorkspace ws = new NonoWorkspace(dir.resolve("root"), dir.resolve("io"));
		proxy = NonoSecretProxy.acquire(ws, "nono", List.of(HOST_ONE), List.of("p1"),
				NonoSecretProxyLiveTests::specsFor, NonoSecrets::resolveAddresses);
		int port = proxy.port();
		Path secrets = ws.root().resolve("secrets");
		assertTrue(Files.list(secrets).anyMatch(f -> f.toString().endsWith(".secret")));

		NonoSecretProxy released = proxy;
		NonoSecretProxy.release(released);
		proxy = null;

		try (Socket s = new Socket()) {
			s.connect(new InetSocketAddress("127.0.0.1", port), 500);
			assertFalse(true, "the proxy should no longer be listening");
		} catch (IOException expected) {
			// closed
		}
		assertFalse(Files.list(secrets).anyMatch(f -> f.toString().endsWith(".secret")), "real values are removed");

		// A delayed background refresh after release must not resurrect the proxy or rewrite secret files.
		released.refresh(List.of("p1"));
		assertFalse(released.isRunning(), "a released proxy must not restart on a late refresh");
		assertFalse(Files.exists(released.secretMapFile()), "secret-map.json must not be recreated after release");
		assertFalse(Files.list(secrets).anyMatch(f -> f.toString().endsWith(".secret")),
				"secret files must not be recreated after release");
	}

	/** The Landlock ABI nono reports, or 0 when it cannot be read. */
	private static int landlockAbi() {
		try {
			Process p = new ProcessBuilder("nono", "setup", "--check-only").redirectErrorStream(true).start();
			String out = new String(p.getInputStream().readAllBytes());
			p.waitFor(20, TimeUnit.SECONDS);
			Matcher m = Pattern.compile("Landlock V(\\d+)").matcher(out);
			return m.find() ? Integer.parseInt(m.group(1)) : 0;
		} catch (Exception e) {
			return 0;
		}
	}

	private static final String WORKER = String.join("\n", "import json, os, sys, time, ssl, socket, urllib.request",
			"sys.path.insert(0, sys.argv[1])", "import smss_secrets",
			"out = open(sys.argv[2], 'a', buffering=1); cmdf = sys.argv[3]",
			"ctx = ssl.create_default_context(cafile=os.environ['SSL_CERT_FILE'])",
			"op = urllib.request.build_opener(urllib.request.ProxyHandler({'https': os.environ['HTTPS_PROXY']}), urllib.request.HTTPSHandler(context=ctx))",
			"def seen(host, key):",
			"    try:",
			"        r = op.open(urllib.request.Request('https://%s/headers' % host, headers={'User-Agent': 'curl/8.5.0', 'X-Api-Key': key}), timeout=20)",
			"        h = {k.lower(): v for k, v in json.loads(r.read()).get('headers', {}).items()}",
			"        return h.get('x-api-key')",
			"    except Exception as e: return 'ERR ' + str(e)[:50]",
			"def sec(name):",
			"    try: return smss_secrets.secret(name)",
			"    except KeyError: return 'MISSING'",
			"def direct():",
			"    try: s = socket.socket(); s.settimeout(2); s.connect(('1.1.1.1', 443)); return 'REACHABLE'",
			"    except Exception: return 'blocked'",
			"print('up pid=%d' % os.getpid(), file=out); last = None",
			"while True:",
			"    cmd = open(cmdf).read().strip() if os.path.exists(cmdf) else ''",
			"    if cmd and cmd != last:",
			"        last = cmd",
			"        k1, k2 = sec('KEY_ONE'), sec('KEY_TWO')",
			"        print('%s pid=%d k1=%s k2=%s' % (cmd, os.getpid(), k1, k2), file=out)",
			"        print('%s host1=%s' % (cmd, seen(sys.argv[4], k1)), file=out)",
			"        print('%s host2=%s' % (cmd, seen(sys.argv[5], k2)), file=out)",
			"        print('%s direct=%s' % (cmd, direct()), file=out)",
			"        print('%s done' % cmd, file=out)",
			"    if cmd == 'quit': break",
			"    time.sleep(0.3)");

	private String waitFor(Path file, String needle, long seconds) throws Exception {
		long deadline = System.currentTimeMillis() + seconds * 1000;
		while (System.currentTimeMillis() < deadline) {
			String text = Files.exists(file) ? Files.readString(file) : "";
			if (text.contains(needle)) {
				return text;
			}
			Thread.sleep(250);
		}
		return Files.exists(file) ? Files.readString(file) : "";
	}

	@Test
	void oneJailedWorkerUsesAProjectLoadedAfterItStarted() throws Exception {
		Assumptions.assumeTrue(landlockAbi() >= 4, "needs Landlock ABI 4+ (per-port TCP rules)");
		Path py = Path.of(System.getProperty("user.dir"), "py");
		Assumptions.assumeTrue(Files.isRegularFile(py.resolve("smss_secrets.py")), "run from the Semoss repo");

		NonoWorkspace ws = new NonoWorkspace(dir.resolve("root"), dir.resolve("io"));
		proxy = NonoSecretProxy.acquire(ws, "nono", List.of(HOST_ONE, HOST_TWO), List.of("p1"),
				NonoSecretProxyLiveTests::specsFor, NonoSecrets::resolveAddresses);

		Path script = ws.roRoot().resolve("worker.py"); // ro/ is granted read-only by the real builder
		Files.writeString(script, WORKER);
		Path out = ws.rwRoot().resolve("out.log");
		Path cmdFile = ws.roRoot().resolve("cmd");
		Path profile = NonoSecrets.writeBaseHardeningProfile(ws, "live");

		var opts = new NonoCommandBuilder.Options("nono", false, List.of(HOST_ONE, HOST_TWO), List.of(), profile, true);
		List<String> built = NonoCommandBuilder.forPythonWorker(opts, ws, ws.rwRoot(), "/usr/bin/python3",
				py.toString(), "1234", "p_live", "60", "INFO", ws.ioDir().resolve("w.sock"), null,
				new NonoCommandBuilder.ProxyAccess(proxy.port(), proxy.pkiDir()));
		// the real flags the worker is jailed with, then a small worker instead of the gaas server
		List<String> cmd = new java.util.ArrayList<>(built.subList(0, built.indexOf("--") + 1));
		cmd.addAll(List.of("/usr/bin/python3", script.toString(), py.toString(), out.toString(), cmdFile.toString(),
				HOST_ONE, HOST_TWO));

		ProcessBuilder pb = new ProcessBuilder(cmd);
		pb.directory(ws.rwRoot().toFile());
		NonoCommandBuilder.configureEnvironment(pb.environment(), ws, true, "", null);
		pb.environment().putAll(proxy.workerEnv());
		pb.redirectErrorStream(true);
		pb.redirectOutput(dir.resolve("worker.stdout").toFile());
		Process worker = pb.start();
		try {
			assertTrue(waitFor(out, "up pid=", 20).contains("up pid="), "worker did not start: "
					+ Files.readString(dir.resolve("worker.stdout")));

			Files.writeString(cmdFile, "before");
			String before = waitFor(out, "before done", 40);
			assertTrue(before.contains("before host1=SECRET-ONE"), before);
			assertTrue(before.contains("k1=nono-proxy-managed k2=MISSING"), before);
			assertTrue(before.contains("before direct=blocked"), "only the proxy port is reachable\n" + before);
			long pidBefore = Long.parseLong(before.replaceAll("(?s).*before pid=(\\d+).*", "$1"));

			proxy.refresh(List.of("p1", "p2")); // project two is loaded now, the worker keeps running

			Files.writeString(cmdFile, "after");
			String after = waitFor(out, "after done", 40);
			assertTrue(after.contains("k1=nono-proxy-managed k2=nono-proxy-managed"), after);
			assertTrue(after.contains("after host2=SECRET-TWO"), "the late project's secret is injected\n" + after);
			assertTrue(after.contains("after host1=SECRET-ONE"), after);
			long pidAfter = Long.parseLong(after.replaceAll("(?s).*after pid=(\\d+).*", "$1"));
			assertEquals(pidBefore, pidAfter, "the same worker process, so its state survived");
			assertFalse(Files.readString(out).contains("SECRET-ONE") && Files.readString(out).contains("k1=SECRET"),
					"the worker is never given a real value");
		} finally {
			worker.destroyForcibly();
		}
	}
}
