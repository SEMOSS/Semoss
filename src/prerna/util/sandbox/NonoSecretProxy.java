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

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;

/**
 * One standalone {@code nono proxy} per user, outliving any single Python worker's secret set.
 *
 * <p>
 * With {@code nono run}, the credential routes and the egress allowlist are fixed when the worker
 * starts, so a project that declares {@code SANDBOX_SECRETS} and is loaded after the worker started
 * can never reach it. Here the worker is jailed to reach only this proxy's fixed port
 * ({@code --allow-connect-port}), trusts one persistent CA ({@link NonoProxyCa}), and the proxy is
 * restarted, on the same port and with the same CA and password, whenever the user's set of secrets
 * changes. The worker process, and the Python state in it, is never touched.
 *
 * <p>
 * The proxy runs outside the jail, holds the real values in {@code 0600} files the worker cannot
 * read, and injects them by host. The worker only holds the proxy password (in its environment) and
 * placeholders. Only header and query-parameter injection are exercised; the worker is never given a
 * real value.
 */
final class NonoSecretProxy {

	private static final Logger classLogger = LogManager.getLogger(NonoSecretProxy.class);
	private static final Gson GSON = new Gson();
	private static final long START_WAIT_MS = 10_000L;
	private static final int MAX_CRASH_RESTARTS = 3;
	private static final List<String> SYSTEM_BUNDLES = List.of("/etc/ssl/certs/ca-certificates.crt",
			"/etc/pki/tls/certs/ca-bundle.crt", "/etc/ssl/ca-bundle.pem", "/etc/ssl/cert.pem");
	private static final Set<PosixFilePermission> DIR_PERMS = PosixFilePermissions.fromString("rwx------");
	private static final Set<PosixFilePermission> PUBLIC_FILE_PERMS = PosixFilePermissions.fromString("rw-r--r--");

	private static final Map<Path, NonoSecretProxy> REGISTRY = new HashMap<>();
	private static boolean hookInstalled = false;

	private final NonoWorkspace workspace;
	private final String nonoCli;
	private final List<String> adminDomains;
	private final int port;
	private final String password;
	private final Path caDir;
	private final Path pkiDir;
	private final Path proxyHome;
	private final Path logFile;
	private final NonoProxyCa.Material ca;
	private final Function<String, List<NonoSecrets.SecretSpec>> specSource;
	private final Function<String, List<InetAddress>> resolver;

	private Process process;
	private boolean stopping;
	private boolean closed;
	private int crashRestarts;
	private int refs;
	private String fingerprint;
	private Set<Path> files = new HashSet<>();

	private NonoSecretProxy(NonoWorkspace workspace, String nonoCli, List<String> adminDomains,
			Function<String, List<NonoSecrets.SecretSpec>> specSource, Function<String, List<InetAddress>> resolver)
			throws IOException {
		this.workspace = workspace;
		this.specSource = specSource;
		this.resolver = resolver;
		this.nonoCli = nonoCli == null || nonoCli.isBlank() ? "nono" : nonoCli;
		this.adminDomains = List.copyOf(adminDomains);
		this.port = freePort();
		this.password = randomHex(24);
		this.caDir = workspace.root().resolve("secrets").resolve("ca"); // host-only: never granted
		this.pkiDir = workspace.root().resolve("pki"); // granted read-only to the worker: no keys here
		this.proxyHome = workspace.root().resolve("proxy-home");
		this.logFile = workspace.root().resolve("secrets").resolve("proxy.log");
		for (Path dir : new Path[] { workspace.root().resolve("secrets"), pkiDir, proxyHome }) {
			if (!Files.exists(dir)) {
				Files.createDirectories(dir);
			}
		}
		Files.setPosixFilePermissions(workspace.root().resolve("secrets"), DIR_PERMS);
		Files.setPosixFilePermissions(proxyHome, DIR_PERMS);
		this.ca = NonoProxyCa.ensure(caDir);
		writeTrustFiles();
	}

	/**
	 * The user's proxy, started if it is not running. Each call must be paired with {@link #release}.
	 *
	 * @param adminDomains the admin's {@code NONO_ALLOW_DOMAINS}; the proxy needs a domain allowlist,
	 *                     since without one the worker's egress cannot be confined to a proxy
	 * @param projectIds   the projects loaded so far, whose secrets the proxy starts with
	 */
	static NonoSecretProxy acquire(NonoWorkspace workspace, String nonoCli, List<String> adminDomains,
			Collection<String> projectIds) throws IOException {
		return acquire(workspace, nonoCli, adminDomains, projectIds, NonoSecrets::specsOf,
				NonoSecrets::resolveAddresses);
	}

	/** As above, with the source of a project's secrets and the host resolver supplied (for tests). */
	static synchronized NonoSecretProxy acquire(NonoWorkspace workspace, String nonoCli, List<String> adminDomains,
			Collection<String> projectIds, Function<String, List<NonoSecrets.SecretSpec>> specSource,
			Function<String, List<InetAddress>> resolver) throws IOException {
		NonoSecretProxy proxy = REGISTRY.get(workspace.root());
		if (proxy == null) {
			proxy = new NonoSecretProxy(workspace, nonoCli, adminDomains, specSource, resolver);
			REGISTRY.put(workspace.root(), proxy);
			installHook();
		}
		proxy.refs++;
		try {
			proxy.refresh(projectIds);
		} catch (IOException | RuntimeException e) {
			proxy.refs--;
			if (proxy.refs <= 0) {
				proxy.shutdown();
				REGISTRY.remove(workspace.root());
			}
			throw e;
		}
		return proxy;
	}

	/** Stops the proxy and removes its files when the last worker that uses it has gone. */
	static synchronized void release(NonoSecretProxy proxy) {
		if (proxy == null) {
			return;
		}
		proxy.refs--;
		if (proxy.refs <= 0) {
			proxy.shutdown();
			REGISTRY.remove(proxy.workspace.root());
		}
	}

	private static void installHook() {
		if (!hookInstalled) {
			hookInstalled = true;
			Runtime.getRuntime().addShutdownHook(new Thread(() -> {
				synchronized (NonoSecretProxy.class) {
					for (NonoSecretProxy p : new ArrayList<>(REGISTRY.values())) {
						p.shutdown();
					}
				}
			}, "nono-secret-proxy-shutdown"));
		}
	}

	int port() {
		return port;
	}

	/** The proxy process id, or -1 when it is not running. Lets a test see whether it was restarted. */
	synchronized long pid() {
		return process == null ? -1 : process.pid();
	}

	Path pkiDir() {
		return pkiDir;
	}

	Path secretMapFile() {
		return pkiDir.resolve("secret-map.json");
	}

	/**
	 * The variables a jailed worker needs to use this proxy and trust its CA. nono's own
	 * {@code nono run} sets the same when it runs the proxy itself.
	 */
	Map<String, String> workerEnv() {
		String url = "http://nono:" + password + "@127.0.0.1:" + port;
		Map<String, String> env = new LinkedHashMap<>();
		for (String k : List.of("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy")) {
			env.put(k, url);
		}
		env.put("NO_PROXY", "localhost,127.0.0.1");
		env.put("no_proxy", "localhost,127.0.0.1");
		String bundle = pkiDir.resolve("bundle.pem").toString();
		for (String k : List.of("SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE")) {
			env.put(k, bundle);
		}
		env.put("NODE_EXTRA_CA_CERTS", pkiDir.resolve("ca.pem").toString());
		env.put("SEMOSS_NONO_SECRET_MAP", secretMapFile().toString());
		return env;
	}

	/**
	 * Brings the proxy in line with the secrets of the given projects. The proxy is restarted only
	 * when its profile (or a secret value) changed, and always on the same port.
	 */
	synchronized void refresh(Collection<String> projectIds) throws IOException {
		if (closed) {
			return;
		}
		NonoSecrets.ProxyProfile profile = NonoSecrets.prepareProxyProfile(workspace, projectIds, adminDomains, resolver,
				specSource);
		Set<Path> current = new HashSet<>(profile.files());
		for (Path old : files) {
			if (!current.contains(old)) {
				NonoSecrets.cleanupFile(old); // a secret of a project no longer loaded
			}
		}
		files = current;
		boolean changed = !profile.fingerprint().equals(fingerprint);
		if (changed || !isRunning()) {
			restart(profile.profilePath());
			crashRestarts = 0;
			fingerprint = profile.fingerprint();
			classLogger.info("nono secret proxy for {} now serves {} secret project(s) on port {}", workspace.root(),
					profile.secretMap().size(), port);
		}
		// Publish placeholders only after the proxy is listening with the updated routes, so
		// smss_secrets.py's wait loop never returns a placeholder before the proxy can inject it.
		writeSecretMap(profile.secretMap());
	}

	boolean isRunning() {
		return process != null && process.isAlive();
	}

	private void restart(Path profilePath) throws IOException {
		stopProcess();
		stopping = false;
		List<String> cmd = new ArrayList<>(List.of(nonoCli, "proxy", "--silent", "--port", Integer.toString(port),
				"--profile", profilePath.toString(), "--proxy-ca-cert", ca.certPem().toString(), "--proxy-ca-key",
				ca.keyPem().toString()));
		ProcessBuilder pb = new ProcessBuilder(cmd);
		Map<String, String> env = pb.environment();
		String path = env.get("PATH");
		env.clear(); // the proxy needs none of Tomcat's environment, which can hold database passwords
		env.put("PATH", path == null || path.isBlank() ? "/usr/local/bin:/usr/bin:/bin" : path);
		env.put("HOME", proxyHome.toString());
		env.put("NONO_PROXY_PASS", password); // not on the command line, which other processes can read
		pb.redirectErrorStream(true);
		pb.redirectOutput(ProcessBuilder.Redirect.appendTo(logFile.toFile()));
		Process started = pb.start();
		process = started;
		if (!awaitListening(started)) {
			String tail = tail(logFile);
			stopProcess();
			throw new IOException("nono proxy failed to listen on 127.0.0.1:" + port
					+ (tail.isEmpty() ? "" : ": " + tail));
		}
		started.onExit().thenRun(() -> onProcessExit(started));
	}

	private synchronized void onProcessExit(Process exited) {
		if (closed || stopping || process != exited || refs <= 0) {
			return;
		}
		if (crashRestarts >= MAX_CRASH_RESTARTS) {
			classLogger.error("nono secret proxy for {} keeps crashing; giving up after {} restarts", workspace.root(),
					crashRestarts);
			return;
		}
		crashRestarts++;
		classLogger.warn("nono secret proxy for {} exited unexpectedly; restarting ({}/{})", workspace.root(),
				crashRestarts, MAX_CRASH_RESTARTS);
		try {
			restart(workspace.root().resolve("secrets").resolve("proxy-profile.json"));
		} catch (IOException e) {
			classLogger.error("Could not restart the nono secret proxy", e);
		}
	}

	private boolean awaitListening(Process p) {
		long deadline = System.currentTimeMillis() + START_WAIT_MS;
		while (System.currentTimeMillis() < deadline) {
			if (!p.isAlive()) {
				return false;
			}
			try (Socket s = new Socket()) {
				s.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 200);
				return true;
			} catch (IOException notYet) {
				try {
					Thread.sleep(25);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					return false;
				}
			}
		}
		return false;
	}

	private void stopProcess() {
		Process p = process;
		if (p == null) {
			return;
		}
		stopping = true;
		p.destroy();
		try {
			if (!p.waitFor(3, TimeUnit.SECONDS)) {
				p.destroyForcibly();
				p.waitFor(3, TimeUnit.SECONDS);
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			p.destroyForcibly();
		}
		process = null;
	}

	private synchronized void shutdown() {
		closed = true;
		stopProcess();
		for (Path f : files) {
			NonoSecrets.cleanupFile(f);
		}
		files = new HashSet<>();
		NonoSecrets.cleanupFile(secretMapFile());
	}

	// ------------------------------------------------------------------ files

	private void writeTrustFiles() throws IOException {
		StringBuilder bundle = new StringBuilder();
		for (String candidate : SYSTEM_BUNDLES) {
			Path p = Path.of(candidate);
			if (Files.isRegularFile(p)) {
				bundle.append(Files.readString(p, StandardCharsets.ISO_8859_1)).append('\n');
				break;
			}
		}
		if (bundle.length() == 0) {
			classLogger.warn("No system CA bundle found; the worker will trust only the nono proxy CA");
		}
		String ca = Files.readString(this.ca.certPem(), StandardCharsets.US_ASCII);
		writePublic(pkiDir.resolve("ca.pem"), ca);
		writePublic(pkiDir.resolve("bundle.pem"), bundle + ca);
	}

	private void writeSecretMap(Map<String, Map<String, String>> secretMap) throws IOException {
		writePublic(secretMapFile(), GSON.toJson(secretMap));
	}

	/** Replaces a worker-readable file in one step, so a reader never sees half of it. */
	private static void writePublic(Path target, String content) throws IOException {
		Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
		Files.writeString(tmp, content, StandardCharsets.ISO_8859_1);
		Files.setPosixFilePermissions(tmp, PUBLIC_FILE_PERMS);
		Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
	}

	private static int freePort() throws IOException {
		try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
			return s.getLocalPort();
		}
	}

	private static String randomHex(int bytes) {
		byte[] b = new byte[bytes];
		new SecureRandom().nextBytes(b);
		StringBuilder sb = new StringBuilder();
		for (byte x : b) {
			sb.append(String.format("%02x", x));
		}
		return sb.toString();
	}

	private static String tail(Path file) {
		try {
			String text = Files.readString(file, StandardCharsets.UTF_8).trim();
			return text.length() > 600 ? text.substring(text.length() - 600) : text;
		} catch (IOException e) {
			return "";
		}
	}
}
