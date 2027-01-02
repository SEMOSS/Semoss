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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.om.ClientProcessWrapper;
import prerna.util.Constants;
import prerna.util.SymlinkHelper;
import prerna.util.Utility;
import prerna.util.openshell.TransportedRoots;

/**
 * In-container process jail backed by {@code nono} (Landlock LSM + seccomp
 * network lockdown on Linux, Seatbelt on macOS). Runs without root, extra Linux
 * capabilities, or user namespaces.
 *
 * <p>
 * Landlock rulesets are frozen at process start, so mid-session grants are
 * deposited by {@link NonoTransporter} into the user's pre-granted {@code rw/}
 * (editor) or {@code ro/} (viewer) workspace directories. Revoking a grant
 * deletes its deposited copy. One-shot commands ({@link #exec}) are also jailed
 * directly in {@code nono}.
 */
public final class NonoSandbox extends AbstractSandbox {

	private static final Logger classLogger = LogManager.getLogger(NonoSandbox.class);
	private static final Capabilities CAPABILITIES = new Capabilities(false, true, true, true, false);
	private static final long UDS_WAIT_MS = 30_000L;
	/** Max bytes buffered in JVM heap per {@link #exec} call (prevents JVM OOM). */
	static final int MAX_EXEC_CAPTURE_BYTES = 64 * 1024;
	/**
	 * Hard total output byte ceiling per {@link #exec} call before killing a
	 * runaway child (e.g. {@code yes}).
	 */
	static final long MAX_EXEC_TOTAL_BYTES = 10L * 1024 * 1024;
	private static final AtomicBoolean WARNED_JAVA = new AtomicBoolean(false);
	private static final AtomicBoolean WARNED_PROXY = new AtomicBoolean(false);
	/**
	 * Scheduled pool so per-user proxy refreshes never block other users while
	 * waiting for pass 2.
	 */
	private static final ScheduledExecutorService PROXY_REFRESH = Executors.newScheduledThreadPool(4, r -> {
		Thread t = new Thread(r, "nono-secret-proxy-refresh");
		t.setDaemon(true);
		return t;
	});

	NonoSandbox(SymlinkHelper helper) {
		super(Objects.requireNonNull(helper, "a nono sandbox needs the user's helper"));
	}

	@Override
	public String name() {
		return "nono";
	}

	@Override
	public Capabilities capabilities() {
		return CAPABILITIES;
	}

	@Override
	public String resolvePath(String hostAbsPath) {
		if (hostAbsPath == null || hostAbsPath.isBlank()) {
			return hostAbsPath;
		}
		SandboxTransporter transporter = helper.getTransporter();
		if (transporter != null) {
			return transporter.resolveSandboxPath(hostAbsPath);
		}
		try {
			Path userRoot = NonoWorkspace.rootForUser(SandboxSettings.NONO_ROOT_DIR.configured(),
					helper.getUserChrootFolder());
			NonoWorkspace ws = new NonoWorkspace(userRoot, userRoot.resolve("io"));
			Path deposited = ws.resolveDeposited(hostAbsPath);
			return deposited != null ? deposited.toString() : hostAbsPath;
		} catch (IOException e) {
			classLogger.debug("Could not resolve nono deposited path for {}", hostAbsPath, e);
			return hostAbsPath;
		}
	}

	@Override
	public WorkerHandle spawnWorker(WorkerSpec spec) throws IOException {
		switch (spec.kind()) {
		case PYTHON:
			return spawnPython(spec);
		case JAVA:
			if (WARNED_JAVA.compareAndSet(false, true)) {
				classLogger.info("The Java worker has no nono jail; it runs in fakechroot");
			}
			return new FakechrootSandbox(helper).spawnWorker(spec);
		default:
			throw new IllegalArgumentException("The " + spec.kind() + " worker has no nono sandbox");
		}
	}

	private WorkerHandle spawnPython(WorkerSpec spec) throws IOException {
		String prefix = "p_" + Utility.getRandomString(5);
		NonoWorkspace workspace = createWorkspace(prefix);
		NonoTransporter transporter = new NonoTransporter(workspace);

		// Place the worker's insight scratch dir
		// inside rw/ so it is writable under Landlock.
		Path serverDirectoryPath = Files.createTempDirectory(workspace.rwRoot(), "a");
		String serverDirectory = serverDirectoryPath.toString();
		ClientProcessWrapper.writeLogConfigurationFile(serverDirectory);

		String baseFolder = Utility.getBaseFolder().replace("\\", "/");
		String pyBase = baseFolder + "/" + Constants.PY_BASE_FOLDER;
		String pythonExe = spec.venvPath() == null || spec.venvPath().isBlank()
				? ClientProcessWrapper.getPythonExecutable()
				: spec.venvPath();
		Path udsPath = workspace.ioDir().resolve("w.sock");
		Path consoleLog = workspace.ioDir().resolve("console.txt");

		// Replay any paths granted before the worker
		// existed into rw/ or ro/ before launching.
		helper.setTransport(transporter);

		// Project secrets belong to user workers. An engine has its own settings, and
		// reaches the services it was made to call, so its network stays open.
		boolean phantomSecrets = !spec.engineOwned() && SandboxSettings.NONO_PHANTOM_SECRETS.asBoolean();
		NonoCommandBuilder.Options baseOpts = spec.engineOwned() ? engineOptions() : currentOptions();
		classLogger.info("nono network: {}", NonoCommandBuilder.describeNetwork(baseOpts));
		if (!spec.engineOwned() && baseOpts.allowNetwork() && baseOpts.allowDomains() != null
				&& !baseOpts.allowDomains().isEmpty()) {
			classLogger.warn("NONO_ALLOW_ALL_NETWORK=true, so NONO_ALLOW_DOMAINS {} is ignored",
					baseOpts.allowDomains());
		}
		NonoSecrets.Bundle secretBundle = null;
		Path baseProfilePath = null;
		Path secretsDir = null;
		NonoSecretProxy secretProxy = null;
		if (secretProxyApplies(phantomSecrets, baseOpts)) {
			try {
				secretProxy = NonoSecretProxy.acquire(workspace, baseOpts.nonoCli(), baseOpts.allowDomains(),
						helper.getActiveProjectIds());
			} catch (IOException | RuntimeException e) {
				FileUtils.deleteQuietly(serverDirectoryPath.toFile());
				FileUtils.deleteQuietly(workspace.ioDir().toFile());
				throw new IllegalStateException(
						"nono secret proxy could not start (fail-closed, no fallback): " + e.getMessage(), e);
			}
			final NonoSecretProxy proxy = secretProxy;
			// A project loaded after this worker started:
			// bring the proxy up to date, never the worker.
			transporter.setProjectListener(projectId -> refreshProxyLater(proxy));
		} else if (phantomSecrets) {
			secretBundle = NonoSecrets.prepareForProjects(workspace, prefix, helper.getActiveProjectIds(),
					baseOpts.allowNetwork(), baseOpts.allowDomains());
			if (baseOpts.allowNetwork() && secretBundle != null && secretBundle.hasSecrets()) {
				classLogger.warn("Project SANDBOX_SECRETS are active, so this worker is limited to the secret hosts "
						+ "even though NONO_ALLOW_ALL_NETWORK=true (set NONO_PHANTOM_SECRETS=false to keep all network)");
			}
		} else if (!spec.engineOwned()) {
			secretsDir = JailSecrets.ensureFolder(helper.getUserChrootFolder());
		}

		NonoCommandBuilder.Options opts;
		if (secretProxy != null) {
			// the proxy, not nono run, owns the network:
			// no network flag besides the proxy port
			baseProfilePath = NonoSecrets.writeBaseHardeningProfile(workspace, prefix);
			opts = new NonoCommandBuilder.Options(baseOpts.nonoCli(), baseOpts.allowNetwork(), baseOpts.allowDomains(),
					baseOpts.extraReadPaths(), baseProfilePath, true);
		} else if (secretBundle != null && secretBundle.hasSecrets()) {
			opts = new NonoCommandBuilder.Options(baseOpts.nonoCli(), baseOpts.allowNetwork(), baseOpts.allowDomains(),
					baseOpts.extraReadPaths(), secretBundle.profilePath(), true);
		} else {
			baseProfilePath = NonoSecrets.writeBaseHardeningProfile(workspace, prefix);
			opts = new NonoCommandBuilder.Options(baseOpts.nonoCli(), baseOpts.allowNetwork(), baseOpts.allowDomains(),
					baseOpts.extraReadPaths(), baseProfilePath, false);
		}

		NonoCommandBuilder.ProxyAccess proxyAccess = secretProxy == null ? null
				: new NonoCommandBuilder.ProxyAccess(secretProxy.port(), secretProxy.pkiDir());
		List<String> cmd = NonoCommandBuilder.forPythonWorker(opts, workspace, serverDirectoryPath, pythonExe, pyBase,
				spec.port() + "", prefix, spec.timeout(), spec.loggerLevel(), udsPath, secretsDir, proxyAccess,
				helper.getFoldersInPlace(), spec.engineOwned());

		classLogger.info("Starting nono-sandboxed python worker with ::: {}", cmd);
		ProcessBuilder pb = new ProcessBuilder(cmd);
		pb.directory(serverDirectoryPath.toFile());
		NonoCommandBuilder.configureEnvironment(pb.environment(), workspace, SandboxSettings.NONO_SCRUB_ENV.asBoolean(),
				SandboxSettings.SANDBOX_PATH.value(), secretsDir);
		if (helper.getCacheFolder() != null) {
			pb.environment().put("XDG_CACHE_HOME", helper.getCacheFolder());
		}
		if (secretProxy != null) {
			pb.environment().putAll(secretProxy.workerEnv());
		} else if (phantomSecrets) {
			pb.environment().put("SEMOSS_NONO_PHANTOM_SECRETS",
					secretBundle != null ? secretBundle.phantomEnvJson() : "{}");
		}
		pb.redirectErrorStream(true);
		pb.redirectOutput(consoleLog.toFile());

		Process process;
		try {
			process = pb.start();
		} catch (IOException | RuntimeException e) {
			NonoSecretProxy.release(secretProxy);
			throw e;
		}
		final NonoSecrets.Bundle cleanupBundle = secretBundle;
		final Path cleanupBaseProfile = baseProfilePath;
		final NonoSecretProxy cleanupProxy = secretProxy;
		boolean ready = false;
		try {
			ready = awaitUdsReady(process, udsPath, UDS_WAIT_MS);
		} finally {
			if (!ready) {
				String tail = readTail(consoleLog);
				stopProcess(process);
				FileUtils.deleteQuietly(serverDirectoryPath.toFile());
				FileUtils.deleteQuietly(workspace.ioDir().toFile());
				NonoSecrets.cleanup(cleanupBundle);
				NonoSecrets.cleanupFile(cleanupBaseProfile);
				NonoSecretProxy.release(cleanupProxy);
				throw new IllegalStateException("nono python worker failed to become ready (fail-closed, no fallback)"
						+ (tail.isEmpty() ? "" : ": " + tail));
			}
		}

		// Clean up per-worker secret files, generated profile and the user's proxy
		// (when this was its last worker) when the worker exits.
		process.onExit().thenRun(() -> {
			NonoSecrets.cleanup(cleanupBundle);
			NonoSecrets.cleanupFile(cleanupBaseProfile);
			NonoSecretProxy.release(cleanupProxy);
		});

		return new WorkerHandle(process, prefix, udsPath.toString(), spec.port(), serverDirectory, null,
				workspace.ioDir().toString(), null, null, null, false, false);
	}

	@Override
	public ExecResult exec(String workingDir, String command, int timeoutSeconds) {
		Path baseProfilePath = null;
		NonoWorkspace workspace = null;
		NonoSecretProxy secretProxy = null;
		try {
			String tag = "sh_" + Utility.getRandomString(5);
			workspace = createWorkspace(tag);

			// Ensure the transporter exists so any paths already
			// granted in SymlinkHelper are deposited into rw/ or ro/
			// even if exec() runs before a Python worker is spawned.
			if (!(helper.getTransporter() instanceof NonoTransporter)) {
				helper.setTransport(new NonoTransporter(workspace));
			}
			NonoTransporter nonoTransporter = (NonoTransporter) helper.getTransporter();
			nonoTransporter.refreshFromHost();

			Path effectiveCwd = resolveExecWorkingDir(workspace, workingDir);
			if (effectiveCwd == null) {
				return new ExecResult(false, "Working directory is not granted inside the nono sandbox: " + workingDir,
						null);
			}

			boolean phantomSecrets = SandboxSettings.NONO_PHANTOM_SECRETS.asBoolean();
			NonoCommandBuilder.Options baseOpts = currentOptions();
			if (secretProxyApplies(phantomSecrets, baseOpts)) {
				secretProxy = NonoSecretProxy.acquire(workspace, baseOpts.nonoCli(), baseOpts.allowDomains(),
						helper.getActiveProjectIds());
			}
			baseProfilePath = NonoSecrets.writeBaseHardeningProfile(workspace, tag);
			NonoCommandBuilder.Options opts = new NonoCommandBuilder.Options(baseOpts.nonoCli(),
					baseOpts.allowNetwork(), baseOpts.allowDomains(), baseOpts.extraReadPaths(), baseProfilePath,
					secretProxy != null);
			NonoCommandBuilder.ProxyAccess proxyAccess = secretProxy == null ? null
					: new NonoCommandBuilder.ProxyAccess(secretProxy.port(), secretProxy.pkiDir());

			List<String> cmd = NonoCommandBuilder.forShellExec(opts, workspace, effectiveCwd, command, proxyAccess);
			ProcessBuilder pb = new ProcessBuilder(cmd);
			pb.directory(effectiveCwd.toFile());
			NonoCommandBuilder.configureEnvironment(pb.environment(), workspace,
					SandboxSettings.NONO_SCRUB_ENV.asBoolean(), SandboxSettings.SANDBOX_PATH.value());
			pb.environment().putAll(SandboxEnv.gitIdentity(helper.getUser()));
			if (secretProxy != null) {
				pb.environment().putAll(secretProxy.workerEnv());
			}
			pb.redirectErrorStream(true);

			Process proc = pb.start();
			BoundedOutputCollector collector = new BoundedOutputCollector(proc, MAX_EXEC_CAPTURE_BYTES,
					MAX_EXEC_TOTAL_BYTES);
			Thread gobbler = new Thread(collector, "nono-exec-gobbler");
			gobbler.setDaemon(true);
			gobbler.start();

			long limit = timeoutSeconds > 0 ? timeoutSeconds : 60L;
			boolean finished = proc.waitFor(limit, TimeUnit.SECONDS);
			if (!finished) {
				stopProcess(proc);
				gobbler.join(500);
				return new ExecResult(false, "Command timed out after " + limit + "s\n" + collector.output(), null);
			}
			gobbler.join(1_000);

			// Sync back only user-space roots that the user is still permitted to edit.
			syncBackPermittedRoots(nonoTransporter);

			String output = collector.output();
			if (collector.killedForFlood()) {
				return new ExecResult(false, output, null);
			}
			return new ExecResult(proc.exitValue() == 0, output, null);
		} catch (Exception e) {
			classLogger.error("nono exec failed", e);
			return new ExecResult(false, "nono exec failed: " + e.getMessage(), null);
		} finally {
			NonoSecretProxy.release(secretProxy);
			NonoSecrets.cleanupFile(baseProfilePath);
			if (workspace != null) {
				FileUtils.deleteQuietly(workspace.ioDir().toFile());
			}
		}
	}

	/**
	 * Resolves {@code workingDir} strictly inside the user's deposited {@code rw/}
	 * or {@code ro/} workspace. Returns {@code null} (fail-closed) if
	 * {@code workingDir} is outside the sandbox and has no deposited copy.
	 */
	static Path resolveExecWorkingDir(NonoWorkspace workspace, String workingDir) {
		if (workingDir == null || workingDir.isBlank()) {
			return workspace.rwRoot();
		}
		Path requested = Paths.get(Utility.normalizePath(workingDir)).toAbsolutePath().normalize();
		if ((requested.startsWith(workspace.rwRoot()) || requested.startsWith(workspace.roRoot()))
				&& Files.isDirectory(requested)) {
			return requested;
		}
		Path deposited = workspace.resolveDeposited(requested.toString());
		if (deposited != null && Files.isDirectory(deposited)) {
			return deposited;
		}
		return null;
	}

	private void syncBackPermittedRoots(NonoTransporter nonoTransporter) {
		for (String hostPath : nonoTransporter.deposits().keySet()) {
			String normalized = Utility.normalizePath(hostPath);
			if (!TransportedRoots.isUserSpace(normalized)
					|| !ClientProcessWrapper.canWriteBack(helper.getUser(), normalized)) {
				continue;
			}
			try {
				nonoTransporter.syncBack(hostPath);
			} catch (IOException syncErr) {
				classLogger.warn("nono write-back after exec failed for {}", hostPath, syncErr);
			}
		}
	}

	/**
	 * Reads a child process's combined stdout/stderr into a strictly bounded buffer
	 * so runaway commands (e.g. {@code yes}) cannot exhaust JVM heap or burn CPU
	 * until the wall-clock timeout.
	 */
	static final class BoundedOutputCollector implements Runnable {
		private final Process proc;
		private final int captureLimitBytes;
		private final long floodKillBytes;
		private final ByteArrayOutputStream captured = new ByteArrayOutputStream();
		private volatile boolean truncated;
		private volatile boolean floodKilled;

		BoundedOutputCollector(Process proc, int captureLimitBytes, long floodKillBytes) {
			this.proc = proc;
			this.captureLimitBytes = captureLimitBytes;
			this.floodKillBytes = floodKillBytes;
		}

		@Override
		public void run() {
			byte[] buf = new byte[8192];
			long totalRead = 0;
			try (InputStream in = proc.getInputStream()) {
				int n;
				while ((n = in.read(buf)) != -1) {
					totalRead += n;
					int remaining = captureLimitBytes - captured.size();
					if (remaining > 0) {
						captured.write(buf, 0, Math.min(n, remaining));
						if (n > remaining) {
							truncated = true;
						}
					} else {
						truncated = true;
					}
					if (totalRead > floodKillBytes) {
						floodKilled = true;
						stopProcess(proc);
						break;
					}
				}
			} catch (IOException ignored) {
				// stream closed on process exit
			}
		}

		boolean killedForFlood() {
			return floodKilled;
		}

		String output() {
			String text = captured.toString(StandardCharsets.UTF_8);
			if (floodKilled) {
				return text + "\n[output truncated; command terminated after exceeding "
						+ (floodKillBytes / (1024 * 1024)) + " MB output limit]";
			}
			if (truncated) {
				return text + "\n[output truncated at " + (captureLimitBytes / 1024) + " KB]";
			}
			return text;
		}
	}

	private NonoWorkspace createWorkspace(String tag) throws IOException {
		Path userRoot = NonoWorkspace.rootForUser(SandboxSettings.NONO_ROOT_DIR.configured(),
				helper.getUserChrootFolder());
		String ioRootStr = SandboxSettings.NONO_IO_DIR.configured();
		Path ioParent = (ioRootStr != null && !ioRootStr.isBlank()) ? Paths.get(ioRootStr).toAbsolutePath().normalize()
				: userRoot.resolve("io");
		String userHash = Integer.toUnsignedString(helper.getUserChrootFolder().hashCode(), 36);
		Path ioDir = ioParent.resolve(tag + "_" + userHash);
		return new NonoWorkspace(userRoot, ioDir);
	}

	/**
	 * Whether this worker uses the standalone secret proxy: it is switched on,
	 * phantom secrets are on, the platform is Linux (the per-port network rule is
	 * Landlock only), and the admin set a domain allowlist. Without an allowlist
	 * the worker's egress is either blocked or open, and cannot be confined to a
	 * proxy, so the per-worker path is used instead.
	 */
	static boolean secretProxyApplies(boolean phantomSecrets, NonoCommandBuilder.Options baseOpts) {
		if (!phantomSecrets || !SandboxSettings.NONO_SECRET_PROXY.asBoolean()) {
			return false;
		}
		if (baseOpts.allowNetwork()) {
			if (WARNED_PROXY.compareAndSet(false, true)) {
				classLogger.warn("NONO_SECRET_PROXY is ignored while NONO_ALLOW_ALL_NETWORK=true");
			}
			return false;
		}
		if (!System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).contains("linux")) {
			if (WARNED_PROXY.compareAndSet(false, true)) {
				classLogger.warn("NONO_SECRET_PROXY needs Linux Landlock; using per-worker secrets on this platform");
			}
			return false;
		}
		if (baseOpts.allowDomains() == null || baseOpts.allowDomains().isEmpty()) {
			if (WARNED_PROXY.compareAndSet(false, true)) {
				classLogger.warn("NONO_SECRET_PROXY needs NONO_ALLOW_DOMAINS; using per-worker secrets instead");
			}
			return false;
		}
		return true;
	}

	/**
	 * Brings a user's proxy up to date after a project was loaded. Runs off the
	 * loading thread right away and once more two seconds later, because the
	 * project may not be readable the instant it is placed; a second pass that
	 * finds nothing new restarts nothing.
	 */
	private void refreshProxyLater(NonoSecretProxy proxy) {
		Runnable refreshOnce = () -> {
			try {
				proxy.refresh(helper.getActiveProjectIds());
			} catch (IOException | RuntimeException e) {
				classLogger.warn("Could not refresh the nono secret proxy", e);
			}
		};
		PROXY_REFRESH.execute(refreshOnce);
		PROXY_REFRESH.schedule(refreshOnce, 2, TimeUnit.SECONDS);
	}

	private static NonoCommandBuilder.Options currentOptions() {
		boolean allowNet = SandboxSettings.NONO_ALLOW_ALL_NETWORK.asBoolean();
		return new NonoCommandBuilder.Options(SandboxSettings.NONO_CLI.value(), allowNet,
				NonoCommandBuilder.parseCsv(SandboxSettings.NONO_ALLOW_DOMAINS.configured()),
				NonoCommandBuilder.parseCsv(SandboxSettings.NONO_READ_PATHS.configured()));
	}

	/** An engine's options: the configured ones, with the network open. */
	private static NonoCommandBuilder.Options engineOptions() {
		NonoCommandBuilder.Options opts = currentOptions();
		return new NonoCommandBuilder.Options(opts.nonoCli(), true, List.of(), opts.extraReadPaths());
	}

	private static boolean awaitUdsReady(Process process, Path udsPath, long timeoutMs) {
		long deadline = System.currentTimeMillis() + timeoutMs;
		while (System.currentTimeMillis() < deadline) {
			if (Files.exists(udsPath)) {
				return true;
			}
			if (!process.isAlive()) {
				return false;
			}
			try {
				Thread.sleep(50);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return false;
			}
		}
		return Files.exists(udsPath);
	}

	private static void stopProcess(Process process) {
		if (process == null) {
			return;
		}
		try {
			process.descendants().forEach(ProcessHandle::destroyForcibly);
			process.destroyForcibly();
		} catch (RuntimeException e) {
			classLogger.warn("Failed to stop nono child process", e);
		}
	}

	private static String readTail(Path file) {
		try {
			if (!Files.exists(file)) {
				return "";
			}
			String text = Files.readString(file, StandardCharsets.UTF_8).trim();
			return text.length() > 1000 ? text.substring(text.length() - 1000) : text;
		} catch (IOException e) {
			return "";
		}
	}
}
