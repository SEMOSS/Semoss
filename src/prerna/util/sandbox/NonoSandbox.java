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
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.om.ClientProcessWrapper;
import prerna.util.Constants;
import prerna.util.SymlinkHelper;
import prerna.util.Utility;

/**
 * In-container process jail backed by {@code nono} (Landlock LSM + seccomp network lockdown on
 * Linux, Seatbelt on macOS). Runs without root, extra Linux capabilities, or user namespaces.
 *
 * <p>
 * Landlock rulesets are frozen at process start, so mid-session grants are deposited by
 * {@link NonoTransporter} into the user's pre-granted {@code rw/} (editor) or {@code ro/} (viewer)
 * workspace directories. Revoking a grant deletes its deposited copy. One-shot commands
 * ({@link #exec}) are also jailed directly in {@code nono}.
 */
public final class NonoSandbox extends AbstractSandbox {

	private static final Logger classLogger = LogManager.getLogger(NonoSandbox.class);
	private static final Capabilities CAPABILITIES = new Capabilities(false, true, true, true, false);
	private static final long UDS_WAIT_MS = 30_000L;
	private static final AtomicBoolean WARNED_JAVA = new AtomicBoolean(false);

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

		// Place the worker's insight scratch dir inside rw/ so it is writable under Landlock.
		Path serverDirectoryPath = Files.createTempDirectory(workspace.rwRoot(), "a");
		String serverDirectory = serverDirectoryPath.toString();
		ClientProcessWrapper.writeLogConfigurationFile(serverDirectory);

		String baseFolder = Utility.getBaseFolder().replace("\\", "/");
		String pyBase = baseFolder + "/" + Constants.PY_BASE_FOLDER;
		String pythonExe = ClientProcessWrapper.getPythonExecutable();
		Path udsPath = workspace.ioDir().resolve("w.sock");
		Path consoleLog = workspace.ioDir().resolve("console.txt");

		// Replay any paths granted before the worker existed into rw/ or ro/ before launching.
		helper.setTransport(transporter);

		boolean phantomSecrets = SandboxSettings.NONO_PHANTOM_SECRETS.asBoolean();
		NonoCommandBuilder.Options baseOpts = currentOptions();
		NonoSecrets.Bundle secretBundle = null;
		Path secretsDir = null;
		if (phantomSecrets) {
			secretBundle = NonoSecrets.prepareForProjects(workspace, prefix, helper.getActiveProjectIds(),
					baseOpts.allowDomains());
		} else {
			secretsDir = JailSecrets.ensureFolder(helper.getUserChrootFolder());
		}

		NonoCommandBuilder.Options opts = (secretBundle != null && secretBundle.hasSecrets())
				? new NonoCommandBuilder.Options(baseOpts.nonoCli(), baseOpts.allowNetwork(), baseOpts.allowDomains(),
						baseOpts.extraReadPaths(), secretBundle.profilePath())
				: baseOpts;
		List<String> cmd = NonoCommandBuilder.forPythonWorker(opts, workspace, serverDirectoryPath, pythonExe, pyBase,
				spec.port() + "", prefix, spec.timeout(), spec.loggerLevel(), udsPath, secretsDir);

		classLogger.info("Starting nono-sandboxed python worker with ::: {}", cmd);
		ProcessBuilder pb = new ProcessBuilder(cmd);
		pb.directory(serverDirectoryPath.toFile());
		NonoCommandBuilder.configureEnvironment(pb.environment(), workspace, SandboxSettings.NONO_SCRUB_ENV.asBoolean(),
				SandboxSettings.SANDBOX_PATH.value(), secretsDir);
		if (phantomSecrets) {
			pb.environment().put("SEMOSS_NONO_PHANTOM_SECRETS",
					secretBundle != null ? secretBundle.phantomEnvJson() : "{}");
		}
		pb.redirectErrorStream(true);
		pb.redirectOutput(consoleLog.toFile());

		Process process = pb.start();
		boolean ready = false;
		try {
			ready = awaitUdsReady(process, udsPath, UDS_WAIT_MS);
		} finally {
			if (!ready) {
				String tail = readTail(consoleLog);
				stopProcess(process);
				FileUtils.deleteQuietly(serverDirectoryPath.toFile());
				FileUtils.deleteQuietly(workspace.ioDir().toFile());
				throw new IllegalStateException(
						"nono python worker failed to become ready (fail-closed, no fallback)"
								+ (tail.isEmpty() ? "" : ": " + tail));
			}
		}

		return new WorkerHandle(process, prefix, udsPath.toString(), spec.port(), serverDirectory, null,
				workspace.ioDir().toString(), null, null, null, false, false);
	}

	@Override
	public ExecResult exec(String workingDir, String command, int timeoutSeconds) {
		try {
			String tag = "sh_" + Utility.getRandomString(5);
			NonoWorkspace workspace = createWorkspace(tag);
			if (helper.getTransporter() instanceof NonoTransporter nonoTransporter) {
				nonoTransporter.refreshFromHost();
			}
			Path requested = workingDir != null && !workingDir.isBlank()
					? Paths.get(Utility.normalizePath(workingDir)).toAbsolutePath().normalize()
					: workspace.rwRoot();
			// Prefer the deposited copy inside the user's workspace when present.
			Path deposited = workspace.resolveDeposited(requested.toString());
			Path effectiveCwd = deposited != null ? deposited : requested;
			if (!Files.exists(effectiveCwd)) {
				effectiveCwd = workspace.rwRoot();
			}

			List<String> cmd = NonoCommandBuilder.forShellExec(currentOptions(), workspace, effectiveCwd, command);
			ProcessBuilder pb = new ProcessBuilder(cmd);
			pb.directory(effectiveCwd.toFile());
			NonoCommandBuilder.configureEnvironment(pb.environment(), workspace,
					SandboxSettings.NONO_SCRUB_ENV.asBoolean(), SandboxSettings.SANDBOX_PATH.value());
			pb.redirectErrorStream(true);

			Process proc = pb.start();
			ByteArrayOutputStream out = new ByteArrayOutputStream();
			Thread gobbler = new Thread(() -> {
				try {
					proc.getInputStream().transferTo(out);
				} catch (IOException ignored) {
					// stream closed on process exit
				}
			}, "nono-exec-gobbler");
			gobbler.setDaemon(true);
			gobbler.start();

			long limit = timeoutSeconds > 0 ? timeoutSeconds : 60L;
			boolean finished = proc.waitFor(limit, TimeUnit.SECONDS);
			if (!finished) {
				stopProcess(proc);
				gobbler.join(500);
				FileUtils.deleteQuietly(workspace.ioDir().toFile());
				return new ExecResult(false, "Command timed out after " + limit + "s\n"
						+ out.toString(StandardCharsets.UTF_8), null);
			}
			gobbler.join(1_000);
			FileUtils.deleteQuietly(workspace.ioDir().toFile());
			if (helper.getTransporter() instanceof NonoTransporter nonoTransporter) {
				try {
					nonoTransporter.syncBackAll();
				} catch (IOException syncErr) {
					classLogger.warn("nono write-back after exec failed", syncErr);
				}
			}
			String output = out.toString(StandardCharsets.UTF_8);
			return new ExecResult(proc.exitValue() == 0, output, null);
		} catch (Exception e) {
			classLogger.error("nono exec failed", e);
			return new ExecResult(false, "nono exec failed: " + e.getMessage(), null);
		}
	}

	private NonoWorkspace createWorkspace(String tag) throws IOException {
		Path userRoot = NonoWorkspace.rootForUser(SandboxSettings.NONO_ROOT_DIR.configured(),
				helper.getUserChrootFolder());
		String ioRootStr = SandboxSettings.SANDBOX_IO_DIR.configured();
		Path ioParent = (ioRootStr != null && !ioRootStr.isBlank())
				? Paths.get(ioRootStr).toAbsolutePath().normalize()
				: userRoot.resolve("io");
		String userHash = Integer.toUnsignedString(helper.getUserChrootFolder().hashCode(), 36);
		Path ioDir = ioParent.resolve(tag + "_" + userHash);
		return new NonoWorkspace(userRoot, ioDir);
	}

	private static NonoCommandBuilder.Options currentOptions() {
		boolean allowNet = Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.SANDBOX_ALLOW_NETWORK));
		return new NonoCommandBuilder.Options(SandboxSettings.NONO_CLI.value(), allowNet,
				NonoCommandBuilder.parseCsv(SandboxSettings.NONO_ALLOW_DOMAINS.configured()),
				NonoCommandBuilder.parseCsv(SandboxSettings.NONO_READ_PATHS.configured()));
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
