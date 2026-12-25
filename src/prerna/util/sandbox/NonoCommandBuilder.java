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

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Builds {@code nono run} command lines and child environments for {@link NonoSandbox}.
 *
 * <p>
 * Kept pure and free of global state so every flag combination (network lockdown, domain allowlist,
 * read-only vs read-write mounts, UDS socket dir, {@code TMPDIR} confinement) is directly unit
 * testable.
 */
final class NonoCommandBuilder {

	private static final String DEFAULT_PATH = "/usr/local/bin:/usr/bin:/bin";

	private NonoCommandBuilder() {
		// static utility
	}

	record Options(String nonoCli, boolean allowNetwork, List<String> allowDomains, List<String> extraReadPaths,
			Path profilePath, boolean profileConfiguresNetwork) {
		Options(String nonoCli, boolean allowNetwork, List<String> allowDomains, List<String> extraReadPaths) {
			this(nonoCli, allowNetwork, allowDomains, extraReadPaths, null, false);
		}

		Options(String nonoCli, boolean allowNetwork, List<String> allowDomains, List<String> extraReadPaths,
				Path profilePath) {
			this(nonoCli, allowNetwork, allowDomains, extraReadPaths, profilePath, profilePath != null);
		}
	}

	/**
	 * Builds the {@code nono run} command for a persistent Python socket worker.
	 */
	static List<String> forPythonWorker(Options opts, NonoWorkspace workspace, Path serverDirectory, String pythonExe,
			String pyBase, String port, String prefix, String timeout, String loggerLevel, Path udsPath) {
		return forPythonWorker(opts, workspace, serverDirectory, pythonExe, pyBase, port, prefix, timeout, loggerLevel,
				udsPath, null);
	}

	/**
	 * Builds the {@code nono run} command for a persistent Python socket worker, optionally granting
	 * read-only access to the user's {@link JailSecrets} folder.
	 */
	static List<String> forPythonWorker(Options opts, NonoWorkspace workspace, Path serverDirectory, String pythonExe,
			String pyBase, String port, String prefix, String timeout, String loggerLevel, Path udsPath,
			Path secretsDir) {
		return forPythonWorker(opts, workspace, serverDirectory, pythonExe, pyBase, port, prefix, timeout, loggerLevel,
				udsPath, secretsDir, null);
	}

	/** A standalone proxy the worker may reach: the only TCP port it can connect to. */
	record ProxyAccess(int port, Path pkiDir) {
	}

	/**
	 * Builds the {@code nono run} command for a persistent Python socket worker that reaches the
	 * network only through a standalone {@code nono proxy} ({@link NonoSecretProxy}). All direct
	 * network is blocked except a connect to the proxy's port, and the proxy's public trust files are
	 * readable. The caller passes options whose {@code profileConfiguresNetwork} is true, so no
	 * other network flag is emitted. Needs Landlock ABI 4 or newer for the per-port rule.
	 *
	 * @param proxy the proxy the worker may use, or null for none
	 */
	static List<String> forPythonWorker(Options opts, NonoWorkspace workspace, Path serverDirectory, String pythonExe,
			String pyBase, String port, String prefix, String timeout, String loggerLevel, Path udsPath,
			Path secretsDir, ProxyAccess proxy) {
		return forPythonWorker(opts, workspace, serverDirectory, pythonExe, pyBase, port, prefix, timeout, loggerLevel,
				udsPath, secretsDir, proxy, Set.of(), false);
	}

	/**
	 * Builds the {@code nono run} command for a persistent Python socket worker that may also use
	 * some host folders where they are.
	 *
	 * @param foldersInPlace host folders the worker may read and write
	 * @param engineOwned    true when the worker runs an engine's own python
	 */
	static List<String> forPythonWorker(Options opts, NonoWorkspace workspace, Path serverDirectory, String pythonExe,
			String pyBase, String port, String prefix, String timeout, String loggerLevel, Path udsPath,
			Path secretsDir, ProxyAccess proxy, Set<String> foldersInPlace, boolean engineOwned) {
		List<String> cmd = basePrefix(opts, workspace, false);
		for (String folder : foldersInPlace) {
			cmd.add("--allow");
			cmd.add(folder);
		}
		if (proxy != null) {
			cmd.add("--block-net");
			cmd.add("--allow-connect-port");
			cmd.add(Integer.toString(proxy.port()));
			cmd.add("--read");
			cmd.add(proxy.pkiDir().toAbsolutePath().normalize().toString());
		}
		cmd.add("--allow");
		cmd.add(serverDirectory.toAbsolutePath().normalize().toString());
		cmd.add("--read");
		cmd.add(Paths.get(pyBase).toAbsolutePath().normalize().toString());
		if (secretsDir != null) {
			cmd.add("--read");
			cmd.add(secretsDir.toAbsolutePath().normalize().toString());
		}

		// If the Python executable lives inside a venv (e.g. /usr/lib/python/semossvenv/bin/python),
		// grant read-only access to the venv root so stdlib/site-packages are importable.
		Path venvRoot = inferVenvRoot(pythonExe);
		if (venvRoot != null) {
			cmd.add("--read");
			cmd.add(venvRoot.toString());
		}

		cmd.add("--allow-unix-socket-dir-bind");
		cmd.add(workspace.ioDir().toString());

		cmd.add("--");
		cmd.add(pythonExe);
		cmd.add(Paths.get(pyBase, "gaas_tcp_socket_server.py").toAbsolutePath().normalize().toString());
		cmd.add("--port");
		cmd.add(port);
		cmd.add("--max_count");
		cmd.add("1");
		cmd.add("--py_folder");
		cmd.add(pyBase);
		cmd.add("--insight_folder");
		cmd.add(serverDirectory.toAbsolutePath().normalize().toString());
		cmd.add("--prefix");
		cmd.add(prefix);
		cmd.add("--timeout");
		cmd.add(timeout);
		cmd.add("--logger_level");
		cmd.add(loggerLevel);
		cmd.add("--uds-path");
		cmd.add(udsPath.toAbsolutePath().normalize().toString());
		cmd.add("--allowed-client-pid");
		cmd.add(Long.toString(ProcessHandle.current().pid()));
		if (engineOwned) {
			cmd.add("--engine_owned");
		}
		return cmd;
	}

	/**
	 * Builds the {@code nono run} command for a one-shot shell command ({@code ISandbox#exec}).
	 * Fails closed if {@code workingDir} is outside the user's deposited {@code rw/} or {@code ro/}
	 * workspace so a raw host directory is never granted to {@code nono}.
	 */
	static List<String> forShellExec(Options opts, NonoWorkspace workspace, Path workingDir, String command) {
		return forShellExec(opts, workspace, workingDir, command, null);
	}

	/**
	 * Builds the {@code nono run} command for a one-shot shell command, optionally confining network
	 * egress to the user's standalone {@code nono proxy} ({@link NonoSecretProxy}).
	 */
	static List<String> forShellExec(Options opts, NonoWorkspace workspace, Path workingDir, String command,
			ProxyAccess proxy) {
		if (workingDir != null) {
			Path norm = workingDir.toAbsolutePath().normalize();
			if (!norm.startsWith(workspace.rwRoot()) && !norm.startsWith(workspace.roRoot())) {
				throw new IllegalArgumentException(
						"Refusing to run nono shell outside deposited workspace: " + norm);
			}
		}
		List<String> cmd = basePrefix(opts, workspace, true);
		if (proxy != null) {
			cmd.add("--block-net");
			cmd.add("--allow-connect-port");
			cmd.add(Integer.toString(proxy.port()));
			cmd.add("--read");
			cmd.add(proxy.pkiDir().toAbsolutePath().normalize().toString());
		}
		cmd.add("--allow-cwd");
		cmd.add("--");
		cmd.add("/bin/bash");
		cmd.add("-c");
		cmd.add(command);
		return cmd;
	}

	/**
	 * Configures the child process environment: scrubs server secrets when enabled and pins
	 * {@code TMPDIR} and {@code HOME} inside the user's {@code rw/} workspace so {@code nono}'s
	 * implicit {@code TMPDIR} write grant never widens host {@code /tmp}.
	 */
	static void configureEnvironment(Map<String, String> env, NonoWorkspace workspace, boolean scrubEnv,
			String sandboxPath) {
		configureEnvironment(env, workspace, scrubEnv, sandboxPath, null);
	}

	static void configureEnvironment(Map<String, String> env, NonoWorkspace workspace, boolean scrubEnv,
			String sandboxPath, Path secretsDir) {
		if (scrubEnv) {
			SandboxEnv.scrub(env);
		}
		String existingPath = env.get("PATH");
		String basePath = (existingPath != null && !existingPath.isBlank()) ? existingPath : DEFAULT_PATH;
		env.put("PATH", prependPath(sandboxPath, basePath));
		env.put("TMPDIR", workspace.tmpDir().toString());
		// Keep HOME outside any --allow dir so nono's protected state root ($HOME/.local/state/nono)
		// never overlaps a writable grant.
		env.put("HOME", workspace.homeDir().toString());
		if (secretsDir != null) {
			env.put("SEMOSS_SANDBOX_SECRETS_FILE",
					secretsDir.toAbsolutePath().normalize().resolve(JailSecrets.FILE).toString());
		}
	}

	private static String prependPath(String prefix, String existingPath) {
		Set<String> entries = new LinkedHashSet<>();
		addPathEntries(entries, prefix);
		addPathEntries(entries, existingPath);
		return String.join(File.pathSeparator, entries);
	}

	private static void addPathEntries(Set<String> entries, String path) {
		if (path == null || path.isBlank()) {
			return;
		}
		for (String part : path.split(java.util.regex.Pattern.quote(File.pathSeparator))) {
			String trimmed = part.trim();
			if (!trimmed.isEmpty()) {
				entries.add(trimmed);
			}
		}
	}

	private static List<String> basePrefix(Options opts, NonoWorkspace workspace, boolean silent) {
		List<String> cmd = new ArrayList<>();
		cmd.add(opts.nonoCli() == null || opts.nonoCli().isBlank() ? "nono" : opts.nonoCli());
		cmd.add("run");
		if (silent) {
			cmd.add("--silent");
		}
		cmd.add("--no-diagnostics");
		cmd.add("--no-rollback");

		if (opts.profilePath() != null) {
			cmd.add("--profile");
			cmd.add(opts.profilePath().toAbsolutePath().normalize().toString());
		}
		if (!opts.profileConfiguresNetwork()) {
			// Network policy: NONO_ALLOW_ALL_NETWORK wins, then NONO_ALLOW_DOMAINS, else fail-closed.
			List<String> domains = cleanList(opts.allowDomains());
			if (opts.allowNetwork()) {
				cmd.add("--allow-net");
			} else if (!domains.isEmpty()) {
				for (String domain : domains) {
					cmd.add("--allow-domain");
					cmd.add(domain);
				}
			} else {
				cmd.add("--block-net");
			}
		}

		cmd.add("--allow");
		cmd.add(workspace.rwRoot().toString());
		cmd.add("--allow");
		cmd.add(workspace.tmpDir().toString());
		cmd.add("--read");
		cmd.add(workspace.roRoot().toString());

		for (String extra : cleanList(opts.extraReadPaths())) {
			Path p = Paths.get(extra).toAbsolutePath().normalize();
			if (Files.exists(p)) {
				cmd.add("--read");
				cmd.add(p.toString());
			}
		}
		return cmd;
	}

	private static Path inferVenvRoot(String pythonExe) {
		if (pythonExe == null || pythonExe.isBlank()) {
			return null;
		}
		Path exe = Paths.get(pythonExe).toAbsolutePath().normalize();
		Path binDir = exe.getParent();
		if (binDir == null || !"bin".equals(binDir.getFileName().toString())) {
			return null;
		}
		Path root = binDir.getParent();
		if (root == null) {
			return null;
		}
		// Avoid granting /usr or / as a venv root
		String s = root.toString();
		if ("/".equals(s) || "/usr".equals(s) || "/usr/local".equals(s)) {
			return null;
		}
		return Files.exists(root.resolve("pyvenv.cfg")) ? root : null;
	}

	static List<String> parseCsv(String raw) {
		if (raw == null || raw.isBlank()) {
			return List.of();
		}
		Set<String> out = new LinkedHashSet<>();
		for (String part : raw.split(",")) {
			String trimmed = part.trim();
			if (!trimmed.isEmpty()) {
				out.add(trimmed);
			}
		}
		return new ArrayList<>(out);
	}

	/** One-line summary of the network policy these options produce, for the startup log. */
	static String describeNetwork(Options opts) {
		if (opts.allowNetwork()) {
			return "ALL (NONO_ALLOW_ALL_NETWORK=true)";
		}
		List<String> domains = cleanList(opts.allowDomains());
		return domains.isEmpty() ? "BLOCKED (no NONO_ALLOW_ALL_NETWORK, no NONO_ALLOW_DOMAINS)"
				: "only " + domains + " (NONO_ALLOW_DOMAINS)";
	}

	private static List<String> cleanList(List<String> in) {
		if (in == null || in.isEmpty()) {
			return List.of();
		}
		List<String> out = new ArrayList<>();
		for (String s : in) {
			if (s != null && !s.isBlank()) {
				out.add(s.trim());
			}
		}
		return out;
	}
}
