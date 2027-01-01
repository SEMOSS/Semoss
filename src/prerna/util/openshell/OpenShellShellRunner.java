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
package prerna.util.openshell;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.om.ClientProcessWrapper;
import prerna.util.CmdExecUtil;
import prerna.util.sandbox.SandboxEnv;

/**
 * Runs shell commands <b>inside</b> the user's OpenShell sandbox.
 *
 * <p>
 * Why this exists: {@code CmdExecUtil} executes commands with Apache
 * {@code commons-exec} on Tomcat's own machine, inside a chroot. That is
 * correct for the chroot jail and wrong for a sandbox, where a
 * {@code Command("hostname")} pixel has to return the same machine as
 * {@code Py()} does.
 *
 * <p>
 * The command is run with {@code openshell sandbox exec}, which starts a
 * process inside the sandbox. That is deliberately <b>not</b> the worker
 * socket: a shell command must not queue behind a running python block on the
 * same connection, and shell output does not require the python worker to be
 * healthy.
 *
 * <p>
 * The sandbox is started on demand if it is not running yet, so a terminal
 * command works as the first action in a session rather than requiring a
 * {@code Py()} first.
 */
public final class OpenShellShellRunner {

	private static final Logger classLogger = LogManager.getLogger(OpenShellShellRunner.class);

	/** How long one command may run before it is stopped. */
	private static final int DEFAULT_TIMEOUT_SECONDS = 60;
	/** Most output returned to the terminal for one command. */
	private static final int MAX_OUTPUT_BYTES = 4 * 1024 * 1024;

	private OpenShellShellRunner() {
		// static utility
	}

	/**
	 * What the terminal shows after one command, the directory it is then in, and
	 * whether the command succeeded.
	 */
	public static final class Result {
		private final String output;
		private final String workingDir;
		private final boolean success;

		/**
		 * Holds what one command gave back.
		 *
		 * @param output     the text to show, which is the error text when the command
		 *                   failed
		 * @param workingDir the directory the next command starts in
		 * @param success    whether the command ran and ended with exit code 0
		 */
		Result(String output, String workingDir, boolean success) {
			this.output = output;
			this.workingDir = workingDir;
			this.success = success;
		}

		public String getOutput() {
			return output;
		}

		public String getWorkingDir() {
			return workingDir;
		}

		public boolean isSuccess() {
			return success;
		}
	}

	/**
	 * Runs one command in the sandbox belonging to {@code user}, and starts the
	 * sandbox first when it is not running. {@code cd}, {@code pwd} and
	 * {@code reset} are answered here, since each command runs in a shell of its
	 * own. {@code cd} and any other command get the host's latest files before they
	 * run, and the files that a command other than {@code cd} changed are copied
	 * back to the host after it.
	 *
	 * @param user       the session user; used to make sure the sandbox exists
	 * @param workingDir directory to run in (an absolute path inside the sandbox);
	 *                   the root when null or blank
	 * @param command    the command line, as typed at the terminal; null or blank
	 *                   runs nothing
	 * @return the output, the directory the terminal is then in, and whether the
	 *         command succeeded. It never throws: when the command cannot be run,
	 *         the output says why and the directory stays the same
	 */
	public static Result execute(User user, String workingDir, String command) {
		String dir = workingDir == null || workingDir.trim().isEmpty() ? "/" : workingDir.trim();
		try {
			// Same on-demand rule as Py(): the first shell command in a session is
			// allowed to create the sandbox.
			user.getPythonSocketClient(true);
			// The sandbox the user's worker is actually in: a user-scoped one is named by
			// the registry, not derived from this instance's chroot folder.
			ClientProcessWrapper cpw = user.getPythonClientProcessWrapper();
			String sandboxName = cpw == null ? null : cpw.getOpenShellSandboxName();
			if (sandboxName == null) {
				sandboxName = OpenShellTransport.sandboxNameFor(user.getUserSymlinkHelper().getUserChrootFolder());
			}

			String trimmed = command == null ? "" : command.trim();
			if (trimmed.isEmpty()) {
				return new Result("", dir, true);
			}
			if (equalsIgnoreCase(trimmed, "pwd")) {
				return new Result(dir, dir, true);
			}
			if (equalsIgnoreCase(trimmed, "reset")) {
				return new Result(dir, dir, true);
			}
			// Same boundary as a python block: host-side changes go in first.
			if (cpw != null) {
				try {
					cpw.refreshTransportedRoots();
				} catch (Exception refreshError) {
					// a stale copy is better than a refused command
					classLogger.warn("Refresh before shell command failed", refreshError);
				}
			}
			Map<String, String> environment = SandboxEnv.gitIdentity(user);
			if (trimmed.startsWith("cd ") || trimmed.equals("cd")) {
				String target = trimmed.length() > 2 ? trimmed.substring(3).trim() : "/";
				if (target.equals("~")) {
					target = "/";
				}
				Outcome resolved = runInSandbox(sandboxName, environment, dir, "cd " + target + " && pwd");
				// pwd runs last, so the directory is the last line. The lines before it come
				// from the login shell or from the rest of the line that was typed.
				String printed = resolved.output.stripTrailing();
				int lastLineStart = printed.lastIndexOf('\n') + 1;
				String newDir = printed.substring(lastLineStart).trim();
				// Only a clean exit with an absolute path is a directory change; anything else
				// is an error message and the working directory stays where it was.
				if (resolved.exitCode != 0 || !newDir.startsWith("/")) {
					return new Result(
							resolved.output.isEmpty() ? "Directory doesn't exist: " + target : resolved.output, dir,
							false);
				}
				String before = printed.substring(0, lastLineStart).stripTrailing();
				return new Result(before.isEmpty() ? newDir : before, newDir, true);
			}
			Outcome outcome = runInSandbox(sandboxName, environment, dir, trimmed);
			// Shell writes are not requests on the python socket, so they do not pass the
			// fetch-back hook there. Reconcile here too, which brings what a `git commit`
			// or a `cat > file` wrote back to the host.
			if (cpw != null) {
				try {
					cpw.fetchBackChangedPaths();
				} catch (Exception reconcileError) {
					// the command itself already ran; a failed reconcile must not fail the shell
					classLogger.warn("Write-back after shell command failed", reconcileError);
				}
			}
			return new Result(outcome.output, dir, outcome.exitCode == 0);
		} catch (Exception e) {
			classLogger.warn("Could not run a shell command in the OpenShell sandbox", e);
			return new Result(
					"Shell execution in sandbox failed: " + e.getClass().getSimpleName() + ": " + e.getMessage(), dir,
					false);
		}
	}

	/** Compares two texts without regard to case. False when the first is null. */
	private static boolean equalsIgnoreCase(String left, String right) {
		return left != null && left.equalsIgnoreCase(right);
	}

	/** Exit code and (capped) combined output of one sandbox command. */
	private static final class Outcome {
		private final int exitCode;
		private final String output;

		/**
		 * Holds how one command ended.
		 *
		 * @param exitCode the command's exit code, or -1 when it ran out of time or was
		 *                 interrupted
		 * @param output   stdout and stderr together, up to {@link #MAX_OUTPUT_BYTES}
		 */
		Outcome(int exitCode, String output) {
			this.exitCode = exitCode;
			this.output = output;
		}
	}

	/**
	 * Runs one command with {@code openshell sandbox exec} and waits for it, for at
	 * most {@link #DEFAULT_TIMEOUT_SECONDS}.
	 *
	 * <p>
	 * {@code bash -lc} on purpose: the command string users type is a shell line
	 * (pipes, redirects, {@code &&}), and a login shell gives a predictable PATH
	 * inside the image. The working directory is applied by the shell itself rather
	 * than by {@code --workdir}, because the directory may be a path that only
	 * exists in the sandbox after an earlier upload.
	 *
	 * <p>
	 * Output goes to a temp file, not a pipe: a pipe nobody reads while waiting
	 * fills at 64 KB and blocks the command until the timeout, losing everything it
	 * printed.
	 *
	 * @param sandboxName the sandbox to run in
	 * @param environment the variables to add to the command's environment
	 * @param workingDir  the directory to start in; the shell starts in its own
	 *                    default directory when the sandbox does not have it
	 * @param command     the shell line to run
	 * @return the exit code and the output
	 * @throws IOException when the CLI cannot be started or its output cannot be
	 *                     read
	 */
	private static Outcome runInSandbox(String sandboxName, Map<String, String> environment, String workingDir,
			String command) throws IOException {
		List<String> argv = describeCommand(sandboxName, environment, workingDir, command);
		Path capture = Files.createTempFile("openshell-shell-", ".out");
		try {
			ProcessBuilder builder = new ProcessBuilder(argv);
			builder.redirectErrorStream(true);
			builder.redirectOutput(capture.toFile());
			builder.redirectInput(ProcessBuilder.Redirect.from(new File("/dev/null")));
			// The CLI needs the same environment the transport uses (gateway config and TLS
			// bundle live under HOME), so it gets the transport's, with HOME pinned.
			OpenShellTransport.applyCliEnvironment(builder);
			Process process = builder.start();
			try {
				if (!process.waitFor(DEFAULT_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
					process.destroyForcibly();
					return new Outcome(-1,
							readCapped(capture) + "\ncommand timed out after " + DEFAULT_TIMEOUT_SECONDS + "s");
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				process.destroyForcibly();
				return new Outcome(-1, "interrupted");
			}
			return new Outcome(process.exitValue(), readCapped(capture));
		} finally {
			Files.deleteIfExists(capture);
		}
	}

	/**
	 * The command's output, cut at {@link #MAX_OUTPUT_BYTES} with a note saying so.
	 */
	private static String readCapped(Path capture) throws IOException {
		long size = Files.size(capture);
		byte[] bytes;
		try (InputStream in = Files.newInputStream(capture)) {
			bytes = in.readNBytes((int) Math.min(size, MAX_OUTPUT_BYTES));
		}
		String text = new String(bytes, StandardCharsets.UTF_8).replace("\r", "").trim();
		if (size > MAX_OUTPUT_BYTES) {
			text += "\n[output truncated: " + size + " bytes, showing the first " + MAX_OUTPUT_BYTES + "]";
		}
		return text;
	}

	/**
	 * The argument list the CLI is started with for one command, without running
	 * it.
	 *
	 * @param sandboxName the sandbox to run in
	 * @param environment the variables to add to the command's environment
	 * @param workingDir  the directory to start in
	 * @param command     the shell line to run
	 * @return the CLI and its arguments, in order
	 */
	public static List<String> describeCommand(String sandboxName, Map<String, String> environment, String workingDir,
			String command) {
		List<String> argv = new ArrayList<>(
				List.of(OpenShellTransport.cliPath(), "sandbox", "exec", "-n", sandboxName, "--"));
		if (!environment.isEmpty()) {
			// the CLI's own environment does not reach the sandbox, so env sets the
			// variables there
			argv.add("env");
			environment.forEach((name, value) -> argv.add(name + "=" + value));
		}
		argv.addAll(List.of("bash", "-lc", "cd " + CmdExecUtil.quoteArgument(workingDir) + " 2>/dev/null; " + command));
		return argv;
	}
}
