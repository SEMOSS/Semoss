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
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Objects;

/**
 * Per-user filesystem layout for {@link NonoSandbox}.
 *
 * <p>
 * Landlock rulesets are frozen when the worker starts, so every mid-session grant lands inside one
 * of two pre-granted directories:
 * <ul>
 * <li>{@link #rwRoot()} ({@code rw/}): granted read-write ({@code -a}) — holds insight scratch
 * folders, deposited editor projects, and the worker's private {@code TMPDIR} ({@code tmp/}).</li>
 * <li>{@link #roRoot()} ({@code ro/}): granted read-only ({@code -r}) — holds deposited viewer
 * project copies so the kernel itself rejects any write attempt.</li>
 * </ul>
 * The worker's UDS socket lives in a short {@link #ioDir()} outside {@code TMPDIR} so
 * {@code sockaddr_un.sun_path} stays under 108 bytes and {@code nono}'s implicit {@code TMPDIR}
 * grant cannot widen it.
 */
public final class NonoWorkspace {

	private final Path root;
	private final Path rwRoot;
	private final Path roRoot;
	private final Path tmpDir;
	private final Path homeDir;
	private final Path ioDir;

	public NonoWorkspace(Path root, Path ioDir) throws IOException {
		this.root = Objects.requireNonNull(root, "root").toAbsolutePath().normalize();
		this.rwRoot = this.root.resolve("rw");
		this.roRoot = this.root.resolve("ro");
		this.tmpDir = this.root.resolve("tmp");
		this.homeDir = this.root.resolve("home");
		this.ioDir = Objects.requireNonNull(ioDir, "ioDir").toAbsolutePath().normalize();
		Files.createDirectories(this.rwRoot);
		Files.createDirectories(this.roRoot);
		Files.createDirectories(this.tmpDir);
		Files.createDirectories(this.homeDir);
		Files.createDirectories(this.ioDir);
	}

	/**
	 * Derives the per-user nono root from {@code NONO_ROOT_DIR} (when configured) or a dedicated
	 * subdirectory of the user's chroot folder.
	 */
	public static Path rootForUser(String configuredRootDir, String userChrootFolder) {
		if (configuredRootDir != null && !configuredRootDir.isBlank()) {
			String userKey = Paths.get(userChrootFolder).getFileName().toString()
					.replaceAll("[^a-zA-Z0-9._-]", "_");
			return Paths.get(configuredRootDir).toAbsolutePath().normalize().resolve(userKey);
		}
		return Paths.get(userChrootFolder).toAbsolutePath().normalize().resolve(".nono-sandbox");
	}

	public Path root() {
		return root;
	}

	public Path rwRoot() {
		return rwRoot;
	}

	public Path roRoot() {
		return roRoot;
	}

	public Path tmpDir() {
		return tmpDir;
	}

	public Path homeDir() {
		return homeDir;
	}

	public Path ioDir() {
		return ioDir;
	}

	/**
	 * Maps an absolute host path into the read-write or read-only deposit root while blocking path
	 * traversal outside that root.
	 */
	public Path depositPath(String hostAbsPath, boolean readOnly) {
		Path normalizedHost = Paths.get(Objects.requireNonNull(hostAbsPath, "hostAbsPath")).toAbsolutePath()
				.normalize();
		String stripped = normalizedHost.toString().replace('\\', '/');
		while (stripped.startsWith("/")) {
			stripped = stripped.substring(1);
		}
		if (stripped.isEmpty()) {
			throw new IllegalArgumentException("Refusing to deposit filesystem root: " + hostAbsPath);
		}
		Path base = readOnly ? roRoot : rwRoot;
		Path dest = base.resolve(stripped).normalize();
		if (!dest.startsWith(base)) {
			throw new IllegalArgumentException("Deposited path escapes sandbox root: " + hostAbsPath);
		}
		return dest;
	}

	/**
	 * Resolves a host path to its deposited location inside the sandbox (preferring {@code rw/} if
	 * present, then {@code ro/}), or returns {@code null} if not deposited.
	 */
	public Path resolveDeposited(String hostAbsPath) {
		Path rw = depositPath(hostAbsPath, false);
		if (Files.exists(rw)) {
			return rw;
		}
		Path ro = depositPath(hostAbsPath, true);
		if (Files.exists(ro)) {
			return ro;
		}
		return null;
	}
}
