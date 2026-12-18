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
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SecureDirectoryStream;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributeView;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.util.SymlinkHelper;

/**
 * {@link SandboxTransporter} for {@link SandboxSettings.Mode#NONO}.
 *
 * <p>
 * Deposits granted host files and folders into the user's pre-granted {@code rw/} (editor) or
 * {@code ro/} (viewer) workspace directory so a running {@code nono}-jailed worker sees them
 * immediately without restarting. Supports live revocation (by deleting the deposited copy) and
 * symlink-safe write-back of modified or newly created files from {@code rw/} back to the host.
 */
public final class NonoTransporter implements SandboxTransporter {

	private static final Logger classLogger = LogManager.getLogger(NonoTransporter.class);
	private static final Set<OpenOption> READ_NOFOLLOW = Set.of(StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
	private static final Set<OpenOption> WRITE_NOFOLLOW = Set.of(StandardOpenOption.CREATE,
			StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);

	public record DepositRecord(Path hostPath, Path sandboxPath, boolean viewOnly, long depositedAtMillis) {
	}

	private final NonoWorkspace workspace;
	private final Map<String, DepositRecord> deposits = new LinkedHashMap<>();
	private volatile java.util.function.Consumer<String> projectListener;

	public NonoTransporter(NonoWorkspace workspace) {
		this.workspace = Objects.requireNonNull(workspace, "workspace");
	}

	/**
	 * Sets what runs when a project is placed in this sandbox. Used by the standalone secret proxy
	 * to pick up a project's {@code SANDBOX_SECRETS} that was loaded after the worker started.
	 */
	public void setProjectListener(java.util.function.Consumer<String> listener) {
		this.projectListener = listener;
	}

	@Override
	public void projectActivated(String projectId) {
		java.util.function.Consumer<String> listener = this.projectListener;
		if (listener == null || projectId == null) {
			return;
		}
		try {
			listener.accept(projectId);
		} catch (RuntimeException e) {
			classLogger.warn("nono project listener failed for {}", projectId, e);
		}
	}

	public NonoWorkspace workspace() {
		return workspace;
	}

	public synchronized Map<String, DepositRecord> deposits() {
		return Collections.unmodifiableMap(new LinkedHashMap<>(deposits));
	}

	@Override
	public boolean transport(String absPath) {
		return transport(absPath, false);
	}

	@Override
	public synchronized boolean transport(String absPath, boolean viewOnly) {
		if (absPath == null || absPath.isBlank()) {
			return false;
		}
		Path source = Paths.get(absPath).toAbsolutePath().normalize();
		if (!Files.exists(source)) {
			classLogger.warn("NonoTransporter: source path does not exist: {}", source);
			return false;
		}
		String key = source.toString().replace('\\', '/');
		Path target = workspace.depositPath(key, viewOnly);
		Path opposite = workspace.depositPath(key, !viewOnly);

		DepositRecord existing = deposits.get(key);
		if (existing != null && existing.viewOnly() == viewOnly && Files.exists(target)) {
			// Idempotent fast path: already deposited with the same access level.
			return true;
		}

		try {
			// If permission level flipped (viewer <-> editor), remove the stale opposite copy.
			if (Files.exists(opposite)) {
				FileUtils.deleteQuietly(opposite.toFile());
			}
			if (Files.isDirectory(source)) {
				copyTree(source, target, viewOnly);
			} else {
				Files.createDirectories(target.getParent());
				Files.copy(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
			}
			deposits.put(key, new DepositRecord(source, target, viewOnly, System.currentTimeMillis()));
			classLogger.info("Deposited {} into nono {} root at {}", source, viewOnly ? "ro" : "rw", target);
			return true;
		} catch (IOException e) {
			classLogger.warn("Failed to deposit {} into nono workspace", source, e);
			return false;
		}
	}

	/**
	 * Withdraws a grant by deleting its deposited copy from {@code rw/} and {@code ro/}.
	 */
	@Override
	public synchronized boolean revoke(String absPath) {
		if (absPath == null || absPath.isBlank()) {
			return false;
		}
		String key = Paths.get(absPath).toAbsolutePath().normalize().toString().replace('\\', '/');
		boolean removed = deposits.remove(key) != null;
		for (boolean ro : new boolean[] { false, true }) {
			Path dest = workspace.depositPath(key, ro);
			if (Files.exists(dest, LinkOption.NOFOLLOW_LINKS)) {
				FileUtils.deleteQuietly(dest.toFile());
				removed = true;
			}
		}
		return removed;
	}

	/**
	 * Copies modified or newly created regular files from a read-write deposited directory back to
	 * its host origin. Symbolic links inside the sandbox are skipped so a sandboxed worker cannot
	 * redirect write-back to an arbitrary host file.
	 *
	 * @return number of files written back to the host
	 */
	public synchronized int syncBack(String absPath) throws IOException {
		if (absPath == null || absPath.isBlank()) {
			return 0;
		}
		String key = Paths.get(absPath).toAbsolutePath().normalize().toString().replace('\\', '/');
		DepositRecord rec = deposits.get(key);
		if (rec == null || rec.viewOnly()) {
			return 0;
		}
		return syncRecordBack(rec);
	}

	/**
	 * Syncs every read-write deposit back to its host origin.
	 *
	 * @return total number of files written back
	 */
	public synchronized int syncBackAll() throws IOException {
		int total = 0;
		for (DepositRecord rec : deposits.values()) {
			if (!rec.viewOnly()) {
				total += syncRecordBack(rec);
			}
		}
		return total;
	}

	private int syncRecordBack(DepositRecord rec) throws IOException {
		Path sandboxPath = rec.sandboxPath();
		Path hostPath = rec.hostPath();
		if (!Files.exists(sandboxPath, LinkOption.NOFOLLOW_LINKS) || Files.isSymbolicLink(sandboxPath)) {
			return 0;
		}
		if (Files.isRegularFile(sandboxPath, LinkOption.NOFOLLOW_LINKS)) {
			if (shouldWriteBack(sandboxPath, hostPath, rec.depositedAtMillis())) {
				Files.createDirectories(hostPath.getParent());
				copyFromSandboxNoFollow(sandboxPath.getParent(), sandboxPath.getFileName(), hostPath);
				return 1;
			}
			return 0;
		}
		int[] count = { 0 };
		Files.walkFileTree(sandboxPath, new SimpleFileVisitor<Path>() {
			@Override
			public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
				if (attrs.isSymbolicLink() || "__pycache__".equals(dir.getFileName().toString())) {
					return FileVisitResult.SKIP_SUBTREE;
				}
				return FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
				if (attrs.isSymbolicLink() || !attrs.isRegularFile()) {
					return FileVisitResult.CONTINUE;
				}
				Path rel = sandboxPath.relativize(file);
				Path dest = hostPath.resolve(rel).normalize();
				if (!dest.startsWith(hostPath)) {
					return FileVisitResult.CONTINUE;
				}
				if (shouldWriteBack(file, dest, rec.depositedAtMillis())) {
					Files.createDirectories(dest.getParent());
					copyFromSandboxNoFollow(sandboxPath, rel, dest);
					count[0]++;
				} else if (isHostNewer(file, dest)) {
					// Host file was updated more recently (e.g. WriteFile/EditFile/PublishProject);
					// keep the sandbox copy in sync instead of clobbering the host.
					copyToSandboxNoFollow(dest, sandboxPath, rel);
				}
				return FileVisitResult.CONTINUE;
			}
		});
		return count[0];
	}

	private static boolean shouldWriteBack(Path sandboxFile, Path hostFile, long depositedAtMillis) throws IOException {
		if (!Files.exists(hostFile, LinkOption.NOFOLLOW_LINKS)) {
			return true;
		}
		if (Files.isSymbolicLink(hostFile) || !Files.isRegularFile(hostFile)) {
			return false;
		}
		long sMtime = Files.getLastModifiedTime(sandboxFile).toMillis();
		long hMtime = Files.getLastModifiedTime(hostFile).toMillis();
		if (sMtime > hMtime) {
			return true;
		}
		if (hMtime > sMtime) {
			// Never overwrite a newer host edit with a stale sandbox copy.
			return false;
		}
		// Equal mtime: only write back if the sandbox file was modified at/after deposit and differs in size.
		return sMtime >= depositedAtMillis && Files.size(sandboxFile) != Files.size(hostFile);
	}

	private static boolean isHostNewer(Path sandboxFile, Path hostFile) throws IOException {
		if (!Files.exists(hostFile, LinkOption.NOFOLLOW_LINKS) || Files.isSymbolicLink(hostFile)
				|| !Files.isRegularFile(hostFile)) {
			return false;
		}
		return Files.getLastModifiedTime(hostFile).toMillis() > Files.getLastModifiedTime(sandboxFile).toMillis();
	}

	@Override
	public synchronized void refreshFromHost() {
		for (DepositRecord rec : deposits.values()) {
			try {
				refreshRecordFromHost(rec);
			} catch (IOException e) {
				classLogger.debug("Failed to refresh nono deposit {} from host", rec.hostPath(), e);
			}
		}
	}

	private static void refreshRecordFromHost(DepositRecord rec) throws IOException {
		Path hostPath = rec.hostPath();
		Path sandboxPath = rec.sandboxPath();
		if (!Files.exists(hostPath, LinkOption.NOFOLLOW_LINKS)) {
			if (Files.isRegularFile(sandboxPath, LinkOption.NOFOLLOW_LINKS)) {
				Files.deleteIfExists(sandboxPath);
			}
			return;
		}
		if (Files.isRegularFile(hostPath, LinkOption.NOFOLLOW_LINKS)) {
			if (!Files.exists(sandboxPath, LinkOption.NOFOLLOW_LINKS) || isHostNewer(sandboxPath, hostPath)) {
				Files.createDirectories(sandboxPath.getParent());
				copyToSandboxNoFollow(hostPath, sandboxPath.getParent(), sandboxPath.getFileName());
			}
			return;
		}
		if (!Files.isDirectory(hostPath, LinkOption.NOFOLLOW_LINKS)) {
			return;
		}
		// Prune files/directories removed on the host (e.g. DeleteFile/MoveFile) so
		// stale sandbox copies are neither visible to commands nor resurrected on syncBack.
		if (Files.isDirectory(sandboxPath, LinkOption.NOFOLLOW_LINKS)) {
			Files.walkFileTree(sandboxPath, new SimpleFileVisitor<Path>() {
				@Override
				public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
					if (attrs.isSymbolicLink() || "__pycache__".equals(dir.getFileName().toString())) {
						return FileVisitResult.SKIP_SUBTREE;
					}
					return FileVisitResult.CONTINUE;
				}

				@Override
				public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
					if (attrs.isSymbolicLink() || !attrs.isRegularFile()) {
						return FileVisitResult.CONTINUE;
					}
					Path rel = sandboxPath.relativize(file);
					Path hostTarget = hostPath.resolve(rel).normalize();
					if (hostTarget.startsWith(hostPath) && !Files.exists(hostTarget, LinkOption.NOFOLLOW_LINKS)) {
						Files.deleteIfExists(file);
					}
					return FileVisitResult.CONTINUE;
				}

				@Override
				public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
					if (exc != null || dir.equals(sandboxPath)) {
						return FileVisitResult.CONTINUE;
					}
					Path rel = sandboxPath.relativize(dir);
					Path hostTarget = hostPath.resolve(rel).normalize();
					if (hostTarget.startsWith(hostPath) && !Files.exists(hostTarget, LinkOption.NOFOLLOW_LINKS)) {
						try {
							Files.deleteIfExists(dir);
						} catch (java.nio.file.DirectoryNotEmptyException ignored) {
							// Keep directory if it still holds skipped entries (e.g. __pycache__).
						}
					}
					return FileVisitResult.CONTINUE;
				}
			});
		}
		Files.walkFileTree(hostPath, new SimpleFileVisitor<Path>() {
			@Override
			public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
				if (attrs.isSymbolicLink() || "__pycache__".equals(dir.getFileName().toString())) {
					return FileVisitResult.SKIP_SUBTREE;
				}
				Path rel = hostPath.relativize(dir);
				if (rec.viewOnly() && !rel.toString().isEmpty() && SymlinkHelper.isLeftOutOfCopy(rel)) {
					return FileVisitResult.SKIP_SUBTREE;
				}
				if (!rel.toString().isEmpty() && !hasSymlinkComponent(sandboxPath, rel)) {
					Files.createDirectories(sandboxPath.resolve(rel));
				}
				return FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
				if (attrs.isSymbolicLink() || !attrs.isRegularFile()) {
					return FileVisitResult.CONTINUE;
				}
				Path rel = hostPath.relativize(file);
				Path dest = sandboxPath.resolve(rel).normalize();
				if (!dest.startsWith(sandboxPath)) {
					return FileVisitResult.CONTINUE;
				}
				if (!Files.exists(dest, LinkOption.NOFOLLOW_LINKS) || isHostNewer(dest, file)) {
					copyToSandboxNoFollow(file, sandboxPath, rel);
				}
				return FileVisitResult.CONTINUE;
			}
		});
	}

	/**
	 * Copies a regular file from inside the worker-writable {@code sandboxRoot} to {@code hostDest}
	 * without following symlinks at any path component. Uses {@link SecureDirectoryStream}
	 * ({@code openat} + {@code O_NOFOLLOW}) on POSIX filesystems to eliminate symlink TOCTOU races.
	 */
	static void copyFromSandboxNoFollow(Path sandboxRoot, Path rel, Path hostDest) throws IOException {
		if (Files.isSymbolicLink(hostDest)) {
			throw new IOException("Refusing to write back onto host symlink: " + hostDest);
		}
		try (DirectoryStream<Path> ds = Files.newDirectoryStream(sandboxRoot)) {
			if (ds instanceof SecureDirectoryStream<Path> rootSds) {
				copyFromSecureStream(rootSds, rel, hostDest);
				return;
			}
		}
		if (hasSymlinkComponent(sandboxRoot, rel)) {
			throw new IOException("Refusing to follow symlink in sandbox path: " + sandboxRoot.resolve(rel));
		}
		Files.copy(sandboxRoot.resolve(rel), hostDest, StandardCopyOption.REPLACE_EXISTING,
				StandardCopyOption.COPY_ATTRIBUTES);
	}

	private static void copyFromSecureStream(SecureDirectoryStream<Path> rootSds, Path rel, Path hostDest)
			throws IOException {
		SecureDirectoryStream<Path> current = rootSds;
		boolean closeCurrent = false;
		try {
			int count = rel.getNameCount();
			for (int i = 0; i < count - 1; i++) {
				SecureDirectoryStream<Path> next = current.newDirectoryStream(rel.getName(i),
						LinkOption.NOFOLLOW_LINKS);
				if (closeCurrent) {
					current.close();
				}
				current = next;
				closeCurrent = true;
			}
			Path leaf = rel.getName(count - 1);
			BasicFileAttributes attrs = current
					.getFileAttributeView(leaf, BasicFileAttributeView.class, LinkOption.NOFOLLOW_LINKS)
					.readAttributes();
			if (attrs.isSymbolicLink() || !attrs.isRegularFile()) {
				throw new IOException("Refusing to copy non-regular/symlink sandbox entry: " + rel);
			}
			try (SeekableByteChannel inCh = current.newByteChannel(leaf, READ_NOFOLLOW);
					InputStream in = Channels.newInputStream(inCh);
					OutputStream out = Files.newOutputStream(hostDest, StandardOpenOption.CREATE,
							StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
				in.transferTo(out);
			}
			Files.setLastModifiedTime(hostDest, attrs.lastModifiedTime());
		} finally {
			if (closeCurrent) {
				current.close();
			}
		}
	}

	/**
	 * Copies a regular file from {@code hostSrc} into {@code sandboxRoot.resolve(rel)} without
	 * following symlinks at any path component inside {@code sandboxRoot}, preventing a worker from
	 * redirecting host-to-sandbox refreshes onto arbitrary host directories.
	 */
	static void copyToSandboxNoFollow(Path hostSrc, Path sandboxRoot, Path rel) throws IOException {
		if (Files.isSymbolicLink(hostSrc) || !Files.isRegularFile(hostSrc, LinkOption.NOFOLLOW_LINKS)) {
			return;
		}
		FileTime hostMtime = Files.getLastModifiedTime(hostSrc, LinkOption.NOFOLLOW_LINKS);
		try (DirectoryStream<Path> ds = Files.newDirectoryStream(sandboxRoot)) {
			if (ds instanceof SecureDirectoryStream<Path> rootSds) {
				copyToSecureStream(hostSrc, hostMtime, rootSds, sandboxRoot, rel);
				return;
			}
		}
		if (hasSymlinkComponent(sandboxRoot, rel)) {
			throw new IOException("Refusing to write through symlink in sandbox path: " + sandboxRoot.resolve(rel));
		}
		Path dest = sandboxRoot.resolve(rel);
		Files.createDirectories(dest.getParent());
		Files.copy(hostSrc, dest, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
	}

	private static void copyToSecureStream(Path hostSrc, FileTime hostMtime, SecureDirectoryStream<Path> rootSds,
			Path sandboxRoot, Path rel) throws IOException {
		SecureDirectoryStream<Path> current = rootSds;
		Path currentPath = sandboxRoot;
		boolean closeCurrent = false;
		try {
			int count = rel.getNameCount();
			for (int i = 0; i < count - 1; i++) {
				Path seg = rel.getName(i);
				currentPath = currentPath.resolve(seg);
				SecureDirectoryStream<Path> next;
				try {
					next = current.newDirectoryStream(seg, LinkOption.NOFOLLOW_LINKS);
				} catch (NoSuchFileException missing) {
					Files.createDirectory(currentPath);
					next = current.newDirectoryStream(seg, LinkOption.NOFOLLOW_LINKS);
				}
				if (closeCurrent) {
					current.close();
				}
				current = next;
				closeCurrent = true;
			}
			Path leaf = rel.getName(count - 1);
			// If a worker replaced the leaf with a symlink, delete the symlink rather than following it.
			try {
				BasicFileAttributes existing = current
						.getFileAttributeView(leaf, BasicFileAttributeView.class, LinkOption.NOFOLLOW_LINKS)
						.readAttributes();
				if (existing.isSymbolicLink()) {
					current.deleteFile(leaf);
				}
			} catch (NoSuchFileException ignored) {
				// new file
			}
			try (SeekableByteChannel inCh = Files.newByteChannel(hostSrc, READ_NOFOLLOW);
					SeekableByteChannel outCh = current.newByteChannel(leaf, WRITE_NOFOLLOW)) {
				ByteBuffer buf = ByteBuffer.allocate(8192);
				while (inCh.read(buf) != -1) {
					buf.flip();
					while (buf.hasRemaining()) {
						outCh.write(buf);
					}
					buf.clear();
				}
			}
			current.getFileAttributeView(leaf, BasicFileAttributeView.class, LinkOption.NOFOLLOW_LINKS)
					.setTimes(hostMtime, null, null);
		} finally {
			if (closeCurrent) {
				current.close();
			}
		}
	}

	private static boolean hasSymlinkComponent(Path root, Path rel) {
		Path cur = root;
		for (Path part : rel) {
			cur = cur.resolve(part);
			if (Files.isSymbolicLink(cur)) {
				return true;
			}
		}
		return false;
	}

	private static void copyTree(Path source, Path target, boolean viewOnly) throws IOException {
		Files.createDirectories(target);
		Files.walkFileTree(source, new SimpleFileVisitor<Path>() {
			@Override
			public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
				if (attrs.isSymbolicLink()) {
					return FileVisitResult.SKIP_SUBTREE;
				}
				Path rel = source.relativize(dir);
				if (viewOnly && !rel.toString().isEmpty() && SymlinkHelper.isLeftOutOfCopy(rel)) {
					return FileVisitResult.SKIP_SUBTREE;
				}
				Files.createDirectories(target.resolve(rel));
				return FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
				if (attrs.isSymbolicLink() || !attrs.isRegularFile()) {
					return FileVisitResult.CONTINUE;
				}
				Path rel = source.relativize(file);
				Path dest = target.resolve(rel);
				Files.createDirectories(dest.getParent());
				Files.copy(file, dest, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
				return FileVisitResult.CONTINUE;
			}
		});
	}

	@Override
	public int fetchBack(String absPath) throws IOException {
		return syncBack(absPath);
	}

	@Override
	public synchronized String resolveSandboxPath(String hostAbsPath) {
		if (hostAbsPath == null || hostAbsPath.isBlank()) {
			return hostAbsPath;
		}
		Path resolved = workspace.resolveDeposited(hostAbsPath);
		if (resolved != null) {
			return resolved.toString();
		}
		// Handle paths that do not exist yet (e.g. an output file about to be created)
		// beneath an already-deposited root: pick the longest matching host ancestor.
		Path requested = Paths.get(hostAbsPath).toAbsolutePath().normalize();
		DepositRecord best = null;
		int bestLen = -1;
		for (DepositRecord rec : deposits.values()) {
			if (requested.startsWith(rec.hostPath())) {
				int len = rec.hostPath().toString().length();
				if (len > bestLen) {
					best = rec;
					bestLen = len;
				}
			}
		}
		if (best != null) {
			Path rel = best.hostPath().relativize(requested);
			return best.sandboxPath().resolve(rel).normalize().toString();
		}
		return hostAbsPath;
	}

	@Override
	public synchronized boolean close() {
		deposits.clear();
		return true;
	}
}
