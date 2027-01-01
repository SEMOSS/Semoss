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
import java.nio.file.DirectoryNotEmptyException;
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
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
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
 * Deposits granted host files and folders into the user's pre-granted
 * {@code rw/} (editor) or {@code ro/} (viewer) workspace directory so a running
 * {@code nono}-jailed worker sees them immediately without restarting. Supports
 * live revocation (by deleting the deposited copy) and symlink-safe write-back
 * of modified or newly created files from {@code rw/} back to the host.
 */
public final class NonoTransporter implements SandboxTransporter {

	private static final Logger classLogger = LogManager.getLogger(NonoTransporter.class);
	private static final Set<OpenOption> READ_NOFOLLOW = Set.of(StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
	private static final Set<OpenOption> WRITE_NOFOLLOW = Set.of(StandardOpenOption.CREATE,
			StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);

	/**
	 * One file or folder of the host that has a copy in the workspace.
	 *
	 * @param hostPath          where it is on the host
	 * @param sandboxPath       where its copy is in the workspace
	 * @param viewOnly          true when the copy is in {@code ro/}, for a user who
	 *                          may only view it
	 * @param depositedAtMillis when the copy was made, in milliseconds since the
	 *                          epoch
	 */
	public record DepositRecord(Path hostPath, Path sandboxPath, boolean viewOnly, long depositedAtMillis) {
	}

	private final NonoWorkspace workspace;
	private final Map<String, DepositRecord> deposits = new LinkedHashMap<>();

	/**
	 * The files and folders of the sandbox that the host has had too. Only these
	 * are removed when the host no longer has them, so a file the worker made that
	 * is not copied back yet stays.
	 */
	private final Set<Path> sharedWithHost = new HashSet<>();

	private volatile java.util.function.Consumer<String> projectListener;

	/**
	 * Creates a transporter with no deposits yet.
	 *
	 * @param workspace the user's workspace the copies go into
	 * @throws NullPointerException when the workspace is null
	 */
	public NonoTransporter(NonoWorkspace workspace) {
		this.workspace = Objects.requireNonNull(workspace, "workspace");
	}

	/**
	 * Sets what runs when a project is placed in this sandbox. Used by the
	 * standalone secret proxy to pick up a project's {@code SANDBOX_SECRETS} that
	 * was loaded after the worker started.
	 *
	 * @param listener takes the id of the project, or null to run nothing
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

	/**
	 * The user's workspace the copies go into.
	 *
	 * @return the workspace
	 */
	public NonoWorkspace workspace() {
		return workspace;
	}

	/**
	 * What has a copy in the workspace, in the order it was granted.
	 *
	 * @return a read-only copy of the records, by absolute host path with forward
	 *         slashes
	 */
	public synchronized Map<String, DepositRecord> deposits() {
		return Collections.unmodifiableMap(new LinkedHashMap<>(deposits));
	}

	@Override
	public boolean transport(String absPath) {
		return transport(absPath, false);
	}

	/**
	 * Copies a file or folder of the host into {@code rw/}, or into {@code ro/}
	 * when the user may only view it. A path that has a copy with the same access
	 * already is left as it is; {@link #refreshFromHost()} brings such a copy up to
	 * date. A change of access deletes the copy on the other side.
	 */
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
		if (isBehindLink(target)) {
			return false;
		}

		DepositRecord existing = deposits.get(key);
		if (existing != null && existing.viewOnly() == viewOnly && Files.exists(target)) {
			// Idempotent fast path: already deposited with the same access level.
			return true;
		}

		try {
			// When the access changed between viewer and editor, the copy for the other
			// access goes away
			if (Files.exists(opposite) && !isBehindLink(opposite)) {
				FileUtils.deleteQuietly(opposite.toFile());
				sharedWithHost.removeIf(path -> path.startsWith(opposite));
			}
			if (Files.isDirectory(source)) {
				copyTree(source, target, viewOnly);
			} else {
				Files.createDirectories(target.getParent());
				Files.copy(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
				sharedWithHost.add(target);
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
	 * Withdraws a grant by deleting its deposited copy from {@code rw/} and
	 * {@code ro/}.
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
			if (Files.exists(dest, LinkOption.NOFOLLOW_LINKS) && !isBehindLink(dest)) {
				FileUtils.deleteQuietly(dest.toFile());
				removed = true;
			}
			sharedWithHost.removeIf(path -> path.startsWith(dest));
		}
		return removed;
	}

	/**
	 * Copies modified or newly created regular files from a read-write deposited
	 * directory back to its host origin. Symbolic links inside the sandbox are
	 * skipped, so write-back stays inside the folder that was granted. A file of a
	 * folder that cannot be copied is logged, and the others are still written
	 * back.
	 *
	 * @param absPath host path that was granted; null, blank, view only or never
	 *                granted writes nothing
	 * @return number of files written back to the host
	 * @throws IOException when the granted path is a single file that cannot be
	 *                     read or written, or the listing of a folder breaks off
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
	 * @throws IOException when {@link #syncBack(String)} fails for a deposit, which
	 *                     leaves the deposits after it as they are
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

	/**
	 * Copies what the worker changed back to the host. A file goes back when it is
	 * newer than the one of the host or the host has none, and a file the host
	 * changed later goes the other way. Links are never followed. A file of a
	 * folder that cannot be copied is logged, and the walk goes on with the next
	 * one.
	 *
	 * @param rec the file or folder, with its place in the sandbox and on the host
	 * @return how many files were copied to the host
	 * @throws IOException when the deposit is a single file that cannot be read or
	 *                     written, or the listing of a folder breaks off
	 */
	private int syncRecordBack(DepositRecord rec) throws IOException {
		Path sandboxPath = rec.sandboxPath();
		Path hostPath = rec.hostPath();
		if (!Files.exists(sandboxPath, LinkOption.NOFOLLOW_LINKS) || isBehindLink(sandboxPath)) {
			return 0;
		}
		// every copy starts at the root the worker cannot replace, so each folder on
		// the way is opened without following a link
		Path root = rootOf(sandboxPath);
		if (Files.isRegularFile(sandboxPath, LinkOption.NOFOLLOW_LINKS)) {
			if (shouldWriteBack(sandboxPath, hostPath, rec.depositedAtMillis())) {
				Files.createDirectories(hostPath.getParent());
				copyFromSandboxNoFollow(root, root.relativize(sandboxPath), hostPath);
				sharedWithHost.add(sandboxPath);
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
			public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
				if (attrs.isSymbolicLink() || !attrs.isRegularFile()) {
					return FileVisitResult.CONTINUE;
				}
				Path rel = sandboxPath.relativize(file);
				Path dest = hostPath.resolve(rel).normalize();
				if (!dest.startsWith(hostPath)) {
					return FileVisitResult.CONTINUE;
				}
				try {
					if (shouldWriteBack(file, dest, rec.depositedAtMillis())) {
						Files.createDirectories(dest.getParent());
						copyFromSandboxNoFollow(root, root.relativize(file), dest);
						sharedWithHost.add(file);
						count[0]++;
					} else if (isHostNewer(file, dest)) {
						// Host file was updated more recently (e.g. WriteFile/EditFile/PublishProject);
						// keep the sandbox copy in sync instead of clobbering the host.
						copyToSandboxNoFollow(dest, root, root.relativize(file));
					}
				} catch (IOException e) {
					classLogger.warn("Could not sync {} of the nono sandbox with {}", file, dest, e);
				}
				return FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult visitFileFailed(Path file, IOException e) {
				classLogger.warn("Could not read {} of the nono sandbox", file, e);
				return FileVisitResult.CONTINUE;
			}
		});
		return count[0];
	}

	/**
	 * Checks whether the file of the sandbox is copied over the one of the host,
	 * which is when the host has none or an older one. With equal times it is
	 * copied when its size differs and it was written after the deposit was made. A
	 * link on the host is never written through.
	 *
	 * @param sandboxFile       the file in the sandbox
	 * @param hostFile          the file on the host
	 * @param depositedAtMillis when the deposit the file belongs to was made
	 * @return whether to copy it
	 * @throws IOException when the times cannot be read
	 */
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
		// Equal mtime: only write back if the sandbox file was modified at/after
		// deposit and differs in size
		return sMtime >= depositedAtMillis && Files.size(sandboxFile) != Files.size(hostFile);
	}

	/**
	 * Checks whether the host has a regular file with a later time than the one in
	 * the sandbox. A link on the host does not count.
	 */
	private static boolean isHostNewer(Path sandboxFile, Path hostFile) throws IOException {
		if (!Files.exists(hostFile, LinkOption.NOFOLLOW_LINKS) || Files.isSymbolicLink(hostFile)
				|| !Files.isRegularFile(hostFile)) {
			return false;
		}
		return Files.getLastModifiedTime(hostFile).toMillis() > Files.getLastModifiedTime(sandboxFile).toMillis();
	}

	/**
	 * Copies what changed on the host into every deposit. A file that cannot be
	 * refreshed is logged, and the others still go on.
	 */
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

	/**
	 * Copies what changed on the host since the last copy into the sandbox, and
	 * removes what the host no longer has. Links are never followed. A user who can only view the project does not get the
	 * folders that {@link SymlinkHelper#isLeftOutOfCopy(Path)} names. A file or
	 * folder that cannot be copied is logged, and the walk goes on with the next
	 * one.
	 *
	 * @param rec the file or folder, with its place in the sandbox and on the host
	 * @throws IOException when the deposit is a single file that cannot be read or
	 *                     written, or the listing of a folder breaks off
	 */
	private void refreshRecordFromHost(DepositRecord rec) throws IOException {
		Path hostPath = rec.hostPath();
		Path sandboxPath = rec.sandboxPath();
		if (isBehindLink(sandboxPath)) {
			return;
		}
		// every copy starts at the root the worker cannot replace, so each folder on
		// the way is opened without following a link
		Path root = rootOf(sandboxPath);
		if (!Files.exists(hostPath, LinkOption.NOFOLLOW_LINKS)) {
			// a single file goes away with the one of the host; a folder stays
			if (Files.isRegularFile(sandboxPath, LinkOption.NOFOLLOW_LINKS)) {
				removeWhatHostDeleted(rec, root);
			}
			return;
		}
		// a record is one file, or a folder with everything in it
		if (Files.isRegularFile(hostPath, LinkOption.NOFOLLOW_LINKS)) {
			if (!Files.exists(sandboxPath, LinkOption.NOFOLLOW_LINKS) || isHostNewer(sandboxPath, hostPath)) {
				copyToSandboxNoFollow(hostPath, root, root.relativize(sandboxPath));
			}
			sharedWithHost.add(sandboxPath);
			return;
		}
		if (!Files.isDirectory(hostPath, LinkOption.NOFOLLOW_LINKS)) {
			return;
		}
		// before the copy, so that a deleted or moved file is neither seen by the next
		// command nor written back to the host
		removeWhatHostDeleted(rec, root);
		Files.walkFileTree(hostPath, new SimpleFileVisitor<Path>() {
			@Override
			public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
				if (attrs.isSymbolicLink() || "__pycache__".equals(dir.getFileName().toString())) {
					return FileVisitResult.SKIP_SUBTREE;
				}
				Path rel = hostPath.relativize(dir);
				// folders that a view only user does not get stay out with everything in them
				if (rec.viewOnly() && !rel.toString().isEmpty() && SymlinkHelper.isLeftOutOfCopy(rel)) {
					return FileVisitResult.SKIP_SUBTREE;
				}
				if (rel.toString().isEmpty()) {
					return FileVisitResult.CONTINUE;
				}
				Path copy = sandboxPath.resolve(rel);
				if (isBehindLink(copy)) {
					return FileVisitResult.SKIP_SUBTREE;
				}
				try {
					// an empty folder is made too
					Files.createDirectories(copy);
					sharedWithHost.add(copy);
					return FileVisitResult.CONTINUE;
				} catch (IOException e) {
					classLogger.warn("Could not create the folder {} in the nono sandbox", copy, e);
					return FileVisitResult.SKIP_SUBTREE;
				}
			}

			@Override
			public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
				if (attrs.isSymbolicLink() || !attrs.isRegularFile()) {
					return FileVisitResult.CONTINUE;
				}
				Path rel = hostPath.relativize(file);
				Path dest = sandboxPath.resolve(rel).normalize();
				if (!dest.startsWith(sandboxPath)) {
					return FileVisitResult.CONTINUE;
				}
				try {
					// a file the worker changed later keeps its content
					if (!Files.exists(dest, LinkOption.NOFOLLOW_LINKS) || isHostNewer(dest, file)) {
						copyToSandboxNoFollow(file, root, root.relativize(dest));
					}
					sharedWithHost.add(dest);
				} catch (IOException e) {
					classLogger.warn("Could not refresh {} in the nono sandbox from {}", dest, file, e);
				}
				return FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult visitFileFailed(Path file, IOException e) {
				classLogger.warn("Could not read {} to copy it into the nono sandbox", file, e);
				return FileVisitResult.CONTINUE;
			}
		});
	}

	/**
	 * Removes the files and folders of a deposit that the host has had and no
	 * longer has, such as after DeleteFile or MoveFile. A folder that still holds
	 * something stays. What cannot be removed is logged and tried again next time.
	 *
	 * @param rec  the file or folder, with its place in the sandbox and on the host
	 * @param root the folder of the workspace the deposit is in
	 */
	private void removeWhatHostDeleted(DepositRecord rec, Path root) {
		// the content of a folder comes before the folder
		List<Path> deleted = sharedWithHost.stream().filter(path -> path.startsWith(rec.sandboxPath())).filter(
				path -> Files.notExists(rec.hostPath().resolve(rec.sandboxPath().relativize(path)).normalize(),
						LinkOption.NOFOLLOW_LINKS))
				.sorted(Comparator.comparingInt(Path::getNameCount).reversed()).toList();
		for (Path path : deleted) {
			try {
				deleteFromSandboxNoFollow(root, root.relativize(path));
				sharedWithHost.remove(path);
			} catch (DirectoryNotEmptyException e) {
				// the worker has files of its own in it
				sharedWithHost.remove(path);
			} catch (IOException e) {
				classLogger.warn("Could not remove {} from the nono sandbox, which the host no longer has", path, e);
			}
		}
	}

	/**
	 * Deletes a regular file or an empty folder below {@code sandboxRoot} without
	 * following symlinks at any path component, so nothing outside the workspace is
	 * deleted. Does nothing when it is gone already or the worker put something
	 * else in its place.
	 *
	 * @param sandboxRoot the folder of the workspace the file is below
	 * @param rel         the place of the file or folder below that folder
	 * @throws DirectoryNotEmptyException when the folder still holds something
	 * @throws IOException                when a folder on the way is a symlink, or
	 *                                    it cannot be deleted
	 */
	static void deleteFromSandboxNoFollow(Path sandboxRoot, Path rel) throws IOException {
		try (DirectoryStream<Path> ds = Files.newDirectoryStream(sandboxRoot)) {
			if (ds instanceof SecureDirectoryStream<Path> rootSds) {
				deleteFromSecureStream(rootSds, rel);
				return;
			}
		}
		if (hasSymlinkComponent(sandboxRoot, rel)) {
			throw new IOException("Refusing to follow symlink in sandbox path: " + sandboxRoot.resolve(rel));
		}
		Files.deleteIfExists(sandboxRoot.resolve(rel));
	}

	/**
	 * Deletes a file or an empty folder through open folders, each opened without
	 * following a link.
	 *
	 * @param folder the open folder, which the caller closes
	 * @param rel    the place of the file or folder below it
	 */
	private static void deleteFromSecureStream(SecureDirectoryStream<Path> folder, Path rel) throws IOException {
		Path name = rel.getName(0);
		try {
			if (rel.getNameCount() > 1) {
				try (SecureDirectoryStream<Path> next = folder.newDirectoryStream(name, LinkOption.NOFOLLOW_LINKS)) {
					deleteFromSecureStream(next, rel.subpath(1, rel.getNameCount()));
				}
				return;
			}
			BasicFileAttributes attrs = folder
					.getFileAttributeView(name, BasicFileAttributeView.class, LinkOption.NOFOLLOW_LINKS)
					.readAttributes();
			if (attrs.isDirectory()) {
				folder.deleteDirectory(name);
			} else if (attrs.isRegularFile()) {
				folder.deleteFile(name);
			}
		} catch (NoSuchFileException ignored) {
			// gone already
		}
	}

	/**
	 * Copies a regular file from inside the worker-writable {@code sandboxRoot} to
	 * {@code hostDest} without following symlinks at any path component. Uses
	 * {@link SecureDirectoryStream} ({@code openat} + {@code O_NOFOLLOW}) on POSIX
	 * filesystems, so each folder is opened and checked in one step. The copy gets
	 * the time of the original.
	 *
	 * @param sandboxRoot the folder of the workspace the file is below
	 * @param rel         the place of the file below that folder
	 * @param hostDest    the file to write on the host, whose folder exists
	 * @throws IOException when a folder on the way or the file itself is a symlink,
	 *                     {@code hostDest} is one, or the copy fails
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

	/**
	 * Copies a file of the sandbox to the host and gives it the same time. Every
	 * folder on the way is opened from the one above it without following a link.
	 *
	 * @param rootSds  the open root of the sandbox folder, which the caller closes
	 * @param rel      the place of the file below the root
	 * @param hostDest the file to write on the host
	 * @throws IOException when the file cannot be copied, is not a regular file, or
	 *                     a folder on the way is a link
	 */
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
	 * Copies a regular file from {@code hostSrc} into
	 * {@code sandboxRoot.resolve(rel)} without following symlinks at any path
	 * component inside {@code sandboxRoot}, so the copy always lands in the
	 * workspace. Missing folders are created, a file or symlink in place of the
	 * copy is replaced, and the copy gets the time and the permissions of the
	 * original. Does nothing when {@code hostSrc} is a symlink or no regular file.
	 *
	 * @param hostSrc     the file on the host
	 * @param sandboxRoot the folder of the workspace to copy below
	 * @param rel         the place of the copy below that folder
	 * @throws IOException when a folder on the way is a symlink or the copy fails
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
		Path dest = sandboxRoot.resolve(rel);
		// the copy replaces a symlink in its own place, so only the folders are checked
		if (hasSymlinkComponent(sandboxRoot, sandboxRoot.relativize(dest.getParent()))) {
			throw new IOException("Refusing to write through symlink in sandbox path: " + dest);
		}
		Files.createDirectories(dest.getParent());
		Files.copy(hostSrc, dest, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
	}

	/**
	 * Copies a file of the host into the sandbox and gives it the same time. Every
	 * folder on the way is opened from the one above it without following a link,
	 * so the copy stays in the workspace also while the worker runs.
	 *
	 * @param hostSrc     the file on the host
	 * @param hostMtime   the time to give the copy
	 * @param rootSds     the open root of the sandbox folder
	 * @param sandboxRoot the path of that root
	 * @param rel         the place of the copy below the root
	 * @throws IOException when the file cannot be copied, or a folder on the way is
	 *                     a link
	 */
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
			Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(hostSrc, LinkOption.NOFOLLOW_LINKS);
			try (SeekableByteChannel inCh = Files.newByteChannel(hostSrc, READ_NOFOLLOW);
					SeekableByteChannel outCh = openNewFile(current, leaf, permissions)) {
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

	/**
	 * Creates a file in a folder of the sandbox and opens it for writing. A file or
	 * link of that name is deleted first, so a link is never followed and a
	 * read-only file can be replaced.
	 *
	 * @param folder      the open folder, which the caller closes
	 * @param name        the name of the file in that folder
	 * @param permissions the permissions the file gets, so that a script stays
	 *                    executable
	 * @return the channel to write to, which the caller closes
	 * @throws IOException when the file cannot be created, or a folder has its name
	 */
	private static SeekableByteChannel openNewFile(SecureDirectoryStream<Path> folder, Path name,
			Set<PosixFilePermission> permissions) throws IOException {
		try {
			BasicFileAttributes existing = folder
					.getFileAttributeView(name, BasicFileAttributeView.class, LinkOption.NOFOLLOW_LINKS)
					.readAttributes();
			if (!existing.isDirectory()) {
				folder.deleteFile(name);
			}
		} catch (NoSuchFileException ignored) {
			// new file
		}
		return folder.newByteChannel(name, WRITE_NOFOLLOW, PosixFilePermissions.asFileAttribute(permissions));
	}

	/**
	 * The folder of the workspace a deposited copy is in, which the worker cannot
	 * replace.
	 */
	private Path rootOf(Path sandboxPath) {
		return sandboxPath.startsWith(workspace.roRoot()) ? workspace.roRoot() : workspace.rwRoot();
	}

	/**
	 * Checks whether a deposited copy, or a folder on the way to it, is a symbolic
	 * link, which is logged. Such a copy is left alone in both directions.
	 */
	private boolean isBehindLink(Path sandboxPath) {
		Path root = rootOf(sandboxPath);
		if (!hasSymlinkComponent(root, root.relativize(sandboxPath))) {
			return false;
		}
		classLogger.warn("Left out {} of the nono sandbox, since the worker put a link on the way to it", sandboxPath);
		return true;
	}

	/**
	 * Checks whether any folder on the way from the root to a path below it, or the
	 * path itself, is a symbolic link. The root is not checked.
	 */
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

	/**
	 * Copies a folder with everything in it and keeps the times of the files.
	 * Symbolic links in the source are left out, and a file the target has already
	 * is replaced. A folder whose place in the target is taken by a symbolic link
	 * is left out, so the copy always lands in the workspace.
	 *
	 * @param source   the folder on the host
	 * @param target   where the copy goes, created when missing
	 * @param viewOnly true to leave out the folders
	 *                 {@link SymlinkHelper#isLeftOutOfCopy(Path)} names
	 * @throws IOException when a file cannot be read or written
	 */
	private void copyTree(Path source, Path target, boolean viewOnly) throws IOException {
		Path root = rootOf(target);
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
				Path copy = target.resolve(rel);
				if (isBehindLink(copy)) {
					return FileVisitResult.SKIP_SUBTREE;
				}
				Files.createDirectories(copy);
				sharedWithHost.add(copy);
				return FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
				if (attrs.isSymbolicLink() || !attrs.isRegularFile()) {
					return FileVisitResult.CONTINUE;
				}
				Path dest = target.resolve(source.relativize(file));
				copyToSandboxNoFollow(file, root, root.relativize(dest));
				sharedWithHost.add(dest);
				return FileVisitResult.CONTINUE;
			}
		});
	}

	@Override
	public int fetchBack(String absPath) throws IOException {
		return syncBack(absPath);
	}

	@Override
	public synchronized boolean fetchFile(String absPath) throws IOException {
		if (absPath == null || absPath.isBlank()) {
			return false;
		}
		Path host = Paths.get(absPath).toAbsolutePath().normalize();
		Path copy = Paths.get(resolveSandboxPath(host.toString()));
		if (copy.equals(host) || !Files.isRegularFile(copy, LinkOption.NOFOLLOW_LINKS) || isBehindLink(copy)) {
			return false;
		}
		if (Files.isRegularFile(host)
				&& Files.getLastModifiedTime(host).compareTo(Files.getLastModifiedTime(copy)) >= 0) {
			return false;
		}
		Files.createDirectories(host.getParent());
		Path root = rootOf(copy);
		copyFromSandboxNoFollow(root, root.relativize(copy), host);
		sharedWithHost.add(copy);
		return true;
	}

	/**
	 * Maps a host path to its copy in the workspace. A path without a copy yet,
	 * such as an output file, is placed below the closest folder that has one.
	 *
	 * @return the path in the workspace, or the host path itself when neither it
	 *         nor a folder above it has a copy
	 */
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

	/** Forgets the deposits. The copies stay in the workspace folder. */
	@Override
	public synchronized boolean close() {
		deposits.clear();
		sharedWithHost.clear();
		return true;
	}
}
