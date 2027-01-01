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
package prerna.engine.impl.storage;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.StorageTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.util.Utility;

/**
 * Keeps files in a folder of the server, {@code PATH_PREFIX}, and reads and
 * writes them with {@link java.nio.file}. Only an administrator can create one,
 * since its folder is a path on the server.
 *
 * All storage paths are resolved against {@code PATH_PREFIX}, and a path that
 * leads out of it, also through a symbolic link, is refused.
 */
public class LocalFileSystemStorageEngine extends AbstractStorageEngine {

	private static final Logger classLogger = LogManager.getLogger(LocalFileSystemStorageEngine.class);

	public static final String PATH_PREFIX = "PATH_PREFIX";

	/**
	 * Another name for the same setting, read only when {@link #PATH_PREFIX} is not
	 * set.
	 */
	public static final String LEGACY_LOCAL_PATH_PREFIX = "LOCAL_PATH_PREFIX";

	protected String pathPrefix;
	protected Path pathPrefixRoot;

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);

		migrateLegacyProperty(smssProp, PATH_PREFIX, LEGACY_LOCAL_PATH_PREFIX);

		String configured = smssProp.getProperty(PATH_PREFIX);
		if (configured == null || configured.trim().isEmpty()) {
			throw new IllegalArgumentException("Must provide the " + PATH_PREFIX + " for the local file system");
		}

		configured = configured.replace("\\", "/").trim();
		while (configured.length() > 1 && configured.endsWith("/")) {
			configured = configured.substring(0, configured.length() - 1);
		}
		this.pathPrefix = configured;
		this.pathPrefixRoot = Paths.get(this.pathPrefix).toAbsolutePath().normalize();

		if (!Files.exists(this.pathPrefixRoot)) {
			Files.createDirectories(this.pathPrefixRoot);
		} else if (!Files.isDirectory(this.pathPrefixRoot)) {
			throw new IllegalArgumentException(PATH_PREFIX + " must point to a directory: " + this.pathPrefixRoot);
		}
	}

	@Override
	public StorageTypeEnum getStorageType() {
		return StorageTypeEnum.LOCAL_FILE_SYSTEM;
	}

	/**
	 * Resolve a caller-supplied storage path against the configured prefix and
	 * verify it does not escape the sandbox. A leading slash, a blank path and null
	 * all mean the storage folder itself.
	 *
	 * @param storagePath the path the caller gave, or null
	 * @return the full path below the storage folder, which may not exist
	 * @throws IllegalArgumentException if the path leads out of the storage folder,
	 *                                  also through a symbolic link
	 */
	protected Path resolveStoragePath(String storagePath) {
		String relative = storagePath == null ? "" : storagePath.replace("\\", "/").trim();
		while (relative.startsWith("/")) {
			relative = relative.substring(1);
		}
		Path resolved = this.pathPrefixRoot.resolve(relative).normalize();
		if (!resolved.equals(this.pathPrefixRoot)) {
			try {
				Utility.resolveWithin(this.pathPrefixRoot, relative);
			} catch (IllegalArgumentException e) {
				throw new IllegalArgumentException(
						"Storage path resolves outside of configured " + PATH_PREFIX + ": " + storagePath, e);
			}
		}
		// below the folder as it is configured, which the listed paths are relative to
		return resolved;
	}

	@Override
	public List<String> list(String path) throws Exception {
		List<String> result = new ArrayList<>();
		Path target = resolveStoragePath(path);
		if (!Files.exists(target)) {
			return result;
		}
		if (!Files.isDirectory(target)) {
			result.add(target.getFileName().toString());
			return result;
		}
		try (Stream<Path> children = Files.list(target)) {
			children.forEach(child -> {
				String name = child.getFileName().toString();
				if (Files.isDirectory(child)) {
					name = name + "/";
				}
				result.add(name);
			});
		}
		return result;
	}

	@Override
	public List<Map<String, Object>> listDetails(String path) throws Exception {
		List<Map<String, Object>> result = new ArrayList<>();
		Path target = resolveStoragePath(path);
		if (!Files.exists(target)) {
			return result;
		}
		if (!Files.isDirectory(target)) {
			result.add(toDetailMap(target));
			return result;
		}
		try (Stream<Path> children = Files.list(target)) {
			List<Path> sorted = new ArrayList<>();
			children.forEach(sorted::add);
			sorted.sort(Comparator.comparing(p -> p.getFileName().toString()));
			for (Path child : sorted) {
				result.add(toDetailMap(child));
			}
		}
		return result;
	}

	/**
	 * Describes one file or folder the way {@link #listDetails(String)} returns it:
	 * name, size (0 for a folder), mime type, modified time, whether it is a folder
	 * and its path below the storage folder.
	 *
	 * @param entry the file or folder
	 * @return its details. The mime type is null for a folder, and for a file whose
	 *         type is not known
	 * @throws IOException if the entry cannot be read
	 */
	private Map<String, Object> toDetailMap(Path entry) throws IOException {
		Map<String, Object> details = new HashMap<>();
		BasicFileAttributes attrs = Files.readAttributes(entry, BasicFileAttributes.class);
		boolean isDir = attrs.isDirectory();

		String relative = this.pathPrefixRoot.relativize(entry).toString().replace("\\", "/");

		details.put("Name", entry.getFileName().toString());
		details.put("Size", isDir ? 0L : attrs.size());
		String mime = null;
		if (!isDir) {
			try {
				mime = Files.probeContentType(entry);
			} catch (IOException e) {
				classLogger.debug("Unable to probe content type for {}", entry, e);
			}
		}
		details.put("MimeType", mime);
		details.put("ModTime", attrs.lastModifiedTime().toInstant().toString());
		details.put("IsDir", isDir);
		details.put("Path", relative);
		return details;
	}

	@Override
	public StorageSyncStatus syncLocalToStorage(String localPath, String storagePath, Map<String, Object> metadata)
			throws Exception {
		Path source = getLocalPath(localPath);
		Path destinationRoot = resolveStoragePath(storagePath);
		Files.createDirectories(destinationRoot);

		if (!Files.exists(source)) {
			throw new IOException("Local path does not exist: " + source);
		}
		Path destination = Files.isDirectory(source) ? destinationRoot
				: destinationRoot.resolve(source.getFileName().toString());
		mirror(source, destination);

		// mirror copies recursively without reporting names, and a failure throws, so
		// reaching this point is success
		return StorageSyncStatus.of(storagePath, null, null, null);
	}

	@Override
	public void syncStorageToLocal(String storagePath, String localPath) throws Exception {
		Path source = resolveStoragePath(storagePath);
		if (!Files.exists(source)) {
			throw new IOException("Storage path does not exist: " + storagePath);
		}
		Path destinationRoot = Paths.get(localPath).toAbsolutePath().normalize();
		Files.createDirectories(destinationRoot);
		Path destination = Files.isDirectory(source) ? destinationRoot
				: destinationRoot.resolve(source.getFileName().toString());
		mirror(source, destination);
	}

	/**
	 * {@inheritDoc}
	 *
	 * The first file that cannot be copied stops the sync with its own exception,
	 * so a sync that returns has copied every file.
	 */
	@Override
	public void syncStorageToLocalRequireAllFiles(String storagePath, String localPath) throws Exception {
		if (!Files.exists(resolveStoragePath(storagePath))) {
			Files.createDirectories(Paths.get(localPath));
			classLogger.debug("No files found to sync for: {}", storagePath);
			return;
		}
		syncStorageToLocal(storagePath, localPath);
	}

	/**
	 * Make destination an exact mirror of source. Files are copied when missing or
	 * when size / lastModifiedTime differ; files present in destination but absent
	 * from source are removed. A file takes the place of a folder of the same name
	 * and a folder that of a file. A symbolic link that leads out of the source is
	 * left out. When source is one file, only that file is copied and nothing is
	 * removed.
	 *
	 * @param source      the file or folder to copy
	 * @param destination the folder to fill, or where a single file goes
	 * @throws Exception if a file cannot be read, copied or removed
	 */
	private void mirror(Path source, Path destination) throws Exception {
		if (Files.isRegularFile(source)) {
			// When destination is an existing directory, the actual target file is
			// <destination>/<source-filename>. Use a new local so the parameter stays
			// effectively final - the lambdas below capture `destination` and require it.
			Path target = Files.isDirectory(destination) ? destination.resolve(source.getFileName().toString())
					: destination;
			Files.createDirectories(target.getParent());
			copyIfChanged(source, target);
			return;
		}

		Files.createDirectories(destination);

		// walkFileTree hands the visitor the attributes it already read, so nothing
		// has to be stat'ed again to know whether it is a directory or whether it
		// changed.
		//
		// Every relative path seen here is remembered so the pass below can decide
		// what is stale from memory instead of stat'ing the source again once per
		// destination entry.
		//
		// Directories are created as they are walked, so every parent exists before
		// any copy starts. The copies themselves are collected and run together
		// afterwards.
		Set<String> sourceRelatives = new HashSet<>();
		List<Callable<Void>> copies = new ArrayList<>();
		Files.walkFileTree(source, new SimpleFileVisitor<Path>() {
			@Override
			public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
				String relative = source.relativize(dir).toString();
				if (!relative.isEmpty()) {
					sourceRelatives.add(relative);
				}
				Path target = destination.resolve(relative);
				if (!Files.isDirectory(target)) {
					// a file can have the name of this folder
					Files.deleteIfExists(target);
				}
				Files.createDirectories(target);
				return FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
				if (Utility.isLinkOutOfFolder(source, file)) {
					return FileVisitResult.CONTINUE;
				}
				String relative = source.relativize(file).toString();
				sourceRelatives.add(relative);
				copies.add(() -> {
					Path target = destination.resolve(relative);
					if (Files.isDirectory(target, LinkOption.NOFOLLOW_LINKS)) {
						// a folder can have the name of this file
						deleteDirectory(target, false);
					}
					copyIfChanged(file, target, attrs);
					return null;
				});
				return FileVisitResult.CONTINUE;
			}
		});
		runTransfersInParallel(copies);

		List<Path> extras = new ArrayList<>();
		Files.walkFileTree(destination, new SimpleFileVisitor<Path>() {
			@Override
			public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
				if (!dir.equals(destination) && !sourceRelatives.contains(destination.relativize(dir).toString())) {
					extras.add(dir);
				}
				return FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
				if (!sourceRelatives.contains(destination.relativize(file).toString())) {
					extras.add(file);
				}
				return FileVisitResult.CONTINUE;
			}
		});
		// deepest first, so a directory is empty by the time it is removed
		extras.sort(Comparator.comparingInt(p -> -p.getNameCount()));
		for (Path extra : extras) {
			Files.deleteIfExists(extra);
		}
	}

	/**
	 * Copies one file unless the destination already matches it, reading the source
	 * attributes first.
	 */
	private void copyIfChanged(Path source, Path destination) throws IOException {
		copyIfChanged(source, destination, Files.readAttributes(source, BasicFileAttributes.class));
	}

	/**
	 * Copies one file unless the destination already matches it.
	 *
	 * The source attributes are passed in because the caller walking a tree already
	 * has them, so an unchanged file costs a single stat of the destination and
	 * nothing else.
	 *
	 * @param source      the file to copy
	 * @param destination where it goes
	 * @param sourceAttrs attributes of source, already read
	 * @throws IOException if the copy fails
	 */
	private void copyIfChanged(Path source, Path destination, BasicFileAttributes sourceAttrs) throws IOException {
		try {
			BasicFileAttributes destinationAttrs = Files.readAttributes(destination, BasicFileAttributes.class);
			if (sourceAttrs.size() == destinationAttrs.size()
					&& sourceAttrs.lastModifiedTime().equals(destinationAttrs.lastModifiedTime())) {
				return;
			}
		} catch (NoSuchFileException e) {
			// not there yet, so it needs writing and its parent may not exist either
			Path parent = destination.getParent();
			if (parent != null) {
				Files.createDirectories(parent);
			}
		}
		Files.copy(source, destination, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
	}

	@Override
	public String copyToStorage(String localFilePath, String storageFolderPath, Map<String, Object> metadata)
			throws Exception {
		Path source = getLocalPath(localFilePath);
		Path destinationFolder = resolveStoragePath(storageFolderPath);
		Files.createDirectories(destinationFolder);

		if (!Files.exists(source)) {
			throw new IOException("Local path does not exist: " + source);
		}
		Path destination = destinationFolder.resolve(source.getFileName().toString());
		if (Files.isDirectory(source)) {
			copyDirectory(source, destination);
		} else {
			Files.copy(source, destination, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
		}
		return null;
	}

	@Override
	public void copyToLocal(String storageFilePath, String localFolderPath, String versionId) throws Exception {
		if (versionId != null && !versionId.trim().isEmpty()) {
			throw new UnsupportedOperationException("Object versioning is not supported by the local file system");
		}

		Path source = resolveStoragePath(storageFilePath);
		if (!Files.exists(source)) {
			throw new IOException("Storage path does not exist: " + storageFilePath);
		}
		Path destinationFolder = Paths.get(localFolderPath).toAbsolutePath().normalize();
		Files.createDirectories(destinationFolder);
		Path destination = destinationFolder.resolve(source.getFileName().toString());
		if (Files.isDirectory(source)) {
			copyDirectory(source, destination);
		} else {
			Files.copy(source, destination, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
		}
	}

	/**
	 * {@inheritDoc}
	 *
	 * The first file that cannot be copied stops the copy with its own exception,
	 * so a copy that returns has copied every file.
	 */
	@Override
	public void copyToLocalRequireAllFiles(String storageFilePath, String localFolderPath) throws Exception {
		if (!Files.exists(resolveStoragePath(storageFilePath))) {
			Files.createDirectories(Paths.get(localFolderPath));
			classLogger.debug("No files found to copy for: {}", storageFilePath);
			return;
		}
		copyToLocal(storageFilePath, localFolderPath);
	}

	/**
	 * Copies a folder with everything in it. The folders are made first, and then
	 * the files are copied side by side. A symbolic link that leads out of the
	 * folder is left out.
	 *
	 * @param source      the folder to copy
	 * @param destination the folder to copy it to, which is made when it is missing
	 * @throws Exception when a folder cannot be made or a file cannot be copied
	 */
	private void copyDirectory(Path source, Path destination) throws Exception {
		Files.createDirectories(destination);
		// walkFileTree hands the visitor the attributes it already read, so nothing
		// has to be stat'ed again to know whether it is a directory. Directories are
		// made during the walk so every parent exists before the copies run
		List<Callable<Void>> copies = new ArrayList<>();
		Files.walkFileTree(source, new SimpleFileVisitor<Path>() {
			@Override
			public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
				Files.createDirectories(destination.resolve(source.relativize(dir).toString()));
				return FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
				if (Utility.isLinkOutOfFolder(source, file)) {
					return FileVisitResult.CONTINUE;
				}
				Path target = destination.resolve(source.relativize(file).toString());
				copies.add(() -> {
					Files.copy(file, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
					return null;
				});
				return FileVisitResult.CONTINUE;
			}
		});
		runTransfersInParallel(copies);
	}

	@Override
	public void deleteFromStorage(String storagePath) throws Exception {
		deleteFromStorage(storagePath, false);
	}

	@Override
	public void deleteFromStorage(String storagePath, boolean leaveFolderStructure) throws Exception {
		Path target = resolveStoragePath(storagePath);
		if (!Files.exists(target)) {
			return;
		}
		if (!Files.isDirectory(target)) {
			Files.deleteIfExists(target);
			return;
		}
		deleteDirectory(target, leaveFolderStructure);
	}

	@Override
	public void deleteFolderFromStorage(String storageFolderPath) throws Exception {
		Path target = resolveStoragePath(storageFolderPath);
		if (!Files.exists(target)) {
			return;
		}
		if (!Files.isDirectory(target)) {
			Files.deleteIfExists(target);
			return;
		}
		deleteDirectory(target, false);
	}

	/**
	 * Deletes a folder with everything in it. A symbolic link in it is removed
	 * without following it.
	 *
	 * @param root     the folder
	 * @param keepRoot true to empty the folder and keep the folder itself
	 * @throws IOException if something cannot be deleted
	 */
	private void deleteDirectory(Path root, boolean keepRoot) throws IOException {
		Files.walkFileTree(root, new SimpleFileVisitor<Path>() {
			@Override
			public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
				Files.deleteIfExists(file);
				return FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
				if (exc != null) {
					throw exc;
				}
				if (!(keepRoot && dir.equals(root))) {
					Files.deleteIfExists(dir);
				}
				return FileVisitResult.CONTINUE;
			}
		});
	}

	@Override
	public byte[] readBlobToMemory(String storagePath) throws Exception {
		Path target = resolveStoragePath(storagePath);
		if (!Files.exists(target) || Files.isDirectory(target)) {
			throw new IOException("Storage file does not exist: " + storagePath);
		}
		return Files.readAllBytes(target);
	}

	/**
	 * No-op. This engine is stateless - there are no connections, streams, or
	 * background processes to release.
	 */
	@Override
	public void close() {
		// nothing to do
	}

}
