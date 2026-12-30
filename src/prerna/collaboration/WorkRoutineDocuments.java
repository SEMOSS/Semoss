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
package prerna.collaboration;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.jgit.api.Git;
import org.javatuples.Pair;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.UserAssetUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.impl.SmssUtilities;
import prerna.project.api.IProject;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.ProjectSyncUtility;
import prerna.util.git.GitRepoUtils;
import prerna.io.connector.mail.AttachmentText;

/**
 * The owner's reference documents for one of their routines: a folder in their user assets at
 * collaboration/routines/{routineId}. Routines shows it in the user-assets file explorer, where the owner uploads,
 * edits, renames and deletes with the user asset reactors; before a run's agent step starts, the automation copies
 * the folder's files into the run room's documents folder, so a run reads a copy and never the originals. An email
 * file arrives as its text, since neither the models nor the document reader take .eml or .msg.
 */
public final class WorkRoutineDocuments {
	private static final Logger classLogger = LogManager.getLogger(WorkRoutineDocuments.class);

	// under the owner's user assets
	static final String ROOT = "collaboration/routines";
	/** The folder in the routine room the documents are copied to. */
	public static final String FOLDER = "documents";

	private WorkRoutineDocuments() { }

	/** Makes sure the routine's folder exists; its path in the owner's user assets, and the documents in it. */
	public static Map<String, Object> open(User user, String routineId) throws IOException {
		requireRoutine(user, routineId);
		Path folder = folder(user, routineId);
		Files.createDirectories(folder);
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("path", "/" + ROOT + "/" + folder.getFileName());
		result.put("documents", list(folder));
		return result;
	}

	/** Removes a deleted routine's documents; best effort, the routine itself is already gone. */
	public static void deleteAll(User user, String routineId) {
		try {
			Path folder = folder(user, routineId);
			if (!Files.isDirectory(folder, LinkOption.NOFOLLOW_LINKS)) {
				return;
			}
			try (Stream<Path> listed = Files.list(folder)) {
				for (Path file : listed.toList()) {
					Files.deleteIfExists(file);
				}
			}
			Files.deleteIfExists(folder);
			commit(user, "remove: routine documents " + folder.getFileName());
		} catch (IOException | RuntimeException e) {
			classLogger.warn("Could not remove the documents of routine {}", routineId, e);
		}
	}

	/** Copies the documents into the room's documents folder, an email file as its text; the names copied, sorted. */
	public static List<String> copyInto(User user, String routineId, String roomFolder) throws IOException {
		requireRoutine(user, routineId);
		return copyInto(folder(user, routineId), Path.of(roomFolder, FOLDER));
	}

	// the expense review's guideline folder has a fixed id; any other id must be one of the owner's own routines
	private static void requireRoutine(User user, String routineId) {
		if (!WorkExpenseRoutine.DOCUMENTS_ID.equals(routineId == null ? null : routineId.trim())) {
			WorkCustomRoutine.requireStored(user, routineId);
		}
	}

	/** The document names as a run sees them, sorted, for the routine's command. */
	public static List<String> names(User user, String routineId) {
		try {
			List<String> names = new ArrayList<>();
			for (Path file : files(folder(user, routineId))) {
				names.add(copyName(file.getFileName().toString()));
			}
			return names;
		} catch (IOException e) {
			throw new IllegalStateException("Could not read the routine's reference documents", e);
		}
	}

	/** The documents' own file names, sorted, as the owner sees them in Routines. */
	static List<String> fileNames(User user, String routineId) {
		try {
			List<String> names = new ArrayList<>();
			for (Path file : files(folder(user, routineId))) {
				names.add(file.getFileName().toString());
			}
			return names;
		} catch (IOException e) {
			throw new IllegalStateException("Could not read the routine's reference documents", e);
		}
	}

	/**
	 * Copies a shared routine's documents into the routine a person just made from it (WorkRoutineShare), as the
	 * files they are; the names copied, sorted. The sharer's files are only read, and their file space is never
	 * loaded for it: on a cluster that mirrors all of it from storage without a lock, which can delete a file they
	 * are saving on this server. So a cluster reads the one folder from storage into a temporary folder instead.
	 */
	static List<String> copyShared(Pair<String, String> owner, String routineId, User recipient, String newRoutineId)
			throws IOException {
		String sharedId = UUID.fromString(String.valueOf(routineId).trim()).toString();
		// looked up from the sharer's id and login type; only the session user's own is ever loaded
		AccessToken sharer = new AccessToken();
		sharer.setProvider(AuthProvider.getProviderFromString(owner.getValue1()));
		sharer.setId(owner.getValue0());
		String sharerProjectId = UserAssetUtils.getUserAssetProject(sharer);
		if (sharerProjectId == null) {
			return List.of();
		}
		// the routine's folder inside a person's file space, the same on disk and in storage
		String inFileSpace = Constants.APP_ROOT_FOLDER + "/" + Constants.VERSION_FOLDER + "/" + Constants.ASSETS_FOLDER
				+ "/" + ROOT + "/" + sharedId;
		Path temporary = null;
		try {
			Path source;
			if (ClusterUtil.IS_CLUSTER) {
				temporary = Files.createTempDirectory("routine-share-");
				ClusterUtil.pullUserAssetFolder(sharerProjectId, inFileSpace, temporary.toString());
				source = temporary;
			} else {
				// built by hand: the AssetUtility getters create the folder and a git repository when it is missing
				source = Path.of(EngineUtility.getUserFolder(),
						SmssUtilities.getUniqueName(UserAssetUtils.ASSET_APP_NAME, sharerProjectId), inFileSpace);
			}
			if (files(source).isEmpty()) {
				return List.of();
			}
			Path target = folder(recipient, newRoutineId);
			// one lock across the copy, the commit and the upload, so no load of the person's own file space lands
			// between them
			ReentrantLock lock = ProjectSyncUtility.getProjectLock(assetProject(recipient).getProjectId());
			lock.lock();
			try {
				List<String> names = copyFiles(source, target);
				commit(recipient, "add: shared routine documents " + target.getFileName(),
						Constants.ASSETS_FOLDER + "/" + ROOT + "/" + target.getFileName());
				return names;
			} finally {
				lock.unlock();
			}
		} finally {
			if (temporary != null) {
				FileUtils.deleteQuietly(temporary.toFile());
			}
		}
	}

	// as they are, where a run's copy turns an email file into its text; the names copied, sorted
	static List<String> copyFiles(Path folder, Path target) throws IOException {
		List<String> names = new ArrayList<>();
		List<Path> files = files(folder);
		if (files.isEmpty()) {
			return names;
		}
		Files.createDirectories(target);
		for (Path file : files) {
			String fileName = file.getFileName().toString();
			Files.copy(file, target.resolve(fileName), StandardCopyOption.REPLACE_EXISTING);
			names.add(fileName);
		}
		return names;
	}

	static List<Map<String, Object>> list(Path folder) throws IOException {
		List<Map<String, Object>> documents = new ArrayList<>();
		for (Path file : files(folder)) {
			Map<String, Object> document = new LinkedHashMap<>();
			document.put("name", file.getFileName().toString());
			document.put("size", Files.size(file));
			document.put("updatedAt", Files.getLastModifiedTime(file).toInstant().toString());
			documents.add(document);
		}
		return documents;
	}

	static List<String> copyInto(Path folder, Path target) throws IOException {
		List<String> names = new ArrayList<>();
		List<Path> files = files(folder);
		if (files.isEmpty()) {
			return names;
		}
		Files.createDirectories(target);
		for (Path file : files) {
			String fileName = file.getFileName().toString();
			Path copy = target.resolve(copyName(fileName));
			if (copy.getFileName().toString().equals(fileName) || !copyAsText(file, copy)) {
				Files.copy(file, copy, StandardCopyOption.REPLACE_EXISTING);
			}
			names.add(copy.getFileName().toString());
		}
		return names;
	}

	// an email file is read as "<name>.txt", the way Brain reads a mail attachment
	private static String copyName(String fileName) {
		String lower = fileName.toLowerCase(Locale.ROOT);
		return lower.endsWith(".eml") || lower.endsWith(".msg") ? fileName + ".txt" : fileName;
	}

	// false when it cannot be read as an email; the caller then copies it as it is, under the same name
	private static boolean copyAsText(Path file, Path copy) {
		try {
			Files.writeString(copy, AttachmentText.extract(file, file.getFileName().toString(), "",
					AttachmentText.MAX_CHARS).text());
			return true;
		} catch (Exception e) {
			classLogger.warn("Could not read {} as an email; copying it as it is", file.getFileName(), e);
			return false;
		}
	}

	// regular, visible files, sorted by name; none for a missing folder. Subfolders the owner makes are not copied.
	private static List<Path> files(Path folder) throws IOException {
		if (!Files.isDirectory(folder, LinkOption.NOFOLLOW_LINKS)) {
			return List.of();
		}
		try (Stream<Path> listed = Files.list(folder)) {
			return listed.filter(p -> Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS))
					.filter(p -> !p.getFileName().toString().startsWith(".")).sorted().toList();
		}
	}

	// routine ids are UUIDs, so the folder name can never leave ROOT
	static Path folder(User user, String routineId) {
		IProject project = assetProject(user);
		return Path.of(AssetUtility.getUserAssetFolder(project.getProjectName(), project.getProjectId()), ROOT,
				UUID.fromString(String.valueOf(routineId).trim()).toString());
	}

	private static IProject assetProject(User user) {
		IProject project = user.getAssetProject();
		if (project == null) {
			throw new IllegalArgumentException("Unable to find user asset app");
		}
		return project;
	}

	// the user asset folder is a git repository synced to the cluster; record the removal like DeleteUserAssets does
	private static void commit(User user, String message) {
		commit(user, message, null);
	}

	// added is a path under the repository whose new files are recorded; null records what was removed. Staged
	// here, since GitRepoUtils.addSpecificFiles cuts a path at the word "version", which a file name can hold
	private static void commit(User user, String message, String added) {
		IProject project = assetProject(user);
		String gitFolder = AssetUtility.getUserAssetVersionFolder(project.getProjectName(), project.getProjectId());
		try (Git git = Git.open(new File(gitFolder))) {
			if (added == null) {
				git.add().addFilepattern(".").setUpdate(true).call();
			} else {
				git.add().addFilepattern(added).call();
			}
			AccessToken token = user.getAccessToken(user.getPrimaryLogin());
			GitRepoUtils.commitAddedFiles(gitFolder, message, token.getResolvedUsername(), token.getEmail());
		} catch (Exception e) {
			classLogger.error("Could not record the routine document change in the user asset repository", e);
		}
		ClusterUtil.pushUserAsset(project.getProjectId());
	}
}
