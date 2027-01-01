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
package prerna.util.git.reactors;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;
import org.json.JSONObject;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityInsightUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.collaboration.WorkTwinFiles;
import prerna.engine.api.IEngine;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.EngineSyncUtility;
import prerna.util.EngineUtility;
import prerna.util.FileSystemUtil;
import prerna.util.ProjectSyncUtility;
import prerna.util.Utility;
import prerna.util.git.GitRepoUtils;

/**
 * Copies one file between any two asset locations in a single server side call.
 *
 * <pre>
 * Copy(source, sourceType, sourceFilePath, target, targetType, targetFilePath, override, comment)
 * </pre>
 *
 * Types are explicit (INSIGHT, ROOM, PROJECT, ENGINE, USER) so no id has to be
 * guessed. File paths are relative to the location's assets folder. Read access
 * is required on the source, edit access on the target. PROJECT, ENGINE and
 * USER targets are git backed: the copy is committed once and the whole copy +
 * commit + cloud push runs under that project's or engine's lock. INSIGHT and
 * ROOM targets are plain folders. Only files are copied; directories are
 * rejected.
 */
public class CopyReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(CopyReactor.class);

	private static final String SOURCE = "source";
	private static final String SOURCE_TYPE = "sourceType";
	private static final String SOURCE_FILE_PATH = "sourceFilePath";
	private static final String TARGET = "target";
	private static final String TARGET_TYPE = "targetType";
	private static final String TARGET_FILE_PATH = "targetFilePath";

	/** The kinds of places a file can be copied from or to */
	private enum SpaceType {
		INSIGHT, ROOM, PROJECT, ENGINE, USER;

		/**
		 * Reads a type the way a caller writes it, in any case.
		 *
		 * @param key   the name of the input, for the error message
		 * @param value the type the caller sent
		 * @return the type
		 * @throws IllegalArgumentException when the value is missing or not one of the
		 *                                  types
		 */
		static SpaceType parse(String key, String value) {
			if (value == null || value.trim().isEmpty()) {
				throw new IllegalArgumentException("Must pass " + key + " as one of " + Arrays.toString(values()));
			}
			try {
				return valueOf(value.trim().toUpperCase());
			} catch (IllegalArgumentException e) {
				throw new IllegalArgumentException(
						"Unknown " + key + " '" + value + "'. Expected one of " + Arrays.toString(values()));
			}
		}
	}

	/**
	 * A resolved type + id: where relative paths live and how writes are recorded.
	 */
	private static final class Location {
		SpaceType type;
		String id;
		String assetFolder;
		/** git working directory, or null when the location is not versioned */
		String gitFolder;
		IProject project;
		IEngine engine;
	}

	public CopyReactor() {
		this.keysToGet = new String[] { SOURCE, SOURCE_TYPE, SOURCE_FILE_PATH, TARGET, TARGET_TYPE, TARGET_FILE_PATH,
				ReactorKeysEnum.OVERRIDE.getKey(), ReactorKeysEnum.COMMENT_KEY.getKey() };
		this.keyRequired = new int[] { 0, 1, 1, 0, 1, 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();

		SpaceType sourceType = SpaceType.parse(SOURCE_TYPE, this.keyValue.get(SOURCE_TYPE));
		SpaceType targetType = SpaceType.parse(TARGET_TYPE, this.keyValue.get(TARGET_TYPE));
		String sourceRelative = relativePath(SOURCE_FILE_PATH, this.keyValue.get(SOURCE_FILE_PATH));
		String targetRelative = relativePath(TARGET_FILE_PATH, this.keyValue.get(TARGET_FILE_PATH));

		Location source = resolve(user, sourceType, this.keyValue.get(SOURCE), false);
		Location target = resolve(user, targetType, this.keyValue.get(TARGET), true);
		String sourceAbsolute = Utility.fileInFolder(source.assetFolder, sourceRelative).getPath();
		String targetAbsolute = Utility.fileInFolder(target.assetFolder, targetRelative).getPath();

		boolean override = getBoolean(ReactorKeysEnum.OVERRIDE.getKey(), false);
		String comment = this.keyValue.get(ReactorKeysEnum.COMMENT_KEY.getKey());
		if (comment == null || comment.trim().isEmpty()) {
			comment = "copy: " + sourceRelative + " (" + sourceType + ") to " + targetRelative + " (" + targetType
					+ ")";
		}

		// Serialize with everything else that commits to or syncs this folder.
		ReentrantLock lock = lockFor(target);
		if (lock != null) {
			lock.lock();
		}
		try {
			if (targetType == SpaceType.PROJECT) {
				// a Digital Twin's files are capped; a copy that
				// replaces a file adds only what it grows by
				WorkTwinFiles.requireRoom(target.project,
						new File(sourceAbsolute).length() - (override ? new File(targetAbsolute).length() : 0));
			}
			File written = FileSystemUtil.copyResolvedFile(sourceAbsolute, targetAbsolute, override);
			String writtenRelative = FileSystemUtil.siblingPath(targetRelative, written.getName());

			if (target.gitFolder != null) {
				// Version history on asset folders is bookkeeping. The file is on disk;
				// a git problem must not turn a successful copy into a failed pixel.
				try {
					List<String> toAdd = new ArrayList<>();
					toAdd.add(Constants.ASSETS_FOLDER + "/" + writtenRelative);
					GitRepoUtils.addSpecificFiles(target.gitFolder, toAdd);
					AccessToken accessToken = user.getAccessToken(user.getPrimaryLogin());
					GitRepoUtils.commitAddedFiles(target.gitFolder, comment, accessToken.getResolvedUsername(),
							accessToken.getEmail());
				} catch (RuntimeException e) {
					classLogger.error("Copied {} into {} {} but could not record it in git",
							Utility.cleanLogString(writtenRelative), targetType, target.id, e);
				}
			}

			push(target, written.getAbsolutePath());

			Map<String, Object> result = new HashMap<>();
			result.put(TARGET_TYPE, targetType.name());
			if (target.id != null) {
				result.put(TARGET, target.id);
			}
			result.put(TARGET_FILE_PATH, writtenRelative);
			result.put("size", written.length());
			result.put("versioned", target.gitFolder != null);
			return new NounMetadata(result, PixelDataType.MAP, PixelOperationType.OPERATION);
		} finally {
			if (lock != null) {
				lock.unlock();
			}
		}
	}

	/**
	 * Finds a place and checks that the user may use it.
	 *
	 * @param user         the user making the copy
	 * @param type         the kind of place
	 * @param id           the id of the room, project or engine; ignored for the
	 *                     insight and the user's assets
	 * @param editRequired whether the file is written here, which needs edit access
	 *                     instead of view access
	 * @return the place
	 * @throws IllegalArgumentException when the place does not exist or the user
	 *                                  does not have the access
	 */
	private Location resolve(User user, SpaceType type, String id, boolean editRequired) {
		Location location = new Location();
		location.type = type;
		String access = editRequired ? "edit" : "view";
		switch (type) {
		case INSIGHT: {
			if (editRequired && this.insight.isSavedInsight() && !SecurityInsightUtils.userCanEditInsight(user,
					this.insight.getProjectId(), this.insight.getRdbmsId())) {
				throw new IllegalArgumentException("User does not have permission to edit this insight");
			}
			location.id = this.insight.getInsightId();
			location.assetFolder = this.insight.getInsightFolder();
			if (this.insight.isSavedInsight()) {
				location.project = Utility.getProject(this.insight.getProjectId());
			}
			return location;
		}
		case ROOM: {
			requireId(type, id);
			AccessToken token = user.getPrimaryLoginToken();
			Pair<String, String> userIdAndType = token == null ? null : User.getPrimaryUserIdAndTypePair(user);
			if (userIdAndType == null || ModelInferenceLogsUtils.getUserActiveRooms(id, userIdAndType).isEmpty()) {
				throw new IllegalArgumentException(
						"Room " + id + " does not exist, is not active, or the user is not its owner");
			}
			Room room = RoomUtils.getOrLoadRoom(id, this.insight);
			if (room == null || room.getRoomFolderPath() == null) {
				throw new IllegalArgumentException("Room " + id + " could not be loaded");
			}
			location.id = id;
			location.assetFolder = room.getRoomFolderPath();
			return location;
		}
		case PROJECT: {
			requireId(type, id);
			boolean allowed = editRequired ? SecurityProjectUtils.userCanEditProject(user, id)
					: SecurityProjectUtils.userCanViewProject(user, id);
			if (!allowed) {
				throw new IllegalArgumentException(
						"Project " + id + " does not exist or user does not have " + access + " access");
			}
			IProject project = Utility.getProject(id);
			if (project == null) {
				throw new IllegalArgumentException("Project " + id + " could not be loaded");
			}
			location.id = project.getProjectId();
			location.project = project;
			location.assetFolder = AssetUtility.getProjectAssetsFolder(project.getProjectName(),
					project.getProjectId());
			location.gitFolder = AssetUtility.getProjectVersionFolder(project.getProjectName(), project.getProjectId());
			return location;
		}
		case ENGINE: {
			requireId(type, id);
			boolean allowed = editRequired ? SecurityEngineUtils.userCanEditEngine(user, id)
					: SecurityEngineUtils.userCanViewEngine(user, id);
			if (!allowed) {
				throw new IllegalArgumentException(
						"Engine " + id + " does not exist or user does not have " + access + " access");
			}
			IEngine engine = Utility.getEngine(id);
			if (engine == null) {
				throw new IllegalArgumentException("Engine " + id + " could not be loaded");
			}
			location.id = engine.getEngineId();
			location.engine = engine;
			location.assetFolder = EngineUtility.getSpecificEngineAssetsFolder(engine.getCatalogType(),
					engine.getEngineId(), engine.getEngineName());
			location.gitFolder = EngineUtility.getSpecificEngineVersionFolder(engine.getCatalogType(),
					engine.getEngineId(), engine.getEngineName());
			return location;
		}
		case USER: {
			IProject assetProject = user.getAssetProject();
			if (assetProject == null) {
				throw new IllegalArgumentException("Unable to find user asset app");
			}
			location.id = assetProject.getProjectId();
			location.project = assetProject;
			location.assetFolder = AssetUtility.getUserAssetFolder(assetProject.getProjectName(),
					assetProject.getProjectId());
			location.gitFolder = AssetUtility.getUserAssetVersionFolder(assetProject.getProjectName(),
					assetProject.getProjectId());
			return location;
		}
		default:
			throw new IllegalArgumentException("Unsupported type " + type);
		}
	}

	/**
	 * Checks that a room, project or engine is named.
	 *
	 * @param type the kind of place, for the error message
	 * @param id   the id the caller sent
	 * @throws IllegalArgumentException when the id is missing
	 */
	private static void requireId(SpaceType type, String id) {
		if (id == null || id.trim().isEmpty()) {
			throw new IllegalArgumentException("Must pass the " + type.name().toLowerCase() + " id for type " + type);
		}
	}

	/**
	 * Finds the lock that everything committing to or syncing a place holds.
	 *
	 * @param target the place
	 * @return the lock, or null for a place that has none
	 */
	private static ReentrantLock lockFor(Location target) {
		switch (target.type) {
		case PROJECT:
		case USER:
			return ProjectSyncUtility.getProjectLock(target.id);
		case ENGINE:
			return EngineSyncUtility.getEngineLock(target.id);
		default:
			return null;
		}
	}

	/**
	 * Pushes the folder of a written file to the cloud storage. For a room, and an
	 * insight in one, the whole room is pushed.
	 *
	 * @param target       the place the file was written to
	 * @param absoluteFile the absolute path of the file
	 */
	private void push(Location target, String absoluteFile) {
		String folder = new File(absoluteFile).getParent();
		switch (target.type) {
		case USER:
			ClusterUtil.pushUserAsset(target.id);
			break;
		case PROJECT:
			ClusterUtil.pushProjectFolder(target.project, folder);
			break;
		case ENGINE:
			ClusterUtil.pushEngineFolder(target.engine, folder);
			break;
		case ROOM:
			ClusterUtil.pushRoom(target.id);
			break;
		case INSIGHT:
			if (this.insight.getRoomId() != null) {
				ClusterUtil.pushRoom(this.insight.getRoomId());
			} else if (target.project != null) {
				ClusterUtil.pushProjectFolder(target.project, folder);
			}
			break;
		default:
			break;
		}
	}

	/**
	 * Normalizes a caller path: forward slashes, no leading slash, no '.' or '..'
	 * segments.
	 *
	 * @param key   the name of the input, for the error message
	 * @param value the path the caller sent
	 * @return the path, relative to the assets folder of its place
	 * @throws IllegalArgumentException when the path is missing, is the assets
	 *                                  folder itself or leads out of it
	 */
	private static String relativePath(String key, String value) {
		if (value == null || value.trim().isEmpty()) {
			throw new IllegalArgumentException("Must pass " + key);
		}
		String normalized = Utility.normalizePath(value.trim());
		while (normalized.startsWith("/")) {
			normalized = normalized.substring(1);
		}
		if (normalized.isEmpty()) {
			throw new IllegalArgumentException(key + " must name a file, not the assets root");
		}
		for (String part : normalized.split("/")) {
			if (part.isEmpty() || part.equals(".") || part.equals("..")) {
				throw new IllegalArgumentException(key + " must not contain '.' or '..' segments");
			}
		}
		return normalized;
	}

	@Override
	public JSONObject getMcpProperties() {
		JSONObject properties = super.getMcpProperties();
		properties.getJSONObject(ReactorKeysEnum.OVERRIDE.getKey()).put("default", false);
		return properties;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Copy a single file between asset locations (insight, room, project, engine, user). "
						+ "Requires view access on the source and edit access on the target. Project, engine and user targets "
						+ "are committed to git and replicated to cloud storage in a cluster.")
				.key(SOURCE,
						"Id of the source location: room id, project id, or engine id. Ignored for INSIGHT (the current insight) and USER (the logged in user).")
				.key(SOURCE_TYPE, "One of INSIGHT, ROOM, PROJECT, ENGINE, USER.")
				.key(SOURCE_FILE_PATH, "File to copy, relative to the source location's assets folder.")
				.key(TARGET,
						"Id of the target location: room id, project id, or engine id. Ignored for INSIGHT and USER.")
				.key(TARGET_TYPE, "One of INSIGHT, ROOM, PROJECT, ENGINE, USER.")
				.key(TARGET_FILE_PATH,
						"Destination path, relative to the target location's assets folder. Parent folders are created as needed. "
								+ "The result's targetFilePath is the path written, which carries a copy number when the destination was taken.")
				.key(ReactorKeysEnum.OVERRIDE,
						key -> key.type(Boolean.class).description(FileSystemUtil.OVERRIDE_KEEP_DESCRIPTION))
				.key(ReactorKeysEnum.COMMENT_KEY,
						"Git commit message used when the target is a project, engine, or user location.");
	}
}
