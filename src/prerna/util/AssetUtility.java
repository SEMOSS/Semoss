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
package prerna.util;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.util.git.ProjectSpace;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityInsightUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.SmssUtilities;
import prerna.om.Insight;
import prerna.project.api.IProject;
import prerna.util.git.GitRepoUtils;

/**
 * Finds the folders on disk that hold the files of a project, of a user's own
 * assets or of an insight. The methods for a project and for a user's assets
 * make a folder that does not exist yet.
 */
public class AssetUtility {

	// TODO: see which parts should be merged with EngineUtility

	private static final Logger classLogger = LogManager.getLogger(AssetUtility.class);

	private static final String DIR_SEPARATOR = "/";

	/** The space that stands for the user's own assets */
	public static final String USER_SPACE_KEY = "USER";
	/** The space that stands for the folder of the insight */
	public static final String INSIGHT_SPACE_KEY = "INSIGHT";

	/**
	 * Tells whether a space is a project, which is named by its id, rather than the
	 * insight or the assets of the user.
	 *
	 * @param space the space a caller names, or null or empty for the insight
	 * @return whether it is a project
	 */
	public static boolean isProject(String space) {
		return space != null && !space.isEmpty() && !INSIGHT_SPACE_KEY.equalsIgnoreCase(space)
				&& !USER_SPACE_KEY.equalsIgnoreCase(space);
	}

	/**
	 * Finds the folder a space stands for, after checking that the user may use it:
	 * <ul>
	 * <li>a project id is the app root of that project. Reading it needs view
	 * permission on the project and changing it needs edit permission. With a branch,
	 * as {@code <project id>::<branch>}, it always needs edit permission;</li>
	 * <li>{@code USER} is the app root of the user's own assets;</li>
	 * <li>{@code INSIGHT}, or no space, is the folder of the insight. Changing a
	 * saved insight needs edit permission on it.</li>
	 * </ul>
	 *
	 * @param in           the insight the caller works in
	 * @param space        the space the caller names, or null or empty for the
	 *                     insight
	 * @param editRequired whether the caller changes something in the space
	 * @return the folder, with forward slashes
	 * @throws IllegalArgumentException when the user may not use the space
	 */
	public static String getRootFolderPath(Insight in, String space, boolean editRequired) {
		// asking for the folder of the insight also makes it and gives it to the user's
		// sandbox, so it is asked for whatever the space is
		String rootFolder = in.getInsightFolder();
		if (isProject(space)) {
			// a project id, optionally with a branch. Only the default branch is open to
			// viewers
			ProjectSpace projectSpace = ProjectSpace.parse(space);
			String projectId = projectSpace.projectId();
			boolean hasPermission = editRequired || projectSpace.branch() != null
					? SecurityProjectUtils.userCanEditProject(in.getUser(), projectId)
					: SecurityProjectUtils.userCanViewProject(in.getUser(), projectId);
			if (!hasPermission) {
				throw new IllegalArgumentException("User does not have permission for this project");
			}
			rootFolder = projectSpace.appRoot();
		} else if (USER_SPACE_KEY.equalsIgnoreCase(space)) {
			User user = in.getUser();
			AuthProvider provider = user.getPrimaryLogin();
			rootFolder = getUserAssetAppRootFolder("Asset", user.getAssetProjectId(provider));
		} else if (editRequired && in.isSavedInsight()
				&& !SecurityInsightUtils.userCanEditInsight(in.getUser(), in.getProjectId(), in.getRdbmsId())) {
			throw new IllegalArgumentException("User does not have permission for this insight");
		}
		return Utility.normalizePath(rootFolder.replace('\\', '/')).replace("\\", "/");
	}

	/**
	 * Checks a path a caller gave, before a file is read with it under the folder of
	 * a space ({@link #getRootFolderPath}). The path may not climb out of that
	 * folder, and may not go into git data: that holds every branch and the whole
	 * history, while the folder itself is open to viewers.
	 *
	 * @param path the path, relative to the folder
	 * @throws IllegalArgumentException when the path is not allowed
	 */
	public static void checkReadPath(String path) {
		if (path == null) {
			return;
		}
		// throws for a path that climbs out
		for (String part : Utility.normalizePath(path).split("/")) {
			if (part.equalsIgnoreCase(".git")) {
				throw new IllegalArgumentException("Git data cannot be read as a file");
			}
		}
	}

	/**
	 * Looks up the name of a project, which its folder is called after.
	 *
	 * @param projectId the id of the project
	 * @return the name
	 * @throws IllegalArgumentException when the project does not exist or cannot be
	 *                                  loaded
	 */
	private static String getProjectName(String projectId) {
		IProject project = Utility.getProject(projectId);
		if (project == null) {
			throw new IllegalArgumentException("Project " + projectId + " does not exist or cannot be loaded");
		}
		return project.getProjectName();
	}

	/**
	 * Finds the assets folder of a project by its id alone.
	 *
	 * @param projectId the id of the project, which has to exist
	 * @return the folder, with forward slashes
	 * @see #getProjectAssetsFolder(String, String)
	 */
	public static String getProjectAssetsFolder(String projectId) {
		return AssetUtility.getProjectAssetsFolder(getProjectName(projectId), projectId);
	}

	/**
	 * Finds the assets folder of a project, the same as
	 * {@link #getProjectAssetsFolder(String)}.
	 *
	 * @param projectId the id of the project, which has to exist
	 * @return the folder, with forward slashes
	 * @deprecated use {@link #getProjectAssetsFolder(String)}
	 */
	@Deprecated
	public static String getProjectAssetFolder(String projectId) {
		return getProjectAssetsFolder(projectId);
	}

	/**
	 * Finds the assets folder of a project, {@code app_root/version/assets}, and
	 * makes it when it does not exist.
	 *
	 * @param projectName the name of the project
	 * @param projectId   the id of the project
	 * @return the folder, with forward slashes
	 */
	public static String getProjectAssetsFolder(String projectName, String projectId) {
		String projectVersionBaseFolder = getProjectVersionFolder(projectName, projectId);
		String projectFolder = projectVersionBaseFolder + DIR_SEPARATOR + Constants.ASSETS_FOLDER;

		// if this folder does not exist create it
		File file = new File(Utility.normalizePath(projectFolder));
		if (!file.exists()) {
			file.mkdir();
		}
		return projectFolder.replace("\\", "/");
	}

	/**
	 * Finds the portals folder of a project by its id alone.
	 *
	 * @param projectId the id of the project, which has to exist
	 * @return the folder, with forward slashes
	 * @see #getProjectPortalsFolder(String, String)
	 */
	public static String getProjectPortalsFolder(String projectId) {
		return AssetUtility.getProjectPortalsFolder(getProjectName(projectId), projectId);
	}

	/**
	 * Finds the folder with the published pages of a project,
	 * {@code app_root/version/assets/portals}, and makes it when it does not exist.
	 *
	 * @param projectName the name of the project
	 * @param projectId   the id of the project
	 * @return the folder, with forward slashes
	 */
	public static String getProjectPortalsFolder(String projectName, String projectId) {
		String assetFolder = getProjectAssetsFolder(projectName, projectId);
		String portalsFolder = assetFolder + DIR_SEPARATOR + Constants.PORTALS_FOLDER;

		// if this folder does not exist create it
		File file = new File(portalsFolder);
		if (!file.exists()) {
			file.mkdir();
		}
		return portalsFolder.replace("\\", "/");
	}

	/**
	 * Finds the version folder of a project, {@code app_root/version}, which is the
	 * git repository of the project. The folder and the repository are made when
	 * they do not exist.
	 *
	 * @param projectName the name of the project
	 * @param projectId   the id of the project
	 * @return the folder, with forward slashes
	 */
	public static String getProjectVersionFolder(String projectName, String projectId) {
		String projectBaseFolder = getProjectAppRootFolder(projectName, projectId);
		String gitFolder = projectBaseFolder + DIR_SEPARATOR + Constants.VERSION_FOLDER;
		// if this folder does not exist create it
		File file = new File(Utility.normalizePath(gitFolder));
		if (!file.exists()) {
			file.mkdirs();
		}

		if (!isGit(gitFolder)) {
			GitRepoUtils.init(gitFolder);
		}
		return gitFolder.replace("\\", "/");
	}

	/**
	 * Finds the git repository that holds the files of a space. It is the version
	 * folder of a project or of the user's own assets, and a saved insight is a
	 * folder in the repository of its project.
	 *
	 * @param rootFolder the folder of the space, from
	 *                   {@link #getRootFolderPath(Insight, String, boolean)}
	 * @param space      the space the caller names; null, an empty text or
	 *                   {@code INSIGHT} stands for the insight, which has to be
	 *                   saved
	 * @return the folder, with forward slashes
	 */
	public static String getRepositoryFolder(String rootFolder, String space) {
		if (isProject(space) || USER_SPACE_KEY.equalsIgnoreCase(space)) {
			return rootFolder + "/" + Constants.VERSION_FOLDER;
		}
		return rootFolder.substring(0, rootFolder.lastIndexOf('/'));
	}

	/**
	 * Gives the path from the app root of the project to the folder of a saved
	 * insight, which the asset reactors put in front of a file path for git. For
	 * any other space the path is empty.
	 *
	 * @param in    the insight the caller works in
	 * @param space the space the caller names; null, an empty text or
	 *              {@code INSIGHT} stands for the insight
	 * @return {@code /version/<insight id>} for the insight, or an empty text
	 */
	public static String getAssetRelativePath(Insight in, String space) {
		String relativePath = "";
		if (!isProject(space) && !USER_SPACE_KEY.equalsIgnoreCase(space)) {
			relativePath = "/" + Constants.VERSION_FOLDER + "/" + in.getRdbmsId();
		} else {
			// the folder of a user or project space is used as it is
			relativePath = "";
		}
		return relativePath.replace("\\", "/");
	}

	/**
	 * Tells whether a folder is the top of a git repository, which is when it has a
	 * {@code .git} entry.
	 *
	 * @param assetFolder the folder to look in
	 * @return whether it is a repository
	 */
	public static boolean isGit(String assetFolder) {
		File file = new File(Utility.normalizePath(assetFolder) + DIR_SEPARATOR + ".git");
		return file.exists();
	}

	/**
	 * Finds the app root folder of a project by its id alone.
	 *
	 * @param projectId the id of the project, which has to exist
	 * @return the folder, with forward slashes
	 * @see #getProjectAppRootFolder(String, String)
	 */
	public static String getProjectAppRootFolder(String projectId) {
		return AssetUtility.getProjectAppRootFolder(getProjectName(projectId), projectId);
	}

	/**
	 * Finds the app root folder of a project, {@code project/<name>__<id>/app_root}
	 * below the base folder. When the folder does not exist it is made, and a
	 * version folder that lies beside it is moved into it.
	 *
	 * @param projectName the name of the project
	 * @param projectId   the id of the project
	 * @return the folder, with forward slashes
	 */
	public static String getProjectAppRootFolder(String projectName, String projectId) {
		String baseFolder = DIHelper.getInstance().getProperty(Constants.BASE_FOLDER);
		if (!(baseFolder.endsWith("/") || baseFolder.endsWith("\\"))) {
			baseFolder += DIR_SEPARATOR;
		}

		String baseProjectFolder = Utility.normalizePath(baseFolder + Constants.PROJECT_FOLDER + DIR_SEPARATOR
				+ SmssUtilities.getUniqueName(projectName, projectId) + DIR_SEPARATOR + Constants.APP_ROOT_FOLDER);

		File baseProjectFolderFile = new File(baseProjectFolder);
		if (!baseProjectFolderFile.exists()) {
			// the folder of the project itself can be missing too, when the project is not
			// on this server yet
			if (!baseProjectFolderFile.mkdirs()) {
				classLogger.warn("Unable to create the project app root folder {}", baseProjectFolder);
			}
			// a project without an app root can have its version folder beside it
			rehomeProjectForAppRoot(projectName, projectId, baseProjectFolder);
		}
		return baseProjectFolder.replace("\\", "/");
	}

	/**
	 * Moves the version folder that lies directly in the folder of a project into
	 * its app root. Does nothing when there is no such folder, and only logs a move
	 * that fails.
	 *
	 * @param projectName the name of the project
	 * @param projectId   the id of the project
	 * @param newRoot     the app root folder of the project
	 */
	private static void rehomeProjectForAppRoot(String projectName, String projectId, String newRoot) {
		String baseFolder = Utility.getBaseFolder();
		if (!(baseFolder.endsWith("/") || baseFolder.endsWith("\\"))) {
			baseFolder += DIR_SEPARATOR;
		}

		String oldBaseAppFolder = Utility.normalizePath(baseFolder + Constants.PROJECT_FOLDER + DIR_SEPARATOR
				+ SmssUtilities.getUniqueName(projectName, projectId) + DIR_SEPARATOR + Constants.VERSION_FOLDER);

		File oldBaseAppFolderFile = new File(oldBaseAppFolder);

		if (oldBaseAppFolderFile.exists()) {
			try {
				classLogger.info("Rehoming project catalog {} - moving {} under {}",
						SmssUtilities.getUniqueName(projectName, projectId), oldBaseAppFolder, newRoot);
				Files.move(oldBaseAppFolderFile.toPath(),
						new File(newRoot + DIR_SEPARATOR + Constants.VERSION_FOLDER).toPath(),
						StandardCopyOption.REPLACE_EXISTING);
			} catch (IOException e) {
				classLogger.error("Failed to rehome the project version folder {} under {}", oldBaseAppFolder, newRoot,
						e);
			}
		}
	}

	/*
	 * USER ASSET METHODS
	 */

	/**
	 * Finds the version folder of a user's own assets, {@code app_root/version},
	 * which is a git repository. The folder and the repository are made when they
	 * do not exist.
	 *
	 * @param projectName the name of the asset project of the user
	 * @param projectId   the id of the asset project of the user
	 * @return the folder, with forward slashes
	 */
	public static String getUserAssetVersionFolder(String projectName, String projectId) {
		String baseFodler = getUserAssetAppRootFolder(projectName, projectId);
		String gitFolder = baseFodler + "/version";

		File file = new File(Utility.normalizePath(gitFolder));
		if (!file.exists() && !file.mkdirs()) {
			classLogger.warn("Unable to create the user asset version folder {}", gitFolder);
		}

		if (!isGit(gitFolder)) {
			GitRepoUtils.init(gitFolder);
		}
		return gitFolder.replace("\\", "/");
	}

	/**
	 * Finds the assets folder of a user's own assets,
	 * {@code app_root/version/assets}, and makes it when it does not exist.
	 *
	 * @param projectName the name of the asset project of the user
	 * @param projectId   the id of the asset project of the user
	 * @return the folder, with forward slashes
	 */
	public static String getUserAssetFolder(String projectName, String projectId) {
		String projectVersionBaseFolder = getUserAssetVersionFolder(projectName, projectId);
		String projectFolder = projectVersionBaseFolder + DIR_SEPARATOR + Constants.ASSETS_FOLDER;

		// if this folder does not exist create it
		File file = new File(Utility.normalizePath(projectFolder));
		if (!file.exists() && !file.mkdirs()) {
			classLogger.warn("Unable to create the user asset folder {}", projectFolder);
		}
		return projectFolder.replace("\\", "/");
	}

	/**
	 * Finds the app root folder of a user's own assets,
	 * {@code user/<name>__<id>/app_root} below the base folder. When the folder
	 * does not exist it is made, and a version folder that lies beside it is moved
	 * into it.
	 *
	 * @param projectName the name of the asset project of the user
	 * @param projectId   the id of the asset project of the user
	 * @return the folder, with forward slashes
	 */
	public static String getUserAssetAppRootFolder(String projectName, String projectId) {
		String baseFolder = DIHelper.getInstance().getProperty(Constants.BASE_FOLDER);
		if (!(baseFolder.endsWith("/") || baseFolder.endsWith("\\"))) {
			baseFolder += DIR_SEPARATOR;
		}

		String baseProjectFolder = Utility.normalizePath(baseFolder + Constants.USER_FOLDER + DIR_SEPARATOR
				+ SmssUtilities.getUniqueName(projectName, projectId) + DIR_SEPARATOR + Constants.APP_ROOT_FOLDER);

		File baseAppFolderFile = new File(baseProjectFolder);
		if (!baseAppFolderFile.exists()) {
			// mkdirs and not mkdir - the user/<asset project> parent will not exist when
			// the asset project is registered in the security db but its folder is not on
			// this instance (fresh volume, restored db, cleared user folder)
			if (!baseAppFolderFile.mkdirs()) {
				classLogger.warn("Unable to create the user asset app root folder {}", baseProjectFolder);
			}
			// a user folder without an app root can have its version folder beside it
			rehomeUserForAppRoot(projectName, projectId, baseProjectFolder);
		}
		return baseProjectFolder.replace("\\", "/");
	}

	/**
	 * Moves the version folder that lies directly in the asset folder of a user
	 * into its app root. Does nothing when there is no such folder, and only logs a
	 * move that fails.
	 *
	 * @param projectName the name of the asset project of the user
	 * @param projectId   the id of the asset project of the user
	 * @param newRoot     the app root folder of the user's assets
	 */
	private static void rehomeUserForAppRoot(String projectName, String projectId, String newRoot) {
		String baseFolder = Utility.getBaseFolder();
		if (!(baseFolder.endsWith("/") || baseFolder.endsWith("\\"))) {
			baseFolder += DIR_SEPARATOR;
		}

		String oldBaseAppFolder = Utility.normalizePath(baseFolder + Constants.USER_FOLDER + DIR_SEPARATOR
				+ SmssUtilities.getUniqueName(projectName, projectId) + DIR_SEPARATOR + Constants.VERSION_FOLDER);

		File oldBaseAppFolderFile = new File(oldBaseAppFolder);

		if (oldBaseAppFolderFile.exists()) {
			try {
				classLogger.info("Rehoming user asset catalog {} - moving {} under {}",
						SmssUtilities.getUniqueName(projectName, projectId), oldBaseAppFolder, newRoot);
				Files.move(oldBaseAppFolderFile.toPath(),
						new File(newRoot + DIR_SEPARATOR + Constants.VERSION_FOLDER).toPath(),
						StandardCopyOption.REPLACE_EXISTING);
			} catch (IOException e) {
				classLogger.error("Failed to rehome the user asset version folder {} under {}", oldBaseAppFolder,
						newRoot, e);
			}
		}
	}

}
