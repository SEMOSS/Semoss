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

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.URL;
import java.net.URLClassLoader;
import java.net.URLDecoder;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileVisitOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.StandardLocation;
import javax.tools.ToolProvider;

import org.apache.commons.io.FileUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.UserAssetUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.cluster.util.ZKClient;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngine;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.IVectorDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.SmssUtilities;
import prerna.engine.impl.pipeline.RunningEngineCall;
import prerna.engine.impl.pipeline.EngineProxyFactory;
import prerna.masterdatabase.AddToMasterDB;
import prerna.masterdatabase.DeleteFromMasterDB;
import prerna.masterdatabase.utility.MasterDatabaseUtility;
import prerna.project.api.IProject;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.tcp.PayloadStruct;
import prerna.tcp.SocketServerHandler;
import prerna.tcp.workers.EngineSocketWrapper;

/**
 * Helpers that act with the platform's own authority, such as loading and
 * registering a project from its smss, and every read or change of what
 * {@link DIHelper} holds besides a single setting: the RDF_Map settings as a
 * whole, the smss paths and ids of the registered engines and projects, the
 * loaded engines and projects, and the values the desktop tools keep in memory.
 * Only SEMOSS itself calls them: the project reactor sandbox
 * ({@link SemossClassLoader}) refuses this class, so custom reactors, their
 * jars and their Maven dependencies cannot use it. A single setting is read
 * with {@link Utility#getDIHelperProperty(String)}, and general helpers stay in
 * {@link Utility}.
 */
public final class InternalUtility {

	private static final Logger classLogger = LogManager.getLogger(InternalUtility.class);

	private InternalUtility() {

	}

	/**
	 * The RDF_Map settings. This is the Properties object itself, so a change to it
	 * changes the settings. A setting is read with
	 * {@link Utility#getDIHelperProperty(String)}.
	 *
	 * @return the settings
	 */
	public static Properties getCoreProp() {
		return DIHelper.getInstance().getCoreProp();
	}

	/**
	 * Replaces the RDF_Map settings, as start up and tests do.
	 *
	 * @param coreProp the settings
	 */
	public static void setCoreProp(Properties coreProp) {
		DIHelper.getInstance().setCoreProp(coreProp);
	}

	/**
	 * Sets one RDF_Map setting in memory, without writing the file.
	 *
	 * @param name  the setting
	 * @param value its value
	 */
	public static void setDIHelperProperty(String name, String value) {
		DIHelper.getInstance().putProperty(name, value);
	}

	/**
	 * Loads the RDF_Map settings from a file, as start up does.
	 *
	 * @param fileName the RDF_Map file
	 */
	public static void loadCoreProp(String fileName) {
		DIHelper.getInstance().loadCoreProp(fileName);
	}

	/**
	 * The path of the RDF_Map file the settings were loaded from.
	 *
	 * @return the path, or null when the settings were not loaded from a file
	 */
	public static String getRDFMapFileLocation() {
		return DIHelper.getInstance().getRDFMapFileLocation();
	}

	/**
	 * The RDF_Map file's contents with every secret value concealed, for the admin
	 * view of the file.
	 *
	 * @return the contents
	 * @throws IOException when the file cannot be read
	 */
	public static StringBuilder getConcealedRDFMapContents() throws IOException {
		return DIHelper.getInstance().getConcealedRDFMapContents();
	}

	/**
	 * A value the desktop tools and the socket server keep in memory, such as the
	 * main frame or the selected repositories.
	 *
	 * @param key the value's name
	 * @return the value, or null when there is none or DIHelper is not loaded
	 */
	public static Object getLocalProperty(String key) {
		DIHelper helper = DIHelper.getInstance();
		return helper == null ? null : helper.getLocalProp(key);
	}

	/**
	 * Keeps a value in memory under a name, for {@link #getLocalProperty(String)}.
	 *
	 * @param key   the value's name
	 * @param value the value
	 */
	public static void setLocalProperty(String key, Object value) {
		DIHelper.getInstance().setLocalProperty(key, value);
	}

	/**
	 * Forgets a value {@link #setLocalProperty(String, Object)} kept.
	 *
	 * @param key the value's name
	 */
	public static void removeLocalProperty(String key) {
		DIHelper.getInstance().removeLocalProperty(key);
	}

	/**
	 * The path of the smss file this server registered for an engine.
	 *
	 * @param engineId the engine
	 * @return the path, or null when the engine is not registered
	 */
	public static String getEngineSmssPath(String engineId) {
		Object path = DIHelper.getInstance().getEngineProperty(engineId + "_" + Constants.STORE);
		return path == null ? null : path.toString();
	}

	/**
	 * Registers the path of an engine's smss file on this server.
	 *
	 * @param engineId the engine
	 * @param smssPath the path of its smss file
	 */
	public static void setEngineSmssPath(String engineId, String smssPath) {
		DIHelper.getInstance().setEngineProperty(engineId + "_" + Constants.STORE, smssPath);
	}

	/**
	 * The ids of the engines this server has cataloged, separated by {@code ;}.
	 *
	 * @return the ids, or null before start up lists them
	 */
	public static String getEngineIds() {
		Object ids = DIHelper.getInstance().getEngineProperty(Constants.ENGINES);
		return ids == null ? null : ids.toString();
	}

	/**
	 * Replaces the ids of the engines this server has cataloged, as start up does.
	 *
	 * @param engineIds the ids, separated by {@code ;}
	 */
	public static void setEngineIds(String engineIds) {
		DIHelper.getInstance().setEngineProperty(Constants.ENGINES, engineIds);
	}

	/**
	 * Adds an engine's id to the ids this server has cataloged, so the file watcher
	 * does not load the engine a second time while it is being created or uploaded.
	 *
	 * @param engineId the engine
	 * @return true when the id was added; false when it was already there
	 */
	public static boolean addEngineId(String engineId) {
		String ids = getEngineIds();
		if (isListed(ids, engineId)) {
			return false;
		}
		setEngineIds(ids == null || ids.isEmpty() ? engineId : ids + ";" + engineId);
		return true;
	}

	/**
	 * The engine object this server loaded for an id.
	 *
	 * @param engineId the engine
	 * @return the engine, or null when it is not loaded
	 */
	public static IEngine getLoadedEngine(String engineId) {
		Object engine = DIHelper.getInstance().getEngineProperty(engineId);
		return engine instanceof IEngine loaded ? loaded : null;
	}

	/**
	 * Forgets the engine object this server loaded for an id, so the next use loads
	 * it again. Its smss path and its id stay registered.
	 *
	 * @param engineId the engine
	 */
	public static void removeLoadedEngine(String engineId) {
		DIHelper.getInstance().removeEngineProperty(engineId);
	}

	/**
	 * Removes an engine from this server's memory and disk, and from nowhere else.
	 * When this server loaded the engine, it is closed first, so a connection or a
	 * file it holds is let go. Then its registration is forgotten (the loaded
	 * object, its smss path and its id among the cataloged ids), and its folder and
	 * smss file are deleted. Its catalog rows, its permissions and its copy in
	 * cloud storage stay, so a cluster node pulls it again the next time it is
	 * used. A step that fails is logged and the steps after it still run.
	 *
	 * <p>
	 * Use it to free a server of an engine it does not need, such as one pulled
	 * only to read its files. Hold the engine's lock
	 * ({@link EngineSyncUtility#getEngineLock(String)}) around the call, so nobody
	 * opens the engine while it is removed.
	 * </p>
	 *
	 * @param engineId the engine
	 * @param folder   its folder on this server, beside its smss file under the
	 *                 base directory of its type
	 * @param smss     its smss file on this server
	 */
	public static void removeEngineLocally(String engineId, File folder, File smss) {
		classLogger.info("Removing engine {} from this server", Utility.cleanLogString(engineId));
		closeBeforeRemoving(getLoadedEngine(engineId), engineId);
		try {
			UploadUtilities.removeEngineFromDIHelper(engineId);
		} catch (RuntimeException e) {
			classLogger.warn("Could not unregister engine {} on this server", Utility.cleanLogString(engineId), e);
		}
		deleteLocalFile(folder, engineId);
		deleteLocalFile(smss, engineId);
	}

	/**
	 * The path of the smss file this server registered for a project.
	 *
	 * @param projectId the project
	 * @return the path, or null when the project is not registered
	 */
	public static String getProjectSmssPath(String projectId) {
		Object path = DIHelper.getInstance().getProjectProperty(projectId + "_" + Constants.STORE);
		return path == null ? null : path.toString();
	}

	/**
	 * Registers the path of a project's smss file on this server.
	 *
	 * @param projectId the project
	 * @param smssPath  the path of its smss file
	 */
	public static void setProjectSmssPath(String projectId, String smssPath) {
		DIHelper.getInstance().setProjectProperty(projectId + "_" + Constants.STORE, smssPath);
	}

	/**
	 * The ids of the projects this server has cataloged, separated by {@code ;}.
	 *
	 * @return the ids, or null before start up lists them
	 */
	public static String getProjectIds() {
		Object ids = DIHelper.getInstance().getProjectProperty(Constants.PROJECTS);
		return ids == null ? null : ids.toString();
	}

	/**
	 * Replaces the ids of the projects this server has cataloged, as start up does.
	 *
	 * @param projectIds the ids, separated by {@code ;}
	 */
	public static void setProjectIds(String projectIds) {
		DIHelper.getInstance().setProjectProperty(Constants.PROJECTS, projectIds);
	}

	/**
	 * Adds a project's id to the ids this server has cataloged, so the file watcher
	 * does not load the project a second time while it is being created or
	 * uploaded.
	 *
	 * @param projectId the project
	 * @return true when the id was added; false when it was already there
	 */
	public static boolean addProjectId(String projectId) {
		String ids = getProjectIds();
		if (isListed(ids, projectId)) {
			return false;
		}
		setProjectIds(ids == null || ids.isEmpty() ? projectId : ids + ";" + projectId);
		return true;
	}

	/**
	 * Registers the project object this server loaded for an id.
	 *
	 * @param projectId the project
	 * @param project   the loaded project
	 */
	public static void setLoadedProject(String projectId, IProject project) {
		DIHelper.getInstance().setProjectProperty(projectId, project);
	}

	/**
	 * Whether this is the catalog instance registered on this server for the given
	 * project id.
	 *
	 * @param projectId the project, or null
	 * @param project   the project object to compare, or null
	 * @return true when it is the same object as the one registered for the id;
	 *         false when either is null
	 */
	public static boolean isLoadedProject(String projectId, IProject project) {
		return projectId != null && project != null && DIHelper.getInstance().getProjectProperty(projectId) == project;
	}

	/**
	 * Registers a project that is being created on this server: the path of its
	 * smss file, the project object and its id, so the file watcher leaves it to
	 * the code creating it.
	 *
	 * @param projectId the project
	 * @param project   the project object
	 * @param smssPath  the path of its smss file so far
	 */
	public static void registerNewProject(String projectId, IProject project, String smssPath) {
		setProjectSmssPath(projectId, smssPath);
		setLoadedProject(projectId, project);
		addProjectId(projectId);
	}

	/**
	 * Removes a project from this server's memory and disk, and from nowhere else.
	 * When this server loaded the project, it is closed first, so a connection or a
	 * file it holds is let go. Then its registration is forgotten (the loaded
	 * object, its smss path and its id among the cataloged ids), and its folder and
	 * smss file are deleted. Its catalog rows, its permissions and its copy in
	 * cloud storage stay, so a cluster node pulls it again the next time it is
	 * used. A step that fails is logged and the steps after it still run.
	 *
	 * <p>
	 * Use it to free a server of a project it does not need, such as one pulled
	 * only to read its files. Hold the project's lock
	 * ({@link ProjectSyncUtility#getProjectLock(String)}) around the call, so
	 * nobody opens the project while it is removed.
	 * </p>
	 *
	 * @param projectId the project
	 * @param folder    its folder on this server, beside its smss file under the
	 *                  project base directory
	 * @param smss      its smss file on this server
	 */
	public static void removeProjectLocally(String projectId, File folder, File smss) {
		classLogger.info("Removing project {} from this server", Utility.cleanLogString(projectId));
		Object loaded = DIHelper.getInstance().getProjectProperty(projectId);
		closeBeforeRemoving(loaded instanceof IProject project ? project : null, projectId);
		try {
			UploadUtilities.removeProjectFromDIHelper(projectId);
		} catch (RuntimeException e) {
			classLogger.warn("Could not unregister project {} on this server", Utility.cleanLogString(projectId), e);
		}
		deleteLocalFile(folder, projectId);
		deleteLocalFile(smss, projectId);
	}

	/**
	 * Whether an id is one of the ids in a list kept as text, which is how DIHelper
	 * keeps the ids of the engines and projects cataloged on this server.
	 *
	 * @param ids the ids, separated by semicolons, or null or empty for none
	 * @param id  the id to look for
	 * @return true when one of the ids is exactly this one
	 */
	private static boolean isListed(String ids, String id) {
		if (ids == null || ids.isEmpty()) {
			return false;
		}
		for (String listed : ids.split(";")) {
			if (listed.equals(id)) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Closes an engine or project this server loaded, before it is removed from the
	 * server. A close that fails is logged, and the removal goes on.
	 *
	 * @param loaded    the loaded engine or project, or null when this server did
	 *                  not load it, which does nothing
	 * @param catalogId its id, named in the log
	 */
	private static void closeBeforeRemoving(IEngine loaded, String catalogId) {
		if (loaded == null) {
			return;
		}
		try {
			loaded.close();
		} catch (IOException | RuntimeException e) {
			classLogger.warn("Could not close {} before removing it from this server",
					Utility.cleanLogString(catalogId), e);
		}
	}

	/**
	 * Deletes a file or folder an engine or project keeps on this server. One that
	 * cannot be deleted is logged.
	 *
	 * @param file      the file or folder; null or one that does not exist does
	 *                  nothing
	 * @param catalogId the id of the engine or project it belongs to, named in the
	 *                  log
	 */
	private static void deleteLocalFile(File file, String catalogId) {
		if (file == null || !file.exists()) {
			return;
		}
		try {
			FileUtils.forceDelete(file);
		} catch (IOException e) {
			classLogger.warn("Could not delete {} of {} from this server", file.getAbsolutePath(),
					Utility.cleanLogString(catalogId), e);
		}
	}

	/**
	 * Loads a project from its smss, registers it with DIHelper and the security
	 * database, and returns it. A project that is already loaded is returned as it
	 * is.
	 *
	 * @param smssFilePath the project's smss file
	 * @param smssProp     the values read from it
	 * @return the project, or null when it could not be loaded
	 */
	static IProject loadProject(String smssFilePath, Properties smssProp) {
		// trim all the values the SMSS file
		for (String name : smssProp.stringPropertyNames()) {
			String value = smssProp.getProperty(name);
			if (value != null) {
				smssProp.setProperty(name, value.trim());
			}
		}

		String projectId = smssProp.getProperty(Constants.PROJECT);
		String projectClass = smssProp.getProperty(Constants.PROJECT_TYPE);
		// an smss that names no project or no project class has nothing to load,
		// such as a file that is empty or was cut short while it was written
		if (!namesAProject(smssProp)) {
			classLogger.error("Failed to load a project from the smss file {}, as it has no {} or no {} value",
					smssFilePath, Constants.PROJECT, Constants.PROJECT_TYPE);
			return null;
		}

		IProject project = null;
		try {
			String projects = DIHelper.getInstance().getProjectProperty(Constants.PROJECTS) + "";

			if (projects.startsWith(projectId) || projects.contains(";" + projectId + ";")
					|| projects.endsWith(";" + projectId)) {
				classLogger.debug("Project {} is already loaded...", projectId);
				// engines are by default loaded so that we can keep track on the front end of
				// engine/all call so even though it is added here there is a good possibility
				// it is not loaded so check to see this
				if (DIHelper.getInstance().getProjectProperty(projectId) instanceof IProject) {
					return (IProject) DIHelper.getInstance().getProjectProperty(projectId);
				}
			}

			// we store the smss location in DIHelper
			DIHelper.getInstance().setProjectProperty(projectId + "_" + Constants.STORE, smssFilePath);

			// create and open the class
			project = (IProject) Class.forName(projectClass).getDeclaredConstructor().newInstance();
			project.setProjectId(projectId);
			project.open(smssFilePath);

			// set the engine in DIHelper
			DIHelper.getInstance().setProjectProperty(projectId, project);

			// Append the engine name to engines if not already present
			if (!(projects.startsWith(projectId) || projects.contains(";" + projectId + ";")
					|| projects.endsWith(";" + projectId))) {
				projects = projects + ";" + projectId;
				DIHelper.getInstance().setProjectProperty(Constants.PROJECTS, projects);
			}

			// add the project if not an asset
			if (!project.isAsset()) {
				SecurityProjectUtils.addProject(projectId, null);
			}
		} catch (Exception e) {
			classLogger.error("Failed to load project {} from the smss file {}: {}", projectId, smssFilePath,
					e.getMessage(), e);
		}

		return project;
	}

	/**
	 * Loads an engine from its smss and opens it, and registers it with DIHelper,
	 * the local master database and the security database
	 *
	 * @param smssFilePath the path of the engine's smss file, or null to open the
	 *                     engine from the properties alone
	 * @param smssProp     the contents of the smss file; the spaces around its
	 *                     values are removed
	 * @return the engine, or the one already loaded for the id; null when it is a
	 *         system engine or fails to load, which is logged
	 */
	static IEngine loadEngine(String smssFilePath, Properties smssProp) {
		String engineId = smssProp.getProperty(Constants.ENGINE);
		if (SystemEngineRegistry.isSystemEngine(engineId)) {
			classLogger.error("Blocked attempt to load system engine '{}' through InternalUtility.loadEngine(). "
					+ "Use SystemEngineRegistry.loadSystemEngine() instead.", engineId);
			return null;
		}

		// trim all the values the SMSS file
		for (String name : smssProp.stringPropertyNames()) {
			String value = smssProp.getProperty(name);
			if (value != null) {
				smssProp.setProperty(name, value.trim());
			}
		}

		IEngine engine = null;
		try {
			String engines = DIHelper.getInstance().getEngineProperty(Constants.ENGINES) + "";
			engineId = smssProp.getProperty(Constants.ENGINE);
			String engineName = smssProp.getProperty(Constants.ENGINE_ALIAS);
			String engineClass = smssProp.getProperty(Constants.ENGINE_TYPE);

			if (engines.startsWith(engineId) || engines.contains(";" + engineId + ";")
					|| engines.endsWith(";" + engineId)) {
				classLogger.debug("Engine {} is already loaded...", engineId);
				// engines are by default loaded so that we can keep track on the front end of
				// engine/all call so even though it is added here there is a good possibility
				// it is not loaded so check to see this
				if (DIHelper.getInstance().getEngineProperty(engineId) instanceof IEngine) {
					return (IEngine) DIHelper.getInstance().getEngineProperty(engineId);
				}
			}

			// we store the smss location in DIHelper
			if (smssFilePath != null) {
				DIHelper.getInstance().setEngineProperty(engineId + "_" + Constants.STORE, smssFilePath);
			}

			// create and open the class
			engine = (IEngine) Class.forName(engineClass).getDeclaredConstructor().newInstance();
			engine.setEngineId(engineId);

			// before we open, let us see if we have the assets folder
			File engineAssets = new File(
					EngineUtility.getSpecificEngineAssetsFolder(engine.getCatalogType(), engineId, engineName));
			boolean hasAssetsFolder = engineAssets.exists() && engineAssets.isDirectory();
			classLogger.info("Engine assets directory for {} exists = {}",
					SmssUtilities.getUniqueName(engineName, engineId), hasAssetsFolder);

			IEngine.CATALOG_TYPE catalogType = engine.getCatalogType();
			try (RunningEngineCall.Opening opening = RunningEngineCall.opening(engineId,
					catalogType == null ? null : catalogType.name())) {
				if (smssFilePath == null) {
					engine.open(smssProp);
				} else {
					engine.open(smssFilePath);
				}
			}
			// set the engine in DIHelper
			DIHelper.getInstance().setEngineProperty(engineId, engine);

			// Append the engine name to engines if not already present
			if (!(engines.startsWith(engineId) || engines.contains(";" + engineId + ";")
					|| engines.endsWith(";" + engineId))) {
				engines = engines + ";" + engineId;
				DIHelper.getInstance().setEngineProperty(Constants.ENGINES, engines);
			}

			if (DIHelper.getInstance().getLocalProp("core") == null
					|| Boolean.parseBoolean(DIHelper.getInstance().getLocalProp("core") + "")) {
				// for database, load into local master as well
				if (engine.getCatalogType() == IEngine.CATALOG_TYPE.DATABASE) {
					if (!SystemDefaultEngines.getDatabaseIgnoreLocalMaster().contains(engineId)) {
						InternalUtility.synchronizeEngineMetadata(engineId);
					}
				}

				// always load into security
				SecurityEngineUtils.addEngine(engineId, null);
			}

			if (!hasAssetsFolder) {
				// we didn't have the assets directory when we started, do we have it now?
				hasAssetsFolder = engineAssets.exists() && engineAssets.isDirectory();
				if (hasAssetsFolder) {
					classLogger.info(
							"After loading engine {} assets directory exists. Sync to cloud storage if enabled",
							SmssUtilities.getUniqueName(engineName, engineId));
					ClusterUtil.pushEngine(engineId);
				} else {
					classLogger.info("After loading engine {} assets directory still does not exist",
							SmssUtilities.getUniqueName(engineName, engineId));
				}
			}
		} catch (Exception e) {
			// null out the engine
			engine = null;
			classLogger.error("Failed to load engine from SMSS metadata: {}", e.getMessage(), e);
		}
		return engine;
	}

	/**
	 * Loads a user asset project by id, pulling it from the cluster first when
	 * needed, and returns the project itself rather than a guarded proxy. It checks
	 * nothing about who asks: callers check the user first.
	 *
	 * @param projectId the user asset project
	 * @return the project, or null when it has no smss file
	 */
	public static IProject getUserAssetProject(String projectId) {
		IProject project = null;

		if (DIHelper.getInstance().getProjectProperty(projectId) != null) {
			project = (IProject) DIHelper.getInstance().getProjectProperty(projectId);
		} else {
			// Acquire the lock on the project, don't want several calls to try and load the
			// engine at the same time
			classLogger.info("Applying lock for user asset project {}", projectId);
			ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
			lock.lock();
			classLogger.info("User asset project {} is locked", projectId);
			try {
				// Need to do a double check here, so if a different thread was waiting for the
				// project to load, it doesn't go through this process again
				if (DIHelper.getInstance().getProjectProperty(projectId) != null) {
					return (IProject) DIHelper.getInstance().getProjectProperty(projectId);
				}

				if (ClusterUtil.IS_CLUSTER) {
					ClusterUtil.pullUserAsset(projectId, false);
				}

				// Now that the project has been pulled, grab the smss file
				String folderName = UserAssetUtils.ASSET_APP_NAME;
				String smssFile = Utility.getDIHelperProperty(Constants.BASE_FOLDER) + "/" + Constants.USER_FOLDER + "/"
						+ SmssUtilities.getUniqueName(folderName, projectId) + ".smss";
				// Start up the project using the details in the smss
				Properties smssProp = readOrRepairUserAssetSmss(projectId, smssFile);
				if (smssProp != null) {
					// actual load project process
					project = loadProject(smssFile, smssProp);
				} else {
					classLogger.debug("There is no SMSS File for the user asset project {}...", projectId);
				}
			} finally {
				lock.unlock();
				classLogger.info("User asset project {} is unlocked", projectId);
			}
		}

		return project;
	}

	/**
	 * Reads the smss file of a user asset project, and repairs the file first when
	 * it is corrupted or missing. This method only exists to repair corrupted user
	 * asset smss files. A file is corrupted when it names no project, such as one
	 * that is empty or was cut short. The repair has two steps:
	 * <ol>
	 * <li>In a cluster, a file that names no project is removed from this node and
	 * the project is pulled again, which downloads the stored copy.</li>
	 * <li>When there is still no file that names the project, and the security
	 * database lists the id as a user's asset project, the file is written again
	 * from the project id and, in a cluster, uploaded to cloud storage.</li>
	 * </ol>
	 * A pull that fails ends the read with its exception, so the file is written
	 * again only when storage has no readable copy of it. The caller holds the
	 * project's lock.
	 *
	 * @param projectId    the user asset project
	 * @param smssFilePath where its smss file is on this node
	 * @return the values of the smss file, or null when the project has no smss
	 *         file and none is written for it
	 * @deprecated 2026-12-22. It only repairs files that are already corrupted. A
	 *             pull, a push and a load of the same project all hold the
	 *             project's lock, so none of them reads or uploads a file another
	 *             is still writing. Once every stored user asset smss file names
	 *             its project, remove this method and have
	 *             {@link #getUserAssetProject(String)} read the file, when there is
	 *             one, with {@link Utility#loadProperties(File)}. Remove the
	 *             methods that only this one needs with it:
	 *             {@link #readSmssThatNamesAProject(File)},
	 *             {@link ClusterUtil#pushUserAssetSmss(String)} and
	 *             {@link prerna.cluster.util.clients.CentralCloudStorage#pushUserAssetSmss(String)}
	 */
	@Deprecated
	private static Properties readOrRepairUserAssetSmss(String projectId, String smssFilePath) {
		File smssFile = new File(Utility.normalizePath(smssFilePath));
		Properties smssProp = readSmssThatNamesAProject(smssFile);
		if (smssProp != null) {
			return smssProp;
		}

		if (smssFile.exists() && ClusterUtil.IS_CLUSTER) {
			// a pull keeps a file on this node that is newer than the stored one, so the
			// file is removed for the pull to download the stored copy
			classLogger.warn("The smss file of user asset project {} names no project on this server, "
					+ "downloading it again from cloud storage", projectId);
			FileUtils.deleteQuietly(smssFile);
			ClusterUtil.pullUserAsset(projectId, false);
			smssProp = readSmssThatNamesAProject(smssFile);
			if (smssProp != null) {
				return smssProp;
			}
		}

		// only a project the security database lists gets its file written again, so
		// an asset project that was deleted is not brought back
		if (!UserAssetUtils.isAssetProject(projectId)) {
			return null;
		}
		classLogger.warn("User asset project {} has no smss file that names it, writing the file again", projectId);
		try {
			File userFolder = smssFile.getParentFile();
			if (!userFolder.isDirectory() && !userFolder.mkdirs()) {
				throw new IOException("Could not create the folder " + userFolder.getAbsolutePath());
			}
			File newSmssFile = SmssUtilities.createTemporaryAssetSmss(projectId, UserAssetUtils.ASSET_APP_NAME, null);
			Files.move(newSmssFile.toPath(), smssFile.toPath(), StandardCopyOption.REPLACE_EXISTING);
		} catch (IOException e) {
			classLogger.error("Failed to write the smss file of user asset project {} again", projectId, e);
			return null;
		}

		smssProp = readSmssThatNamesAProject(smssFile);
		if (smssProp != null) {
			try {
				// the stored copy is replaced too, so a pull on any node gets the file
				ClusterUtil.pushUserAssetSmss(projectId);
			} catch (SemossPixelException e) {
				// the file on this node is readable, and the next push of the project
				// uploads it
				classLogger.warn("The smss file of user asset project {} was written again on this server only",
						projectId);
			}
		}
		return smssProp;
	}

	/**
	 * Reads an smss file, when it is there and names a project.
	 *
	 * @param smssFile the smss file
	 * @return the values of the file, or null when there is no file or it names no
	 *         project
	 * @deprecated 2026-12-22. Only
	 *             {@link #readOrRepairUserAssetSmss(String, String)} uses it, to
	 *             tell a corrupted user asset smss file from a readable one. Remove
	 *             it together with that method, whose javadoc says when that is
	 *             possible, and with {@link ClusterUtil#pushUserAssetSmss(String)}
	 *             and
	 *             {@link prerna.cluster.util.clients.CentralCloudStorage#pushUserAssetSmss(String)}
	 */
	@Deprecated
	private static Properties readSmssThatNamesAProject(File smssFile) {
		if (!smssFile.isFile()) {
			return null;
		}
		Properties smssProp = Utility.loadProperties(smssFile);
		return namesAProject(smssProp) ? smssProp : null;
	}

	/**
	 * Whether the values of an smss name a project: its id and the class that loads
	 * it. A file that is empty, or that was cut short while it was written, names
	 * none. {@link #loadProject(String, Properties)} checks every project with it.
	 *
	 * @param smssProp the values of the smss
	 * @return true when both values are there
	 */
	private static boolean namesAProject(Properties smssProp) {
		return !ValueUtils.isBlank(smssProp.getProperty(Constants.PROJECT))
				&& !ValueUtils.isBlank(smssProp.getProperty(Constants.PROJECT_TYPE));
	}

	/**
	 * Returns a model for the platform's own use: a feature that uses the model a
	 * platform setting names, for every user of the feature, whether or not they
	 * have access to the model. The access check on the returned proxy lets the
	 * platform's own calls through, where {@link Utility#getModel(String)} checks
	 * the signed in user. The model's pipeline and usage limits apply as on any
	 * call. Use it only for an engine id that comes from a platform setting, never
	 * for one a user sends.
	 *
	 * @param engineId the id of the model the platform setting names
	 * @return the model, or null when it cannot be loaded
	 */
	public static IModelEngine getPlatformModel(String engineId) {
		return EngineProxyFactory.createPlatformModelEngine((IModelEngine) baseGetEngine(engineId, true));
	}

	/**
	 * Returns a loaded engine, or pulls it from cloud storage when needed and loads
	 * it from its smss. This is the engine itself, before {@link Utility} wraps it
	 * in its proxy, so only the {@link Utility} engine getters call it.
	 *
	 * @param engineId     the engine
	 * @param pullIfNeeded whether to pull the engine from cloud storage before
	 *                     loading it, which only happens on a cluster
	 * @return the engine, or null when there is no smss for it or it fails to load;
	 *         in a process outside the main server, a wrapper that sends its calls
	 *         over the socket when the engine's details cannot be read
	 */
	static IEngine baseGetEngine(String engineId, boolean pullIfNeeded) {
		IEngine engine = null;

		String smssFile = null;
		boolean reloadDB = false;
		Properties prop = null;

		boolean runningInCore = DIHelper.getInstance().getLocalProp("core") == null
				|| Boolean.parseBoolean(DIHelper.getInstance().getLocalProp("core") + "");

		if (runningInCore) {
			// not sure why we need this after the first time but hey
			smssFile = (String) DIHelper.getInstance().getEngineProperty(engineId + "_" + Constants.STORE);
		} else {
			// on the socket side
			// it will pull the smss
			// and reload the engine
			// once reloaded it will be present in the DI Helper
			// check DI Helper to see if this is needed
			// if not try to figure if reload is required
			if (DIHelper.getInstance().getEngineProperty(engineId) == null) // if already loaded.. no need to load again
			{
				prop = getEngineDetails(engineId);
				if (prop != null) {
					reloadDB = true;
				}
			} else {
				// this is already a loaded engine
				// engine socket wrapper is not persisted in the cache so we are all set here
				reloadDB = true;
			}
		}

		if (runningInCore || reloadDB) {
			// If the engine has already been loaded, then return it
			// Don't acquire the lock here, because that would slow things down
			if (DIHelper.getInstance().getEngineProperty(engineId) != null) {
				engine = (IEngine) DIHelper.getInstance().getEngineProperty(engineId);
			} else {
				// Acquire the lock on the engine, don't want several calls to try and load the
				// engine at the same time
				classLogger.info("Applying lock for engine {} to pull", Utility.cleanLogString(engineId));
				ReentrantLock lock = null;
				try {
					lock = EngineSyncUtility.getEngineLock(engineId);
					lock.lock();
					classLogger.info("Engine {} is locked", Utility.cleanLogString(engineId));

					// Need to do a double check here,
					// so if a different thread was waiting for the engine to load,
					// it doesn't go through this process again
					if (DIHelper.getInstance().getEngineProperty(engineId) != null) {
						return (IEngine) DIHelper.getInstance().getEngineProperty(engineId);
					}

					if (pullIfNeeded && ClusterUtil.IS_CLUSTER) {
						ClusterUtil.pullEngine(engineId);
					}

					// Now that the engine has been pulled, grab the smss file
					smssFile = (String) DIHelper.getInstance().getEngineProperty(engineId + "_" + Constants.STORE);

					// Start up the engine using the details in the smss
					if (smssFile != null) {
						// actual load engine process
						engine = loadEngine(smssFile, Utility.loadProperties(smssFile));
					} else if (prop != null) {
						engine = loadEngine(null, prop);
					} else {
						classLogger.info("There is no SMSS File for the engine {}...",
								Utility.cleanLogString(engineId));
					}

					// add start with check because the insights RDBMS has the id
					// security_InsightsRDBMS
					if (!SystemDefaultEngines.valueStartsWith(engineId,
							SystemDefaultEngines.getDatabaseIgnoreSecurity())) {
						Map<String, String> envMap = System.getenv();
						if (envMap.containsKey(ZKClient.ZK_SERVER)
								|| envMap.containsKey(ZKClient.ZK_SERVER.toUpperCase())) {
							if (ClusterUtil.LOAD_ENGINES_LOCALLY) {
								// Only publish if actually loading on this box
								// TODO >>>timb: this logic only works insofar as we are assuming a user-based
								// docker layer in addition to the app containers
								String host = "unknown";

								if (envMap.containsKey(ZKClient.HOST)) {
									host = envMap.get(ZKClient.HOST);
								}

								if (envMap.containsKey(ZKClient.HOST.toUpperCase())) {
									host = envMap.get(ZKClient.HOST.toUpperCase());
								}

								// we are in business
								ZKClient client = ZKClient.getInstance();
								client.publishDB(engineId + "@" + host);
							}
						}
					}
				} finally {
					if (lock != null) {
						lock.unlock();
						classLogger.info("Engine {} is unlocked", Utility.cleanLogString(engineId));
					}
				}
			}
		} else {
			// send the information of engine to the smssfile to the socket
			// this is happening on the socket side
			engine = new EngineSocketWrapper(engineId,
					(SocketServerHandler) DIHelper.getInstance().getLocalProp("SSH"));
		}
		return engine;
	}

	/**
	 * Changes the value for one key in a properties file, adding the key at the end
	 * when no line starts with it.
	 *
	 * @param filePath       the properties file
	 * @param keyToAlter     the key to change
	 * @param valueToProvide the key's new value as plain text, written escaped
	 * @throws IOException when the file cannot be read or replaced
	 * @see #changePropertiesFileValue(String, Map, boolean)
	 */
	public static void changePropertiesFileValue(String filePath, String keyToAlter, String valueToProvide)
			throws IOException {
		changePropertiesFileValue(filePath, keyToAlter, valueToProvide, false);
	}

	/**
	 * Changes the value for one key in a properties file, adding the key at the end
	 * when no line has it.
	 *
	 * @param filePath       the properties file
	 * @param keyToAlter     the key to change
	 * @param valueToProvide the key's new value as plain text, written escaped
	 * @param contains       whether a line matches when it contains the key
	 *                       anywhere, rather than when it starts with the key
	 * @throws IOException when the file cannot be read or replaced
	 * @see #changePropertiesFileValue(String, Map, boolean)
	 */
	public static void changePropertiesFileValue(String filePath, String keyToAlter, String valueToProvide,
			boolean contains) throws IOException {
		Map<String, String> keyToNewValue = new HashMap<>();
		keyToNewValue.put(keyToAlter, valueToProvide);
		changePropertiesFileValue(filePath, keyToNewValue, contains);
	}

	/**
	 * Changes the values for several keys in a properties file. A line for a key is
	 * rewritten as the key, a tab and the new value; a key no line has is added at
	 * the end. Each value is written escaped ({@link Utility#escapePropertyValue}),
	 * so it reads back exactly as given and can never add a line of its own. With
	 * {@code contains}, a line matches when it contains the key, otherwise when it
	 * starts with the key and a tab or space. The file is replaced whole, so a
	 * write that fails leaves it as it was.
	 *
	 * @param filePath      the properties file
	 * @param keyToNewValue the keys to change, with their new values as plain text
	 * @param contains      whether a line matches when it contains a key anywhere,
	 *                      rather than when it starts with the key
	 * @throws IOException when the file cannot be read or replaced
	 */
	public static void changePropertiesFileValue(String filePath, Map<String, String> keyToNewValue, boolean contains)
			throws IOException {
		File file = new File(filePath);
		List<String> lines = readPropertiesFileLines(file);

		List<String> newLines = new ArrayList<>(lines.size() + keyToNewValue.size());
		Set<String> updatedKeys = new HashSet<>();
		for (String line : lines) {
			// A line takes the value of the first key it matches; every other line is
			// kept as it is
			String matchedKey = keyToNewValue.keySet().stream()
					.filter(key -> contains ? line.contains(key) : lineStartsWithKey(line, key)).findFirst()
					.orElse(null);
			if (matchedKey == null) {
				newLines.add(line);
			} else {
				newLines.add(propertyLine(matchedKey, keyToNewValue.get(matchedKey)));
				updatedKeys.add(matchedKey);
			}
		}
		for (Map.Entry<String, String> entry : keyToNewValue.entrySet()) {
			if (!updatedKeys.contains(entry.getKey())) {
				newLines.add(propertyLine(entry.getKey(), entry.getValue()));
			}
		}

		replacePropertiesFileLines(file, newLines);
	}

	/**
	 * Adds keys to a properties file, each written as the key, a tab and its
	 * escaped value ({@link Utility#escapePropertyValue}), right after the line for
	 * another key, or after a blank line at the end when no line has that key.
	 * Every line already in the file is kept. The file is replaced whole, so a
	 * write that fails leaves it as it was.
	 *
	 * @param propertiesFile the properties file
	 * @param locInFile      the key whose line the new keys follow, or null to add
	 *                       them at the end
	 * @param mods           the keys to add, with their values as plain text
	 * @throws IOException when the file cannot be read or replaced
	 */
	public static void addKeysAtLocationIntoPropertiesFile(String propertiesFile, String locInFile,
			Map<String, String> mods) throws IOException {
		File file = new File(propertiesFile);
		List<String> lines = readPropertiesFileLines(file);
		List<String> addedLines = mods.entrySet().stream().map(entry -> propertyLine(entry.getKey(), entry.getValue()))
				.toList();

		List<String> newLines = new ArrayList<>(lines.size() + addedLines.size() + 1);
		boolean found = false;
		for (String line : lines) {
			newLines.add(line);
			if (locInFile != null && lineStartsWithKey(line, locInFile)) {
				found = true;
				newLines.addAll(addedLines);
			}
		}
		if (!found) {
			newLines.add("");
			newLines.addAll(addedLines);
		}

		replacePropertiesFileLines(file, newLines);
	}

	/**
	 * One line of a properties file: the key, a tab and the escaped value.
	 *
	 * @param key   the key
	 * @param value the value as plain text
	 * @return the line
	 */
	private static String propertyLine(String key, String value) {
		return key + "\t" + Utility.escapePropertyValue(value);
	}

	/**
	 * Whether a properties file line is the line for a key: it starts with the key
	 * and a tab or space.
	 *
	 * @param line the line
	 * @param key  the key, compared as written
	 * @return whether the line is the key's
	 */
	private static boolean lineStartsWithKey(String line, String key) {
		return line.startsWith(key + "\t") || line.startsWith(key + " ");
	}

	/**
	 * Reads every line of a properties file, in the default charset.
	 *
	 * @param file the properties file
	 * @return its lines in order, without their line endings
	 * @throws IOException when the file cannot be read
	 */
	private static List<String> readPropertiesFileLines(File file) throws IOException {
		List<String> lines = new ArrayList<>();
		try (FileReader fr = new FileReader(file); BufferedReader reader = new BufferedReader(fr)) {
			String line;
			while ((line = reader.readLine()) != null) {
				lines.add(line);
			}
		} catch (IOException e) {
			classLogger.error("Failed to read properties file {}: {}", file, e.getMessage(), e);
			throw e;
		}
		return lines;
	}

	/**
	 * Replaces a properties file with these lines, each ending in a line feed, in
	 * the default charset. The lines go to a temporary file in the same folder,
	 * which is then moved over the file, so the file is always either all old or
	 * all new: a write that fails part way, such as on a full disk, leaves the old
	 * file as it was. The file keeps its POSIX permissions, and a symbolic link to
	 * it stays a link.
	 *
	 * @param file  the properties file, which must exist
	 * @param lines the lines to write, without their line endings
	 * @throws IOException when the temporary file cannot be written or moved
	 */
	private static void replacePropertiesFileLines(File file, List<String> lines) throws IOException {
		// The real path, so a symbolic link is followed and not replaced
		Path target = file.toPath().toRealPath();
		Path temporary = null;
		try {
			// The name ends in .tmp, so the smss file watchers ignore it
			temporary = Files.createTempFile(target.getParent(), target.getFileName() + ".", ".tmp");
			StringBuilder content = new StringBuilder();
			for (String line : lines) {
				content.append(line).append('\n');
			}
			Files.write(temporary, content.toString().getBytes(Charset.defaultCharset()));
			// A new temporary file can be read by its owner only
			if (target.getFileSystem().supportedFileAttributeViews().contains("posix")) {
				Files.setPosixFilePermissions(temporary, Files.getPosixFilePermissions(target));
			}

			try {
				Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
			} catch (AtomicMoveNotSupportedException e) {
				Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
			}
		} catch (IOException e) {
			classLogger.error("Failed to write properties file {}: {}", file, e.getMessage(), e);
			throw e;
		} finally {
			// The move took the temporary file when it worked, so this only clears up
			// after a failure
			if (temporary != null) {
				try {
					Files.deleteIfExists(temporary);
				} catch (IOException e) {
					classLogger.warn("Failed to delete temporary file {}: {}", temporary, e.getMessage(), e);
				}
			}
		}
	}

	/**
	 * Registers the engine an smss file describes, unless it is registered already:
	 * reads its id from the file, records the smss path and adds the engine to the
	 * security database, and a database's metadata to the local master database, as
	 * the platform's own work with no user. The engine watchers call this at start
	 * up and the cluster calls it after pulling an engine.
	 *
	 * @param newFile       the smss file name
	 * @param folderToWatch the folder that holds it
	 * @return the engine id, or null when the file cannot be read
	 */
	public static String catalogEngine(String newFile, String folderToWatch) {
		String engines = DIHelper.getInstance().getEngineProperty(Constants.ENGINES) + "";
		String engineId = null;
		try {
			Properties prop = Utility
					.loadProperties(Utility.normalizePath(folderToWatch) + "/" + Utility.normalizePath(newFile));
			if (prop == null) {
				throw new NullPointerException("Unable to find/load properties file '" + newFile + "'");
			}
			engineId = prop.getProperty(Constants.ENGINE);
			if (engines.startsWith(engineId) || engines.contains(";" + engineId + ";")
					|| engines.endsWith(";" + engineId)) {
				classLogger.debug("Engine {}<>{} is already loaded...", folderToWatch, newFile);
			} else {
				String filePath = folderToWatch + "/" + newFile;
				catalogEngineByType(filePath, prop, engineId);
			}
		} catch (Exception e) {
			classLogger.error("Failed to catalog engine from SMSS file {} in {}", newFile, folderToWatch, e);
		}

		return engineId;
	}

	/**
	 * Registers the project an smss file describes as a private project, unless it
	 * is registered already.
	 *
	 * @param newFile       the smss file name
	 * @param folderToWatch the folder that holds it
	 * @return the project id, or null when the file cannot be read
	 * @see #catalogProject(String, String, boolean)
	 */
	public static String catalogProject(String newFile, String folderToWatch) {
		return catalogProject(newFile, folderToWatch, false);
	}

	/**
	 * Registers the project an smss file describes, unless it is registered
	 * already: reads its id from the file, records the smss path and the project
	 * id, and adds the project to the security database, public or not, as the
	 * platform's own work with no user. The project watcher calls this at start up,
	 * public for the platform apps, and the cluster calls it after pulling a
	 * project.
	 *
	 * @param newFile       the smss file name
	 * @param folderToWatch the folder that holds it
	 * @param global        whether the project is public
	 * @return the project id, or null when the file cannot be read
	 */
	public static String catalogProject(String newFile, String folderToWatch, boolean global) {
		String projects = DIHelper.getInstance().getProjectProperty(Constants.PROJECTS) + "";
		String projectId = null;
		try {
			String smssFile = Utility.normalizePath(folderToWatch) + "/" + Utility.normalizePath(newFile);
			Properties prop = Utility.loadProperties(smssFile);

			projectId = prop.getProperty(Constants.PROJECT);

			if (projects.startsWith(projectId) || projects.contains(";" + projectId + ";")
					|| projects.endsWith(";" + projectId)) {
				classLogger.debug("Project {}<>{} is already loaded...", folderToWatch, newFile);
			} else {
				String fileName = folderToWatch + "/" + newFile;
				DIHelper.getInstance().setProjectProperty(projectId + "_" + Constants.STORE, fileName);

				String projectNames = (String) DIHelper.getInstance().getProjectProperty(Constants.PROJECTS);
				if (!(projects.startsWith(projectId) || projects.contains(";" + projectId + ";")
						|| projects.endsWith(";" + projectId))) {
					projectNames = projectNames + ";" + projectId;
					DIHelper.getInstance().setProjectProperty(Constants.PROJECTS, projectNames);
				}

				SecurityProjectUtils.addProject(projectId, global, null);
			}
		} catch (Exception e) {
			classLogger.error("Failed to catalog project from smss file {}/{}", folderToWatch, newFile, e);
		}

		return projectId;
	}

	/**
	 * Registers an engine in DIHelper from its smss (its smss path, type and id),
	 * syncs a database engine's metadata to the local master database, and adds the
	 * engine to the security database.
	 *
	 * @param smssFilePath the path of the engine's smss file
	 * @param smssProp     the contents of the smss file, whose engine class gives
	 *                     the type; when the class cannot be created, only the smss
	 *                     path is registered
	 * @param engineId     the engine
	 */
	public static void catalogEngineByType(String smssFilePath, Properties smssProp, String engineId) {
		String engines = DIHelper.getInstance().getEngineProperty(Constants.ENGINES) + "";

		boolean syncToLocalMaster = false;

		DIHelper.getInstance().setEngineProperty(engineId + "_" + Constants.STORE, smssFilePath);
		IEngine.CATALOG_TYPE engineType = null;
		String rawType = smssProp.get(Constants.ENGINE_TYPE).toString();
		try {
			IEngine emptyClass = (IEngine) Class.forName(rawType).getDeclaredConstructor().newInstance();
			engineType = emptyClass.getCatalogType();
			// FOR NOW
			// PGVECTOR IS A DATABASE ENGINE
			// BUT NO OWL
			if (emptyClass instanceof IDatabaseEngine && !(emptyClass instanceof IVectorDatabaseEngine)) {
				syncToLocalMaster = true;
			}
		} catch (Exception e) {
			classLogger.error("Unknown class name '{}' in smss file '{}': {}", rawType, smssFilePath, e.getMessage(),
					e);
		}
		if (engineType == null) {
			return;
		}

		DIHelper.getInstance().setEngineProperty(engineId + "_" + Constants.TYPE, engineType);
		String engineNames = (String) DIHelper.getInstance().getEngineProperty(Constants.ENGINES);
		if (!(engines.startsWith(engineId) || engines.contains(";" + engineId + ";")
				|| engines.endsWith(";" + engineId))) {
			engineNames = engineNames + ";" + engineId;
			DIHelper.getInstance().setEngineProperty(Constants.ENGINES, engineNames);
		}

		classLogger.info("Loading engine {} of type = {}", engineId, engineType);
		if (syncToLocalMaster) {
			// sync up the engine metadata now
			synchronizeEngineMetadata(engineId);
		}
		SecurityEngineUtils.addEngine(engineId, null);
	}

	/**
	 * Adds a database engine's metadata to the local master database when the local
	 * master's copy is missing or differs from the engine's OWL file.
	 *
	 * @param engineId the engine id
	 */
	public static void synchronizeEngineMetadata(String engineId) {
		/*
		 * This determines when it is necessary to add an engine into the local master
		 * database
		 * 
		 * Logical Flow
		 * 
		 * 1) Get timestamp of the engine within local master -> call this time_local 2)
		 * Get timestamp of last engine update, stored on engine's OWL file -> call this
		 * time_engine 3) If time_local is equal to time_engine, local master is up to
		 * date 4) In all other conditions, add the engine to the local master -> all
		 * other conditions means if either time_local or time_engine are null or if
		 * they do not equal
		 * 
		 * Note: that after the local master has the engine added, the timestamp in the
		 * local master is set to be equal to that in the engine's OWL file (if the
		 * engine's OWL file time stamp is null, it is set to the time when this routine
		 * started running)
		 */

		// generate the appropriate query to execute on the local master engine to get
		// the time stamp
		String smssFile = DIHelper.getInstance().getEngineProperty(engineId + "_" + Constants.STORE) + "";

		// this has all the details
		// the engine file is primarily the SMSS that is going to be utilized for the
		// purposes of retrieving all the data
		Properties prop = Utility.loadProperties(smssFile);

		String rawType = prop.get(Constants.ENGINE_TYPE).toString();
		if (rawType.contains("AppEngine")) {
			// this engine has no data! it is just a collection of insights
			// nothing to synchronize into local master
			return;
		}

		// TODO: NEED TO STILL BUILD THIS OUT!
		if (rawType.contains("RemoteSemossEngine")) {
			return;
		}

		DateFormat df = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS");
		Date rdbmsDate = MasterDatabaseUtility.getEngineDate(engineId);
		File owlFile = SmssUtilities.getOwlFile(smssFile, prop);
		if (owlFile == null) {
			classLogger.warn("Engine {} does not have an OWL file", SmssUtilities.getUniqueName(prop));
			return;
		}
		// block for removal in future version
		// required for assets in engine
		// since we might not have the engine loaded yet
		{
			if (!owlFile.exists()) {
				// try the old location
				String engineName = prop.getProperty(Constants.ENGINE_ALIAS);
				String engineBaseFolder = EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.DATABASE,
						engineId, engineName);
				String legacyLocation = engineBaseFolder + "/" + owlFile.getName();
				File legacyOwlFile = new File(legacyLocation);
				if (legacyOwlFile.exists() && legacyOwlFile.isFile()) {
					owlFile = legacyOwlFile;
				}
			}
		}
		String engineDbTime = df.format(new Date(owlFile.lastModified()));

		// 4) perform the necessary additions if the time stamps do not equal
		// this is broken out into 2 separate parts
		// 4.1) the local master doesn't have a time stamp
		// which means the engine is not present
		// -> i.e. we do not need to remove the engine and re-add it
		// 4.2) the time is present and we need to remove anything relating the engine
		// that was in the engine and then re-add it
		String engineRdbmsDbTime = "Dummy";
		if (rdbmsDate != null) {
			engineRdbmsDbTime = df.format(rdbmsDate);
		}

		if (rdbmsDate == null) {
			AddToMasterDB adder = new AddToMasterDB();
			// logic to register the engine into the local master
			adder.registerEngineLocal(smssFile, prop);
		} else if (!engineRdbmsDbTime.equalsIgnoreCase(engineDbTime)) {
			// if it has a time stamp, it means it was previously in local master
			// logic to delete an engine from the local master
			DeleteFromMasterDB remover = new DeleteFromMasterDB();
			remover.deleteEngineRDBMS(engineId);
			// logic to add the engine into the local master
			AddToMasterDB adder = new AddToMasterDB();
			adder.registerEngineLocal(smssFile, prop);
		}

		// clear the caching of engine metadata
		EngineSyncUtility.clearEngineCache(engineId);
	}

	/**
	 * Reads an engine's original smss values, and its OWL, through the socket
	 * server this process serves engines from.
	 * 
	 * @param engineId the engine id
	 * @return the smss values, or null when they cannot be read
	 */
	public static Properties getEngineDetails(String engineId) {
		// get the engine properties file
		// get the engine owl file
		// set the owl file location and start up

		CaseInsensitiveProperties prop = null;
		try {
			SocketServerHandler ssh = (SocketServerHandler) DIHelper.getInstance().getLocalProp("SSH");
			PayloadStruct ps = new PayloadStruct();
			ps.epoc = "t1";
			ps.operation = ps.operation.ENGINE;
			ps.objId = engineId;
			ps.methodName = "getOrigProp";
			ps.longRunning = true;
			ps.response = false;
			ps.payloadClasses = new Class[] {};

			PayloadStruct response = ssh.writeResponse(ps);
			prop = (CaseInsensitiveProperties) response.payload[0];

			// get the owl file and replace into properties
			ps = new PayloadStruct();
			ps.epoc = "t2";
			ps.operation = ps.operation.ENGINE;
			ps.objId = engineId;
			ps.methodName = "getOwl";
			ps.longRunning = true;
			ps.response = false;
			ps.payloadClasses = new Class[] {};

			response = ssh.writeResponse(ps);
			String owl = response.payload[0] + "";

			// find if the properties has a reload db on it
			boolean reload = false;
			if (prop.containsKey(Settings.LOAD_DB_ON_SOCKET)) {
				reload = prop.getProperty(Settings.LOAD_DB_ON_SOCKET).equalsIgnoreCase("True");
			}
			if (reload) {
				// write the owl file
				// replace it in the properties
				// write the properties file or not
				// return the properties
				String baseFolder = Utility.getDIHelperProperty(Constants.BASE_FOLDER);
				File engineDir = new File(Utility.childPath(
						Utility.normalizeParam(baseFolder) + File.separator + "engines", engineId, "engine id"));
				if (!engineDir.exists()) {
					engineDir.mkdirs();
				}

				File owlFile = new File(Utility.childPath(engineDir.getAbsolutePath(), engineId + ".owl", "engine id"));
				// engine owlFileName
				FileUtils.writeStringToFile(owlFile, owl);
				prop.replace(Constants.OWL, owlFile.getAbsolutePath());
			}
		} catch (Exception ex) {
			classLogger.error("Failed to read engine metadata from SMSS file: {}", ex.getMessage(), ex);
		}

		return prop;
	}

	/**
	 * Builds the classpath for a spawned Java worker: the insight folder, the
	 * webapp's {@code WEB-INF/lib/*} and each class folder on the webapp class
	 * loader, such as {@code WEB-INF/classes}.
	 *
	 * @param insightFolder the worker's working directory, placed first on the
	 *                      classpath
	 * @return the classpath in double quotes, joined with the platform path
	 *         separator
	 */
	public static String getCP(String insightFolder) {
		boolean win = System.getProperty("os.name").toLowerCase().contains("win");
		List<String> entries = new ArrayList<>();
		entries.add(insightFolder);

		boolean webinfLibAdded = false;
		URL[] urls = ((URLClassLoader) Utility.class.getClassLoader()).getURLs();
		for (URL url : urls) {
			String path = URLDecoder.decode(url.getFile().replaceFirst("/", ""), StandardCharsets.UTF_8);
			if (!win) {
				path = "/" + path;
			}
			if (path.endsWith(".jar")) {
				if (!webinfLibAdded && path.contains("WEB-INF/lib")) {
					entries.add(path.substring(0, path.lastIndexOf('/')) + "/*");
					webinfLibAdded = true;
				}
			} else if (!path.contains("WEB-INF/lib")) {
				entries.add(path.endsWith("/") ? path.substring(0, path.length() - 1) : path);
			}
		}
		return "\"" + String.join(win ? ";" : ":", entries) + "\"";
	}

	/**
	 * Compiles the Java files under {@code folder/java}, skipping hidden folders,
	 * into {@code folder/classes}.
	 *
	 * @param folder    the project or insight folder
	 * @param classpath the classpath to compile against
	 * @return the compiler's status, or -1 when there is nothing to compile
	 */
	public static int compileJava(String folder, String classpath) {
		return compileJava(folder, folder + "/classes", classpath);
	}

	/**
	 * {@link #compileJava(String, String)} into a folder of the caller's choice.
	 *
	 * @param folder       the folder holding the java folder
	 * @param outputFolder where the classes and the compile output are written
	 * @param classpath    the classpath to compile against
	 * @return the compiler's status, or -1 when there is nothing to compile
	 */
	public static int compileJava(String folder, String outputFolder, String classpath) {
		int status = -1;

		String javaFolder = folder + "/java";
		Path path = Paths.get(Utility.normalizePath(javaFolder));

		if (Files.isDirectory(path)) {
			classLogger.info("Compiling Java in Folder {}", javaFolder);
			try (Stream<Path> p = Files.walk(path, FileVisitOption.FOLLOW_LINKS)) {
				List<File> files = p.filter(Files::isRegularFile).map(Path::toAbsolutePath)
						.filter(InternalUtility::isJavaFile).filter(s -> !fileInRelativeHiddenDirectory(s, path))
						.map(Path::toFile).collect(Collectors.toList());

				if (files.size() > 0) {
					status = compileJava(files, outputFolder, classpath);
				}
			} catch (IOException e) {
				classLogger.error("Failed to compile Java source files: {}", e.getMessage(), e);
			}
			classLogger.info("Done compiling Java in Folder {}", javaFolder);
		}

		return status;
	}

	/**
	 * Compiles Java files into {@code outputFolder}. What the compiler reports is
	 * written to {@code compileerror.out} in that folder, which replaces the file of
	 * the compile before.
	 *
	 * @param files        the Java files to compile
	 * @param outputFolder the folder the classes and {@code compileerror.out} go into
	 * @param classpath    the classpath to compile against, with or without double
	 *                     quotes around it; entries that do not exist are left out
	 * @return 0 when the compile worked, or -1 when it did not
	 * @throws IOException when the output folder or {@code compileerror.out} cannot
	 *                     be created or written
	 */
	private static int compileJava(List<File> files, String outputFolder, String classpath) throws IOException {
		Files.createDirectories(Paths.get(Utility.normalizePath(outputFolder)));

		List<String> options = new ArrayList<>();
		options.add("-d");
		options.add(outputFolder);
		options.add("-proc:none");
		options.add("-g:source,lines,vars");
		options.add("-Xlint:all");

		DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
		JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
		if (compiler == null) {
			throw new NullPointerException("Could not find the java compiler");
		}

		StandardJavaFileManager fileManager = compiler.getStandardFileManager(diagnostics, null, null);
		// add the clss path to the file manager
		String cp = classpath;
		// remove quotes if they exist
		if (cp.startsWith("\"") && cp.endsWith("\"")) {
			cp = cp.substring(1, cp.length() - 1);
		}
		List<File> classpathFiles = Arrays.stream(cp.split(File.pathSeparator)).map(File::new).filter(File::exists)
				.collect(Collectors.toList());
		try {
			fileManager.setLocation(StandardLocation.CLASS_PATH, classpathFiles);
		} catch (IOException e) {
			throw new RuntimeException("Failed to set classpath", e);
		}

		Iterable<? extends JavaFileObject> compilationUnits = fileManager.getJavaFileObjectsFromFiles(files);

		Path error = Paths.get(Utility.normalizePath(outputFolder), "compileerror.out");
		Files.deleteIfExists(error);

		try (OutputStream os = Files.newOutputStream(error)) {
			return compileJava(os, compiler, fileManager, diagnostics, options, compilationUnits,
					Paths.get(Utility.normalizePath(outputFolder)), files);
		}
	}

	/**
	 * Runs the compiler and writes what it reports, followed by the project
	 * sandbox's notices ({@link #logSandboxNotices}) when the compile worked. The
	 * file manager and the output are closed at the end.
	 *
	 * @param os               where the report is written, as UTF-8
	 * @param compiler         the compiler
	 * @param fileManager      finds the classes to compile against
	 * @param diagnostics      collects the errors and warnings of the compile
	 * @param options          the compiler options
	 * @param compilationUnits the source files, as the compiler takes them
	 * @param classesFolder    the folder the classes are compiled into
	 * @param sources          the same source files, to name in the notices
	 * @return 0 when the compile worked, or -1 when it did not
	 * @throws IOException when the file manager cannot be closed or the compiled
	 *                     classes cannot be read
	 */
	private static int compileJava(OutputStream os, JavaCompiler compiler, StandardJavaFileManager fileManager,
			DiagnosticCollector<JavaFileObject> diagnostics, List<String> options,
			Iterable<? extends JavaFileObject> compilationUnits, Path classesFolder, List<File> sources)
			throws IOException {

		try (fileManager;
				PrintWriter pw = new PrintWriter(
						new BufferedWriter(new OutputStreamWriter(os, StandardCharsets.UTF_8)))) {
			boolean hold = compiler.getTask(pw, fileManager, diagnostics, options, null, compilationUnits).call();

			pw.flush();
			logDiagnostics(diagnostics.getDiagnostics(), pw);
			if (hold) {
				logSandboxNotices(classesFolder, sources, pw);
			}

			return hold ? 0 : -1;
		}
	}

	/**
	 * Whether a file is in a hidden folder, which is one whose name starts with a
	 * dot. The folders from the file up to the given folder are checked, with the
	 * given folder itself.
	 *
	 * @param file   the file
	 * @param folder the folder to stop at
	 * @return whether any of them is hidden
	 */
	private static boolean fileInRelativeHiddenDirectory(Path file, Path folder) {
		do {
			file = file.getParent();

			if (file == null) {
				break;
			}

			// this is not applicable to windows, but is the current behavior in
			// GitAssetUtils.listAssets(String, String, String, List<String>, List<String>)
			if (file.getFileName().toString().startsWith(".")) {
				return true;
			}

		} while (!file.equals(folder));

		return false;
	}

	/**
	 * Whether a file is Java source, by its {@code java} extension.
	 *
	 * @param path the file
	 * @return whether its extension is {@code java}
	 */
	private static boolean isJavaFile(Path path) {
		return FilenameUtils.getExtension(path.toString()).equals("java");
	}

	/**
	 * Writes each error and warning of a compile on its own line, with its kind,
	 * source file, line number and message.
	 *
	 * @param diagnostics what the compiler reported
	 * @param pw          the compile output
	 */
	private static void logDiagnostics(List<Diagnostic<? extends JavaFileObject>> diagnostics, PrintWriter pw) {
		for (Diagnostic<? extends JavaFileObject> x : diagnostics) {
			if (x.getSource() != null) {
				pw.println("[" + x.getKind().toString() + "] " + x.getSource().toUri() + ":" + x.getLineNumber() + " - "
						+ x.getMessage(Locale.getDefault()));
			} else {
				pw.println("[" + x.getKind().toString() + "] 'NO-SOURCE-MESSAGE':" + x.getLineNumber() + " - "
						+ x.getMessage(Locale.getDefault()));
			}
			pw.flush();
		}
	}

	/**
	 * Adds a line to the compile output, in the compiler's own format, for each
	 * call in the classes just compiled that the project sandbox treats
	 * differently: a security question that is deprecated in custom reactors is a
	 * warning, and a call that throws when it runs is an error. Each line names the
	 * call to make instead when there is one. Classes whose source was not part of
	 * this compile are left out.
	 *
	 * @param classesFolder the folder the classes were compiled into
	 * @param sources       the source files that were compiled
	 * @param pw            the compile output
	 * @throws IOException when the classes folder cannot be read
	 */
	private static void logSandboxNotices(Path classesFolder, List<File> sources, PrintWriter pw) throws IOException {
		List<Path> classFiles;
		try (Stream<Path> walk = Files.walk(classesFolder)) {
			classFiles = walk.filter(file -> file.toString().endsWith(".class")).sorted().toList();
		}
		for (Path classFile : classFiles) {
			List<SemossClassLoader.CompileNotice> notices;
			try {
				notices = SemossClassLoader.compileNotices(Files.readAllBytes(classFile));
			} catch (IllegalArgumentException | ArrayIndexOutOfBoundsException e) {
				classLogger.warn("Could not read {} for the compile notices: {}", classFile, e.getMessage());
				continue;
			}
			for (SemossClassLoader.CompileNotice notice : notices) {
				File source = compiledSource(notice.source(), sources);
				if (source != null) {
					Diagnostic.Kind kind = notice.refused() ? Diagnostic.Kind.ERROR : Diagnostic.Kind.WARNING;
					pw.println("[" + kind + "] " + source.toURI() + ":" + notice.line() + " - " + notice.message());
				}
			}
		}
		pw.flush();
	}

	/**
	 * The compiled source file a class came from.
	 *
	 * @param source  the source file as a path from the package root
	 * @param sources the source files that were compiled
	 * @return the file, or null when it was not part of the compile
	 */
	private static File compiledSource(String source, List<File> sources) {
		String suffix = "/" + source;
		for (File file : sources) {
			if (file.toURI().getPath().endsWith(suffix)) {
				return file;
			}
		}
		return null;
	}

	/**
	 * Gives the owner and group full access to a folder and everything in it
	 * ({@code chmod -R 770}), on Linux and macOS.
	 *
	 * @param directory the folder
	 * @throws IOException          when chmod fails
	 * @throws InterruptedException when interrupted while waiting for chmod
	 */
	public static void setOwnerAndGroupPermissionsRecursively(File directory) throws IOException, InterruptedException {
		String osName = System.getProperty("os.name").toLowerCase();
		if (!osName.contains("nix") && !osName.contains("nux") && !osName.contains("mac")) {
			return;
		}

		if (directory == null) {
			throw new IllegalArgumentException("Directory cannot be null");
		}

		if (!directory.exists()) {
			throw new IllegalArgumentException("Directory does not exist: " + directory.getAbsolutePath());
		}

		if (!directory.isDirectory()) {
			throw new IllegalArgumentException("The specified file is not a directory: " + directory.getAbsolutePath());
		}

		// Construct the chmod command
		String[] command = { "chmod", "-R", "770", directory.getAbsolutePath() };

		// Use ProcessBuilder to execute the command
		ProcessBuilder processBuilder = new ProcessBuilder(command);
		processBuilder.redirectErrorStream(true); // Merge error stream with input stream

		Process process = processBuilder.start();

		// Capture and log the output
		try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream()))) {
			String line;
			while ((line = reader.readLine()) != null) {
				classLogger.info(line);
			}
		}

		// Wait for the process to complete
		int exitCode = process.waitFor();

		if (exitCode != 0) {
			throw new IOException("Failed to set permissions on " + directory.getAbsolutePath()
					+ ", chmod command exited with code " + exitCode);
		} else {
			classLogger.info("Changed permissions on {} with exit code {}", directory.getAbsolutePath(), exitCode);
		}
	}
}
