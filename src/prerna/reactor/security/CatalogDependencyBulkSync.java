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
package prerna.reactor.security;

import java.io.File;
import java.util.concurrent.locks.ReentrantLock;

import prerna.auth.User;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.impl.SmssUtilities;
import prerna.project.api.IProject;
import prerna.util.Constants;
import prerna.util.EngineSyncUtility;
import prerna.util.EngineUtility;
import prerna.util.InternalUtility;
import prerna.util.ProjectSyncUtility;
import prerna.util.Utility;

/**
 * Works out the automatic dependencies of one engine or project for an admin
 * sync of many items, and leaves this server as it found the item.
 *
 * <p>
 * An item open on this server is read as it is open. Any other item is read
 * from its files without being opened, so a sync starts no engine and opens no
 * project. An agent is read from its database rows and needs no files.
 * </p>
 *
 * <p>
 * On a cluster node, an item that is not open is pulled from cloud storage
 * first, since only an open item's files are kept current. An item whose files
 * were not on the node before the pull is removed from it again once it is
 * read, whether the read worked or not, so a sync over many items holds the
 * files of at most one of them at a time. The item's engine or project lock is
 * held from the first check to the removal, so a user who opens the item in the
 * meantime waits, then pulls it afresh.
 * </p>
 */
final class CatalogDependencyBulkSync {

	/**
	 * Whether this server is a cluster node, which keeps only the items it uses and
	 * pulls the others from cloud storage
	 */
	private final boolean onCluster;

	/**
	 * Creates the reader for a server.
	 *
	 * @param onCluster whether the server is a cluster node
	 */
	CatalogDependencyBulkSync(boolean onCluster) {
		this.onCluster = onCluster;
	}

	/**
	 * The reader for this server.
	 *
	 * @return it, pulling from cloud storage when this server is a cluster node
	 */
	static CatalogDependencyBulkSync forThisServer() {
		return new CatalogDependencyBulkSync(ClusterUtil.IS_CLUSTER);
	}

	/**
	 * Works out and records the automatic dependencies of one engine or project.
	 *
	 * @param user        who runs the sync, recorded on each row
	 * @param catalogId   the engine id or project id
	 * @param catalogType its engine type or project type
	 * @throws IllegalStateException when the item's files cannot be found or its
	 *                               saved configuration cannot be read; nothing is
	 *                               written then
	 * @throws Exception             when its dependencies cannot be recorded
	 */
	void sync(User user, String catalogId, String catalogType) throws Exception {
		if (CatalogTypes.isProjectType(catalogType)) {
			syncProject(user, catalogId, IProject.PROJECT_TYPE.valueOf(catalogType));
		} else {
			syncEngine(user, catalogId, IEngine.CATALOG_TYPE.valueOf(catalogType));
		}
	}

	private void syncEngine(User user, String engineId, IEngine.CATALOG_TYPE engineType) throws Exception {
		if (Utility.isEngineLoaded(engineId)) {
			CatalogDependencySync.syncEngine(user, engineId);
			return;
		}
		ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
		lock.lock();
		try {
			if (Utility.isEngineLoaded(engineId)) {
				CatalogDependencySync.syncEngine(user, engineId);
				return;
			}
			String alias = SecurityEngineUtils.getEngineAliasForId(engineId);
			String engineName = engineId.equals(alias) ? null : alias;
			String uniqueName = SmssUtilities.getUniqueName(engineName, engineId);
			File baseFolder = new File(EngineUtility.getLocalEngineBaseDirectory(engineType));
			File smss = new File(baseFolder, uniqueName + Constants.SEMOSS_EXTENSION);
			boolean removeAfter = false;
			try {
				if (this.onCluster) {
					removeAfter = !smss.isFile();
					ClusterUtil.pullEngine(engineId, engineType);
				}
				requireFile(smss, "engine", engineId);
				CatalogDependencySync.syncEngineFromFiles(user, engineId, engineName, engineType,
						Utility.loadProperties(smss.getAbsolutePath()));
			} finally {
				if (removeAfter) {
					InternalUtility.removeEngineLocally(engineId, new File(baseFolder, uniqueName), smss);
				}
			}
		} finally {
			lock.unlock();
		}
	}

	private void syncProject(User user, String projectId, IProject.PROJECT_TYPE projectType) throws Exception {
		if (!readsFiles(projectType) || Utility.projectLoaded(projectId)) {
			CatalogDependencySync.sync(user, projectId, projectType.name());
			return;
		}
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		try {
			if (Utility.projectLoaded(projectId)) {
				CatalogDependencySync.sync(user, projectId, projectType.name());
				return;
			}
			String projectName = SecurityProjectUtils.getProjectAliasForId(projectId);
			String uniqueName = SmssUtilities.getUniqueName(projectName, projectId);
			File baseFolder = new File(EngineUtility.getLocalEngineBaseDirectory(IEngine.CATALOG_TYPE.PROJECT));
			File smss = new File(baseFolder, uniqueName + Constants.SEMOSS_EXTENSION);
			boolean removeAfter = false;
			try {
				if (this.onCluster) {
					removeAfter = !smss.isFile();
					ClusterUtil.pullProject(projectId);
				}
				requireFile(smss, "project", projectId);
				CatalogDependencySync.syncProjectFromFiles(user, projectId, projectName, projectType);
			} finally {
				if (removeAfter) {
					InternalUtility.removeProjectLocally(projectId, new File(baseFolder, uniqueName), smss);
				}
			}
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Whether the dependencies of a project of this type are read from its files:
	 * an automation's definition, a blocks app's blocks json, a code app's files
	 */
	private static boolean readsFiles(IProject.PROJECT_TYPE projectType) {
		return projectType == IProject.PROJECT_TYPE.AUTOMATION || projectType == IProject.PROJECT_TYPE.BLOCKS
				|| projectType == IProject.PROJECT_TYPE.CODE;
	}

	/**
	 * Refuses to read an item whose smss is not on this server, since reading it
	 * without its files would clear the dependencies it has
	 */
	private static void requireFile(File smss, String kind, String catalogId) {
		if (!smss.isFile()) {
			throw new IllegalStateException("The files of " + kind + " " + catalogId + " are not on this server");
		}
	}
}
