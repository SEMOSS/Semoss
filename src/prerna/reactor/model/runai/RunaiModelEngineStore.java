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
package prerna.reactor.model.runai;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.impl.model.runai.RunaiModelGuard;
import prerna.reactor.model.runai.RunaiModelEngineLinks.Link;
import prerna.reactor.model.runai.RunaiModelEngineLinks.ModelEngine;
import prerna.util.EngineSyncUtility;
import prerna.util.InternalUtility;

/**
 * Reads SEMOSS model engine {@code .smss} files without loading them and
 * persists {@code RUNAI_*} links to disk, loaded engine properties, and cluster
 * sync.
 */
final class RunaiModelEngineStore {

	private static final Logger classLogger = LogManager.getLogger(RunaiModelEngineStore.class);

	private RunaiModelEngineStore() {
	}

	static List<ModelEngine> modelEngines() {
		List<ModelEngine> engines = new ArrayList<>();
		for (String engineId : SecurityEngineUtils.getAllEngineIds(List.of(IEngine.CATALOG_TYPE.MODEL.name()))) {
			String path = InternalUtility.getEngineSmssPath(engineId);
			if (path == null || path.isBlank() || !Files.isRegularFile(Path.of(path))) {
				continue;
			}
			try {
				engines.add(RunaiModelEngineLinks.read(engineId, Path.of(path)));
			} catch (IOException | IllegalArgumentException e) {
				classLogger.warn("Cannot read the smss of model engine {}: {}", engineId, e.getMessage());
			}
		}
		return engines;
	}

	static ModelEngine modelEngine(String engineId) {
		return modelEngines().stream().filter(engine -> engine.engineId().equals(engineId)).findFirst()
				.orElseThrow(() -> new IllegalArgumentException("There is no model engine with the id " + engineId));
	}

	static boolean link(ModelEngine engine, Link link) {
		// Every save of this smss holds this lock, so two at once keep both changes
		ReentrantLock lock = EngineSyncUtility.getEngineLock(engine.engineId());
		lock.lock();
		try {
			if (!RunaiModelEngineLinks.writeLink(engine.smss(), link)) {
				return false;
			}
			IEngine loaded = InternalUtility.getLoadedEngine(engine.engineId());
			if (loaded != null) {
				applyToProperties(loaded.getSmssProp(), link);
				applyToProperties(loaded.getOrigSmssProp(), link);
			}
			ClusterUtil.pushEngineSmss(engine.engineId());
			return true;
		} catch (IOException e) {
			throw new IllegalArgumentException(
					"The smss file of " + engine.engineName() + " could not be changed: " + e.getMessage(), e);
		} finally {
			lock.unlock();
		}
	}

	private static void applyToProperties(Properties props, Link link) {
		if (props == null) {
			return;
		}
		props.remove(RunaiModelGuard.WORKLOAD_ID_PROPERTY);
		props.remove(RunaiModelGuard.WORKLOAD_NAME_PROPERTY);
		props.remove(RunaiModelGuard.PROJECT_ID_PROPERTY);
		props.remove(RunaiModelGuard.CLUSTER_ID_PROPERTY);
		props.remove(RunaiModelGuard.TEMPLATE_ID_PROPERTY);
		props.remove(RunaiModelGuard.AUTH_REQUIRED_PROPERTY);
		if (link != null) {
			setIfPresent(props, RunaiModelGuard.WORKLOAD_ID_PROPERTY, link.workloadId());
			setIfPresent(props, RunaiModelGuard.WORKLOAD_NAME_PROPERTY, link.workloadName());
			setIfPresent(props, RunaiModelGuard.PROJECT_ID_PROPERTY, link.projectId());
			setIfPresent(props, RunaiModelGuard.CLUSTER_ID_PROPERTY, link.clusterId());
			setIfPresent(props, RunaiModelGuard.TEMPLATE_ID_PROPERTY, link.templateId());
			if (link.authRequired()) {
				props.setProperty(RunaiModelGuard.AUTH_REQUIRED_PROPERTY, "true");
			}
		}
	}

	private static void setIfPresent(Properties props, String key, String value) {
		if (value != null && !value.isBlank()) {
			props.setProperty(key, value.strip());
		}
	}
}
