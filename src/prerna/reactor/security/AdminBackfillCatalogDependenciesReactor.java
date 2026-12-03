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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.CatalogDependencyResync;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Works out the automatic dependencies of every engine, agent, automation and
 * app from what each has saved, for items saved before dependencies were
 * derived: engines' guardrails and smss references, model routers' routes,
 * agents' tools, knowledge, skills, model and subagents, automations' nodes,
 * blocks apps' engines, and the ids in code apps' files. Manual dependencies
 * are kept; a row from before IS_AUTOMATIC that a derived one stands for is
 * replaced. Safe to run again. Each item is read by
 * {@link CatalogDependencyResync}, as SyncCatalogDependencies reads one. Every
 * id is listed before the first item is read, so a listing that fails ends the
 * call with nothing changed. An item that cannot be read is named in the reply
 * and the rest are still read.
 */
public class AdminBackfillCatalogDependenciesReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AdminBackfillCatalogDependenciesReactor.class);

	/** Works out and records the automatic dependencies of one catalog item */
	@FunctionalInterface
	private interface ICatalogItemResync {

		/**
		 * Works out the item's automatic dependencies from what it has saved and
		 * records them.
		 *
		 * @param user      who runs the backfill, recorded on each row
		 * @param catalogId the engine id or project id
		 * @throws Exception when the item cannot be read or its dependencies cannot be
		 *                   recorded
		 */
		void resync(User user, String catalogId) throws Exception;
	}

	/**
	 * The items the reply counts under one key
	 *
	 * @param countKey the reply key that holds how many of them were read
	 * @param ids      their ids
	 * @param resync   how one of them is read
	 */
	private record BackfillGroup(String countKey, List<String> ids, ICatalogItemResync resync) {
	}

	public AdminBackfillCatalogDependenciesReactor() {
		this.keysToGet = new String[0];
	}

	@Override
	public NounMetadata execute() {
		User user = requireUser();
		if (!SecurityAdminUtils.userIsAdmin(user)) {
			throw new IllegalArgumentException(
					"User is not an admin and does not have access. Please login as an admin");
		}

		List<BackfillGroup> groups = listItemsToBackfill();
		Map<String, Object> result = new LinkedHashMap<>();
		List<String> failed = new ArrayList<>();
		for (BackfillGroup group : groups) {
			int read = 0;
			for (String catalogId : group.ids()) {
				try {
					group.resync().resync(user, catalogId);
					read++;
				} catch (Exception e) {
					classLogger.warn("Backfill of {} could not record the dependencies of {}", group.countKey(),
							catalogId, e);
					failed.add(catalogId);
				}
			}
			result.put(group.countKey(), read);
		}
		result.put("failed", failed);
		return new NounMetadata(result, PixelDataType.MAP);
	}

	/**
	 * Lists every item the backfill reads, before any of them is read.
	 *
	 * @return the engines, then the agents, automations, blocks apps and code apps
	 * @throws IllegalStateException when the engines, or the projects of one of
	 *                               those types, cannot be listed
	 */
	private static List<BackfillGroup> listItemsToBackfill() {
		try {
			return List.of(
					new BackfillGroup("engines", SecurityEngineUtils.getAllEngineIds(),
							CatalogDependencyResync::resyncEngine),
					projectsOfType("agents", IProject.PROJECT_TYPE.WORKSPACE),
					projectsOfType("automations", IProject.PROJECT_TYPE.AUTOMATION),
					projectsOfType("blocks", IProject.PROJECT_TYPE.BLOCKS),
					projectsOfType("code", IProject.PROJECT_TYPE.CODE));
		} catch (RuntimeException e) {
			throw new IllegalStateException(
					"Could not list the items to backfill, so nothing was changed: " + e.getMessage(), e);
		}
	}

	/**
	 * The projects of one type, each read as {@link CatalogDependencyResync#resync}
	 * reads a project of that type.
	 *
	 * @param countKey    the reply key that holds how many of them were read
	 * @param projectType the project type
	 * @return the group
	 */
	private static BackfillGroup projectsOfType(String countKey, IProject.PROJECT_TYPE projectType) {
		String type = projectType.name();
		return new BackfillGroup(countKey, SecurityProjectUtils.getAllProjectIds(List.of(type)),
				(user, projectId) -> CatalogDependencyResync.resync(user, projectId, type));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().noKeys().description(
				"Admin Only: Works out the automatic dependencies of every engine, agent, automation and app "
						+ "from its saved configuration: guardrails, judge models, vector databases, embedders, router "
						+ "models, agent tools, knowledge, skills, models and subagents, automation steps, blocks app engines "
						+ "and the ids in code apps' files. Manual dependencies are kept. Safe to run again.")
				.output(Map.class,
						"How many engines, agents, automations, blocks apps and code apps were read, and the ids that failed");
	}
}
