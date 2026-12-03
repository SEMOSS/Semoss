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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Works out the automatic dependencies of the engines, agents, automations and
 * apps an admin chooses, from what each has saved: engines' guardrails and smss
 * references, model routers' routes, agents' tools, knowledge, skills, model
 * and subagents, automations' nodes, blocks apps' engines, and the ids in code
 * apps' files. Manual dependencies are kept; a row from before IS_AUTOMATIC
 * that a derived one stands for is replaced. Safe to run again.
 *
 * <p>
 * Every chosen id's type is read before the first item is, so a read that fails
 * ends the call with nothing changed. The items are then read one at a time by
 * {@link CatalogDependencyBackfill}, which opens nothing that was not open and,
 * on a cluster node, removes again each item it had to pull. An item that
 * cannot be read is named in the reply and the rest are still read. An id no
 * item has is named as failed, and an item with nothing to derive, such as a
 * skill, is named as skipped.
 * </p>
 */
public class AdminBackfillCatalogDependenciesReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AdminBackfillCatalogDependenciesReactor.class);

	/** The engine and project ids to sync */
	private static final String CATALOG_IDS_KEY = "catalogIds";

	/** The reply keys that count the items read, in the reply's order */
	private static final List<String> COUNT_KEYS = List.of("engines", "agents", "automations", "blocks", "code");

	public AdminBackfillCatalogDependenciesReactor() {
		this.keysToGet = new String[] { CATALOG_IDS_KEY };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		User user = requireUser();
		if (!SecurityAdminUtils.userIsAdmin(user)) {
			throw new IllegalArgumentException(
					"User is not an admin and does not have access. Please login as an admin");
		}
		List<String> catalogIds = readCatalogIds();
		Map<String, String> typeById = readTypes(catalogIds);

		CatalogDependencyBackfill backfill = CatalogDependencyBackfill.forThisServer();
		Map<String, Integer> counts = new LinkedHashMap<>();
		for (String countKey : COUNT_KEYS) {
			counts.put(countKey, 0);
		}
		List<String> failed = new ArrayList<>();
		List<String> skipped = new ArrayList<>();
		for (String catalogId : catalogIds) {
			String catalogType = typeById.get(catalogId);
			if (catalogType == null) {
				classLogger.warn("Backfill could not read {}: no engine or project has the id",
						Utility.cleanLogString(catalogId));
				failed.add(catalogId);
				continue;
			}
			String countKey = countKeyOf(catalogType);
			if (countKey == null) {
				skipped.add(catalogId);
				continue;
			}
			try {
				backfill.resync(user, catalogId, catalogType);
				counts.merge(countKey, 1, Integer::sum);
			} catch (Exception e) {
				classLogger.warn("Backfill could not record the dependencies of {}", Utility.cleanLogString(catalogId),
						e);
				failed.add(catalogId);
			}
		}
		Map<String, Object> result = new LinkedHashMap<>(counts);
		result.put("failed", failed);
		result.put("skipped", skipped);
		return new NounMetadata(result, PixelDataType.MAP);
	}

	/**
	 * The ids the call names, trimmed and each once, in the order given.
	 *
	 * @return the ids
	 * @throws IllegalArgumentException when the call names none
	 */
	private List<String> readCatalogIds() {
		Set<String> ids = new LinkedHashSet<>();
		GenRowStruct values = this.store.getGenRowStruct(CATALOG_IDS_KEY);
		if (values != null) {
			for (String value : values.getAllStrValues()) {
				String id = ValueUtils.trimToNull(value);
				if (id != null) {
					ids.add(id);
				}
			}
		}
		if (ids.isEmpty()) {
			throw new IllegalArgumentException("Choose at least one engine or project to sync");
		}
		return new ArrayList<>(ids);
	}

	/**
	 * Reads the type of every chosen id before any item is read.
	 *
	 * @param catalogIds the ids
	 * @return each known id's engine type or project type
	 * @throws IllegalStateException when the types cannot be read; nothing is
	 *                               changed then
	 */
	private static Map<String, String> readTypes(List<String> catalogIds) {
		try {
			return CatalogTypes.readTypesOf(catalogIds);
		} catch (RuntimeException e) {
			throw new IllegalStateException(
					"Could not read the types of the items to sync, so nothing was changed: " + e.getMessage(), e);
		}
	}

	/**
	 * The reply key that counts an item of a type, or null for a project type with
	 * nothing to derive.
	 *
	 * @param catalogType an engine type or project type
	 * @return engines, agents, automations, blocks or code, or null
	 */
	private static String countKeyOf(String catalogType) {
		if (!CatalogTypes.isProjectType(catalogType)) {
			return "engines";
		}
		return switch (IProject.PROJECT_TYPE.valueOf(catalogType)) {
		case WORKSPACE -> "agents";
		case AUTOMATION -> "automations";
		case BLOCKS -> "blocks";
		case CODE -> "code";
		default -> null;
		};
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Admin Only: Works out the automatic dependencies of the chosen engines, agents, automations and \
				apps from their saved configuration: guardrails, judge models, vector databases, embedders, router \
				models, agent tools, knowledge, skills, models and subagents, automation steps, blocks app engines \
				and the ids in code apps' files. Manual dependencies are kept. Safe to run again.

				An item that is not open on this server is read from its files without being opened. On a cluster \
				node, an item whose files are not on the node is pulled from cloud storage for the read and removed \
				from the node after it, so the node holds at most one such item at a time.
				""").key(CATALOG_IDS_KEY, key -> key.list(String.class).description(
				"The engine and project ids to sync. Ids with nothing to derive, such as a skill's, are skipped"))
				.output(Map.class,
						"How many engines, agents, automations, blocks apps and code apps were read, the ids that failed, "
								+ "and the ids skipped");
	}
}
