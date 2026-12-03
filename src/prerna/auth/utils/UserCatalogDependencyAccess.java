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
package prerna.auth.utils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import prerna.auth.User;
import prerna.auth.utils.CatalogDependencyReader.CatalogItem;
import prerna.auth.utils.CatalogDependencyReader.DependencyLink;

/**
 * Whether the signed in user has everything a catalog item (an engine or a
 * project) needs: a check of each of its dependencies, all the way down, that
 * answers as a list of what is missing and not as a graph.
 *
 * <p>
 * A dependency is covered when the user can use it themselves: they have a
 * level on it, or it is public ({@link CurrentPermissionLevel}). One they
 * cannot use is still covered when it gives a delegated permission to the
 * catalog item that depends on it, or to the app or agent whose code is behind
 * a chain of engines that reaches it, as the engine access check lets those
 * calls through. It is then listed as delegated. A dependency covered neither
 * way is missing.
 * </p>
 *
 * <p>
 * What a covered dependency depends on is checked in turn. Nothing below a
 * missing one is read. A dependency the user has no access to and that is not
 * discoverable is private: its id and type are listed, and not its name.
 * </p>
 */
public final class UserCatalogDependencyAccess {

	private static final String ENGINE = "ENGINE";
	private static final String PROJECT = "PROJECT";

	/**
	 * A dependency the user cannot use themselves.
	 *
	 * @param link          the link that needs it, from the catalog item that
	 *                      depends on it
	 * @param delegatedToId the id of the app, agent or engine the dependency gives
	 *                      a delegated permission to; null when it gives none, so
	 *                      the dependency is missing
	 */
	private record UnusableDependency(DependencyLink link, String delegatedToId) {
	}

	private UserCatalogDependencyAccess() {

	}

	/**
	 * Checks every dependency of a catalog item the user can view, all the way
	 * down.
	 *
	 * @param user        the signed in user
	 * @param catalogId   the engine or project
	 * @param catalogType its engine type or project type
	 * @return {@code ready}, whether nothing is missing; {@code missing}, each
	 *         dependency the user cannot use and nothing covers; and
	 *         {@code delegated}, each one they cannot use themselves that a
	 *         delegated permission covers, with {@code delegatedTo}, the id of the
	 *         app, agent or engine that holds it. Each has its {@code id},
	 *         {@code kind}, {@code type}, {@code isPrivate}, its {@code name} when
	 *         it is not private, {@code neededBy}, the id of the catalog item that
	 *         depends on it, and {@code role}, why
	 * @throws IllegalStateException when the dependencies cannot be read
	 */
	public static Map<String, Object> check(User user, String catalogId, String catalogType) {
		UserCatalogPermissions permissions = UserCatalogPermissions.readAllFor(user);
		Map<String, String> appBehindCallsById = new HashMap<>();
		appBehindCallsById.put(catalogId, CatalogDependencyReader.isProjectType(catalogType) ? catalogId : null);
		Set<String> checkedIds = new HashSet<>(Set.of(catalogId));
		List<UnusableDependency> unusableDependencies = new ArrayList<>();

		List<String> currentLevelIds = List.of(catalogId);
		while (!currentLevelIds.isEmpty()) {
			List<String> nextLevelIds = new ArrayList<>();
			for (DependencyLink link : CatalogDependencyReader.readDependenciesOf(currentLevelIds)) {
				String appBehindCalls = appBehindCallsById.get(link.catalogId());
				boolean canUse = permissions.canUse(link.dependencyId(), link.dependencyType());
				String delegatedToId = canUse ? null
						: SecurityCatalogDependencyUtils.getDelegatedPermissionHolder(link.catalogId(),
								link.catalogType(), link.dependencyId(), link.dependencyType(), link.role(),
								appBehindCalls);
				if (!canUse) {
					unusableDependencies.add(new UnusableDependency(link, delegatedToId));
				}
				if ((canUse || delegatedToId != null) && checkedIds.add(link.dependencyId())) {
					appBehindCallsById.put(link.dependencyId(), appBehindCallsOfDependency(link, appBehindCalls));
					nextLevelIds.add(link.dependencyId());
				}
			}
			currentLevelIds = nextLevelIds;
		}

		Map<String, String> typeByCatalogId = new LinkedHashMap<>();
		unusableDependencies.forEach(
				unusable -> typeByCatalogId.put(unusable.link().dependencyId(), unusable.link().dependencyType()));
		Map<String, CatalogItem> catalogItemById = CatalogDependencyReader.readCatalogItems(typeByCatalogId);
		List<Map<String, Object>> missing = new ArrayList<>();
		List<Map<String, Object>> delegated = new ArrayList<>();
		for (UnusableDependency unusable : unusableDependencies) {
			Map<String, Object> row = describeDependency(unusable.link(),
					catalogItemById.get(unusable.link().dependencyId()));
			if (unusable.delegatedToId() == null) {
				missing.add(row);
			} else {
				row.put("delegatedTo", unusable.delegatedToId());
				delegated.add(row);
			}
		}
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("ready", missing.isEmpty());
		result.put("missing", missing);
		result.put("delegated", delegated);
		return result;
	}

	/**
	 * The app or agent whose code is behind the calls a dependency makes: the
	 * dependency itself when it is a project, or the one behind the catalog item
	 * that depends on it when the link's role lets that catalog item act for an app
	 * ({@link CatalogDependencyRole#itemCanHaveDelegatedPermissions()}).
	 *
	 * @param link           the link that reaches the dependency
	 * @param appBehindCalls the project id of the app or agent behind the calls of
	 *                       the catalog item that depends on it, or null
	 * @return the project id, or null when the dependency is called for the user
	 *         alone
	 */
	private static String appBehindCallsOfDependency(DependencyLink link, String appBehindCalls) {
		if (CatalogDependencyReader.isProjectType(link.dependencyType())) {
			return link.dependencyId();
		}
		return link.role().itemCanHaveDelegatedPermissions() ? appBehindCalls : null;
	}

	/**
	 * Describes a dependency the user cannot use themselves, for the list it goes
	 * in.
	 *
	 * @param link        the link that needs it
	 * @param catalogItem the engine or project it is, or null when it is in neither
	 *                    table
	 * @return its id, kind, type and isPrivate, its name when it is not private,
	 *         and the neededBy and role of the link
	 */
	private static Map<String, Object> describeDependency(DependencyLink link, CatalogItem catalogItem) {
		Map<String, Object> row = new LinkedHashMap<>();
		row.put("id", link.dependencyId());
		row.put("kind", CatalogDependencyReader.isProjectType(link.dependencyType()) ? PROJECT : ENGINE);
		row.put("type", catalogItem == null ? CatalogDependencyReader.normalizeTypeIfKnown(link.dependencyType())
				: catalogItem.type());
		boolean isPrivate = catalogItem == null || !catalogItem.isDiscoverable();
		row.put("isPrivate", isPrivate);
		if (!isPrivate) {
			row.put("name", catalogItem.name());
		}
		row.put("neededBy", link.catalogId());
		row.put("role", link.role().name());
		return row;
	}
}
