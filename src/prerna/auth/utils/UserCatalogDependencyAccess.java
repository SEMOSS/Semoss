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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.auth.utils.CatalogDependencyReach.LinkAccess;
import prerna.auth.utils.CatalogDependencyReach.ReachedLink;
import prerna.auth.utils.CatalogDependencyReach.Start;
import prerna.auth.utils.CatalogDependencyReader.CatalogItem;
import prerna.auth.utils.CatalogDependencyReader.DependencyLink;

/**
 * Whether the signed in user has everything a catalog item (an engine or a
 * project) needs: a check of each of its dependencies, all the way down, that
 * answers as a list of what is missing and not as a graph.
 *
 * <p>
 * The check walks every path the item's calls take ({@link CatalogDependencyReach}).
 * A dependency is covered when the user can use it themselves: they have a
 * level on it, or it is public ({@link CurrentPermissionLevel}). One they
 * cannot use is still covered when it gives a delegated permission to the
 * catalog item that depends on it, or to the app or agent whose code is behind
 * a chain of engines that reaches it, as the engine access check lets those
 * calls through. It is then listed as delegated. A dependency is missing when a
 * path reaches it with nothing to cover it, such as a model an app calls
 * through an agent that the model gives nothing, even when the app's own calls
 * to it are covered.
 * </p>
 *
 * <p>
 * What a covered dependency depends on is checked in turn. Nothing below a
 * missing one is read on the path that misses it. A dependency the user has no
 * access to and that is not discoverable is private: its id and type are
 * listed, and not its name.
 * </p>
 */
public final class UserCatalogDependencyAccess {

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
	 *         dependency the user cannot use that a path reaches with nothing to
	 *         cover it; and {@code delegated}, each one they cannot use themselves
	 *         that delegated permissions cover on every path, with
	 *         {@code delegatedTo}, the ids of the apps, agents and engines that
	 *         hold them, in order. Each has its {@code id}, {@code kind},
	 *         {@code type}, {@code isPrivate}, its {@code name} when it is not
	 *         private, {@code dependentId}, the id of the catalog item that depends
	 *         on it, and {@code role}, why
	 * @throws IllegalStateException when the dependencies cannot be read
	 */
	public static Map<String, Object> check(User user, String catalogId, String catalogType) {
		UserCatalogPermissions permissions = UserCatalogPermissions.readAllFor(user);
		// Every path the item's calls take, from the item alone. The links whose
		// dependency the user can use themselves need nothing listed
		List<ReachedLink> unusableDependencies = CatalogDependencyReach
				.walk(permissions, List.of(Start.of(catalogId, catalogType))).links().stream()
				.filter(reached -> reached.access() != LinkAccess.OWN).toList();

		// The names and types of those dependencies, read together
		Map<String, String> typeByCatalogId = new LinkedHashMap<>();
		unusableDependencies.forEach(
				unusable -> typeByCatalogId.put(unusable.link().dependencyId(), unusable.link().dependencyType()));
		Map<String, CatalogItem> catalogItemById = CatalogDependencyReader.readCatalogItems(typeByCatalogId);
		List<Map<String, Object>> missing = new ArrayList<>();
		List<Map<String, Object>> delegated = new ArrayList<>();
		for (ReachedLink unusable : unusableDependencies) {
			Map<String, Object> row = describeDependency(permissions, unusable.link(),
					catalogItemById.get(unusable.link().dependencyId()));
			// A path reaches the dependency with nothing to cover it, so a call may fail
			// for the user: it is missing
			if (unusable.access() == LinkAccess.GAP) {
				missing.add(row);
			} else {
				// Delegated permissions cover every path to it, and their holders are named
				row.put("delegatedTo", new ArrayList<>(unusable.delegatedTo()));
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
	 * Describes a dependency the user cannot use themselves, for the list it goes
	 * in.
	 *
	 * @param permissions the user's permissions
	 * @param link        the link that needs it
	 * @param catalogItem the engine or project it is, or null when it is in neither
	 *                    table
	 * @return its id, kind, type and isPrivate, its name when it is not private,
	 *         and the dependentId and role of the link
	 */
	private static Map<String, Object> describeDependency(UserCatalogPermissions permissions, DependencyLink link,
			CatalogItem catalogItem) {
		Map<String, Object> row = new LinkedHashMap<>();
		row.put("id", link.dependencyId());
		row.put("kind", CatalogTypes.kindOfStoredType(link.dependencyType()).name());
		row.put("type",
				catalogItem == null ? CatalogTypes.normalizeIfKnown(link.dependencyType()) : catalogItem.type());
		boolean isPrivate = permissions.isPrivate(link.dependencyId(), link.dependencyType(), catalogItem);
		row.put("isPrivate", isPrivate);
		if (!isPrivate) {
			row.put("name", catalogItem.name());
		}
		row.put("dependentId", link.catalogId());
		row.put("role", link.role().name());
		return row;
	}
}
