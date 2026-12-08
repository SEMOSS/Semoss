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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.auth.access.UserAccess;
import prerna.auth.utils.CatalogDependencyReader.CatalogItem;
import prerna.auth.utils.CatalogDependencyReader.DependencyLink;
import prerna.auth.utils.CatalogDependencyReader.DescriptionsAndTags;

/**
 * What a catalog item (an engine or a project) depends on, all the way down, as
 * the signed in user may see it: each dependency once, with what it is and the
 * user's own access to it, and each link between them.
 *
 * <p>
 * The user's access is read by the one definition of access
 * ({@link CurrentPermissionLevel}): a grant in effect, given to any of their
 * logins or to a team they are in, or the dependency being public. What a
 * dependency they can use depends on is read in turn. A dependency they cannot
 * use is still sent, and nothing below it is read. One that is also not
 * discoverable is private: its id and type are sent, and not what it is.
 * </p>
 *
 * <p>
 * The links come from the ones {@link CatalogDependencyLinks} keeps, walked a
 * level at a time, and the dependencies, their descriptions and tags, and the
 * user's permissions and access requests are read in a fixed number of queries,
 * whatever the number of dependencies.
 * </p>
 */
public final class UserCatalogDependencies {

	private UserCatalogDependencies() {

	}

	/**
	 * Reads what a catalog item the user can view, or a discoverable one, depends
	 * on.
	 *
	 * @param user      the signed in user
	 * @param catalogId the engine or project
	 * @return {@code dependencies}, each dependency once; {@code dependencyIds},
	 *         the ids of the ones the catalog item depends on itself; and
	 *         {@code links}, each link as {@code parent_id}, {@code catalog_id},
	 *         {@code is_automatic}, {@code role}, {@code dependency_name} and
	 *         {@code dependency_description}. A dependency has its
	 *         {@code catalog_id}, {@code catalog_type}, {@code is_private},
	 *         {@code catalog_discoverable} and {@code catalog_global}; the user's
	 *         {@code permission} and {@code permission_name}, the level a grant
	 *         gives them, and {@code access_permission}, the level they have asked
	 *         for; {@code can_view_dependencies}, whether they can use it and
	 *         everything below it; and, for one they can use, {@code dependencies},
	 *         the ids of what it depends on. One that is not private also has its
	 *         {@code catalog_name}, {@code catalog_subtype},
	 *         {@code catalog_date_created}, {@code description} and {@code tags},
	 *         separated by commas
	 * @throws IllegalStateException when the dependencies cannot be read
	 */
	public static Map<String, Object> read(User user, String catalogId) {
		UserCatalogPermissions permissions = UserCatalogPermissions.readAllFor(user);
		Map<String, String> typeByDependencyId = new LinkedHashMap<>();
		List<DependencyLink> links = new ArrayList<>();
		// Every link is kept, and what a dependency depends on is read only when the
		// user can use it
		CatalogDependencyReader.walkDependenciesOf(catalogId, null, (link, depth) -> {
			links.add(link);
			typeByDependencyId.putIfAbsent(link.dependencyId(), link.dependencyType());
			return permissions.canUse(link.dependencyId(), link.dependencyType());
		});

		Map<String, CatalogItem> catalogItemById = CatalogDependencyReader.readCatalogItems(typeByDependencyId);
		// Only the dependencies that are not private to the user have their
		// descriptions and tags read
		Map<String, String> typeByVisibleId = new LinkedHashMap<>();
		typeByDependencyId.forEach((id, type) -> {
			if (!permissions.isPrivate(id, type, catalogItemById.get(id))) {
				typeByVisibleId.put(id, type);
			}
		});
		DescriptionsAndTags descriptionsAndTags = CatalogDependencyReader.readDescriptionsAndTags(typeByVisibleId);
		Map<String, Integer> requestedLevelById = new HashMap<>(
				OwnAccessRequests.requestedLevelByTargetId(OwnAccessRequests.ENGINE, user));
		requestedLevelById.putAll(OwnAccessRequests.requestedLevelByTargetId(OwnAccessRequests.PROJECT, user));
		Map<String, Set<String>> dependencyIdsByCatalogId = new HashMap<>();
		links.forEach(link -> dependencyIdsByCatalogId.computeIfAbsent(link.catalogId(), id -> new LinkedHashSet<>())
				.add(link.dependencyId()));
		Set<String> idsAtOrAboveOneTheUserCannotUse = idsAtOrAboveOneTheUserCannotUse(permissions, typeByDependencyId,
				links);

		List<Map<String, Object>> dependencies = new ArrayList<>();
		typeByDependencyId.forEach((id, type) -> {
			CatalogItem catalogItem = catalogItemById.get(id);
			UserAccess access = permissions.accessTo(id, type);
			// A public dependency the user holds no grant on gives no granted level
			AccessPermissionEnum grantedLevel = access == null || access.source() == UserAccess.Source.PUBLIC ? null
					: access.level();
			boolean isPrivate = !typeByVisibleId.containsKey(id);
			Map<String, Object> dependency = new LinkedHashMap<>();
			dependency.put("catalog_id", id);
			dependency.put("catalog_type",
					catalogItem == null ? CatalogTypes.normalizeIfKnown(type) : catalogItem.type());
			dependency.put("is_private", isPrivate);
			if (!isPrivate) {
				List<String> tags = descriptionsAndTags.tagsById().get(id);
				dependency.put("catalog_name", catalogItem == null ? id : catalogItem.name());
				dependency.put("catalog_subtype", catalogItem == null ? null : catalogItem.subtype());
				dependency.put("catalog_date_created", catalogItem == null ? null : catalogItem.dateCreated());
				dependency.put("description", descriptionsAndTags.descriptionById().get(id));
				dependency.put("tags", tags == null ? null : String.join(",", tags));
			}
			dependency.put("catalog_discoverable", catalogItem != null && catalogItem.isDiscoverable());
			dependency.put("catalog_global", catalogItem != null && catalogItem.isPublic());
			dependency.put("permission", grantedLevel == null ? null : grantedLevel.getId());
			dependency.put("permission_name", grantedLevel == null ? null : grantedLevel.getPermission());
			dependency.put("access_permission", requestedLevelById.get(id));
			dependency.put("can_view_dependencies", !idsAtOrAboveOneTheUserCannotUse.contains(id));
			// What a dependency depends on was read only for one the user can use
			if (access != null) {
				dependency.put("dependencies", new ArrayList<>(dependencyIdsByCatalogId.getOrDefault(id, Set.of())));
			}
			dependencies.add(dependency);
		});

		List<Map<String, Object>> describedLinks = new ArrayList<>();
		links.forEach(link -> describedLinks.add(describeLink(link)));
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("dependencies", dependencies);
		result.put("dependencyIds", new ArrayList<>(dependencyIdsByCatalogId.getOrDefault(catalogId, Set.of())));
		result.put("links", describedLinks);
		return result;
	}

	/**
	 * The ids of the dependencies the user cannot use, and of every catalog item
	 * that has one of them somewhere below it. A cycle is followed once.
	 *
	 * @param permissions        the user's permissions
	 * @param typeByDependencyId each dependency's engine type or project type, by
	 *                           its id
	 * @param links              the links between them
	 * @return the ids
	 */
	private static Set<String> idsAtOrAboveOneTheUserCannotUse(UserCatalogPermissions permissions,
			Map<String, String> typeByDependencyId, List<DependencyLink> links) {
		Map<String, List<String>> dependentIdsByDependencyId = new HashMap<>();
		links.forEach(link -> dependentIdsByDependencyId.computeIfAbsent(link.dependencyId(), id -> new ArrayList<>())
				.add(link.catalogId()));
		Set<String> ids = new HashSet<>();
		typeByDependencyId.forEach((id, type) -> {
			if (!permissions.canUse(id, type)) {
				ids.add(id);
			}
		});
		// From each of those, up through everything that depends on it; an id already
		// in the set is not followed again
		Deque<String> idsToFollowUp = new ArrayDeque<>(ids);
		while (!idsToFollowUp.isEmpty()) {
			for (String dependentId : dependentIdsByDependencyId.getOrDefault(idsToFollowUp.poll(), List.of())) {
				if (ids.add(dependentId)) {
					idsToFollowUp.add(dependentId);
				}
			}
		}
		return ids;
	}

	/**
	 * Describes a link from a catalog item to one it depends on.
	 *
	 * @param link the link
	 * @return its parent_id, catalog_id, is_automatic, role, dependency_name and
	 *         dependency_description
	 */
	private static Map<String, Object> describeLink(DependencyLink link) {
		Map<String, Object> row = new LinkedHashMap<>();
		row.put("parent_id", link.catalogId());
		row.put("catalog_id", link.dependencyId());
		row.put("is_automatic", link.isAutomatic());
		row.put("role", link.role().name());
		row.put("dependency_name", link.name());
		row.put("dependency_description", link.description());
		return row;
	}
}
