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

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import prerna.auth.User;
import prerna.auth.access.PermissionTargetResource.TargetResourceType;
import prerna.auth.access.UserAccess;
import prerna.auth.utils.CatalogDependencyReader.CatalogItem;
import prerna.auth.utils.CurrentPermissionLevel.LevelAndTeam;
import prerna.util.ValueUtils;

/**
 * A user's permission on every engine and project they hold one on, and the ids
 * of the public ones, read once for a request that asks about many catalog
 * items. Each answer is the one definition of access
 * ({@link CurrentPermissionLevel}): the highest level among the grants in
 * effect, given to the user or to a team they are in, or read only on a public
 * catalog item they have no grant on.
 *
 * @param levelByEngineId  their level in effect, by engine id
 * @param levelByProjectId their level in effect, by project id
 * @param publicEngineIds  the ids of the public engines
 * @param publicProjectIds the ids of the public projects
 */
record UserCatalogPermissions(Map<String, LevelAndTeam> levelByEngineId, Map<String, LevelAndTeam> levelByProjectId,
		Set<String> publicEngineIds, Set<String> publicProjectIds) {

	/**
	 * Reads every permission the signed in user holds, on engines and on projects,
	 * and the ids of every public engine and project. The grants of every login
	 * they are signed in with count, and the grants of every team they are in now,
	 * login provider groups and custom teams alike. The number of queries is fixed,
	 * whatever the number of grants; the rows read grow with the user's grants and
	 * with the public catalog items.
	 *
	 * @param user the signed in user
	 * @return their permissions
	 */
	static UserCatalogPermissions readAllFor(User user) {
		return new UserCatalogPermissions(
				CurrentPermissionLevel.currentLevelByResourceId(TargetResourceType.ENGINE, user),
				CurrentPermissionLevel.currentLevelByResourceId(TargetResourceType.PROJECT, user),
				SecurityEngineUtils.getGlobalEngineIds(), SecurityProjectUtils.getGlobalProjectIds());
	}

	/**
	 * Reads every permission a person holds, on engines and on projects, and the
	 * ids of every public engine and project, for a person who need not be signed
	 * in, such as one an admin looks up. Their own grants count, and the grants of
	 * the custom teams they are in now. Login provider groups are known only from a
	 * signed in session, so their grants are not counted. The number of queries is
	 * fixed, whatever the number of grants.
	 *
	 * @param userId   the person's login id
	 * @param userType the login's type, such as {@code NATIVE}; null or blank
	 *                 matches the id alone
	 * @return their permissions
	 * @throws IllegalArgumentException when no id is given, or the rows cannot be
	 *                                  read
	 */
	static UserCatalogPermissions readAllFor(String userId, String userType) {
		String id = ValueUtils.requireNonBlank(userId, "A user id is required");
		String type = ValueUtils.trimToNull(userType);
		return new UserCatalogPermissions(
				CurrentPermissionLevel.currentLevelByResourceId(TargetResourceType.ENGINE, id, type),
				CurrentPermissionLevel.currentLevelByResourceId(TargetResourceType.PROJECT, id, type),
				SecurityEngineUtils.getGlobalEngineIds(), SecurityProjectUtils.getGlobalProjectIds());
	}

	/**
	 * Every engine the user can use, in order of id, with their access to each and
	 * where it comes from.
	 *
	 * @return the access by engine id
	 */
	Map<String, UserAccess> accessByEngineId() {
		return accessById(this.levelByEngineId, this.publicEngineIds);
	}

	/**
	 * Every project the user can use, in order of id, with their access to each and
	 * where it comes from.
	 *
	 * @return the access by project id
	 */
	Map<String, UserAccess> accessByProjectId() {
		return accessById(this.levelByProjectId, this.publicProjectIds);
	}

	/**
	 * The user's access to a catalog item, and where it comes from: a grant of
	 * their own, a team's, or the catalog item being public.
	 *
	 * @param catalogId   the engine id or project id
	 * @param catalogType its engine type or project type
	 * @return the access, or null when they have none
	 */
	UserAccess accessTo(String catalogId, String catalogType) {
		boolean isProject = CatalogTypes.isProjectType(catalogType);
		return CurrentPermissionLevel.toUserAccess(
				(isProject ? this.levelByProjectId : this.levelByEngineId).get(catalogId),
				() -> (isProject ? this.publicProjectIds : this.publicEngineIds).contains(catalogId));
	}

	/**
	 * Whether the user can use a catalog item: they have a level on it, or it is
	 * public.
	 *
	 * @param catalogId   the engine id or project id
	 * @param catalogType its engine type or project type
	 * @return whether they can
	 */
	boolean canUse(String catalogId, String catalogType) {
		return accessTo(catalogId, catalogType) != null;
	}

	/**
	 * Whether a catalog item is private to the user: they cannot use it and it is
	 * not discoverable, so they are told its id and type and not what it is.
	 *
	 * @param catalogId   the engine id or project id
	 * @param catalogType its engine type or project type
	 * @param catalogItem the engine or project, or null when it is in neither table
	 * @return whether it is private to them
	 */
	boolean isPrivate(String catalogId, String catalogType, CatalogItem catalogItem) {
		return !canUse(catalogId, catalogType) && (catalogItem == null || !catalogItem.isDiscoverable());
	}

	/**
	 * The user's access to every engine, or every project, they hold a level on or
	 * that is public, in order of id.
	 *
	 * @param levelById their level in effect, by id
	 * @param publicIds the ids of the public ones
	 * @return the access by id
	 */
	private static Map<String, UserAccess> accessById(Map<String, LevelAndTeam> levelById, Set<String> publicIds) {
		Set<String> ids = new TreeSet<>(levelById.keySet());
		ids.addAll(publicIds);
		Map<String, UserAccess> access = new LinkedHashMap<>();
		for (String id : ids) {
			access.put(id, CurrentPermissionLevel.toUserAccess(levelById.get(id), () -> publicIds.contains(id)));
		}
		return access;
	}
}
