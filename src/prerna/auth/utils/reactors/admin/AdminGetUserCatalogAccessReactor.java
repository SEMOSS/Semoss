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
package prerna.auth.utils.reactors.admin;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.auth.access.UserAccess;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * Admin only: every engine and project a user can use now, with the user's
 * access on each and whether it comes from their own grant, a custom team's
 * grant, or the item being public, as
 * {@link SecurityAdminUtils#getUserEngineAccess} and
 * {@link SecurityAdminUtils#getUserProjectAccess} read it.
 */
public class AdminGetUserCatalogAccessReactor extends AbstractReactor {

	private static final String USER_ID = "userId";
	private static final String USER_TYPE = "userType";

	public AdminGetUserCatalogAccessReactor() {
		this.keysToGet = new String[] { USER_ID, USER_TYPE };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();
		if (!SecurityAdminUtils.userIsAdmin(user)) {
			throw new IllegalArgumentException(
					"User is not an admin and does not have access. Please login as an admin");
		}
		String userId = ValueUtils.requireNonBlank(this.keyValue.get(USER_ID), "Must provide the user id");
		String userType = ValueUtils.trimToNull(this.keyValue.get(USER_TYPE));
		List<Map<String, Object>> access = new ArrayList<>();
		addAccessRows(access, CatalogTypes.Kind.ENGINE, SecurityAdminUtils.getUserEngineAccess(userId, userType));
		addAccessRows(access, CatalogTypes.Kind.PROJECT, SecurityAdminUtils.getUserProjectAccess(userId, userType));
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("userId", userId);
		result.put("userType", userType);
		result.put("access", access);
		return new NounMetadata(result, PixelDataType.MAP);
	}

	/**
	 * Adds one row for each engine or project the user can use: its id, its kind,
	 * the level, where the level comes from, and the team that gives it.
	 *
	 * @param rows   the rows to add to
	 * @param kind   whether they are engines or projects
	 * @param access the user's access by engine or project id
	 */
	private static void addAccessRows(List<Map<String, Object>> rows, CatalogTypes.Kind kind,
			Map<String, UserAccess> access) {
		for (Map.Entry<String, UserAccess> entry : access.entrySet()) {
			UserAccess userAccess = entry.getValue();
			Map<String, Object> row = new LinkedHashMap<>();
			row.put("id", entry.getKey());
			row.put("kind", kind.name());
			row.put("permission", userAccess.level().getId());
			row.put("source", userAccess.source().name());
			row.put("teamId", userAccess.teamId());
			row.put("teamType", userAccess.teamType());
			rows.add(row);
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Admin Only: Every engine and project a user can use now, each with id, kind (ENGINE or "
						+ "PROJECT), the user's permission (1 owner, 2 edit, 3 read only) and its source: DIRECT for "
						+ "the user's own grant, TEAM for a custom team's grant (with teamId and teamType), PUBLIC "
						+ "for a public item. The highest permission wins; a tie goes to DIRECT, then TEAM, then "
						+ "PUBLIC. Grants and team memberships that have ended do not count, and login provider "
						+ "groups are known only while the user is signed in, so they are not counted.")
				.key(USER_ID, "The user's login id")
				.key(USER_TYPE,
						"The user's login type, such as NATIVE or MICROSOFT. Without it, the id alone is matched.")
				.output(Map.class, "userId, userType and access");
	}
}
