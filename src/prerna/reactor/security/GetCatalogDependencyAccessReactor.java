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

import java.util.Map;

import prerna.auth.User;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.UserCatalogDependencyAccess;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * Whether the user has everything an engine or a project they can view needs:
 * each dependency, all the way down, that they cannot use themselves, listed as
 * missing or as covered by a delegated permission, as
 * {@link UserCatalogDependencyAccess} checks it.
 */
public class GetCatalogDependencyAccessReactor extends AbstractReactor {

	public GetCatalogDependencyAccessReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.CATALOG_ID.getKey(), ReactorKeysEnum.CATALOG_TYPE.getKey() };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();
		String catalogId = ValueUtils.requireNonBlank(this.keyValue.get(ReactorKeysEnum.CATALOG_ID.getKey()),
				"A catalog id is required");
		String catalogType = SecurityCatalogDependencyUtils.resolveCatalogType(catalogId,
				this.keyValue.get(ReactorKeysEnum.CATALOG_TYPE.getKey()));
		if (!SecurityCatalogDependencyUtils.userCanView(user, catalogId, catalogType)) {
			throw new IllegalArgumentException("The user does not have access to view " + catalogId);
		}
		return new NounMetadata(UserCatalogDependencyAccess.check(user, catalogId, catalogType), PixelDataType.MAP);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Check whether the user has everything an engine or project they can view needs. Every "
						+ "dependency, all the way down, is covered when the user can use it themselves, or when it "
						+ "gives a delegated permission to the item that uses it. Returns ready, true when nothing is "
						+ "missing; missing, each dependency nothing covers; and delegated, each one a delegated "
						+ "permission covers, with delegatedTo, the id of the app, agent or engine that holds it. Each "
						+ "has its id, kind, type, isPrivate, its name when it is not private, neededBy (the id of "
						+ "the item that uses it) and role.")
				.key(ReactorKeysEnum.CATALOG_ID, "The engine id or project id to check")
				.key(ReactorKeysEnum.CATALOG_TYPE, "Its engine type or project type; read when not given")
				.output(Map.class, "ready, missing and delegated");
	}
}
