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
import prerna.auth.utils.UserCatalogDependencies;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * What an engine or a project the user can view depends on, all the way down,
 * as the user may see it: each dependency once, with what it is and the user's
 * own access to it, and each link between them, as
 * {@link UserCatalogDependencies} reads them.
 */
public class GetCatalogDependenciesReactor extends AbstractReactor {

	public GetCatalogDependenciesReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.CATALOG_ID.getKey() };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();
		String catalogId = ValueUtils.requireNonBlank(this.keyValue.get(ReactorKeysEnum.CATALOG_ID.getKey()),
				"A catalog id is required");
		SecurityCatalogDependencyUtils.resolveCatalogTypeForViewer(user, catalogId);
		return new NounMetadata(UserCatalogDependencies.read(user, catalogId), PixelDataType.MAP);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Get what an engine or project the user can view depends on, all the way down. Each "
						+ "dependency is listed once in dependencies, with its catalog_id, catalog_type, "
						+ "catalog_name, catalog_subtype, description and tags, whether it is public "
						+ "(catalog_global) or discoverable (catalog_discoverable), the user's permission_name on "
						+ "it (OWNER, EDIT or READ_ONLY) from their own grant or a team's, any access_permission "
						+ "they have asked for that waits, the ids of what it depends on, and "
						+ "can_view_dependencies, whether they can use it and everything below it. A dependency "
						+ "the user cannot use is listed and nothing below it is read; one that is also not "
						+ "discoverable is private (is_private) and has only its id and type. dependencyIds has "
						+ "the ids of the ones the engine or project depends on itself. links has each link as "
						+ "parent_id, catalog_id, is_automatic, role, dependency_name and dependency_description, "
						+ "one per role.")
				.key(ReactorKeysEnum.CATALOG_ID, "The engine id or project id")
				.output(Map.class, "dependencies, dependencyIds and links");
	}
}
