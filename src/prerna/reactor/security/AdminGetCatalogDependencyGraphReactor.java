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
import prerna.auth.utils.CatalogDependencyDirection;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.reactors.admin.AdminCatalogDependencyGraph;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * Admin only: the catalog dependency graph of the whole platform, every engine
 * and project with every link between them, laid out for the dependency map, as
 * {@link AdminCatalogDependencyGraph} reads it. With a catalog id, only what
 * that item reaches in the given direction, up to the given depth.
 */
public class AdminGetCatalogDependencyGraphReactor extends AbstractReactor {

	private static final String DIRECTION = "direction";
	private static final String DEPTH = "depth";

	public AdminGetCatalogDependencyGraphReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.CATALOG_ID.getKey(), DIRECTION, DEPTH };
		this.keyRequired = new int[] { 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();
		if (!SecurityAdminUtils.userIsAdmin(user)) {
			throw new IllegalArgumentException(
					"User is not an admin and does not have access. Please login as an admin");
		}
		String catalogId = ValueUtils.trimToNull(this.keyValue.get(ReactorKeysEnum.CATALOG_ID.getKey()));
		CatalogDependencyDirection direction = CatalogDependencyDirection.BOTH;
		Integer depth = null;
		if (catalogId != null) {
			direction = CatalogDependencyDirection.parse(this.keyValue.get(DIRECTION));
			depth = ValueUtils.parseNonNegativeWholeNumber(this.keyValue.get(DEPTH), DEPTH);
		}
		return new NounMetadata(AdminCatalogDependencyGraph.read(catalogId, direction, depth), PixelDataType.MAP);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Admin Only: The catalog dependency graph, laid out for the dependency map. With no "
						+ "catalog id, every engine and project on the platform, linked or not, and every link; with "
						+ "one, the items it reaches in the given direction up to the given depth, and the links "
						+ "among them. Each node has its top left x and y in pixels, its component, and the user "
						+ "who made it as createdBy with createdByType, their login type; each link the user who "
						+ "added it as addedBy with addedByType, whether it is part of a cycle, and as "
						+ "delegatedPermission the permission its dependency gives the item now (2 edit, 3 read "
						+ "only) when the item makes the link's calls itself: an agent's run, an engine's own code "
						+ "or an app's custom reactors.")
				.key(ReactorKeysEnum.CATALOG_ID, "Optional: the engine id or project id to start from")
				.key(DIRECTION, "Optional, with a catalog id: DEPENDENCIES, DEPENDENTS or BOTH (the default)")
				.key(DEPTH, "Optional, with a catalog id: how many links to follow at most; no limit by default")
				.output(Map.class, "nodes, edges, stats, bounds and nodeSize");
	}
}
