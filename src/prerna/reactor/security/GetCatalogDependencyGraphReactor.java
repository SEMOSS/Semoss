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
import prerna.auth.utils.CatalogDependencyGraphLayout.Direction;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.UserCatalogDependencyGraph;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * The dependency graph around an engine or a project the user can view, for its
 * Ontology tab: what it uses and what uses it, as nodes and edges in one shape,
 * each node with the user's own access to it, as
 * {@link UserCatalogDependencyGraph} reads it.
 */
public class GetCatalogDependencyGraphReactor extends AbstractReactor {

	private static final String DIRECTION = "direction";
	private static final String DEPTH = "depth";

	public GetCatalogDependencyGraphReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.CATALOG_ID.getKey(), ReactorKeysEnum.CATALOG_TYPE.getKey(),
				DIRECTION, DEPTH };
		this.keyRequired = new int[] { 1, 0, 0, 0 };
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
		Direction direction = Direction.parse(this.keyValue.get(DIRECTION));
		Integer depth = parseDepth(this.keyValue.get(DEPTH));
		return new NounMetadata(UserCatalogDependencyGraph.read(user, catalogId, catalogType, direction, depth),
				PixelDataType.MAP);
	}

	/**
	 * Reads how many links to follow.
	 *
	 * @param value the depth as sent, or null
	 * @return the depth, or null for no limit
	 * @throws IllegalArgumentException when it is not a whole number, or is
	 *                                  negative
	 */
	private static Integer parseDepth(String value) {
		Integer depth;
		try {
			depth = ValueUtils.parseWholeNumber(value);
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException("The depth must be a whole number, not '" + value + "'");
		}
		if (depth != null && depth < 0) {
			throw new IllegalArgumentException("The depth cannot be negative");
		}
		return depth;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Get the dependency graph around an engine or project the user can view: what it uses "
						+ "and what uses it, as nodes and edges. Each node has its side (ROOT, USES or USED_BY), its "
						+ "depth, and the user's own permission on it (1 owner, 2 edit, 3 read only) with its "
						+ "accessSource (DIRECT, TEAM or PUBLIC) and any requestedPermission that waits. An item "
						+ "private to the user has only its id and type, and nothing below it is read. Items that "
						+ "use it and that the user cannot view are counted in hiddenCount and stand behind one "
						+ "node, with an edge in the role HIDDEN to each node one of them uses. Each edge runs from "
						+ "the item that uses to the item that is used, with its role and isDelegated when the used "
						+ "item gives the using item a permission.")
				.key(ReactorKeysEnum.CATALOG_ID, "The engine id or project id to start from")
				.key(ReactorKeysEnum.CATALOG_TYPE, "Its engine type or project type; read when not given")
				.key(DIRECTION, "Optional: DEPENDENCIES, DEPENDENTS or BOTH (the default)")
				.key(DEPTH, "Optional: how many links to follow at most each way; no limit by default")
				.output(Map.class, "root, nodes, edges and hiddenCount");
	}
}
