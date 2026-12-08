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
import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.smssjson.SmssJsonSync;

/**
 * Replaces the manual dependencies of an engine or a project, the ones a user
 * sets, with the engines and projects given, each with an optional name and
 * description. The automatic dependencies, which save reactors derive from the
 * item's own configuration, are kept. The user must be able to edit the item,
 * and to view each engine or project they set, apart from the manual
 * dependencies the item already has, which an editor keeps as another editor
 * set them. Each is checked against the security database alone, so this works
 * on any server of a cluster.
 */
public class SetCatalogDependenciesReactor extends AbstractReactor {

	/** The dependencies to set, each as a map of id and type */
	private static final String DEPENDENCIES = "dependencies";

	public SetCatalogDependenciesReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.CATALOG_ID.getKey(), DEPENDENCIES };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();
		String catalogId = this.keyValue.get(ReactorKeysEnum.CATALOG_ID.getKey());
		String catalogType = SecurityCatalogDependencyUtils.resolveCatalogTypeForEditor(user, catalogId);

		List<Map<?, ?>> entries = getDependencyMaps();
		List<String> dependencyIds = new ArrayList<>();
		for (Map<?, ?> entry : entries) {
			if (entry.get("id") instanceof String dependencyId) {
				dependencyIds.add(dependencyId);
			}
		}
		Map<String, String> settableTypeById = SecurityCatalogDependencyUtils.resolveDependencyTypesForEditor(user,
				catalogId, dependencyIds);

		List<Dependency> dependencies = new ArrayList<>();
		for (Map<?, ?> entry : entries) {
			Object id = entry.get("id");
			Object type = entry.get("type");
			if (!(id instanceof String) || !(type instanceof String)) {
				throw new IllegalArgumentException("Each dependency needs an id and a type");
			}
			String dependencyId = (String) id;
			if (dependencyId.equals(catalogId)) {
				throw new IllegalArgumentException("An engine or project cannot depend on itself");
			}
			String dependencyType = CatalogTypes.normalize((String) type);
			// An id that does not exist and an id the user cannot set get the same
			// answer, so the answer does not say which ids exist
			String stored = settableTypeById.get(dependencyId);
			if (stored == null) {
				throw new IllegalArgumentException("Engine or project " + dependencyId
						+ " does not exist or user does not have access to view it");
			}
			if (!stored.equals(dependencyType)) {
				throw new IllegalArgumentException(
						"'" + dependencyId + "' is a " + stored + ", not a " + dependencyType);
			}
			Object name = entry.get("name");
			Object description = entry.get("description");
			if ((name != null && !(name instanceof String))
					|| (description != null && !(description instanceof String))) {
				throw new IllegalArgumentException("A dependency's name and description must be text");
			}
			dependencies.add(Dependency.manual(dependencyId, dependencyType, (String) name, (String) description));
		}

		SecurityCatalogDependencyUtils.setManualDependencies(user, catalogId, catalogType, dependencies);

		NounMetadata noun = new NounMetadata(true, PixelDataType.BOOLEAN);
		noun.addAdditionalReturn(NounMetadata.getSuccessNounMessage("Successfully set the new dependencies"));
		// smss.json is the source of truth, so it takes the change too
		SmssJsonSync.catalogChanged(user, catalogId).addTo(noun);
		return noun;
	}

	/**
	 * The dependencies given in the request, each as the map it was sent as
	 *
	 * @return the maps, in order
	 * @throws IllegalArgumentException when an entry is not a map
	 */
	private List<Map<?, ?>> getDependencyMaps() {
		List<Map<?, ?>> dependencyList = new ArrayList<>();
		GenRowStruct grs = this.store.getGenRowStruct(DEPENDENCIES);
		if (grs != null && !grs.isEmpty()) {
			for (int i = 0; i < grs.size(); i++) {
				if (!(grs.get(i) instanceof Map<?, ?> dependencyMap)) {
					throw new IllegalArgumentException("Each dependency must be a map of id and type");
				}
				dependencyList.add(dependencyMap);
			}
		}
		return dependencyList;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Set the manual dependencies of an engine or project, the engines and projects a user "
						+ "sets for it to depend on; the automatic dependencies derived from its configuration are "
						+ "kept")
				.key(ReactorKeysEnum.CATALOG_ID, "The engine id or project id")
				.key(DEPENDENCIES,
						"The engines and projects it depends on, each as {id, type, name?, description?} with its "
								+ "own engine type or project type. Each is one the user can view or one the item "
								+ "already has as a manual dependency. A name is a key unique for the item. An empty "
								+ "list removes every manual dependency.")
				.output(Boolean.class, "True once the manual dependencies are saved");
	}

}
