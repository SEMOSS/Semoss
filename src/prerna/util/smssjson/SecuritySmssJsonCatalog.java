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
package prerna.util.smssjson;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.ValueUtils;
import prerna.util.smssjson.SmssJson.DependencyEntry;

/**
 * The {@link SmssJsonCatalog} of the security database, the one the platform
 * uses.
 */
public final class SecuritySmssJsonCatalog implements SmssJsonCatalog {

	private static final Logger classLogger = LogManager.getLogger(SecuritySmssJsonCatalog.class);

	/** Metadata keys smss.json never holds: description has its own member */
	private static final Set<String> NOT_IN_FILE = Set.of(SmssJson.DESCRIPTION,
			SecurityProjectUtils.DIGITAL_TWIN_METAKEY);

	@Override
	public SmssJson read(SmssJsonTarget target) {
		String id = target.id();
		String name = target.isProject() ? SecurityProjectUtils.getProjectDisplayNameForId(id)
				: SecurityEngineUtils.getEngineDisplayNameForId(id);
		if (ValueUtils.isBlank(name)) {
			name = target.alias();
		}
		Map<String, Object> stored = target.isProject() ? SecurityProjectUtils.getAggregateProjectMetadata(id, null, false)
				: SecurityEngineUtils.getAggregateEngineMetadata(id, null, false);
		String description = stored.get(SmssJson.DESCRIPTION) instanceof String text ? text : "";
		Map<String, Object> metadata = new LinkedHashMap<>();
		for (Map.Entry<String, Boolean> key : metakeys(target).entrySet()) {
			Object value = stored.get(key.getKey());
			if (value == null) {
				continue;
			}
			List<String> values = new ArrayList<>();
			if (value instanceof Collection<?> collection) {
				collection.forEach(item -> values.add(String.valueOf(item)));
			} else {
				values.add(String.valueOf(value));
			}
			metadata.put(key.getKey(), key.getValue() ? values : values.get(0));
		}
		Map<String, DependencyEntry> dependencies = new LinkedHashMap<>();
		if (canHaveDependencies(target)) {
			dependencies = aliasDependencies(SecurityCatalogDependencyUtils.getManualDependencies(id));
		}
		return new SmssJson(name, description, dependencies, metadata, List.of());
	}

	/**
	 * The manual dependencies by alias. A dependency set before aliases has none,
	 * so it gets one from its display name, which the file then gives it.
	 */
	private static Map<String, DependencyEntry> aliasDependencies(List<Dependency> manual) {
		Map<String, DependencyEntry> byAlias = new LinkedHashMap<>();
		Set<String> taken = new HashSet<>();
		for (Dependency dependency : manual) {
			if (dependency.name() != null) {
				taken.add(dependency.name().toLowerCase(Locale.ROOT));
			}
		}
		for (Dependency dependency : manual) {
			String alias = dependency.name();
			if (alias == null) {
				alias = uniqueAlias(displayNameOf(dependency), taken);
			}
			byAlias.put(alias, new DependencyEntry(dependency.id(), dependency.description()));
		}
		return byAlias;
	}

	private static String displayNameOf(Dependency dependency) {
		String name = CatalogTypes.isProjectType(dependency.type())
				? SecurityProjectUtils.getProjectDisplayNameForId(dependency.id())
				: SecurityEngineUtils.getEngineDisplayNameForId(dependency.id());
		return ValueUtils.isBlank(name) ? dependency.id() : name;
	}

	/**
	 * An alias in the style smss.json uses, such as {@code MAIN_DB}, made from a
	 * name and unique ignoring case among the taken ones, which it joins
	 */
	static String uniqueAlias(String name, Set<String> taken) {
		String base = name.strip().replaceAll("[^A-Za-z0-9]+", "_").replaceAll("^_+|_+$", "")
				.toUpperCase(Locale.ROOT);
		if (base.isEmpty()) {
			base = "DEPENDENCY";
		}
		String alias = base;
		for (int i = 2; taken.contains(alias.toLowerCase(Locale.ROOT)); i++) {
			alias = base + "_" + i;
		}
		taken.add(alias.toLowerCase(Locale.ROOT));
		return alias;
	}

	@Override
	public Map<String, Boolean> metakeys(SmssJsonTarget target) {
		List<Map<String, Object>> options = target.isProject() ? SecurityProjectUtils.getMetakeyOptions(null)
				: SecurityEngineUtils.getMetakeyOptions(null);
		List<Map<String, Object>> sorted = new ArrayList<>(options);
		sorted.sort(Comparator.comparingInt(option -> option.get("display_order") instanceof Number number
				? number.intValue()
				: Integer.MAX_VALUE));
		Map<String, Boolean> keys = new LinkedHashMap<>();
		for (Map<String, Object> option : sorted) {
			String key = ValueUtils.trimToNull(option.get("metakey"));
			if (key != null && !NOT_IN_FILE.contains(key)) {
				keys.put(key, "multi".equalsIgnoreCase(String.valueOf(option.get("single_multi"))));
			}
		}
		return keys;
	}

	@Override
	public boolean canRename(User user, SmssJsonTarget target) {
		if (user == null) {
			return true;
		}
		if (Boolean.TRUE.equals(SecurityAdminUtils.userIsAdmin(user))) {
			return true;
		}
		return target.isProject() ? SecurityProjectUtils.userIsOwner(user, target.id())
				: SecurityEngineUtils.userIsOwner(user, target.id());
	}

	@Override
	public void rename(User user, SmssJsonTarget target, String name) {
		String id = target.id();
		if (target.isProject()) {
			SecurityProjectUtils.writeProjectDisplayName(user, id, name);
		} else {
			SecurityEngineUtils.writeEngineDisplayName(user, id, name);
		}
		// The .smss file and the loaded item hold the display name too; an item this
		// server has not loaded reads it from the database when it loads
		String smssPath = target.isProject() ? InternalUtility.getProjectSmssPath(id)
				: InternalUtility.getEngineSmssPath(id);
		if (smssPath != null) {
			try {
				InternalUtility.changePropertiesFileValue(smssPath,
						target.isProject() ? Constants.PROJECT_DISPLAY_NAME : Constants.ENGINE_DISPLAY_NAME, name);
			} catch (IOException e) {
				classLogger.error("Could not write the display name of {} to its smss file", id, e);
			}
		}
		IEngine loaded = target.isProject() ? InternalUtility.getLoadedProject(id) : InternalUtility.getLoadedEngine(id);
		if (loaded != null) {
			loaded.setDisplayName(name);
		}
		if (target.isProject()) {
			ClusterUtil.pushProjectSmss(id);
		} else {
			ClusterUtil.pushEngineSmss(id, target.catalogType());
		}
	}

	@Override
	public void setMetadata(User user, SmssJsonTarget target, Map<String, Object> metadata) {
		if (metadata.isEmpty()) {
			return;
		}
		if (target.isProject()) {
			SecurityProjectUtils.updateProjectMetadata(user, target.id(), metadata);
		} else {
			SecurityEngineUtils.updateEngineMetadata(user, target.id(), metadata);
		}
	}

	@Override
	public Map<String, String> settableDependencyTypes(User user, SmssJsonTarget target, Collection<String> ids) {
		if (user != null) {
			return SecurityCatalogDependencyUtils.resolveDependencyTypesForEditor(user, target.id(), ids);
		}
		Set<String> wanted = new HashSet<>(ids);
		Map<String, String> existing = new HashMap<>();
		for (Dependency dependency : SecurityCatalogDependencyUtils.getManualDependencies(target.id())) {
			if (wanted.contains(dependency.id())) {
				existing.put(dependency.id(), dependency.type());
			}
		}
		return existing;
	}

	@Override
	public boolean canHaveDependencies(SmssJsonTarget target) {
		return target.isProject() || CatalogTypes.isEngineType(target.catalogType().name());
	}

	@Override
	public void setDependencies(User user, SmssJsonTarget target, Map<String, DependencyEntry> dependencies,
			Map<String, String> typeById) {
		List<Dependency> manual = new ArrayList<>();
		dependencies.forEach((alias, entry) -> manual
				.add(Dependency.manual(entry.id(), typeById.get(entry.id()), alias, entry.description())));
		String catalogType = target.isProject() ? CatalogTypes.readTypeOf(target.id()) : target.catalogType().name();
		if (catalogType == null) {
			catalogType = CatalogTypes.projectTypeOrInsights(null);
		}
		SecurityCatalogDependencyUtils.replaceManualDependencies(user, target.id(), catalogType, manual);
	}
}
