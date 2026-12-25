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

import java.io.File;
import java.sql.Connection;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.access.EngineGrantee;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.PermissionGrant;
import prerna.auth.access.PermissionTargetResource;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.CatalogDependencyReader.DependencyLink;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryIfSelector;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.gson.GsonUtility;

/**
 * The dependencies of catalog items, kept in CATALOGDEPENDENCIES: an engine or
 * a project (the catalog item) and the engines and projects it depends on. Both
 * are kept with their own engine type or project type (see
 * {@link CatalogTypes}), never a generic ENGINE or PROJECT.
 *
 * <p>
 * Everything here reads and writes the security database alone. Nothing loads
 * an engine or a project, or pulls one from cloud storage, so it works the same
 * on every server of a cluster, whichever items that server has loaded.
 * </p>
 */
public class SecurityCatalogDependencyUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityCatalogDependencyUtils.class);

	/**
	 * The table that keeps every dependency link. This class is the only one that
	 * writes to it; the schema setup and the readers in this package read the name
	 * from here.
	 */
	static final String TABLE = "CATALOGDEPENDENCIES";

	/** The longest DESCRIPTION kept */
	private static final int MAX_DESCRIPTION = 2000;

	/** The filter for a manual row, a row from before the column included */
	private static final String MANUAL_ROWS = "(IS_AUTOMATIC IS NULL OR IS_AUTOMATIC = ?)";

	/**
	 * The comment on an access request filed for a person on a dependency, when the
	 * user who shares the project cannot give that access themselves
	 */
	private static final String FORWARDED_REQUEST_COMMENT = "No Comment at this time";

	/**
	 * One dependency of a catalog item: the engine or project it depends on, that
	 * item's own type, and what the link is.
	 *
	 * @param id          the engine id or project id
	 * @param type        its engine type or project type, read with
	 *                    {@link CatalogTypes#normalize}
	 * @param isAutomatic true when a save reactor derived it from the item's
	 *                    configuration, false for a manual one, which a user sets
	 * @param role        why the link exists; {@link CatalogDependencyRole#MANUAL}
	 *                    for a manual one
	 * @param name        a manual link's key, unique per item, or null
	 * @param description what the link is for, in words, or null
	 */
	public record Dependency(String id, String type, boolean isAutomatic, CatalogDependencyRole role, String name,
			String description) {
		/**
		 * Checks and cleans the values. The type is read with
		 * {@link CatalogTypes#normalize}, a missing role counts as MANUAL, a blank name
		 * or description becomes null, and a description is cut to
		 * {@link #MAX_DESCRIPTION} characters.
		 *
		 * @throws IllegalArgumentException when the id is blank, or the type is not an
		 *                                  engine type or project type
		 */
		public Dependency {
			if (ValueUtils.isBlank(id)) {
				throw new IllegalArgumentException("A dependency id is required");
			}
			type = CatalogTypes.normalize(type);
			if (role == null) {
				role = CatalogDependencyRole.MANUAL;
			}
			name = ValueUtils.trimToNull(name);
			description = ValueUtils.trimToNull(description);
			if (description != null && description.length() > MAX_DESCRIPTION) {
				description = description.substring(0, MAX_DESCRIPTION);
			}
		}

		/**
		 * A manual dependency, with no name or description
		 *
		 * @param id   the engine id or project id
		 * @param type its engine type or project type
		 */
		public Dependency(String id, String type) {
			this(id, type, false, CatalogDependencyRole.MANUAL, null, null);
		}

		/**
		 * A manual dependency, one a user sets
		 *
		 * @param id          the engine id or project id
		 * @param type        its type
		 * @param name        its key, or null
		 * @param description what it is for, or null
		 * @return the dependency
		 */
		public static Dependency manual(String id, String type, String name, String description) {
			return new Dependency(id, type, false, CatalogDependencyRole.MANUAL, name, description);
		}

		/**
		 * A dependency a save reactor derived from the item's configuration, with the
		 * words its role holds for every link
		 * ({@link CatalogDependencyRole#fixedDescription()}).
		 *
		 * @param id   the engine id or project id
		 * @param type its type
		 * @param role why the link exists; not MANUAL
		 * @return the dependency
		 */
		public static Dependency automatic(String id, String type, CatalogDependencyRole role) {
			return automatic(id, type, role, role == null ? null : role.fixedDescription());
		}

		/**
		 * A dependency a save reactor derived from the item's configuration, with words
		 * written for this link.
		 *
		 * @param id          the engine id or project id
		 * @param type        its type
		 * @param role        why the link exists; not MANUAL
		 * @param description what it is for, in words
		 * @return the dependency
		 */
		public static Dependency automatic(String id, String type, CatalogDependencyRole role, String description) {
			if (role == null || !role.isAutomatic()) {
				throw new IllegalArgumentException("An automatic dependency needs a role other than MANUAL");
			}
			return new Dependency(id, type, true, role, null, description);
		}

		/**
		 * Whether this is a manual dependency, one a user sets
		 *
		 * @return true for a manual dependency, false for one a save reactor derived
		 */
		public boolean isManual() {
			return !isAutomatic;
		}

		/**
		 * The key that tells whether a catalog item has this dependency already.
		 *
		 * @return the id for a manual dependency, or the id and role for an automatic
		 *         one
		 */
		private String key() {
			// Repeats are found by this key: a manual dependency counts once per id, and
			// an automatic one once per id and role, so one id can have several roles
			return isManual() ? id : id + "|" + role.name();
		}
	}

	/** Work run in a transaction on the security database */
	@FunctionalInterface
	private interface WriteWork {
		/**
		 * Does the work on the transaction's connection, without committing it.
		 *
		 * @param connection the security database connection the transaction is on
		 * @throws Exception when the work fails, which rolls the transaction back
		 */
		void run(Connection connection) throws Exception;
	}

	/**
	 * Visible to this package only. Every method here is static, so none needs an
	 * instance.
	 */
	SecurityCatalogDependencyUtils() {

	}

	/**
	 * The filter that a dependency is a project, for choosing between the ENGINE
	 * and PROJECT columns of a dependency
	 *
	 * @return the filter, on the dependency's type being one of the project types
	 */
	private static SimpleQueryFilter projectDependencyFilter() {
		return SimpleQueryFilter.makeColToValFilter(TABLE + "__DEPENDENCYTYPE", "==",
				new ArrayList<>(CatalogTypes.projectTypes()));
	}

	/*
	 * Types and permissions
	 */

	/**
	 * The type of a catalog item, as the security database has it. The id alone
	 * names the item, so a caller never gives its type.
	 *
	 * @param catalogId an engine id or project id
	 * @return its engine type or project type
	 * @throws IllegalArgumentException when the security database has no such item
	 */
	public static String resolveCatalogType(String catalogId) {
		String stored = CatalogTypes.readTypeOf(catalogId);
		if (stored == null) {
			throw new IllegalArgumentException("No engine or project has the id " + catalogId);
		}
		return stored;
	}

	/**
	 * The type of a catalog item, as the security database has it, for a user who
	 * asks to view it. An item that does not exist and an item the user cannot view
	 * get the same answer, so the answer does not say which ids exist.
	 *
	 * @param user      the user
	 * @param catalogId an engine id or project id
	 * @return its engine type or project type
	 * @throws IllegalArgumentException when the item does not exist or the user
	 *                                  cannot view it
	 */
	public static String resolveCatalogTypeForViewer(User user, String catalogId) {
		String stored = CatalogTypes.readTypeOf(catalogId);
		if (stored == null || !userCanView(user, catalogId, stored)) {
			throw new IllegalArgumentException(
					"Engine or project " + catalogId + " does not exist or user does not have access to view it");
		}
		return stored;
	}

	/**
	 * The type of a catalog item, as the security database has it, for a user who
	 * asks what it depends on: one they can view, or a discoverable one. An item
	 * that does not exist and an item the user can neither view nor discover get
	 * the same answer, so the answer does not say which ids exist.
	 *
	 * @param user      the user
	 * @param catalogId an engine id or project id
	 * @return its engine type or project type
	 * @throws IllegalArgumentException when the item does not exist, or the user
	 *                                  cannot view it and it is not discoverable
	 */
	public static String resolveVisibleCatalogType(User user, String catalogId) {
		String stored = CatalogTypes.readTypeOf(catalogId);
		if (stored == null || !(userCanView(user, catalogId, stored) || isDiscoverable(catalogId, stored))) {
			throw new IllegalArgumentException(
					"Engine or project " + catalogId + " does not exist or user does not have access to view it");
		}
		return stored;
	}

	/**
	 * The type of a catalog item, as the security database has it, for a user who
	 * asks to edit it or its dependencies. An item that does not exist and an item
	 * the user cannot edit get the same answer, so the answer does not say which
	 * ids exist.
	 *
	 * @param user      the user
	 * @param catalogId an engine id or project id
	 * @return its engine type or project type
	 * @throws IllegalArgumentException when the item does not exist or the user
	 *                                  cannot edit it
	 */
	public static String resolveCatalogTypeForEditor(User user, String catalogId) {
		String stored = CatalogTypes.readTypeOf(catalogId);
		if (stored == null || !userCanEdit(user, catalogId, stored)) {
			throw new IllegalArgumentException(
					"Engine or project " + catalogId + " does not exist or user does not have access to edit it");
		}
		return stored;
	}

	/**
	 * The types of the engines and projects an editor of a catalog item asks to set
	 * as its manual dependencies, as the security database has them. The editor can
	 * set an engine or project they can view, and one the item already has as a
	 * manual dependency, so they keep the ones another editor set: the item's
	 * viewers see its dependencies whether or not they can view them. An id that
	 * does not exist and an id the editor cannot set are both left out, so the
	 * answer does not say which ids exist.
	 *
	 * @param user          the editor
	 * @param catalogId     the engine id or project id that has the dependencies
	 * @param dependencyIds the engine ids and project ids asked for
	 * @return the engine type or project type of each id the editor can set, by id
	 * @throws IllegalStateException when the item's manual dependencies cannot be
	 *                               read
	 */
	public static Map<String, String> resolveDependencyTypesForEditor(User user, String catalogId,
			Collection<String> dependencyIds) {
		Map<String, String> storedTypeById = CatalogTypes.readTypesOf(dependencyIds);
		Set<String> manualDependencyIds = readManualDependencyIds(catalogId);
		Map<String, String> settableTypeById = new HashMap<>();
		for (Map.Entry<String, String> stored : storedTypeById.entrySet()) {
			String dependencyId = stored.getKey();
			String dependencyType = stored.getValue();
			if (manualDependencyIds.contains(dependencyId) || userCanView(user, dependencyId, dependencyType)) {
				settableTypeById.put(dependencyId, dependencyType);
			}
		}
		return settableTypeById;
	}

	/**
	 * The ids of the manual dependencies a catalog item has, rows from before
	 * IS_AUTOMATIC included, read from the security database so every server of a
	 * cluster gives the same answer
	 *
	 * @param catalogId the engine id or project id
	 * @return the ids
	 * @throws IllegalStateException when they cannot be read
	 */
	private static Set<String> readManualDependencyIds(String catalogId) {
		try {
			return new HashSet<>(QueryExecutionUtility.queryList(SystemEngineRegistry.getSecurityDb(),
					"SELECT DEPENDENCYID FROM " + TABLE + " WHERE CATALOGID=? AND " + MANUAL_ROWS, ps -> {
						ps.setString(1, catalogId);
						ps.setBoolean(2, false);
					}, rs -> rs.getString(1)));
		} catch (Exception e) {
			throw new IllegalStateException("Unable to read the manual dependencies of " + catalogId, e);
		}
	}

	/**
	 * Whether a user can view a catalog item
	 *
	 * @param user        the user
	 * @param catalogId   an engine id or project id
	 * @param catalogType its engine type or project type
	 * @return whether they can view it
	 */
	public static boolean userCanView(User user, String catalogId, String catalogType) {
		if (CatalogTypes.isProjectType(catalogType)) {
			return SecurityProjectUtils.userCanViewProject(user, catalogId);
		}
		return SecurityEngineUtils.userCanViewEngine(user, catalogId);
	}

	/**
	 * Whether a catalog item is discoverable, so every user can find it and see
	 * what it is
	 *
	 * @param catalogId   an engine id or project id
	 * @param catalogType its engine type or project type
	 * @return whether it is discoverable
	 */
	public static boolean isDiscoverable(String catalogId, String catalogType) {
		if (CatalogTypes.isProjectType(catalogType)) {
			return SecurityProjectUtils.projectIsDiscoverable(catalogId);
		}
		return SecurityEngineUtils.engineIsDiscoverable(catalogId);
	}

	/**
	 * Whether a user can edit a catalog item, and so its dependencies
	 *
	 * @param user        the user
	 * @param catalogId   an engine id or project id
	 * @param catalogType its engine type or project type
	 * @return whether they can edit it
	 */
	public static boolean userCanEdit(User user, String catalogId, String catalogType) {
		if (CatalogTypes.isProjectType(catalogType)) {
			return SecurityProjectUtils.userCanEditProject(user, catalogId);
		}
		return SecurityEngineUtils.userCanEditEngine(user, catalogId);
	}

	/**
	 * Reads the types of engine ids and project ids from the security database,
	 * together ({@link CatalogTypes#readTypesOf}). Never loads or pulls an engine
	 * or project.
	 *
	 * @param ids    engine ids and project ids
	 * @param failed collects the ids that have no engine type or project type, such
	 *               as one in neither table, when not null
	 * @return the dependencies of the ids found, in order, once each
	 */
	public static List<Dependency> resolveDependencies(Collection<String> ids, Collection<String> failed) {
		List<Dependency> dependencies = new ArrayList<>();
		Map<String, String> typeById = CatalogTypes.readTypesOf(ids);
		Set<String> seen = new HashSet<>();
		for (String id : ids) {
			if (id == null || !seen.add(id)) {
				continue;
			}
			String type = typeById.get(id);
			if (type == null) {
				classLogger.warn("{} is not an engine or a project, so it is not a dependency", id);
				if (failed != null) {
					failed.add(id);
				}
				continue;
			}
			dependencies.add(new Dependency(id, type));
		}
		return dependencies;
	}

	/*
	 * Writes
	 *
	 * A catalog item has two kinds of dependencies. Manual ones (IS_AUTOMATIC
	 * false, or null for a row from before the column) are set by a user with
	 * SetCatalogDependencies. Automatic ones are derived by a save reactor from the
	 * item's configuration, each under its role, and only that reactor changes
	 * them. Writing one kind never touches the other, except that an automatic
	 * dependency replaces a row from before the column on the same item, so an item
	 * saved again does not list a dependency twice.
	 */

	/**
	 * Replaces the manual dependencies of a catalog item, keeping the automatic
	 * ones, in one transaction.
	 *
	 * @param user         who sets them
	 * @param catalogId    the engine id or project id
	 * @param catalogType  its engine type or project type
	 * @param dependencies the manual dependencies; an empty list removes them all
	 * @throws IllegalArgumentException when the user cannot edit the item, or two
	 *                                  have the same name
	 * @throws IllegalStateException    when they cannot be saved; nothing is
	 *                                  changed
	 */
	public static void setManualDependencies(User user, String catalogId, String catalogType,
			Collection<Dependency> dependencies) {
		String normalizedCatalogType = CatalogTypes.normalize(catalogType);
		requireEditor(user, catalogId, normalizedCatalogType);
		List<Dependency> manual = new ArrayList<>();
		for (Dependency dependency : withoutSelfAndRepeats(catalogId, dependencies)) {
			manual.add(
					Dependency.manual(dependency.id(), dependency.type(), dependency.name(), dependency.description()));
		}
		checkUniqueNames(manual);
		inTransaction(catalogId, "set the dependencies of", connection -> {
			// Clears the manual rows, those from before IS_AUTOMATIC included, and
			// leaves the automatic ones
			QueryExecutionUtility.executeUpdate(connection,
					"DELETE FROM " + TABLE + " WHERE CATALOGID=? AND " + MANUAL_ROWS, ps -> {
						ps.setString(1, catalogId);
						ps.setBoolean(2, false);
					});
			insert(connection, user, catalogId, normalizedCatalogType, manual);
		});
	}

	/**
	 * Replaces the automatic dependencies of a catalog item under some roles with
	 * the ones given, in one transaction. Dependencies under other roles, and the
	 * manual ones, are kept, so each save reactor replaces only the roles it
	 * derives.
	 *
	 * @param user         who saved the item
	 * @param catalogId    the engine id or project id
	 * @param catalogType  its engine type or project type
	 * @param roles        the roles the caller derives
	 * @param dependencies the dependencies it derived now, each under one of the
	 *                     roles; an empty list removes them all
	 * @throws IllegalArgumentException when the user cannot edit the item
	 * @throws IllegalStateException    when they cannot be saved; nothing is
	 *                                  changed
	 */
	public static void syncAutomaticDependencies(User user, String catalogId, String catalogType,
			Collection<CatalogDependencyRole> roles, Collection<Dependency> dependencies) {
		if (roles == null || roles.isEmpty()) {
			return;
		}
		String normalizedCatalogType = CatalogTypes.normalize(catalogType);
		requireEditor(user, catalogId, normalizedCatalogType);
		List<Dependency> automatic = requireAutomaticWithRoles(catalogId, roles, dependencies);
		List<String> roleNames = roles.stream().map(CatalogDependencyRole::name).distinct().toList();
		inTransaction(catalogId, "save the automatic dependencies of", connection -> {
			// Clears the automatic rows under the caller's roles, and the rows from
			// before IS_AUTOMATIC on the same dependencies, which the new rows stand for
			deleteAutomatic(connection, catalogId, roleNames);
			deleteRowsWithNoAutomaticFlag(connection, catalogId, automatic);
			insert(connection, user, catalogId, normalizedCatalogType, automatic);
		});
	}

	/**
	 * Adds automatic dependencies to a catalog item, keeping every one it has, in
	 * one transaction.
	 *
	 * @param user         who saved the item
	 * @param catalogId    the engine id or project id
	 * @param catalogType  its engine type or project type
	 * @param dependencies the automatic dependencies to add; ones it has already
	 *                     under the same role are skipped
	 * @throws IllegalArgumentException when the user cannot edit the item
	 * @throws IllegalStateException    when they cannot be saved; nothing is
	 *                                  changed
	 */
	public static void addAutomaticDependencies(User user, String catalogId, String catalogType,
			Collection<Dependency> dependencies) {
		String normalizedCatalogType = CatalogTypes.normalize(catalogType);
		requireEditor(user, catalogId, normalizedCatalogType);
		List<Dependency> automatic = requireAutomaticWithRoles(catalogId, Arrays.asList(CatalogDependencyRole.values()),
				dependencies);
		inTransaction(catalogId, "add automatic dependencies to", connection -> {
			// The automatic links the item has, keyed as Dependency.key keys them, so a
			// dependency it already has under the same role is skipped
			Set<String> existing = new HashSet<>(QueryExecutionUtility.queryList(connection,
					"SELECT DEPENDENCYID, ROLE FROM " + TABLE + " WHERE CATALOGID=? AND IS_AUTOMATIC = ?", ps -> {
						ps.setString(1, catalogId);
						ps.setBoolean(2, true);
					}, rs -> rs.getString(1) + "|" + CatalogDependencyRole.fromStored(rs.getString(2)).name()));
			List<Dependency> toAdd = automatic.stream().filter(d -> !existing.contains(d.key())).toList();
			deleteRowsWithNoAutomaticFlag(connection, catalogId, toAdd);
			insert(connection, user, catalogId, normalizedCatalogType, toAdd);
		});
	}

	/**
	 * Removes one automatic dependency of a catalog item, under one role. The
	 * manual dependencies on the same engine or project are kept, apart from a row
	 * from before IS_AUTOMATIC, which the same save most likely wrote, so it is
	 * removed with it.
	 *
	 * @param user         who saved the item
	 * @param catalogId    the engine id or project id
	 * @param catalogType  its engine type or project type
	 * @param dependencyId the engine id or project id
	 * @param role         the role it no longer has
	 * @throws IllegalArgumentException when the user cannot edit the item
	 * @throws IllegalStateException    when it cannot be removed
	 */
	public static void removeAutomaticDependency(User user, String catalogId, String catalogType, String dependencyId,
			CatalogDependencyRole role) {
		requireEditor(user, catalogId, CatalogTypes.normalize(catalogType));
		inTransaction(catalogId, "remove an automatic dependency of", connection -> {
			QueryExecutionUtility.executeUpdate(connection,
					"DELETE FROM " + TABLE + " WHERE CATALOGID=? AND DEPENDENCYID=? AND IS_AUTOMATIC = ? AND ROLE=?",
					ps -> {
						ps.setString(1, catalogId);
						ps.setString(2, dependencyId);
						ps.setBoolean(3, true);
						ps.setString(4, role.name());
					});
			deleteRowsWithNoAutomaticFlagForIds(connection, catalogId, List.of(dependencyId));
		});
	}

	/**
	 * How many automatic dependency rows a catalog item has, one for each
	 * dependency and role
	 *
	 * @param catalogId the engine id or project id
	 * @return the count of its automatic rows
	 * @throws IllegalStateException when they cannot be counted
	 */
	public static int countAutomaticDependencies(String catalogId) {
		try {
			Integer count = QueryExecutionUtility.queryOne(SystemEngineRegistry.getSecurityDb(),
					"SELECT COUNT(*) FROM " + TABLE + " WHERE CATALOGID=? AND IS_AUTOMATIC = ?", ps -> {
						ps.setString(1, catalogId);
						ps.setBoolean(2, true);
					}, rs -> rs.getInt(1));
			return count == null ? 0 : count;
		} catch (Exception e) {
			throw new IllegalStateException("Unable to count the automatic dependencies of " + catalogId, e);
		}
	}

	/**
	 * Replaces every dependency of a catalog item, manual and automatic, with the
	 * ones given, as they are, in one transaction. For an item that was just
	 * imported with its dependency file.
	 *
	 * @param user         who imported it
	 * @param catalogId    the engine id or project id
	 * @param catalogType  its engine type or project type
	 * @param dependencies its dependencies
	 * @throws IllegalArgumentException when the user cannot edit the item, or two
	 *                                  manual ones have the same name
	 * @throws IllegalStateException    when they cannot be saved; nothing is
	 *                                  changed
	 */
	public static void replaceAllDependencies(User user, String catalogId, String catalogType,
			Collection<Dependency> dependencies) {
		String normalizedCatalogType = CatalogTypes.normalize(catalogType);
		requireEditor(user, catalogId, normalizedCatalogType);
		List<Dependency> kept = withoutSelfAndRepeats(catalogId, dependencies);
		checkUniqueNames(kept.stream().filter(Dependency::isManual).toList());
		inTransaction(catalogId, "set the dependencies of", connection -> {
			QueryExecutionUtility.executeUpdate(connection, "DELETE FROM " + TABLE + " WHERE CATALOGID=?",
					ps -> ps.setString(1, catalogId));
			insert(connection, user, catalogId, normalizedCatalogType, kept);
		});
	}

	/**
	 * Keeps a project's type current on every link it is part of: the links to what
	 * it depends on, and the links of the items that depend on it. Runs on the
	 * caller's connection, in the transaction that changes the project's type, so
	 * the project and its links never disagree, and the caller marks the links
	 * changed once that transaction has committed
	 * ({@link CatalogDependencyLinks#markChanged()}). A type that is not a project
	 * type changes nothing.
	 *
	 * @param connection  the security database connection, in the caller's
	 *                    transaction
	 * @param projectId   the project id
	 * @param projectType its new project type
	 * @throws Exception when the links cannot be updated
	 */
	static void updateProjectType(Connection connection, String projectId, String projectType) throws Exception {
		String catalogType = CatalogTypes.normalizeOrNull(projectType);
		if (!CatalogTypes.isProjectType(catalogType)) {
			return;
		}
		QueryExecutionUtility.executeUpdate(connection, "UPDATE " + TABLE + " SET CATALOGTYPE=? WHERE CATALOGID=?",
				ps -> {
					ps.setString(1, catalogType);
					ps.setString(2, projectId);
				});
		QueryExecutionUtility.executeUpdate(connection,
				"UPDATE " + TABLE + " SET DEPENDENCYTYPE=? WHERE DEPENDENCYID=?", ps -> {
					ps.setString(1, catalogType);
					ps.setString(2, projectId);
				});
	}

	/**
	 * Deletes every dependency of an engine or project that is being deleted,
	 * manual and automatic. The items that depend on it keep their links to it, so
	 * their owners still see what they lost. A failure is logged and not thrown, so
	 * the rest of the item's rows are still deleted.
	 *
	 * @param catalogId the engine id or project id
	 */
	static void deleteAllDependencies(String catalogId) {
		try {
			QueryExecutionUtility.executeUpdate(SystemEngineRegistry.getSecurityDb(),
					"DELETE FROM " + TABLE + " WHERE CATALOGID=?", ps -> ps.setString(1, catalogId));
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to delete the dependencies of {}", Utility.cleanLogString(catalogId), e);
		} finally {
			// The kept links are read again on the next read, whether the delete
			// committed or not
			CatalogDependencyLinks.markChanged();
		}
	}

	/**
	 * Requires the user to be able to edit the catalog item whose dependencies are
	 * written, as every other write to an engine or a project does
	 * ({@link ResourceWriteAccess}): an editor or owner, its creator before anyone
	 * is given access to it, an admin in an admin reactor, or the platform's own
	 * work for no user ({@link prerna.engine.impl.pipeline.PlatformOperation}).
	 *
	 * @param user        the signed in user, or null for the platform's own work
	 * @param catalogId   the engine id or project id
	 * @param catalogType its engine type or project type
	 * @throws IllegalArgumentException when the user cannot edit the item
	 */
	private static void requireEditor(User user, String catalogId, String catalogType) {
		if (CatalogTypes.isProjectType(catalogType)) {
			ResourceWriteAccess.requireProject(user, catalogId, AccessPermissionEnum.EDIT);
		} else {
			ResourceWriteAccess.requireEngine(user, catalogId, AccessPermissionEnum.EDIT);
		}
	}

	/**
	 * Runs a write to the links in one transaction, and marks the links changed
	 * once it has ended ({@link CatalogDependencyLinks#markChanged()}), so the next
	 * read reads them again.
	 *
	 * @param catalogId the engine id or project id whose links are written
	 * @param action    what the write does, for the log, such as {@code set the
	 *                  dependencies of}
	 * @param work      the write
	 * @throws IllegalStateException when the write fails; nothing is changed
	 */
	private static void inTransaction(String catalogId, String action, WriteWork work) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, connection -> {
				work.run(connection);
				return null;
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to {} {}", action, catalogId, e);
			throw new IllegalStateException("Unable to save the dependencies of " + catalogId, e);
		} finally {
			// The transaction has committed or rolled back, so the next read of the links
			// sees what the database holds now
			CatalogDependencyLinks.markChanged();
		}
	}

	/**
	 * Refuses manual dependencies that share a name, since an app's code finds a
	 * dependency by its name ({@link #getNamedDependencies}). Names that differ
	 * only in case count as the same, and dependencies with no name are not
	 * compared.
	 *
	 * @param manual the manual dependencies of one catalog item
	 * @throws IllegalArgumentException when two have the same name
	 */
	private static void checkUniqueNames(Collection<Dependency> manual) {
		Set<String> names = new HashSet<>();
		for (Dependency dependency : manual) {
			String name = dependency.name();
			// Names that differ only in case count as the same name
			if (name != null && !names.add(name.toLowerCase(Locale.ROOT))) {
				throw new IllegalArgumentException(
						"Two dependencies are named '" + name + "'; each name must be unique");
			}
		}
	}

	/**
	 * Checks that every dependency is an automatic one under a role the caller
	 * derives, and leaves out a link of the catalog item to itself and a dependency
	 * given twice under the same role.
	 *
	 * @param catalogId    the engine id or project id the dependencies are for
	 * @param roles        the roles the caller derives
	 * @param dependencies the dependencies the caller gave, or null for none
	 * @return the dependencies to save, in the order given
	 * @throws IllegalArgumentException when one is manual or has another role
	 */
	private static List<Dependency> requireAutomaticWithRoles(String catalogId, Collection<CatalogDependencyRole> roles,
			Collection<Dependency> dependencies) {
		List<Dependency> automatic = new ArrayList<>();
		if (dependencies == null) {
			return automatic;
		}
		Set<String> seen = new HashSet<>();
		for (Dependency dependency : dependencies) {
			// A caller writes only the roles it derives, so a manual dependency, or one
			// under a role it did not name, is refused
			if (dependency.isManual() || !roles.contains(dependency.role())) {
				throw new IllegalArgumentException(
						"An automatic dependency must have one of the roles " + roles + ", not " + dependency.role());
			}
			if (dependency.id().equals(catalogId)) {
				classLogger.warn("{} cannot depend on itself", catalogId);
				continue;
			}
			if (seen.add(dependency.key())) {
				automatic.add(dependency);
			}
		}
		return automatic;
	}

	/**
	 * Deletes a catalog item's automatic dependencies under some roles, and leaves
	 * its manual ones and those under other roles.
	 *
	 * @param connection the security database connection, in the caller's
	 *                   transaction
	 * @param catalogId  the engine id or project id
	 * @param roleNames  the names of the roles, at least one
	 * @throws Exception when the rows cannot be deleted
	 */
	private static void deleteAutomatic(Connection connection, String catalogId, List<String> roleNames)
			throws Exception {
		String placeholders = String.join(", ", Collections.nCopies(roleNames.size(), "?"));
		QueryExecutionUtility.executeUpdate(connection,
				"DELETE FROM " + TABLE + " WHERE CATALOGID=? AND IS_AUTOMATIC = ? AND ROLE IN (" + placeholders + ")",
				ps -> {
					ps.setString(1, catalogId);
					ps.setBoolean(2, true);
					for (int i = 0; i < roleNames.size(); i++) {
						ps.setString(3 + i, roleNames.get(i));
					}
				});
	}

	/**
	 * Deletes the rows from before IS_AUTOMATIC that the dependencies now stand for
	 *
	 * @param connection   the security database connection, in the caller's
	 *                     transaction
	 * @param catalogId    the engine id or project id that has the dependencies
	 * @param dependencies the automatic dependencies being saved
	 * @throws Exception when the rows cannot be deleted
	 */
	private static void deleteRowsWithNoAutomaticFlag(Connection connection, String catalogId,
			List<Dependency> dependencies) throws Exception {
		Set<String> ids = new LinkedHashSet<>();
		for (Dependency dependency : dependencies) {
			ids.add(dependency.id());
		}
		deleteRowsWithNoAutomaticFlagForIds(connection, catalogId, ids);
	}

	/**
	 * Deletes a catalog item's rows that have no IS_AUTOMATIC value and link it to
	 * one of the given ids.
	 *
	 * @param connection the security database connection, in the caller's
	 *                   transaction
	 * @param catalogId  the engine id or project id that has the dependencies
	 * @param ids        the ids of the dependencies; an empty collection deletes
	 *                   nothing
	 * @throws Exception when the rows cannot be deleted
	 */
	private static void deleteRowsWithNoAutomaticFlagForIds(Connection connection, String catalogId,
			Collection<String> ids) throws Exception {
		if (ids.isEmpty()) {
			return;
		}
		QueryExecutionUtility.executeBatch(connection,
				"DELETE FROM " + TABLE + " WHERE CATALOGID=? AND DEPENDENCYID=? AND IS_AUTOMATIC IS NULL", ids,
				(ps, id) -> {
					ps.setString(1, catalogId);
					ps.setString(2, id);
				});
	}

	/**
	 * Records the dependencies of a catalog item that has just been saved. The
	 * item's save has already happened, so a write that fails is logged and does
	 * not fail the save: SyncCatalogDependencies and AdminSyncCatalogDependencies
	 * work the automatic dependencies out again from what the item has saved.
	 *
	 * @param catalogId the engine id or project id that was saved
	 * @param write     reads what the item depends on and writes it
	 */
	public static void recordAfterSave(String catalogId, Runnable write) {
		try {
			write.run();
		} catch (RuntimeException e) {
			classLogger.warn("Saved {} but could not record its dependencies", catalogId, e);
		}
	}

	/*
	 * Export and import
	 */

	/**
	 * Reads the dependency file of an exported engine or project, when it has one.
	 *
	 * @param file the {@code <name>_dependencies.json} file
	 * @return its rows, or an empty list when there is no file or it cannot be read
	 */
	public static List<Map<String, Object>> readDependencyFile(File file) {
		if (file == null || !file.isFile()) {
			return new ArrayList<>();
		}
		try {
			List<Map<String, Object>> rows = new ArrayList<>();
			if (GsonUtility.readJsonFileToObject(file, List.class) instanceof List<?> read) {
				for (Object row : read) {
					if (row instanceof Map<?, ?> fields) {
						Map<String, Object> copy = new LinkedHashMap<>();
						fields.forEach((key, value) -> copy.put(String.valueOf(key), value));
						rows.add(copy);
					}
				}
			}
			return rows;
		} catch (Exception e) {
			classLogger.warn("Unable to read the dependencies in {}", file.getName(), e);
			return new ArrayList<>();
		}
	}

	/**
	 * Reads the rows of an exported dependency file as dependencies. Exports from
	 * this release give catalog_id and catalog_type; older ones give engine_id and
	 * engine_type, where a project's type is PROJECT. Each type is read from the
	 * security database when it has the item. Otherwise the exported type is kept
	 * when it is an engine type or project type, and the row is left out when it is
	 * not, such as an old PROJECT. A row of an export from before roles has no link
	 * fields and reads as a manual dependency.
	 *
	 * @param rows the rows of an exported dependency file
	 * @return the dependencies, in order
	 */
	public static List<Dependency> fromExported(List<Map<String, Object>> rows) {
		List<Dependency> dependencies = new ArrayList<>();
		if (rows == null) {
			return dependencies;
		}
		List<String> ids = new ArrayList<>();
		for (Map<String, Object> row : rows) {
			if (exportedId(row) instanceof String id) {
				ids.add(id);
			}
		}
		Map<String, String> typeById = CatalogTypes.readTypesOf(ids);
		for (Map<String, Object> row : rows) {
			Object typeValue = row.containsKey("catalog_type") ? row.get("catalog_type") : row.get("engine_type");
			if (!(exportedId(row) instanceof String id) || id.isBlank()) {
				continue;
			}
			String type = typeById.get(id);
			if (type == null && typeValue instanceof String exported) {
				type = CatalogTypes.normalizeOrNull(exported);
			}
			if (type == null) {
				classLogger.warn("Left out the exported dependency on {}: its type is not known", id);
				continue;
			}
			boolean automatic = Boolean.TRUE.equals(row.get("is_automatic"));
			Object role = row.get("role");
			Object name = row.get("dependency_name");
			Object description = row.get("dependency_description");
			CatalogDependencyRole storedRole = CatalogDependencyRole.fromStored(role instanceof String r ? r : null);
			// A row with no is_automatic or role, or with a role that is not known, reads
			// as a manual dependency
			if (automatic && storedRole.isAutomatic()) {
				dependencies
						.add(Dependency.automatic(id, type, storedRole, description instanceof String d ? d : null));
			} else {
				dependencies.add(Dependency.manual(id, type, name instanceof String n ? n : null,
						description instanceof String d ? d : null));
			}
		}
		return dependencies;
	}

	/**
	 * The id a row of an exported dependency file names: its catalog_id, or the
	 * engine_id of an export from before catalog types.
	 *
	 * @param row a row of an exported dependency file
	 * @return the id as the file holds it, or null
	 */
	private static Object exportedId(Map<String, Object> row) {
		return row.containsKey("catalog_id") ? row.get("catalog_id") : row.get("engine_id");
	}

	/**
	 * The dependencies given, without a link of the catalog item to itself and
	 * without a dependency given twice under the same role
	 *
	 * @param catalogId    the engine id or project id the dependencies are for
	 * @param dependencies the dependencies given, or null for none
	 * @return the dependencies to save, in the order given
	 */
	private static List<Dependency> withoutSelfAndRepeats(String catalogId, Collection<Dependency> dependencies) {
		List<Dependency> kept = new ArrayList<>();
		if (dependencies == null) {
			return kept;
		}
		Set<String> seen = new HashSet<>();
		for (Dependency dependency : dependencies) {
			if (dependency.id().equals(catalogId)) {
				classLogger.warn("{} cannot depend on itself", catalogId);
				continue;
			}
			if (seen.add(dependency.key())) {
				kept.add(dependency);
			}
		}
		return kept;
	}

	/**
	 * Adds dependency rows to a catalog item, with who added them and when. A
	 * manual one is saved under the MANUAL role, and only a manual one keeps a
	 * name.
	 *
	 * @param connection   the security database connection, in the caller's
	 *                     transaction
	 * @param user         the user who adds them, saved by their primary login, or
	 *                     null for the platform's own work, which saves none
	 * @param catalogId    the engine id or project id
	 * @param catalogType  its engine type or project type, already normalized
	 * @param dependencies the dependencies to add; an empty list adds nothing
	 * @throws Exception when the rows cannot be added
	 */
	private static void insert(Connection connection, User user, String catalogId, String catalogType,
			List<Dependency> dependencies) throws Exception {
		if (dependencies.isEmpty()) {
			return;
		}
		// The platform's own work has no user, so its links name no one who added them
		AccessToken token = user == null ? null : user.getPrimaryLoginToken();
		String userId = token == null ? null : token.getId();
		String userType = token == null ? null : token.getProvider().getLabel();
		Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();
		String query = "INSERT INTO " + TABLE
				+ " (CATALOGID, CATALOGTYPE, DEPENDENCYID, DEPENDENCYTYPE, USERID, TYPE, DATEADDED, IS_AUTOMATIC, ROLE, NAME, DESCRIPTION)"
				+ " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
		QueryExecutionUtility.executeBatch(connection, query, dependencies, (ps, dependency) -> {
			boolean automatic = !dependency.isManual();
			ps.setString(1, catalogId);
			ps.setString(2, catalogType);
			ps.setString(3, dependency.id());
			ps.setString(4, dependency.type());
			ps.setString(5, userId);
			ps.setString(6, userType);
			ps.setTimestamp(7, timestamp);
			ps.setBoolean(8, automatic);
			// A manual link is kept under the MANUAL role, and only a manual link has a
			// name
			ps.setString(9, automatic ? dependency.role().name() : CatalogDependencyRole.MANUAL.name());
			ps.setString(10, automatic ? null : dependency.name());
			ps.setString(11, dependency.description());
		});
	}

	/*
	 * Reads
	 */

	/**
	 * The direct dependencies of a catalog item
	 *
	 * @param catalogId the engine id or project id
	 * @return each as parent_id, catalog_id and catalog_type
	 */
	public static List<Map<String, Object>> getDependencies(String catalogId) {
		return getDependencies(catalogId, false);
	}

	/**
	 * The dependencies of a catalog item, with theirs when asked. Each item is
	 * visited once, so a cycle, such as an engine and a project that depend on each
	 * other, ends.
	 *
	 * @param catalogId       the engine id or project id
	 * @param subdependencies whether to add the dependencies of its dependencies,
	 *                        all the way down
	 * @return each as parent_id, catalog_id and catalog_type
	 */
	public static List<Map<String, Object>> getDependencies(String catalogId, boolean subdependencies) {
		List<Map<String, Object>> all = new ArrayList<>();
		walkDependencies(catalogId, subdependencies, new HashSet<>(), all,
				SecurityCatalogDependencyUtils::getDirectDependencies);
		return all;
	}

	/**
	 * The engines and projects a catalog item depends on directly, each once,
	 * though a dependency with more than one role has a row for each role
	 *
	 * @param catalogId the engine id or project id
	 * @return each as parent_id, catalog_id and catalog_type
	 */
	private static List<Map<String, Object>> getDirectDependencies(String catalogId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(TABLE + "__CATALOGID", "parent_id"));
		qs.addSelector(new QueryColumnSelector(TABLE + "__DEPENDENCYID", "catalog_id"));
		qs.addSelector(new QueryColumnSelector(TABLE + "__DEPENDENCYTYPE", "catalog_type"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(TABLE + "__CATALOGID", "==", catalogId));
		qs.setDistinct(true);
		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * The named dependencies of a catalog item: its manual links that have a
	 * dependency name, so an app's code can find a dependency by that name.
	 * Automatic links have no name and are left out.
	 *
	 * @param catalogId the engine id or project id
	 * @return each dependency id keyed by its dependency name
	 */
	public static Map<String, String> getNamedDependencies(String catalogId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(TABLE + "__NAME", "dependency_name"));
		qs.addSelector(new QueryColumnSelector(TABLE + "__DEPENDENCYID", "catalog_id"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(TABLE + "__CATALOGID", "==", catalogId));
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter(TABLE + "__ROLE", "==", CatalogDependencyRole.MANUAL.name()));
		Map<String, String> named = new HashMap<>();
		for (Map<String, Object> row : QueryExecutionUtility.flushRsToMap(securityDb, qs)) {
			String name = ValueUtils.trimToNull(row.get("dependency_name"));
			if (name != null && row.get("catalog_id") instanceof String id) {
				named.put(name, id);
			}
		}
		return named;
	}

	/**
	 * Collects the dependencies of a catalog item, and theirs in turn when asked. A
	 * catalog item visited already is not read again, so a cycle ends.
	 *
	 * @param catalogId       the engine id or project id to read
	 * @param subdependencies whether to go on to the dependencies of each
	 *                        dependency
	 * @param visited         the ids read so far, which this adds to
	 * @param all             the list the dependencies found are added to
	 * @param direct          reads the direct dependencies of one catalog item
	 */
	private static void walkDependencies(String catalogId, boolean subdependencies, Set<String> visited,
			List<Map<String, Object>> all, Function<String, List<Map<String, Object>>> direct) {
		if (!visited.add(catalogId)) {
			return;
		}
		for (Map<String, Object> dependency : direct.apply(catalogId)) {
			all.add(dependency);
			if (subdependencies) {
				walkDependencies((String) dependency.get("catalog_id"), true, visited, all, direct);
			}
		}
	}

	/**
	 * The delegated permission that applies to one dependency link: the permission
	 * the dependency gives the item that depends on it now, for a link whose role
	 * can have one
	 * ({@link CatalogDependencyRole#itemCanHaveDelegatedPermissions()}). An agent's
	 * run, an engine's own code, or an app's custom reactors use it in place of the
	 * signed in user's own. It is read where the engine access check reads it
	 * ({@link SecurityCachedAccessUtils#getDelegatedPermission}), so the two agree,
	 * and a permission that has ended does not count.
	 *
	 * @param catalogId      the item that has the dependency
	 * @param catalogType    its engine type or project type
	 * @param dependencyId   the engine or project it depends on
	 * @param dependencyType that one's engine type or project type
	 * @param role           why the link exists
	 * @return the level; null when the dependency gives the item none, the link's
	 *         role cannot have one, or a type is not known
	 */
	public static AccessPermissionEnum getDelegatedPermissionForLink(String catalogId, String catalogType,
			String dependencyId, String dependencyType, CatalogDependencyRole role) {
		String knownCatalogType = CatalogTypes.normalizeOrNull(catalogType);
		String knownDependencyType = CatalogTypes.normalizeOrNull(dependencyType);
		if (role == null || !role.itemCanHaveDelegatedPermissions() || knownCatalogType == null
				|| knownDependencyType == null) {
			return null;
		}
		// A project holds its delegated permissions as an app, and an engine under its
		// own engine type
		EngineGrantee item = CatalogTypes.isProjectType(knownCatalogType) ? EngineGrantee.ofProject(catalogId)
				: new EngineGrantee(catalogId, knownCatalogType);
		return SecurityCachedAccessUtils.getDelegatedPermission(item, dependencyId,
				CatalogTypes.isProjectType(knownDependencyType));
	}

	/**
	 * The grantee whose delegated permission covers a link, for a user who cannot
	 * use the dependency themselves. It is the item that depends on it, when the
	 * dependency gives that item a permission
	 * ({@link #getDelegatedPermissionForLink}). For an engine that depends on
	 * another engine, it is otherwise the app or agent whose code is behind the
	 * engine's calls, when the dependency gives that one a permission, as the
	 * engine access check counts the app that started a chain of engine calls.
	 *
	 * @param catalogId      the item that has the dependency
	 * @param catalogType    its engine type or project type
	 * @param dependencyId   the engine or project it depends on
	 * @param dependencyType that one's engine type or project type
	 * @param role           why the link exists
	 * @param appBehindCalls the project id of the app or agent whose code is behind
	 *                       the calls the item makes, or null when it is called for
	 *                       the user alone
	 * @return the id of the item, or of the app or agent; null when no delegated
	 *         permission covers the link
	 */
	public static String getGranteeForLink(String catalogId, String catalogType, String dependencyId,
			String dependencyType, CatalogDependencyRole role, String appBehindCalls) {
		if (getDelegatedPermissionForLink(catalogId, catalogType, dependencyId, dependencyType, role) != null) {
			return catalogId;
		}
		// No other grantee is asked when no app is behind the calls, the app is the
		// item itself, which was asked above, or the link's calls run as the user
		if (appBehindCalls == null || appBehindCalls.equals(catalogId) || role == null
				|| !role.itemCanHaveDelegatedPermissions()) {
			return null;
		}
		if (!CatalogTypes.isEngineType(catalogType) || !CatalogTypes.isEngineType(dependencyType)) {
			return null;
		}
		return SecurityCachedAccessUtils.getDelegatedPermission(EngineGrantee.ofProject(appBehindCalls), dependencyId,
				false) == null ? null : appBehindCalls;
	}

	/**
	 * The direct dependencies of a catalog item with their names and settings, as
	 * written to an export
	 *
	 * @param catalogId the engine id or project id
	 * @return each with parent_id, catalog_id, catalog_type, catalog_name,
	 *         catalog_subtype, catalog_date_created, catalog_discoverable and
	 *         catalog_global
	 */
	public static List<Map<String, Object>> getDependencyDetails(String catalogId) {
		return getDependencyDetails(catalogId, false);
	}

	/**
	 * The dependencies of a catalog item with their names and settings, with theirs
	 * when asked
	 *
	 * @param catalogId       the engine id or project id
	 * @param subdependencies whether to add the dependencies of its dependencies
	 * @return each as {@link #getDependencyDetails(String)} gives them
	 */
	public static List<Map<String, Object>> getDependencyDetails(String catalogId, boolean subdependencies) {
		List<Map<String, Object>> all = new ArrayList<>();
		walkDependencies(catalogId, subdependencies, new HashSet<>(), all,
				SecurityCatalogDependencyUtils::readDependencyDetails);
		return all;
	}

	/**
	 * Reads the direct dependencies of one catalog item with their names and
	 * settings, one row for each role a dependency is linked under.
	 *
	 * @param catalogId the engine id or project id
	 * @return the rows, with the columns {@link #addDetailSelectors} selects
	 */
	private static List<Map<String, Object>> readDependencyDetails(String catalogId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		addDetailSelectors(qs, catalogId);
		return normalizeLinks(QueryExecutionUtility.flushRsToMap(securityDb, qs));
	}

	/**
	 * Reads each row's link as its kind: a row from before IS_AUTOMATIC is a manual
	 * one with the MANUAL role, and an automatic one never has a name
	 *
	 * @param rows the rows of a detail query, which are changed
	 * @return the same rows
	 */
	private static List<Map<String, Object>> normalizeLinks(List<Map<String, Object>> rows) {
		for (Map<String, Object> row : rows) {
			boolean automatic = Boolean.TRUE.equals(row.get("is_automatic"));
			row.put("is_automatic", automatic);
			row.put("role", automatic ? CatalogDependencyRole.fromStored((String) row.get("role")).name()
					: CatalogDependencyRole.MANUAL.name());
			if (automatic) {
				row.put("dependency_name", null);
			}
		}
		return rows;
	}

	/**
	 * Adds the selectors, joins and filter every detail query shares: the
	 * dependency and its type; the link itself, one row per role, with whether it
	 * is automatic, its role, name and description; and the dependency's name,
	 * subtype, date created, discoverable and global from ENGINE or PROJECT
	 *
	 * @param qs        the query to add them to
	 * @param catalogId the engine id or project id whose dependencies are read
	 */
	private static void addDetailSelectors(SelectQueryStruct qs, String catalogId) {
		qs.addSelector(new QueryColumnSelector(TABLE + "__CATALOGID", "parent_id"));
		qs.addSelector(new QueryColumnSelector(TABLE + "__DEPENDENCYID", "catalog_id"));
		qs.addSelector(new QueryColumnSelector(TABLE + "__DEPENDENCYTYPE", "catalog_type"));
		qs.addSelector(new QueryColumnSelector(TABLE + "__IS_AUTOMATIC", "is_automatic"));
		qs.addSelector(new QueryColumnSelector(TABLE + "__ROLE", "role"));
		qs.addSelector(new QueryColumnSelector(TABLE + "__NAME", "dependency_name"));
		qs.addSelector(new QueryColumnSelector(TABLE + "__DESCRIPTION", "dependency_description"));
		// A dependency is a row of ENGINE or of PROJECT, so each detail comes from
		// PROJECT when its type is a project type and from ENGINE otherwise
		qs.addSelector(QueryIfSelector.makeQueryIfSelector(projectDependencyFilter(),
				new QueryColumnSelector("PROJECT__PROJECTNAME"), new QueryColumnSelector("ENGINE__ENGINENAME"),
				"catalog_name"));
		qs.addSelector(
				QueryIfSelector.makeQueryIfSelector(projectDependencyFilter(), new QueryColumnSelector("PROJECT__TYPE"),
						new QueryColumnSelector("ENGINE__ENGINESUBTYPE"), "catalog_subtype"));
		qs.addSelector(QueryIfSelector.makeQueryIfSelector(projectDependencyFilter(),
				new QueryColumnSelector("PROJECT__DATECREATED"), new QueryColumnSelector("ENGINE__DATECREATED"),
				"catalog_date_created"));
		qs.addSelector(QueryIfSelector.makeQueryIfSelector(projectDependencyFilter(),
				new QueryColumnSelector("PROJECT__DISCOVERABLE"), new QueryColumnSelector("ENGINE__DISCOVERABLE"),
				"catalog_discoverable"));
		qs.addSelector(QueryIfSelector.makeQueryIfSelector(projectDependencyFilter(),
				new QueryColumnSelector("PROJECT__GLOBAL"), new QueryColumnSelector("ENGINE__GLOBAL"),
				"catalog_global"));
		// Outer joins, since each dependency matches only one of the two tables, or
		// neither once it is deleted
		qs.addRelation(TABLE + "__DEPENDENCYID", "ENGINE__ENGINEID", "left.outer.join");
		qs.addRelation(TABLE + "__DEPENDENCYID", "PROJECT__PROJECTID", "left.outer.join");
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(TABLE + "__CATALOGID", "==", catalogId));
	}

	/**
	 * Gives a person the requested access to the engines and projects a catalog
	 * item depends on, or asks their owners for it. A dependency that gives the
	 * item a delegated permission, or that the person already holds at that level
	 * themselves or through a custom team, is left as it is. On a model, a person
	 * added gets no usage limit, and a person whose access changes keeps theirs.
	 *
	 * @param requester           the user asking
	 * @param catalogId           the engine id or project id
	 * @param newUserId           the person
	 * @param newUserType         the person's login type
	 * @param requestedPermission the level, by name
	 * @param endDate             when the access ends, or null for no end on access
	 *                            this gives, and to keep the end date of access it
	 *                            changes
	 * @return the engines and projects by what was done for each
	 */
	public static Map<String, Object> giveAccessToDependencies(User requester, String catalogId, String newUserId,
			String newUserType, String requestedPermission, String endDate) {
		return giveAccessToEachDependency(requester, catalogId, newUserId, newUserType, requestedPermission, endDate,
				null);
	}

	/**
	 * Gives a person the requested access to the engines and projects a catalog
	 * item depends on, or asks their owners for it. A dependency that gives the
	 * item a delegated permission, or that the person already holds at that level
	 * themselves or through a custom team, is left as it is. Only a model's owners
	 * set a limit that differs from the current one.
	 *
	 * @param requester           the user asking
	 * @param catalogId           the engine id or project id
	 * @param newUserId           the person
	 * @param newUserType         the person's login type
	 * @param requestedPermission the level, by name
	 * @param endDate             when the access ends, or null for no end on access
	 *                            this gives, and to keep the end date of access it
	 *                            changes
	 * @param usageLimit          the person's model usage limit on each model given
	 *                            or changed, or null for no limit defined
	 * @return the engines and projects by what was done for each
	 */
	public static Map<String, Object> giveAccessToDependencies(User requester, String catalogId, String newUserId,
			String newUserType, String requestedPermission, String endDate, ModelUsageLimit usageLimit) {
		return giveAccessToEachDependency(requester, catalogId, newUserId, newUserType, requestedPermission, endDate,
				new PermissionGrant().withUsageLimit(usageLimit));
	}

	/**
	 * Whether only admins can give people access to an engine or project a project
	 * depends on. A dependency whose setting cannot be read counts as admin-only.
	 *
	 * @param isEngine whether the dependency is an engine rather than a project
	 * @param id       the dependency's id
	 * @return whether its admin-only add setting is on
	 */
	private static boolean dependencyAddsAreAdminOnly(boolean isEngine, String id) {
		try {
			return isEngine ? CatalogAdminSettings.adminOnlyForEngine(id, Operation.ADD_ACCESS)
					: CatalogAdminSettings.adminOnlyForProject(id, Operation.ADD_ACCESS);
		} catch (IllegalArgumentException e) {
			classLogger.warn("Could not read the admin-only add setting of {}", id, e);
			return true;
		}
	}

	/**
	 * Does the work of both giveAccessToDependencies methods, for each engine and
	 * project the catalog item depends on. A dependency is left as it is when the
	 * person needs nothing of their own on it: it gives the item a delegated
	 * permission on every link between them, the person holds the requested level
	 * or higher themselves, a custom team they are in gives it, or the person has
	 * already asked for that level. Otherwise the person is given the requested
	 * level, or an access request is filed for the dependency's owners when the
	 * requester is Read-Only or has no access there. The requester's level counts
	 * the teams they are in. These grants do not go through the endpoints that
	 * check a dependency's admin-only add setting, so a requester who is not an
	 * admin is refused here on a dependency that has it on.
	 *
	 * @param requester           the user asking
	 * @param catalogId           the engine id or project id
	 * @param newUserId           the person
	 * @param newUserType         the person's login type
	 * @param requestedPermission the level, by name; anything else is Read-Only
	 * @param endDate             when the access ends, or null for no end on access
	 *                            this gives, and to keep the end date of access it
	 *                            changes
	 * @param limit               the person's model usage limit on the models: a
	 *                            grant that gives {@code usageLimit}
	 *                            ({@link PermissionGrant#isUsageLimitGiven()}), or
	 *                            null for none, so a person whose access changes
	 *                            keeps theirs
	 * @return the ids of the dependencies by what was done for each:
	 *         alreadyHaveAccess, accessThroughTeam, delegated,
	 *         requestAlreadyExists, newRequestAdded, accessGranted and
	 *         couldNotAddRequest
	 */
	private static Map<String, Object> giveAccessToEachDependency(User requester, String catalogId, String newUserId,
			String newUserType, String requestedPermission, String endDate, PermissionGrant limit) {
		int requestedLevelId = AccessPermissionEnum.getLevelIdByNameOrReadOnly(requestedPermission);
		boolean requesterIsAdmin = SecurityAdminUtils.userIsAdmin(requester);

		List<String> alreadyHaveAccess = new ArrayList<>();
		List<String> accessThroughTeam = new ArrayList<>();
		List<String> delegated = new ArrayList<>();
		List<String> requestAlreadyExists = new ArrayList<>();
		List<String> newRequestAdded = new ArrayList<>();
		List<String> accessGranted = new ArrayList<>();
		List<String> couldNotAddRequest = new ArrayList<>();

		List<DependencyLink> links = CatalogDependencyReader.readDependenciesOf(List.of(catalogId));
		Set<String> reachedThroughDelegatedPermission = dependenciesReachedThroughDelegatedPermission(links);
		// Each dependency once, with the type its first link names, though it can be
		// linked under several roles
		Map<String, String> typeByDependencyId = new LinkedHashMap<>();
		for (DependencyLink link : links) {
			typeByDependencyId.putIfAbsent(link.dependencyId(), link.dependencyType());
		}
		for (Map.Entry<String, String> dependency : typeByDependencyId.entrySet()) {
			String dependencyId = dependency.getKey();
			String dependencyType = dependency.getValue();

			if (reachedThroughDelegatedPermission.contains(dependencyId)) {
				delegated.add(dependencyId);
				classLogger.info("{} gives {} a delegated permission, so the user needs no access of their own",
						dependencyId, catalogId);
				continue;
			}

			boolean isEngine = !CatalogTypes.isProjectType(dependencyType);
			PermissionTargetResource target = isEngine ? PermissionTargetResource.engine(dependencyId)
					: PermissionTargetResource.project(dependencyId);
			// Only a model takes a usage limit
			PermissionGrant modelLimit = IEngine.CATALOG_TYPE.MODEL.name().equals(dependencyType) ? limit : null;

			Integer pendingLevelId;
			Integer newUserLevelId;
			if (isEngine) {
				pendingLevelId = SecurityEngineUtils.getUserAccessRequestEnginePermission(newUserId, newUserType,
						dependencyId);
				newUserLevelId = SecurityEngineUtils.getUserEnginePermission(newUserId, newUserType, dependencyId);
			} else {
				pendingLevelId = SecurityProjectUtils.getUserAccessRequestProjectPermission(newUserId, newUserType,
						dependencyId);
				newUserLevelId = SecurityProjectUtils.getUserProjectPermission(newUserId, newUserType, dependencyId);
			}
			Integer requesterLevelId = CurrentPermissionLevel.levelIdOfOrNullOnError(requester, target);
			Integer newUserLevelIdInEffect = levelIdInEffectOrNull(newUserId, newUserType, target);

			// A lower level id is a higher level, so each <= below means the requested
			// level or higher. The person's own grant is asked first, then their level
			// with the custom teams they are in
			if (newUserLevelId != null && newUserLevelId <= requestedLevelId) {
				alreadyHaveAccess.add(dependencyId);
				classLogger.info("User already has {} access to {}", requestedPermission, dependencyId);
			} else if (newUserLevelIdInEffect != null && newUserLevelIdInEffect <= requestedLevelId) {
				accessThroughTeam.add(dependencyId);
				classLogger.info("A team gives the user {} access to {}", requestedPermission, dependencyId);
			} else if (pendingLevelId != null && pendingLevelId == requestedLevelId) {
				requestAlreadyExists.add(dependencyId);
				classLogger.info("user has already requested {} access to {} and the request is pending.",
						requestedPermission, dependencyId);
			} else if (requesterLevelId == null || !AccessPermissionEnum.canEdit(requesterLevelId)) {
				// The requester is Read-Only or has no access on the dependency, so they
				// cannot give access there, and its owners are asked instead
				try {
					if (isEngine) {
						SecurityEngineUtils.setUserAccessRequest(newUserId, newUserType, dependencyId,
								FORWARDED_REQUEST_COMMENT, requestedLevelId, requester);
					} else {
						SecurityProjectUtils.setUserAccessRequest(newUserId, newUserType, dependencyId,
								FORWARDED_REQUEST_COMMENT, requestedLevelId, requester);
					}
					newRequestAdded.add(dependencyId);
					classLogger.info("Filed an access request for {} on {} with its owners", newUserId, dependencyId);
				} catch (Exception e) {
					couldNotAddRequest.add(dependencyId);
					classLogger.error("Failed to file an access request for {} on {}", newUserId, dependencyId, e);
				}
			} else if (!requesterIsAdmin && dependencyAddsAreAdminOnly(isEngine, dependencyId)) {
				couldNotAddRequest.add(dependencyId);
				classLogger.info("Only admins can give {} access to {}", newUserId, dependencyId);
			} else if (newUserLevelId != null) {
				// The person's own grant is below the requested level, so it is changed
				try {
					if (isEngine) {
						changeEngineAccess(requester, newUserId, newUserType, dependencyId, requestedPermission,
								endDate, modelLimit);
					} else {
						SecurityProjectUtils.editProjectUserPermission(requester, newUserId, newUserType, dependencyId,
								requestedPermission, endDate);
					}
					accessGranted.add(dependencyId);
					classLogger.info("User has updated permission for {} to {}", newUserId, dependencyId);
				} catch (IllegalAccessException | IllegalArgumentException e) {
					couldNotAddRequest.add(dependencyId);
					classLogger.error("Failed to change the access {} has to {}", newUserId, dependencyId, e);
				}
			} else {
				try {
					if (isEngine) {
						giveEngineAccess(requester, newUserId, newUserType, dependencyId, requestedPermission, endDate,
								modelLimit);
					} else {
						SecurityProjectUtils.addProjectUser(requester, newUserId, newUserType, dependencyId,
								requestedPermission, endDate);
					}
					accessGranted.add(dependencyId);
					classLogger.info("User has added {} to {}", newUserId, dependencyId);
				} catch (IllegalAccessException | IllegalArgumentException e) {
					couldNotAddRequest.add(dependencyId);
					classLogger.error("Failed to give {} access to {}", newUserId, dependencyId, e);
				}
			}
		}

		Map<String, Object> result = new HashMap<>();
		result.put("Successfully processed permission propagation", true);
		result.put("alreadyHaveAccess", alreadyHaveAccess);
		result.put("accessThroughTeam", accessThroughTeam);
		result.put("delegated", delegated);
		result.put("requestAlreadyExists", requestAlreadyExists);
		result.put("newRequestAdded", newRequestAdded);
		result.put("accessGranted", accessGranted);
		result.put("couldNotAddRequest", couldNotAddRequest);
		return result;
	}

	/**
	 * The dependencies among a catalog item's links that give it a delegated
	 * permission on every link between them
	 * ({@link #getDelegatedPermissionForLink}), so the people who use the catalog
	 * item reach them through it. A dependency also linked in a role whose calls
	 * run as the signed in user is not one of them.
	 *
	 * @param links the links of one catalog item
	 * @return the ids of those dependencies
	 */
	private static Set<String> dependenciesReachedThroughDelegatedPermission(List<DependencyLink> links) {
		Map<String, Boolean> everyLinkIsDelegated = new HashMap<>();
		for (DependencyLink link : links) {
			boolean isDelegated = getDelegatedPermissionForLink(link.catalogId(), link.catalogType(),
					link.dependencyId(), link.dependencyType(), link.role()) != null;
			// One link that is not delegated makes the dependency's value false for good
			everyLinkIsDelegated.merge(link.dependencyId(), isDelegated, Boolean::logicalAnd);
		}
		Set<String> dependencyIds = new HashSet<>();
		everyLinkIsDelegated.forEach((dependencyId, isEveryLinkDelegated) -> {
			if (isEveryLinkDelegated) {
				dependencyIds.add(dependencyId);
			}
		});
		return dependencyIds;
	}

	/**
	 * The level in effect on a dependency for a person who need not be signed in,
	 * from their own grant and their custom teams' grants
	 * ({@link CurrentPermissionLevel#levelIdOf(String, String, PermissionTargetResource)}).
	 * A level that cannot be read is logged and taken as none, so the person is
	 * given access of their own.
	 *
	 * @param userId   the person's login id
	 * @param userType the login's type, or null to match the id alone
	 * @param target   the engine or the project
	 * @return the level's id, or null for none
	 */
	private static Integer levelIdInEffectOrNull(String userId, String userType, PermissionTargetResource target) {
		try {
			return CurrentPermissionLevel.levelIdOf(userId, userType, target);
		} catch (IllegalArgumentException e) {
			classLogger.warn("Could not read the level in effect for a person on a dependency", e);
			return null;
		}
	}

	/**
	 * Gives a person access to an engine a catalog item depends on, with the usage
	 * limit given, or none.
	 *
	 * @param requester   the user giving the access
	 * @param newUserId   the person
	 * @param newUserType the person's login type, such as {@code NATIVE}; null
	 *                    takes the type of the id's sole login
	 * @param engineId    the engine
	 * @param level       the level, by name
	 * @param endDate     when the access ends, or null for no end
	 * @param limit       on a model, the limit the propagation gives; null for none
	 * @throws IllegalAccessException when the requester cannot give the access, or
	 *                                is not an owner and gives a usage limit
	 */
	private static void giveEngineAccess(User requester, String newUserId, String newUserType, String engineId,
			String level, String endDate, PermissionGrant limit) throws IllegalAccessException {
		SecurityEngineUtils.addEngineUser(requester, newUserId, newUserType, engineId, level, endDate,
				limit == null ? null : limit.getUsageLimit());
	}

	/**
	 * Changes a person's access to an engine a catalog item depends on. Their end
	 * date and their usage limit are kept unless one is given.
	 *
	 * @param requester   the user changing the access
	 * @param newUserId   the person
	 * @param newUserType the person's login type
	 * @param engineId    the engine
	 * @param level       the level, by name
	 * @param endDate     when the access ends, or null to keep the end date they
	 *                    have
	 * @param limit       on a model, the limit the propagation gives; null for none
	 * @throws IllegalAccessException when the requester cannot change the access,
	 *                                or is not an owner and changes the usage limit
	 */
	private static void changeEngineAccess(User requester, String newUserId, String newUserType, String engineId,
			String level, String endDate, PermissionGrant limit) throws IllegalAccessException {
		if (limit != null && limit.isUsageLimitGiven()) {
			SecurityEngineUtils.editEngineUserPermission(requester, newUserId, newUserType, engineId, level, endDate,
					limit.getUsageLimit());
		} else {
			SecurityEngineUtils.editEngineUserPermission(requester, newUserId, newUserType, engineId, level, endDate);
		}
	}
}
