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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.EngineGrantee;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.PermissionGrant;
import prerna.auth.access.PermissionTargetResource;
import prerna.auth.utils.CatalogDependencyReader.DependencyLink;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.joins.SubqueryRelationship;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.query.querystruct.selectors.QueryIfSelector;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.gson.GsonUtility;

/**
 * The dependencies of catalog items, kept in CATALOGDEPENDENCIES: an engine or
 * a project (the catalog item, or owner) and the engines and projects it
 * depends on. Both are kept with their own engine type or project type (see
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

	private static final String TABLE = "CATALOGDEPENDENCIES";

	/** The longest DESCRIPTION kept */
	private static final int MAX_DESCRIPTION = 2000;

	/** The filter for a picked row, a row from before the column included */
	private static final String MANUAL_ROWS = "(IS_AUTOMATIC IS NULL OR IS_AUTOMATIC = ?)";

	/** The fields of an item a user who cannot see it must not be sent */
	private static final String[] PRIVATE_DEPENDENCY_KEYS = { "catalog_name", "description", "tags", "catalog_subtype",
			"catalog_date_created" };

	/**
	 * One dependency of a catalog item: the engine or project it depends on, that
	 * item's own type, and what the link is.
	 *
	 * @param id          the engine id or project id
	 * @param type        its engine type or project type, read with
	 *                    {@link CatalogTypes#normalize}
	 * @param automatic   true when a save reactor derived it from the item's
	 *                    configuration, false when a user picked it, null for a row
	 *                    from before the column (read as picked)
	 * @param role        why the link exists; {@link CatalogDependencyRole#MANUAL}
	 *                    for a picked one
	 * @param name        a picked link's key, unique per item, or null
	 * @param description what the link is for, in words, or null
	 */
	public record Dependency(String id, String type, Boolean automatic, CatalogDependencyRole role, String name,
			String description) {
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

		/** A dependency a user picked, with no name or description */
		public Dependency(String id, String type) {
			this(id, type, false, CatalogDependencyRole.MANUAL, null, null);
		}

		/**
		 * A dependency a user picked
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
		 * A dependency a save reactor derived from the item's configuration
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
		 * Whether this is a picked dependency, a row from before the column included
		 */
		public boolean isManual() {
			return !Boolean.TRUE.equals(automatic);
		}

		private String key() {
			return isManual() ? id : id + "|" + role.name();
		}
	}

	/** Work run in a transaction on the security database */
	@FunctionalInterface
	private interface WriteWork {
		void run(Connection connection) throws Exception;
	}

	SecurityCatalogDependencyUtils() {

	}

	/**
	 * The filter that a dependency is a project, for choosing between the ENGINE
	 * and PROJECT columns of a dependency
	 */
	private static SimpleQueryFilter projectDependencyFilter() {
		return SimpleQueryFilter.makeColToValFilter("CATALOGDEPENDENCIES__DEPENDENCYTYPE", "==",
				new ArrayList<>(CatalogTypes.projectTypes()));
	}

	/*
	 * Types and permissions
	 */

	/**
	 * The type of a catalog item: the one given, checked against the security
	 * database, or the one the security database has when none is given.
	 *
	 * @param catalogId   an engine id or project id
	 * @param catalogType its type, or null to read it
	 * @return its engine type or project type
	 * @throws IllegalArgumentException when the security database has no such item,
	 *                                  or the type given is not its type
	 */
	public static String resolveCatalogType(String catalogId, String catalogType) {
		String stored = CatalogTypes.typeOfId(catalogId);
		if (stored == null) {
			throw new IllegalArgumentException("No engine or project has the id " + catalogId);
		}
		return requireGivenTypeIsStoredType(catalogId, stored, catalogType);
	}

	/**
	 * The type of a catalog item for a user who asks to view it: the one given,
	 * checked against the security database, or the one the security database has
	 * when none is given. An item that does not exist and an item the user cannot
	 * view get the same answer, so the answer does not say which ids exist.
	 *
	 * @param user        the user
	 * @param catalogId   an engine id or project id
	 * @param catalogType its type, or null to read it
	 * @return its engine type or project type
	 * @throws IllegalArgumentException when the item does not exist or the user
	 *                                  cannot view it, or, for an item they can
	 *                                  view, the type given is not its type
	 */
	public static String resolveCatalogTypeForViewer(User user, String catalogId, String catalogType) {
		String stored = CatalogTypes.typeOfId(catalogId);
		if (stored == null || !userCanView(user, catalogId, stored)) {
			throw new IllegalArgumentException(
					"Engine or project " + catalogId + " does not exist or user does not have access to view it");
		}
		return requireGivenTypeIsStoredType(catalogId, stored, catalogType);
	}

	/**
	 * The type of a catalog item for a user who asks to edit it or its
	 * dependencies: the one given, checked against the security database, or the
	 * one the security database has when none is given. An item that does not exist
	 * and an item the user cannot edit get the same answer, so the answer does not
	 * say which ids exist.
	 *
	 * @param user        the user
	 * @param catalogId   an engine id or project id
	 * @param catalogType its type, or null to read it
	 * @return its engine type or project type
	 * @throws IllegalArgumentException when the item does not exist or the user
	 *                                  cannot edit it, or, for an item they can
	 *                                  edit, the type given is not its type
	 */
	public static String resolveCatalogTypeForEditor(User user, String catalogId, String catalogType) {
		String stored = CatalogTypes.typeOfId(catalogId);
		if (stored == null || !userCanEdit(user, catalogId, stored)) {
			throw new IllegalArgumentException(
					"Engine or project " + catalogId + " does not exist or user does not have access to edit it");
		}
		return requireGivenTypeIsStoredType(catalogId, stored, catalogType);
	}

	/**
	 * Checks the type a caller gave for a catalog item against the type the
	 * security database has for it
	 *
	 * @param catalogId   an engine id or project id
	 * @param stored      the type the security database has for it
	 * @param catalogType the type given, or null when none was
	 * @return the stored type
	 * @throws IllegalArgumentException when the type given is not the stored type;
	 *                                  the message names the type as it was given
	 */
	public static String requireGivenTypeIsStoredType(String catalogId, String stored, String catalogType) {
		if (ValueUtils.isBlank(catalogType)) {
			return stored;
		}
		String typeAsGiven = catalogType.trim().toUpperCase(java.util.Locale.ROOT);
		// a project's type is read as PROJECT.TYPE is, so a legacy or missing one is
		// INSIGHTS, the same as the stored type
		String given = CatalogTypes.isProjectType(stored) && !CatalogTypes.engineTypes().contains(typeAsGiven)
				? CatalogTypes.projectTypeOf(catalogType)
				: CatalogTypes.normalize(catalogType);
		if (!stored.equals(given)) {
			throw new IllegalArgumentException(catalogId + " is a " + stored + ", not a " + typeAsGiven);
		}
		return stored;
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
	 * Reads the types of engine ids and project ids from the security database.
	 * Never loads or pulls an engine or project.
	 *
	 * @param ids    engine ids and project ids
	 * @param failed collects the ids that are in neither table, when not null
	 * @return the dependencies of the ids found, in order, once each
	 */
	public static List<Dependency> resolveDependencies(Collection<String> ids, Collection<String> failed) {
		List<Dependency> dependencies = new ArrayList<>();
		Set<String> seen = new HashSet<>();
		for (String id : ids) {
			if (id == null || !seen.add(id)) {
				continue;
			}
			String type = CatalogTypes.typeOfId(id);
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
	 * A catalog item has two kinds of dependencies. Picked ones (IS_AUTOMATIC
	 * false, or null for a row from before the column) are set by a user with
	 * SetCatalogDependencies. Automatic ones are derived by a save reactor from the
	 * item's configuration, each under its role, and only that reactor changes
	 * them. Writing one kind never touches the other, except that an automatic
	 * dependency replaces a row from before the column on the same item, so an item
	 * saved again does not list a dependency twice.
	 */

	/**
	 * Replaces the dependencies a user picked for a catalog item, keeping the
	 * automatic ones, in one transaction.
	 *
	 * @param user         who sets them
	 * @param catalogId    the engine id or project id
	 * @param catalogType  its engine type or project type
	 * @param dependencies the picked dependencies; an empty list removes them all
	 * @throws IllegalArgumentException when two have the same name
	 * @throws IllegalStateException    when they cannot be saved; nothing is
	 *                                  changed
	 */
	public static void setManualDependencies(User user, String catalogId, String catalogType,
			Collection<Dependency> dependencies) {
		String ownerType = CatalogTypes.normalize(catalogType);
		List<Dependency> picked = new ArrayList<>();
		for (Dependency dependency : withoutOwnerAndRepeats(catalogId, dependencies)) {
			picked.add(
					Dependency.manual(dependency.id(), dependency.type(), dependency.name(), dependency.description()));
		}
		checkUniqueNames(picked);
		inTransaction(catalogId, "set the dependencies of", connection -> {
			QueryExecutionUtility.executeUpdate(connection,
					"DELETE FROM " + TABLE + " WHERE CATALOGID=? AND " + MANUAL_ROWS, ps -> {
						ps.setString(1, catalogId);
						ps.setBoolean(2, false);
					});
			insert(connection, user, catalogId, ownerType, picked);
		});
	}

	/**
	 * Replaces the automatic dependencies of a catalog item under some roles with
	 * the ones given, in one transaction. Dependencies under other roles, and the
	 * picked ones, are kept, so each save reactor replaces only the roles it
	 * derives.
	 *
	 * @param user         who saved the item
	 * @param catalogId    the engine id or project id
	 * @param catalogType  its engine type or project type
	 * @param roles        the roles the caller derives
	 * @param dependencies the dependencies it derived now, each under one of the
	 *                     roles; an empty list removes them all
	 * @throws IllegalStateException when they cannot be saved; nothing is changed
	 */
	public static void syncAutomaticDependencies(User user, String catalogId, String catalogType,
			Collection<CatalogDependencyRole> roles, Collection<Dependency> dependencies) {
		if (roles == null || roles.isEmpty()) {
			return;
		}
		String ownerType = CatalogTypes.normalize(catalogType);
		List<Dependency> derived = requireAutomaticWithRoles(catalogId, roles, dependencies);
		List<String> roleNames = roles.stream().map(CatalogDependencyRole::name).distinct().toList();
		inTransaction(catalogId, "save the automatic dependencies of", connection -> {
			deleteAutomatic(connection, catalogId, roleNames);
			deleteRowsWithNoAutomaticFlag(connection, catalogId, derived);
			insert(connection, user, catalogId, ownerType, derived);
		});
	}

	/**
	 * Replaces the automatic dependencies of a catalog item under one role with the
	 * engines and projects of these ids, reading their types from the security
	 * database. Ids that are neither are left out.
	 *
	 * @param user        who saved the item
	 * @param catalogId   the engine id or project id
	 * @param catalogType its engine type or project type
	 * @param role        the role of each
	 * @param description what each is for, in words
	 * @param ids         the engine ids and project ids it depends on
	 * @return the ids left out, which are neither an engine nor a project
	 */
	public static List<String> syncAutomaticDependencyIds(User user, String catalogId, String catalogType,
			CatalogDependencyRole role, String description, Collection<String> ids) {
		List<String> failed = new ArrayList<>();
		List<Dependency> dependencies = new ArrayList<>();
		for (Dependency resolved : resolveDependencies(ids, failed)) {
			dependencies.add(Dependency.automatic(resolved.id(), resolved.type(), role, description));
		}
		syncAutomaticDependencies(user, catalogId, catalogType, List.of(role), dependencies);
		return failed;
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
	 * @throws IllegalStateException when they cannot be saved; nothing is changed
	 */
	public static void addAutomaticDependencies(User user, String catalogId, String catalogType,
			Collection<Dependency> dependencies) {
		String ownerType = CatalogTypes.normalize(catalogType);
		List<Dependency> derived = requireAutomaticWithRoles(catalogId, Arrays.asList(CatalogDependencyRole.values()),
				dependencies);
		inTransaction(catalogId, "add automatic dependencies to", connection -> {
			Set<String> existing = new HashSet<>(QueryExecutionUtility.queryList(connection,
					"SELECT DEPENDENCYID, ROLE FROM " + TABLE + " WHERE CATALOGID=? AND IS_AUTOMATIC = ?", ps -> {
						ps.setString(1, catalogId);
						ps.setBoolean(2, true);
					}, rs -> rs.getString(1) + "|" + CatalogDependencyRole.fromStored(rs.getString(2)).name()));
			List<Dependency> toAdd = derived.stream().filter(d -> !existing.contains(d.key())).toList();
			deleteRowsWithNoAutomaticFlag(connection, catalogId, toAdd);
			insert(connection, user, catalogId, ownerType, toAdd);
		});
	}

	/**
	 * Removes one automatic dependency of a catalog item, under one role. The
	 * picked dependencies on the same engine or project are kept.
	 *
	 * @param catalogId    the engine id or project id
	 * @param dependencyId the engine id or project id
	 * @param role         the role it no longer has
	 * @throws IllegalStateException when it cannot be removed
	 */
	public static void removeAutomaticDependency(String catalogId, String dependencyId, CatalogDependencyRole role) {
		inTransaction(catalogId, "remove an automatic dependency of", connection -> {
			QueryExecutionUtility.executeUpdate(connection,
					"DELETE FROM " + TABLE + " WHERE CATALOGID=? AND DEPENDENCYID=? AND IS_AUTOMATIC = ? AND ROLE=?",
					ps -> {
						ps.setString(1, catalogId);
						ps.setString(2, dependencyId);
						ps.setBoolean(3, true);
						ps.setString(4, role.name());
					});
			// a row from before the column was most likely written by the same save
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
	 * Replaces every dependency of a catalog item, picked and automatic, with the
	 * ones given, as they are, in one transaction. For an item that was just
	 * imported with its dependency file.
	 *
	 * @param user         who imported it
	 * @param catalogId    the engine id or project id
	 * @param catalogType  its engine type or project type
	 * @param dependencies its dependencies
	 * @throws IllegalStateException when they cannot be saved; nothing is changed
	 */
	public static void replaceAllDependencies(User user, String catalogId, String catalogType,
			Collection<Dependency> dependencies) {
		String ownerType = CatalogTypes.normalize(catalogType);
		List<Dependency> kept = withoutOwnerAndRepeats(catalogId, dependencies);
		List<Dependency> picked = kept.stream().filter(Dependency::isManual).toList();
		checkUniqueNames(picked);
		inTransaction(catalogId, "set the dependencies of", connection -> {
			QueryExecutionUtility.executeUpdate(connection, "DELETE FROM " + TABLE + " WHERE CATALOGID=?",
					ps -> ps.setString(1, catalogId));
			insert(connection, user, catalogId, ownerType, kept);
		});
	}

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
		}
	}

	private static void checkUniqueNames(Collection<Dependency> picked) {
		Set<String> names = new HashSet<>();
		for (Dependency dependency : picked) {
			String name = dependency.name();
			if (name != null && !names.add(name.toLowerCase(java.util.Locale.ROOT))) {
				throw new IllegalArgumentException(
						"Two dependencies are named '" + name + "'; each name must be unique");
			}
		}
	}

	private static List<Dependency> requireAutomaticWithRoles(String catalogId, Collection<CatalogDependencyRole> roles,
			Collection<Dependency> dependencies) {
		List<Dependency> derived = new ArrayList<>();
		if (dependencies == null) {
			return derived;
		}
		Set<String> seen = new HashSet<>();
		for (Dependency dependency : dependencies) {
			if (dependency.isManual() || !roles.contains(dependency.role())) {
				throw new IllegalArgumentException(
						"An automatic dependency must have one of the roles " + roles + ", not " + dependency.role());
			}
			if (dependency.id().equals(catalogId)) {
				classLogger.warn("{} cannot depend on itself", catalogId);
				continue;
			}
			if (seen.add(dependency.key())) {
				derived.add(dependency);
			}
		}
		return derived;
	}

	private static void deleteAutomatic(Connection connection, String catalogId, List<String> roleNames)
			throws Exception {
		String placeholders = String.join(", ", java.util.Collections.nCopies(roleNames.size(), "?"));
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
	 */
	private static void deleteRowsWithNoAutomaticFlag(Connection connection, String catalogId,
			List<Dependency> dependencies) throws Exception {
		Set<String> ids = new LinkedHashSet<>();
		for (Dependency dependency : dependencies) {
			ids.add(dependency.id());
		}
		deleteRowsWithNoAutomaticFlagForIds(connection, catalogId, ids);
	}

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
	 * not fail the save: SyncCatalogDependencies and the admin backfill work the
	 * automatic dependencies out again from what the item has saved.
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
	 * Reads the dependency file of an exported project, when it has one.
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
	 * not, such as an old PROJECT.
	 *
	 * @param rows the rows of an exported dependency file
	 * @return the dependencies, in order
	 */
	public static List<Dependency> fromExported(List<Map<String, Object>> rows) {
		List<Dependency> dependencies = new ArrayList<>();
		if (rows == null) {
			return dependencies;
		}
		for (Map<String, Object> row : rows) {
			Object idValue = row.containsKey("catalog_id") ? row.get("catalog_id") : row.get("engine_id");
			Object typeValue = row.containsKey("catalog_type") ? row.get("catalog_type") : row.get("engine_type");
			if (!(idValue instanceof String id) || id.isBlank()) {
				continue;
			}
			String type = CatalogTypes.typeOfId(id);
			if (type == null && typeValue instanceof String exported) {
				try {
					type = CatalogTypes.normalize(exported);
				} catch (IllegalArgumentException e) {
					type = null;
				}
			}
			if (type == null) {
				classLogger.warn("Left out the exported dependency on {}: its type is not known", id);
				continue;
			}
			// exports from before roles have no link fields: each is a picked dependency
			boolean automatic = Boolean.TRUE.equals(row.get("is_automatic"));
			Object role = row.get("role");
			Object name = row.get("dependency_name");
			Object description = row.get("dependency_description");
			CatalogDependencyRole storedRole = CatalogDependencyRole.fromStored(role instanceof String r ? r : null);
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

	private static List<Dependency> withoutOwnerAndRepeats(String catalogId, Collection<Dependency> dependencies) {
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

	private static void insert(Connection connection, User user, String catalogId, String catalogType,
			List<Dependency> dependencies) throws Exception {
		if (dependencies.isEmpty()) {
			return;
		}
		AccessToken token = user == null ? null : user.getPrimaryLoginToken();
		String userId = token == null ? null : token.getId();
		String userType = token == null ? null : token.getProvider().getLabel();
		java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();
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

	private static List<Map<String, Object>> getDirectDependencies(String catalogId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("CATALOGDEPENDENCIES__CATALOGID", "parent_id"));
		qs.addSelector(new QueryColumnSelector("CATALOGDEPENDENCIES__DEPENDENCYID", "catalog_id"));
		qs.addSelector(new QueryColumnSelector("CATALOGDEPENDENCIES__DEPENDENCYTYPE", "catalog_type"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("CATALOGDEPENDENCIES__CATALOGID", "==", catalogId));
		// a dependency with more than one role has a row for each; it is one dependency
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
		qs.addSelector(new QueryColumnSelector("CATALOGDEPENDENCIES__NAME", "dependency_name"));
		qs.addSelector(new QueryColumnSelector("CATALOGDEPENDENCIES__DEPENDENCYID", "catalog_id"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("CATALOGDEPENDENCIES__CATALOGID", "==", catalogId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("CATALOGDEPENDENCIES__ROLE", "==",
				CatalogDependencyRole.MANUAL.name()));
		Map<String, String> named = new HashMap<>();
		for (Map<String, Object> row : QueryExecutionUtility.flushRsToMap(securityDb, qs)) {
			String name = ValueUtils.trimToNull(row.get("dependency_name"));
			if (name != null && row.get("catalog_id") instanceof String id) {
				named.put(name, id);
			}
		}
		return named;
	}

	private static void walkDependencies(String catalogId, boolean subdependencies, Set<String> visited,
			List<Map<String, Object>> all, java.util.function.Function<String, List<Map<String, Object>>> direct) {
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
	 * Whether a dependency is private to the user: they have no permission on it,
	 * directly or through a team, and it is neither public nor discoverable.
	 *
	 * @param node a dependency as
	 *             {@link #getDependencyDetails(String, User, boolean)} returns it
	 * @return true when the user may not see what it is
	 */
	public static boolean isPrivateDependency(Map<String, Object> node) {
		return node.get("permission") == null && node.get("group_permission") == null
				&& !Boolean.TRUE.equals(node.get("catalog_global"))
				&& !Boolean.TRUE.equals(node.get("catalog_discoverable"));
	}

	/**
	 * Removes what a dependency is (its name, description, tags, subtype and date
	 * created) when it is private to the user, and marks every dependency with
	 * is_private. Its id and type stay, since the owner's links name them and a
	 * save of the owner's manual dependencies sends them back.
	 *
	 * @param node a dependency, changed in place
	 * @return the same map
	 */
	public static Map<String, Object> redactPrivateDependency(Map<String, Object> node) {
		boolean isPrivate = isPrivateDependency(node);
		if (isPrivate) {
			for (String key : PRIVATE_DEPENDENCY_KEYS) {
				node.remove(key);
			}
		}
		node.put("is_private", isPrivate);
		return node;
	}

	/**
	 * The delegated permission of a link: the permission a dependency gives the
	 * item that depends on it now, for a link whose role can have one
	 * ({@link CatalogDependencyRole#itemCanHaveDelegatedPermissions()}). An agent's
	 * run, an engine's own code, or an app's custom reactors use it in place of the
	 * signed in user's own. It is read where the engine access check reads it
	 * ({@link SecurityEngineAccessUtils#getGranteePermission}), so the two agree,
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
	public static AccessPermissionEnum getDelegatedPermission(String catalogId, String catalogType, String dependencyId,
			String dependencyType, CatalogDependencyRole role) {
		if (role == null || !role.itemCanHaveDelegatedPermissions()) {
			return null;
		}
		try {
			EngineGrantee item = CatalogTypes.isProjectType(catalogType) ? EngineGrantee.ofApp(catalogId)
					: new EngineGrantee(catalogId, CatalogTypes.normalize(catalogType));
			return SecurityEngineAccessUtils.getGranteePermission(item, dependencyId,
					CatalogTypes.isProjectType(dependencyType));
		} catch (IllegalArgumentException e) {
			return null;
		}
	}

	/**
	 * Who holds the delegated permission that covers a link, for a user who cannot
	 * use the dependency themselves. It is the item that depends on it, when the
	 * dependency gives that item a permission ({@link #getDelegatedPermission}).
	 * For an engine that depends on another engine, it is otherwise the app or
	 * agent whose code is behind the engine's calls, when the dependency gives that
	 * one a permission, as the engine access check counts the app that started a
	 * chain of engine calls.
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
	public static String getDelegatedPermissionHolder(String catalogId, String catalogType, String dependencyId,
			String dependencyType, CatalogDependencyRole role, String appBehindCalls) {
		if (getDelegatedPermission(catalogId, catalogType, dependencyId, dependencyType, role) != null) {
			return catalogId;
		}
		if (appBehindCalls == null || appBehindCalls.equals(catalogId) || role == null
				|| !role.itemCanHaveDelegatedPermissions()) {
			return null;
		}
		try {
			if (CatalogTypes.isProjectType(catalogType) || CatalogTypes.isProjectType(dependencyType)) {
				return null;
			}
		} catch (IllegalArgumentException e) {
			return null;
		}
		return SecurityEngineAccessUtils.getGranteePermission(EngineGrantee.ofApp(appBehindCalls), dependencyId,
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

	private static List<Map<String, Object>> readDependencyDetails(String catalogId) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		addDetailSelectors(qs, catalogId);
		return normalizeLinks(QueryExecutionUtility.flushRsToMap(securityDb, qs));
	}

	/**
	 * Reads each row's link as its kind: a row from before IS_AUTOMATIC is a picked
	 * one with the MANUAL role, and an automatic one never has a name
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
	 * dependency, its type, and its name, subtype, date created, discoverable and
	 * global from ENGINE or PROJECT
	 */
	private static void addDetailSelectors(SelectQueryStruct qs, String catalogId) {
		qs.addSelector(new QueryColumnSelector("CATALOGDEPENDENCIES__CATALOGID", "parent_id"));
		qs.addSelector(new QueryColumnSelector("CATALOGDEPENDENCIES__DEPENDENCYID", "catalog_id"));
		qs.addSelector(new QueryColumnSelector("CATALOGDEPENDENCIES__DEPENDENCYTYPE", "catalog_type"));
		// the link itself: one row per role
		qs.addSelector(new QueryColumnSelector("CATALOGDEPENDENCIES__IS_AUTOMATIC", "is_automatic"));
		qs.addSelector(new QueryColumnSelector("CATALOGDEPENDENCIES__ROLE", "role"));
		qs.addSelector(new QueryColumnSelector("CATALOGDEPENDENCIES__NAME", "dependency_name"));
		qs.addSelector(new QueryColumnSelector("CATALOGDEPENDENCIES__DESCRIPTION", "dependency_description"));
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
		qs.addRelation("CATALOGDEPENDENCIES__DEPENDENCYID", "ENGINE__ENGINEID", "left.outer.join");
		qs.addRelation("CATALOGDEPENDENCIES__DEPENDENCYID", "PROJECT__PROJECTID", "left.outer.join");
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("CATALOGDEPENDENCIES__CATALOGID", "==", catalogId));
	}

	/**
	 * The dependencies of a catalog item with their details and the user's access
	 * to each, with theirs when asked
	 *
	 * @param catalogId       the engine id or project id
	 * @param user            the user
	 * @param subdependencies whether to add the dependencies of its dependencies,
	 *                        with can_view_dependencies on each
	 * @return each with the details, permission, permission_name, group_permission,
	 *         access_permission, description and tags
	 */
	public static List<Map<String, Object>> getDependencyDetails(String catalogId, User user, boolean subdependencies) {
		if (!subdependencies) {
			return normalizeLinks(readDependencyDetailsForUser(catalogId, user));
		}
		List<Map<String, Object>> all = new ArrayList<>();
		walkDependencies(catalogId, true, new HashSet<>(), all,
				id -> normalizeLinks(readDependencyDetailsForUser(id, user)));
		markFullyViewableDependencies(all);
		return all;
	}

	/**
	 * Calculate can_view_dependencies field for each dependency by checking if user
	 * has view access to all subdependencies. Works from leaf nodes up the tree.
	 * Now accounts for both user permissions and group permissions.
	 * 
	 * @param allDependencies List of all dependencies (flat structure)
	 */
	private static void markFullyViewableDependencies(List<Map<String, Object>> allDependencies) {
		// Build a map of engineId -> dependency for quick lookup
		Map<String, Map<String, Object>> dependencyMap = new HashMap<>();
		for (Map<String, Object> dep : allDependencies) {
			String engineId = (String) dep.get("catalog_id");
			dependencyMap.put(engineId, dep);
		}

		// Build a map of parent -> list of children directly from allDependencies
		// Since we already recursively fetched everything, we have all the parent-child
		// relationships
		Map<String, List<String>> childrenMap = new HashMap<>();

		for (Map<String, Object> dep : allDependencies) {
			String parentId = (String) dep.get("parent_id");
			String engineId = (String) dep.get("catalog_id");

			// Add this engine as a child of its parent (skip self-references to prevent
			// infinite loops)
			if (parentId != null && !parentId.equals(engineId)) {
				childrenMap.computeIfAbsent(parentId, k -> new ArrayList<>()).add(engineId);
			}
		}

		// Calculate can_view_dependencies from leaf nodes up
		Map<String, Boolean> canViewCache = new HashMap<>();
		Set<String> visiting = new HashSet<>();
		for (Map<String, Object> dep : allDependencies) {
			String engineId = (String) dep.get("catalog_id");
			boolean canView = canViewAllBelowDependencies(engineId, dependencyMap, childrenMap, canViewCache, visiting);
			dep.put("can_view_dependencies", canView);
		}
	}

	/**
	 * Recursively calculate if user can view all subdependencies for a given engine
	 * 
	 * @param engineId      The engine ID to check
	 * @param dependencyMap Map of engineId -> dependency data
	 * @param childrenMap   Map of engineId -> list of child engine IDs
	 * @param canViewCache  Cache to avoid recalculating
	 * @param visiting      Set of engine IDs currently being processed (to detect
	 *                      circular dependencies)
	 * @return true if user has view access to this engine and all its
	 *         subdependencies
	 */
	private static boolean canViewAllBelowDependencies(String engineId, Map<String, Map<String, Object>> dependencyMap,
			Map<String, List<String>> childrenMap, Map<String, Boolean> canViewCache, Set<String> visiting) {
		// Check cache first
		if (canViewCache.containsKey(engineId)) {
			return canViewCache.get(engineId);
		}

		// Detect circular dependency - if we're already visiting this node, there's a
		// cycle. Every node in the visiting set has already had its own
		// hasViewPermission checked, so the back-edge doesn't introduce any new
		// permission requirement. Return true to avoid poisoning the result for all
		// nodes in the cycle.
		if (visiting.contains(engineId)) {
			return true;
		}

		Map<String, Object> dependency = dependencyMap.get(engineId);
		if (dependency == null) {
			canViewCache.put(engineId, false);
			return false;
		}

		// Check if user has view permission for this engine
		// Account for both user permissions and group permissions
		boolean hasViewPermission = false;
		Integer permission = (Integer) dependency.get("permission");
		Integer groupPermission = (Integer) dependency.get("group_permission");
		Boolean isGlobal = (Boolean) dependency.get("catalog_global");

		// User has view permission if they have any user permission, group permission,
		// or if engine is global
		hasViewPermission = (permission != null) || (groupPermission != null) || (isGlobal != null && isGlobal);

		// If this is a leaf node (no children), return the permission status
		List<String> children = childrenMap.get(engineId);
		if (children == null || children.isEmpty()) {
			canViewCache.put(engineId, hasViewPermission);
			return hasViewPermission;
		}

		// Mark this node as being visited to detect cycles
		visiting.add(engineId);

		try {
			// If this has children, check all subdependencies
			boolean allChildrenViewable = true;
			for (String childId : children) {
				if (!canViewAllBelowDependencies(childId, dependencyMap, childrenMap, canViewCache, visiting)) {
					allChildrenViewable = false;
					break;
				}
			}

			// User can view dependencies if they have permission for this node AND all
			// children are viewable
			boolean result = hasViewPermission && allChildrenViewable;
			canViewCache.put(engineId, result);
			return result;
		} finally {
			// Remove from visiting set after processing
			visiting.remove(engineId);
		}
	}

	/**
	 * Query to get project dependency details with user and group permissions for a
	 * single project
	 * 
	 * @param projectId
	 * @param user
	 * @return
	 */
	private static List<Map<String, Object>> readDependencyDetailsForUser(String projectId, User user) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String userId = user.getPrimaryLoginToken().getId();
		SelectQueryStruct qs = new SelectQueryStruct();
		addDetailSelectors(qs, projectId);

		// METADATA sub-query - conditional based on type (ENGINEMETA vs PROJECTMETA)
		{
			// ENGINE metadata sub-query for description
			SelectQueryStruct engineMetaQs = new SelectQueryStruct();
			engineMetaQs.addSelector(new QueryColumnSelector("ENGINEMETA__ENGINEID", "ENGINEID"));
			engineMetaQs.addSelector(new QueryColumnSelector("ENGINEMETA__METAVALUE", "DESCRIPTION"));
			engineMetaQs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("ENGINEMETA__METAKEY", "==", "description"));
			engineMetaQs.addGroupBy(new QueryColumnSelector("ENGINEMETA__ENGINEID"));
			engineMetaQs.addGroupBy(new QueryColumnSelector("ENGINEMETA__METAVALUE"));

			SubqueryRelationship engineMetaRel = new SubqueryRelationship(engineMetaQs, "EM", "left.outer.join",
					new String[] { "EM__ENGINEID", "ENGINE__ENGINEID", "=" });
			qs.addRelation(engineMetaRel);

			// PROJECT metadata sub-query for description
			SelectQueryStruct projectMetaQs = new SelectQueryStruct();
			projectMetaQs.addSelector(new QueryColumnSelector("PROJECTMETA__PROJECTID", "PROJECTID"));
			projectMetaQs.addSelector(new QueryColumnSelector("PROJECTMETA__METAVALUE", "DESCRIPTION"));
			projectMetaQs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("PROJECTMETA__METAKEY", "==", "description"));
			projectMetaQs.addGroupBy(new QueryColumnSelector("PROJECTMETA__PROJECTID"));
			projectMetaQs.addGroupBy(new QueryColumnSelector("PROJECTMETA__METAVALUE"));

			SubqueryRelationship projectMetaRel = new SubqueryRelationship(projectMetaQs, "PM", "left.outer.join",
					new String[] { "PM__PROJECTID", "PROJECT__PROJECTID", "=" });
			qs.addRelation(projectMetaRel);

			// Use conditional selector for description
			QueryIfSelector descriptionSelector = QueryIfSelector.makeQueryIfSelector(projectDependencyFilter(),
					new QueryColumnSelector("PM__DESCRIPTION"), new QueryColumnSelector("EM__DESCRIPTION"),
					"description");
			qs.addSelector(descriptionSelector);

			// ENGINE metadata sub-query for tags - aggregated since there can be multiple
			SelectQueryStruct engineTagsQs = new SelectQueryStruct();
			engineTagsQs.addSelector(new QueryColumnSelector("ENGINEMETA__ENGINEID", "ENGINEID"));
			QueryFunctionSelector engineTagsAggregator = new QueryFunctionSelector();
			engineTagsAggregator.setFunction(QueryFunctionHelper.GROUP_CONCAT);
			engineTagsAggregator.addInnerSelector(new QueryColumnSelector("ENGINEMETA__METAVALUE"));
			engineTagsAggregator.setAlias("TAGS");
			engineTagsQs.addSelector(engineTagsAggregator);
			engineTagsQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEMETA__METAKEY", "==", "tag"));
			engineTagsQs.addGroupBy(new QueryColumnSelector("ENGINEMETA__ENGINEID"));

			SubqueryRelationship engineTagsRel = new SubqueryRelationship(engineTagsQs, "ET", "left.outer.join",
					new String[] { "ET__ENGINEID", "ENGINE__ENGINEID", "=" });
			qs.addRelation(engineTagsRel);

			// PROJECT metadata sub-query for tags - aggregated since there can be multiple
			SelectQueryStruct projectTagsQs = new SelectQueryStruct();
			projectTagsQs.addSelector(new QueryColumnSelector("PROJECTMETA__PROJECTID", "PROJECTID"));
			QueryFunctionSelector projectTagsAggregator = new QueryFunctionSelector();
			projectTagsAggregator.setFunction(QueryFunctionHelper.GROUP_CONCAT);
			projectTagsAggregator.addInnerSelector(new QueryColumnSelector("PROJECTMETA__METAVALUE"));
			projectTagsAggregator.setAlias("TAGS");
			projectTagsQs.addSelector(projectTagsAggregator);
			projectTagsQs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTMETA__METAKEY", "==", "tag"));
			projectTagsQs.addGroupBy(new QueryColumnSelector("PROJECTMETA__PROJECTID"));

			SubqueryRelationship projectTagsRel = new SubqueryRelationship(projectTagsQs, "PT", "left.outer.join",
					new String[] { "PT__PROJECTID", "PROJECT__PROJECTID", "=" });
			qs.addRelation(projectTagsRel);

			// Use conditional selector for tags
			QueryIfSelector tagsSelector = QueryIfSelector.makeQueryIfSelector(projectDependencyFilter(),
					new QueryColumnSelector("PT__TAGS"), new QueryColumnSelector("ET__TAGS"), "tags");
			qs.addSelector(tagsSelector);
		}

		// PERMISSION sub-query - conditional based on type (ENGINEPERMISSION vs
		// PROJECTPERMISSION)
		{
			// ENGINE permissions sub-query
			SelectQueryStruct enginePermQs = new SelectQueryStruct();
			enginePermQs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__ENGINEID", "ENGINEID"));
			enginePermQs.addSelector(new QueryColumnSelector("ENGINEPERMISSION__PERMISSION", "PERMISSION"));
			enginePermQs.addRelation("ENGINEPERMISSION__PERMISSION", "PERMISSION__ID", "inner.join");
			enginePermQs.addSelector(new QueryColumnSelector("PERMISSION__NAME", "PERMISSION_NAME"));
			enginePermQs
					.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("ENGINEPERMISSION__USERID", "==", userId));
			enginePermQs.addGroupBy(new QueryColumnSelector("ENGINEPERMISSION__ENGINEID"));
			enginePermQs.addGroupBy(new QueryColumnSelector("ENGINEPERMISSION__PERMISSION"));
			enginePermQs.addGroupBy(new QueryColumnSelector("PERMISSION__NAME"));

			SubqueryRelationship enginePermRel = new SubqueryRelationship(enginePermQs, "EP", "left.outer.join",
					new String[] { "EP__ENGINEID", "ENGINE__ENGINEID", "=" });
			qs.addRelation(enginePermRel);

			// PROJECT permissions sub-query
			SelectQueryStruct projectPermQs = new SelectQueryStruct();
			projectPermQs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__PROJECTID", "PROJECTID"));
			projectPermQs.addSelector(new QueryColumnSelector("PROJECTPERMISSION__PERMISSION", "PERMISSION"));
			projectPermQs.addRelation("PROJECTPERMISSION__PERMISSION", "PERMISSION__ID", "inner.join");
			projectPermQs.addSelector(new QueryColumnSelector("PERMISSION__NAME", "PERMISSION_NAME"));
			projectPermQs
					.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("PROJECTPERMISSION__USERID", "==", userId));
			projectPermQs.addGroupBy(new QueryColumnSelector("PROJECTPERMISSION__PROJECTID"));
			projectPermQs.addGroupBy(new QueryColumnSelector("PROJECTPERMISSION__PERMISSION"));
			projectPermQs.addGroupBy(new QueryColumnSelector("PERMISSION__NAME"));

			SubqueryRelationship projectPermRel = new SubqueryRelationship(projectPermQs, "PP", "left.outer.join",
					new String[] { "PP__PROJECTID", "PROJECT__PROJECTID", "=" });
			qs.addRelation(projectPermRel);

			// Use conditional selectors for permissions
			QueryIfSelector permissionSelector = QueryIfSelector.makeQueryIfSelector(projectDependencyFilter(),
					new QueryColumnSelector("PP__PERMISSION"), new QueryColumnSelector("EP__PERMISSION"), "permission");
			qs.addSelector(permissionSelector);

			QueryIfSelector permissionNameSelector = QueryIfSelector.makeQueryIfSelector(projectDependencyFilter(),
					new QueryColumnSelector("PP__PERMISSION_NAME"), new QueryColumnSelector("EP__PERMISSION_NAME"),
					"permission_name");
			qs.addSelector(permissionNameSelector);
		}

		// GROUP PERMISSION sub-query - conditional based on type
		// (GROUPENGINEPERMISSION vs GROUPPROJECTPERMISSION)
		{
			// Build the group filter once for reuse
			OrQueryFilter groupOrFilters = new OrQueryFilter();
			if (user != null) {
				List<AuthProvider> logins = user.getLogins();
				for (AuthProvider login : logins) {
					AccessToken accessToken = user.getAccessToken(login);
					Collection<String> userGroups = accessToken.getUserGroups();
					String userGroupType = accessToken.getUserGroupType();
					Collection<String> userCustomGroups = AdminSecurityGroupUtils.getUserCustomGroups(accessToken);
					if (!userCustomGroups.isEmpty()) {
						AndQueryFilter customAndFilter = new AndQueryFilter();
						customAndFilter.addFilter(
								SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__TYPE", "==", "CUSTOM"));
						customAndFilter.addFilter(SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__ID",
								"==", userCustomGroups));
						groupOrFilters.addFilter(customAndFilter);
					}
					if (!userGroups.isEmpty()) {
						AndQueryFilter andFilter = new AndQueryFilter();
						andFilter.addFilter(SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__TYPE", "==",
								userGroupType));
						andFilter.addFilter(
								SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__ID", "==", userGroups));
						groupOrFilters.addFilter(andFilter);
					}
				}
			}

			// ENGINE group permissions sub-query
			SelectQueryStruct engineGroupPermQs = new SelectQueryStruct();
			engineGroupPermQs.addSelector(new QueryColumnSelector("GROUPENGINEPERMISSION__ENGINEID", "ENGINEID"));
			engineGroupPermQs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MIN,
					"GROUPENGINEPERMISSION__PERMISSION", "PERMISSION"));
			engineGroupPermQs.addGroupBy(new QueryColumnSelector("GROUPENGINEPERMISSION__ENGINEID"));
			if (!groupOrFilters.isEmpty()) {
				engineGroupPermQs.addExplicitFilter(groupOrFilters);
			} else {
				AndQueryFilter nullFilter = new AndQueryFilter();
				nullFilter.addFilter(SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__TYPE", "==", null));
				nullFilter.addFilter(SimpleQueryFilter.makeColToValFilter("GROUPENGINEPERMISSION__ID", "==", null));
				engineGroupPermQs.addExplicitFilter(nullFilter);
			}

			SubqueryRelationship engineGroupPermRel = new SubqueryRelationship(engineGroupPermQs, "EGP",
					"left.outer.join", new String[] { "EGP__ENGINEID", "ENGINE__ENGINEID", "=" });
			qs.addRelation(engineGroupPermRel);

			// PROJECT group permissions sub-query
			OrQueryFilter groupProjectOrFilters = new OrQueryFilter();
			if (user != null) {
				List<AuthProvider> logins = user.getLogins();
				for (AuthProvider login : logins) {
					AccessToken accessToken = user.getAccessToken(login);
					Collection<String> userGroups = accessToken.getUserGroups();
					String userGroupType = accessToken.getUserGroupType();
					Collection<String> userCustomGroups = AdminSecurityGroupUtils.getUserCustomGroups(accessToken);
					if (!userCustomGroups.isEmpty()) {
						AndQueryFilter customAndFilter = new AndQueryFilter();
						customAndFilter.addFilter(
								SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__TYPE", "==", "CUSTOM"));
						customAndFilter.addFilter(SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__ID",
								"==", userCustomGroups));
						groupProjectOrFilters.addFilter(customAndFilter);
					}
					if (!userGroups.isEmpty()) {
						AndQueryFilter andFilter = new AndQueryFilter();
						andFilter.addFilter(SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__TYPE", "==",
								userGroupType));
						andFilter.addFilter(
								SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__ID", "==", userGroups));
						groupProjectOrFilters.addFilter(andFilter);
					}
				}
			}

			SelectQueryStruct projectGroupPermQs = new SelectQueryStruct();
			projectGroupPermQs.addSelector(new QueryColumnSelector("GROUPPROJECTPERMISSION__PROJECTID", "PROJECTID"));
			projectGroupPermQs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MIN,
					"GROUPPROJECTPERMISSION__PERMISSION", "PERMISSION"));
			projectGroupPermQs.addGroupBy(new QueryColumnSelector("GROUPPROJECTPERMISSION__PROJECTID"));
			if (!groupProjectOrFilters.isEmpty()) {
				projectGroupPermQs.addExplicitFilter(groupProjectOrFilters);
			} else {
				AndQueryFilter nullFilter = new AndQueryFilter();
				nullFilter.addFilter(SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__TYPE", "==", null));
				nullFilter.addFilter(SimpleQueryFilter.makeColToValFilter("GROUPPROJECTPERMISSION__ID", "==", null));
				projectGroupPermQs.addExplicitFilter(nullFilter);
			}

			SubqueryRelationship projectGroupPermRel = new SubqueryRelationship(projectGroupPermQs, "PGP",
					"left.outer.join", new String[] { "PGP__PROJECTID", "PROJECT__PROJECTID", "=" });
			qs.addRelation(projectGroupPermRel);

			// Use conditional selector for group permission based on engine type
			QueryIfSelector groupPermissionSelector = QueryIfSelector.makeQueryIfSelector(projectDependencyFilter(),
					new QueryColumnSelector("PGP__PERMISSION"), new QueryColumnSelector("EGP__PERMISSION"),
					"group_permission");
			qs.addSelector(groupPermissionSelector);
		}

		// ACCESS REQUEST sub-query - conditional based on type (ENGINEACCESSREQUEST vs
		// PROJECTACCESSREQUEST)
		{
			// ENGINE access requests sub-query
			SelectQueryStruct engineAccReqQs = new SelectQueryStruct();
			engineAccReqQs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__PERMISSION", "PERMISSION"));
			engineAccReqQs.addSelector(new QueryColumnSelector("ENGINEACCESSREQUEST__ENGINEID", "ENGINEID"));
			engineAccReqQs.addRelation("ENGINEACCESSREQUEST__ENGINEID", "ENGINE__ENGINEID", "inner.join");
			engineAccReqQs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("ENGINEACCESSREQUEST__REQUEST_USERID", "==", userId));
			engineAccReqQs.addExplicitFilter(SimpleQueryFilter
					.makeColToValFilter("ENGINEACCESSREQUEST__APPROVER_DECISION", "==", "NEW_REQUEST"));

			SubqueryRelationship engineAReqRel = new SubqueryRelationship(engineAccReqQs, "EAR", "left.outer.join",
					new String[] { "EAR__ENGINEID", "ENGINE__ENGINEID", "=" });
			qs.addRelation(engineAReqRel);

			// PROJECT access requests sub-query
			SelectQueryStruct projectAccReqQs = new SelectQueryStruct();
			projectAccReqQs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__PERMISSION", "PERMISSION"));
			projectAccReqQs.addSelector(new QueryColumnSelector("PROJECTACCESSREQUEST__PROJECTID", "PROJECTID"));
			projectAccReqQs.addRelation("PROJECTACCESSREQUEST__PROJECTID", "PROJECT__PROJECTID", "inner.join");
			projectAccReqQs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter("PROJECTACCESSREQUEST__REQUEST_USERID", "==", userId));
			projectAccReqQs.addExplicitFilter(SimpleQueryFilter
					.makeColToValFilter("PROJECTACCESSREQUEST__APPROVER_DECISION", "==", "NEW_REQUEST"));

			SubqueryRelationship projectAReqRel = new SubqueryRelationship(projectAccReqQs, "PAR", "left.outer.join",
					new String[] { "PAR__PROJECTID", "PROJECT__PROJECTID", "=" });
			qs.addRelation(projectAReqRel);

			// Use conditional selector for access permission
			QueryIfSelector accessPermissionSelector = QueryIfSelector.makeQueryIfSelector(projectDependencyFilter(),
					new QueryColumnSelector("PAR__PERMISSION"), new QueryColumnSelector("EAR__PERMISSION"),
					"access_permission");
			qs.addSelector(accessPermissionSelector);
		}

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	/**
	 * Gives a person the requested access to the engines and projects a project
	 * depends on, or asks their owners for it. A dependency that gives the project
	 * a delegated permission, or that the person already holds at that level
	 * themselves or through a custom team, is left as it is. On a model, a person
	 * added gets no usage limit, and a person whose access changes keeps theirs.
	 *
	 * @param requester           the user asking
	 * @param projectId           the project
	 * @param newUserId           the person
	 * @param newUserType         the person's login type
	 * @param requestedPermission the level, by name
	 * @param endDate             when the access ends, or null
	 * @return the engines and projects by what was done for each
	 */
	public static Map<String, Object> giveAccessToDependencies(User requester, String projectId, String newUserId,
			String newUserType, String requestedPermission, String endDate) {
		return giveAccessToEachDependency(requester, projectId, newUserId, newUserType, requestedPermission, endDate,
				null);
	}

	/**
	 * Gives a person the requested access to the engines and projects a project
	 * depends on, or asks their owners for it. A dependency that gives the project
	 * a delegated permission, or that the person already holds at that level
	 * themselves or through a custom team, is left as it is. Only a model's owners
	 * set a limit that differs from the current one.
	 *
	 * @param requester           the user asking
	 * @param projectId           the project
	 * @param newUserId           the person
	 * @param newUserType         the person's login type
	 * @param requestedPermission the level, by name
	 * @param endDate             when the access ends, or null
	 * @param usageLimit          the person's model usage limit on each model given
	 *                            or changed, or null for no limit defined
	 * @return the engines and projects by what was done for each
	 */
	public static Map<String, Object> giveAccessToDependencies(User requester, String projectId, String newUserId,
			String newUserType, String requestedPermission, String endDate, ModelUsageLimit usageLimit) {
		return giveAccessToEachDependency(requester, projectId, newUserId, newUserType, requestedPermission, endDate,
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
			return isEngine ? adminOnlyEngineAddAccess(id) : adminOnlyProjectAddAccess(id);
		} catch (IllegalArgumentException e) {
			classLogger.warn("Could not read the admin-only add setting of {}", id, e);
			return true;
		}
	}

	/**
	 * Does the work of both giveAccessToDependencies methods, for each engine and
	 * project the project depends on. A dependency is left as it is when the person
	 * needs nothing of their own on it: it gives the project a delegated permission
	 * on every link between them, the person holds the requested level or higher
	 * themselves, or a custom team they are in gives it. Otherwise the person is
	 * given the requested level, or an access request is filed for the dependency's
	 * owners when the requester is Read-Only or has no access there. The
	 * requester's level counts the teams they are in.
	 *
	 * @param limit the person's model usage limit on the models: a grant that gives
	 *              {@code usageLimit}
	 *              ({@link PermissionGrant#isUsageLimitGiven()}), or null for none,
	 *              so a person whose access changes keeps theirs
	 */
	private static Map<String, Object> giveAccessToEachDependency(User requester, String projectId, String newUserId,
			String newUserType, String requestedPermission, String endDate, PermissionGrant limit) {
		Map<String, Object> ret = new HashMap<String, Object>();

		// get the requested permission as a numeric -- it was passed as a string
		int requestedLevelId = AccessPermissionEnum.getIdByPermission(requestedPermission);
		boolean requesterIsAdmin = SecurityAdminUtils.userIsAdmin(requester);

		List<String> alreadyHaveAccess = new ArrayList<>();
		List<String> accessThroughTeam = new ArrayList<>();
		List<String> delegated = new ArrayList<>();
		List<String> requestAlreadyExists = new ArrayList<>();
		List<String> newRequestAdded = new ArrayList<>();
		List<String> accessGranted = new ArrayList<>();
		List<String> couldNotAddRequest = new ArrayList<>();

		Set<String> reachedThroughDelegation = getDependenciesReachedThroughDelegation(projectId);

		// loop through the dependencies and process request according to the
		// requestor's permissions on each engine.
		List<Map<String, Object>> dependentEngines = getDependencies(projectId);
		for (int i = 0; i < dependentEngines.size(); i++) {
			Map<String, Object> dependentEngine = dependentEngines.get(i);
			String dependentEngineId = (String) dependentEngine.get("catalog_id");
			String dependentEngineType = (String) dependentEngine.get("catalog_type");

			if (reachedThroughDelegation.contains(dependentEngineId)) {
				delegated.add(dependentEngineId);
				classLogger.info("{} gives {} a delegated permission, so the user needs no access of their own",
						dependentEngineId, projectId);
				continue;
			}

			boolean isEngine = dependentEngineType == null || !CatalogTypes.isProjectType(dependentEngineType);
			PermissionTargetResource dependency = isEngine ? PermissionTargetResource.engine(dependentEngineId)
					: PermissionTargetResource.project(dependentEngineId);
			// only a model has usage limits
			PermissionGrant engineLimit = IEngine.CATALOG_TYPE.MODEL.name().equals(dependentEngineType) ? limit : null;

			Integer currentPendingUserPermission;
			Integer currentNewUserPermission;
			if (isEngine) {
				currentPendingUserPermission = SecurityEngineUtils.getUserAccessRequestEnginePermission(newUserId,
						newUserType, dependentEngineId);
				currentNewUserPermission = SecurityEngineUtils.getUserEnginePermission(newUserId, dependentEngineId);
			} else {
				currentPendingUserPermission = SecurityProjectUtils.getUserAccessRequestProjectPermission(newUserId,
						newUserType, dependentEngineId);
				currentNewUserPermission = SecurityProjectUtils.getUserProjectPermission(newUserId, dependentEngineId);
			}
			Integer requesterEnginePermission = CurrentPermissionLevel.levelIdOfOrNullOnError(requester, dependency);
			Integer newUserLevelInEffect = levelIdInEffectOrNull(newUserId, newUserType, dependency);

			// if newUser is requesting permission which he/she already has access, take no
			// action
			if (currentNewUserPermission != null && currentNewUserPermission <= requestedLevelId) {
				alreadyHaveAccess.add(dependentEngineId);
				classLogger.info("User already has {} access to {}", requestedPermission, dependentEngineId);
			} else if (newUserLevelInEffect != null && newUserLevelInEffect <= requestedLevelId) {
				accessThroughTeam.add(dependentEngineId);
				classLogger.info("A team gives the user {} access to {}", requestedPermission, dependentEngineId);
				// if newUser has already requested this access and it is still pending, take no
				// action
			} else if (currentPendingUserPermission != null && currentPendingUserPermission == requestedLevelId) {
				requestAlreadyExists.add(dependentEngineId);
				classLogger.info("user has already requested {} access to {} and the request is pending.",
						requestedPermission, dependentEngineId);
				// if requester has insufficient privileges on the engine so forward request to
				// engine owner
			} else if (requesterEnginePermission == null || requesterEnginePermission == 3) {
				try {
					if (isEngine) {
						SecurityEngineUtils.setUserAccessRequest(newUserId, newUserType, dependentEngineId,
								"No Comment at this time", requestedLevelId, requester);
					} else {
						SecurityProjectUtils.setUserAccessRequest(newUserId, newUserType, dependentEngineId,
								"No Comment at this time", requestedLevelId, requester);
					}
					newRequestAdded.add(dependentEngineId);
					classLogger.info("User has forwarded {}'s request to the owner of engine {}", newUserId,
							dependentEngineId);
				} catch (Exception e) {
					couldNotAddRequest.add(dependentEngineId);
					classLogger.error("Failed to propagate project permissions to related artifacts", e);
				}
				// if the newUser has permissions on the engine but not to the level requested,
				// edit the existing record
			} else if (!requesterIsAdmin && dependencyAddsAreAdminOnly(isEngine, dependentEngineId)) {
				// these grants skip the endpoints, so each dependency's own setting is checked
				couldNotAddRequest.add(dependentEngineId);
				classLogger.info("Only admins can give {} access to {}", newUserId, dependentEngineId);
			} else if (currentNewUserPermission != null) {
				try {
					if (isEngine) {
						editDependentEngineUser(requester, newUserId, newUserType, dependentEngineId,
								requestedPermission, endDate, engineLimit);
					} else {
						SecurityProjectUtils.editProjectUserPermission(requester, newUserId, newUserType,
								dependentEngineId, requestedPermission, endDate);
					}

					accessGranted.add(dependentEngineId);
					classLogger.info("User has updated permission for {} to {}", newUserId, dependentEngineId);
				} catch (IllegalAccessException | IllegalArgumentException e) {
					couldNotAddRequest.add(dependentEngineId);
					classLogger.error("Failed to propagate project permissions to related artifacts", e);
				}
				// if none of the above and requestor has proper permission, add user to the
				// engine permission database
			} else {
				try {
					if (isEngine) {
						addDependentEngineUser(requester, newUserId, dependentEngineId, requestedPermission, endDate,
								engineLimit);
					} else {
						SecurityProjectUtils.addProjectUser(requester, newUserId, dependentEngineId,
								requestedPermission, endDate);
					}

					accessGranted.add(dependentEngineId);
					classLogger.info("User has added {} to {}", newUserId, dependentEngineId);
				} catch (IllegalAccessException | IllegalArgumentException e) {
					couldNotAddRequest.add(dependentEngineId);
					classLogger.error("Failed to propagate project permissions to related artifacts", e);
				}
			}
		}

		ret.put("Successfully processed permission propagation", true);
		ret.put("alreadyHaveAccess", alreadyHaveAccess);
		ret.put("accessThroughTeam", accessThroughTeam);
		ret.put("delegated", delegated);
		ret.put("requestAlreadyExists", requestAlreadyExists);
		ret.put("newRequestAdded", newRequestAdded);
		ret.put("accessGranted", accessGranted);
		ret.put("couldNotAddRequest", couldNotAddRequest);
		return ret;
	}

	/**
	 * The dependencies of a catalog item that give it a delegated permission on
	 * every link between them ({@link #getDelegatedPermission}), so the people who
	 * use the catalog item reach them through it. A dependency also linked in a
	 * role whose calls run as the signed in user is not one of them.
	 *
	 * @param catalogId the engine id or project id
	 * @return the ids of those dependencies
	 */
	private static Set<String> getDependenciesReachedThroughDelegation(String catalogId) {
		Map<String, Boolean> everyLinkIsDelegated = new HashMap<>();
		for (DependencyLink link : CatalogDependencyReader.readDependenciesOf(List.of(catalogId))) {
			boolean isDelegated = getDelegatedPermission(link.catalogId(), link.catalogType(), link.dependencyId(),
					link.dependencyType(), link.role()) != null;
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
	 * Gives a person access to an engine a project depends on, with the usage limit
	 * given, or none.
	 *
	 * @param limit on a model, the limit the propagation gives; null for none
	 */
	private static void addDependentEngineUser(User requester, String newUserId, String engineId, String level,
			String endDate, PermissionGrant limit) throws IllegalAccessException {
		SecurityEngineUtils.addEngineUser(requester, newUserId, engineId, level, endDate,
				limit == null ? null : limit.getUsageLimit());
	}

	/**
	 * Changes a person's access to an engine a project depends on. Their usage
	 * limit is kept unless one is given.
	 *
	 * @param limit on a model, the limit the propagation gives; null for none
	 */
	private static void editDependentEngineUser(User requester, String newUserId, String newUserType, String engineId,
			String level, String endDate, PermissionGrant limit) throws IllegalAccessException {
		if (limit != null && limit.isUsageLimitGiven()) {
			SecurityEngineUtils.editEngineUserPermission(requester, newUserId, newUserType, engineId, level, endDate,
					limit.getUsageLimit());
		} else {
			SecurityEngineUtils.editEngineUserPermission(requester, newUserId, newUserType, engineId, level, endDate);
		}
	}
}
