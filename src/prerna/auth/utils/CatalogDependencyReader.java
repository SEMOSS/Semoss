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

import java.sql.Timestamp;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import prerna.engine.api.IRDBMSEngine;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.ValueUtils;

/**
 * Reads catalog dependencies for many catalog items in one query, for the reads
 * that walk them a level at a time ({@link UserCatalogDependencyGraph} and
 * {@link UserCatalogDependencyAccess}). A catalog item is an engine or a
 * project. A dependency link is a row of CATALOGDEPENDENCIES: one catalog item
 * depends on another.
 */
final class CatalogDependencyReader {

	private static final String TABLE = "CATALOGDEPENDENCIES";
	private static final String[] LINK_COLUMNS = { "CATALOGID", "CATALOGTYPE", "DEPENDENCYID", "DEPENDENCYTYPE",
			"IS_AUTOMATIC", "ROLE", "NAME", "DESCRIPTION" };
	private static final List<String> ENGINE_COLUMNS = List.of("ENGINEID", "ENGINENAME", "ENGINEDISPLAYNAME",
			"ENGINETYPE", "DISCOVERABLE", "GLOBAL", "DATECREATED", "ENGINESUBTYPE");
	private static final List<String> PROJECT_COLUMNS = List.of("PROJECTID", "PROJECTNAME", "PROJECTDISPLAYNAME",
			"TYPE", "DISCOVERABLE", "GLOBAL", "DATECREATED");
	/** How many ids one query filters on; a longer list is read in several */
	static final int MAX_IDS_PER_QUERY = 500;
	private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

	/**
	 * A row of CATALOGDEPENDENCIES: one catalog item depends on another.
	 *
	 * @param catalogId      the engine or project that has the dependency
	 * @param catalogType    its engine type or project type
	 * @param dependencyId   the engine or project it depends on
	 * @param dependencyType that one's engine type or project type
	 * @param isAutomatic    whether a save recorded the link from the configuration
	 *                       of the catalog item that has it
	 * @param role           why the catalog item depends on the other
	 * @param name           the link's name; manual links only
	 * @param description    what the link is for
	 */
	record DependencyLink(String catalogId, String catalogType, String dependencyId, String dependencyType,
			boolean isAutomatic, CatalogDependencyRole role, String name, String description) {
	}

	/**
	 * An engine or a project, as its row of ENGINE or PROJECT describes it.
	 *
	 * @param name           its display name, or its name
	 * @param type           its engine type or project type
	 * @param subtype        an engine's subtype; null for a project
	 * @param isDiscoverable whether anyone may see what it is
	 * @param isPublic       whether anyone may use it (its GLOBAL column)
	 * @param dateCreated    when it was made
	 */
	record CatalogItem(String name, String type, String subtype, boolean isDiscoverable, boolean isPublic,
			String dateCreated) {
	}

	private CatalogDependencyReader() {

	}

	/**
	 * Reads what a set of catalog items depend on: the links whose catalog item is
	 * one of them.
	 *
	 * @param catalogIds the engine ids and project ids
	 * @return the links, a catalog item's link to itself left out
	 * @throws IllegalStateException when they cannot be read
	 */
	static List<DependencyLink> readDependenciesOf(Collection<String> catalogIds) {
		return readLinks("CATALOGID", catalogIds);
	}

	/**
	 * Reads what depends on a set of catalog items: the links whose dependency is
	 * one of them.
	 *
	 * @param catalogIds the engine ids and project ids
	 * @return the links, a catalog item's link to itself left out
	 * @throws IllegalStateException when they cannot be read
	 */
	static List<DependencyLink> readDependentsOf(Collection<String> catalogIds) {
		return readLinks("DEPENDENCYID", catalogIds);
	}

	/**
	 * Reads the links with one of their two ids among a set of catalog items.
	 *
	 * @param idColumn   the column the ids are matched on: CATALOGID for the links
	 *                   the catalog items have, DEPENDENCYID for the links to them
	 * @param catalogIds the engine ids and project ids
	 * @return the links, a catalog item's link to itself left out
	 * @throws IllegalStateException when they cannot be read
	 */
	private static List<DependencyLink> readLinks(String idColumn, Collection<String> catalogIds) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		List<String> ids = new ArrayList<>(catalogIds);
		List<DependencyLink> links = new ArrayList<>();
		for (int start = 0; start < ids.size(); start += MAX_IDS_PER_QUERY) {
			SelectQueryStruct qs = new SelectQueryStruct();
			for (String column : LINK_COLUMNS) {
				qs.addSelector(new QueryColumnSelector(TABLE + "__" + column));
			}
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(TABLE + "__" + idColumn, "==",
					ids.subList(start, Math.min(ids.size(), start + MAX_IDS_PER_QUERY))));
			qs.addOrderBy(TABLE + "__CATALOGID");
			qs.addOrderBy(TABLE + "__DEPENDENCYID");
			qs.addOrderBy(TABLE + "__ROLE");
			try {
				links.addAll(QueryExecutionUtility.queryList(securityDb, qs, rs -> {
					boolean isAutomatic = rs.getBoolean(5);
					return new DependencyLink(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
							isAutomatic,
							isAutomatic ? CatalogDependencyRole.fromStored(rs.getString(6))
									: CatalogDependencyRole.MANUAL,
							isAutomatic ? null : rs.getString(7), rs.getString(8));
				}));
			} catch (Exception e) {
				throw new IllegalStateException("Unable to read the catalog dependencies", e);
			}
		}
		links.removeIf(link -> link.catalogId() == null || link.dependencyId() == null
				|| link.catalogId().equals(link.dependencyId()));
		return links;
	}

	/**
	 * Reads a set of catalog items: the row of ENGINE or of PROJECT of each.
	 *
	 * @param typeByCatalogId each one's engine type or project type, by its id,
	 *                        which says the table it is read from
	 * @return each one found, by id
	 * @throws IllegalStateException when they cannot be read
	 */
	static Map<String, CatalogItem> readCatalogItems(Map<String, String> typeByCatalogId) {
		List<String> engineIds = new ArrayList<>();
		List<String> projectIds = new ArrayList<>();
		typeByCatalogId.forEach((id, type) -> (isProjectType(type) ? projectIds : engineIds).add(id));
		Map<String, CatalogItem> catalogItems = readEnginesOrProjects(false, engineIds);
		catalogItems.putAll(readEnginesOrProjects(true, projectIds));
		return catalogItems;
	}

	/**
	 * Reads engines, or projects, by id.
	 *
	 * @param areProjects whether the ids are project ids; engine ids otherwise
	 * @param ids         the ids
	 * @return each one found, by id
	 * @throws IllegalStateException when they cannot be read
	 */
	private static Map<String, CatalogItem> readEnginesOrProjects(boolean areProjects, List<String> ids) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String prefix = areProjects ? "PROJECT__" : "ENGINE__";
		List<String> columns = areProjects ? PROJECT_COLUMNS : ENGINE_COLUMNS;
		Map<String, CatalogItem> catalogItems = new HashMap<>();
		for (int start = 0; start < ids.size(); start += MAX_IDS_PER_QUERY) {
			SelectQueryStruct qs = new SelectQueryStruct();
			for (String column : columns) {
				qs.addSelector(new QueryColumnSelector(prefix + column));
			}
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(prefix + columns.get(0), "==",
					ids.subList(start, Math.min(ids.size(), start + MAX_IDS_PER_QUERY))));
			try {
				for (Map.Entry<String, CatalogItem> row : QueryExecutionUtility.queryList(securityDb, qs, rs -> {
					Timestamp created = rs.getTimestamp(7);
					return Map.entry(rs.getString(1),
							new CatalogItem(ValueUtils.defaultIfBlank(rs.getString(3), rs.getString(2)),
									areProjects ? CatalogTypes.projectTypeOf(rs.getString(4)) : rs.getString(4),
									areProjects ? null : rs.getString(8), rs.getBoolean(5), rs.getBoolean(6),
									created == null ? null : created.toLocalDateTime().format(DATE_FORMAT)));
				})) {
					catalogItems.put(row.getKey(), row.getValue());
				}
			} catch (Exception e) {
				throw new IllegalStateException(
						"Unable to read the " + (areProjects ? "projects" : "engines") + " of the catalog dependencies",
						e);
			}
		}
		return catalogItems;
	}

	/**
	 * Whether a stored type is a project type. A type that is no longer known is
	 * taken as an engine's.
	 *
	 * @param type an engine type or a project type
	 * @return whether it is a project type
	 */
	static boolean isProjectType(String type) {
		try {
			return CatalogTypes.isProjectType(type);
		} catch (IllegalArgumentException e) {
			return false;
		}
	}

	/**
	 * A stored type in the form it is kept in, or as it was stored when it is no
	 * longer known.
	 *
	 * @param type an engine type or a project type
	 * @return the type
	 */
	static String normalizeTypeIfKnown(String type) {
		try {
			return CatalogTypes.normalize(type);
		} catch (IllegalArgumentException e) {
			return ValueUtils.trimToNull(type);
		}
	}
}
