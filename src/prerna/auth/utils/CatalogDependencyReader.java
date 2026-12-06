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
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.util.Constants;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.ValueUtils;

/**
 * Reads catalog dependencies: the links of many catalog items, a walk of them a
 * level at a time for the reads that follow them all the way down
 * ({@link UserCatalogDependencies}, {@link UserCatalogDependencyGraph} and
 * {@link CatalogDependencyReach}), and every link and every catalog item for
 * the graph of the whole platform
 * ({@link prerna.auth.utils.reactors.admin.AdminCatalogDependencyGraph}). A
 * catalog item is an engine or a project. A dependency link is a row of
 * CATALOGDEPENDENCIES: one catalog item depends on another.
 *
 * <p>
 * The links come from {@link CatalogDependencyLinks}, which reads all of them in
 * one query and keeps them until one is written. The catalog items, their
 * descriptions and their tags are read from the security database on every
 * call, so a name, a description or a change to who may see an item shows at
 * once.
 * </p>
 */
public final class CatalogDependencyReader {

	private static final Logger classLogger = LogManager.getLogger(CatalogDependencyReader.class);

	private static final String[] LINK_COLUMNS = { "CATALOGID", "CATALOGTYPE", "DEPENDENCYID", "DEPENDENCYTYPE",
			"IS_AUTOMATIC", "ROLE", "NAME", "DESCRIPTION", "USERID", "TYPE", "DATEADDED" };
	private static final List<String> ENGINE_COLUMNS = List.of("ENGINEID", "ENGINENAME", "ENGINEDISPLAYNAME",
			"ENGINETYPE", "DISCOVERABLE", "GLOBAL", "DATECREATED", "CREATEDBY", "CREATEDBYTYPE", "ENGINESUBTYPE");
	private static final List<String> PROJECT_COLUMNS = List.of("PROJECTID", "PROJECTNAME", "PROJECTDISPLAYNAME",
			"TYPE", "DISCOVERABLE", "GLOBAL", "DATECREATED", "CREATEDBY", "CREATEDBYTYPE");
	/** How many ids one query filters on; a longer list is read in several */
	static final int MAX_IDS_PER_QUERY = 500;
	private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
	private static final String TAG = "tag";

	/**
	 * A row of CATALOGDEPENDENCIES: one catalog item depends on another.
	 *
	 * @param catalogId       the engine or project that has the dependency
	 * @param catalogType     its engine type or project type
	 * @param dependencyId    the engine or project it depends on
	 * @param dependencyType  that one's engine type or project type
	 * @param isAutomatic     whether a save recorded the link from the
	 *                        configuration of the catalog item that has it
	 * @param role            why the catalog item depends on the other
	 * @param name            the link's name; manual links only
	 * @param description     what the link is for
	 * @param addedByUserId   the id of the user who added the link
	 * @param addedByUserType that user's login type
	 * @param dateAdded       when the link was added
	 */
	public record DependencyLink(String catalogId, String catalogType, String dependencyId, String dependencyType,
			boolean isAutomatic, CatalogDependencyRole role, String name, String description, String addedByUserId,
			String addedByUserType, String dateAdded) {

		/**
		 * The id of the link's edge on a graph, the same on every read: the catalog
		 * item that has the dependency, the dependency and the role, joined with
		 * {@code |}.
		 *
		 * @return the id, such as {@code app1|model1|MODEL}
		 */
		public String edgeId() {
			return this.catalogId + "|" + this.dependencyId + "|" + this.role.name();
		}
	}

	/**
	 * An engine or a project, as its row of ENGINE or PROJECT describes it.
	 *
	 * @param name              its display name, or its name
	 * @param type              its engine type or project type
	 * @param subtype           an engine's subtype; null for a project
	 * @param isDiscoverable    whether anyone may see what it is
	 * @param isPublic          whether anyone may use it (its GLOBAL column)
	 * @param dateCreated       when it was made
	 * @param createdByUserId   the id of the user who made it
	 * @param createdByUserType that user's login type
	 */
	public record CatalogItem(String name, String type, String subtype, boolean isDiscoverable, boolean isPublic,
			String dateCreated, String createdByUserId, String createdByUserType) {
	}

	/**
	 * The descriptions and the tags of a set of catalog items.
	 *
	 * @param descriptionById each one's description, by id; one that has none has
	 *                        no entry
	 * @param tagsById        each one's tags in their order, by id; one that has
	 *                        none has no entry
	 */
	record DescriptionsAndTags(Map<String, String> descriptionById, Map<String, List<String>> tagsById) {
	}

	/**
	 * A row of ENGINEMETA or PROJECTMETA: one value a catalog item has for a key.
	 *
	 * @param catalogId the engine or project
	 * @param key       the key, such as description or tag
	 * @param value     the value
	 * @param order     where the value comes among the catalog item's values for
	 *                  the key, lowest first
	 */
	private record MetadataValue(String catalogId, String key, String value, double order) {
	}

	/**
	 * What a walk of dependencies does with each link it reads.
	 */
	@FunctionalInterface
	interface IDependencyLinkVisitor {

		/**
		 * Takes a link the walk has read.
		 *
		 * @param link  the link
		 * @param depth how many links its dependency is from the catalog item the walk
		 *              started from
		 * @return whether to read what the link's dependency depends on
		 */
		boolean visit(DependencyLink link, int depth);
	}

	private CatalogDependencyReader() {

	}

	/**
	 * Reads what a set of catalog items depend on: the links whose catalog item is
	 * one of them.
	 *
	 * @param catalogIds the engine ids and project ids
	 * @return the links, a catalog item's link to itself left out, in the order of
	 *         the catalog item, the dependency and the role
	 * @throws IllegalStateException when they cannot be read
	 */
	static List<DependencyLink> readDependenciesOf(Collection<String> catalogIds) {
		return CatalogDependencyLinks.current().dependenciesOf(catalogIds);
	}

	/**
	 * Reads what depends on a set of catalog items: the links whose dependency is
	 * one of them.
	 *
	 * @param catalogIds the engine ids and project ids
	 * @return the links, a catalog item's link to itself left out, in the order of
	 *         the catalog item, the dependency and the role
	 * @throws IllegalStateException when they cannot be read
	 */
	static List<DependencyLink> readDependentsOf(Collection<String> catalogIds) {
		return CatalogDependencyLinks.current().dependentsOf(catalogIds);
	}

	/**
	 * Reads every link there is.
	 *
	 * @return the links, a catalog item's link to itself left out, in the order of
	 *         the catalog item, the dependency and the role
	 * @throws IllegalStateException when they cannot be read
	 */
	public static List<DependencyLink> readAllLinks() {
		return CatalogDependencyLinks.current().all();
	}

	/**
	 * Walks what a catalog item depends on, a level at a time: the links of every
	 * catalog item of a level are read together. Each link read is given to the
	 * visitor, which says whether to read what its dependency depends on. What a
	 * catalog item depends on is read once, so a cycle ends.
	 *
	 * @param catalogId the engine or project to start from
	 * @param maxDepth  how many links to follow at most; null for no limit
	 * @param visitor   takes each link read
	 * @throws IllegalStateException when the links cannot be read
	 */
	static void walkDependenciesOf(String catalogId, Integer maxDepth, IDependencyLinkVisitor visitor) {
		Set<String> idsReadBelow = new HashSet<>(Set.of(catalogId));
		List<String> currentLevelIds = List.of(catalogId);
		for (int depth = 1; !currentLevelIds.isEmpty() && (maxDepth == null || depth <= maxDepth); depth++) {
			List<String> nextLevelIds = new ArrayList<>();
			for (DependencyLink link : readDependenciesOf(currentLevelIds)) {
				// The visitor sees every link; its dependency goes to the next level only
				// when the visitor asks for it and its links were not read already
				if (visitor.visit(link, depth) && idsReadBelow.add(link.dependencyId())) {
					nextLevelIds.add(link.dependencyId());
				}
			}
			currentLevelIds = nextLevelIds;
		}
	}

	/**
	 * Reads every link from the security database, in the order of the catalog item
	 * that has the dependency, the dependency, and the role. Only
	 * {@link CatalogDependencyLinks} calls it; every other read takes the links it
	 * keeps.
	 *
	 * @return the links, a catalog item's link to itself left out
	 * @throws IllegalStateException when they cannot be read
	 */
	static List<DependencyLink> queryAllLinks() {
		SelectQueryStruct qs = new SelectQueryStruct();
		for (String column : LINK_COLUMNS) {
			qs.addSelector(new QueryColumnSelector(SecurityCatalogDependencyUtils.TABLE + "__" + column));
		}
		qs.addOrderBy(SecurityCatalogDependencyUtils.TABLE + "__CATALOGID");
		qs.addOrderBy(SecurityCatalogDependencyUtils.TABLE + "__DEPENDENCYID");
		qs.addOrderBy(SecurityCatalogDependencyUtils.TABLE + "__ROLE");
		List<DependencyLink> links;
		try {
			links = QueryExecutionUtility.queryList(SystemEngineRegistry.getSecurityDb(), qs, rs -> {
				// A row from before IS_AUTOMATIC reads as false, a manual link. Only an
				// automatic link keeps its stored role, and only a manual one its name
				boolean isAutomatic = rs.getBoolean(5);
				return new DependencyLink(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
						isAutomatic,
						isAutomatic ? CatalogDependencyRole.fromStored(rs.getString(6)) : CatalogDependencyRole.MANUAL,
						isAutomatic ? null : rs.getString(7), rs.getString(8), rs.getString(9), rs.getString(10),
						format(rs.getTimestamp(11)));
			});
		} catch (Exception e) {
			throw new IllegalStateException("Unable to read the catalog dependencies", e);
		}
		// A row missing either id, or a catalog item's link to itself, is left out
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
		typeByCatalogId.forEach((id, type) -> (CatalogTypes.isProjectType(type) ? projectIds : engineIds).add(id));
		Map<String, CatalogItem> catalogItems = readEngines(engineIds);
		catalogItems.putAll(readProjects(projectIds));
		return catalogItems;
	}

	/**
	 * Reads engines by id: the row of ENGINE of each.
	 *
	 * @param engineIds the ids
	 * @return each engine found, by id, with its type as ENGINE holds it
	 * @throws IllegalStateException when they cannot be read
	 */
	static Map<String, CatalogItem> readEngines(List<String> engineIds) {
		return readEnginesOrProjects(false, engineIds);
	}

	/**
	 * Reads projects by id: the row of PROJECT of each.
	 *
	 * @param projectIds the ids
	 * @return each project found, by id; one with no type is an INSIGHTS project
	 * @throws IllegalStateException when they cannot be read
	 */
	static Map<String, CatalogItem> readProjects(List<String> projectIds) {
		return readEnginesOrProjects(true, projectIds);
	}

	/**
	 * Reads every catalog item there is: each row of ENGINE and of PROJECT.
	 *
	 * @return each one, by id; an id both tables have is the engine
	 * @throws IllegalStateException when they cannot be read
	 */
	public static Map<String, CatalogItem> readAllCatalogItems() {
		Map<String, CatalogItem> catalogItems = queryEnginesOrProjects(false, null);
		queryEnginesOrProjects(true, null).forEach(catalogItems::putIfAbsent);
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
		Map<String, CatalogItem> catalogItems = new HashMap<>();
		for (int start = 0; start < ids.size(); start += MAX_IDS_PER_QUERY) {
			catalogItems.putAll(queryEnginesOrProjects(areProjects,
					ids.subList(start, Math.min(ids.size(), start + MAX_IDS_PER_QUERY))));
		}
		return catalogItems;
	}

	/**
	 * Reads the engines, or the projects, with one of a set of ids.
	 *
	 * @param areProjects whether projects are read; engines otherwise
	 * @param ids         the ids; null for every engine, or every project
	 * @return each one found, by id
	 * @throws IllegalStateException when they cannot be read
	 */
	private static Map<String, CatalogItem> queryEnginesOrProjects(boolean areProjects, List<String> ids) {
		String prefix = areProjects ? "PROJECT__" : "ENGINE__";
		List<String> columns = areProjects ? PROJECT_COLUMNS : ENGINE_COLUMNS;
		SelectQueryStruct qs = new SelectQueryStruct();
		for (String column : columns) {
			qs.addSelector(new QueryColumnSelector(prefix + column));
		}
		// The first column of either list is the table's id column
		if (ids != null) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(prefix + columns.get(0), "==", ids));
		}
		Map<String, CatalogItem> catalogItems = new HashMap<>();
		try {
			// The name is the display name, else the name; a project with no known type
			// is an INSIGHTS project, and only an engine has a subtype
			for (Map.Entry<String, CatalogItem> row : QueryExecutionUtility.queryList(
					SystemEngineRegistry.getSecurityDb(), qs,
					rs -> Map.entry(rs.getString(1),
							new CatalogItem(ValueUtils.defaultIfBlank(rs.getString(3), rs.getString(2)),
									areProjects ? CatalogTypes.projectTypeOrInsights(rs.getString(4)) : rs.getString(4),
									areProjects ? null : rs.getString(10), rs.getBoolean(5), rs.getBoolean(6),
									format(rs.getTimestamp(7)), rs.getString(8), rs.getString(9))))) {
				catalogItems.put(row.getKey(), row.getValue());
			}
		} catch (Exception e) {
			throw new IllegalStateException(
					"Unable to read the " + (areProjects ? "projects" : "engines") + " of the catalog dependencies", e);
		}
		return catalogItems;
	}

	/**
	 * Reads the description and the tags of a set of catalog items: the first
	 * description by order for one that has several, and the tags in their order.
	 * Those that cannot be read are logged and left without them.
	 *
	 * @param typeByCatalogId each one's engine type or project type, by its id,
	 *                        which says the table it is read from
	 * @return their descriptions and tags
	 */
	static DescriptionsAndTags readDescriptionsAndTags(Map<String, String> typeByCatalogId) {
		return readMetadata(typeByCatalogId, List.of(Constants.DESCRIPTION, TAG));
	}

	/**
	 * Reads the description of a set of catalog items, the first by order for one
	 * that has several. Those that cannot be read are logged and left without one.
	 *
	 * @param typeByCatalogId each one's engine type or project type, by its id,
	 *                        which says the table it is read from
	 * @return each one's description, by id; one that has none has no entry
	 */
	public static Map<String, String> readDescriptions(Map<String, String> typeByCatalogId) {
		return readMetadata(typeByCatalogId, List.of(Constants.DESCRIPTION)).descriptionById();
	}

	/**
	 * Reads the values a set of catalog items have for a set of metadata keys, and
	 * takes them in their order.
	 *
	 * @param typeByCatalogId each one's engine type or project type, by its id,
	 *                        which says the table it is read from
	 * @param metadataKeys    the keys to read: description, tag, or both
	 * @return their descriptions and tags
	 */
	private static DescriptionsAndTags readMetadata(Map<String, String> typeByCatalogId, List<String> metadataKeys) {
		List<String> engineIds = new ArrayList<>();
		List<String> projectIds = new ArrayList<>();
		typeByCatalogId.forEach((id, type) -> (CatalogTypes.isProjectType(type) ? projectIds : engineIds).add(id));
		List<MetadataValue> metadataValues = readMetadataValues(false, engineIds, metadataKeys);
		metadataValues.addAll(readMetadataValues(true, projectIds, metadataKeys));
		// Sorted by order, so the first description each item meets below is its
		// lowest ordered one, and its tags are added in their order
		metadataValues.sort(Comparator.comparingDouble(MetadataValue::order));

		DescriptionsAndTags descriptionsAndTags = new DescriptionsAndTags(new HashMap<>(), new HashMap<>());
		for (MetadataValue metadataValue : metadataValues) {
			if (TAG.equals(metadataValue.key())) {
				descriptionsAndTags.tagsById().computeIfAbsent(metadataValue.catalogId(), key -> new ArrayList<>())
						.add(metadataValue.value());
			} else {
				descriptionsAndTags.descriptionById().putIfAbsent(metadataValue.catalogId(), metadataValue.value());
			}
		}
		return descriptionsAndTags;
	}

	/**
	 * Reads the values engines, or projects, have for a set of metadata keys. Those
	 * that cannot be read are logged and left out.
	 *
	 * @param areProjects  whether the ids are project ids; engine ids otherwise
	 * @param ids          the ids
	 * @param metadataKeys the keys to read
	 * @return the values, one that has no order last
	 */
	private static List<MetadataValue> readMetadataValues(boolean areProjects, List<String> ids,
			List<String> metadataKeys) {
		List<MetadataValue> metadataValues = new ArrayList<>();
		for (int start = 0; start < ids.size(); start += MAX_IDS_PER_QUERY) {
			List<String> idsInQuery = ids.subList(start, Math.min(ids.size(), start + MAX_IDS_PER_QUERY));
			try (IRawSelectWrapper wrapper = areProjects
					? SecurityProjectUtils.getProjectMetadataWrapper(idsInQuery, metadataKeys, true)
					: SecurityEngineUtils.getEngineMetadataWrapper(idsInQuery, metadataKeys, true)) {
				while (wrapper.hasNext()) {
					// Each row is the item's id, the key, the value and the value's order
					Object[] values = wrapper.next().getValues();
					if (values[0] == null || values[1] == null || values[2] == null) {
						continue;
					}
					metadataValues
							.add(new MetadataValue(values[0].toString(), values[1].toString(), values[2].toString(),
									values[3] instanceof Number order ? order.doubleValue() : Double.MAX_VALUE));
				}
			} catch (Exception e) {
				classLogger.warn("Could not read the {} of {} {}", metadataKeys, idsInQuery.size(),
						areProjects ? "projects" : "engines", e);
			}
		}
		return metadataValues;
	}

	/**
	 * A time read from the security database as the replies send it.
	 *
	 * @param timestamp the time, or null
	 * @return the time as {@code yyyy-MM-dd HH:mm:ss}, or null
	 */
	private static String format(Timestamp timestamp) {
		return timestamp == null ? null : timestamp.toLocalDateTime().format(DATE_FORMAT);
	}
}
