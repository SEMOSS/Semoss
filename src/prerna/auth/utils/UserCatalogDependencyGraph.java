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

import java.util.ArrayList;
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
import prerna.auth.User;
import prerna.auth.access.UserAccess;
import prerna.auth.utils.CatalogDependencyGraphLayout.Direction;
import prerna.auth.utils.CatalogDependencyReader.CatalogItem;
import prerna.auth.utils.CatalogDependencyReader.DependencyLink;
import prerna.engine.api.IRawSelectWrapper;
import prerna.util.Constants;

/**
 * The dependency graph around one catalog item (an engine or a project), as the
 * signed in user may see it: what the catalog item uses, all the way down, and
 * what uses it, all the way up, as one set of nodes and one set of edges, each
 * edge from the catalog item that uses to the one that is used.
 *
 * <p>
 * Every node carries the user's own access to it, read by the one definition of
 * access ({@link CurrentPermissionLevel}). A catalog item the user has no
 * access to and that is not discoverable is private: only its id and type are
 * sent, and nothing below it is read. A catalog item that uses another and that
 * the user cannot view is not sent at all: it is counted, and one node stands
 * for all of them, with an edge to each node sent that one of them uses.
 * </p>
 *
 * <p>
 * The links are read a level at a time, one query for each level of the walk,
 * and the catalog items, their descriptions and the user's permissions in a
 * fixed number of queries, whatever the size of the graph.
 * </p>
 */
public final class UserCatalogDependencyGraph {

	private static final Logger classLogger = LogManager.getLogger(UserCatalogDependencyGraph.class);

	/** The id of the node that stands for every dependent the user cannot view */
	public static final String HIDDEN_DEPENDENTS_ID = "hidden-dependents";
	/** The role of an edge from that node to a node one of them uses */
	public static final String HIDDEN_ROLE = "HIDDEN";

	private static final String ENGINE = "ENGINE";
	private static final String PROJECT = "PROJECT";
	private static final String TAG = "tag";

	/** Which side of the graph a node is on. */
	private enum Side {
		/** The catalog item the graph is around */
		ROOT,
		/** What the root uses, directly or through what it uses */
		USES,
		/** What uses the root, directly or through what uses it */
		USED_BY
	}

	/**
	 * A catalog item placed on the graph.
	 *
	 * @param side        which side of the root it is on
	 * @param depth       how many links it is from the root
	 * @param catalogType its engine type or project type, as the link that reached
	 *                    it names it
	 */
	private record PlacedNode(Side side, int depth, String catalogType) {
	}

	private UserCatalogDependencyGraph() {

	}

	/**
	 * Reads the graph around a catalog item the user can view.
	 *
	 * @param user        the signed in user
	 * @param catalogId   the engine or project to start from, the root
	 * @param catalogType its engine type or project type
	 * @param direction   what the root uses, what uses it, or both
	 * @param depth       how many links to follow at most each way; null for no
	 *                    limit
	 * @return {@code root} (its id), {@code nodes}, {@code edges} and
	 *         {@code hiddenCount}, the number of catalog items that use the root,
	 *         or something that uses it, that the user cannot view. The node that
	 *         stands for them has an edge, in the role {@link #HIDDEN_ROLE}, to
	 *         each node one of them uses
	 * @throws IllegalStateException when the graph cannot be read
	 */
	public static Map<String, Object> read(User user, String catalogId, String catalogType, Direction direction,
			Integer depth) {
		UserCatalogPermissions permissions = UserCatalogPermissions.readAllFor(user);
		Map<String, PlacedNode> placedNodeById = new LinkedHashMap<>();
		placedNodeById.put(catalogId, new PlacedNode(Side.ROOT, 0, catalogType));
		Map<String, DependencyLink> linkByEdgeId = new LinkedHashMap<>();
		Map<String, String> edgeTargetByEdgeId = new HashMap<>();
		Set<String> hiddenDependentIds = new LinkedHashSet<>();
		Set<String> idsUsedByHiddenDependents = new LinkedHashSet<>();
		int nearestHiddenDepth = 0;

		if (direction != Direction.DEPENDENTS) {
			List<String> currentLevelIds = List.of(catalogId);
			for (int level = 0; !currentLevelIds.isEmpty() && (depth == null || level < depth); level++) {
				List<String> nextLevelIds = new ArrayList<>();
				for (DependencyLink link : CatalogDependencyReader.readDependenciesOf(currentLevelIds)) {
					if (!placedNodeById.containsKey(link.dependencyId())) {
						placedNodeById.put(link.dependencyId(),
								new PlacedNode(Side.USES, level + 1, link.dependencyType()));
						if (permissions.canUse(link.dependencyId(), link.dependencyType())) {
							nextLevelIds.add(link.dependencyId());
						}
					}
					linkByEdgeId.putIfAbsent(edgeId(link, link.dependencyId()), link);
				}
				currentLevelIds = nextLevelIds;
			}
		}

		if (direction != Direction.DEPENDENCIES) {
			Set<String> reachedIds = new HashSet<>(Set.of(catalogId));
			Set<String> shownIds = new HashSet<>(Set.of(catalogId));
			List<String> currentLevelIds = List.of(catalogId);
			for (int level = 0; !currentLevelIds.isEmpty() && (depth == null || level < depth); level++) {
				List<String> nextLevelIds = new ArrayList<>();
				for (DependencyLink link : CatalogDependencyReader.readDependentsOf(currentLevelIds)) {
					String dependentId = link.catalogId();
					boolean isDependencyShown = shownIds.contains(link.dependencyId());
					if (dependentId.equals(catalogId) || permissions.canUse(dependentId, link.catalogType())) {
						placedNodeById.putIfAbsent(dependentId,
								new PlacedNode(Side.USED_BY, level + 1, link.catalogType()));
						shownIds.add(dependentId);
						String edgeTargetId = isDependencyShown ? link.dependencyId() : HIDDEN_DEPENDENTS_ID;
						String edgeId = edgeId(link, edgeTargetId);
						linkByEdgeId.putIfAbsent(edgeId, link);
						edgeTargetByEdgeId.put(edgeId, edgeTargetId);
					} else {
						if (hiddenDependentIds.isEmpty()) {
							nearestHiddenDepth = level + 1;
						}
						hiddenDependentIds.add(dependentId);
						if (isDependencyShown) {
							idsUsedByHiddenDependents.add(link.dependencyId());
						}
					}
					if (reachedIds.add(dependentId)) {
						nextLevelIds.add(dependentId);
					}
				}
				currentLevelIds = nextLevelIds;
			}
		}

		Map<String, Object> graph = new LinkedHashMap<>();
		graph.put("root", catalogId);
		graph.put("nodes",
				buildNodes(user, permissions, placedNodeById, hiddenDependentIds.size(), nearestHiddenDepth));
		List<Map<String, Object>> edges = buildEdges(permissions, linkByEdgeId, edgeTargetByEdgeId);
		for (String usedId : idsUsedByHiddenDependents) {
			edges.add(buildEdge(HIDDEN_DEPENDENTS_ID + "|" + usedId + "|" + HIDDEN_ROLE, HIDDEN_DEPENDENTS_ID, usedId,
					HIDDEN_ROLE, true, null, null));
		}
		graph.put("edges", edges);
		graph.put("hiddenCount", hiddenDependentIds.size());
		return graph;
	}

	/**
	 * Builds the nodes: each placed catalog item with what it is and the user's
	 * access to it, a private one with its id and type only, and one node for the
	 * dependents the user cannot view.
	 *
	 * @param user               the signed in user
	 * @param permissions        their permissions
	 * @param placedNodeById     where each catalog item sits, by id, in the order
	 *                           reached
	 * @param hiddenCount        how many dependents the user cannot view
	 * @param nearestHiddenDepth how many links the nearest of them is from the root
	 * @return the nodes
	 */
	private static List<Map<String, Object>> buildNodes(User user, UserCatalogPermissions permissions,
			Map<String, PlacedNode> placedNodeById, int hiddenCount, int nearestHiddenDepth) {
		Map<String, String> typeByCatalogId = new LinkedHashMap<>();
		placedNodeById.forEach((id, placed) -> typeByCatalogId.put(id, placed.catalogType()));
		Map<String, CatalogItem> catalogItemById = CatalogDependencyReader.readCatalogItems(typeByCatalogId);

		Map<String, UserAccess> accessById = new HashMap<>();
		List<String> visibleEngineIds = new ArrayList<>();
		List<String> visibleProjectIds = new ArrayList<>();
		placedNodeById.forEach((id, placed) -> {
			UserAccess access = permissions.accessTo(id, placed.catalogType());
			accessById.put(id, access);
			CatalogItem catalogItem = catalogItemById.get(id);
			if (placed.side() == Side.ROOT || access != null || (catalogItem != null && catalogItem.isDiscoverable())) {
				(CatalogDependencyReader.isProjectType(placed.catalogType()) ? visibleProjectIds : visibleEngineIds)
						.add(id);
			}
		});
		Map<String, String> descriptionById = new HashMap<>();
		Map<String, List<String>> tagsById = new HashMap<>();
		readDescriptionsAndTags(false, visibleEngineIds, descriptionById, tagsById);
		readDescriptionsAndTags(true, visibleProjectIds, descriptionById, tagsById);
		Map<String, Integer> requestedLevelById = new HashMap<>(
				OwnAccessRequests.requestedLevelByTargetId(OwnAccessRequests.ENGINE, user));
		requestedLevelById.putAll(OwnAccessRequests.requestedLevelByTargetId(OwnAccessRequests.PROJECT, user));
		Set<String> visibleIds = new HashSet<>(visibleEngineIds);
		visibleIds.addAll(visibleProjectIds);

		List<Map<String, Object>> nodes = new ArrayList<>();
		placedNodeById.forEach((id, placed) -> {
			CatalogItem catalogItem = catalogItemById.get(id);
			Map<String, Object> node = new LinkedHashMap<>();
			node.put("id", id);
			node.put("kind", CatalogDependencyReader.isProjectType(placed.catalogType()) ? PROJECT : ENGINE);
			node.put("type", catalogItem == null ? CatalogDependencyReader.normalizeTypeIfKnown(placed.catalogType())
					: catalogItem.type());
			node.put("side", placed.side().name());
			node.put("depth", placed.depth());
			boolean isPrivate = !visibleIds.contains(id);
			node.put("isPrivate", isPrivate);
			if (!isPrivate) {
				node.put("name", catalogItem == null ? id : catalogItem.name());
				node.put("subtype", catalogItem == null ? null : catalogItem.subtype());
				node.put("description", descriptionById.get(id));
				node.put("tags", tagsById.getOrDefault(id, List.of()));
				node.put("discoverable", catalogItem != null && catalogItem.isDiscoverable());
				node.put("global", catalogItem != null && catalogItem.isPublic());
				node.put("dateCreated", catalogItem == null ? null : catalogItem.dateCreated());
				UserAccess access = accessById.get(id);
				node.put("permission", access == null ? null : access.level().getId());
				node.put("accessSource", access == null ? null : access.source().name());
				node.put("requestedPermission", requestedLevelById.get(id));
			}
			nodes.add(node);
		});
		if (hiddenCount > 0) {
			Map<String, Object> node = new LinkedHashMap<>();
			node.put("id", HIDDEN_DEPENDENTS_ID);
			node.put("side", Side.USED_BY.name());
			node.put("depth", nearestHiddenDepth);
			node.put("hiddenCount", hiddenCount);
			nodes.add(node);
		}
		return nodes;
	}

	/**
	 * Builds the edges: each link with why it exists and whether the dependency
	 * gives the catalog item that depends on it a delegated permission. The level
	 * of that permission is sent only to the editors and owners of the catalog item
	 * that depends on it, who can read it there already.
	 *
	 * @param permissions        the user's permissions
	 * @param linkByEdgeId       the links to send, by edge id
	 * @param edgeTargetByEdgeId for a link up from the root, the node its edge ends
	 *                           at: its dependency, or the node that stands for the
	 *                           hidden dependents
	 * @return the edges
	 */
	private static List<Map<String, Object>> buildEdges(UserCatalogPermissions permissions,
			Map<String, DependencyLink> linkByEdgeId, Map<String, String> edgeTargetByEdgeId) {
		List<Map<String, Object>> edges = new ArrayList<>();
		linkByEdgeId.forEach((edgeId, link) -> {
			String edgeTargetId = edgeTargetByEdgeId.getOrDefault(edgeId, link.dependencyId());
			AccessPermissionEnum delegatedPermission = HIDDEN_DEPENDENTS_ID.equals(edgeTargetId) ? null
					: SecurityCatalogDependencyUtils.getDelegatedPermission(link.catalogId(), link.catalogType(),
							link.dependencyId(), link.dependencyType(), link.role());
			UserAccess accessToCatalogItem = permissions.accessTo(link.catalogId(), link.catalogType());
			boolean canEditCatalogItem = accessToCatalogItem != null
					&& AccessPermissionEnum.isEditor(accessToCatalogItem.level().getId());
			Map<String, Object> edge = buildEdge(edgeId, link.catalogId(), edgeTargetId, link.role().name(),
					link.isAutomatic(), link.name(), link.description());
			edge.put("isDelegated", delegatedPermission != null);
			edge.put("delegatedPermission",
					delegatedPermission != null && canEditCatalogItem ? delegatedPermission.getId() : null);
			edges.add(edge);
		});
		return edges;
	}

	/**
	 * Builds an edge with no delegated permission.
	 *
	 * @param edgeId      its id
	 * @param sourceId    the node that uses
	 * @param targetId    the node that is used
	 * @param role        why
	 * @param isAutomatic whether a save recorded it from the configuration of the
	 *                    catalog item that uses
	 * @param name        the link's name, or null
	 * @param description what the link is for, or null
	 * @return the edge
	 */
	private static Map<String, Object> buildEdge(String edgeId, String sourceId, String targetId, String role,
			boolean isAutomatic, String name, String description) {
		Map<String, Object> edge = new LinkedHashMap<>();
		edge.put("id", edgeId);
		edge.put("source", sourceId);
		edge.put("target", targetId);
		edge.put("role", role);
		edge.put("isAutomatic", isAutomatic);
		edge.put("name", name);
		edge.put("description", description);
		edge.put("isDelegated", false);
		edge.put("delegatedPermission", null);
		return edge;
	}

	/**
	 * The id of an edge: the catalog item that uses, the node the edge ends at, and
	 * the link's role.
	 *
	 * @param link         the link
	 * @param edgeTargetId the node the edge ends at
	 * @return the id
	 */
	private static String edgeId(DependencyLink link, String edgeTargetId) {
		return link.catalogId() + "|" + edgeTargetId + "|" + link.role().name();
	}

	/**
	 * Reads the description and the tags of engines or projects, the first
	 * description by order for one that has several. One that cannot be read is
	 * logged and left without them.
	 *
	 * @param areProjects     whether the ids are project ids; engine ids otherwise
	 * @param ids             the ids
	 * @param descriptionById each description read is added here, by id
	 * @param tagsById        each one's tags are added here, by id, in their order
	 */
	private static void readDescriptionsAndTags(boolean areProjects, List<String> ids,
			Map<String, String> descriptionById, Map<String, List<String>> tagsById) {
		List<String> metadataKeys = List.of(Constants.DESCRIPTION, TAG);
		for (int start = 0; start < ids.size(); start += CatalogDependencyReader.MAX_IDS_PER_QUERY) {
			List<String> idsInQuery = ids.subList(start,
					Math.min(ids.size(), start + CatalogDependencyReader.MAX_IDS_PER_QUERY));
			try (IRawSelectWrapper wrapper = areProjects
					? SecurityProjectUtils.getProjectMetadataWrapper(idsInQuery, metadataKeys, true)
					: SecurityEngineUtils.getEngineMetadataWrapper(idsInQuery, metadataKeys, true)) {
				while (wrapper.hasNext()) {
					Object[] values = wrapper.next().getValues();
					if (values[0] == null || values[2] == null) {
						continue;
					}
					if (TAG.equals(values[1])) {
						tagsById.computeIfAbsent(values[0].toString(), key -> new ArrayList<>())
								.add(values[2].toString());
					} else {
						descriptionById.putIfAbsent(values[0].toString(), values[2].toString());
					}
				}
			} catch (Exception e) {
				classLogger.warn("Could not read the descriptions and tags of {} {}", idsInQuery.size(),
						areProjects ? "projects" : "engines", e);
			}
		}
	}
}
