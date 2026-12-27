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

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.auth.access.UserAccess;
import prerna.auth.utils.CatalogDependencyReach.LinkAccess;
import prerna.auth.utils.CatalogDependencyReach.ReachedLink;
import prerna.auth.utils.CatalogDependencyReach.Start;
import prerna.auth.utils.CatalogDependencyReader.CatalogItem;
import prerna.auth.utils.CatalogDependencyReader.DependencyLink;
import prerna.auth.utils.CatalogDependencyReader.DescriptionsAndTags;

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
 * Every edge carries what it means for the user
 * ({@link CatalogDependencyReach}), from the paths that start at the root and
 * at each catalog item shown that uses it, when the user can use them: whether
 * they can use the dependency themselves, reach it through delegated
 * permissions on every path, or reach it on a path that nothing covers.
 * </p>
 *
 * <p>
 * The links come from the ones {@link CatalogDependencyLinks} keeps, and the
 * catalog items, their descriptions and the user's permissions are read in a
 * fixed number of queries, whatever the size of the graph.
 * </p>
 */
public final class UserCatalogDependencyGraph {

	/** The id of the node that stands for every dependent the user cannot view */
	public static final String HIDDEN_DEPENDENTS_ID = "hidden-dependents";
	/** The role of an edge from that node to a node one of them uses */
	public static final String HIDDEN_ROLE = "HIDDEN";

	/** Which side of the graph a node is on. */
	private enum Side {
		/** The catalog item the graph is around */
		ROOT,
		/** What the root uses, directly or through what it uses */
		DEPENDENCIES,
		/** What uses the root, directly or through what uses it */
		DEPENDENTS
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
	 * Reads the graph around a catalog item the user can view, or a discoverable
	 * one.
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
	 *         each node one of them uses. Each edge's {@code access} is
	 *         {@code OWN}, {@code DELEGATED} or {@code GAP} ({@link LinkAccess}),
	 *         or null when no path of the user's reaches it
	 * @throws IllegalStateException when the graph cannot be read
	 */
	public static Map<String, Object> read(User user, String catalogId, String catalogType,
			CatalogDependencyDirection direction, Integer depth) {
		UserCatalogPermissions permissions = UserCatalogPermissions.readAllFor(user);
		Map<String, PlacedNode> placedNodeById = new LinkedHashMap<>();
		placedNodeById.put(catalogId, new PlacedNode(Side.ROOT, 0, catalogType));
		Map<String, DependencyLink> linkByEdgeId = new LinkedHashMap<>();
		Map<String, String> edgeTargetByEdgeId = new HashMap<>();
		Set<String> hiddenDependentIds = new LinkedHashSet<>();
		Set<String> idsUsedByHiddenDependents = new LinkedHashSet<>();
		int nearestHiddenDepth = 0;

		// Down from the root: each dependency is placed at the depth it is first
		// reached, and what it uses is read only when the user can use it
		if (direction != CatalogDependencyDirection.DEPENDENTS) {
			CatalogDependencyReader.walkDependenciesOf(catalogId, depth, (link, linkDepth) -> {
				placedNodeById.putIfAbsent(link.dependencyId(),
						new PlacedNode(Side.DEPENDENCIES, linkDepth, link.dependencyType()));
				linkByEdgeId.putIfAbsent(edgeId(link, link.dependencyId()), link);
				return permissions.canUse(link.dependencyId(), link.dependencyType());
			});
		}

		// Up from the root, a level at a time, as far as depth allows
		if (direction != CatalogDependencyDirection.DEPENDENCIES) {
			Set<String> reachedIds = new HashSet<>(Set.of(catalogId));
			Set<String> shownIds = new HashSet<>(Set.of(catalogId));
			List<String> currentLevelIds = List.of(catalogId);
			for (int level = 0; !currentLevelIds.isEmpty() && (depth == null || level < depth); level++) {
				List<String> nextLevelIds = new ArrayList<>();
				for (DependencyLink link : CatalogDependencyReader.readDependentsOf(currentLevelIds)) {
					String dependentId = link.catalogId();
					boolean isDependencyShown = shownIds.contains(link.dependencyId());
					// The root, met again through a cycle, or a dependent the user can use, is
					// shown. Its edge ends at the item it uses, or at the node for the hidden
					// dependents when that item is one of them
					if (dependentId.equals(catalogId) || permissions.canUse(dependentId, link.catalogType())) {
						placedNodeById.putIfAbsent(dependentId,
								new PlacedNode(Side.DEPENDENTS, level + 1, link.catalogType()));
						shownIds.add(dependentId);
						String edgeTargetId = isDependencyShown ? link.dependencyId() : HIDDEN_DEPENDENTS_ID;
						String edgeId = edgeId(link, edgeTargetId);
						linkByEdgeId.putIfAbsent(edgeId, link);
						edgeTargetByEdgeId.put(edgeId, edgeTargetId);
					} else {
						// A dependent the user cannot use is counted, not shown. The node for the
						// hidden dependents gets an edge to the item it uses, when that one is shown
						if (hiddenDependentIds.isEmpty()) {
							nearestHiddenDepth = level + 1;
						}
						hiddenDependentIds.add(dependentId);
						if (isDependencyShown) {
							idsUsedByHiddenDependents.add(link.dependencyId());
						}
					}
					// What uses a dependent is read next, hidden or not, once for each dependent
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
		List<Map<String, Object>> edges = buildEdges(permissions, linkByEdgeId, edgeTargetByEdgeId,
				accessByEdgeId(permissions, placedNodeById));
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
		Map<String, String> typeByVisibleId = new LinkedHashMap<>();
		placedNodeById.forEach((id, placed) -> {
			accessById.put(id, permissions.accessTo(id, placed.catalogType()));
			// The root is never private: the user can view it or it is discoverable, or
			// the graph is not read
			if (placed.side() == Side.ROOT
					|| !permissions.isPrivate(id, placed.catalogType(), catalogItemById.get(id))) {
				typeByVisibleId.put(id, placed.catalogType());
			}
		});
		DescriptionsAndTags descriptionsAndTags = CatalogDependencyReader.readDescriptionsAndTags(typeByVisibleId);
		Map<String, Integer> requestedLevelById = new HashMap<>(
				OwnAccessRequests.requestedLevelByTargetId(OwnAccessRequests.ENGINE, user));
		requestedLevelById.putAll(OwnAccessRequests.requestedLevelByTargetId(OwnAccessRequests.PROJECT, user));

		List<Map<String, Object>> nodes = new ArrayList<>();
		placedNodeById.forEach((id, placed) -> {
			CatalogItem catalogItem = catalogItemById.get(id);
			Map<String, Object> node = new LinkedHashMap<>();
			node.put("id", id);
			node.put("kind", CatalogTypes.kindOfStoredType(placed.catalogType()).name());
			node.put("type",
					catalogItem == null ? CatalogTypes.normalizeIfKnown(placed.catalogType()) : catalogItem.type());
			node.put("side", placed.side().name());
			node.put("depth", placed.depth());
			boolean isPrivate = !typeByVisibleId.containsKey(id);
			node.put("isPrivate", isPrivate);
			if (!isPrivate) {
				node.put("name", catalogItem == null ? id : catalogItem.name());
				node.put("subtype", catalogItem == null ? null : catalogItem.subtype());
				node.put("description", descriptionsAndTags.descriptionById().get(id));
				node.put("tags", descriptionsAndTags.tagsById().getOrDefault(id, List.of()));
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
			node.put("side", Side.DEPENDENTS.name());
			node.put("depth", nearestHiddenDepth);
			node.put("hiddenCount", hiddenCount);
			nodes.add(node);
		}
		return nodes;
	}

	/**
	 * What each link means for the user, from the paths that start at the root and
	 * at each catalog item shown that uses it, those the user can use themselves.
	 *
	 * @param permissions    the user's permissions
	 * @param placedNodeById where each catalog item sits, by id
	 * @return each reached link's access, by {@link DependencyLink#edgeId()}
	 */
	private static Map<String, LinkAccess> accessByEdgeId(UserCatalogPermissions permissions,
			Map<String, PlacedNode> placedNodeById) {
		List<Start> starts = new ArrayList<>();
		// The paths start at the root and at the items shown that use it, those the
		// user can use. What the root uses is not a start: it is reached from the root,
		// so every path counted goes through the root or something that uses it
		placedNodeById.forEach((id, placed) -> {
			if (placed.side() != Side.DEPENDENCIES && permissions.canUse(id, placed.catalogType())) {
				starts.add(Start.of(id, placed.catalogType()));
			}
		});
		Map<String, LinkAccess> accessByEdgeId = new HashMap<>();
		for (ReachedLink reached : CatalogDependencyReach.walk(permissions, starts).links()) {
			accessByEdgeId.put(reached.link().edgeId(), reached.access());
		}
		return accessByEdgeId;
	}

	/**
	 * Builds the edges: each link with why it exists, what it means for the user,
	 * and whether the dependency gives the catalog item that depends on it a
	 * delegated permission. The level of that permission is sent only to the
	 * editors and owners of the catalog item that depends on it, who can read it
	 * there already.
	 *
	 * @param permissions        the user's permissions
	 * @param linkByEdgeId       the links to send, by edge id
	 * @param edgeTargetByEdgeId for a link up from the root, the node its edge ends
	 *                           at: its dependency, or the node that stands for the
	 *                           hidden dependents
	 * @param accessByEdgeId     what each link reached means for the user, by
	 *                           {@link DependencyLink#edgeId()}
	 * @return the edges
	 */
	private static List<Map<String, Object>> buildEdges(UserCatalogPermissions permissions,
			Map<String, DependencyLink> linkByEdgeId, Map<String, String> edgeTargetByEdgeId,
			Map<String, LinkAccess> accessByEdgeId) {
		List<Map<String, Object>> edges = new ArrayList<>();
		linkByEdgeId.forEach((edgeId, link) -> {
			// An edge from the walk down ends at its dependency
			String edgeTargetId = edgeTargetByEdgeId.getOrDefault(edgeId, link.dependencyId());
			AccessPermissionEnum delegatedPermission = HIDDEN_DEPENDENTS_ID.equals(edgeTargetId) ? null
					: SecurityCatalogDependencyUtils.getDelegatedPermissionForLink(link.catalogId(), link.catalogType(),
							link.dependencyId(), link.dependencyType(), link.role());
			UserAccess accessToCatalogItem = permissions.accessTo(link.catalogId(), link.catalogType());
			boolean canEditCatalogItem = accessToCatalogItem != null
					&& AccessPermissionEnum.canEdit(accessToCatalogItem.level().getId());
			Map<String, Object> edge = buildEdge(edgeId, link.catalogId(), edgeTargetId, link.role().name(),
					link.isAutomatic(), link.name(), link.description());
			edge.put("isDelegated", delegatedPermission != null);
			edge.put("delegatedPermission",
					delegatedPermission != null && canEditCatalogItem ? delegatedPermission.getId() : null);
			// An edge to the node that stands for the dependents the user cannot view
			// says nothing of how they get through it; any other edge no path reaches has
			// no access either
			LinkAccess access = HIDDEN_DEPENDENTS_ID.equals(edgeTargetId) ? null : accessByEdgeId.get(link.edgeId());
			edge.put("access", access == null ? null : access.name());
			edges.add(edge);
		});
		return edges;
	}

	/**
	 * Builds an edge with no delegated permission, that no path of the user's
	 * reaches.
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
		edge.put("access", null);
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
}
