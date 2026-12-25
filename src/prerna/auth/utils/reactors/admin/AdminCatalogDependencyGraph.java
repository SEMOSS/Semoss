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
package prerna.auth.utils.reactors.admin;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.utils.CatalogDependencyDirection;
import prerna.auth.utils.CatalogDependencyReader;
import prerna.auth.utils.CatalogDependencyReader.CatalogItem;
import prerna.auth.utils.CatalogDependencyReader.DependencyLink;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityCatalogDependencyUtils;
import prerna.auth.utils.reactors.admin.CatalogDependencyGraphLayout.LayoutEdge;
import prerna.auth.utils.reactors.admin.CatalogDependencyGraphLayout.LayoutNode;
import prerna.util.layout.PackedGraphLayout.Position;

/**
 * The catalog dependency graph of the whole platform, for an admin: every
 * catalog item (an engine or a project) with every link between them, laid out
 * for the dependency map. With a catalog item to start from, only what that one
 * reaches in a direction, up to a depth.
 *
 * <p>
 * A catalog item a link names that is in neither ENGINE nor PROJECT, such as
 * one that was deleted, is a node too, marked as missing, with the type the
 * link stored for it.
 * </p>
 *
 * <p>
 * The security database is read in a fixed number of queries, whatever the size
 * of the graph: every engine and every project
 * ({@link CatalogDependencyReader}), and the descriptions of the catalog items
 * shown. The links come from the ones {@code CatalogDependencyLinks} keeps, and
 * the permission a link's dependency gives the catalog item that has it from
 * the permissions the engine access check keeps, so neither adds a query. A
 * layout is kept for the nodes and links it placed ({@link #LAYOUTS}), so the
 * same graph is laid out once.
 * </p>
 */
public final class AdminCatalogDependencyGraph {

	/** How many layouts {@link #LAYOUTS} keeps */
	private static final int LAYOUTS_KEPT = 16;
	/** The order the nodes of a {@link LayoutInput} are kept in */
	private static final Comparator<LayoutNode> NODE_ORDER = Comparator.comparing(LayoutNode::id);
	/** The order the links of a {@link LayoutInput} are kept in */
	private static final Comparator<LayoutEdge> EDGE_ORDER = Comparator.comparing(LayoutEdge::id);
	/**
	 * The last layouts made, by the nodes and links they placed. A layout depends
	 * on nothing else ({@link CatalogDependencyGraphLayout}), so a kept one is
	 * right for as long as it is kept, and a rename, a new link or a deleted item
	 * makes a new input that is laid out again. Past {@value #LAYOUTS_KEPT}, the
	 * ones least likely to be asked for again go first.
	 */
	private static final Cache<LayoutInput, CatalogDependencyGraphLayout.Result> LAYOUTS = Caffeine.newBuilder()
			.maximumSize(LAYOUTS_KEPT).build();

	/**
	 * What a layout places, each in order of id, so the same graph read in any
	 * order is the same input.
	 *
	 * @param nodes the nodes
	 * @param edges the links
	 */
	private record LayoutInput(List<LayoutNode> nodes, List<LayoutEdge> edges) {

		/**
		 * The input for a set of nodes and links.
		 *
		 * @param nodes the nodes
		 * @param edges the links
		 * @return the input, each in order of id
		 */
		private static LayoutInput of(Collection<LayoutNode> nodes, Collection<LayoutEdge> edges) {
			return new LayoutInput(nodes.stream().sorted(NODE_ORDER).toList(),
					edges.stream().sorted(EDGE_ORDER).toList());
		}
	}

	/**
	 * A catalog item shown on the graph.
	 *
	 * @param id          its id
	 * @param kind        whether it is an engine or a project
	 * @param type        its engine type or project type
	 * @param name        its name, or its id when it is missing
	 * @param catalogItem its row of ENGINE or PROJECT; null when it is missing
	 */
	private record ShownNode(String id, CatalogTypes.Kind kind, String type, String name, CatalogItem catalogItem) {
	}

	private AdminCatalogDependencyGraph() {

	}

	/**
	 * Reads the graph and lays it out.
	 *
	 * @param catalogId the engine or project to start from, or null for the whole
	 *                  platform
	 * @param direction which way to follow its links
	 * @param depth     how many links to follow at most; null for no limit
	 * @return {@code nodes}, {@code edges}, {@code stats}, {@code bounds} and
	 *         {@code nodeSize}. A node has its id, kind, type, subtype, name,
	 *         description, discoverable, global, createdBy with createdByType (the
	 *         user who made it and their login type), dateCreated, missing, its top
	 *         left x and y in pixels, its component, and its dependencyCount and
	 *         dependentCount across the whole platform. An edge has its id, source
	 *         (the catalog item that depends), target (what it depends on), role,
	 *         isAutomatic, name, description, dateAdded, addedBy with addedByType
	 *         (the user who added it and their login type), inCycle and
	 *         delegatedPermission, the level its dependency gives the catalog item
	 *         now
	 * @throws IllegalArgumentException when no engine or project has the id to
	 *                                  start from
	 * @throws IllegalStateException    when the graph cannot be read
	 */
	public static Map<String, Object> read(String catalogId, CatalogDependencyDirection direction, Integer depth) {
		Map<String, CatalogItem> catalogItemById = CatalogDependencyReader.readAllCatalogItems();
		// Every link by its edge id, in order of id, so the same link is drawn once
		Map<String, DependencyLink> linkByEdgeId = new TreeMap<>();
		for (DependencyLink link : CatalogDependencyReader.readAllLinks()) {
			linkByEdgeId.putIfAbsent(link.edgeId(), link);
		}
		List<LayoutEdge> allEdges = new ArrayList<>(linkByEdgeId.size());
		Map<String, Set<String>> dependencyIdsByCatalogId = new HashMap<>();
		Map<String, Set<String>> dependentIdsByDependencyId = new HashMap<>();
		Map<String, String> linkedTypeById = new HashMap<>();
		// Each link as an edge to lay out, what each catalog item uses and is used by,
		// for its counts, and the type each id was linked with, for an id that is no
		// longer an engine or a project
		linkByEdgeId.forEach((edgeId, link) -> {
			allEdges.add(new LayoutEdge(edgeId, link.catalogId(), link.dependencyId()));
			dependencyIdsByCatalogId.computeIfAbsent(link.catalogId(), id -> new HashSet<>()).add(link.dependencyId());
			dependentIdsByDependencyId.computeIfAbsent(link.dependencyId(), id -> new HashSet<>())
					.add(link.catalogId());
			linkedTypeById.putIfAbsent(link.dependencyId(), link.dependencyType());
			linkedTypeById.putIfAbsent(link.catalogId(), link.catalogType());
		});

		Set<String> shownIds;
		List<LayoutEdge> shownEdges;
		// The whole platform: every engine and project, and every id a link names
		if (catalogId == null) {
			shownIds = new TreeSet<>(catalogItemById.keySet());
			shownIds.addAll(linkedTypeById.keySet());
			shownEdges = allEdges;
		} else {
			// The id must be an engine, a project, or an id a link names
			if (!catalogItemById.containsKey(catalogId) && !linkedTypeById.containsKey(catalogId)) {
				throw new IllegalArgumentException("No engine or project has the id " + catalogId);
			}
			// What one catalog item reaches in the direction asked, as deep as asked, and
			// the links among those items
			shownIds = new TreeSet<>(trace(allEdges, catalogId, direction, depth));
			shownEdges = edgesAmong(allEdges, shownIds);
		}

		List<ShownNode> shownNodes = new ArrayList<>(shownIds.size());
		List<LayoutNode> layoutNodes = new ArrayList<>(shownIds.size());
		Map<String, String> typeByDescribedId = new LinkedHashMap<>();
		// An id that is no longer an engine or a project is drawn by its id and the
		// type its links have, and only the others have a description to read
		for (String id : shownIds) {
			CatalogItem catalogItem = catalogItemById.get(id);
			String type = catalogItem == null ? CatalogTypes.normalizeIfKnown(linkedTypeById.get(id))
					: catalogItem.type();
			ShownNode shownNode = new ShownNode(id, CatalogTypes.kindOfStoredType(type), type,
					catalogItem == null ? id : catalogItem.name(), catalogItem);
			shownNodes.add(shownNode);
			layoutNodes.add(new LayoutNode(id, shownNode.kind().name() + ":" + shownNode.type(), shownNode.name()));
			if (catalogItem != null) {
				typeByDescribedId.put(id, type);
			}
		}
		// The same nodes and links always get the same layout, so one made for them
		// before is used again
		CatalogDependencyGraphLayout.Result layout = LAYOUTS.get(LayoutInput.of(layoutNodes, shownEdges),
				input -> CatalogDependencyGraphLayout.layout(input.nodes(), input.edges()));
		Map<String, String> descriptionById = CatalogDependencyReader.readDescriptions(typeByDescribedId);

		List<Map<String, Object>> nodes = new ArrayList<>(shownNodes.size());
		int missingCount = 0;
		for (ShownNode shownNode : shownNodes) {
			if (shownNode.catalogItem() == null) {
				missingCount++;
			}
			Map<String, Object> node = describeNode(shownNode, descriptionById.get(shownNode.id()));
			Position position = layout.positions().get(shownNode.id());
			node.put("x", position.x());
			node.put("y", position.y());
			node.put("component", layout.components().get(shownNode.id()));
			node.put("dependencyCount", dependencyIdsByCatalogId.getOrDefault(shownNode.id(), Set.of()).size());
			node.put("dependentCount", dependentIdsByDependencyId.getOrDefault(shownNode.id(), Set.of()).size());
			nodes.add(node);
		}

		List<Map<String, Object>> edges = new ArrayList<>(shownEdges.size());
		int automaticCount = 0;
		for (LayoutEdge shownEdge : shownEdges) {
			DependencyLink link = linkByEdgeId.get(shownEdge.id());
			if (link.isAutomatic()) {
				automaticCount++;
			}
			Map<String, Object> edge = describeEdge(shownEdge.id(), link);
			edge.put("inCycle", layout.inCycleEdges().contains(shownEdge.id()));
			// The level the dependency gives the catalog item that has it, from the
			// permissions the engine access check keeps
			AccessPermissionEnum delegatedPermission = SecurityCatalogDependencyUtils.getDelegatedPermissionForLink(
					link.catalogId(), link.catalogType(), link.dependencyId(), link.dependencyType(), link.role());
			edge.put("delegatedPermission", delegatedPermission == null ? null : delegatedPermission.getId());
			edges.add(edge);
		}

		Map<String, Object> stats = new LinkedHashMap<>();
		stats.put("nodes", nodes.size());
		stats.put("edges", edges.size());
		stats.put("automatic", automaticCount);
		stats.put("manual", edges.size() - automaticCount);
		stats.put("missing", missingCount);
		stats.put("isolated", layout.isolatedCount());
		stats.put("cycles", layout.cycles());
		stats.put("components", layout.componentCount());

		Map<String, Object> bounds = new LinkedHashMap<>();
		bounds.put("width", layout.width());
		bounds.put("height", layout.height());
		Map<String, Object> nodeSize = new LinkedHashMap<>();
		nodeSize.put("width", (int) CatalogDependencyGraphLayout.NODE_WIDTH);
		nodeSize.put("height", (int) CatalogDependencyGraphLayout.NODE_HEIGHT);

		Map<String, Object> graph = new LinkedHashMap<>();
		graph.put("nodes", nodes);
		graph.put("edges", edges);
		graph.put("stats", stats);
		graph.put("bounds", bounds);
		graph.put("nodeSize", nodeSize);
		return graph;
	}

	/**
	 * The nodes reached from a root by following the links: what it depends on,
	 * what depends on it, or both, each followed on its own so BOTH does not wander
	 * from a dependency up to its other dependents.
	 *
	 * @param edges     the links
	 * @param root      the node to start from, always in the result
	 * @param direction which way to follow the links
	 * @param depth     how many links to follow at most; null for no limit
	 * @return the root and the nodes reached, in the order they were reached
	 * @throws IllegalArgumentException when the depth is negative
	 */
	static Set<String> trace(Collection<LayoutEdge> edges, String root, CatalogDependencyDirection direction,
			Integer depth) {
		if (depth != null && depth < 0) {
			throw new IllegalArgumentException("The depth cannot be negative");
		}
		Map<String, List<String>> dependencies = new TreeMap<>();
		Map<String, List<String>> dependents = new TreeMap<>();
		for (LayoutEdge edge : edges) {
			dependencies.computeIfAbsent(edge.source(), key -> new ArrayList<>()).add(edge.target());
			dependents.computeIfAbsent(edge.target(), key -> new ArrayList<>()).add(edge.source());
		}
		Set<String> reached = new LinkedHashSet<>();
		reached.add(root);
		// DEPENDENCIES and BOTH follow what the root depends on, and DEPENDENTS
		// and BOTH follow what depends on it
		if (direction != CatalogDependencyDirection.DEPENDENTS) {
			reached.addAll(breadthFirst(dependencies, root, depth));
		}
		if (direction != CatalogDependencyDirection.DEPENDENCIES) {
			reached.addAll(breadthFirst(dependents, root, depth));
		}
		return reached;
	}

	/**
	 * The nodes reached from a root one way, nearest first, the neighbours of each
	 * node in id order.
	 *
	 * @param next  the nodes each node leads to, by id
	 * @param root  the node to start from
	 * @param depth how many links to follow at most; null for no limit
	 * @return the root and the nodes reached, in the order they were reached
	 */
	private static Set<String> breadthFirst(Map<String, List<String>> next, String root, Integer depth) {
		Map<String, Integer> distance = new LinkedHashMap<>();
		distance.put(root, 0);
		ArrayDeque<String> queue = new ArrayDeque<>();
		queue.add(root);
		while (!queue.isEmpty()) {
			String id = queue.poll();
			int at = distance.get(id);
			// A node at the depth limit is kept, but the links out of it are not
			// followed
			if (depth != null && at >= depth) {
				continue;
			}
			List<String> neighbours = new ArrayList<>(next.getOrDefault(id, List.of()));
			Collections.sort(neighbours);
			for (String neighbour : neighbours) {
				// Each node is queued once, at its shortest distance, so the walk ends
				// even when the links form a cycle
				if (!distance.containsKey(neighbour)) {
					distance.put(neighbour, at + 1);
					queue.add(neighbour);
				}
			}
		}
		return distance.keySet();
	}

	/**
	 * The links among a set of nodes.
	 *
	 * @param edges the links
	 * @param nodes the node ids to keep
	 * @return the links whose ends are both kept
	 */
	static List<LayoutEdge> edgesAmong(Collection<LayoutEdge> edges, Set<String> nodes) {
		List<LayoutEdge> among = new ArrayList<>();
		for (LayoutEdge edge : edges) {
			if (nodes.contains(edge.source()) && nodes.contains(edge.target())) {
				among.add(edge);
			}
		}
		return among;
	}

	/**
	 * Describes a catalog item shown on the graph: what it is and who made it.
	 *
	 * @param shownNode   the catalog item
	 * @param description its description, or null
	 * @return its id, kind, type, subtype, name, description, discoverable, global,
	 *         createdBy, createdByType, dateCreated and missing
	 */
	private static Map<String, Object> describeNode(ShownNode shownNode, String description) {
		CatalogItem catalogItem = shownNode.catalogItem();
		Map<String, Object> node = new LinkedHashMap<>();
		node.put("id", shownNode.id());
		node.put("kind", shownNode.kind().name());
		node.put("type", shownNode.type());
		node.put("subtype", catalogItem == null ? null : catalogItem.subtype());
		node.put("name", shownNode.name());
		node.put("description", description);
		node.put("discoverable", catalogItem != null && catalogItem.isDiscoverable());
		node.put("global", catalogItem != null && catalogItem.isPublic());
		node.put("createdBy", catalogItem == null ? null : catalogItem.createdByUserId());
		node.put("createdByType", catalogItem == null ? null : catalogItem.createdByUserType());
		node.put("dateCreated", catalogItem == null ? null : catalogItem.dateCreated());
		node.put("missing", catalogItem == null);
		return node;
	}

	/**
	 * Describes a link: the catalog item that depends, what it depends on, why, and
	 * who added it.
	 *
	 * @param edgeId the edge's id
	 * @param link   the link
	 * @return its id, source, target, role, isAutomatic, name, description,
	 *         dateAdded, addedBy and addedByType
	 */
	private static Map<String, Object> describeEdge(String edgeId, DependencyLink link) {
		Map<String, Object> edge = new LinkedHashMap<>();
		edge.put("id", edgeId);
		edge.put("source", link.catalogId());
		edge.put("target", link.dependencyId());
		edge.put("role", link.role().name());
		edge.put("isAutomatic", link.isAutomatic());
		edge.put("name", link.name());
		edge.put("description", link.description());
		edge.put("dateAdded", link.dateAdded());
		edge.put("addedBy", link.addedByUserId());
		edge.put("addedByType", link.addedByUserType());
		return edge;
	}
}
