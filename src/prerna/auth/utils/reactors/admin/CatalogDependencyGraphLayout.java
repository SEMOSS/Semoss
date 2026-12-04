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

import java.awt.geom.Rectangle2D;
import java.nio.charset.StandardCharsets;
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
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

import org.graphstream.algorithm.ConnectedComponents;
import org.graphstream.algorithm.ConnectedComponents.ConnectedComponent;
import org.graphstream.algorithm.TarjanStronglyConnectedComponents;
import org.graphstream.algorithm.Toolkit;
import org.graphstream.graph.Graph;
import org.graphstream.graph.Node;
import org.graphstream.graph.implementations.MultiGraph;
import org.graphstream.ui.layout.Layout;
import org.graphstream.ui.layout.springbox.implementations.SpringBox;

import prerna.util.layout.ForceLayouts;
import prerna.util.layout.Rectangles;

/**
 * Lays out the catalog dependency graph for the admin dependency map: a
 * position in pixels for every engine and project, which weakly connected
 * component each belongs to, and which links are part of a cycle. Pure: it
 * reads no database, and the same nodes and links always give the same result,
 * whatever order they come in, as long as the force layout settles within its
 * step and time limits.
 *
 * <p>
 * Each component of two or more nodes is laid out on its own with a seeded
 * SpringBox, scaled to pixels and separated so no two boxes overlap. The
 * components are then shelf packed, largest first, to roughly a 16:9 area, and
 * the nodes without any link follow below as one block, grouped by type.
 * </p>
 */
final class CatalogDependencyGraphLayout {

	/** The width of a node's box, in pixels */
	static final double NODE_WIDTH = 240;
	/** The height of a node's box, in pixels */
	static final double NODE_HEIGHT = 64;
	/** The space kept between the boxes of one component */
	static final double NODE_GAP = 40;
	/** The space kept between two components, and before the isolated block */
	private static final double COMPONENT_GAP = 200;
	/** Pixels per SpringBox unit across */
	private static final double SCALE_X = 320;
	/** Pixels per SpringBox unit down */
	private static final double SCALE_Y = 160;
	/** The width to height ratio the packing aims for */
	private static final double ASPECT = 16.0 / 9.0;
	/**
	 * Above this many nodes a component is snapped to a grid rather than separated
	 * with {@link Rectangles}, which compares every pair
	 */
	private static final int DEFAULT_GRID_THRESHOLD = 2_500;

	private static final double CELL_WIDTH = NODE_WIDTH + NODE_GAP;
	private static final double CELL_HEIGHT = NODE_HEIGHT + NODE_GAP;

	/**
	 * A node to place: its id, its type to group isolated nodes by, and its name
	 */
	record LayoutNode(String id, String type, String name) {
	}

	/** A link from the item that depends (source) to what it depends on (target) */
	record LayoutEdge(String id, String source, String target) {
	}

	/** A node's top left corner, in pixels */
	record Position(double x, double y) {
	}

	/**
	 * The laid out graph.
	 *
	 * @param positions      each node's top left corner, by id
	 * @param components     each node's component, by id: 0 for the largest, in the
	 *                       order they are packed, and -1 for a node without any
	 *                       link
	 * @param inCycleEdges   the ids of the links that are part of a cycle, a link
	 *                       to itself included
	 * @param cycles         how many cycles there are: each set of two or more
	 *                       nodes that all reach each other, and each node that
	 *                       links to itself outside such a set
	 * @param componentCount how many components have at least one link
	 * @param isolatedCount  how many nodes have no link
	 * @param width          the width of the whole layout, in pixels
	 * @param height         the height of the whole layout, in pixels
	 */
	record Result(Map<String, Position> positions, Map<String, Integer> components, Set<String> inCycleEdges,
			int cycles, int componentCount, int isolatedCount, double width, double height) {

		/**
		 * Keeps the positions, components and links in cycles read only, in their
		 * order.
		 */
		Result {
			positions = Collections.unmodifiableMap(positions);
			components = Collections.unmodifiableMap(components);
			inCycleEdges = Collections.unmodifiableSet(inCycleEdges);
		}
	}

	/**
	 * The cycles of a graph.
	 *
	 * @param inCycleEdges the ids of the links that are part of a cycle
	 * @param count        how many cycles there are
	 */
	private record Cycles(Set<String> inCycleEdges, int count) {
	}

	/**
	 * Where the shelf packed components end.
	 *
	 * @param componentCount how many components were packed
	 * @param width          the right edge of the widest shelf
	 * @param bottom         the bottom of the last shelf
	 */
	private record Packing(int componentCount, double width, double bottom) {
	}

	private CatalogDependencyGraphLayout() {

	}

	/**
	 * Lays out a graph, snapping components above {@value #DEFAULT_GRID_THRESHOLD}
	 * nodes to a grid
	 *
	 * @param nodes the nodes; a repeated id is kept once
	 * @param edges the links; a repeated id is kept once, and one whose ends are
	 *              not both nodes is left out
	 * @return the layout
	 */
	static Result layout(Collection<LayoutNode> nodes, Collection<LayoutEdge> edges) {
		return layout(nodes, edges, DEFAULT_GRID_THRESHOLD);
	}

	/**
	 * Lays out a graph: finds its cycles and components, lays out each component,
	 * packs the components, places the nodes without a link below them, and moves
	 * the whole so its top left is at 0, 0.
	 *
	 * @param nodes         the nodes; a repeated id is kept once
	 * @param edges         the links; a repeated id is kept once, and one whose
	 *                      ends are not both nodes is left out
	 * @param gridThreshold above this many nodes a component is snapped to a grid
	 * @return the layout
	 */
	static Result layout(Collection<LayoutNode> nodes, Collection<LayoutEdge> edges, int gridThreshold) {
		TreeMap<String, LayoutNode> nodeById = sortedNodes(nodes);
		TreeMap<String, LayoutEdge> edgeById = sortedEdgesBetween(edges, nodeById.keySet());
		Set<String> linkedIds = linkedIds(edgeById.values());

		Graph graph = buildGraph(nodeById.keySet(), edgeById.values());
		Cycles cycles = findCycles(graph, nodeById.keySet(), edgeById.values());
		List<List<String>> components = linkedComponents(graph, linkedIds);
		graph.clear();

		List<Map<String, Position>> placedComponents = new ArrayList<>();
		for (List<String> ids : components) {
			placedComponents.add(layoutComponent(ids, edgeById.values(), gridThreshold));
		}
		Map<String, Position> positions = new LinkedHashMap<>();
		Map<String, Integer> componentOf = new LinkedHashMap<>();
		Packing packing = packComponents(placedComponents, positions, componentOf);
		List<LayoutNode> isolated = isolatedNodes(nodeById.values(), linkedIds);
		placeIsolated(isolated, packing, positions, componentOf);

		Map<String, Position> moved = normalize(positions);
		double[] size = extent(moved);
		return new Result(moved, componentOf, cycles.inCycleEdges(), cycles.count(), components.size(), isolated.size(),
				size[0], size[1]);
	}

	/**
	 * The nodes by id, sorted so the graph is built the same way whatever order
	 * they came in.
	 *
	 * @param nodes the nodes; a repeated id is kept once
	 * @return each node by its id
	 */
	private static TreeMap<String, LayoutNode> sortedNodes(Collection<LayoutNode> nodes) {
		TreeMap<String, LayoutNode> nodeById = new TreeMap<>();
		for (LayoutNode node : nodes) {
			nodeById.putIfAbsent(node.id(), node);
		}
		return nodeById;
	}

	/**
	 * The links whose ends are both nodes, by id, sorted so the graph is built the
	 * same way whatever order they came in.
	 *
	 * @param edges   the links; a repeated id is kept once
	 * @param nodeIds the ids of the nodes
	 * @return each link kept by its id
	 */
	private static TreeMap<String, LayoutEdge> sortedEdgesBetween(Collection<LayoutEdge> edges, Set<String> nodeIds) {
		TreeMap<String, LayoutEdge> edgeById = new TreeMap<>();
		for (LayoutEdge edge : edges) {
			if (nodeIds.contains(edge.source()) && nodeIds.contains(edge.target())) {
				edgeById.putIfAbsent(edge.id(), edge);
			}
		}
		return edgeById;
	}

	/**
	 * The ids of the nodes at either end of a link.
	 *
	 * @param edges the links
	 * @return the ids of the nodes that have a link
	 */
	private static Set<String> linkedIds(Collection<LayoutEdge> edges) {
		Set<String> linked = new HashSet<>();
		for (LayoutEdge edge : edges) {
			linked.add(edge.source());
			linked.add(edge.target());
		}
		return linked;
	}

	/**
	 * A directed graph of the nodes and links.
	 *
	 * @param nodeIds the ids of the nodes
	 * @param edges   the links, each between two of the nodes
	 * @return the graph; the caller clears it when done
	 */
	private static Graph buildGraph(Collection<String> nodeIds, Collection<LayoutEdge> edges) {
		Graph graph = new MultiGraph("catalog-dependencies");
		for (String id : nodeIds) {
			graph.addNode(id);
		}
		for (LayoutEdge edge : edges) {
			graph.addEdge(edge.id(), edge.source(), edge.target(), true);
		}
		return graph;
	}

	/**
	 * Finds the links that are part of a cycle: a link from a node to itself, and a
	 * link inside a strongly connected component of two or more nodes (Tarjan's
	 * algorithm). Each such component is one cycle, and so is each node that links
	 * to itself outside one.
	 *
	 * @param graph   the graph of the nodes and links
	 * @param nodeIds the ids of the nodes
	 * @param edges   the links
	 * @return the links in a cycle and how many cycles there are
	 */
	private static Cycles findCycles(Graph graph, Collection<String> nodeIds, Collection<LayoutEdge> edges) {
		TarjanStronglyConnectedComponents tarjan = new TarjanStronglyConnectedComponents();
		tarjan.init(graph);
		tarjan.compute();
		Map<String, Object> sccOf = new HashMap<>();
		Map<Object, Integer> sccSize = new HashMap<>();
		for (String id : nodeIds) {
			Object scc = graph.getNode(id).getAttribute(tarjan.getSCCIndexAttribute());
			sccOf.put(id, scc);
			sccSize.merge(scc, 1, Integer::sum);
		}
		Set<String> inCycle = new LinkedHashSet<>();
		Set<Object> cyclicSccs = new HashSet<>();
		Set<String> selfLoopNodes = new HashSet<>();
		for (LayoutEdge edge : edges) {
			if (edge.source().equals(edge.target())) {
				inCycle.add(edge.id());
				selfLoopNodes.add(edge.source());
				continue;
			}
			Object scc = sccOf.get(edge.source());
			if (scc != null && scc.equals(sccOf.get(edge.target())) && sccSize.get(scc) > 1) {
				inCycle.add(edge.id());
				cyclicSccs.add(scc);
			}
		}
		int count = cyclicSccs.size();
		for (String id : selfLoopNodes) {
			if (sccSize.get(sccOf.get(id)) <= 1) {
				count++;
			}
		}
		return new Cycles(inCycle, count);
	}

	/**
	 * The weakly connected components of the nodes that have a link, by the links
	 * in either direction.
	 *
	 * @param graph     the graph of the nodes and links
	 * @param linkedIds the ids of the nodes that have a link
	 * @return each component's node ids, sorted; the largest component first, and
	 *         components of one size by their first id
	 */
	private static List<List<String>> linkedComponents(Graph graph, Set<String> linkedIds) {
		ConnectedComponents connected = new ConnectedComponents(graph);
		connected.compute();
		List<List<String>> components = new ArrayList<>();
		for (ConnectedComponent component : connected) {
			List<String> ids = new ArrayList<>();
			for (Node node : component.getNodeSet()) {
				ids.add(node.getId());
			}
			if (ids.size() == 1 && !linkedIds.contains(ids.get(0))) {
				continue;
			}
			Collections.sort(ids);
			components.add(ids);
		}
		connected.terminate();
		components.sort(Comparator.comparingInt((List<String> ids) -> -ids.size()).thenComparing(ids -> ids.get(0)));
		return components;
	}

	/**
	 * Lays out one component with a seeded SpringBox, scaled to pixels, and
	 * separates its boxes. SpringBox's y grows upwards and the page's downwards, so
	 * y is turned over.
	 *
	 * @param ids           the component's node ids, sorted
	 * @param allEdges      the links of the whole graph
	 * @param gridThreshold above this many nodes the component is snapped to a grid
	 * @return each node's top left corner, with the component's top left at 0, 0
	 */
	private static Map<String, Position> layoutComponent(List<String> ids, Collection<LayoutEdge> allEdges,
			int gridThreshold) {
		Map<String, Position> placed = new LinkedHashMap<>();
		if (ids.size() == 1) {
			placed.put(ids.get(0), new Position(0, 0));
			return placed;
		}
		Set<String> members = new HashSet<>(ids);
		Graph graph = new MultiGraph("component");
		Layout layout = new SpringBox(false, new Random(seedOf(ids)));
		graph.addSink(layout);
		layout.addAttributeSink(graph);
		for (String id : ids) {
			graph.addNode(id);
		}
		for (LayoutEdge edge : allEdges) {
			if (!edge.source().equals(edge.target()) && members.contains(edge.source())) {
				graph.addEdge(edge.id(), edge.source(), edge.target());
			}
		}
		ForceLayouts.settle(layout);

		Map<String, double[]> scaled = new LinkedHashMap<>();
		for (String id : ids) {
			double[] position = Toolkit.nodePosition(graph.getNode(id));
			scaled.put(id, new double[] { position[0] * SCALE_X, -position[1] * SCALE_Y });
		}
		graph.removeSink(layout);
		layout.removeAttributeSink(graph);
		graph.clear();

		if (ids.size() > gridThreshold) {
			placed.putAll(snapToGrid(scaled));
		} else {
			Map<String, Rectangle2D> rectangles = new LinkedHashMap<>();
			for (Map.Entry<String, double[]> entry : scaled.entrySet()) {
				rectangles.put(entry.getKey(),
						new Rectangle2D.Double(entry.getValue()[0], entry.getValue()[1], CELL_WIDTH, CELL_HEIGHT));
			}
			Map<String, Rectangle2D> fixed = new Rectangles().fix(rectangles);
			for (String id : ids) {
				Rectangle2D rectangle = fixed.get(id);
				placed.put(id, new Position(rectangle.getX(), rectangle.getY()));
			}
		}
		return normalize(placed);
	}

	/**
	 * Shelf packs the laid out components in order, largest first: left to right on
	 * a shelf, and a new shelf below when the next one would pass a width that
	 * makes the whole about 16:9.
	 *
	 * @param placedComponents each component's positions, from 0, 0
	 * @param positions        receives each node's top left corner
	 * @param componentOf      receives each node's component, its index in the list
	 * @return where the packed components end
	 */
	private static Packing packComponents(List<Map<String, Position>> placedComponents, Map<String, Position> positions,
			Map<String, Integer> componentOf) {
		double totalArea = 0;
		double widest = 0;
		List<double[]> sizes = new ArrayList<>();
		for (Map<String, Position> placed : placedComponents) {
			double[] size = extent(placed);
			sizes.add(size);
			totalArea += (size[0] + COMPONENT_GAP) * (size[1] + COMPONENT_GAP);
			widest = Math.max(widest, size[0]);
		}
		double targetWidth = Math.max(widest, Math.sqrt(totalArea * ASPECT));
		double x = 0;
		double y = 0;
		double shelfHeight = 0;
		double packedWidth = 0;
		for (int i = 0; i < placedComponents.size(); i++) {
			double[] size = sizes.get(i);
			if (x > 0 && x + size[0] > targetWidth) {
				y += shelfHeight + COMPONENT_GAP;
				x = 0;
				shelfHeight = 0;
			}
			for (Map.Entry<String, Position> entry : placedComponents.get(i).entrySet()) {
				positions.put(entry.getKey(), new Position(x + entry.getValue().x(), y + entry.getValue().y()));
				componentOf.put(entry.getKey(), i);
			}
			packedWidth = Math.max(packedWidth, x + size[0]);
			x += size[0] + COMPONENT_GAP;
			shelfHeight = Math.max(shelfHeight, size[1]);
		}
		return new Packing(placedComponents.size(), packedWidth, y + shelfHeight);
	}

	/**
	 * The nodes without a link, by type, then by name ignoring case, then by id.
	 *
	 * @param nodes     the nodes
	 * @param linkedIds the ids of the nodes that have a link
	 * @return the nodes without a link, in that order
	 */
	private static List<LayoutNode> isolatedNodes(Collection<LayoutNode> nodes, Set<String> linkedIds) {
		List<LayoutNode> isolated = new ArrayList<>();
		for (LayoutNode node : nodes) {
			if (!linkedIds.contains(node.id())) {
				isolated.add(node);
			}
		}
		isolated.sort(Comparator.comparing((LayoutNode node) -> Objects.toString(node.type(), ""))
				.thenComparing(node -> node.name() == null ? node.id() : node.name(), String.CASE_INSENSITIVE_ORDER)
				.thenComparing(LayoutNode::id));
		return isolated;
	}

	/**
	 * Places the nodes without a link as one block of rows, each type starting a
	 * row of its own. The block is below the packed components and as wide as they
	 * are, or, with no components, at the top left and about 16:9.
	 *
	 * @param isolated    the nodes without a link, in order
	 * @param packing     where the packed components end
	 * @param positions   receives each node's top left corner
	 * @param componentOf receives -1 for each node
	 */
	private static void placeIsolated(List<LayoutNode> isolated, Packing packing, Map<String, Position> positions,
			Map<String, Integer> componentOf) {
		if (isolated.isEmpty()) {
			return;
		}
		boolean belowComponents = packing.componentCount() > 0;
		double blockWidth = belowComponents ? Math.max(packing.width(), CELL_WIDTH)
				: Math.sqrt(isolated.size() * CELL_WIDTH * CELL_HEIGHT * ASPECT);
		int columns = Math.max(1, (int) Math.floor((blockWidth + NODE_GAP) / CELL_WIDTH));
		double top = belowComponents ? packing.bottom() + COMPONENT_GAP : 0;
		int row = 0;
		int column = 0;
		String type = null;
		boolean first = true;
		for (LayoutNode node : isolated) {
			String nodeType = Objects.toString(node.type(), "");
			if (!first && (column >= columns || !nodeType.equals(type))) {
				row++;
				column = 0;
			}
			first = false;
			type = nodeType;
			positions.put(node.id(), new Position(column * CELL_WIDTH, top + row * CELL_HEIGHT));
			componentOf.put(node.id(), -1);
			column++;
		}
	}

	/**
	 * Snaps each node to the nearest cell of a grid of node sized cells, moving one
	 * whose cell is taken to the nearest free one. Nodes are placed from the top
	 * left, so the result does not depend on the map's order.
	 *
	 * @param scaled each node's position in pixels, as x and y, by id
	 * @return each node's top left corner, by id
	 */
	static Map<String, Position> snapToGrid(Map<String, double[]> scaled) {
		List<Map.Entry<String, double[]>> order = new ArrayList<>(scaled.entrySet());
		order.sort(Comparator.comparingDouble((Map.Entry<String, double[]> entry) -> entry.getValue()[1])
				.thenComparingDouble(entry -> entry.getValue()[0]).thenComparing(Map.Entry::getKey));
		Set<Long> taken = new HashSet<>();
		Map<String, Position> placed = new LinkedHashMap<>();
		for (Map.Entry<String, double[]> entry : order) {
			double column = entry.getValue()[0] / CELL_WIDTH;
			double row = entry.getValue()[1] / CELL_HEIGHT;
			long baseColumn = Math.round(column);
			long baseRow = Math.round(row);
			long[] cell = null;
			if (taken.add(cellKey(baseRow, baseColumn))) {
				cell = new long[] { baseRow, baseColumn };
			}
			for (int ring = 1; cell == null; ring++) {
				double best = Double.POSITIVE_INFINITY;
				for (int dr = -ring; dr <= ring; dr++) {
					for (int dc = -ring; dc <= ring; dc++) {
						if (Math.max(Math.abs(dr), Math.abs(dc)) != ring) {
							continue;
						}
						long r = baseRow + dr;
						long c = baseColumn + dc;
						if (taken.contains(cellKey(r, c))) {
							continue;
						}
						double distance = (r - row) * (r - row) + (c - column) * (c - column);
						if (distance < best) {
							best = distance;
							cell = new long[] { r, c };
						}
					}
				}
				if (cell != null) {
					taken.add(cellKey(cell[0], cell[1]));
				}
			}
			placed.put(entry.getKey(), new Position(cell[1] * CELL_WIDTH, cell[0] * CELL_HEIGHT));
		}
		return placed;
	}

	private static long cellKey(long row, long column) {
		return (row << 32) ^ (column & 0xffffffffL);
	}

	/**
	 * Moves positions so the top left of them all is at 0, 0.
	 *
	 * @param placed each node's top left corner, by id
	 * @return the same nodes moved, in the same order
	 */
	private static Map<String, Position> normalize(Map<String, Position> placed) {
		double minX = Double.POSITIVE_INFINITY;
		double minY = Double.POSITIVE_INFINITY;
		for (Position position : placed.values()) {
			minX = Math.min(minX, position.x());
			minY = Math.min(minY, position.y());
		}
		Map<String, Position> normalized = new LinkedHashMap<>();
		for (Map.Entry<String, Position> entry : placed.entrySet()) {
			normalized.put(entry.getKey(), new Position(entry.getValue().x() - minX, entry.getValue().y() - minY));
		}
		return normalized;
	}

	/** The width and height of a set of boxes, from 0, 0 */
	private static double[] extent(Map<String, Position> placed) {
		double width = 0;
		double height = 0;
		for (Position position : placed.values()) {
			width = Math.max(width, position.x() + NODE_WIDTH);
			height = Math.max(height, position.y() + NODE_HEIGHT);
		}
		return new double[] { width, height };
	}

	/**
	 * A seed from a component's sorted ids (64 bit FNV-1a), the same on every run
	 */
	static long seedOf(List<String> sortedIds) {
		long hash = 0xcbf29ce484222325L;
		for (String id : sortedIds) {
			for (byte b : id.getBytes(StandardCharsets.UTF_8)) {
				hash ^= b & 0xff;
				hash *= 0x100000001b3L;
			}
			hash ^= '\n';
			hash *= 0x100000001b3L;
		}
		return hash;
	}

}
