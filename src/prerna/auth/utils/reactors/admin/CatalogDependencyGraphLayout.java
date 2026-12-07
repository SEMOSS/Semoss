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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.graphstream.algorithm.TarjanStronglyConnectedComponents;
import org.graphstream.graph.Graph;
import org.graphstream.graph.implementations.MultiGraph;

import prerna.util.layout.PackedGraphLayout;
import prerna.util.layout.PackedGraphLayout.Box;
import prerna.util.layout.PackedGraphLayout.Link;
import prerna.util.layout.PackedGraphLayout.Position;
import prerna.util.layout.PackedGraphLayout.Spacing;

/**
 * Lays out the catalog dependency graph for the admin dependency map: a
 * position in pixels for every engine and project, which weakly connected
 * component each belongs to, and which links are part of a cycle. Pure: it
 * reads no database, and the same nodes and links always give the same result,
 * whatever order they come in, as long as the force layout settles within its
 * step and time limits.
 *
 * <p>
 * Every node is a box of one size, laid out by {@link PackedGraphLayout}: each
 * component of two or more nodes on its own, the components packed to roughly
 * a 16:9 area, and the nodes without any link below them as one block, grouped
 * by type.
 * </p>
 */
final class CatalogDependencyGraphLayout {

	/** The width of a node's box, in pixels */
	static final double NODE_WIDTH = 240;
	/** The height of a node's box, in pixels */
	static final double NODE_HEIGHT = 64;
	/** The space kept between the boxes of one component */
	private static final double NODE_GAP = 40;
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
	 * with {@link prerna.util.layout.Rectangles}, which compares every pair
	 */
	private static final int GRID_THRESHOLD = 2_500;
	private static final Spacing SPACING = new Spacing(NODE_GAP, COMPONENT_GAP, SCALE_X, SCALE_Y, ASPECT,
			GRID_THRESHOLD);

	/**
	 * A node to place: its id, its type to group isolated nodes by, and its name
	 */
	record LayoutNode(String id, String type, String name) {
	}

	/** A link from the item that depends (source) to what it depends on (target) */
	record LayoutEdge(String id, String source, String target) {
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

	private CatalogDependencyGraphLayout() {

	}

	/**
	 * Lays out a graph: finds its cycles, then places every node as a box of
	 * {@value #NODE_WIDTH} by {@value #NODE_HEIGHT} pixels, the nodes without a
	 * link grouped by type and ordered by name.
	 *
	 * @param nodes the nodes; a repeated id is kept once
	 * @param edges the links; a repeated id is kept once, and one whose ends are
	 *              not both nodes is left out
	 * @return the layout
	 */
	static Result layout(Collection<LayoutNode> nodes, Collection<LayoutEdge> edges) {
		TreeMap<String, LayoutNode> nodeById = sortedNodes(nodes);
		TreeMap<String, LayoutEdge> edgeById = sortedEdgesBetween(edges, nodeById.keySet());
		Cycles cycles = findCycles(nodeById.keySet(), edgeById.values());

		List<Box> boxes = new ArrayList<>(nodeById.size());
		for (LayoutNode node : nodeById.values()) {
			boxes.add(new Box(node.id(), NODE_WIDTH, NODE_HEIGHT, node.type(), node.name()));
		}
		List<Link> links = new ArrayList<>(edgeById.size());
		for (LayoutEdge edge : edgeById.values()) {
			links.add(new Link(edge.id(), edge.source(), edge.target()));
		}
		PackedGraphLayout.Result layout = PackedGraphLayout.layout(boxes, links, SPACING);
		return new Result(layout.positions(), layout.components(), cycles.inCycleEdges(), cycles.count(),
				layout.componentCount(), layout.isolatedCount(), layout.width(), layout.height());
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
	 * Finds the links that are part of a cycle: a link from a node to itself, and a
	 * link inside a strongly connected component of two or more nodes (Tarjan's
	 * algorithm). Each such component is one cycle, and so is each node that links
	 * to itself outside one.
	 *
	 * @param nodeIds the ids of the nodes
	 * @param edges   the links, each between two of the nodes
	 * @return the links in a cycle and how many cycles there are
	 */
	private static Cycles findCycles(Collection<String> nodeIds, Collection<LayoutEdge> edges) {
		// A MultiGraph accepts more than one link between the same two nodes,
		// which happens when one item depends on another in more than one role
		Graph graph = new MultiGraph("catalog-dependencies");
		for (String id : nodeIds) {
			graph.addNode(id);
		}
		for (LayoutEdge edge : edges) {
			graph.addEdge(edge.id(), edge.source(), edge.target(), true);
		}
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
		graph.clear();

		Set<String> inCycle = new LinkedHashSet<>();
		Set<Object> cyclicSccs = new HashSet<>();
		Set<String> selfLoopNodes = new HashSet<>();
		for (LayoutEdge edge : edges) {
			// A link to itself is a cycle on its own
			if (edge.source().equals(edge.target())) {
				inCycle.add(edge.id());
				selfLoopNodes.add(edge.source());
				continue;
			}
			// A link between two nodes of one strongly connected component of two or
			// more nodes is on a cycle through them
			Object scc = sccOf.get(edge.source());
			if (scc != null && scc.equals(sccOf.get(edge.target())) && sccSize.get(scc) > 1) {
				inCycle.add(edge.id());
				cyclicSccs.add(scc);
			}
		}
		int count = cyclicSccs.size();
		// A node that links to itself counts as a cycle of its own only outside a
		// larger one
		for (String id : selfLoopNodes) {
			if (sccSize.get(sccOf.get(id)) <= 1) {
				count++;
			}
		}
		return new Cycles(inCycle, count);
	}
}
