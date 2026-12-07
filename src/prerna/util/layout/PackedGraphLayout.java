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
package prerna.util.layout;

import java.awt.geom.Rectangle2D;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

import org.graphstream.algorithm.Toolkit;
import org.graphstream.graph.Graph;
import org.graphstream.graph.implementations.MultiGraph;
import org.graphstream.ui.layout.Layout;
import org.graphstream.ui.layout.springbox.implementations.SpringBox;

/**
 * Lays out a diagram of boxes joined by links, such as the metamodel page's
 * tables or the catalog dependency map's engines and projects: a top left
 * corner in pixels for every box. Pure: the same boxes and links always give
 * the same layout, whatever order they come in, as long as each force layout
 * settles within its limits ({@link ForceLayouts}).
 *
 * <p>
 * Each connected component of two or more boxes is laid out on its own with a
 * seeded SpringBox, scaled to pixels and separated so no two boxes overlap. A
 * force layout takes more steps to settle the more boxes it moves, and each
 * step moves every box, so small components settle far sooner than one layout
 * of the whole diagram. The components are then shelf packed, largest first,
 * to roughly the {@link Spacing#aspect()} asked for. The boxes without any link
 * need no force layout: they follow below in columns, by group and then by
 * name.
 * </p>
 */
public final class PackedGraphLayout {

	/**
	 * A box to place.
	 *
	 * @param id     its id
	 * @param width  its width, in pixels
	 * @param height its height, in pixels
	 * @param group  the group it is placed with when it has no link, each group
	 *               starting below the one before; null for none
	 * @param name   what the boxes without a link are ordered by within their
	 *               group, ignoring case; null orders by the id
	 */
	public record Box(String id, double width, double height, String group, String name) {
	}

	/**
	 * A link between two boxes, by their ids. Its direction does not change the
	 * layout.
	 *
	 * @param id     its id
	 * @param source the id of the box at one end
	 * @param target the id of the box at the other end
	 */
	public record Link(String id, String source, String target) {
	}

	/** A box's top left corner, in pixels */
	public record Position(double x, double y) {
	}

	/**
	 * How far apart the layout places boxes.
	 *
	 * @param boxGap        the space kept between the boxes of one component, and
	 *                      between the boxes without a link
	 * @param componentGap  the space kept between two components, and above the
	 *                      boxes without a link
	 * @param scaleX        pixels per force layout unit across; linked boxes end
	 *                      up about one unit apart, so about one box and gap
	 * @param scaleY        pixels per force layout unit down
	 * @param aspect        the width to height ratio the packing aims for
	 * @param gridThreshold above this many boxes a component is snapped to a grid
	 *                      rather than separated with {@link Rectangles}, whose
	 *                      work grows with the square of the number of boxes
	 */
	public record Spacing(double boxGap, double componentGap, double scaleX, double scaleY, double aspect,
			int gridThreshold) {
	}

	/**
	 * The laid out diagram.
	 *
	 * @param positions      each box's top left corner, by id: the components'
	 *                       boxes in the order they are packed, then the boxes
	 *                       without a link
	 * @param components     each box's component, by id: 0 for the largest, in
	 *                       the order they are packed, and -1 for a box without
	 *                       any link
	 * @param componentCount how many components have at least one link
	 * @param isolatedCount  how many boxes have no link
	 * @param width          the width of the whole layout, in pixels
	 * @param height         the height of the whole layout, in pixels
	 */
	public record Result(Map<String, Position> positions, Map<String, Integer> components, int componentCount,
			int isolatedCount, double width, double height) {

		/**
		 * Keeps the positions and components read only, in their order.
		 */
		public Result {
			positions = Collections.unmodifiableMap(positions);
			components = Collections.unmodifiableMap(components);
		}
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

	private PackedGraphLayout() {
	}

	/**
	 * Lays out boxes and links: finds the components, lays out each one, packs
	 * them, places the boxes without a link below them, and moves the whole so its
	 * top left is at 0, 0.
	 *
	 * @param boxes   the boxes; a repeated id is kept once
	 * @param links   the links; a repeated id is kept once, and one whose ends are
	 *                not both boxes is left out
	 * @param spacing how far apart to place the boxes
	 * @return the layout
	 */
	public static Result layout(Collection<Box> boxes, Collection<Link> links, Spacing spacing) {
		// Boxes and links are sorted by id, so the same input in any order is laid
		// out the same way
		TreeMap<String, Box> boxById = new TreeMap<>();
		for (Box box : boxes) {
			boxById.putIfAbsent(box.id(), box);
		}
		TreeMap<String, Link> linkById = new TreeMap<>();
		for (Link link : links) {
			// A link to a box that is not given has nothing to place, so it is left out
			if (boxById.containsKey(link.source()) && boxById.containsKey(link.target())) {
				linkById.putIfAbsent(link.id(), link);
			}
		}

		List<List<String>> components = linkedComponents(linkById.values());
		List<Map<String, Position>> placedComponents = new ArrayList<>(components.size());
		Set<String> linkedIds = new HashSet<>();
		for (List<String> ids : components) {
			placedComponents.add(layoutComponent(ids, linkById.values(), boxById, spacing));
			linkedIds.addAll(ids);
		}
		Map<String, Position> positions = new LinkedHashMap<>();
		Map<String, Integer> componentOf = new LinkedHashMap<>();
		Packing packing = packComponents(placedComponents, boxById, spacing, positions, componentOf);
		List<Box> isolated = isolatedBoxes(boxById.values(), linkedIds);
		placeIsolated(isolated, packing, spacing, positions, componentOf);

		Map<String, Position> moved = normalize(positions);
		double[] size = extent(moved, boxById);
		return new Result(moved, componentOf, components.size(), isolated.size(), size[0], size[1]);
	}

	/**
	 * The connected components of the boxes that have a link, by the links in
	 * either direction. A box that links only to itself is a component of its own.
	 *
	 * @param links the links, each between two boxes
	 * @return each component's box ids, sorted; the largest component first, and
	 *         components of one size by their first id
	 */
	private static List<List<String>> linkedComponents(Collection<Link> links) {
		// Union find: each box points at another box of its component, and the box
		// that points at itself stands for the whole component
		Map<String, String> parentOf = new HashMap<>();
		for (Link link : links) {
			parentOf.putIfAbsent(link.source(), link.source());
			parentOf.putIfAbsent(link.target(), link.target());
			String sourceRoot = rootOf(parentOf, link.source());
			String targetRoot = rootOf(parentOf, link.target());
			if (!sourceRoot.equals(targetRoot)) {
				parentOf.put(sourceRoot, targetRoot);
			}
		}
		Map<String, List<String>> idsByRoot = new HashMap<>();
		for (String id : parentOf.keySet()) {
			idsByRoot.computeIfAbsent(rootOf(parentOf, id), root -> new ArrayList<>()).add(id);
		}
		List<List<String>> components = new ArrayList<>(idsByRoot.size());
		for (List<String> ids : idsByRoot.values()) {
			Collections.sort(ids);
			components.add(ids);
		}
		components.sort(Comparator.comparingInt((List<String> ids) -> -ids.size()).thenComparing(ids -> ids.get(0)));
		return components;
	}

	/**
	 * The box that stands for a box's component, pointing every box on the way at
	 * it so the next look up is shorter.
	 *
	 * @param parentOf the box each box points at, by id
	 * @param id       the box
	 * @return the id of the box that stands for its component
	 */
	private static String rootOf(Map<String, String> parentOf, String id) {
		String root = id;
		while (!parentOf.get(root).equals(root)) {
			root = parentOf.get(root);
		}
		String next = id;
		while (!next.equals(root)) {
			String up = parentOf.get(next);
			parentOf.put(next, root);
			next = up;
		}
		return root;
	}

	/**
	 * Lays out one component with a seeded SpringBox, scaled to pixels, and
	 * separates its boxes. Each box is centered on its point. SpringBox's y grows
	 * upwards and the page's downwards, so y is turned over.
	 *
	 * @param ids      the component's box ids, sorted
	 * @param allLinks the links of the whole diagram
	 * @param boxById  every box, by id
	 * @param spacing  how far apart to place the boxes
	 * @return each box's top left corner, with the component's top left at 0, 0
	 */
	private static Map<String, Position> layoutComponent(List<String> ids, Collection<Link> allLinks,
			Map<String, Box> boxById, Spacing spacing) {
		Map<String, Position> placed = new LinkedHashMap<>();
		// One box, such as one that links only to itself, needs no layout
		if (ids.size() == 1) {
			placed.put(ids.get(0), new Position(0, 0));
			return placed;
		}
		Set<String> members = new HashSet<>(ids);
		Graph graph = new MultiGraph("component");
		// Seeded from the ids, so the same component is laid out the same way every
		// time
		Layout layout = new SpringBox(false, new Random(seedOf(ids)));
		graph.addSink(layout);
		layout.addAttributeSink(graph);
		for (String id : ids) {
			graph.addNode(id);
		}
		for (Link link : allLinks) {
			// A link to itself does not move a box, and a link of another component
			// has both its ends outside this one
			if (!link.source().equals(link.target()) && members.contains(link.source())) {
				graph.addEdge(link.id(), link.source(), link.target());
			}
		}
		ForceLayouts.settle(layout);

		Map<String, double[]> centers = new LinkedHashMap<>();
		for (String id : ids) {
			double[] point = Toolkit.nodePosition(graph.getNode(id));
			centers.put(id, new double[] { point[0] * spacing.scaleX(), -point[1] * spacing.scaleY() });
		}
		graph.removeSink(layout);
		layout.removeAttributeSink(graph);
		graph.clear();

		if (ids.size() > spacing.gridThreshold()) {
			// Every cell fits the component's widest and tallest box
			double cellWidth = 0;
			double cellHeight = 0;
			for (String id : ids) {
				cellWidth = Math.max(cellWidth, boxById.get(id).width() + spacing.boxGap());
				cellHeight = Math.max(cellHeight, boxById.get(id).height() + spacing.boxGap());
			}
			placed.putAll(snapToGrid(centers, cellWidth, cellHeight));
		} else {
			Map<String, Rectangle2D> rectangles = new LinkedHashMap<>();
			for (Map.Entry<String, double[]> entry : centers.entrySet()) {
				Box box = boxById.get(entry.getKey());
				// Each rectangle takes the gap below and to the right of its box, so the
				// separated boxes keep it between them
				rectangles.put(entry.getKey(),
						new Rectangle2D.Double(entry.getValue()[0] - box.width() / 2,
								entry.getValue()[1] - box.height() / 2, box.width() + spacing.boxGap(),
								box.height() + spacing.boxGap()));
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
	 * makes the whole about the aspect asked for.
	 *
	 * @param placedComponents each component's positions, from 0, 0
	 * @param boxById          every box, by id
	 * @param spacing          how far apart to place the components
	 * @param positions        receives each box's top left corner
	 * @param componentOf      receives each box's component, its index in the list
	 * @return where the packed components end
	 */
	private static Packing packComponents(List<Map<String, Position>> placedComponents, Map<String, Box> boxById,
			Spacing spacing, Map<String, Position> positions, Map<String, Integer> componentOf) {
		double totalArea = 0;
		double widest = 0;
		List<double[]> sizes = new ArrayList<>(placedComponents.size());
		for (Map<String, Position> placed : placedComponents) {
			double[] size = extent(placed, boxById);
			sizes.add(size);
			totalArea += (size[0] + spacing.componentGap()) * (size[1] + spacing.componentGap());
			widest = Math.max(widest, size[0]);
		}
		double targetWidth = Math.max(widest, Math.sqrt(totalArea * spacing.aspect()));
		double x = 0;
		double y = 0;
		double shelfHeight = 0;
		double packedWidth = 0;
		for (int i = 0; i < placedComponents.size(); i++) {
			double[] size = sizes.get(i);
			// A component that would pass the width starts a new shelf, unless it is
			// the first on its shelf
			if (x > 0 && x + size[0] > targetWidth) {
				y += shelfHeight + spacing.componentGap();
				x = 0;
				shelfHeight = 0;
			}
			for (Map.Entry<String, Position> entry : placedComponents.get(i).entrySet()) {
				positions.put(entry.getKey(), new Position(x + entry.getValue().x(), y + entry.getValue().y()));
				componentOf.put(entry.getKey(), i);
			}
			packedWidth = Math.max(packedWidth, x + size[0]);
			x += size[0] + spacing.componentGap();
			shelfHeight = Math.max(shelfHeight, size[1]);
		}
		return new Packing(placedComponents.size(), packedWidth, y + shelfHeight);
	}

	/**
	 * The boxes without a link, by group, then by name ignoring case, then by id.
	 *
	 * @param boxes     the boxes
	 * @param linkedIds the ids of the boxes that have a link
	 * @return the boxes without a link, in that order
	 */
	private static List<Box> isolatedBoxes(Collection<Box> boxes, Set<String> linkedIds) {
		List<Box> isolated = new ArrayList<>();
		for (Box box : boxes) {
			if (!linkedIds.contains(box.id())) {
				isolated.add(box);
			}
		}
		isolated.sort(Comparator.comparing((Box box) -> Objects.toString(box.group(), ""))
				.thenComparing(box -> box.name() == null ? box.id() : box.name(), String.CASE_INSENSITIVE_ORDER)
				.thenComparing(Box::id));
		return isolated;
	}

	/**
	 * Places the boxes without a link as one block of columns, as wide as the
	 * widest of them. Each box goes at the top of the shortest column, the leftmost
	 * of equals, so boxes of one size fill rows left to right, and each group
	 * starts below every box of the group before. The block is below the packed
	 * components and as wide as they are, or, with no components, at the top left
	 * and about the aspect asked for.
	 *
	 * @param isolated    the boxes without a link, in order
	 * @param packing     where the packed components end
	 * @param spacing     how far apart to place the boxes
	 * @param positions   receives each box's top left corner
	 * @param componentOf receives -1 for each box
	 */
	private static void placeIsolated(List<Box> isolated, Packing packing, Spacing spacing,
			Map<String, Position> positions, Map<String, Integer> componentOf) {
		if (isolated.isEmpty()) {
			return;
		}
		double columnWidth = 0;
		for (Box box : isolated) {
			columnWidth = Math.max(columnWidth, box.width() + spacing.boxGap());
		}
		double area = 0;
		for (Box box : isolated) {
			area += columnWidth * (box.height() + spacing.boxGap());
		}
		boolean belowComponents = packing.componentCount() > 0;
		double blockWidth = belowComponents ? Math.max(packing.width(), columnWidth)
				: Math.sqrt(area * spacing.aspect());
		int columns = Math.max(1, (int) Math.floor((blockWidth + spacing.boxGap()) / columnWidth));
		double[] bottoms = new double[columns];
		Arrays.fill(bottoms, belowComponents ? packing.bottom() + spacing.componentGap() : 0);

		String group = null;
		for (Box box : isolated) {
			String boxGroup = Objects.toString(box.group(), "");
			// A new group starts below the lowest column of the group before
			if (group != null && !boxGroup.equals(group)) {
				Arrays.fill(bottoms, Arrays.stream(bottoms).max().orElse(0));
			}
			group = boxGroup;
			int column = 0;
			for (int c = 1; c < columns; c++) {
				if (bottoms[c] < bottoms[column]) {
					column = c;
				}
			}
			positions.put(box.id(), new Position(column * columnWidth, bottoms[column]));
			componentOf.put(box.id(), -1);
			bottoms[column] += box.height() + spacing.boxGap();
		}
	}

	/**
	 * Snaps each box to the nearest cell of a grid, moving one whose cell is taken
	 * to the nearest free one. Boxes are placed from the top left, so the result
	 * does not depend on the map's order.
	 *
	 * @param centers    each box's center in pixels, as x and y, by id
	 * @param cellWidth  the width of a cell, at least the widest box and its gap
	 * @param cellHeight the height of a cell, at least the tallest box and its gap
	 * @return each box's top left corner, the top left of its cell, by id
	 */
	static Map<String, Position> snapToGrid(Map<String, double[]> centers, double cellWidth, double cellHeight) {
		List<Map.Entry<String, double[]>> order = new ArrayList<>(centers.entrySet());
		order.sort(Comparator.comparingDouble((Map.Entry<String, double[]> entry) -> entry.getValue()[1])
				.thenComparingDouble(entry -> entry.getValue()[0]).thenComparing(Map.Entry::getKey));
		Set<Long> taken = new HashSet<>();
		Map<String, Position> placed = new LinkedHashMap<>();
		for (Map.Entry<String, double[]> entry : order) {
			double column = entry.getValue()[0] / cellWidth;
			double row = entry.getValue()[1] / cellHeight;
			long baseColumn = Math.round(column);
			long baseRow = Math.round(row);
			long[] cell = null;
			if (taken.add(cellKey(baseRow, baseColumn))) {
				cell = new long[] { baseRow, baseColumn };
			}
			// A taken cell sends the box out ring by ring to the nearest free cell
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
			placed.put(entry.getKey(), new Position(cell[1] * cellWidth, cell[0] * cellHeight));
		}
		return placed;
	}

	private static long cellKey(long row, long column) {
		return (row << 32) ^ (column & 0xffffffffL);
	}

	/**
	 * Moves positions so the top left of them all is at 0, 0.
	 *
	 * @param placed each box's top left corner, by id
	 * @return the same boxes moved, in the same order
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

	/**
	 * The width and height of a set of placed boxes, from 0, 0.
	 *
	 * @param placed  each box's top left corner, by id
	 * @param boxById every box, by id
	 * @return the width and the height
	 */
	private static double[] extent(Map<String, Position> placed, Map<String, Box> boxById) {
		double width = 0;
		double height = 0;
		for (Map.Entry<String, Position> entry : placed.entrySet()) {
			Box box = boxById.get(entry.getKey());
			width = Math.max(width, entry.getValue().x() + box.width());
			height = Math.max(height, entry.getValue().y() + box.height());
		}
		return new double[] { width, height };
	}

	/**
	 * A seed from a component's sorted ids (64 bit FNV-1a), the same on every run.
	 *
	 * @param sortedIds the component's box ids, sorted
	 * @return the seed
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
