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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import prerna.util.layout.PackedGraphLayout.Box;
import prerna.util.layout.PackedGraphLayout.Link;
import prerna.util.layout.PackedGraphLayout.Position;
import prerna.util.layout.PackedGraphLayout.Result;
import prerna.util.layout.PackedGraphLayout.Spacing;

/**
 * The shared diagram layout, with boxes of different sizes, without a database.
 */
class PackedGraphLayoutUnitTests {

	private static final double GAP = 40;
	private static final Spacing SPACING = new Spacing(GAP, 200, 320, 160, 16.0 / 9.0, 2_500);

	private static Box box(String id, double width, double height) {
		return new Box(id, width, height, null, id);
	}

	private static Link link(String source, String target) {
		return new Link(source + "-" + target, source, target);
	}

	/**
	 * A chain of 5 boxes, a star of 4, a self link, and 3 boxes without a link,
	 * all of different sizes
	 */
	private static List<Box> sampleBoxes() {
		List<Box> boxes = new ArrayList<>();
		String[] ids = { "a1", "a2", "a3", "a4", "a5", "b1", "b2", "b3", "b4", "d1", "i1", "i2", "i3" };
		for (int i = 0; i < ids.length; i++) {
			boxes.add(box(ids[i], 200 + 37 * (i % 4), 80 + 90 * (i % 5)));
		}
		return boxes;
	}

	private static List<Link> sampleLinks() {
		return List.of(link("a1", "a2"), link("a2", "a3"), link("a3", "a4"), link("a4", "a5"), link("b1", "b2"),
				link("b1", "b3"), link("b1", "b4"), link("d1", "d1"));
	}

	private static void assertNoOverlaps(Result result, Collection<Box> boxes) {
		Map<String, Box> boxById = new HashMap<>();
		for (Box box : boxes) {
			boxById.put(box.id(), box);
		}
		List<Map.Entry<String, Position>> entries = new ArrayList<>(result.positions().entrySet());
		for (int i = 0; i < entries.size(); i++) {
			for (int j = i + 1; j < entries.size(); j++) {
				Position a = entries.get(i).getValue();
				Position b = entries.get(j).getValue();
				Box boxA = boxById.get(entries.get(i).getKey());
				Box boxB = boxById.get(entries.get(j).getKey());
				boolean overlap = a.x() < b.x() + boxB.width() && b.x() < a.x() + boxA.width()
						&& a.y() < b.y() + boxB.height() && b.y() < a.y() + boxA.height();
				assertFalse(overlap, entries.get(i).getKey() + " overlaps " + entries.get(j).getKey());
			}
		}
	}

	@Test
	void sameInputInAnyOrderGivesTheSameLayout() {
		Result first = PackedGraphLayout.layout(sampleBoxes(), sampleLinks(), SPACING);
		List<Box> boxes = new ArrayList<>(sampleBoxes());
		List<Link> links = new ArrayList<>(sampleLinks());
		Collections.reverse(boxes);
		Collections.reverse(links);
		Result second = PackedGraphLayout.layout(boxes, links, SPACING);

		assertEquals(first.positions(), second.positions());
		assertEquals(first.components(), second.components());
		assertEquals(first.width(), second.width());
		assertEquals(first.height(), second.height());
	}

	@Test
	void boxesOfDifferentSizesDoNotOverlapAndStartAtZero() {
		Result result = PackedGraphLayout.layout(sampleBoxes(), sampleLinks(), SPACING);
		assertEquals(13, result.positions().size());
		assertNoOverlaps(result, sampleBoxes());
		assertEquals(0, result.positions().values().stream().mapToDouble(Position::x).min().orElseThrow());
		assertEquals(0, result.positions().values().stream().mapToDouble(Position::y).min().orElseThrow());
		for (Box box : sampleBoxes()) {
			Position position = result.positions().get(box.id());
			assertTrue(position.x() + box.width() <= result.width());
			assertTrue(position.y() + box.height() <= result.height());
		}
	}

	/**
	 * The chain is the largest component, then the star, then the box that links
	 * only to itself; the boxes without a link are -1.
	 */
	@Test
	void componentsAreNumberedLargestFirst() {
		Result result = PackedGraphLayout.layout(sampleBoxes(), sampleLinks(), SPACING);
		assertEquals(3, result.componentCount());
		assertEquals(3, result.isolatedCount());
		for (String id : List.of("a1", "a2", "a3", "a4", "a5")) {
			assertEquals(0, result.components().get(id));
		}
		assertEquals(1, result.components().get("b1"));
		assertEquals(2, result.components().get("d1"));
		for (String id : List.of("i1", "i2", "i3")) {
			assertEquals(-1, result.components().get(id));
		}
	}

	@Test
	void boxesWithoutALinkComeBelowTheComponents() {
		List<Box> boxes = sampleBoxes();
		Result result = PackedGraphLayout.layout(boxes, sampleLinks(), SPACING);
		double lowestLinked = 0;
		for (Box box : boxes) {
			if (result.components().get(box.id()) >= 0) {
				lowestLinked = Math.max(lowestLinked, result.positions().get(box.id()).y() + box.height());
			}
		}
		for (String id : List.of("i1", "i2", "i3")) {
			assertTrue(result.positions().get(id).y() >= lowestLinked, id + " is not below the components");
		}
	}

	/**
	 * Three boxes without a link in two columns: the tall one fills the first
	 * column, so the third goes under the second, at the top of the shorter column.
	 */
	@Test
	void aBoxWithoutALinkGoesAtTheTopOfTheShortestColumn() {
		Spacing square = new Spacing(10, 200, 320, 160, 1.0, 2_500);
		List<Box> boxes = List.of(box("a", 100, 300), box("b", 100, 100), box("c", 100, 100));
		Result result = PackedGraphLayout.layout(boxes, List.of(), square);
		assertEquals(new Position(0, 0), result.positions().get("a"));
		assertEquals(new Position(110, 0), result.positions().get("b"));
		assertEquals(new Position(110, 110), result.positions().get("c"));
	}

	@Test
	void eachGroupStartsBelowTheGroupBefore() {
		List<Box> boxes = new ArrayList<>();
		for (int i = 0; i < 7; i++) {
			boxes.add(new Box("x" + i, 120, 60 + 20 * i, "A", "x" + i));
			boxes.add(new Box("y" + i, 120, 60, "B", "y" + i));
		}
		Result result = PackedGraphLayout.layout(boxes, List.of(), SPACING);
		assertNoOverlaps(result, boxes);
		double lowestA = 0;
		double highestB = Double.MAX_VALUE;
		for (Box box : boxes) {
			Position position = result.positions().get(box.id());
			if (box.group().equals("A")) {
				lowestA = Math.max(lowestA, position.y() + box.height());
			} else {
				highestB = Math.min(highestB, position.y());
			}
		}
		assertTrue(highestB >= lowestA, "group B starts inside group A");
	}

	@Test
	void linksToUnknownBoxesAreLeftOut() {
		Result result = PackedGraphLayout.layout(List.of(box("a", 100, 50)), List.of(link("a", "ghost")), SPACING);
		assertEquals(Set.of("a"), result.positions().keySet());
		assertEquals(1, result.isolatedCount());
		assertEquals(0, result.componentCount());
	}

	/**
	 * Below the threshold the same component is separated with Rectangles instead.
	 */
	@Test
	void aComponentAboveTheThresholdIsSnappedToAGridOfItsLargestBox() {
		List<Box> boxes = new ArrayList<>();
		List<Link> links = new ArrayList<>();
		for (int i = 0; i < 40; i++) {
			boxes.add(box(String.format("g%02d", i), 150 + 10 * (i % 3), 60 + 30 * (i % 4)));
			if (i > 0) {
				links.add(link(String.format("g%02d", i), String.format("g%02d", (i - 1) / 3)));
			}
		}
		Spacing gridAboveTen = new Spacing(GAP, 200, 320, 160, 16.0 / 9.0, 10);
		Result grid = PackedGraphLayout.layout(boxes, links, gridAboveTen);
		assertNoOverlaps(grid, boxes);
		double cellWidth = 170 + GAP;
		double cellHeight = 150 + GAP;
		for (Position position : grid.positions().values()) {
			assertEquals(0, Math.IEEEremainder(position.x(), cellWidth), 1e-6);
			assertEquals(0, Math.IEEEremainder(position.y(), cellHeight), 1e-6);
		}
		assertEquals(grid.positions(), PackedGraphLayout.layout(boxes, links, gridAboveTen).positions());

		Result separated = PackedGraphLayout.layout(boxes, links, SPACING);
		assertNoOverlaps(separated, boxes);
	}

	@Test
	void snapToGridMovesCollisionsToTheNearestFreeCell() {
		Map<String, double[]> centers = new LinkedHashMap<>();
		centers.put("a", new double[] { 0, 0 });
		centers.put("b", new double[] { 1, 1 });
		centers.put("c", new double[] { 2, 2 });
		Map<String, Position> placed = PackedGraphLayout.snapToGrid(centers, 100, 50);
		assertEquals(new Position(0, 0), placed.get("a"));
		assertEquals(3, new HashSet<>(placed.values()).size());
		for (Position position : placed.values()) {
			assertEquals(0, Math.IEEEremainder(position.x(), 100), 1e-6);
			assertEquals(0, Math.IEEEremainder(position.y(), 50), 1e-6);
		}
	}

	@Test
	void seedDependsOnlyOnTheIds() {
		assertEquals(PackedGraphLayout.seedOf(List.of("a", "b")), PackedGraphLayout.seedOf(List.of("a", "b")));
		assertFalse(PackedGraphLayout.seedOf(List.of("a", "b")) == PackedGraphLayout.seedOf(List.of("ab")));
	}
}
