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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import prerna.auth.utils.CatalogDependencyDirection;
import prerna.auth.utils.reactors.admin.CatalogDependencyGraphLayout.LayoutEdge;

/**
 * Tracing what a catalog item reaches in the admin dependency map, without a
 * database.
 */
class AdminCatalogDependencyGraphUnitTests {

	private static LayoutEdge edge(String source, String target) {
		return new LayoutEdge(source + "|" + target + "|MANUAL", source, target);
	}

	/**
	 * root depends on d1, d1 on d2; u1 depends on root, u2 on u1; u1 also depends
	 * on side
	 */
	private static List<LayoutEdge> traceEdges() {
		return List.of(edge("root", "d1"), edge("d1", "d2"), edge("u1", "root"), edge("u2", "u1"), edge("u1", "side"),
				edge("other", "unrelated"));
	}

	@Test
	void traceFollowsDependencies() {
		assertEquals(Set.of("root", "d1", "d2"),
				AdminCatalogDependencyGraph.trace(traceEdges(), "root", CatalogDependencyDirection.DEPENDENCIES, null));
		assertEquals(Set.of("root", "d1"),
				AdminCatalogDependencyGraph.trace(traceEdges(), "root", CatalogDependencyDirection.DEPENDENCIES, 1));
		assertEquals(Set.of("root"),
				AdminCatalogDependencyGraph.trace(traceEdges(), "root", CatalogDependencyDirection.DEPENDENCIES, 0));
	}

	@Test
	void traceFollowsDependents() {
		assertEquals(Set.of("root", "u1", "u2"),
				AdminCatalogDependencyGraph.trace(traceEdges(), "root", CatalogDependencyDirection.DEPENDENTS, null));
		assertEquals(Set.of("root", "u1"),
				AdminCatalogDependencyGraph.trace(traceEdges(), "root", CatalogDependencyDirection.DEPENDENTS, 1));
	}

	/**
	 * side is a dependency of a dependent, so following both directions from root
	 * does not reach it.
	 */
	@Test
	void traceBothFollowsEachDirectionOnItsOwn() {
		assertEquals(Set.of("root", "d1", "d2", "u1", "u2"),
				AdminCatalogDependencyGraph.trace(traceEdges(), "root", CatalogDependencyDirection.BOTH, null));
		assertEquals(Set.of("root", "d1", "u1"),
				AdminCatalogDependencyGraph.trace(traceEdges(), "root", CatalogDependencyDirection.BOTH, 1));
	}

	@Test
	void traceHandlesCyclesAndKeepsTheLinksAmongTheNodes() {
		List<LayoutEdge> edges = List.of(edge("a", "b"), edge("b", "a"), edge("b", "c"));
		Set<String> reached = AdminCatalogDependencyGraph.trace(edges, "a", CatalogDependencyDirection.DEPENDENCIES,
				null);
		assertEquals(Set.of("a", "b", "c"), reached);
		assertEquals(3, AdminCatalogDependencyGraph.edgesAmong(edges, reached).size());
		assertEquals(List.of(edge("a", "b"), edge("b", "a")),
				AdminCatalogDependencyGraph.edgesAmong(edges, Set.of("a", "b")));
	}

	@Test
	void traceRefusesANegativeDepth() {
		assertThrows(IllegalArgumentException.class,
				() -> AdminCatalogDependencyGraph.trace(traceEdges(), "root", CatalogDependencyDirection.BOTH, -1));
	}
}
