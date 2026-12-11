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
package prerna.reactor.database.upload.gremlin.external;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.io.Io.Builder;
import org.apache.tinkerpop.gremlin.structure.io.graphson.GraphSONIo;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.util.MyGraphIoMappingBuilder;
import prerna.util.UploadInputUtility;

/**
 * Tests GetGraphMetaModelReactor on a graph file where a person owns a pet.
 * Both nodes have the same label, and their kind property says which is which.
 */
class GetGraphMetaModelReactorUnitTests {

	private static final String KIND = "kind";

	@TempDir
	Path tempDir;

	private String graphFile;
	private NounStore store;

	@BeforeEach
	void setUp() throws Exception {
		Graph graph = TinkerGraph.open();
		Vertex ann = graph.addVertex(T.label, "thing", KIND, "Person", "name", "Ann");
		Vertex rex = graph.addVertex(T.label, "thing", KIND, "Pet", "name", "Rex");
		ann.addEdge("owns", rex);

		graphFile = tempDir.resolve("graph.json").toString();
		Builder<GraphSONIo> builder = GraphSONIo.build();
		builder.graph(graph);
		builder.onMapper(new MyGraphIoMappingBuilder());
		builder.create().writeGraph(graphFile);
		graph.close();

		store = new NounStore("all");
		store.makeGenRowStruct(ReactorKeysEnum.FILE_PATH.getKey()).addLiteral(graphFile);
	}

	private Map<String, Object> runReactor() {
		GetGraphMetaModelReactor reactor = new GetGraphMetaModelReactor();
		reactor.setInsight(mock(Insight.class));
		reactor.setNounStore(store);
		try (MockedStatic<UploadInputUtility> uploadInput = mockStatic(UploadInputUtility.class)) {
			uploadInput.when(() -> UploadInputUtility.getFilePath(any(NounStore.class), any(Insight.class)))
					.thenReturn(graphFile);
			return (Map<String, Object>) reactor.execute().getValue();
		}
	}

	@Test
	void graphTypeIdNamesThePropertyThatHoldsTheNodeType() {
		store.makeGenRowStruct(ReactorKeysEnum.GRAPH_TYPE_ID.getKey()).addLiteral(KIND);

		Map<String, Object> metamodel = runReactor();

		assertEquals(Map.of("Person", Map.of(KIND, "STRING", "name", "STRING"), "Pet",
				Map.of(KIND, "STRING", "name", "STRING")), metamodel.get("nodes"));
		assertEquals(Map.of("owns", List.of("Person", "Pet")), metamodel.get("edges"));
	}

	@Test
	void spaceIsNotTakenAsTheGraphTypeId() {
		store.makeGenRowStruct(ReactorKeysEnum.SPACE.getKey()).addLiteral(KIND);

		assertThrows(SemossPixelException.class, this::runReactor);
	}

	@Test
	void useLabelReadsTheNodeTypeFromTheLabel() {
		store.makeGenRowStruct(ReactorKeysEnum.USE_LABEL.getKey()).addBoolean(true);

		Map<String, Object> metamodel = runReactor();

		assertEquals(Map.of("thing", Map.of(KIND, "STRING", "name", "STRING")), metamodel.get("nodes"));
	}
}
