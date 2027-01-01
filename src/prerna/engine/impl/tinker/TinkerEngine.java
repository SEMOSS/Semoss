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
package prerna.engine.impl.tinker;

import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.Map;
import java.util.Set;
import java.util.Vector;

import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.io.Io.Builder;
import org.apache.tinkerpop.gremlin.structure.io.graphml.GraphMLIo;
import org.apache.tinkerpop.gremlin.structure.io.graphson.GraphSONIo;
import org.apache.tinkerpop.gremlin.structure.io.gryo.GryoIo;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;

import com.fasterxml.jackson.databind.ObjectMapper;

import prerna.ds.TinkerFrame;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.SmssUtilities;
import prerna.query.interpreters.GremlinNoEdgeBindInterpreter;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.util.Constants;
import prerna.util.MyGraphIoMappingBuilder;
import prerna.util.Utility;

/**
 * A graph database that is held in memory and saved in one file. The graph is
 * read with a traversal that an interpreter composes from a query structure, so
 * this engine does not run query text.
 */
public class TinkerEngine extends AbstractDatabaseEngine {

	private static final Logger classLogger = LogManager.getLogger(TinkerEngine.class);

	/** The graph, which holds all nodes and edges in memory. */
	protected Graph g = null;
	/**
	 * The name of the property that holds the type of a node, by the type of the
	 * node.
	 */
	protected Map<String, String> typeMap = new HashMap<>();
	/**
	 * The name of the property that holds the name of a node, by the type of the
	 * node.
	 */
	protected Map<String, String> nameMap = new HashMap<>();
	/**
	 * Whether a query finds the type of a node in its label and not in a property.
	 */
	protected boolean useLabel = false;

	/**
	 * The formats of a graph file: TG for Gryo, XML for GraphML and JSON for
	 * GraphSON. The name of a format is also the extension of its files.
	 */
	public enum TINKER_DRIVER {
		TG, XML, JSON;

		/**
		 * Get the driver that reads and writes a graph file, from the extension in the
		 * file's name
		 * 
		 * @param filePath path or name of the graph file
		 * @return the driver for that kind of file
		 */
		public static TINKER_DRIVER fromFileExtension(String filePath) {
			String extension = FilenameUtils.getExtension(filePath);
			for (TINKER_DRIVER driver : values()) {
				if (driver.name().equalsIgnoreCase(extension)) {
					return driver;
				}
			}
			throw new IllegalArgumentException("Can only process .tg, .json, and .xml files");
		}
	}

	/**
	 * Reads the maps that tell where nodes keep their type and name, then loads the
	 * graph file into memory. The graph is empty when the file does not exist.
	 */
	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);
		// get type map
		String typeMapStr = this.smssProp.getProperty("TYPE_MAP");
		if (typeMapStr != null && !typeMapStr.trim().isEmpty()) {
			try {
				this.typeMap = new ObjectMapper().readValue(typeMapStr, Map.class);
			} catch (IOException e) {
				classLogger.error("Failed to parse the type map of graph engine {}",
						SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			}
		}

		// get the name map
		String nameMapStr = this.smssProp.getProperty("NAME_MAP");
		if (nameMapStr != null && !nameMapStr.trim().isEmpty()) {
			try {
				this.nameMap = new ObjectMapper().readValue(nameMapStr, Map.class);
			} catch (IOException e) {
				classLogger.error("Failed to parse the name map of graph engine {}",
						SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			}
		}

		if (smssProp.containsKey(Constants.TINKER_USE_LABEL)) {
			String booleanStr = smssProp.get(Constants.TINKER_USE_LABEL).toString();
			useLabel = Boolean.parseBoolean(booleanStr);
		}

		// open normal tinker engine
		String fileLocation = SmssUtilities.getTinkerFile(smssProp).getAbsolutePath();
		File fileL = new File(fileLocation);
		classLogger.info("Opening graph {}", Utility.cleanLogString(fileLocation));
		TINKER_DRIVER tinkerDriver = TINKER_DRIVER.valueOf(smssProp.getProperty(Constants.TINKER_DRIVER));
		g = TinkerGraph.open();
		// create index for default semoss types
		// an index finds nodes and edges by a property without reading the whole graph
		if (this.typeMap != null) {
			((TinkerGraph) g).createIndex(TinkerFrame.TINKER_TYPE, Vertex.class);
			((TinkerGraph) g).createIndex(TinkerFrame.TINKER_ID, Vertex.class);
			((TinkerGraph) g).createIndex(T.label.toString(), Edge.class);
			((TinkerGraph) g).createIndex(TinkerFrame.TINKER_ID, Edge.class);
		}
		if (!fileL.exists() || !fileL.isFile()) {
			classLogger.info("{} is an empty Tinker Engine",
					SmssUtilities.getUniqueName(this.engineName, this.engineId));
		} else {
			if (tinkerDriver == TINKER_DRIVER.TG) {
				// a TG file holds the graph as Gryo, the binary format of TinkerPop
				Builder<GryoIo> builder = GryoIo.build();
				builder.graph(g);
				builder.onMapper(new MyGraphIoMappingBuilder());
				GryoIo reader = builder.create();
				reader.readGraph(fileLocation);
			} else if (tinkerDriver == TINKER_DRIVER.JSON) {
				// a JSON file holds the graph as GraphSON
				Builder<GraphSONIo> builder = GraphSONIo.build();
				builder.graph(g);
				builder.onMapper(new MyGraphIoMappingBuilder());
				GraphSONIo reader = builder.create();
				reader.readGraph(fileLocation);
			} else if (tinkerDriver == TINKER_DRIVER.XML) {
				// an XML file holds the graph as GraphML
				Builder<GraphMLIo> builder = GraphMLIo.build();
				builder.graph(g);
				builder.onMapper(new MyGraphIoMappingBuilder());
				GraphMLIo reader = builder.create();
				reader.readGraph(fileLocation);
			}
		}
	}

	/**
	 * Returns null. This engine does not run query text, because a graph is read
	 * with a traversal.
	 */
	@Override
	public Object execQuery(String query) {
		return null;
	}

	/**
	 * Does nothing. Nodes and edges are added with {@link #upsertVertex(Object[])}
	 * and {@link #upsertEdge(Object[])}.
	 */
	@Override
	public void insertData(String query) {
	}

	/**
	 * Returns the type of a graph database.
	 */
	@Override
	public DATABASE_TYPE getDatabaseType() {
		return IDatabaseEngine.DATABASE_TYPE.TINKER;
	}

	/**
	 * Creates a wrapper that reads a query structure by traversing the graph.
	 */
	@Override
	public IRawSelectWrapper createRawSelectWrapper(SelectQueryStruct qs) {
		// a graph is read by traversing it from the query structure, so there is no
		// wrapper for query text
		return new RawTinkerSelectWrapper(qs);
	}

	/**
	 * Lists the values that the nodes of one type have. A property URI gives the
	 * values of that property, and a concept URI gives the names of the nodes.
	 */
	@Override
	public Vector<Object> getEntityOfType(String typeUri) {
		Vector<Object> columnsFromResult = new Vector<>();
		String conceptType = Utility.getInstanceName(typeUri);
		GraphTraversal<Vertex, Object> vertIt = null;
		// case for property
		if (typeUri.contains("http://semoss.org/ontologies/Relation/Contains")) {
			// a property URI ends in the name of the property and then the type of its
			// nodes
			String propName = Utility.getClassName(typeUri);
			vertIt = g.traversal().V().has(TinkerFrame.TINKER_TYPE, conceptType).values(propName);
		}
		// case for concept
		else {
			vertIt = g.traversal().V().has(TinkerFrame.TINKER_TYPE, conceptType).values(TinkerFrame.TINKER_NAME);
		}
		while (vertIt.hasNext()) {
			columnsFromResult.addElement(vertIt.next());
		}
		return columnsFromResult;
	}

	/**
	 * Does nothing. This engine does not run query text.
	 */
	@Override
	public void removeData(String query) {
	}

	/**
	 * Creates an interpreter that composes a traversal of this graph from a query
	 * structure.
	 */
	@Override
	public IQueryInterpreter getQueryInterpreter() {
		GremlinNoEdgeBindInterpreter interp = new GremlinNoEdgeBindInterpreter(this.g.traversal(), this.typeMap,
				this.nameMap, this);
		interp.setUseLabel(useLabel);
		return interp;
	}

	/**
	 * Saves the whole graph to its file, in the format that the settings name. A
	 * failure to write the file is logged and not thrown.
	 */
	@Override
	public void commit() {
		try {
			long startTime = System.currentTimeMillis();
			TINKER_DRIVER tinkerDriver = TINKER_DRIVER.valueOf(smssProp.getProperty(Constants.TINKER_DRIVER));
			String fileLocation = SmssUtilities.getTinkerFile(smssProp).getAbsolutePath();
			if (tinkerDriver == TINKER_DRIVER.TG) {
				// a TG file holds the graph as Gryo, the binary format of TinkerPop
				Builder<GryoIo> builder = GryoIo.build();
				builder.graph(g);
				builder.onMapper(new MyGraphIoMappingBuilder());
				GryoIo writer = builder.create();
				writer.writeGraph(fileLocation);
			} else if (tinkerDriver == TINKER_DRIVER.JSON) {
				// a JSON file holds the graph as GraphSON
				Builder<GraphSONIo> builder = GraphSONIo.build();
				builder.graph(g);
				builder.onMapper(new MyGraphIoMappingBuilder());
				GraphSONIo writer = builder.create();
				writer.writeGraph(fileLocation);
			} else if (tinkerDriver == TINKER_DRIVER.XML) {
				// an XML file holds the graph as GraphML
				Builder<GraphMLIo> builder = GraphMLIo.build();
				builder.graph(g);
				builder.onMapper(new MyGraphIoMappingBuilder());
				GraphMLIo writer = builder.create();
				writer.writeGraph(fileLocation);
			}
			long endTime = System.currentTimeMillis();
			classLogger.info("Successfully saved graph to file {} ({} ms)", Utility.normalizePath(fileLocation),
					endTime - startTime);
		} catch (IOException e) {
			classLogger.error("Failed to save graph engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		}
	}

	/**
	 * Closes the OWL and the graph. The graph is not saved here, so changes after
	 * the last {@link #commit()} are lost.
	 */
	@Override
	public void close() throws IOException {
		super.close();
		try {
			this.g.close();
		} catch (Exception e) {
			classLogger.error("Failed to close graph engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			throw new IOException("Error occurred closing the Graph", e);
		}
	}

	/**
	 * Returns true, so that callers close this engine before they work with its
	 * file.
	 */
	@Override
	public boolean holdsFileLocks() {
		return true;
	}

	/**
	 * Finds the node of an instance, or adds it when the graph does not have it. A
	 * type of node that is new is also added to the type map and the name map.
	 *
	 * @param args the type of the node and the value of the instance, in that order
	 * @return the node
	 */
	public Vertex upsertVertex(Object[] args) {
		String type = args[0] + "";
		Object data = args[1];

		Vertex retVertex = null;
		// the id of a node is its type and its value, as TYPE:VALUE
		GraphTraversal<Vertex, Vertex> gt = g.traversal().V().has(TinkerFrame.TINKER_ID, type + ":" + data);
		// the maps tell an interpreter which properties hold the type and the name of
		// these nodes
		if (!this.typeMap.keySet().contains(type)) {
			this.typeMap.put(type, TinkerFrame.TINKER_TYPE);
			this.nameMap.put(type, TinkerFrame.TINKER_NAME);
		}
		if (gt.hasNext()) {
			retVertex = gt.next();
		} else {
			retVertex = g.addVertex(T.label, type, TinkerFrame.TINKER_ID, type + ":" + data, TinkerFrame.TINKER_TYPE,
					type, TinkerFrame.TINKER_NAME, data);
		}
		return retVertex;
	}

	/**
	 * Adds an edge between two nodes and sets its properties.
	 *
	 * @param args the first node, the name of its type, the second node, the name
	 *             of its type, and a {@link Hashtable} with the properties of the
	 *             edge, in that order
	 * @return the new edge
	 */
	public Edge upsertEdge(Object[] args) {
		Vertex fromVertex = (Vertex) args[0];
		String fromVertexUniqueName = (String) args[1];
		Vertex toVertex = (Vertex) args[2];
		String toVertexUniqueName = (String) args[3];
		Edge retEdge = null;
		Hashtable<String, Object> propHash = (Hashtable<String, Object>) args[4];

		// the label of an edge names the types of its nodes, as FROM+++TO. Its id adds
		// the names of the two nodes, as FROM+++TO/NAME:NAME
		String type = fromVertexUniqueName + TinkerFrame.EDGE_LABEL_DELIMETER + toVertexUniqueName;
		String edgeID = type + "/" + fromVertex.value(TinkerFrame.TINKER_NAME) + ":"
				+ toVertex.value(TinkerFrame.TINKER_NAME);

		retEdge = fromVertex.addEdge(type, toVertex);
		retEdge.property(TinkerFrame.TINKER_ID, edgeID);
		// a property that the edge already has is not replaced, which protects its id
		Set<String> edgeProp = retEdge.keys();
		for (String key : propHash.keySet()) {
			if (!edgeProp.contains(key)) {
				retEdge.property(key, propHash.get(key));
			}
		}

		return retEdge;
	}

	/**
	 * Gets the graph.
	 *
	 * @return the graph, which is the one in use and not a copy
	 */
	public Graph getGraph() {
		return g;
	}

	/**
	 * Gets the names of the properties that hold the type of a node.
	 *
	 * @return the name of the property, by the type of the node
	 */
	public Map<String, String> getTypeMap() {
		return this.typeMap;
	}

	/**
	 * Gets the names of the properties that hold the name of a node.
	 *
	 * @return the name of the property, by the type of the node
	 */
	public Map<String, String> getNameMap() {
		return this.nameMap;
	}

	/**
	 * Sets where a query finds the type of a node. The interpreters that are
	 * created after this use it.
	 *
	 * @param useLabel true to use the label of the node, false to use a property
	 */
	public void setUseLabel(boolean useLabel) {
		this.useLabel = useLabel;
	}
}
