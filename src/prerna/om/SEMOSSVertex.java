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
package prerna.om;

import java.awt.Color;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.StringTokenizer;
import java.util.Vector;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.query.parsers.RdfLiteralParser;
import prerna.ui.helpers.TypeColorShapeTable;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * A vertex (node) of a graph. It holds its properties by name, among them its
 * type, name, color, and the number of its edges.
 */
public class SEMOSSVertex {

	public String uri = null;
	public Map<String, Object> propHash = new HashMap<>();
	/**
	 * Vertices by name, filled when an edge is added. It is not part of the
	 * serialized vertex.
	 */
	transient public Map<String, SEMOSSVertex> edgeHash = new HashMap<>();

	/** The edges that point into this vertex. */
	transient Vector<SEMOSSEdge> inEdge = new Vector<SEMOSSEdge>();
	/** The edges that point out of this vertex. */
	transient Vector<SEMOSSEdge> outEdge = new Vector<SEMOSSEdge>();

	transient static final Logger classLogger = LogManager.getLogger(SEMOSSVertex.class.getName());

	/**
	 * Creates a vertex for the URI, with its type, name and color read from the
	 * URI.
	 * 
	 * @param uri the vertex URI
	 */
	public SEMOSSVertex(String uri) {
		this.uri = uri;
		putProperty(Constants.URI, uri);

		// The URI ends in type/name, as in .../Concept/type/name.
		String className = Utility.getClassName(uri);
		String instanceName = Utility.getInstanceName(uri);

		classLogger.debug("Class name is {} and instance name is {}", className, instanceName);
		// A URI without these parts gives null. Use the URI as the name, and the name
		// as the type.
		if (instanceName == null) {
			instanceName = uri;
		}
		if (className == null) {
			className = instanceName;
		}

		putProperty(Constants.VERTEX_TYPE, className);
		classLogger.debug("Type is {}", className);

		putProperty(Constants.VERTEX_NAME, instanceName);
		classLogger.debug("Name is {}", instanceName);

		Color color = TypeColorShapeTable.getInstance().getColor(className, instanceName);
		setColor(color);
		classLogger.debug("Color is {}", color);
	}

	/**
	 * Creates a vertex for a value, such as an RDF literal. Its URI is the given
	 * type, a slash and the value. The vertex type property is the last part of
	 * this URI, and the vertex name is the value as text.
	 *
	 * @param type the start of the URI of the vertex
	 * @param vert the value that the vertex holds
	 */
	public SEMOSSVertex(String type, Object vert) {
		this.uri = type + "/" + vert;
		putProperty(Constants.URI, this.uri);

		String value = vert + "";
		// An RDF4J literal is also saved as a property with the type as its name.
		if (vert instanceof org.eclipse.rdf4j.model.Literal) {
			propHash.put(type, value);
		}

		classLogger.debug("URI is {}", uri);
		String className = Utility.getInstanceName(uri);

		putProperty(Constants.VERTEX_TYPE, className);
		classLogger.debug("Type is {}", className);

		putProperty(Constants.VERTEX_NAME, value);
		classLogger.debug("Name is {}", value);

		Color color = TypeColorShapeTable.getInstance().getColor(className, value);
		setColor(color);
		classLogger.debug("Color is {}", color);
	}

	/**
	 * Returns the properties of the vertex. This is the map of the vertex itself,
	 * so a change to it changes the vertex.
	 *
	 * @return the properties by name
	 */
	public Map<String, Object> getProperty() {
		return this.propHash;
	}

	/**
	 * Sets the color of the vertex to the color that {@link TypeColorShapeTable}
	 * has for its type and name.
	 */
	public void resetColor() {
		this.setColor(TypeColorShapeTable.getInstance().getColor(this.getProperty(Constants.VERTEX_TYPE) + "",
				this.getProperty(Constants.VERTEX_NAME) + ""));
	}

	/**
	 * Sets the color of the vertex. The color is saved as a text property in the
	 * form {@code red,green,blue}, with each number from 0 to 255.
	 *
	 * @param c the color, or null for no color, which is saved as an empty text
	 */
	public void setColor(Color c) {
		String rgb = "";
		if (c != null) {
			rgb = c.getRed() + "," + c.getGreen() + "," + c.getBlue();
		}
		this.putProperty(Constants.VERTEX_COLOR, rgb);
	}

	/**
	 * Returns the color of the vertex. When the vertex has no color property, the
	 * color is first set with {@link #resetColor()}.
	 *
	 * @return the color, or null when the vertex has no color
	 */
	public Color getColor() {
		if (!this.propHash.containsKey(Constants.VERTEX_COLOR)) {
			resetColor();
		}
		String color = this.getProperty(Constants.VERTEX_COLOR) + "";
		if (!color.isEmpty()) {
			// The text is red,green,blue, as setColor writes it.
			StringTokenizer tokenizer = new StringTokenizer(color, ",");
			return new Color(Integer.parseInt(tokenizer.nextToken()), Integer.parseInt(tokenizer.nextToken()),
					Integer.parseInt(tokenizer.nextToken()));
		} else {
			return null;
		}
	}

	/**
	 * Adds an edge that points into this vertex. It also raises the number of in
	 * edges and the number of neighbors with the type of the vertex on the other
	 * side.
	 *
	 * @param edge the edge to add, which has this vertex as its in vertex
	 */
	public void addInEdge(SEMOSSEdge edge) {
		inEdge.add(edge);
		Integer edgeCount = Integer.valueOf(0);
		if (propHash.containsKey(Constants.INEDGE_COUNT)) {
			edgeCount = (Integer) propHash.get(Constants.INEDGE_COUNT);
		}
		edgeCount++;
		propHash.put(Constants.INEDGE_COUNT, edgeCount);

		// Save the in vertex of the edge under its name.
		edgeHash.put(edge.inVertex.getProperty(Constants.VERTEX_NAME) + "", edge.inVertex);

		// The out vertex is the neighbor on the other side of the edge.
		addVertexCounter(edge.outVertex);
	}

	/**
	 * Raises the number of neighbors that have the type of the given vertex. The
	 * number is a property of this vertex, and the type is the name of that
	 * property. When this vertex already has something else than a number under
	 * that name, nothing changes.
	 *
	 * @param outVert the vertex on the other side of the edge
	 */
	public void addVertexCounter(SEMOSSVertex outVert) {
		String vertType = (String) outVert.getProperty(Constants.VERTEX_TYPE);
		Object vertTypeCount = propHash.getOrDefault(vertType, 0);
		if (vertTypeCount instanceof Integer count) {
			propHash.put(vertType, count + 1);
		} else {
			classLogger.debug("Property {} on vertex {} is not a count, so the {} neighbor count is skipped", vertType,
					uri, vertType);
		}
	}

	/**
	 * Adds an edge that points out of this vertex. It also raises the number of out
	 * edges and the number of neighbors with the type of the vertex on the other
	 * side.
	 *
	 * @param edge the edge to add, which has this vertex as its out vertex
	 */
	public void addOutEdge(SEMOSSEdge edge) {
		outEdge.add(edge);
		Integer edgeCount = Integer.valueOf(0);
		if (propHash.containsKey(Constants.OUTEDGE_COUNT)) {
			edgeCount = (Integer) propHash.get(Constants.OUTEDGE_COUNT);
		}
		edgeCount++;
		propHash.put(Constants.OUTEDGE_COUNT, edgeCount);

		// Save the out vertex of the edge under its name.
		edgeHash.put(edge.outVertex.getProperty(Constants.VERTEX_NAME) + "", edge.outVertex);

		// The in vertex is the neighbor on the other side of the edge.
		addVertexCounter(edge.inVertex);
	}

	/**
	 * Returns the edges that point into this vertex.
	 * 
	 * @return the in edges
	 */
	public Vector<SEMOSSEdge> getInEdges() {
		return this.inEdge;
	}

	/**
	 * Returns the edges that point out of this vertex.
	 * 
	 * @return the out edges
	 */
	public Vector<SEMOSSEdge> getOutEdges() {
		return this.outEdge;
	}

	/**
	 * Returns the URI of the vertex.
	 *
	 * @return the URI
	 */
	public String getURI() {
		return uri;
	}

	/**
	 * Returns one property of the vertex.
	 *
	 * @param arg0 the name of the property
	 * @return the value, or null when the vertex does not have the property
	 */
	public Object getProperty(String arg0) {
		return propHash.get(arg0);
	}

	/**
	 * Returns the names of the properties of the vertex.
	 *
	 * @return the property names
	 */
	public Set<String> getPropertyKeys() {
		return propHash.keySet();
	}

	/**
	 * Removes one property from the vertex.
	 *
	 * @param arg0 the name of the property
	 * @return the value that was removed, or null when the vertex did not have the
	 *         property
	 */
	public Object removeProperty(String arg0) {
		return propHash.remove(arg0);
	}

	/**
	 * Saves a text property of the vertex under the given name.
	 *
	 * @param propName  the name of the property
	 * @param propValue the value
	 */
	public void putProperty(String propName, String propValue) {
		propHash.put(propName, propValue);
	}

	/**
	 * Saves a property of the vertex under the last part of its URI. An RDF4J
	 * number is saved as a double. A Jena literal is saved as the double, boolean
	 * or text that it holds. Every other value is saved as it is.
	 *
	 * @param propNameURI the URI of the property
	 * @param propValue   the value, which can be an RDF4J or a Jena literal
	 */
	public void setProperty(String propNameURI, Object propValue) {
		String instanceName = Utility.getInstanceName(propNameURI);
		classLogger.debug("Setting property {} to {}", instanceName, propValue);

		boolean converted = false;
		// An RDF4J literal is a number when its text reads as a double.
		if (propValue instanceof org.eclipse.rdf4j.model.Literal literal
				&& RdfLiteralParser.readsAsDouble(literal.getLabel())) {
			try {
				propHash.put(instanceName, literal.doubleValue());
				converted = true;
			} catch (RuntimeException e) {
				classLogger.error("Could not read property {} on vertex {} as a double", instanceName, uri, e);
			}
		}
		if (propValue instanceof org.apache.jena.rdf.model.Literal literal) {
			try {
				propHash.put(instanceName, RdfLiteralParser.getJenaValue(literal));
				converted = true;
			} catch (RuntimeException e) {
				// The text of the literal does not fit its type, so save the text itself.
				classLogger.error("Could not read the value of property {} on vertex {}", instanceName, uri, e);
				propHash.put(instanceName, literal.getString());
				converted = true;
			}
		}
		// Not a literal that was converted above, so keep the value as it is.
		if (!converted) {
			propHash.put(instanceName, propValue);
		}
		classLogger.debug("Vertex {} has property {} with value {}", uri, instanceName, propValue);
	}

	/**
	 * Compares two vertices by their URI. A vertex without a URI is not equal to
	 * any vertex.
	 */
	@Override
	public boolean equals(Object obj) {
		if (obj == null || this.getURI() == null) {
			return false;
		}

		if (obj instanceof SEMOSSVertex) {
			return this.getURI().equals(((SEMOSSVertex) obj).getURI());
		}

		return false;
	}
}
