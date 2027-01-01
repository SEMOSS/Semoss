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

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.query.parsers.RdfLiteralParser;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * An edge of a graph. It goes from the out vertex to the in vertex, and it
 * holds its properties by name.
 */
public class SEMOSSEdge {

	/**
	 * The vertex that the edge points to. It is not part of the serialized edge.
	 */
	transient public SEMOSSVertex inVertex = null;
	/**
	 * The vertex where the edge starts. It is not part of the serialized edge.
	 */
	transient public SEMOSSVertex outVertex = null;
	String uri = null;
	/** The URI of the out vertex, where the edge starts. */
	String source = null;
	/** The URI of the in vertex, where the edge ends. */
	String target = null;

	public Map<String, Object> propHash = new HashMap<>();
	static final Logger classLogger = LogManager.getLogger(SEMOSSEdge.class.getName());

	/**
	 * Creates an edge from one vertex to another and adds it to both of them. In
	 * {@code outVertex -------> inVertex} it is an out edge of the first vertex and
	 * an in edge of the second one. The type and the name of the edge are read from
	 * its URI.
	 *
	 * @param outVertex the vertex where the edge starts
	 * @param inVertex  the vertex that the edge points to
	 * @param uri       the URI of the edge, which ends in type/name
	 */
	public SEMOSSEdge(SEMOSSVertex outVertex, SEMOSSVertex inVertex, String uri) {
		this.uri = uri;
		this.source = outVertex.getURI();
		this.target = inVertex.getURI();
		putProperty(Constants.URI, uri);
		String className = Utility.getClassName(uri);
		String edgeName = Utility.getInstanceName(uri);
		putProperty(Constants.EDGE_TYPE, className);
		putProperty(Constants.EDGE_NAME, edgeName);
		this.inVertex = inVertex;
		this.outVertex = outVertex;

		// Both vertices keep a list and a count of their edges. They read the vertices
		// of the edge, so those are set first.
		inVertex.addInEdge(this);

		outVertex.addOutEdge(this);
	}

	/**
	 * Returns the URI of the edge.
	 *
	 * @return the URI
	 */
	public String getURI() {
		return uri;
	}

	/**
	 * Returns one property of the edge.
	 *
	 * @param arg0 the name of the property
	 * @return the value, or null when the edge does not have the property
	 */
	public Object getProperty(String arg0) {
		return propHash.get(arg0);
	}

	/**
	 * Returns the properties of the edge. This is the map of the edge itself, so a
	 * change to it changes the edge.
	 *
	 * @return the properties by name
	 */
	public Map<String, Object> getProperty() {
		return propHash;
	}

	/**
	 * Returns the names of the properties of the edge.
	 *
	 * @return the property names
	 */
	public Set<String> getPropertyKeys() {
		return propHash.keySet();
	}

	/**
	 * Removes one property from the edge.
	 *
	 * @param arg0 the name of the property
	 * @return the value that was removed, or null when the edge did not have the
	 *         property
	 */
	public Object removeProperty(String arg0) {
		return propHash.remove(arg0);
	}

	/**
	 * Saves a property of the edge under the last part of its URI. An RDF number is
	 * saved as a double. Every other value is saved as it is, also a number that
	 * cannot be read, which is logged.
	 *
	 * @param propNameURI the URI of the property
	 * @param propValue   the value, which can be an RDF4J or a Jena literal
	 */
	public void setProperty(String propNameURI, Object propValue) {
		String instanceName = Utility.getInstanceName(propNameURI);

		boolean converted = false;
		// An RDF4J literal is a number when its text reads as a double.
		if (propValue instanceof org.eclipse.rdf4j.model.Literal literal
				&& RdfLiteralParser.readsAsDouble(literal.getLabel())) {
			try {
				propHash.put(instanceName, literal.doubleValue());
				converted = true;
			} catch (RuntimeException e) {
				classLogger.error("Could not read property {} on edge {} as a double", instanceName, uri, e);
			}
		}
		// A Jena literal is a number when its Java value is one. getValue fails when
		// the text does not fit the type of the literal.
		if (propValue instanceof org.apache.jena.rdf.model.Literal literal) {
			try {
				if (literal.getValue() instanceof Number number) {
					propHash.put(instanceName, number.doubleValue());
					converted = true;
				}
			} catch (RuntimeException e) {
				classLogger.error("Could not read the value of property {} on edge {}", instanceName, uri, e);
			}
		}
		// Not a number, so keep the value as it is.
		if (!converted) {
			propHash.put(instanceName, propValue);
		}
		classLogger.debug("Edge {} has property {} with value {}", uri, instanceName, propValue);
	}

	/**
	 * Saves a text property of the edge under the given name.
	 *
	 * @param propName  the name of the property
	 * @param propValue the value
	 */
	public void putProperty(String propName, String propValue) {
		propHash.put(propName, propValue);
	}

}
