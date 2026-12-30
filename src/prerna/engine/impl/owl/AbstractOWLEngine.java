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
package prerna.engine.impl.owl;

import java.io.File;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.Vector;

import org.apache.jena.vocabulary.OWL;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.eclipse.rdf4j.rio.RDFHandlerException;
import org.eclipse.rdf4j.rio.rdfxml.RDFXMLWriter;

import prerna.engine.api.IConstructWrapper;
import prerna.engine.api.IExplorable;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.rdf.RDFFileRDF4JEngine;
import prerna.masterdatabase.utility.MetamodelVertex;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.querystruct.AbstractQueryStruct;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Reads the OWL file of a database. The OWL file holds the metadata of the
 * database: its concepts, properties, relations and data types. It is stored as
 * RDF triples, which are facts of the form subject, predicate, object.
 * {@code baseDataEngine} holds the triples in memory, and the methods of this
 * class run SPARQL queries on it.
 * <p>
 * A concept is a table of a relational database, or a type of node in an RDF or
 * graph database. A property is a column of that table, or an attribute of that
 * node.
 * <p>
 * Each concept and property has these names:
 * <ul>
 * <li>The physical URI is built from the real name in the database:
 * {@code http://semoss.org/ontologies/Concept/TABLE} for a concept and
 * {@code http://semoss.org/ontologies/Relation/Contains/COLUMN/TABLE} for a
 * property. In an RDF database the URI of a property ends after the property
 * name.</li>
 * <li>The pixel URI has the same form (always with the table for a property),
 * but its names hold only characters that are safe in a pixel. It is linked to
 * the physical URI with {@link #PIXEL_RELATION_URI}.</li>
 * <li>The pixel selector is what a pixel uses. It is made from the pixel URI:
 * {@code TABLE} for a concept and {@code TABLE__COLUMN}, with two underscores,
 * for a property.</li>
 * <li>The conceptual name is plain text, and is the real name unless another
 * one was given. It is linked with {@link #CONCEPTUAL_RELATION_URI}.</li>
 * </ul>
 * <p>
 * A relation between two concepts is stored as two triples. One says that the
 * relation URI is a {@code rdfs:subPropertyOf} the base relation. The other one
 * uses the relation URI as the predicate that links the two concepts. In a
 * relational database the relation is named
 * {@code fromTable.fromColumn.toTable.toColumn}.
 * <p>
 * The engine also returns facts that it works out from the RDF Schema rules.
 * For example, the base concept is a subclass of itself, and two concepts that
 * are linked by a relation are also linked by the base relation. This is why
 * several queries filter out the base URIs.
 */
public abstract class AbstractOWLEngine implements IExplorable {

	private static final String SEMOSS_URI = "http://semoss.org/ontologies/";
	private static final String CONTAINS_BASE_URI = SEMOSS_URI + Constants.DEFAULT_RELATION_CLASS + "/Contains";
	// @formatter:off
	/** Reads the custom base URI of the instances. */
	private static final String GET_BASE_URI_FROM_OWL = "SELECT DISTINCT ?entity WHERE { "
			+ "{ <SEMOSS:ENGINE_METADATA> <CONTAINS:BASE_URI> ?entity } "
			+ "} LIMIT 1";
	// @formatter:on

	// kept as a reference for the from/to neighbor traversal queries
//	private static final String FROM_SPARQL = "SELECT DISTINCT ?entity WHERE { "
//			+ "{?rel <http://www.w3.org/2000/01/rdf-schema#subPropertyOf> <http://semoss.org/ontologies/Relation>} "
//			+ "{?entity <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept>} "
//			+ "{?x ?rel  ?y} " + "{?entity <http://www.w3.org/2000/01/rdf-schema#subClassOf>* ?x}"
//			+ "{<@nodeType@> <http://www.w3.org/2000/01/rdf-schema#subClassOf>* ?y}" + "}";
//
//	private static final String TO_SPARQL = "SELECT DISTINCT ?entity WHERE { "
//			+ "{?rel <http://www.w3.org/2000/01/rdf-schema#subPropertyOf> <http://semoss.org/ontologies/Relation>} "
//			+ "{?entity <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept>} "
//			+ "{?x ?rel ?y} " + "{<@nodeType@> <http://www.w3.org/2000/01/rdf-schema#subClassOf>* ?x}"
//			+ "{?entity <http://www.w3.org/2000/01/rdf-schema#subClassOf>* ?y}" + "}";

	private static final Logger classLogger = LogManager.getLogger(AbstractOWLEngine.class);

	// predefined URIs
	public static final String SEMOSS_URI_PREFIX = "http://semoss.org/ontologies/";
	public static final String DEFAULT_NODE_CLASS = "Concept";
	public static final String DEFAULT_RELATION_CLASS = "Relation";
	public static final String DEFAULT_PROP_CLASS = "Relation/Contains";
	/**
	 * Last part of the predicate that links a physical URI to its conceptual name.
	 */
	public static final String CONCEPTUAL_RELATION_NAME = "Conceptual";
	/** Last part of the predicate that links a physical URI to its pixel URI. */
	public static final String PIXEL_RELATION_NAME = "Pixel";
	/**
	 * Last part of the predicate that links a physical URI to its additional data
	 * type.
	 */
	public static final String ADDITIONAL_DATATYPE_NAME = "AdtlDataType";

	// since we keep making these URIs often
	public static final String BASE_NODE_URI = SEMOSS_URI_PREFIX + DEFAULT_NODE_CLASS;
	public static final String BASE_RELATION_URI = SEMOSS_URI_PREFIX + DEFAULT_RELATION_CLASS;
	public static final String BASE_PROPERTY_URI = SEMOSS_URI_PREFIX + DEFAULT_PROP_CLASS;
	public static final String CONCEPTUAL_RELATION_URI = BASE_RELATION_URI + "/" + CONCEPTUAL_RELATION_NAME;
	public static final String PIXEL_RELATION_URI = BASE_RELATION_URI + "/" + PIXEL_RELATION_NAME;
	public static final String ADDITIONAL_DATATYPE_RELATION_URI = BASE_RELATION_URI + "/" + ADDITIONAL_DATATYPE_NAME;

	/** Predicate of the triple that holds the time of the last export. */
	public static final String TIME_KEY = "ENGINE:TIME";
	/** Subject of the triple that holds the time of the last export. */
	public static final String TIME_URL = "http://semoss.org/ontologies/Concept/TimeStamp";

	// pre-bracketed <URI> fragments for embedding directly in SPARQL (typo-safe)
	protected static final String Q_SUBCLASS_OF = "<" + RDFS.SUBCLASSOF + ">";
	protected static final String Q_RDFS_DOMAIN = "<" + RDFS.DOMAIN + ">";
	protected static final String Q_RDF_TYPE = "<" + RDF.TYPE + ">";
	protected static final String Q_DATATYPE_PROPERTY = "<" + OWL.DatatypeProperty + ">";
	protected static final String Q_CONCEPT = "<" + BASE_NODE_URI + ">";
	protected static final String Q_RELATION = "<" + BASE_RELATION_URI + ">";
	protected static final String Q_CONTAINS = "<" + BASE_PROPERTY_URI + ">";
	protected static final String Q_PIXEL = "<" + PIXEL_RELATION_URI + ">";
	protected static final String Q_CONCEPTUAL = "<" + CONCEPTUAL_RELATION_URI + ">";

	/** Predicate that links a table to the name of its primary key column. */
	@Deprecated
	public static final String LEGACY_PRIM_KEY_URI = BASE_RELATION_URI + "/" + "LEGACY_PRIM_KEY";

	/** Holds the triples of the OWL file in memory and runs the queries. */
	protected RDFFileRDF4JEngine baseDataEngine = null;
	/** Id of the database that the metadata belongs to. */
	protected String engineId = null;
	/**
	 * Name of the database that the metadata belongs to, used in log messages.
	 */
	protected String engineName = null;

	/**
	 * Creates an engine that reads the metadata of one database.
	 *
	 * @param baseDataEngine the engine that holds the triples of the OWL file
	 * @param engineId       the id of the database that the metadata belongs to
	 * @param engineName     the name of the database that the metadata belongs to
	 */
	public AbstractOWLEngine(RDFFileRDF4JEngine baseDataEngine, String engineId, String engineName) {
		this.baseDataEngine = baseDataEngine;
		this.engineId = engineId;
		this.engineName = engineName;
	}

	/**
	 * Runs a SPARQL select query on the metadata. The caller closes the result.
	 *
	 * @param query the SPARQL select query
	 * @return the rows of the result
	 * @throws Exception if the query cannot be run
	 */
	public IRawSelectWrapper query(String query) throws Exception {
		return WrapperManager.getInstance().getRawWrapper(this.baseDataEngine, query);
	}

	/**
	 * Runs a SPARQL construct query on the metadata, which returns triples and not
	 * rows.
	 *
	 * @param query the SPARQL construct query
	 * @return the triples of the result
	 * @deprecated the platform does not use construct queries, and nothing replaces
	 *             this method
	 */
	@Deprecated
	public IConstructWrapper queryCW(String query) {
		return WrapperManager.getInstance().getCWrapper(this.baseDataEngine, query);
	}

	/**
	 * Finds the concepts that have a relation that ends at the given concept. Only
	 * direct neighbors are returned, {@code neighborHood} is not used.
	 */
	@Override
	public Vector<String> getFromNeighbors(String physicalNodeType, int neighborHood) {
		// BIND gives the URI of the given concept the name ?start. The next lines keep
		// only the predicates that are declared as a relation, and then find each node
		// that points to ?start with one of them.
		// @formatter:off
		String query = "SELECT DISTINCT ?node WHERE { "
				+ "BIND(<" + physicalNodeType + "> AS ?start) "
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> " + Q_RELATION + "} "
				+ "{?node ?rel ?start}"
				+ "}";
		// @formatter:on
		return Utility.getVectorOfReturn(query, baseDataEngine, true);
	}

	/**
	 * Finds the concepts that have a relation that ends at the given concept,
	 * together with the relation. The base relation is returned as a relation too,
	 * because the engine works out that every relation is also a base relation.
	 *
	 * @param physicalNodeType the physical URI of the concept where the relations
	 *                         end
	 * @param neighborHood     not used, only direct neighbors are returned
	 * @return one array for each relation: the physical URI of the other concept,
	 *         then the URI of the relation
	 */
	public Vector<String[]> getFromNeighborsWithRelation(String physicalNodeType, int neighborHood) {
		// @formatter:off
		String query = "SELECT DISTINCT ?node ?rel WHERE { "
				+ "BIND(<" + physicalNodeType + "> AS ?start) "
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> " + Q_RELATION + "} "
				+ "{?node ?rel ?start}"
				+ "}";
		// @formatter:on
		return Utility.getVectorArrayOfReturn(query, baseDataEngine, true);
	}

	/**
	 * Finds the concepts that a relation of the given concept points to. Only
	 * direct neighbors are returned, {@code neighborHood} is not used.
	 */
	@Override
	public Vector<String> getToNeighbors(String physicalNodeType, int neighborHood) {
		// the given concept is the start of the relation here, so ?node is where it
		// ends
		// @formatter:off
		String query = "SELECT DISTINCT ?node WHERE { "
				+ "BIND(<" + physicalNodeType + "> AS ?start) "
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> " + Q_RELATION + "} "
				+ "{?start ?rel ?node}"
				+ "}";
		// @formatter:on
		return Utility.getVectorOfReturn(query, baseDataEngine, true);
	}

	/**
	 * Finds the concepts that are linked to the given concept in either direction.
	 * A concept that is linked in both directions is in the list two times.
	 */
	@Override
	public Vector<String> getNeighbors(String nodeType, int neighborHood) {
		Vector<String> from = getFromNeighbors(nodeType, 0);
		Vector<String> to = getToNeighbors(nodeType, 0);
		from.addAll(to);
		return from;
	}

	/**
	 * Writes all triples of the metadata as RDF/XML text. An error is logged, and
	 * the text that was written up to then is returned.
	 */
	@Override
	public String getOWLDefinition() {
		StringWriter output = new StringWriter();
		try {
			baseDataEngine.getRc().export(new RDFXMLWriter(output));
		} catch (RepositoryException re) {
			classLogger.error("Failed to export OWL definition from the base data engine", re);
		} catch (RDFHandlerException e) {
			classLogger.error("Failed to serialize OWL definition to RDF/XML", e);
		}
		return output.toString();
	}

	/**
	 * Returns null, because this class works on the loaded triples and does not
	 * know the path of the file.
	 */
	@Override
	public String getOwlFilePath() {
		return null;
	}

	/**
	 * Does nothing, because this class works on the loaded triples and does not use
	 * the path of the file.
	 */
	@Override
	public void setOwlFilePath(String owlFilePath) {
	}

	/**
	 * Does nothing in this class.
	 */
	@Override
	public void commitOWL() {
	}

	/**
	 * Does nothing, because an OWL engine has no properties of its own.
	 */
	@Override
	public void addProperty(String key, String value) {
	}

	/**
	 * Returns null, because an OWL engine has no properties of its own.
	 */
	@Override
	public String getProperty(String key) {
		return null;
	}

	/**
	 * Returns null, because an OWL engine does not run insight queries.
	 */
	@Override
	public Vector<String> executeInsightQuery(String sparqlQuery, boolean isDbQuery) {
		return null;
	}

	/**
	 * Reads the start of the URIs that are used for the instances of a concept.
	 * Returns the custom one that is stored in the OWL file, or
	 * {@code Constants.CONCEPT_URI} when there is none.
	 */
	@Override
	public String getNodeBaseUri() {
		String baseUri = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(this.baseDataEngine,
				GET_BASE_URI_FROM_OWL)) {
			if (wrapper.hasNext()) {
				IHeadersDataRow data = wrapper.next();
				baseUri = data.getRawValues()[0] + "";
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}

		// no custom base URI is stored, or the query failed
		if (baseUri == null) {
			baseUri = Constants.CONCEPT_URI;
		}
		return baseUri;
	}

	/**
	 * Lists all concepts of the database.
	 *
	 * @return the physical URIs of the concepts
	 */
	public Vector<String> getConcepts() {
		// the filter is needed because the base concept is a subclass of itself
		// @formatter:off
		String query = "SELECT ?concept WHERE { "
				+ "{?concept " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " }"
				+ " Filter(?concept != " + Q_CONCEPT + ") "
				+ "}";
		// @formatter:on
		return Utility.getVectorOfReturn(query, baseDataEngine, true);
	}

	/**
	 * Runs a select query on the triples of the metadata. The result is the raw
	 * result of the RDF library, or null when the query fails.
	 */
	@Override
	public Object execOntoSelectQuery(String query) {
		classLogger.debug("Running select query on base data engine of {}", this.engineName);
		classLogger.debug("Query is {}", query);
		return this.baseDataEngine.execQuery(query);
	}

	/**
	 * Runs a SPARQL update that adds triples to the metadata.
	 *
	 * @param query the SPARQL insert query
	 */
	public void ontoInsertData(String query) {
		classLogger.debug("Running insert query on base data engine of {}", this.engineName);
		classLogger.debug("Query is {}", query);
		baseDataEngine.insertData(query);
	}

	/**
	 * Runs a SPARQL update that removes triples from the metadata.
	 *
	 * @param query the SPARQL delete query
	 */
	public void ontoRemoveData(String query) {
		classLogger.debug("Running update query on base data engine of {}", this.engineName);
		classLogger.debug("Query is {}", query);
		baseDataEngine.removeData(query);
	}

	/**
	 * Reads the data type of a concept or property. The value has the prefix that
	 * it is stored with, for example {@code TYPE:INT}. Returns null when no type is
	 * stored or the query fails.
	 */
	@Override
	public String getDataTypes(String uri) {
		// rdfs:Class is used as the predicate that links a concept or property to its
		// data type
		// @formatter:off
		String query = "SELECT DISTINCT ?TYPE WHERE { "
				+ "{<" + uri + "> <" + RDFS.CLASS.toString() + "> ?TYPE} "
				+ "}";
		// @formatter:on
		String dataType = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine, query)) {
			if (wrapper.hasNext()) {
				dataType = wrapper.next().getValues()[0].toString();
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}

		return dataType;
	}

	/**
	 * Reads the data types of several concepts and properties, or of all of them
	 * when no URI is given. The values have the prefix that they are stored with,
	 * for example {@code TYPE:INT}. The keys of the map are the last part of each
	 * URI, which is the table name for a property URI of the form
	 * {@code COLUMN/TABLE}.
	 */
	@Override
	public Map<String, String> getDataTypes(String... uris) {
		// builds the list of URIs in the form that BINDINGS expects: (<uri1>)(<uri2>)
		StringBuilder bindBuilder = new StringBuilder();
		for (String uri : uris) {
			bindBuilder.append("(<").append(uri).append(">)");
		}
		// @formatter:off
		String query = "SELECT DISTINCT ?NODE ?TYPE WHERE { "
				+ "{?NODE <" + RDFS.CLASS.toString() + "> ?TYPE} "
				+ "} ";
		// @formatter:on
		// BINDINGS limits ?NODE to the given URIs. Without it the query returns every
		// data type.
		String bindings = bindBuilder.toString();
		if (!bindings.isEmpty()) {
			query += "BINDINGS ?NODE {" + bindings + "}";
		}
		// getValues returns only the last part of a URI, so that is what the map holds
		Map<String, String> retMap = new HashMap<>();

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine, query)) {
			while (wrapper.hasNext()) {
				Object[] row = wrapper.next().getValues();
				String node = row[0].toString();
				String type = row[1].toString();
				retMap.put(node, type);
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}

		return retMap;
	}

	/**
	 * Reads the additional data type of a concept or property, without the
	 * {@code ADTLTYPE:} prefix that it is stored with. Returns null when none is
	 * stored or the query fails.
	 */
	@Override
	public String getAdtlDataTypes(String uri) {
		// @formatter:off
		String query = "SELECT DISTINCT ?ADTLTYPE WHERE { "
				+ "{<" + uri + "> <" + ADDITIONAL_DATATYPE_RELATION_URI + "> ?ADTLTYPE} "
				+ "}";
		// @formatter:on

		String adtlType = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine, query)) {
			if (wrapper.hasNext()) {
				IHeadersDataRow row = wrapper.next();
				adtlType = row.getValues()[0].toString().replace("ADTLTYPE:", "");
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}

		return adtlType;
	}

	/**
	 * Reads the additional data types of several concepts and properties, or of all
	 * of them when no URI is given. The values do not have the {@code ADTLTYPE:}
	 * prefix that they are stored with. The keys of the map are the last part of
	 * each URI, which is the table name for a property URI of the form
	 * {@code COLUMN/TABLE}.
	 */
	@Override
	public Map<String, String> getAdtlDataTypes(String... uris) {
		// builds the list of URIs in the form that BINDINGS expects: (<uri1>)(<uri2>)
		StringBuilder bindBuilder = new StringBuilder();
		for (String uri : uris) {
			bindBuilder.append("(<").append(uri).append(">)");
		}
		// @formatter:off
		String query = "SELECT DISTINCT ?NODE ?ADTLTYPE WHERE { "
				+ "{?NODE <" + ADDITIONAL_DATATYPE_RELATION_URI + "> ?ADTLTYPE} "
				+ "} ";
		// @formatter:on
		// BINDINGS limits ?NODE to the given URIs. Without it the query returns every
		// additional data type.
		String bindings = bindBuilder.toString();
		if (!bindings.isEmpty()) {
			query += "BINDINGS ?NODE {" + bindings + "}";
		}
		// getValues returns only the last part of a URI, so that is what the map holds
		Map<String, String> retMap = new HashMap<>();

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine, query)) {
			while (wrapper.hasNext()) {
				Object[] row = wrapper.next().getValues();
				String node = row[0].toString();
				String type = row[1].toString();
				if (type != null && !type.equals("")) {
					type = type.replace("ADTLTYPE:", "");
					retMap.put(node, type);
				}
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}

		return retMap;
	}

	/**
	 * Reads the concepts, properties and relations in the form that draws the
	 * metamodel. The key {@code nodes} holds one {@link MetamodelVertex} for each
	 * concept with the names of its properties. The key {@code edges} holds one map
	 * for each relation with the keys {@code source}, {@code target} and
	 * {@code rel}. When a query fails, the error is logged and that part has only
	 * what was read before.
	 */
	@Override
	public Map<String, Object[]> getMetamodel() {
		// sorted by the name of the concept
		Map<String, MetamodelVertex> tableToVert = new TreeMap<>();

		// The first query returns one row for each concept and property. The OPTIONAL
		// part keeps a concept that has no property. Its ?property is then empty.
		// @formatter:off
		String getSelectorsInformation = "SELECT DISTINCT ?concept ?property WHERE { "
				+ "{?concept " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " }"
				+ "OPTIONAL {"
				+ "{?property " + Q_RDF_TYPE + " <" + CONTAINS_BASE_URI + "> } "
				+ "{?concept <" + OWL.DatatypeProperty.toString() + "> ?property } "
				+ "}" // END OPTIONAL
				+ "}"; // END WHERE
		// @formatter:on

		// execute the query and loop through and add the nodes and props
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine,
				getSelectorsInformation)) {
			while (wrapper.hasNext()) {
				IHeadersDataRow hrow = wrapper.next();
				Object[] raw = hrow.getRawValues();
				// the base concept is a subclass of itself, but it is not a table
				if (raw[0].toString().equals(BASE_NODE_URI)) {
					continue;
				}

				// the last part of the URI is the name of the concept
				String concept = Utility.getInstanceName(raw[0].toString());
				Object property = raw[1];

				if (!tableToVert.containsKey(concept)) {
					MetamodelVertex vert = new MetamodelVertex(concept);
					tableToVert.put(concept, vert);
				}

				// for a URI that ends with COLUMN/TABLE, the class name is the column
				if (property != null && !property.toString().isEmpty()) {
					tableToVert.get(concept).addProperty(Utility.getClassName(property.toString()));
				}
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}

		List<Map<String, String>> relationships = new ArrayList<>();

		// The second query returns the relations. Both ends must be concepts, and ?rel
		// must be declared as a relation. The last two lines read the conceptual names
		// of both ends.
		// @formatter:off
		String getRelationshipsInformation = "SELECT DISTINCT ?fromConceptualConcept ?rel ?toConceptualConcept WHERE { "
				+ "{?fromConcept " + Q_SUBCLASS_OF + " " + Q_CONCEPT + "} "
				+ "{?toConcept " + Q_SUBCLASS_OF + " " + Q_CONCEPT + "} "
				+ "{?rel <" + RDFS.SUBPROPERTYOF.toString() + "> " + Q_RELATION + "} "
				+ "{?fromConcept ?rel ?toConcept} "
				+ "{?fromConcept " + Q_CONCEPTUAL + " ?fromConceptualConcept }"
				+ "{?toConcept " + Q_CONCEPTUAL + " ?toConceptualConcept }"
				+ "}"; // END WHERE
		// @formatter:on

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine,
				getRelationshipsInformation)) {
			while (wrapper.hasNext()) {
				IHeadersDataRow hrow = wrapper.next();
				Object[] row = hrow.getValues();

				// every relation is also a base relation, so the row for the base one is
				// skipped
				if (hrow.getRawValues()[1].toString().equals(BASE_RELATION_URI)) {
					continue;
				}

				String fromConcept = row[0].toString();
				String rel = row[1].toString();
				String toConcept = row[2].toString();

				Map<String, String> edgeMap = new TreeMap<>();
				edgeMap.put("source", fromConcept);
				edgeMap.put("target", toConcept + "");
				edgeMap.put("rel", rel);
				relationships.add(edgeMap);
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}

		Map<String, Object[]> retObj = new HashMap<>();
		retObj.put("nodes", tableToVert.values().toArray());
		retObj.put("edges", relationships.toArray());
		return retObj;
	}

	/**
	 * Returns null, because this class does not know the file that holds the
	 * positions of the metamodel.
	 */
	@Override
	public File getOwlPositionFile() {
		return null;
	}

	/**
	 * Returns null, because an OWL engine is queried with SPARQL text and not with
	 * a query struct.
	 */
	@Override
	public IQueryInterpreter getQueryInterpreter() {
		return null;
	}

	/**
	 * Always returns true, because this engine is only used for metadata.
	 */
	@Override
	public boolean isBasic() {
		return true;
	}

	/**
	 * Does nothing, because {@link #isBasic()} is always true for this engine.
	 */
	@Override
	public void setBasic(boolean isBasic) {
		// this is always basic - used only for OWL
	}

	/**
	 * Lists the pixel names of all concepts.
	 */
	@Override
	public List<String> getPixelConcepts() {
		// the last argument of getVectorOfReturn is false, which returns the last part
		// of each URI and not the full URI
		// @formatter:off
		String query = "SELECT ?pixelName WHERE {"
				+ " {?concept " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " }"
				+ " {?concept " + Q_PIXEL + " ?pixelName }"
				+ " }";
		// @formatter:on
		return Utility.getVectorOfReturn(query, baseDataEngine, false);
	}

	/**
	 * Lists the pixel selectors of a concept: the concept itself when it holds
	 * data, and then each property as {@code TABLE__COLUMN}.
	 */
	@Override
	public List<String> getPixelSelectors(String conceptPixelName) {
		// First the concept itself. A concept that only names a table, like in a
		// relational database, is marked with rdfs:domain "noData" and is left out
		// here.
		// @formatter:off
		String query = "SELECT DISTINCT ?pixelName WHERE { "
				+ " BIND(<" + BASE_NODE_URI + "/" + conceptPixelName + "> as ?concept) "
				+ " {?concept " + Q_PIXEL + " ?pixelName }"
				+ " FILTER NOT EXISTS {?concept " + Q_RDFS_DOMAIN + " \"noData\" }"
				+ " }";
		// @formatter:on
		Vector<String> retArr = Utility.getVectorOfReturn(query, baseDataEngine, false);
		// Then the properties, which always hold data. The pixel URI of a property ends
		// with COLUMN/TABLE. The full URI is read here so that the column can be taken
		// from it below.
		// @formatter:off
		query = "SELECT DISTINCT ?pixelName WHERE { "
				+ " BIND(<" + BASE_NODE_URI + "/" + conceptPixelName + "> as ?concept) "
				+ " {?concept " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " } "
				+ " {?property " + Q_RDF_TYPE + " " + Q_CONTAINS + "} "
				+ " {?concept " + Q_DATATYPE_PROPERTY + " ?property} "
				+ " {?property " + Q_PIXEL + " ?pixelName}"
				+ " }";
		// @formatter:on
		Vector<String> pArr = Utility.getVectorOfReturn(query, baseDataEngine, true);
		for (String p : pArr) {
			// the class name of a URI is the part before the last one, here the column
			retArr.add(conceptPixelName + "__" + Utility.getClassName(p));
		}

		return retArr;
	}

	/**
	 * Lists the selectors of the properties of a concept, without the concept
	 * itself. Each selector is the given concept name, two underscores and the last
	 * part of the pixel URI of the property.
	 */
	@Override
	public List<String> getPropertyPixelSelectors(String conceptPixelName) {
		// A property belongs to the concept when owl:DatatypeProperty links the two.
		// The false argument below returns the last part of each pixel URI.
		// @formatter:off
		String query = "SELECT DISTINCT ?pixelName WHERE { "
				+ " BIND(<" + BASE_NODE_URI + "/" + conceptPixelName + "> as ?concept) "
				+ " {?concept " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " } "
				+ " {?property " + Q_RDF_TYPE + " " + Q_CONTAINS + "} "
				+ " {?concept " + Q_DATATYPE_PROPERTY + " ?property} "
				+ " {?property " + Q_PIXEL + " ?pixelName}"
				+ " }";
		// @formatter:on
		List<String> retArr = new ArrayList<>();
		Vector<String> pArr = Utility.getVectorOfReturn(query, baseDataEngine, false);
		for (String p : pArr) {
			retArr.add(conceptPixelName + "__" + p);
		}

		return retArr;
	}

	/**
	 * Lists the physical URIs of all concepts.
	 */
	@Override
	public List<String> getPhysicalConcepts() {
		// the filter is needed because the base concept is a subclass of itself
		// @formatter:off
		String query = "SELECT ?concept WHERE {"
				+ "{?concept " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " }"
				+ "Filter(?concept != " + Q_CONCEPT + ")"
				+ "}";
		// @formatter:on
		return Utility.getVectorOfReturn(query, baseDataEngine, true);
	}

	/**
	 * Lists the relations between the concepts. Each array holds the physical URI
	 * of the start concept, the physical URI of the end concept and the URI of the
	 * relation, in this order.
	 */
	@Override
	public List<String[]> getPhysicalRelationships() {
		// Both ends must be concepts, and ?rel must be declared as a relation. The
		// filters remove the links that the engine works out by itself, such as the one
		// with the base relation.
		// @formatter:off
		String query = "SELECT DISTINCT ?start ?end ?rel WHERE { "
				+ "{?start " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " }"
				+ "{?end " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " }"
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> " + Q_RELATION + "} "
				+ "{?start ?rel ?end}"
				+ "Filter(?rel != <" + RDFS.SUBPROPERTYOF + ">)"
				+ "Filter(?rel != " + Q_RELATION + ")"
				+ "}";
		// @formatter:on
		return Utility.getVectorArrayOfReturn(query, baseDataEngine, true);
	}

	/**
	 * Lists the physical URIs of the properties of a concept.
	 */
	@Override
	public List<String> getPropertyUris4PhysicalUri(String physicalUri) {
		// @formatter:off
		String query = "SELECT DISTINCT ?property WHERE { "
				+ "BIND(<" + physicalUri + "> AS ?concept) "
				+ "{?concept " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " } "
				// + "{?property " + Q_RDF_TYPE + " " + Q_CONTAINS + "} "
				+ "{?concept " + Q_DATATYPE_PROPERTY + " ?property} "
				+ "}";
		// @formatter:on
		return Utility.getVectorOfReturn(query, baseDataEngine, true);
	}

	/**
	 * Finds the physical URI for a pixel selector. The selector is {@code TABLE}
	 * for a concept or {@code TABLE__COLUMN} for a property. Returns null when
	 * nothing matches.
	 */
	@Override
	public String getPhysicalUriFromPixelSelector(String pixelSelector) {
		String semossConceptName = pixelSelector;
		String semossPropertyName = null;
		// two underscores separate the table from the column
		if (semossConceptName.contains("__")) {
			String[] split = pixelSelector.split("__");
			semossConceptName = split[0];
			semossPropertyName = split[1];

			// the placeholder stands for the table itself, so the selector is a concept
			if (semossPropertyName.equals(AbstractQueryStruct.PRIM_KEY_PLACEHOLDER)) {
				semossPropertyName = null;
			}
		}

		String query = null;
		if (semossPropertyName == null) {
			// A concept: build its pixel URI and find the physical URI that is linked to
			// it.
			// @formatter:off
			query = "SELECT DISTINCT ?concept WHERE { "
					+ " BIND(<" + BASE_NODE_URI + "/" + semossConceptName + "> as ?pixelName) "
					+ " {?concept " + Q_PIXEL + " ?pixelName } "
					+ " }";
			// @formatter:on
		} else {
			// A property: the pixel URI has the column before the table, which is the
			// reverse of the order in the selector.
			// @formatter:off
			query = "SELECT DISTINCT ?property WHERE { "
					+ " BIND(<" + BASE_PROPERTY_URI + "/" + semossPropertyName + "/" + semossConceptName + "> as ?pixelName) "
					+ " {?property " + Q_PIXEL + " ?pixelName } "
					+ " }";
			// @formatter:on
		}

		List<String> retArr = Utility.getVectorOfReturn(query, baseDataEngine, true);
		if (!retArr.isEmpty()) {
			return retArr.get(0);
		}
		return null;
	}

	/**
	 * Finds the pixel URI for the physical URI of a concept or property. Returns
	 * null when there is none.
	 * <p>
	 * The answer is only certain when the physical URI is unique. In an RDF
	 * database it may not be:
	 * {@code http://semoss.org/ontologies/Relation/Contains/Description} has no
	 * concept in it, so it can belong to several concepts and have a pixel URI for
	 * each of them. The first one is returned then. Use
	 * {@link #getConceptPixelUriFromPhysicalUri(String)} for a concept, and
	 * {@link #getPropertyPixelUriFromPhysicalUri(String, String)} for a property of
	 * a known concept.
	 */
	@Override
	@Deprecated
	public String getPixelUriFromPhysicalUri(String physicalUri) {
		// @formatter:off
		String query = "SELECT DISTINCT ?pixel WHERE { "
				+ " BIND(<" + physicalUri + "> as ?physicalUri) "
				+ " {?physicalUri " + Q_PIXEL + " ?pixel } "
				+ " }";
		// @formatter:on
		List<String> retArr = Utility.getVectorOfReturn(query, baseDataEngine, true);
		if (!retArr.isEmpty()) {
			if (retArr.size() > 1) {
				classLogger.debug("UGH... WHY ARE YOU NOT UNIQUE AS PHYSICAL!!! {}", physicalUri);
			}
			return retArr.get(0);
		}
		return null;
	}

	/**
	 * Finds the pixel URI for the physical URI of a concept. Returns null when the
	 * URI is not a concept or has no pixel URI.
	 */
	@Override
	public String getConceptPixelUriFromPhysicalUri(String conceptPhysicalUri) {
		// @formatter:off
		String query = "SELECT DISTINCT ?pixel WHERE { "
				+ " BIND(<" + conceptPhysicalUri + "> as ?physicalUri) "
				+ " {?physicalUri " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " }"
				+ " {?physicalUri " + Q_PIXEL + " ?pixel } "
				+ " }";
		// @formatter:on
		List<String> retArr = Utility.getVectorOfReturn(query, baseDataEngine, true);
		if (!retArr.isEmpty()) {
			if (retArr.size() > 1) {
				classLogger.debug("UGH... WHY ARE YOU NOT UNIQUE AS PHYSICAL!!! {}", conceptPhysicalUri);
			}
			return retArr.get(0);
		}
		return null;
	}

	/**
	 * Finds the pixel URI of a property that belongs to the given concept. The
	 * concept is needed because in an RDF database several concepts can share the
	 * physical URI of a property, see {@link #getPixelUriFromPhysicalUri(String)}.
	 * Returns null when nothing matches.
	 */
	@Override
	public String getPropertyPixelUriFromPhysicalUri(String conceptPhysicalUri, String propertyPhysicalUri) {
		// The property must belong to the concept. The query returns every pixel URI of
		// the property, and the pixel URI of the concept to compare them with.
		// @formatter:off
		String query = "SELECT DISTINCT ?pixel ?parentPixel WHERE { "
				+ " BIND(<" + propertyPhysicalUri + "> as ?propertyPhysicalUri) "
				+ " BIND(<" + conceptPhysicalUri + "> as ?conceptPhysicalUri) "
				+ " {?conceptPhysicalUri " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " }"
				+ " {?conceptPhysicalUri " + Q_PIXEL + " ?parentPixel } "
				+ " {?propertyPhysicalUri " + Q_RDF_TYPE + " " + Q_CONTAINS + "} "
				+ "	{?conceptPhysicalUri " + Q_DATATYPE_PROPERTY + " ?propertyPhysicalUri} "
				+ " {?propertyPhysicalUri " + Q_PIXEL + " ?pixel } "
				+ " }";
		// @formatter:on

		String pixelUri = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine, query)) {
			String conceptName = null;
			if (wrapper.hasNext()) {
				Object[] raw = wrapper.next().getRawValues();
				String propPixel = raw[0].toString();
				String parentPixel = raw[1].toString();
				// a pixel URI of a property ends with the name of its concept, so the right one
				// ends with the same name as the pixel URI of the concept
				conceptName = Utility.getInstanceName(parentPixel);
				if (Utility.getInstanceName(propPixel).equals(conceptName)) {
					pixelUri = propPixel;
				}
			}
			// the first row belongs to another concept, so look at the other rows
			if (pixelUri == null) {
				classLogger.debug("UGH... WHY ARE YOU NOT UNIQUE AS PHYSICAL!!! {} ::: {}", conceptPhysicalUri,
						propertyPhysicalUri);
				while (wrapper.hasNext()) {
					Object[] raw = wrapper.next().getRawValues();
					String propPixel = raw[0].toString();
					if (Utility.getInstanceName(propPixel).equals(conceptName)) {
						pixelUri = propPixel;
						break;
					}
				}
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}
		return pixelUri;
	}

	/**
	 * Builds the pixel selector for the physical URI of a concept or property:
	 * {@code TABLE} for a concept and {@code TABLE__COLUMN} for a property. Returns
	 * null when the URI is unknown.
	 */
	@Override
	public String getPixelSelectorFromPhysicalUri(String physicalUri) {
		// The URI can be a concept or a property. Each half of the UNION tests one of
		// them and sets ?type to tell which half gave the row.
		// @formatter:off
		String query = "SELECT DISTINCT ?pixel ?type WHERE { "
				+ " {"
				+ " BIND(\"concept\" as ?type) "
				+ " BIND(<" + physicalUri + "> as ?physicalUri) "
				+ " {?physicalUri " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " }"
				+ " {?physicalUri " + Q_PIXEL + " ?pixel } "
				+ " }"
				+ " UNION "
				+ "	{"
				+ " BIND(\"property\" as ?type) "
				+ " BIND(<" + physicalUri + "> as ?physicalUri) "
				+ " {?physicalUri " + Q_RDF_TYPE + " " + Q_CONTAINS + " }"
				+ " {?physicalUri " + Q_PIXEL + " ?pixel } "
				+ "	}"
				+ " }";
		// @formatter:on

		String pixelSelector = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine, query)) {
			if (wrapper.hasNext()) {
				Object[] raw = wrapper.next().getRawValues();
				if (raw[1].toString().contains("concept")) {
					pixelSelector = Utility.getInstanceName(raw[0].toString());
				} else {
					// the pixel URI of a property ends with COLUMN/TABLE
					String parent = Utility.getInstanceName(raw[0].toString());
					String child = Utility.getClassName(raw[0].toString());
					pixelSelector = parent + "__" + child;
				}
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}

		return pixelSelector;
	}

	/**
	 * Reads the conceptual name of a concept or property. Returns null when none is
	 * stored.
	 */
	@Override
	public String getConceptualName(String physicalUri) {
		// @formatter:off
		String query = "SELECT DISTINCT ?conceptual WHERE { "
				+ "BIND(<" + physicalUri + "> AS ?uri) "
				+ "{?uri <" + CONCEPTUAL_RELATION_URI + "> ?conceptual } "
				+ "}";
		// @formatter:on

		String conceptualName = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine, query)) {
			if (wrapper.hasNext()) {
				conceptualName = wrapper.next().getValues()[0].toString();
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}
		return conceptualName;
	}

	/**
	 * Reads the logical names of a concept or property, which are other names for
	 * it. They are sorted by name. The set is empty when there are none.
	 */
	@Override
	public Set<String> getLogicalNames(String physicalUri) {
		// logical names are stored with the predicate owl:sameAs
		// @formatter:off
		String query = "SELECT DISTINCT ?logical WHERE { "
				+ "BIND(<" + physicalUri + "> AS ?uri) "
				+ "{?uri <" + OWL.sameAs.toString() + "> ?logical } "
				+ "}";
		// @formatter:on

		Set<String> logicals = new TreeSet<>();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine, query)) {
			while (wrapper.hasNext()) {
				logicals.add(wrapper.next().getValues()[0].toString());
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}

		return logicals;
	}

	/**
	 * Reads the description of a concept or property. Returns null when none is
	 * stored.
	 */
	@Override
	public String getDescription(String physicalUri) {
		// the description is stored with the predicate rdfs:comment
		// @formatter:off
		String query = "SELECT DISTINCT ?description WHERE { "
				+ "BIND(<" + physicalUri + "> AS ?uri) "
				+ "{?uri <" + RDFS.COMMENT.toString() + "> ?description } "
				+ "}";
		// @formatter:on

		String description = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine, query)) {
			if (wrapper.hasNext()) {
				description = wrapper.next().getValues()[0].toString();
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}

		return description;
	}

	/**
	 * Reads the name of the primary key column that is stored for a table. It is
	 * used for a selector that names a table without a column. Returns null when
	 * none is stored.
	 */
	@Override
	@Deprecated
	public String getLegacyPrimKey4Table(String physicalUri) {
		// @formatter:off
		String query = "SELECT DISTINCT ?value WHERE { "
				+ "BIND(<" + physicalUri + "> AS ?uri) "
				+ "{?uri <" + LEGACY_PRIM_KEY_URI + "> ?value } "
				+ "}";
		// @formatter:on

		String primKey = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine, query)) {
			if (wrapper.hasNext()) {
				primKey = wrapper.next().getValues()[0].toString();
			}
		} catch (Exception e) {
			classLogger.error("Error executing OWL query on engine {}", this.engineName, e);
		}

		return primKey;
	}
}