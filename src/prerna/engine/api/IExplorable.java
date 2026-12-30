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
package prerna.engine.api;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Vector;

import prerna.auth.AccessPermissionEnum;
import prerna.engine.impl.rdf.RDFFileRDF4JEngine;
import prerna.logging.IgnoreEngineLogging;
import prerna.query.interpreters.IQueryInterpreter;

/**
 * Answers questions about the metadata of a database: its concepts, their
 * properties, and the relations between them. A concept is a table of a
 * relational database, or a type of node in an RDF or graph database. A
 * property is a column of that table, or an attribute of that node. The
 * metadata is stored as RDF triples in the OWL file of the database.
 * <p>
 * A concept or property has more than one name, and each method says which one
 * it takes:
 * <ul>
 * <li>The physical URI is built from the real name in the database.
 * {@code http://semoss.org/ontologies/Concept/TABLE} is a concept, and
 * {@code http://semoss.org/ontologies/Relation/Contains/COLUMN/TABLE} is a
 * property.</li>
 * <li>The pixel URI has the same form, with names that are safe to use in a
 * pixel.</li>
 * <li>The pixel selector is what a pixel uses: {@code TABLE} for a concept, and
 * {@code TABLE__COLUMN}, with two underscores, for a property.</li>
 * <li>The conceptual name is the name to show, as plain text.</li>
 * </ul>
 * <p>
 * A database without an OWL file has no metadata, and the methods that read it
 * return null.
 */
public interface IExplorable {

	/**
	 * Finds the concepts that have a relation that ends at the given concept.
	 *
	 * @param nodeType     the physical URI of the concept
	 * @param neighborHood how many relations away to look; the databases of the
	 *                     platform return only the direct neighbors, whatever the
	 *                     number is
	 * @return the physical URIs of the concepts, or null when the database has no
	 *         metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	Vector<String> getFromNeighbors(String nodeType, int neighborHood);

	/**
	 * Finds the concepts that a relation of the given concept points to.
	 *
	 * @param nodeType     the physical URI of the concept
	 * @param neighborHood how many relations away to look; the databases of the
	 *                     platform return only the direct neighbors, whatever the
	 *                     number is
	 * @return the physical URIs of the concepts, or null when the database has no
	 *         metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	Vector<String> getToNeighbors(String nodeType, int neighborHood);

	/**
	 * Finds the concepts that are linked to the given concept in either direction:
	 * the ones of {@link #getFromNeighbors(String, int)} and then the ones of
	 * {@link #getToNeighbors(String, int)}.
	 *
	 * @param nodeType     the physical URI of the concept
	 * @param neighborHood how many relations away to look; the databases of the
	 *                     platform return only the direct neighbors, whatever the
	 *                     number is
	 * @return the physical URIs of the concepts, or null when the database has no
	 *         metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	Vector<String> getNeighbors(String nodeType, int neighborHood);

	/**
	 * Gets the path of the OWL file, which stores the metadata.
	 *
	 * @return the path, or null when none is set
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getOwlFilePath();

	/**
	 * Sets the path of the OWL file and loads the metadata from it.
	 *
	 * @param owlFilePath the path of the file
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.OWNER)
	void setOwlFilePath(String owlFilePath);

	/**
	 * Gets the file that stores where each concept is drawn in the picture of the
	 * metamodel. It is next to the OWL file, and may not exist.
	 *
	 * @return the file
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	File getOwlPositionFile();

	/**
	 * Checks whether this is a basic database, which the platform opens without the
	 * folders and metadata of a cataloged one. The database that holds the insights
	 * of a project is an example.
	 *
	 * @return true for a basic database
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	boolean isBasic();

	/**
	 * Sets whether this is a basic database. This must be set before the database
	 * opens, because it decides what is loaded.
	 *
	 * @param isBasic true for a basic database
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.OWNER)
	void setBasic(boolean isBasic);

	/**
	 * Gets the whole metadata as the text of an OWL file.
	 *
	 * @return the text in the RDF/XML format, or null when the database has no
	 *         metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getOWLDefinition();

	/**
	 * Gets the engine that holds the metadata in memory. It is an RDF engine with
	 * the triples of the OWL file, whatever the kind of this database is.
	 *
	 * @return the engine, or null when the database has no metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(value = AccessPermissionEnum.READ_ONLY, projectCode = AccessPermissionEnum.EDIT)
	RDFFileRDF4JEngine getBaseDataEngine();

	/**
	 * Sets the engine that holds the metadata. The methods that read the metadata
	 * use it from then on.
	 *
	 * @param baseDataEngine the engine with the triples of the OWL file
	 */
	@IgnoreEngineLogging
	@EngineAccess(value = AccessPermissionEnum.EDIT, projectCode = AccessPermissionEnum.OWNER)
	void setBaseDataEngine(RDFFileRDF4JEngine baseDataEngine);

	/**
	 * Commits the changes to the metadata in the engine that holds it.
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.EDIT)
	void commitOWL();

	/**
	 * Adds a setting to this database, or replaces its value. The setting is kept
	 * in memory and is not written to the file of the database.
	 *
	 * @param key   the name of the setting
	 * @param value the value of the setting
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.OWNER)
	void addProperty(String key, String value);

	/**
	 * Gets a setting of this database.
	 *
	 * @param key the name of the setting
	 * @return the value, or null when there is none
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.OWNER)
	String getProperty(String key);

	/**
	 * Creates the interpreter that turns a query structure into a query in the
	 * language of this database.
	 *
	 * @return a new interpreter with no query structure set
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	IQueryInterpreter getQueryInterpreter();

	// REFAC: Change this to engine
	/**
	 * Runs a query on the engine that holds the metadata, and not on the data
	 * itself.
	 *
	 * @param query the SPARQL query
	 * @return the result in the form of the RDF4J library, such as a
	 *         {@code TupleQueryResult} for a select query, or null when the query
	 *         fails; the caller closes it
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	Object execOntoSelectQuery(String query);

	/**
	 * Runs a query and collects the first value of each row as text, with the full
	 * URI for a node. A failure is logged and not thrown.
	 *
	 * @param sparqlQuery the query
	 * @param isDbQuery   true to query the data of this database, false to query
	 *                    its metadata
	 * @return the values, in the order of the rows
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	Vector<String> executeInsightQuery(String sparqlQuery, boolean isDbQuery);

	/**
	 * Gets the start of the URIs that the instances of a concept have in this
	 * database. The metadata can define one, and the default is
	 * {@code http://semoss.org/ontologies/Concept/}.
	 *
	 * @return the start of the URIs
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getNodeBaseUri();

	// REFAC: Change this to engine - this should be local master
	/**
	 * Gets the data type of a concept or property. The value has the prefix that it
	 * is stored with, for example {@code TYPE:INT}.
	 *
	 * @param uri the physical URI of the concept or property
	 * @return the data type, or null when none is stored
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getDataTypes(String uri);

	// REFAC: Change this to engine - this should be local master
	/**
	 * Gets the data types of several concepts and properties. The values have the
	 * prefix that they are stored with, for example {@code TYPE:INT}.
	 *
	 * @param uris the physical URIs, or none to get every data type
	 * @return the data types; each key is the last part of the URI, which is the
	 *         table for a property URI that ends in {@code COLUMN/TABLE}
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	Map<String, String> getDataTypes(String... uris);

	/**
	 * Gets the additional data type of a concept or property. It says more about
	 * the values than the data type does, such as the format of a date.
	 *
	 * @param uri the physical URI of the concept or property
	 * @return the additional data type, or null when none is stored
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getAdtlDataTypes(String uri);

	/**
	 * Gets the additional data types of several concepts and properties.
	 *
	 * @param uris the physical URIs, or none to get every additional data type
	 * @return the additional data types; each key is the last part of the URI,
	 *         which is the table for a property URI that ends in
	 *         {@code COLUMN/TABLE}
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	Map<String, String> getAdtlDataTypes(String... uris);

	// REFAC: Change this to engine - this should be local master
	/**
	 * Gets the whole metamodel, in the form that draws it.
	 *
	 * @return the concepts with their properties as {@code nodes}, and the
	 *         relations as {@code edges}, each a map with a {@code source},
	 *         {@code target} and {@code rel}; or null when the database has no
	 *         metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	Map<String, Object[]> getMetamodel();

	//////////////////////////////////////////////////////////////////////////////////////////////

	// The methods below work with the pixel names of concepts and properties. The
	// physical URI and the pixel URI of an item are both unique within a database,
	// so one can be looked up from the other.
	/**
	 * Gets the pixel names of all the concepts.
	 *
	 * @return the names, or null when the database has no metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	List<String> getPixelConcepts();

	/**
	 * Gets the pixel selectors of a concept. The properties are in the
	 * {@code TABLE__COLUMN} format. The concept itself comes first when it holds
	 * data, which is the case in an RDF or graph database but not for the table of
	 * a relational database. {@link #getPropertyPixelSelectors(String)} gets only
	 * the properties.
	 *
	 * @param conceptPixelName the pixel name of the concept
	 * @return the selectors, or null when the database has no metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	List<String> getPixelSelectors(String conceptPixelName);

	/**
	 * Gets the selectors of the properties of a concept, without the concept
	 * itself. {@link #getPixelSelectors(String)} also has the concept when it holds
	 * data.
	 *
	 * @param conceptPixelName the pixel name of the concept
	 * @return the selectors; each is the name of the concept, two underscores and
	 *         the last part of the pixel URI of the property; or null when the
	 *         database has no metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	List<String> getPropertyPixelSelectors(String conceptPixelName);

	/**
	 * Gets the physical URIs of all the concepts.
	 *
	 * @return the URIs, or null when the database has no metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	List<String> getPhysicalConcepts();

	/**
	 * Gets the relations between the concepts.
	 *
	 * @return one array for each relation, with the physical URI of the start
	 *         concept, the physical URI of the end concept and the URI of the
	 *         relation, in this order; or null when the database has no metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	List<String[]> getPhysicalRelationships();

	/**
	 * Gets the physical URIs of the properties of a concept.
	 *
	 * @param physicalUri the physical URI of the concept
	 * @return the URIs, or null when the database has no metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	List<String> getPropertyUris4PhysicalUri(String physicalUri);

	/**
	 * Finds the physical URI for a pixel selector.
	 *
	 * @param pixelSelector the selector, {@code TABLE} for a concept or
	 *                      {@code TABLE__COLUMN} for a property
	 * @return the physical URI, or null when nothing matches
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getPhysicalUriFromPixelSelector(String pixelSelector);

	/**
	 * Finds the pixel URI for the physical URI of a concept or property.
	 * <p>
	 * The answer is only certain when one item has the physical URI. In an RDF
	 * database several concepts can share the URI of a property, such as
	 * {@code http://semoss.org/ontologies/Relation/Contains/Description}, which has
	 * no concept in it. The first match is returned then.
	 *
	 * @param physicalUri the physical URI of the concept or property
	 * @return the pixel URI, or null when nothing matches
	 * @deprecated use {@link #getConceptPixelUriFromPhysicalUri(String)} for a
	 *             concept or
	 *             {@link #getPropertyPixelUriFromPhysicalUri(String, String)} for a
	 *             property
	 */
	@Deprecated
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getPixelUriFromPhysicalUri(String physicalUri);

	/**
	 * Finds the pixel URI for the physical URI of a concept.
	 *
	 * @param conceptPhysicalUri the physical URI of the concept
	 * @return the pixel URI, or null when nothing matches
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getConceptPixelUriFromPhysicalUri(String conceptPhysicalUri);

	/**
	 * Finds the pixel URI of a property that belongs to a concept. Both URIs are
	 * needed, because in an RDF database several concepts can share the physical
	 * URI of a property.
	 *
	 * @param conceptPhysicalUri  the physical URI of the concept
	 * @param propertyPhysicalUri the physical URI of the property
	 * @return the pixel URI of the property, or null when nothing matches
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getPropertyPixelUriFromPhysicalUri(String conceptPhysicalUri, String propertyPhysicalUri);

	/**
	 * Finds the pixel selector for the physical URI of a concept or property.
	 *
	 * @param physicalUri the physical URI of the concept or property
	 * @return the selector, {@code TABLE} for a concept or {@code TABLE__COLUMN}
	 *         for a property, or null when nothing matches
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getPixelSelectorFromPhysicalUri(String physicalUri);

	/**
	 * Gets the conceptual name of a concept or property, which is the name to show.
	 *
	 * @param physicalUri the physical URI of the concept or property
	 * @return the conceptual name, or null when none is stored
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getConceptualName(String physicalUri);

	/**
	 * Gets the logical names of a concept or property, which are other names that
	 * people use for it.
	 *
	 * @param physicalUri the physical URI of the concept or property
	 * @return the names, empty when there are none, or null when the database has
	 *         no metadata
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	Set<String> getLogicalNames(String physicalUri);

	/**
	 * Gets the description of a concept or property.
	 *
	 * @param physicalUri the physical URI of the concept or property
	 * @return the description, or null when none is stored
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getDescription(String physicalUri);

	/**
	 * Gets the primary key column that is stored for a table. A pixel can name a
	 * table without a column, and a relational database then needs a column to
	 * read.
	 *
	 * @param physicalUri the physical URI of the table
	 * @return the name of the column, or null when none is stored
	 * @deprecated a selector should name its column
	 */
	@Deprecated
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String getLegacyPrimKey4Table(String physicalUri);

}
