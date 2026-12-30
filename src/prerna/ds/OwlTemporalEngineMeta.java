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
package prerna.ds;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.crypto.Cipher;
import javax.crypto.CipherInputStream;
import javax.crypto.CipherOutputStream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.vocabulary.OWL;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.rdfxml.RDFXMLWriter;
import org.eclipse.rdf4j.sail.memory.MemoryStore;

import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.rdf.InMemoryRDF4JEngine;
import prerna.engine.impl.rdf.LiteralTolerantRDFSInferencer;
import prerna.masterdatabase.utility.MetamodelVertex;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.IQuerySelector.SELECTOR_TYPE;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.Constants;

/**
 * Keeps the metadata of a frame: its tables, its columns, their data types,
 * where they came from and how the tables are joined. The facts are RDF triples
 * (subject, predicate, object) in a store in memory. The getters run SPARQL
 * queries on it.
 * <p>
 * These are the terms that the methods use:
 * <ul>
 * <li>A vertex is a table of the frame, or a type of node in a graph frame. Its
 * URI is {@code http://semoss.org/ontologies/Concept/TABLE}, and it is declared
 * as a {@code rdfs:subClassOf} the base concept.</li>
 * <li>A property is a column. Its URI is
 * {@code http://semoss.org/ontologies/Relation/Contains/TABLE__COLUMN}, and its
 * {@code rdf:type} is the base property. The base property is also the
 * predicate that links the vertex to its properties.</li>
 * <li>A header is a vertex or a property.</li>
 * <li>The unique name of a header is the last part of its URI: {@code TABLE}
 * for a vertex, and {@code TABLE__COLUMN}, with two underscores, for a
 * property.</li>
 * <li>The alias is the name that a header is shown with.</li>
 * <li>The source is the place that a header came from. It is stored as
 * {@code databaseId:::name}.</li>
 * <li>A relation is a join between two vertices. Its URI is
 * {@code http://semoss.org/ontologies/Relation/FROM:TO:JOIN_TYPE}. It is stored
 * as two triples: one declares the relation, and the other one uses it as the
 * predicate that links the two vertices.</li>
 * </ul>
 * <p>
 * A frame that is one flat table has a vertex for the table itself, which is
 * marked as a primary key. It connects the columns and holds no data, so the
 * methods that list columns leave it out.
 * <p>
 * A set method adds a fact and does not remove an existing one, so a header can
 * have several sources. Use the modify methods to replace a value.
 * <p>
 * The store also returns facts that it works out from the RDF Schema rules. For
 * example, the base concept is a subclass of itself, and two vertices that are
 * linked by a relation are also linked by the base relation. This is why
 * several queries filter out the base URIs. The {@code getValues} method of a
 * row gives only the last part of a URI, which is the unique name.
 */
public class OwlTemporalEngineMeta {

	private static final Logger classLogger = LogManager.getLogger(OwlTemporalEngineMeta.class);

	/** Holds the triples in memory and runs the queries. */
	private InMemoryRDF4JEngine myEng;

	/** Base URI for reading a saved file. */
	private static final String SEMOSS_BASE = "http://semoss.org/ontologies";
	/** Base concept. The URI of a vertex starts with it. */
	private static final String SEMOSS_CONCEPT_PREFIX = "http://semoss.org/ontologies/Concept";
	/** Base property, and the predicate that links a vertex to a property. */
	private static final String SEMOSS_PROPERTY_PREFIX = "http://semoss.org/ontologies/Relation/Contains";
	/** Base relation. The URI of a relation starts with it. */
	private static final String SEMOSS_RELATION_PREFIX = "http://semoss.org/ontologies/Relation";

	/** True for a header that connects other headers and holds no data. */
	private static final String IS_PRIM_KEY_PRED = "http://semoss.org/ontologies/Relation/Contains/IsPrimKey";
	/** Tells if the values of a header are derived from other data. */
	private static final String IS_DERIVED_PRED = "http://semoss.org/ontologies/Relation/Contains/IsDerived";
	/** The source of a header, as {@code databaseId:::name}. */
	private static final String QUERY_STRUCT_PRED = "http://semoss.org/ontologies/Relation/Contains/QueryStructName";
	/** The name that a header is shown with. */
	private static final String ALIAS_PRED = "http://semoss.org/ontologies/Relation/Contains/Alias";
	/** The order of the levels of a column, as one text. */
	private static final String ORDERING_PRED = "http://semoss.org/ontologies/Relation/Contains/Ordering";
	/** The additional data type of a header. */
	private static final String ADDTL_DATATYPE_PRED = "http://semoss.org/ontologies/Relation/Contains/AddtlDataType";

	/** True for a header that is defined by a stored selector. */
	private static final String QUERY_SELECTOR_COMPLEX_PRED = "http://semoss.org/ontologies/Relation/Contains/IsComplex";
	/** The type of the stored selector. */
	private static final String QUERY_SELECTOR_TYPE_PRED = "http://semoss.org/ontologies/Relation/Contains/QuerySelectorType";
	/** The stored selector as JSON. */
	private static final String QUERY_SELECTOR_AS_STRING_PRED = "http://semoss.org/ontologies/Relation/Contains/QuerySelector";

	/** The type of the nodes in a graph frame that a vertex stands for. */
	private static final String PHYSICAL_PRED = "http://semoss.org/ontologies/Relation/Contains/Physical";

	// query column with the lower case alias that headers are sorted by
	private static final String LOWER_ALIAS = "loweralias";

	/**
	 * Creates empty metadata with its own store in memory.
	 */
	public OwlTemporalEngineMeta() {
		// generate the in memory rc
		RepositoryConnection rc = null;
		try {
			Repository myRepository = new SailRepository(new LiteralTolerantRDFSInferencer(new MemoryStore()));
			myRepository.init();
			rc = myRepository.getConnection();
		} catch (RuntimeException e) {
			classLogger.error("Failed to initialize in-memory OWL metadata repository", e);
		}

		// set the rc in the in-memory engine
		this.myEng = new InMemoryRDF4JEngine();
		this.myEng.setRepositoryConnection(rc);
		this.myEng.setEngineId(Constants.OWL_TEMPORAL_ENGINE_META);
	}

	/**
	 * Loads the metadata from a file that {@link #save(String, Cipher)} wrote. An
	 * error is logged and not thrown.
	 *
	 * @param filePath the path of the file
	 * @param cipher   the cipher that decrypts the file, or null when it is not
	 *                 encrypted
	 */
	public OwlTemporalEngineMeta(String filePath, Cipher cipher) {
		// generate the in memory rc
		RepositoryConnection rc = null;
		try {
			Repository myRepository = new SailRepository(new LiteralTolerantRDFSInferencer(new MemoryStore()));
			myRepository.init();
			rc = myRepository.getConnection();

			File file = new File(filePath);
			// load in the meta from saved file
			if (cipher != null) {
				try (InputStreamReader is = new InputStreamReader(
						new CipherInputStream(new FileInputStream(file), cipher))) {
					rc.add(is, SEMOSS_BASE, RDFFormat.RDFXML);
				}
			} else {
				rc.add(file, SEMOSS_BASE, RDFFormat.RDFXML);
			}
		} catch (RuntimeException | IOException e) {
			classLogger.error("Failed to load OWL metadata from file {}", filePath, e);
		}

		// set the rc in the in-memory engine
		this.myEng = new InMemoryRDF4JEngine();
		this.myEng.setRepositoryConnection(rc);
		this.myEng.setEngineId(Constants.OWL_TEMPORAL_ENGINE_META);
	}

	/**
	 * Tells if the store is open.
	 *
	 * @return false after {@link #close()} was called
	 */
	public boolean isOpen() {
		return this.myEng.isConnected();
	}

	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////

	/*
	 * METHODS PERTAINING TO A VERTEX
	 */

	/**
	 * Adds a table to the frame.
	 *
	 * @param vertexName the unique name of the table
	 */
	public void addVertex(String vertexName) {
		String sub = "";
		String pred = "";
		String obj = "";

		// store the unique name as a concept
		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = RDFS.SUBCLASSOF.toString();
		obj = SEMOSS_CONCEPT_PREFIX;
		this.myEng.addStatement(new Object[] { sub, pred, obj, true });

		// add the unique name as an alias as well
		// setAliasToVertex(vertexName, vertexName);
	}

	/**
	 * Sets the data type of a table.
	 *
	 * @param vertexName the unique name of the table
	 * @param dataType   the name of the data type, or null to use {@code STRING}
	 */
	public void setDataTypeToVertex(String vertexName, String dataType) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = OWL.DATATYPEPROPERTY.toString();
		obj = dataType;
		if (obj == null) {
			obj = (SemossDataType.STRING).toString();
		} else {
			// ensure standardization
			obj = (SemossDataType.convertStringToDataType(obj)).toString();
		}
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets the additional data type of a table.
	 *
	 * @param vertexName   the unique name of the table
	 * @param adtlDataType the additional data type
	 */
	public void setAddtlDataTypeToVertex(String vertexName, String adtlDataType) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = ADDTL_DATATYPE_PRED;
		obj = adtlDataType;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets whether a table only connects other headers. Such a table is left out
	 * when columns are listed.
	 *
	 * @param vertexName the unique name of the table
	 * @param isPrimKey  true when the table holds no data of its own
	 */
	public void setPrimKeyToVertex(String vertexName, boolean isPrimKey) {
		String sub = "";
		String pred = "";
		boolean obj = false;

		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = IS_PRIM_KEY_PRED;
		obj = isPrimKey;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets whether the values of a table are derived from other data.
	 *
	 * @param vertexName the unique name of the table
	 * @param isDerived  true when the values are derived
	 */
	public void setDerivedToVertex(String vertexName, boolean isDerived) {
		String sub = "";
		String pred = "";
		boolean obj = false;

		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = IS_DERIVED_PRED;
		obj = isDerived;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Adds a source to a table.
	 *
	 * @param vertexName the unique name of the table
	 * @param engineName the id of the database that the values came from
	 * @param qsName     the name of the values in that database
	 */
	public void setQueryStructNameToVertex(String vertexName, String engineName, String qsName) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = QUERY_STRUCT_PRED;
		obj = engineName + ":::" + qsName;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets the name that a table is shown with.
	 *
	 * @param vertexName the unique name of the table
	 * @param alias      the name to show
	 */
	public void setAliasToVertex(String vertexName, String alias) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = ALIAS_PRED;
		obj = alias;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets the type of the nodes that a vertex of a graph frame stands for. This is
	 * needed when a type is joined to itself. The metadata then has a second vertex
	 * such as {@code System_2}, but the nodes in the graph have the type
	 * {@code System}.
	 *
	 * @param vertexName the unique name of the vertex
	 * @param physical   the type of the nodes in the graph
	 */
	public void setPhysicalNameToVertex(String vertexName, String physical) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = PHYSICAL_PRED;
		obj = physical;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/*
	 * The following are used for native frame selectors which requires a bit more
	 * work since we need to construct the selector type to get the syntax
	 */

	/**
	 * Sets whether a table is defined by a stored selector and not by the name of a
	 * column.
	 *
	 * @param vertexName the unique name of the table
	 * @param isComplex  true when there is a stored selector
	 */
	public void setSelectorComplexToVertex(String vertexName, boolean isComplex) {
		String sub = "";
		String pred = "";
		boolean obj = false;

		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = QUERY_SELECTOR_COMPLEX_PRED;
		obj = isComplex;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets the type of the stored selector of a table.
	 *
	 * @param vertexName   the unique name of the table
	 * @param selectorType the type of the selector
	 */
	public void setSelectorTypeToVertex(String vertexName, SELECTOR_TYPE selectorType) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = QUERY_SELECTOR_TYPE_PRED;
		obj = selectorType.toString();
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets the type of the stored selector of a table.
	 *
	 * @param vertexName   the unique name of the table
	 * @param selectorType the name of a {@link SELECTOR_TYPE}
	 */
	public void setSelectorTypeToVertex(String vertexName, String selectorType) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = QUERY_SELECTOR_TYPE_PRED;
		obj = selectorType;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Stores the selector that defines a table.
	 *
	 * @param vertexName         the unique name of the table
	 * @param jsonSelectorObject the selector as JSON
	 */
	public void setSelectorObjectToVertex(String vertexName, String jsonSelectorObject) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = QUERY_SELECTOR_AS_STRING_PRED;
		obj = jsonSelectorObject;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets whether a column is defined by a stored selector and not by the name of
	 * a column.
	 *
	 * @param vertexName the unique name of the column
	 * @param isComplex  true when there is a stored selector
	 */
	public void setSelectorComplexToProperty(String vertexName, boolean isComplex) {
		String sub = "";
		String pred = "";
		boolean obj = false;

		sub = SEMOSS_PROPERTY_PREFIX + "/" + vertexName;
		pred = QUERY_SELECTOR_COMPLEX_PRED;
		obj = isComplex;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets the type of the stored selector of a column.
	 *
	 * @param vertexName   the unique name of the column
	 * @param selectorType the type of the selector
	 */
	public void setSelectorTypeToProperty(String vertexName, SELECTOR_TYPE selectorType) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_PROPERTY_PREFIX + "/" + vertexName;
		pred = QUERY_SELECTOR_TYPE_PRED;
		obj = selectorType.toString();
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets the type of the stored selector of a column.
	 *
	 * @param vertexName   the unique name of the column
	 * @param selectorType the name of a {@link SELECTOR_TYPE}
	 */
	public void setSelectorTypeToProperty(String vertexName, String selectorType) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_PROPERTY_PREFIX + "/" + vertexName;
		pred = QUERY_SELECTOR_TYPE_PRED;
		obj = selectorType;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Stores the selector that defines a column.
	 *
	 * @param vertexName         the unique name of the column
	 * @param jsonSelectorObject the selector as JSON
	 */
	public void setSelectorObjectToProperty(String vertexName, String jsonSelectorObject) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_PROPERTY_PREFIX + "/" + vertexName;
		pred = QUERY_SELECTOR_AS_STRING_PRED;
		obj = jsonSelectorObject;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////

	/*
	 * METHODS PERTAINING TO A PROPERTY
	 */

	/**
	 * Adds a column to a table.
	 *
	 * @param vertexName   the unique name of the table
	 * @param propertyName the unique name of the column, {@code TABLE__COLUMN}
	 */
	public void addProperty(String vertexName, String propertyName) {
		String sub = "";
		String pred = "";
		String obj = "";

		// declare the column as a property
		sub = SEMOSS_PROPERTY_PREFIX + "/" + propertyName;
		pred = RDF.TYPE.toString();
		obj = SEMOSS_PROPERTY_PREFIX;
		this.myEng.addStatement(new Object[] { sub, pred, obj, true });

		// link the table to the column
		sub = SEMOSS_CONCEPT_PREFIX + "/" + vertexName;
		pred = SEMOSS_PROPERTY_PREFIX;
		obj = SEMOSS_PROPERTY_PREFIX + "/" + propertyName;
		this.myEng.addStatement(new Object[] { sub, pred, obj, true });
	}

	/**
	 * Sets the data type of a column.
	 *
	 * @param propertyName the unique name of the column
	 * @param dataType     the name of the data type, or null to use {@code STRING}
	 */
	public void setDataTypeToProperty(String propertyName, String dataType) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_PROPERTY_PREFIX + "/" + propertyName;
		pred = OWL.DATATYPEPROPERTY.toString();
		obj = dataType;
		if (obj == null) {
			obj = (SemossDataType.STRING).toString();
		} else {
			// ensure standardization
			obj = (SemossDataType.convertStringToDataType(obj)).toString();
		}
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets the additional data type of a column.
	 *
	 * @param propertyName the unique name of the column
	 * @param adtlDataType the additional data type
	 */
	public void setAddtlDataTypeToProperty(String propertyName, String adtlDataType) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_PROPERTY_PREFIX + "/" + propertyName;
		pred = ADDTL_DATATYPE_PRED;
		obj = adtlDataType;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets whether a column only connects other headers. Such a column is left out
	 * when columns are listed.
	 *
	 * @param propertyName the unique name of the column
	 * @param isPrimKey    true when the column holds no data of its own
	 */
	public void setPrimKeyToProperty(String propertyName, boolean isPrimKey) {
		String sub = "";
		String pred = "";
		boolean obj = false;

		sub = SEMOSS_PROPERTY_PREFIX + "/" + propertyName;
		pred = IS_PRIM_KEY_PRED;
		obj = isPrimKey;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets whether the values of a column are derived from other data.
	 *
	 * @param propertyName the unique name of the column
	 * @param isDerived    true when the values are derived
	 */
	public void setDerivedToProperty(String propertyName, boolean isDerived) {
		String sub = "";
		String pred = "";
		boolean obj = false;

		sub = SEMOSS_PROPERTY_PREFIX + "/" + propertyName;
		pred = IS_DERIVED_PRED;
		obj = isDerived;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Adds a source to a column.
	 *
	 * @param oropertyName the unique name of the column
	 * @param engineName   the id of the database that the values came from
	 * @param qsName       the name of the values in that database
	 */
	public void setQueryStructNameToProperty(String oropertyName, String engineName, String qsName) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_PROPERTY_PREFIX + "/" + oropertyName;
		pred = QUERY_STRUCT_PRED;
		obj = engineName + ":::" + qsName;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Adds a source that is already in its stored form to a column.
	 *
	 * @param oropertyName       the unique name of the column
	 * @param concatenatedQsInfo the source as {@code databaseId:::name}
	 */
	public void setFullQueryStructNameToProperty(String oropertyName, String concatenatedQsInfo) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_PROPERTY_PREFIX + "/" + oropertyName;
		pred = QUERY_STRUCT_PRED;
		obj = concatenatedQsInfo;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Sets the name that a column is shown with.
	 *
	 * @param propertyName the unique name of the column
	 * @param alias        the name to show
	 */
	public void setAliasToProperty(String propertyName, String alias) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_PROPERTY_PREFIX + "/" + propertyName;
		pred = ALIAS_PRED;
		obj = alias;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/**
	 * Stores the order of the levels of a column, for a column whose values are a
	 * fixed list of levels.
	 *
	 * @param propertyName  the unique name of the column
	 * @param orderedLevels the levels in their order, as one text
	 */
	public void setOrderingToProperty(String propertyName, String orderedLevels) {
		String sub = "";
		String pred = "";
		String obj = "";

		sub = SEMOSS_PROPERTY_PREFIX + "/" + propertyName;
		pred = ORDERING_PRED;
		obj = orderedLevels;
		this.myEng.addStatement(new Object[] { sub, pred, obj, false });
	}

	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////

	/*
	 * METHODS PERTAINING TO ADDING RELATIONSHIPS
	 */

	/**
	 * Adds a join between two tables.
	 *
	 * @param fromUniqueName the unique name of the table where the join starts
	 * @param toUniqueName   the unique name of the table where the join ends
	 * @param relType        the type of the join, such as {@code inner.join}
	 */
	public void addRelationship(String fromUniqueName, String toUniqueName, String relType) {
		String sub = "";
		String pred = "";
		String obj = "";

		// store the specific relation as a relation
		sub = SEMOSS_RELATION_PREFIX + "/" + fromUniqueName + ":" + toUniqueName + ":" + relType;
		pred = RDFS.SUBPROPERTYOF.toString();
		obj = SEMOSS_RELATION_PREFIX;
		this.myEng.addStatement(new Object[] { sub, pred, obj, true });

		// store the relation between the two vertices
		sub = SEMOSS_CONCEPT_PREFIX + "/" + fromUniqueName;
		pred = SEMOSS_RELATION_PREFIX + "/" + fromUniqueName + ":" + toUniqueName + ":" + relType;
		obj = SEMOSS_CONCEPT_PREFIX + "/" + toUniqueName;
		this.myEng.addStatement(new Object[] { sub, pred, obj, true });
	}

	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////

	/**
	 * Lists the ids of the databases that the columns of this frame came from.
	 *
	 * @return the ids of the databases
	 */
	public Set<String> getDatabaseIds() {
		Set<String> eIds = new HashSet<>();

		// The first part of the union reads the tables and the second part reads the
		// columns. A header must have an alias and a source. MINUS takes out the
		// headers that are marked with false as a primary key.
		// @formatter:off
		String query = "select distinct ?qs " + "where {"
				+ "{"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?header <" + ALIAS_PRED + "> ?alias}"
				+ "MINUS{?header <" + IS_PRIM_KEY_PRED + "> false}"
				+ "{?header <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "}"
				+ "union"
				+ "{"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "{?header <" + ALIAS_PRED + "> ?alias}"
				+ "{?parent <" + SEMOSS_PROPERTY_PREFIX + "> ?header}"
				+ "MINUS{?header <" + IS_PRIM_KEY_PRED + "> false}"
				+ "{?header <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "}"
				+ "}";
		// @formatter:on

		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			while (it.hasNext()) {
				Object[] values = it.next().getValues();
				String qsString = values[0].toString();

				// a source is stored as databaseId:::name
				String[] split = qsString.split(":::");

				String eId = split[0];
				eIds.add(eId);
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return eIds;
	}

	/**
	 * Reads the sources of all tables and columns that have an alias.
	 *
	 * @return the unique name of each header with the list of its sources. A source
	 *         is an array with the id of the database and the name in that
	 *         database. A header without a source has one array that holds only its
	 *         alias.
	 */
	public Map<String, List<String[]>> getDatabaseInformation() {
		Map<String, List<String[]>> ret = new HashMap<String, List<String[]>>();

		// Reads the tables and then the columns, see getDatabaseIds. The source is
		// optional here, and coalesce returns the text 'unknown' for a header that has
		// none.
		// @formatter:off
		String query = "select distinct "
				+ "?header "
				+ "?alias "
				+ "(coalesce(?qs, 'unknown') as ?qsName) "
				+ "where {"
				+ "{"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?header <" + ALIAS_PRED + "> ?alias}"
				+ "MINUS{?header <" + IS_PRIM_KEY_PRED + "> false}"
				+ "optional{?header <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "}"
				+ "union"
				+ "{"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "{?header <" + ALIAS_PRED + "> ?alias}"
				+ "{?parent <" + SEMOSS_PROPERTY_PREFIX + "> ?header}"
				+ "MINUS{?header <" + IS_PRIM_KEY_PRED + "> false}"
				+ "optional{?header <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "}"
				+ "}";
		// @formatter:on

		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			while (it.hasNext()) {
				Object[] values = it.next().getValues();
				String header = values[0].toString();
				String alias = values[1].toString();
				String qsString = values[2].toString();

				// a source is stored as databaseId:::name
				String[] split = null;
				if (qsString.equals("unknown")) {
					split = new String[] { alias };
				} else {
					split = qsString.split(":::");
				}

				List<String[]> retList = null;
				if (ret.containsKey(header)) {
					retList = ret.get(header);
				} else {
					retList = new ArrayList<>();
					ret.put(header, retList);
				}

				retList.add(split);
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return ret;
	}

	/**
	 * Reads the sources of one table or column.
	 *
	 * @param uniqueName the unique name of the table or column
	 * @return an array for each source, with the id of the database and the name in
	 *         that database. A header without a source has one array that holds
	 *         only the text {@code unknown}.
	 */
	public List<String[]> getDatabaseInformation(String uniqueName) {
		// The name can be a table or a column, so the query tries both URIs. At most
		// one of them is declared in the frame.
		// @formatter:off
		String query = "select distinct "
				+ "?header "
				+ "(coalesce(?qs, 'unknown') as ?qsName) "
				+ "where {"
				+ "{"
				+ "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + uniqueName + "> as ?header)"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "optional{?header <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "}"
				+ "union"
				+ "{"
				+ "bind(<" + SEMOSS_PROPERTY_PREFIX + "/" + uniqueName + "> as ?header)"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "{?parent <" + SEMOSS_PROPERTY_PREFIX + "> ?header}"
				+ "optional{?header <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "}"
				+ "}";
		// @formatter:on

		List<String[]> ret = new ArrayList<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			while (it.hasNext()) {
				Object[] values = it.next().getValues();
				String qsString = values[1].toString();
				String[] split = qsString.split(":::");
				ret.add(split);
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return ret;
	}

	/**
	 * Tells if the frame has a table or column with a unique name.
	 *
	 * @param uniqueName the unique name to look for
	 * @return true when the name exists in the frame
	 */
	public boolean validateUniqueName(String uniqueName) {
		// the name can be a table or a column, so the query tries both URIs
		// @formatter:off
		String query = "select distinct ?header " + "where {"
				+ "{"
				+ "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + uniqueName + "> as ?header)"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "}"
				+ "union"
				+ "{"
				+ "bind(<" + SEMOSS_PROPERTY_PREFIX + "/" + uniqueName + "> as ?header)"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "}"
				+ "} limit 1";
		// @formatter:on
		boolean exists = false;
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			exists = it.hasNext();
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return exists;
	}

	/**
	 * Lists the unique names of all tables and columns. The list also has the name
	 * of the base concept, {@code Concept}, because the store works out that it is
	 * a subclass of itself.
	 *
	 * @return the unique names
	 */
	public List<String> getUniqueNames() {
		// @formatter:off
		String query = "select distinct ?header where {"
				+ "{"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "}"
				+ "UNION"
				+ "{"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "}"
				+ "}";
		// @formatter:on

		List<String> uNames = new ArrayList<>();

		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			while (it.hasNext()) {
				uNames.add(it.next().getValues()[0].toString());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return uNames;
	}

	/**
	 * Finds the unique name of the table or column that has an alias.
	 *
	 * @param alias the alias to look for
	 * @return the unique name, or null when no header has this alias. When several
	 *         headers have it, the first one that the query finds is returned.
	 */
	public String getUniqueNameFromAlias(String alias) {
		// @formatter:off
		String query = "select distinct ?header where {"
				+ "{"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?header <" + ALIAS_PRED + "> \"" + alias + "\"}"
				+ "}"
				+ "UNION"
				+ "{"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "{?header <" + ALIAS_PRED + "> \"" + alias + "\"}"
				+ "}"
				+ "}";
		// @formatter:on

		String uniqueName = null;
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			if (it.hasNext()) {
				uniqueName = it.next().getValues()[0].toString();
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return uniqueName;
	}

	/**
	 * Reads the unique name and the alias of the first header that the query finds.
	 *
	 * @return a map with the unique name and the alias of that header, or an empty
	 *         map when no header has an alias
	 */
	public Map<String, String> getUniqueNameToAlias() {
		// @formatter:off
		String query = "select distinct ?header ?alias where {"
				+ "{"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?header <" + ALIAS_PRED + "> ?alias}"
				+ "}"
				+ "UNION"
				+ "{"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "{?header <" + ALIAS_PRED + "> ?alias}"
				+ "}"
				+ "}";
		// @formatter:on

		Map<String, String> retMap = new HashMap<String, String>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			if (it.hasNext()) {
				Object[] values = it.next().getValues();
				retMap.put(values[0].toString(), values[1].toString());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return retMap;
	}

	/**
	 * Reads the alias of a table or column.
	 *
	 * @param uniqueName the unique name of the table or column
	 * @return the alias, or null when it has none
	 */
	public String getAliasFromUniqueName(String uniqueName) {
		// the name can be a table or a column, so the query tries both URIs
		// @formatter:off
		String query = "select distinct ?header ?alias where {"
				+ "{"
				+ "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + uniqueName + "> as ?header)"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?header <" + ALIAS_PRED + "> ?alias}"
				+ "}"
				+ "UNION"
				+ "{"
				+ "bind(<" + SEMOSS_PROPERTY_PREFIX + "/" + uniqueName + "> as ?header)"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "{?header <" + ALIAS_PRED + "> ?alias}"
				+ "}"
				+ "}";
		// @formatter:on 

		String alias = null;
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			if (it.hasNext()) {
				Object[] values = it.next().getValues();
				alias = values[1].toString();
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return alias;
	}

	/**
	 * Reads the stored selector that defines a table or column.
	 *
	 * @param uniqueName the unique name of the table or column
	 * @return an array with the unique name, the type of the selector and the
	 *         selector as JSON, or null when the header is not defined by a stored
	 *         selector
	 */
	public Object[] getComplexSelector(String uniqueName) {
		// "true"^^xsd:boolean is the boolean value true, which is how
		// setSelectorComplexToVertex and setSelectorComplexToProperty store it
		// @formatter:off
		String query = "select distinct "
				+ "?header "
				+ "?queryType "
				+ "?queryJson "
				+ "where {"
				+ "{"
				+ "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + uniqueName + "> as ?header)"
				+ "{?header <" + QUERY_SELECTOR_COMPLEX_PRED + "> \"true\"^^xsd:boolean}"
				+ "{?header <" + QUERY_SELECTOR_TYPE_PRED + "> ?queryType}"
				+ "{?header <" + QUERY_SELECTOR_AS_STRING_PRED + "> ?queryJson}"
				+ "} UNION {"
				+ "bind(<" + SEMOSS_PROPERTY_PREFIX + "/" + uniqueName + "> as ?header)"
				+ "{?header <" + QUERY_SELECTOR_COMPLEX_PRED + "> \"true\"^^xsd:boolean}"
				+ "{?header <" + QUERY_SELECTOR_TYPE_PRED + "> ?queryType}"
				+ "{?header <" + QUERY_SELECTOR_AS_STRING_PRED + "> ?queryJson}"
				+ "}"
				+ "}";
		// @formatter:on

		Object[] complexSelector = null;
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			if (it.hasNext()) {
				complexSelector = it.next().getValues();
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return complexSelector;
	}

	/**
	 * Get the rows of a header query sorted by the lower case alias it returns.
	 * Headers without one come first, and headers that sort the same keep the order
	 * they were added to the frame.
	 * 
	 * @param query The query, which returns the column named in LOWER_ALIAS
	 * @return The sorted rows
	 * @throws Exception If the query fails
	 */
	private List<IHeadersDataRow> getRowsSortedByAlias(String query) throws Exception {
		List<IHeadersDataRow> rows = new ArrayList<>();
		int aliasIndex;
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			aliasIndex = List.of(it.getHeaders()).indexOf(LOWER_ALIAS);
			while (it.hasNext()) {
				rows.add(it.next());
			}
		}

		// The sort is done here since the order SPARQL gives to rows with equal
		// values is up to the RDF library
		rows.sort(Comparator.comparing(row -> (String) row.getValues()[aliasIndex],
				Comparator.nullsFirst(Comparator.naturalOrder())));
		return rows;
	}

	/**
	 * Lists the unique names of the headers that are not marked as a primary key,
	 * sorted by alias. The case of the letters does not matter for the order.
	 *
	 * @return the sorted unique names
	 */
	public List<String> getFrameSelectors() {
		// lcase works on text and gives no value for the URI in ?header, so a header
		// without an alias has an empty sort value and comes first. The filter takes
		// out the base concept and the base property.
		// @formatter:off
		String query = "select distinct "
				+ "?header "
				+ "(coalesce(?prim, 'false') as ?isPrim) "
				+ "(coalesce(lcase(?alias), lcase(?header)) as ?" + LOWER_ALIAS + ") "
				+ "where {"
				+ "{"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "optional{?header <" + IS_PRIM_KEY_PRED + "> ?prim}"
				+ "optional{?header <" + ALIAS_PRED + "> ?alias}"
				+ "}"
				+ "union"
				+ "{"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "optional{?header <" + IS_PRIM_KEY_PRED + "> ?prim}"
				+ "optional{?header <" + ALIAS_PRED + "> ?alias}"
				+ "}"
				+ "filter(?header != <" + SEMOSS_CONCEPT_PREFIX + "> && " + "?header != <" + SEMOSS_PROPERTY_PREFIX + ">)"
				+ "}";
		// @formatter:on

		List<String> headers = new ArrayList<>();
		try {
			for (IHeadersDataRow dataRow : getRowsSortedByAlias(query)) {
				Object[] row = dataRow.getValues();
				// Only a header without a primary key flag has the text 'false' here, because
				// the flag is stored as a boolean.
				if (row[1].equals("false")) {
					headers.add(row[0].toString());
				}
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return headers;
	}

	/**
	 * Lists the names that the headers are shown with, in the same order as
	 * {@link #getFrameSelectors()}. A header without an alias is shown with its
	 * unique name. Headers that are marked as a primary key are left out.
	 *
	 * @return the sorted names
	 */
	public List<String> getOrderedAliasOrUniqueNames() {
		// the sort value and the filter work as in getFrameSelectors
		// @formatter:off
		String query = "select distinct "
				+ "(coalesce(?alias, ?header) as ?frameName) "
				+ "(coalesce(?prim, 'false') as ?isPrim) "
				+ "(coalesce(lcase(?alias), lcase(?header)) as ?" + LOWER_ALIAS + ") "
				+ "where {"
				+ "{"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "optional{?header <" + IS_PRIM_KEY_PRED + "> ?prim}"
				+ "optional{?header <" + ALIAS_PRED + "> ?alias}"
				+ "}"
				+ "union"
				+ "{"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "optional{?header <" + IS_PRIM_KEY_PRED + "> ?prim}"
				+ "optional{?header <" + ALIAS_PRED + "> ?alias}"
				+ "}"
				+ "filter(?header != <" + SEMOSS_CONCEPT_PREFIX + "> && " + "?header != <" + SEMOSS_PROPERTY_PREFIX + ">)"
				+ "}";
		// @formatter:on

		List<String> headers = new ArrayList<>();
		try {
			for (IHeadersDataRow dataRow : getRowsSortedByAlias(query)) {
				Object[] row = dataRow.getValues();
				if (row[1].equals("false")) {
					headers.add(row[0].toString());
				}
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return headers;
	}

	/**
	 * Reads the type of the nodes in the graph that a vertex stands for, see
	 * {@link #setPhysicalNameToVertex(String, String)}.
	 *
	 * @param uniqueName the unique name of the vertex
	 * @return the type of the nodes, or the given name when none is stored
	 */
	public String getPhysicalName(String uniqueName) {
		// @formatter:off
		String query = "select distinct "
				+ "?header "
				+ "?physical "
				+ "where {"
				+ "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + uniqueName + "> as ?header)"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?header <" + PHYSICAL_PRED + "> ?physical}"
				+ "}";
		// @formatter:on

		String physicalName = uniqueName;
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			if (it.hasNext()) {
				Object[] row = it.next().getValues();
				physicalName = row[1].toString();
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return physicalName;
	}

	/**
	 * Lists the joins between the tables.
	 *
	 * @return an array for each join, with the unique name of the start table, the
	 *         unique name of the end table and the type of the join
	 */
	public List<String[]> getAllRelationships() {
		// Both ends must be a table, and ?rel must be declared as a relation. The
		// filter takes out the base relation, which the store works out for each pair
		// of joined tables.
		// @formatter:off
		String query = "select ?fromNode ?toNode ?rel where {"
				+ "{?fromNode <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?toNode <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> <" + SEMOSS_RELATION_PREFIX + ">}"
				+ "{?fromNode ?rel ?toNode}"
				+ "filter(?rel != <" + SEMOSS_RELATION_PREFIX + ">)"
				+ "}";
		// @formatter:on

		List<String[]> relationships = new ArrayList<>();

		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			while (it.hasNext()) {
				Object[] row = it.next().getValues();
				// the name of the relation is FROM:TO:JOIN_TYPE, so the third part is the type
				// of the join
				relationships
						.add(new String[] { row[0].toString(), row[1].toString(), row[2].toString().split(":")[2] });
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return relationships;
	}

	/**
	 * Lists the joins that end at a table.
	 *
	 * @param node the unique name of the table
	 * @return an array for each join, with the unique name of the start table, the
	 *         unique name of the end table and the type of the join
	 */
	public List<String[]> getUpstreamRelationships(String node) {
		// the same query as in getAllRelationships, with a fixed end table
		// @formatter:off
		String query = "select ?fromNode ?toNode ?rel where {"
				+ "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + node + "> as ?toNode)"
				+ "{?fromNode <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?toNode <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> <" + SEMOSS_RELATION_PREFIX + ">}"
				+ "{?fromNode ?rel ?toNode}"
				+ "filter(?rel != <" + SEMOSS_RELATION_PREFIX + ">)"
				+ "}";
		// @formatter:on

		List<String[]> relationships = new ArrayList<>();

		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			while (it.hasNext()) {
				Object[] row = it.next().getValues();
				relationships
						.add(new String[] { row[0].toString(), row[1].toString(), row[2].toString().split(":")[2] });
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return relationships;
	}

	/**
	 * Lists the joins that start at a table.
	 *
	 * @param node the unique name of the table
	 * @return an array for each join, with the unique name of the start table, the
	 *         unique name of the end table and the type of the join
	 */
	public List<String[]> getDownstreamRelationships(String node) {
		// the same query as in getAllRelationships, with a fixed start table
		// @formatter:off
		String query = "select ?fromNode ?toNode ?rel where {"
				+ "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + node + "> as ?fromNode)"
				+ "{?fromNode <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?toNode <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> <" + SEMOSS_RELATION_PREFIX + ">}"
				+ "{?fromNode ?rel ?toNode}"
				+ "filter(?rel != <" + SEMOSS_RELATION_PREFIX + ">)"
				+ "}";
		// @formatter:on

		List<String[]> relationships = new ArrayList<>();

		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			while (it.hasNext()) {
				Object[] row = it.next().getValues();
				relationships
						.add(new String[] { row[0].toString(), row[1].toString(), row[2].toString().split(":")[2] });
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return relationships;
	}

	/**
	 * Reads the data types of all tables and columns that have one.
	 *
	 * @return unique name to data type
	 */
	public Map<String, SemossDataType> getHeaderToTypeMap() {
		// @formatter:off
		String query = "select distinct ?header ?datatype where {"
				+ "{"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?header <" + OWL.DATATYPEPROPERTY + "> ?datatype}"
				+ "}"
				+ "union"
				+ "{"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "{?header <" + OWL.DATATYPEPROPERTY + "> ?datatype}"
				+ "}"
				+ "}";
		// @formatter:on

		Map<String, SemossDataType> returnMap = new HashMap<String, SemossDataType>();

		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			while (it.hasNext()) {
				Object[] row = it.next().getValues();
				returnMap.put(row[0].toString(), SemossDataType.convertStringToDataType(row[1].toString()));
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return returnMap;
	}

	/**
	 * Reads the additional data types of all tables and columns that have one.
	 *
	 * @return unique name to additional data type
	 */
	public Map<String, String> getHeaderToAdtlTypeMap() {
		// @formatter:off
		String query = "select distinct ?header ?adtlDataType where {"
				+ "{"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?header <" + ADDTL_DATATYPE_PRED + "> ?adtlDataType}"
				+ "}"
				+ "union"
				+ "{"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "{?header <" + ADDTL_DATATYPE_PRED + "> ?adtlDataType}"
				+ "}"
				+ "}";
		// @formatter:on

		Map<String, String> returnMap = new HashMap<String, String>();

		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			while (it.hasNext()) {
				Object[] row = it.next().getValues();
				returnMap.put(row[0].toString(), row[1].toString());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return returnMap;
	}

	/**
	 * Reads the data type of a table or column.
	 *
	 * @param uniqueName the unique name of the table or column
	 * @return the data type, or null when none is stored
	 */
	public SemossDataType getHeaderTypeAsEnum(String uniqueName) {
		String parent = null;
		// a name with two underscores is a column, and the part before them is its
		// table
		if (uniqueName.contains("__")) {
			parent = uniqueName.split("__")[0];
		}
		return getHeaderTypeAsEnum(uniqueName, parent);
	}

	/**
	 * Reads the data type of a table or column.
	 *
	 * @param uniqueName       the unique name of the table or column
	 * @param parentUniqueName the unique name of the table of the column, or null
	 *                         or empty when the name is a table. It only decides
	 *                         which of the two is read.
	 * @return the data type, or null when none is stored
	 */
	private SemossDataType getHeaderTypeAsEnum(String uniqueName, String parentUniqueName) {
		String query = null;
		if (parentUniqueName == null || parentUniqueName.isEmpty()) {
			// we have a concept
			// @formatter:off
			query = "select distinct ?header ?datatype where {"
					+ "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + uniqueName + "> as ?header)"
					+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
					+ "{?header <" + OWL.DATATYPEPROPERTY + "> ?datatype}"
					+ "}";
			// @formatter:on
		} else {
			// we have a property
			// @formatter:off
			query = "select distinct ?header ?datatype where {"
					+ "bind(<" + SEMOSS_PROPERTY_PREFIX + "/" + uniqueName + "> as ?header)"
					+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
					+ "{?header <" + OWL.DATATYPEPROPERTY + "> ?datatype}"
					// in case you do a funky load
					// and load a property without its parent
					// we shouldn't bind and assume there is a parent present
					// + "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + parentUniqueName + "> as ?parent)"
					// + "{?parent <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
					// + "{?parent <" + SEMOSS_PROPERTY_PREFIX + "> ?header}"
					+ "}";
			// @formatter:on
		}

		SemossDataType dataType = null;
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			if (it.hasNext()) {
				Object[] row = it.next().getValues();
				dataType = SemossDataType.convertStringToDataType(row[1].toString());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return dataType;
	}

	/**
	 * Reads the data type of a table or column as text.
	 *
	 * @param uniqueName the unique name of the table or column
	 * @return the name of the data type, or null when none is stored
	 */
	public String getHeaderTypeAsString(String uniqueName) {
		String parent = null;
		// a name with two underscores is a column, and the part before them is its
		// table
		if (uniqueName.contains("__")) {
			parent = uniqueName.split("__")[0];
		}
		return getHeaderTypeAsString(uniqueName, parent);
	}

	/**
	 * Reads the data type of a table or column as text.
	 *
	 * @param uniqueName       the unique name of the table or column
	 * @param parentUniqueName the unique name of the table of the column, or null
	 *                         or empty when the name is a table. It only decides
	 *                         which of the two is read.
	 * @return the name of the data type, or null when none is stored
	 */
	public String getHeaderTypeAsString(String uniqueName, String parentUniqueName) {
		String query = null;
		if (parentUniqueName == null || parentUniqueName.isEmpty()) {
			// we have a concept
			// @formatter:off
			query = "select distinct ?header ?datatype where {"
					+ "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + uniqueName + "> as ?header)"
					+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
					+ "{?header <" + OWL.DATATYPEPROPERTY + "> ?datatype}"
					+ "}";
			// @formatter:on
		} else {
			// we have a property
			// @formatter:off
			query = "select distinct ?header ?datatype where {"
					+ "bind(<" + SEMOSS_PROPERTY_PREFIX + "/" + uniqueName + "> as ?header)"
					+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
					// in case you do a funky load
					// and load a property without its parent
					// we shouldn't bind and assume there is a parent present
					// + "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + parentUniqueName + "> as ?parent)"
					// + "{?parent <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
					// + "{?parent <" + SEMOSS_PROPERTY_PREFIX + "> ?header}"
					+ "{?header <" + OWL.DATATYPEPROPERTY + "> ?datatype}"
					+ "}";
			// @formatter:on
		}

		String dataType = null;
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			if (it.hasNext()) {
				Object[] row = it.next().getValues();
				dataType = row[1].toString();
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return dataType;
	}

	/**
	 * Reads the additional data type of a table or column.
	 *
	 * @param uniqueName the unique name of the table or column
	 * @return the additional data type, or null when none is stored
	 */
	public String getHeaderAdtlType(String uniqueName) {
		String parent = null;
		// a name with two underscores is a column, and the part before them is its
		// table
		if (uniqueName.contains("__")) {
			parent = uniqueName.split("__")[0];
		}
		return getHeaderAdtlType(uniqueName, parent);
	}

	/**
	 * Reads the additional data type of a table or column.
	 *
	 * @param uniqueName       the unique name of the table or column
	 * @param parentUniqueName the unique name of the table of the column, or null
	 *                         or empty when the name is a table. It only decides
	 *                         which of the two is read.
	 * @return the additional data type, or null when none is stored
	 */
	public String getHeaderAdtlType(String uniqueName, String parentUniqueName) {
		String query = null;
		if (parentUniqueName == null || parentUniqueName.isEmpty()) {
			// we have a concept
			// @formatter:off
			query = "select distinct ?header ?adtlDataType where {"
					+ "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + uniqueName + "> as ?header)"
					+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
					+ "{?header <" + ADDTL_DATATYPE_PRED + "> ?adtlDataType}"
					+ "}";
			// @formatter:on
		} else {
			// we have a property
			// @formatter:off
			query = "select distinct ?header ?adtlDataType where {"
					+ "bind(<" + SEMOSS_PROPERTY_PREFIX + "/" + uniqueName + "> as ?header)"
					+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
					// + "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + parentUniqueName + "> as ?parent)"
					// + "{?parent <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
					// + "{?parent <" + SEMOSS_PROPERTY_PREFIX + "> ?header}"
					+ "{?header <" + ADDTL_DATATYPE_PRED + "> ?adtlDataType}"
					+ "}";
			// @formatter:on
		}

		String adtlType = null;
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			if (it.hasNext()) {
				Object[] row = it.next().getValues();
				adtlType = row[1].toString();
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return adtlType;
	}

	/**
	 * Reads the sources of all tables and columns that have one.
	 *
	 * @return the unique name of each header with the list of its sources, each one
	 *         as {@code databaseId:::name}
	 */
	public Map<String, List<String>> getHeaderToSources() {
		// @formatter:off
		String query = "select distinct ?header ?qsInfo where {"
				+ "{"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?header <" + QUERY_STRUCT_PRED + "> ?qsInfo}"
				+ "}"
				+ "union"
				+ "{"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "{?header <" + QUERY_STRUCT_PRED + "> ?qsInfo}"
				+ "}"
				+ "}";
		// @formatter:on

		Map<String, List<String>> returnMap = new HashMap<>();

		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			while (it.hasNext()) {
				Object[] row = it.next().getValues();

				String header = row[0].toString();
				String qsInfo = row[1].toString();

				// a header with several sources has one row for each source
				if (returnMap.containsKey(header)) {
					returnMap.get(header).add(qsInfo);
				} else {
					List<String> sources = new ArrayList<>();
					sources.add(qsInfo);
					returnMap.put(header, sources);
				}
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return returnMap;
	}

	/**
	 * Reads all headers that are defined by a stored selector.
	 *
	 * @return the unique name of each header with an array of five values: the
	 *         alias, the data type, the source, the type of the selector and the
	 *         selector as JSON. The second value is always null, because the query
	 *         does not fill it.
	 */
	public Map<String, String[]> getComplexSelectorsMap() {
		Map<String, String[]> returnMap = new HashMap<>();

		// "true"^^xsd:boolean is the boolean value true. A header is only returned when
		// it has every one of these facts.
		// @formatter:off
		String query = "select distinct "
				+ "?header "
				+ "?alias "
				+ "?dataType "
				+ "?qsInfo "
				+ "?queryType "
				+ "?queryJson "
				+ "where {"
				+ "{?header <" + QUERY_SELECTOR_COMPLEX_PRED + "> \"true\"^^xsd:boolean}"
				+ "{?header <" + ALIAS_PRED + "> ?alias}"
				+ "{?header <" + OWL.DATATYPEPROPERTY + "> ?datatype}"
				+ "{?header <" + QUERY_STRUCT_PRED + "> ?qsInfo}"
				+ "{?header <" + QUERY_SELECTOR_TYPE_PRED + "> ?queryType}"
				+ "{?header <" + QUERY_SELECTOR_AS_STRING_PRED + "> ?queryJson}"
				+ "{?header <" + QUERY_STRUCT_PRED + "> ?qsInfo}"
				+ "}";
		// @formatter:on

		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			while (it.hasNext()) {
				Object[] row = it.next().getValues();
				String header = (String) row[0];
				String alias = (String) row[1];
				String dataType = (String) row[2];
				String qsInfo = (String) row[3];
				String qType = (String) row[4];
				String qJson = (String) row[5];
				returnMap.put(header, new String[] { alias, dataType, qsInfo, qType, qJson });
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return returnMap;
	}

	/**
	 * Reads the order of the levels of a column, see
	 * {@link #setOrderingToProperty(String, String)}.
	 *
	 * @param uniqueName the unique name of the column, {@code TABLE__COLUMN}
	 * @return the levels in their order as one text, or null when none are stored
	 */
	public String getOrderingAsString(String uniqueName) {
		String parent = null;
		// the part before the two underscores is the table
		if (uniqueName.contains("__")) {
			parent = uniqueName.split("__")[0];
		}
		return getOrderingAsString(uniqueName, parent);
	}

	/**
	 * Reads the order of the levels of a column, see
	 * {@link #setOrderingToProperty(String, String)}.
	 *
	 * @param uniqueName       the unique name of the column
	 * @param parentUniqueName the unique name of the table that the column must
	 *                         belong to
	 * @return the levels in their order as one text, or null when none are stored
	 */
	public String getOrderingAsString(String uniqueName, String parentUniqueName) {
		// only a column has levels, and it must be linked to the given table
		// @formatter:off
		String query = "select distinct ?header ?orderedLevels where {"
				+ "bind(<" + SEMOSS_PROPERTY_PREFIX + "/" + uniqueName + "> as ?header)"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "bind(<" + SEMOSS_CONCEPT_PREFIX + "/" + parentUniqueName + "> as ?parent)"
				+ "{?parent <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?parent <" + SEMOSS_PROPERTY_PREFIX + "> ?header}"
				+ "{?header <" + ORDERING_PRED + "> ?orderedLevels}"
				+ "}";
		// @formatter:on

		String ordering = null;
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			if (it.hasNext()) {
				Object[] row = it.next().getValues();
				ordering = row[1].toString();
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return ordering;
	}

	/**
	 * Describes all columns and joins of the frame, see
	 * {@link #getTableHeaderObjects(String[])}.
	 *
	 * @return the maps with the columns and the joins
	 */
	public Map<String, Object> getTableHeaderObjects() {
		return getTableHeaderObjects(new String[0]);
	}

	/**
	 * Describes the columns and joins of the frame. Headers that are marked as a
	 * primary key are left out.
	 * <p>
	 * The key {@code headers} holds a list with one map for each header, sorted by
	 * alias. A map has the unique name ({@code header}), the table
	 * ({@code parentNode}), the name to show ({@code alias} and
	 * {@code displayName}), the types ({@code dataType} and {@code adtlType}), the
	 * sources by database id ({@code qsName}) and the flags {@code isPrim} and
	 * {@code isDerived}. The key {@code joins} holds a list with one map for each
	 * join, with the keys {@code fromNode}, {@code toNode} and {@code joinType}.
	 *
	 * @param dataTypes the data types to return, or null or empty for all headers.
	 *                  {@code NUMBER} stands for the integer and double types, and
	 *                  a text type also returns factors.
	 * @return the maps with the columns and the joins
	 */
	public Map<String, Object> getTableHeaderObjects(String[] dataTypes) {
		// build filter for specific data types
		StringBuilder filter = new StringBuilder();
		if (dataTypes == null || dataTypes.length == 0) {
			// no filter, and optional keeps a header that has no data type
			filter.append("optional{?header <").append(OWL.DATATYPEPROPERTY).append("> ?dt}");
		} else {
			// builds filter(?dt = "A" || ?dt = "B") and then the pattern that reads ?dt
			filter.append("filter(");
			for (int i = 0; i < dataTypes.length; i++) {
				if (i != 0) {
					filter.append(" || ");
				}
				if (dataTypes[i].toUpperCase().equals("NUMBER")) {
					// we will do this for int / double
					filter.append("?dt = \"").append(SemossDataType.INT.toString()).append("\"").append(" || ")
							.append("?dt = \"").append(SemossDataType.DOUBLE.toString()).append("\"");
				} else {
					// clean data types to keep consistent
					SemossDataType type = SemossDataType.convertStringToDataType(dataTypes[i]);
					String cleanType = type.toString();
					filter.append("?dt = \"").append(cleanType).append("\"");
					if (type == SemossDataType.STRING) {
						// add factor as well
						filter.append(" || ");
						filter.append("?dt = \"").append(SemossDataType.FACTOR.toString()).append("\"");
					}
				}
			}
			filter.append(") {?header <").append(OWL.DATATYPEPROPERTY).append("> ?dt}");
		}

		// coalesce returns a default text for each fact that a header does not have.
		// The first part of the union reads the tables, which have no parent. The
		// second part reads the columns with their table as the parent.
		// @formatter:off
		String query = "select distinct "
				+ "?header "
				+ "(coalesce(?prim, 'false') as ?isPrim) "
				+ "(coalesce(?dt, 'unknown') as ?dataType) "
				+ "(coalesce(?adt, 'unknown') as ?adtlType) "
				+ "(coalesce(?qs, 'unknown') as ?qsName) "
				+ "(coalesce(?parent, 'none') as ?parentNode) "
				+ "(coalesce(?display, 'none') as ?alias) "
				+ "(coalesce(lcase(?display), 'none') as ?" + LOWER_ALIAS + ") "
				+ "(coalesce(?derived, 'false') as ?isDerived) "
				+ "where {"
				+ "{"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ filter.toString()
				+ "optional{?header <" + ADDTL_DATATYPE_PRED + "> ?adt}"
				+ "optional{?header <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "optional{?header <" + IS_PRIM_KEY_PRED + "> ?prim}"
				+ "optional{?header <" + ALIAS_PRED + "> ?display}"
				+ "optional{?header <" + IS_DERIVED_PRED + "> ?derived}"
				+ "bind('none' as ?parent)"
				+ "}"
				+ "union"
				+ "{"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "{?parent <" + SEMOSS_PROPERTY_PREFIX + "> ?header}"
				+ filter.toString()
				+ "optional{?header <" + ADDTL_DATATYPE_PRED + "> ?adt}"
				+ "optional{?header <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "optional{?header <" + IS_PRIM_KEY_PRED + "> ?prim}"
				+ "optional{?header <" + ALIAS_PRED + "> ?display}"
				+ "optional{?header <" + IS_DERIVED_PRED + "> ?derived}"
				+ "}"
				+ "filter(?header != <" + SEMOSS_CONCEPT_PREFIX + "> && " + "?header != <" + SEMOSS_PROPERTY_PREFIX + ">)"
				+ "}";
		// @formatter:on

		// A header with several sources has one row for each source. nameToIndex tells
		// where its map is in the list.
		Map<String, Integer> nameToIndex = new HashMap<String, Integer>();
		List<Map<String, Object>> headersList = new ArrayList<Map<String, Object>>();

		try {
			for (IHeadersDataRow dataRow : getRowsSortedByAlias(query)) {
				String[] headers = dataRow.getHeaders();
				Object[] values = dataRow.getValues();
				int numReturns = headers.length;

				String uniqueName = values[0].toString();
				String isPrim = values[1].toString();
				// we will ignore primary key headers as they cannot be used for calculations
				// they are only used as structural MM constructs for how data is connected
				if (isPrim.equals("true")) {
					continue;
				}

				boolean append = false;
				Map<String, Object> rowMap = null;
				if (nameToIndex.containsKey(uniqueName)) {
					append = true;
					rowMap = headersList.get(nameToIndex.get(uniqueName));
				} else {
					rowMap = new HashMap<String, Object>();
				}

				if (!append) {
					for (int i = 0; i < numReturns; i++) {
						if (headers[i].equals("qsName") && !values[i].toString().equals("unknown")) {
							// a source is stored as databaseId:::name, and is returned as a map from the id
							// of the database to its names
							String[] split = values[i].toString().split(":::");
							Map<String, List<String>> engineQsMap = new HashMap<String, List<String>>();
							List<String> qsNamesList = new ArrayList<>();
							qsNamesList.add(split[1]);
							engineQsMap.put(split[0], qsNamesList);
							rowMap.put(headers[i], engineQsMap);
						} else if (headers[i].equals("alias")) {
							rowMap.put(headers[i], values[i].toString());
							rowMap.put("displayName", values[i].toString());
						} else if (headers[i].equals("dataType")) {
							// TODO: need FE to respond to DOUBLE and INT
							// both number types are returned as NUMBER, and a factor is returned as STRING
							SemossDataType dt = SemossDataType.convertStringToDataType(values[i].toString());
							if (dt == SemossDataType.INT || dt == SemossDataType.DOUBLE) {
								rowMap.put("dataType", "NUMBER");
							} else if (dt == SemossDataType.FACTOR) {
								rowMap.put("dataType", "STRING");
							} else {
								rowMap.put("dataType", values[i]);
							}
						} else if (headers[i].equals(LOWER_ALIAS)) {
							// ignore
						} else {
							rowMap.put(headers[i], values[i]);
						}
					}
					// add the new map into the list
					headersList.add(rowMap);
					// store its index if we come back to it
					nameToIndex.put(uniqueName, headersList.size() - 1);
				} else {
					// there are a few things that we need to merge
					for (int i = 0; i < numReturns; i++) {
						// right now, only merge the qsName in case this column is used as a join
						// from one engine to another
						if (headers[i].equals("qsName") && !values[i].toString().equals("unknown")) {
							Map<String, List<String>> engineQsMap = (Map<String, List<String>>) rowMap.get("qsName");
							String[] split = values[i].toString().split(":::");
							if (engineQsMap.containsKey(split[0])) {
								List<String> qsNamesList = engineQsMap.get(split[0]);
								qsNamesList.add(split[1]);
							} else {
								List<String> qsNamesList = new ArrayList<>();
								qsNamesList.add(split[1]);
								engineQsMap.put(split[0], qsNamesList);
							}
						}
					}
				}
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// the joins, read with the same query as in getAllRelationships
		// @formatter:off
		String relQuery = "select ?fromNode ?toNode ?rel where {"
				+ "{?fromNode <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?toNode <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> <" + SEMOSS_RELATION_PREFIX + ">}"
				+ "{?fromNode ?rel ?toNode}"
				+ "filter(?rel != <" + SEMOSS_RELATION_PREFIX + ">)"
				+ "}";
		// @formatter:on

		List<Map<String, String>> relList = new ArrayList<Map<String, String>>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, relQuery)) {
			while (it.hasNext()) {
				Object[] row = it.next().getValues();
				Map<String, String> rel = new HashMap<String, String>();
				rel.put("fromNode", row[0].toString());
				rel.put("toNode", row[1].toString());
				// the name of the relation is FROM:TO:JOIN_TYPE, so the third part is the type
				// of the join
				rel.put("joinType", row[2].toString().split(":")[2]);
				relList.add(rel);
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		Map<String, Object> headersMap = new HashMap<String, Object>();
		headersMap.put("headers", headersList);
		headersMap.put("joins", relList);

		return headersMap;
	}

	/**
	 * Describes the tables, columns and joins of the frame with all of their names
	 * and sources.
	 * <p>
	 * The key {@code nodes} holds one map for each table, with its
	 * {@code conceptualName}, {@code alias}, {@code primKey}, {@code engineQs} (the
	 * names by database id) and {@code properties}. Each of the properties is a map
	 * with the first four of these keys. The key {@code edges} holds a list of maps
	 * with the keys {@code fromNode} and {@code toNode}.
	 *
	 * @return the maps with the tables and the joins
	 */
	public Map<String, Object> getComplexMetamodel() {
		Map<String, Object> metamodel = new HashMap<String, Object>();
		// One row for each table, source and column. The facts of a table are repeated
		// in each of its rows. coalesce returns a default text for a fact that is not
		// stored, and 'noprops' marks a table without columns.
		// @formatter:off
		String nodesQuery = "select distinct "
				+ "?concept "
				+ "(coalesce(?qs, 'unknown') as ?qsName) "
				+ "(coalesce(?alias, ?concept) as ?displayName) "
				+ "(coalesce(?prim, 'false') as ?primKey) "
				+ "(coalesce(?prop, 'noprops') as ?property) "
				+ "(coalesce(?property_qs, 'unknown') as ?propQsName) "
				+ "(coalesce(?property_alias, ?property) as ?propAlias) "
				+ "(coalesce(?property_prim, 'false') as ?propPrimKey) "
				+ "where {"
				+ "{?concept <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">} "
				+ "optional{?concept <" + QUERY_STRUCT_PRED + "> ?qs} "
				+ "optional{?concept <" + ALIAS_PRED + "> ?alias} "
				+ "optional{?concept <" + IS_PRIM_KEY_PRED + "> ?prim} "
				+ "optional " + "{"
				+ "{?prop <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">} "
				+ "{?concept <" + SEMOSS_PROPERTY_PREFIX + "> ?prop} "
				+ "optional{?prop <" + QUERY_STRUCT_PRED + "> ?property_qs} "
				+ "optional{?prop <" + ALIAS_PRED + "> ?property_alias} "
				+ "optional{?prop <" + IS_PRIM_KEY_PRED + "> ?property_prim} "
				+ "} "
				+ "filter(?concept != <" + SEMOSS_CONCEPT_PREFIX + ">)"
				// + "filter(?prop != <" + SEMOSS_PROPERTY_PREFIX + ">)"
				+ "}";
		// @formatter:on

		Map<String, Map<String, Object>> nodesMap = new HashMap<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, nodesQuery)) {
			while (it.hasNext()) {
				Object[] row = it.next().getValues();
				// concept values
				String conceptName = row[0].toString();
				String conceptQs = row[1].toString();
				String conceptAlias = row[2].toString();
				String conceptPrim = row[3].toString();

				// property values for concept
				String propertyName = row[4].toString();
				String propertyQs = row[5].toString();
				String propertyAlias = row[6].toString();
				String propertyPrim = row[7].toString();

				Map<String, Object> node = null;
				if (nodesMap.containsKey(conceptName)) {
					// we have seen this node before
					node = nodesMap.get(conceptName);
				} else {
					// new node
					// add the node info that can only appear once
					node = new HashMap<String, Object>();
					node.put("conceptualName", conceptName);
					node.put("alias", conceptAlias);
					node.put("primKey", Boolean.parseBoolean(conceptPrim));

					// also add in an empty property map so
					// we dont have to check for this
					node.put("properties", new HashMap<String, Map<String, Object>>());

					nodesMap.put(conceptName, node);
				}

				// Each row can have a source that is not in the node yet. It is stored as
				// databaseId:::name, and is added to the names of its database.
				if (!conceptQs.equals("unknown")) {
					Map<String, List<String>> conceptEngineQsMap = null;
					String[] conceptQsSplit = conceptQs.split(":::");
					if (node.containsKey("engineQs")) {
						conceptEngineQsMap = (Map<String, List<String>>) node.get("engineQs");
						if (conceptEngineQsMap.containsKey(conceptQsSplit[0])) {
							List<String> qsNamesList = conceptEngineQsMap.get(conceptQsSplit[0]);
							qsNamesList.add(conceptQsSplit[1]);
						} else {
							List<String> qsNamesList = new ArrayList<>();
							qsNamesList.add(conceptQsSplit[1]);
							conceptEngineQsMap.put(conceptQsSplit[0], qsNamesList);
						}
					} else {
						conceptEngineQsMap = new HashMap<String, List<String>>();
						List<String> qsNamesList = new ArrayList<>();
						qsNamesList.add(conceptQsSplit[1]);
						conceptEngineQsMap.put(conceptQsSplit[0], qsNamesList);
						node.put("engineQs", conceptEngineQsMap);
					}
				}

				// check if there are properties to add
				if (propertyName.equals("noprops")) {
					continue;
				}

				Map<String, Map<String, Object>> propertiesMap = (Map<String, Map<String, Object>>) node
						.get("properties");
				Map<String, Object> prop = null;
				if (propertiesMap.containsKey(propertyName)) {
					// we have seen this property before
					prop = propertiesMap.get(propertyName);
				} else {
					// new property
					// add the property info that will only appear once
					prop = new HashMap<String, Object>();
					prop.put("conceptualName", propertyName);
					prop.put("alias", propertyAlias);
					prop.put("primKey", Boolean.parseBoolean(propertyPrim));

					propertiesMap.put(propertyName, prop);
				}

				// the sources of a column are added in the same way as those of a table
				if (!propertyQs.equals("unknown")) {
					Map<String, List<String>> propEngineQsMap = null;
					String[] propertyQsSplit = propertyQs.split(":::");
					if (prop.containsKey("engineQs")) {
						propEngineQsMap = (Map<String, List<String>>) prop.get("engineQs");
						if (propEngineQsMap.containsKey(propertyQsSplit[0])) {
							List<String> qsNamesList = propEngineQsMap.get(propertyQsSplit[0]);
							qsNamesList.add(propertyQsSplit[1]);
						} else {
							List<String> qsNamesList = new ArrayList<>();
							qsNamesList.add(propertyQsSplit[1]);
							propEngineQsMap.put(propertyQsSplit[0], qsNamesList);
						}
					} else {
						propEngineQsMap = new HashMap<String, List<String>>();
						List<String> qsNamesList = new ArrayList<>();
						qsNamesList.add(propertyQsSplit[1]);
						propEngineQsMap.put(propertyQsSplit[0], qsNamesList);
						prop.put("engineQs", propEngineQsMap);
					}
				}
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// flatten out the properties information
		for (String key : nodesMap.keySet()) {
			Map<String, Map<String, Object>> properties = (Map<String, Map<String, Object>>) nodesMap.get(key)
					.get("properties");
			nodesMap.get(key).put("properties", properties.values());
		}

		// flatten out the nodes as well and store in return object
		metamodel.put("nodes", nodesMap.values());

		// Reads the pairs of joined tables. A pair is returned for its own relation and
		// for the base relation that the store works out.
		// @formatter:off
		String relQuery = "select ?fromNode ?toNode where {"
				+ "{?fromNode <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?toNode <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> <" + SEMOSS_RELATION_PREFIX + ">}"
				+ "{?fromNode ?rel ?toNode}"
				+ "}";
		// @formatter:on

		List<Map<String, String>> relList = new ArrayList<Map<String, String>>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, relQuery)) {
			while (it.hasNext()) {
				Object[] row = it.next().getValues();
				Map<String, String> rel = new HashMap<String, String>();
				rel.put("fromNode", row[0].toString());
				rel.put("toNode", row[1].toString());
				relList.add(rel);
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		metamodel.put("edges", relList);

		return metamodel;
	}

	/**
	 * Describes the tables, columns and joins of the frame in the form that
	 * {@code MasterDatabaseUtility.getMetamodelRDBMS} uses for a database.
	 * <p>
	 * The key {@code nodes} holds a {@link MetamodelVertex} for each table with the
	 * aliases of its columns. The key {@code edges} is for the joins, as maps with
	 * the keys {@code source}, {@code target} and {@code relation}.
	 *
	 * @param includeDataTypes true to also return the maps {@code dataTypes} and
	 *                         {@code additionalDataTypes}. Their keys are the alias
	 *                         of a table, or the alias of a table, two underscores
	 *                         and the alias of a column.
	 * @return the maps with the tables and the joins
	 */
	public Map<String, Object> getMetamodel(boolean includeDataTypes) {
		// One row for each table and column. coalesce returns a default text for a fact
		// that is not stored, and 'noprops' is the text for a table without columns.
		String nodesQuery = null;
		if (includeDataTypes) {
			// @formatter:off
			nodesQuery = "select distinct "
					+ "?concept "
					+ "(coalesce(?alias, ?concept) as ?displayName) "
					+ "(coalesce(?prop, 'noprops') as ?property) "
					+ "(coalesce(?property_alias, ?property) as ?propAlias) "
					+ "(coalesce(?cType, 'unknown') as ?conceptType) "
					+ "(coalesce(?cAdtlType, 'unknown') as ?conceptAdditionalType) "
					+ "(coalesce(?pType, 'unknown') as ?propertyType) "
					+ "(coalesce(?pAdtlType, 'unknown') as ?propertyAdditionalType) "
					+ "where {"
					+ "{?concept <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">} "
					+ "optional{?concept <" + ALIAS_PRED + "> ?alias} "
					+ "optional{?concept <" + OWL.DATATYPEPROPERTY + "> ?cType} "
					+ "optional{?concept <" + ADDTL_DATATYPE_PRED + "> ?cAdtlType}"
					+ "optional " + "{"
					+ "{?prop <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">} "
					+ "{?concept <" + SEMOSS_PROPERTY_PREFIX + "> ?prop} "
					+ "optional{?prop <" + ALIAS_PRED + "> ?property_alias} "
					+ "optional{?prop <" + OWL.DATATYPEPROPERTY + "> ?pType} "
					+ "optional{?prop <" + ADDTL_DATATYPE_PRED + "> ?pAdtlType}"
					+ "} "
					+ "filter(?concept != <" + SEMOSS_CONCEPT_PREFIX + ">)"
					+ "}";
			// @formatter:on
		} else {
			// @formatter:off
			nodesQuery = "select distinct "
					+ "?concept "
					+ "(coalesce(?alias, ?concept) as ?displayName) "
					+ "(coalesce(?prop, 'noprops') as ?property) "
					+ "(coalesce(?property_alias, ?property) as ?propAlias) "
					+ "where {"
					+ "{?concept <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">} "
					+ "optional{?concept <" + ALIAS_PRED + "> ?alias} "
					+ "optional " + "{"
					+ "{?prop <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">} "
					+ "{?concept <" + SEMOSS_PROPERTY_PREFIX + "> ?prop} "
					+ "optional{?prop <" + ALIAS_PRED + "> ?property_alias} "
					+ "} "
					+ "filter(?concept != <" + SEMOSS_CONCEPT_PREFIX + ">)"
					+ "}";
			// @formatter:on
		}

		Map<String, MetamodelVertex> nodeHash = new HashMap<>();
		Map<String, String> dataTypes = new HashMap<>();
		Map<String, String> additionalDataTypes = new HashMap<>();

		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, nodesQuery)) {
			while (it.hasNext()) {
				// position of the next value in the row, in the order of the select
				int index = 0;
				Object[] row = it.next().getValues();
				// concept values
				String conceptName = (String) row[index++];
				String conceptAlias = (String) row[index++];
				if (conceptAlias == null) {
					conceptAlias = conceptName;
				}
				// property values for concept
				String propertyName = (String) row[index++];
				String propertyAlias = (String) row[index++];
				if (propertyAlias == null) {
					propertyAlias = propertyName;
				}

				MetamodelVertex node = null;
				if (nodeHash.containsKey(conceptName)) {
					// we have seen this node before
					node = nodeHash.get(conceptName);

					if (includeDataTypes) {
						String conceptType = (String) row[index++];
						String conceptAdditionalType = (String) row[index++];

						if (!conceptType.equals("unknown")) {
							dataTypes.put(conceptAlias, conceptType);
						}
						if (!conceptAdditionalType.equals("unknown")) {
							additionalDataTypes.put(conceptAlias, conceptAdditionalType);
						}
					}
				} else {
					// new node
					// add the node info that can only appear once
					node = new MetamodelVertex(conceptName);
					nodeHash.put(conceptName, node);
				}

				node.addProperty(propertyAlias);

				if (includeDataTypes) {
					String propType = (String) row[index++];
					String propAdditionalType = (String) row[index++];

					// the text 'unknown' means that no type is stored
					if (!propType.equals("unknown")) {
						dataTypes.put(conceptAlias + "__" + propertyAlias, propType);
					}
					if (!propAdditionalType.equals("unknown")) {
						additionalDataTypes.put(conceptAlias + "__" + propertyAlias, propAdditionalType);
					}
				}
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// the pairs of tables that are linked by a relation
		// @formatter:off
		String relQuery = "select ?fromNode ?toNode where {"
				+ "{?fromNode <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?toNode <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> <" + SEMOSS_RELATION_PREFIX + ">}"
				+ "{?fromNode ?rel ?toNode}"
				+ "}";
		// @formatter:on

		Map<String, Map<String, String>> edgeHash = new HashMap<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, relQuery)) {
			while (it.hasNext()) {
				Object[] row = it.next().getValues();
				String startName = row[0].toString();
				String endName = row[1].toString();
				String relName = row[2].toString();

				Map<String, String> newEdge = new HashMap<>();
				// need to check to see if the idHash has it else put it in
				newEdge.put("source", startName);
				newEdge.put("target", endName);
				newEdge.put("relation", relName);
				edgeHash.put(endName + "-" + endName, newEdge);
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		Map<String, Object> finalHash = new HashMap<>();
		finalHash.put("nodes", nodeHash.values().toArray());
		finalHash.put("edges", edgeHash.values().toArray());
		if (includeDataTypes) {
			finalHash.put("dataTypes", dataTypes);
			finalHash.put("additionalDataTypes", additionalDataTypes);
		}
		return finalHash;
	}

	/**
	 * Builds a query that selects all columns of the frame, sorted by alias, and
	 * joins its tables. Headers that are marked as a primary key are left out.
	 *
	 * @param useAlias true to select each column by its alias only, false to select
	 *                 it by its table and column name
	 * @return the query struct
	 */
	public SelectQueryStruct getFlatTableQs(boolean useAlias) {
		SelectQueryStruct qs = new SelectQueryStruct();

		// query to get all headers + aliases
		// @formatter:off
		String query = "select distinct "
				+ "?header "
				+ "(coalesce(?display, ?header) as ?alias) "
				+ "(coalesce(?prim, 'false') as ?isPrim) "
				+ "(coalesce(lcase(?display), lcase(?header)) as ?" + LOWER_ALIAS + ") "
				+ "where { "
				+ "{ "
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">} "
				+ "optional{?header <" + ALIAS_PRED + "> ?display} "
				+ "optional{?header <" + IS_PRIM_KEY_PRED + "> ?prim} "
				+ "} "
				+ "union "
				+ "{ "
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">} "
				+ "optional{?header <" + IS_PRIM_KEY_PRED + "> ?prim} "
				+ "optional{?header <" + ALIAS_PRED + "> ?display} "
				+ "} "
				+ "filter(?header != <" + SEMOSS_CONCEPT_PREFIX + "> && " + "?header != <" + SEMOSS_PROPERTY_PREFIX + ">) "
				+ "}";
		// @formatter:on

		try {
			for (IHeadersDataRow dataRow : getRowsSortedByAlias(query)) {
				Object[] row = dataRow.getValues();
				// only a header without a primary key flag has the text 'false' here, because
				// the flag is stored as a boolean
				if (row[2].equals("false")) {
					String header = row[0].toString();
					String alias = row[1].toString();
					// a header without an alias has its unique name here, so keep only the column
					// name
					if (alias.contains("__")) {
						alias = alias.split("__")[1];
					}
					QueryColumnSelector qsSelector = new QueryColumnSelector();
					if (useAlias) {
						// the alias takes the place of the table, and no column is set
						qsSelector.setTable(alias);
					} else {
						if (header.contains("__")) {
							String[] split = header.split("__");
							qsSelector.setTable(split[0]);
							qsSelector.setColumn(split[1]);
						} else {
							// a header that is a table has no column, which the placeholder stands for
							qsSelector.setTable(header);
							qsSelector.setColumn(SelectQueryStruct.PRIM_KEY_PLACEHOLDER);
						}
					}
					qsSelector.setAlias(alias);
					qs.addSelector(qsSelector);
				}
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// add the joins, each one with the type that is stored for it
		List<String[]> allRelationships = this.getAllRelationships();
		for (String[] rel : allRelationships) {
			qs.addRelation(rel[0], rel[1], rel[2]);
		}

		return qs;
	}

	/**
	 * Lists all headers that have a data type. The result has the same form as that
	 * of {@code MasterDatabaseUtility.getAllTablesAndColumns}.
	 *
	 * @return an array for each header, with the table name, the column name and
	 *         the data type. For a header that is a table, the table name is also
	 *         the column name.
	 */
	public List<Object[]> getAllTablesAndColumns() {
		List<Object[]> ret = new ArrayList<>();

		// lcase works on text and gives no value for the URI in ?header. The sort value
		// is empty for all rows, so they keep the order in which they were added.
		// @formatter:off
		String query = "select distinct ?header ?datatype (lcase(?header) as ?" + LOWER_ALIAS + ") " + "where {"
				+ "{"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?header <" + OWL.DATATYPEPROPERTY + "> ?datatype}"
				+ "}"
				+ "union"
				+ "{"
				+ "{?header <" + RDF.TYPE + "> <" + SEMOSS_PROPERTY_PREFIX + ">}"
				+ "{?header <" + OWL.DATATYPEPROPERTY + "> ?datatype}"
				+ "}"
				+ "}";
		// @formatter:on

		try {
			for (IHeadersDataRow dataRow : getRowsSortedByAlias(query)) {
				Object[] row = dataRow.getValues();
				String header = (String) row[0];
				String type = (String) row[1];
				if (header.contains("__")) {
					String[] split = header.split("__");
					ret.add(new Object[] { split[0], split[1], type });
				} else {
					ret.add(new Object[] { header, header, type });
				}
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return ret;
	}

	/*
	 * METHODS TO MODIFY EXISTING META INFORMATION
	 */

	/**
	 * Replaces the data type of a table. The table must already have a data type.
	 *
	 * @param uniqueName  the unique name of the table
	 * @param newDataType the name of the new data type, or null to use
	 *                    {@code STRING}
	 */
	public void modifyDataTypeToVertex(String uniqueName, String newDataType) {
		// need to get the current value
		String curType = getHeaderTypeAsString(uniqueName, null);

		String sub = "";
		String pred = "";
		String obj = "";

		// remove the existing type
		sub = SEMOSS_CONCEPT_PREFIX + "/" + uniqueName;
		pred = OWL.DATATYPEPROPERTY.toString();
		obj = curType;
		this.myEng.removeStatement(new Object[] { sub, pred, obj, false });

		// add the new type
		setDataTypeToVertex(uniqueName, newDataType);
	}

	/**
	 * Replaces the data type of a column. The column must already have a data type.
	 *
	 * @param uniqueName  the unique name of the column
	 * @param parent      the unique name of the table of the column
	 * @param newDataType the name of the new data type, or null to use
	 *                    {@code STRING}
	 */
	public void modifyDataTypeToProperty(String uniqueName, String parent, String newDataType) {
		// need to get the current value
		String curType = getHeaderTypeAsString(uniqueName, parent);

		String sub = "";
		String pred = "";
		String obj = "";

		// remove the existing type
		sub = SEMOSS_PROPERTY_PREFIX + "/" + uniqueName;
		pred = OWL.DATATYPEPROPERTY.toString();
		obj = curType;
		this.myEng.removeStatement(new Object[] { sub, pred, obj, false });

		// add the new type
		setDataTypeToProperty(uniqueName, newDataType);
	}

	/**
	 * Replaces the additional data type of a column. The column must already have
	 * an additional data type.
	 *
	 * @param uniqueName            the unique name of the column
	 * @param parent                the unique name of the table of the column
	 * @param newAdditionalDataType the new additional data type
	 */
	public void modifyAdditionalDataTypeToProperty(String uniqueName, String parent, String newAdditionalDataType) {
		// need to get the current value
		String curType = getHeaderAdtlType(uniqueName, parent);

		String sub = "";
		String pred = "";
		String obj = "";

		// remove the existing type
		sub = SEMOSS_PROPERTY_PREFIX + "/" + uniqueName;
		pred = ADDTL_DATATYPE_PRED;
		obj = curType;
		this.myEng.removeStatement(new Object[] { sub, pred, obj, false });

		// add the new type
		setAddtlDataTypeToProperty(uniqueName, newAdditionalDataType);
	}

	/**
	 * Renames a column. The new column name also becomes the alias. The new name
	 * gets the primary key flag, the data type, the sources and the derived flag of
	 * the column. Other facts, such as the additional data type and a stored
	 * selector, are not copied.
	 *
	 * @param propertyName    the existing unique name of the column
	 * @param tableName       the unique name of the table of the column
	 * @param newPropertyName the new unique name of the column,
	 *                        {@code TABLE__COLUMN}
	 */
	public void modifyPropertyName(String propertyName, String tableName, String newPropertyName) {
		// stands for a fact that the column does not have
		final String EMPTY_VALUE = "not_present";

		// read all facts of the column first, because the loop below removes them
		// @formatter:off
		String headerPropertiesQuery = "select distinct "
				+ "?parent "
				+ "?property "
				+ "(coalesce(?prim, '" + EMPTY_VALUE + "') as ?isPrim) "
				+ "(coalesce(?dt, '" + EMPTY_VALUE + "') as ?dataType) "
				+ "(coalesce(?qs, '" + EMPTY_VALUE + "') as ?qsName) "
				+ "(coalesce(?alias, '" + EMPTY_VALUE + "') as ?displayName) "
				+ "(coalesce(?derived, '" + EMPTY_VALUE + "') as ?isDerived) "
				+ "where {"
				+ "BIND(<" + SEMOSS_CONCEPT_PREFIX + "/" + tableName + "> as ?parent)"
				+ "BIND(<" + SEMOSS_PROPERTY_PREFIX + "/" + propertyName + "> as ?property)"
				+ "{?parent <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?parent <" + SEMOSS_PROPERTY_PREFIX + "> ?property}"
				+ "optional{?property <" + OWL.DATATYPEPROPERTY + "> ?dt}"
				+ "optional{?property <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "optional{?property <" + IS_PRIM_KEY_PRED + "> ?prim}"
				+ "optional{?property <" + ALIAS_PRED + "> ?alias}"
				+ "optional{?property <" + IS_DERIVED_PRED + "> ?derived}"
				+ "}";
		// @formatter:on

		List<Object[]> propertyInfo = new ArrayList<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, headerPropertiesQuery)) {
			while (it.hasNext()) {
				propertyInfo.add(it.next().getValues());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// A URI cannot be edited, so each fact is removed from the existing URI and
		// added to the new one. A column with several sources has one row for each
		// source.
		for (Object[] headerPropRow : propertyInfo) {
			String tableUri = SEMOSS_CONCEPT_PREFIX + "/" + headerPropRow[0].toString();
			String propertyUri = SEMOSS_PROPERTY_PREFIX + "/" + headerPropRow[1].toString();
			String propertyIsPrimKey = headerPropRow[2].toString();
			String propertyDataType = headerPropRow[3].toString();
			String propertyQsInfo = headerPropRow[4].toString();
			String propertyAlias = headerPropRow[5].toString();
			String propertyDerived = headerPropRow[6].toString();

			String newPropertyUri = SEMOSS_PROPERTY_PREFIX + "/" + newPropertyName;

			this.myEng.removeStatement(new Object[] { tableUri, SEMOSS_PROPERTY_PREFIX, propertyUri, true });
			this.myEng.removeStatement(new Object[] { propertyUri, RDF.TYPE, SEMOSS_PROPERTY_PREFIX, true });

			this.myEng.addStatement(new Object[] { tableUri, SEMOSS_PROPERTY_PREFIX, newPropertyUri, true });
			this.myEng.addStatement(new Object[] { newPropertyUri, RDF.TYPE, SEMOSS_PROPERTY_PREFIX, true });

			if (!propertyIsPrimKey.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, IS_PRIM_KEY_PRED, propertyIsPrimKey, false });
				this.myEng.addStatement(new Object[] { newPropertyUri, IS_PRIM_KEY_PRED, propertyIsPrimKey, false });
			}
			if (!propertyDataType.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, OWL.DATATYPEPROPERTY, propertyDataType, false });
				this.myEng.addStatement(new Object[] { newPropertyUri, OWL.DATATYPEPROPERTY, propertyDataType, false });
			}
			if (!propertyQsInfo.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, QUERY_STRUCT_PRED, propertyQsInfo, false });
				this.myEng.addStatement(new Object[] { newPropertyUri, QUERY_STRUCT_PRED, propertyQsInfo, false });
			}
			if (!propertyAlias.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, ALIAS_PRED, propertyAlias, false });
			}
			// always add the new alias since this is what he want to display
			this.myEng.addStatement(new Object[] { newPropertyUri, ALIAS_PRED, newPropertyName.split("__")[1], false });
			if (!propertyDerived.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, IS_DERIVED_PRED, propertyDerived, false });
				this.myEng.addStatement(new Object[] { newPropertyUri, IS_DERIVED_PRED, propertyDerived, false });
			}
		}
	}

	/**
	 * Renames a table, together with its columns and joins. This is used when a
	 * frame is copied or moves between R and SQL, because the name of the table
	 * changes then while the names of the columns stay the same. The new name also
	 * becomes the alias of the table. Nothing happens when both names are the same.
	 *
	 * @param oldTableName the existing unique name of the table
	 * @param newTableName the new unique name of the table
	 */
	public void modifyVertexName(String oldTableName, String newTableName) {
		if (oldTableName.equals(newTableName)) {
			return;
		}

		// stands for a fact that a header does not have
		final String EMPTY_VALUE = "not_present";

		// first query to get all the information on the header
		// @formatter:off
		String headerInfoQuery = "select distinct "
				+ "?header "
				+ "(coalesce(?prim, '" + EMPTY_VALUE + "') as ?isPrim) "
				+ "(coalesce(?dt, '" + EMPTY_VALUE + "') as ?dataType) "
				+ "(coalesce(?qs, '" + EMPTY_VALUE + "') as ?qsName) "
				+ "(coalesce(?alias, '" + EMPTY_VALUE + "') as ?displayName) "
				+ "(coalesce(?derived, '" + EMPTY_VALUE + "') as ?isDerived) "
				+ "where {"
				+ "BIND(<" + SEMOSS_CONCEPT_PREFIX + "/" + oldTableName + "> as ?header)"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "optional{?header <" + OWL.DATATYPEPROPERTY + "> ?dt}"
				+ "optional{?header <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "optional{?header <" + IS_PRIM_KEY_PRED + "> ?prim}"
				+ "optional{?header <" + ALIAS_PRED + "> ?alias}"
				+ "optional{?header <" + IS_DERIVED_PRED + "> ?derived}"
				+ "}";
		// @formatter:on

		List<Object[]> headerInfo = new ArrayList<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, headerInfoQuery)) {
			while (it.hasNext()) {
				headerInfo.add(it.next().getValues());
			}

		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// second query to get all the header to properties triples
		// @formatter:off
		String headerPropertiesQuery = "select distinct "
				+ "?header "
				+ "?property "
				+ "(coalesce(?prim, '" + EMPTY_VALUE + "') as ?isPrim) "
				+ "(coalesce(?dt, '" + EMPTY_VALUE + "') as ?dataType) "
				+ "(coalesce(?qs, '" + EMPTY_VALUE + "') as ?qsName) "
				+ "(coalesce(?alias, '" + EMPTY_VALUE + "') as ?displayName) "
				+ "(coalesce(?derived, '" + EMPTY_VALUE + "') as ?isDerived) "
				+ "where {"
				+ "BIND(<" + SEMOSS_CONCEPT_PREFIX + "/" + oldTableName + "> as ?header)"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?header <" + SEMOSS_PROPERTY_PREFIX + "> ?property}"
				+ "optional{?property <" + OWL.DATATYPEPROPERTY + "> ?dt}"
				+ "optional{?property <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "optional{?property <" + IS_PRIM_KEY_PRED + "> ?prim}"
				+ "optional{?property <" + ALIAS_PRED + "> ?alias}"
				+ "optional{?property <" + IS_DERIVED_PRED + "> ?derived}"
				+ "}";
		// @formatter:on

		List<Object[]> headerProperties = new ArrayList<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, headerPropertiesQuery)) {
			while (it.hasNext()) {
				headerProperties.add(it.next().getValues());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// third query to get the relations that start at this table
		// @formatter:off
		String upstreamRelsQuery = "select distinct "
				+ "?myHeader "
				+ "?rel "
				+ "?otherHeader "
				+ "where {"
				+ "BIND(<" + SEMOSS_CONCEPT_PREFIX + "/" + oldTableName + "> as ?myHeader)"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?otherHeader <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> <" + SEMOSS_RELATION_PREFIX + ">}"
				+ "{?myHeader ?rel ?otherHeader}"
				+ "}";
		// @formatter:on

		List<Object[]> upstreamRels = new ArrayList<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, upstreamRelsQuery)) {
			while (it.hasNext()) {
				upstreamRels.add(it.next().getValues());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// fourth query to get the relations that end at this table
		// @formatter:off
		String downstreamRelsQuery = "select distinct "
				+ "?otherHeader "
				+ "?rel "
				+ "?myHeader "
				+ "where {"
				+ "BIND(<" + SEMOSS_CONCEPT_PREFIX + "/" + oldTableName + "> as ?myHeader)"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?otherHeader <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> <" + SEMOSS_RELATION_PREFIX + ">}"
				+ "{?otherHeader ?rel ?myHeader}"
				+ "}";
		// @formatter:on

		List<Object[]> downstreamRels = new ArrayList<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, downstreamRelsQuery)) {
			while (it.hasNext()) {
				downstreamRels.add(it.next().getValues());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// the URI that takes the place of the existing one
		String newTableUri = SEMOSS_CONCEPT_PREFIX + "/" + newTableName;

		// now that we have all the info, we remove and insert new triples
		for (Object[] headerRow : headerInfo) {
			String tableUri = SEMOSS_CONCEPT_PREFIX + "/" + headerRow[0].toString();
			String isPrimKey = headerRow[1].toString();
			String dataType = headerRow[2].toString();
			String qsInfo = headerRow[3].toString();
			String alias = headerRow[4].toString();
			String derived = headerRow[5].toString();

			// triples to delete and insert
			this.myEng.removeStatement(new Object[] { tableUri, RDFS.SUBCLASSOF, SEMOSS_CONCEPT_PREFIX, true });
			this.myEng.addStatement(new Object[] { newTableUri, RDFS.SUBCLASSOF, SEMOSS_CONCEPT_PREFIX, true });
			if (!isPrimKey.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { tableUri, IS_PRIM_KEY_PRED, isPrimKey, false });
				this.myEng.addStatement(new Object[] { newTableUri, IS_PRIM_KEY_PRED, isPrimKey, false });
			}
			if (!dataType.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { tableUri, OWL.DATATYPEPROPERTY, dataType, false });
				this.myEng.addStatement(new Object[] { newTableUri, OWL.DATATYPEPROPERTY, dataType, false });
			}
			if (!qsInfo.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { tableUri, QUERY_STRUCT_PRED, qsInfo, false });
				this.myEng.addStatement(new Object[] { newTableUri, QUERY_STRUCT_PRED, qsInfo, false });
			}
			if (!alias.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { tableUri, ALIAS_PRED, alias, false });
			}
			// always add the new alias since this is what he want to display
			this.myEng.addStatement(new Object[] { newTableUri, ALIAS_PRED, newTableName, false });
			if (!derived.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { tableUri, IS_DERIVED_PRED, derived, false });
				this.myEng.addStatement(new Object[] { newTableUri, IS_DERIVED_PRED, derived, false });
			}
		}

		// the columns get the new table name in front of the two underscores
		for (Object[] headerPropRow : headerProperties) {
			String tableUri = SEMOSS_CONCEPT_PREFIX + "/" + headerPropRow[0].toString();
			String propertyUri = SEMOSS_PROPERTY_PREFIX + "/" + headerPropRow[1].toString();
			String propertyIsPrimKey = headerPropRow[2].toString();
			String propertyDataType = headerPropRow[3].toString();
			String propertyQsInfo = headerPropRow[4].toString();
			String propertyAlias = headerPropRow[5].toString();
			String propertyDerived = headerPropRow[6].toString();

			String newPropertyUri = SEMOSS_PROPERTY_PREFIX + "/" + newTableName + "__"
					+ headerPropRow[1].toString().split("__")[1];

			this.myEng.removeStatement(new Object[] { tableUri, SEMOSS_PROPERTY_PREFIX, propertyUri, true });
			this.myEng.removeStatement(new Object[] { propertyUri, RDF.TYPE, SEMOSS_PROPERTY_PREFIX, true });

			this.myEng.addStatement(new Object[] { newTableUri, SEMOSS_PROPERTY_PREFIX, newPropertyUri, true });
			this.myEng.addStatement(new Object[] { newPropertyUri, RDF.TYPE, SEMOSS_PROPERTY_PREFIX, true });

			if (!propertyIsPrimKey.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, IS_PRIM_KEY_PRED, propertyIsPrimKey, false });
				this.myEng.addStatement(new Object[] { newPropertyUri, IS_PRIM_KEY_PRED, propertyIsPrimKey, false });
			}
			if (!propertyDataType.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, OWL.DATATYPEPROPERTY, propertyDataType, false });
				this.myEng.addStatement(new Object[] { newPropertyUri, OWL.DATATYPEPROPERTY, propertyDataType, false });
			}
			if (!propertyQsInfo.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, QUERY_STRUCT_PRED, propertyQsInfo, false });
				this.myEng.addStatement(new Object[] { newPropertyUri, QUERY_STRUCT_PRED, propertyQsInfo, false });
			}
			if (!propertyAlias.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, ALIAS_PRED, propertyAlias, false });
				this.myEng.addStatement(new Object[] { newPropertyUri, ALIAS_PRED, propertyAlias, false });
			}
			if (!propertyDerived.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, IS_DERIVED_PRED, propertyDerived, false });
				this.myEng.addStatement(new Object[] { newPropertyUri, IS_DERIVED_PRED, propertyDerived, false });
			}
		}

		// the name of a relation holds the table names, so its declaration and the link
		// between the tables both change
		for (Object[] upRel : upstreamRels) {
			String myTableUri = SEMOSS_CONCEPT_PREFIX + "/" + upRel[0].toString();
			String relUri = SEMOSS_RELATION_PREFIX + "/" + upRel[1].toString();
			String otherTableUri = SEMOSS_CONCEPT_PREFIX + "/" + upRel[2].toString();

			String newRelUri = newTableName + ":" + upRel[2].toString();

			this.myEng.removeStatement(new Object[] { relUri, RDFS.SUBPROPERTYOF, SEMOSS_RELATION_PREFIX, true });
			this.myEng.addStatement(new Object[] { newRelUri, RDFS.SUBPROPERTYOF, SEMOSS_RELATION_PREFIX, true });

			this.myEng.removeStatement(new Object[] { myTableUri, relUri, otherTableUri, true });
			this.myEng.addStatement(new Object[] { newTableUri, newRelUri, otherTableUri, true });
		}

		// the same for the relations that end at this table
		for (Object[] downRel : downstreamRels) {
			String otherTableUri = SEMOSS_CONCEPT_PREFIX + "/" + downRel[0].toString();
			String relUri = SEMOSS_RELATION_PREFIX + "/" + downRel[1].toString();
			String myTableUri = SEMOSS_CONCEPT_PREFIX + "/" + downRel[2].toString();

			String newRelUri = downRel[0].toString() + ":" + newTableName;

			this.myEng.removeStatement(new Object[] { relUri, RDFS.SUBPROPERTYOF, SEMOSS_RELATION_PREFIX, true });
			this.myEng.addStatement(new Object[] { newRelUri, RDFS.SUBPROPERTYOF, SEMOSS_RELATION_PREFIX, true });

			this.myEng.removeStatement(new Object[] { otherTableUri, relUri, myTableUri, true });
			this.myEng.addStatement(new Object[] { otherTableUri, newRelUri, myTableUri, true });
		}
	}

	/**
	 * Removes a table, together with its columns and joins.
	 *
	 * @param tableName the unique name of the table
	 */
	public void dropVertex(String tableName) {
		// stands for a fact that a header does not have
		final String EMPTY_VALUE = "not_present";

		// first query to get all the information on the header
		// @formatter:off
		String headerInfoQuery = "select distinct "
				+ "?header "
				+ "(coalesce(?prim, '" + EMPTY_VALUE + "') as ?isPrim) "
				+ "(coalesce(?dt, '" + EMPTY_VALUE + "') as ?dataType) "
				+ "(coalesce(?qs, '" + EMPTY_VALUE + "') as ?qsName) "
				+ "(coalesce(?alias, '" + EMPTY_VALUE + "') as ?displayName) "
				+ "(coalesce(?derived, '" + EMPTY_VALUE + "') as ?isDerived) "
				+ "where {"
				+ "BIND(<" + SEMOSS_CONCEPT_PREFIX + "/" + tableName + "> as ?header)"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "optional{?header <" + OWL.DATATYPEPROPERTY + "> ?dt}"
				+ "optional{?header <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "optional{?header <" + IS_PRIM_KEY_PRED + "> ?prim}"
				+ "optional{?header <" + ALIAS_PRED + "> ?alias}"
				+ "optional{?header <" + IS_DERIVED_PRED + "> ?derived}"
				+ "}";
		// @formatter:on

		List<Object[]> headerInfo = new ArrayList<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, headerInfoQuery)) {
			while (it.hasNext()) {
				headerInfo.add(it.next().getValues());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// second query to get all the header to properties triples
		// @formatter:off
		String headerPropertiesQuery = "select distinct "
				+ "?header "
				+ "?property "
				+ "(coalesce(?prim, '" + EMPTY_VALUE + "') as ?isPrim) "
				+ "(coalesce(?dt, '" + EMPTY_VALUE + "') as ?dataType) "
				+ "(coalesce(?qs, '" + EMPTY_VALUE + "') as ?qsName) "
				+ "(coalesce(?alias, '" + EMPTY_VALUE + "') as ?displayName) "
				+ "(coalesce(?derived, '" + EMPTY_VALUE + "') as ?isDerived) "
				+ "where {"
				+ "BIND(<" + SEMOSS_CONCEPT_PREFIX + "/" + tableName + "> as ?header)"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?header <" + SEMOSS_PROPERTY_PREFIX + "> ?property}"
				+ "optional{?property <" + OWL.DATATYPEPROPERTY + "> ?dt}"
				+ "optional{?property <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "optional{?property <" + IS_PRIM_KEY_PRED + "> ?prim}"
				+ "optional{?property <" + ALIAS_PRED + "> ?alias}"
				+ "optional{?property <" + IS_DERIVED_PRED + "> ?derived}"
				+ "}";
		// @formatter:on

		List<Object[]> headerProperties = new ArrayList<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, headerPropertiesQuery)) {
			while (it.hasNext()) {
				headerProperties.add(it.next().getValues());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// third query to get the relations that start at this table
		// @formatter:off
		String upstreamRelsQuery = "select distinct "
				+ "?myHeader "
				+ "?rel "
				+ "?otherHeader "
				+ "where {"
				+ "BIND(<" + SEMOSS_CONCEPT_PREFIX + "/" + tableName + "> as ?myHeader)"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?otherHeader <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> <" + SEMOSS_RELATION_PREFIX + ">}"
				+ "{?myHeader ?rel ?otherHeader}"
				+ "}";
		// @formatter:on

		List<Object[]> upstreamRels = new ArrayList<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, upstreamRelsQuery)) {
			while (it.hasNext()) {
				upstreamRels.add(it.next().getValues());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// fourth query to get the relations that end at this table
		// @formatter:off
		String downstreamRelsQuery = "select distinct "
				+ "?otherHeader "
				+ "?rel "
				+ "?myHeader "
				+ "where {"
				+ "BIND(<" + SEMOSS_CONCEPT_PREFIX + "/" + tableName + "> as ?myHeader)"
				+ "{?header <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?otherHeader <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> <" + SEMOSS_RELATION_PREFIX + ">}"
				+ "{?otherHeader ?rel ?myHeader}"
				+ "}";
		// @formatter:on

		List<Object[]> downstreamRels = new ArrayList<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, downstreamRelsQuery)) {
			while (it.hasNext()) {
				downstreamRels.add(it.next().getValues());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		// all facts are known, so remove them one by one, first those of the table
		for (Object[] headerRow : headerInfo) {
			String tableUri = SEMOSS_CONCEPT_PREFIX + "/" + headerRow[0].toString();
			String isPrimKey = headerRow[1].toString();
			String dataType = headerRow[2].toString();
			String qsInfo = headerRow[3].toString();
			String alias = headerRow[4].toString();
			String derived = headerRow[5].toString();

			this.myEng.removeStatement(new Object[] { tableUri, RDFS.SUBCLASSOF, SEMOSS_CONCEPT_PREFIX, true });
			if (!isPrimKey.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { tableUri, IS_PRIM_KEY_PRED, isPrimKey, false });
			}
			if (!dataType.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { tableUri, OWL.DATATYPEPROPERTY, dataType, false });
			}
			if (!qsInfo.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { tableUri, QUERY_STRUCT_PRED, qsInfo, false });
			}
			if (!alias.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { tableUri, ALIAS_PRED, alias, false });
			}
			if (!derived.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { tableUri, IS_DERIVED_PRED, derived, false });
			}
		}

		// then the columns
		for (Object[] headerPropRow : headerProperties) {
			String tableUri = SEMOSS_CONCEPT_PREFIX + "/" + headerPropRow[0].toString();
			String propertyUri = SEMOSS_PROPERTY_PREFIX + "/" + headerPropRow[1].toString();
			String propertyIsPrimKey = headerPropRow[2].toString();
			String propertyDataType = headerPropRow[3].toString();
			String propertyQsInfo = headerPropRow[4].toString();
			String propertyAlias = headerPropRow[5].toString();
			String propertyDerived = headerPropRow[6].toString();

			this.myEng.removeStatement(new Object[] { tableUri, SEMOSS_PROPERTY_PREFIX, propertyUri, true });
			this.myEng.removeStatement(new Object[] { propertyUri, RDF.TYPE, SEMOSS_PROPERTY_PREFIX, true });

			if (!propertyIsPrimKey.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, IS_PRIM_KEY_PRED, propertyIsPrimKey, false });
			}
			if (!propertyDataType.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, OWL.DATATYPEPROPERTY, propertyDataType, false });
			}
			if (!propertyQsInfo.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, QUERY_STRUCT_PRED, propertyQsInfo, false });
			}
			if (!propertyAlias.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, ALIAS_PRED, propertyAlias, false });
			}
			if (!propertyDerived.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, IS_DERIVED_PRED, propertyDerived, false });
			}
		}

		// then the declaration and the link of each relation
		for (Object[] upRel : upstreamRels) {
			String myTableUri = SEMOSS_CONCEPT_PREFIX + "/" + upRel[0].toString();
			String relUri = SEMOSS_RELATION_PREFIX + "/" + upRel[1].toString();
			String otherTableUri = SEMOSS_CONCEPT_PREFIX + "/" + upRel[2].toString();

			this.myEng.removeStatement(new Object[] { relUri, RDFS.SUBPROPERTYOF, SEMOSS_RELATION_PREFIX, true });
			this.myEng.removeStatement(new Object[] { myTableUri, relUri, otherTableUri, true });
		}

		for (Object[] downRel : downstreamRels) {
			String otherTableUri = SEMOSS_CONCEPT_PREFIX + "/" + downRel[0].toString();
			String relUri = SEMOSS_RELATION_PREFIX + "/" + downRel[1].toString();
			String myTableUri = SEMOSS_CONCEPT_PREFIX + "/" + downRel[2].toString();

			this.myEng.removeStatement(new Object[] { relUri, RDFS.SUBPROPERTYOF, SEMOSS_RELATION_PREFIX, true });
			this.myEng.removeStatement(new Object[] { otherTableUri, relUri, myTableUri, true });
		}
	}

	/**
	 * Removes a column from a table.
	 *
	 * @param propertyName the unique name of the column
	 * @param tableName    the unique name of the table of the column
	 */
	public void dropProperty(String propertyName, String tableName) {
		// stands for a fact that the column does not have
		final String EMPTY_VALUE = "not_present";

		// A triple is removed by its exact content, so the query reads the facts first.
		// @formatter:off
		String headerPropertiesQuery = "select distinct "
				+ "?parent "
				+ "?property "
				+ "(coalesce(?prim, '" + EMPTY_VALUE + "') as ?isPrim) "
				+ "(coalesce(?dt, '" + EMPTY_VALUE + "') as ?dataType) "
				+ "(coalesce(?qs, '" + EMPTY_VALUE + "') as ?qsName) "
				+ "(coalesce(?alias, '" + EMPTY_VALUE + "') as ?displayName) "
				+ "(coalesce(?derived, '" + EMPTY_VALUE + "') as ?isDerived) "
				+ "where {"
				+ "BIND(<" + SEMOSS_CONCEPT_PREFIX + "/" + tableName + "> as ?parent)"
				+ "BIND(<" + SEMOSS_PROPERTY_PREFIX + "/" + propertyName + "> as ?property)"
				+ "{?parent <" + RDFS.SUBCLASSOF + "> <" + SEMOSS_CONCEPT_PREFIX + ">}"
				+ "{?parent <" + SEMOSS_PROPERTY_PREFIX + "> ?property}"
				+ "optional{?property <" + OWL.DATATYPEPROPERTY + "> ?dt}"
				+ "optional{?property <" + QUERY_STRUCT_PRED + "> ?qs}"
				+ "optional{?property <" + IS_PRIM_KEY_PRED + "> ?prim}"
				+ "optional{?property <" + ALIAS_PRED + "> ?alias}"
				+ "optional{?property <" + IS_DERIVED_PRED + "> ?derived}"
				+ "}";
		// @formatter:on

		List<Object[]> propertyInfo = new ArrayList<>();
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, headerPropertiesQuery)) {
			while (it.hasNext()) {
				propertyInfo.add(it.next().getValues());
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		for (Object[] headerPropRow : propertyInfo) {
			String tableUri = SEMOSS_CONCEPT_PREFIX + "/" + headerPropRow[0].toString();
			String propertyUri = SEMOSS_PROPERTY_PREFIX + "/" + headerPropRow[1].toString();
			String propertyIsPrimKey = headerPropRow[2].toString();
			String propertyDataType = headerPropRow[3].toString();
			String propertyQsInfo = headerPropRow[4].toString();
			String propertyAlias = headerPropRow[5].toString();
			String propertyDerived = headerPropRow[6].toString();

			this.myEng.removeStatement(new Object[] { tableUri, SEMOSS_PROPERTY_PREFIX, propertyUri, true });
			this.myEng.removeStatement(new Object[] { propertyUri, RDF.TYPE, SEMOSS_PROPERTY_PREFIX, true });

			if (!propertyIsPrimKey.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, IS_PRIM_KEY_PRED, propertyIsPrimKey, false });
			}
			if (!propertyDataType.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, OWL.DATATYPEPROPERTY, propertyDataType, false });
			}
			if (!propertyQsInfo.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, QUERY_STRUCT_PRED, propertyQsInfo, false });
			}
			if (!propertyAlias.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, ALIAS_PRED, propertyAlias, false });
			}
			if (!propertyDerived.equals(EMPTY_VALUE)) {
				this.myEng.removeStatement(new Object[] { propertyUri, IS_DERIVED_PRED, propertyDerived, false });
			}
		}
	}

	/**
	 * Copies the metadata into a new object with its own store.
	 *
	 * @return the copy
	 */
	public OwlTemporalEngineMeta copy() {
		OwlTemporalEngineMeta newMeta = new OwlTemporalEngineMeta();

		// @formatter:off
		String query = "select distinct ?s ?p ?o where {"
				+ "?s ?p ?o"
				+ "}";
		// @formatter:on
		try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.myEng, query)) {
			while (it.hasNext()) {
				IHeadersDataRow row = it.next();
				Object[] rawRow = row.getRawValues();
				Object[] cleanRow = row.getValues();

				String subUri = rawRow[0].toString();
				String predUri = rawRow[1].toString();

				Object obj = null;
				Boolean isConcept = false;

				// the object of these predicates is stored as text, and the object of all
				// others is stored as a URI
				if (predUri.equals(IS_PRIM_KEY_PRED) || predUri.equals(IS_DERIVED_PRED)
						|| predUri.equals(QUERY_STRUCT_PRED) || predUri.equals(ALIAS_PRED)
						|| predUri.equals(OWL.DATATYPEPROPERTY.toString()) || predUri.equals(ADDTL_DATATYPE_PRED)) {
					obj = cleanRow[2].toString();
					isConcept = false;
				} else {
					obj = rawRow[2].toString();
					isConcept = true;
				}

				newMeta.myEng.addStatement(new Object[] { subUri, predUri, obj, isConcept });
			}
		} catch (Exception e) {
			classLogger.error("Error querying frame metadata in OwlTemporalEngineMeta", e);
		}

		return newMeta;
	}

	/**
	 * Saves the metadata to a file without encryption.
	 *
	 * @param fileName the path of the file
	 * @throws IOException if the file cannot be written
	 */
	public void save(String fileName) throws IOException {
		save(fileName, null);
	}

	/**
	 * Saves the metadata to a file as RDF/XML, which
	 * {@link #OwlTemporalEngineMeta(String, Cipher)} can load.
	 *
	 * @param fileName the path of the file
	 * @param cipher   the cipher that encrypts the file, or null to write it
	 *                 without encryption
	 * @throws IOException if the file cannot be written
	 */
	public void save(String fileName, Cipher cipher) throws IOException {
		RepositoryConnection rc = this.myEng.getRepositoryConnection();
		if (cipher == null) {
			try (FileWriter fw = new FileWriter(fileName)) {
				RDFXMLWriter writer = new RDFXMLWriter(fw);
				rc.export(writer);
			} catch (Exception e) {
				throw new IOException("Error occurred attempting to save frame metadata");
			}
		} else {
			// the cipher stream encrypts the content while it is written
			try (OutputStream os = new BufferedOutputStream(
					new CipherOutputStream(new FileOutputStream(fileName), cipher))) {
				RDFXMLWriter writer = new RDFXMLWriter(os);
				rc.export(writer);
			} catch (Exception e) {
				throw new IOException("Error occurred attempting to save frame metadata");
			}
		}
	}

	/**
	 * Removes all facts and closes the store. The metadata cannot be used after
	 * that.
	 */
	public void close() {
		this.myEng.close();
	}

}
