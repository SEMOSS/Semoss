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

import java.io.Closeable;
import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.jena.vocabulary.OWL;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRDFDatabase;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.rdf.RDFFileRDF4JEngine;
import prerna.masterdatabase.utility.MetadataUtility;
import prerna.query.querystruct.AbstractQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

/**
 * Changes the OWL metadata of a database: adds, removes and renames concepts,
 * properties and relations. {@link AbstractOWLEngine} explains how they are
 * named and stored.
 * <p>
 * Each change is made on the triples in memory. {@link #export()} writes them
 * to the OWL file. Only the metadata changes, the tables and data of the
 * database stay as they are.
 * <p>
 * Get the writer from {@link OWLEngineFactory#getWriteOWL()} and close it when
 * the work is done, because it holds a lock. The same object is given to the
 * next caller, so its maps of known concepts, properties and relations live as
 * long as the database is open.
 */
public class WriteOWLEngine extends AbstractOWLEngine implements Closeable {

	private static final Logger classLogger = LogManager.getLogger(WriteOWLEngine.class);

	/** Format of the time that is stored with each export. */
	private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy:MM:dd HH:mm:ss");

	// predicates whose object is a literal value rather than a URI
	private static final Set<String> LITERAL_PREDICATES = new HashSet<>();
	static {
		LITERAL_PREDICATES.add(RDFS.LABEL.toString());
		LITERAL_PREDICATES.add(OWL.sameAs.toString());
		LITERAL_PREDICATES.add(RDFS.COMMENT.toString());
		LITERAL_PREDICATES.add(SEMOSS_URI_PREFIX + DEFAULT_PROP_CLASS + "/UNIQUE");
		LITERAL_PREDICATES.add(CONCEPTUAL_RELATION_URI);
		LITERAL_PREDICATES.add(RDFS.DOMAIN.toString());
	}
	/** The known concepts: table name to physical URI. */
	protected Map<String, String> conceptHash = new HashMap<>();
	/**
	 * The known relations. The key is the from table, the to table and the name of
	 * the relation, joined without a separator. The value is the URI of the
	 * relation.
	 */
	protected Map<String, String> relationHash = new HashMap<>();
	/** The known properties: {@code TABLE%COLUMN} to physical URI. */
	protected Map<String, String> propHash = new HashMap<>();
	/** The pixel names of the concepts that this object added or renamed. */
	protected Set<String> pixelNames = new HashSet<>();

	// guards all writes to the shared OWL; reentrant and owner-aware, so close()
	// can safely no-op when the current thread does not hold it
	private final ReentrantLock writeLock;
	/**
	 * The type of the database, which decides how the URI of a property is built.
	 */
	private IDatabaseEngine.DATABASE_TYPE dbType = IDatabaseEngine.DATABASE_TYPE.RDBMS;

	/**
	 * Creates a writer and reads the existing concepts, properties and relations. A
	 * null lock is refused with a {@link NullPointerException}.
	 *
	 * @param writeLock      the lock that the caller holds while it uses the writer
	 * @param baseDataEngine the engine that holds the triples of the OWL file
	 * @param dbType         the type of the database that the metadata belongs to
	 * @param engineId       the id of the database
	 * @param engineName     the name of the database
	 */
	public WriteOWLEngine(ReentrantLock writeLock, RDFFileRDF4JEngine baseDataEngine,
			IDatabaseEngine.DATABASE_TYPE dbType, String engineId, String engineName) {
		super(baseDataEngine, engineId, engineName);
		this.dbType = dbType;

		if (writeLock == null) {
			throw new NullPointerException("Cannot have a null write lock");
		}

		loadDatabaseValues();

		this.writeLock = writeLock;
	}

	/**
	 * Releases the write lock, so that the next thread can get the writer. The
	 * triples stay loaded and changes are not written to the file. Call
	 * {@link #export()} before.
	 */
	@Override
	public void close() throws IOException {
		// only unlock if this thread actually holds the lock; a stray/double close()
		// then becomes a no-op instead of throwing IllegalMonitorStateException
		if (this.writeLock.isHeldByCurrentThread()) {
			this.writeLock.unlock();
		}
	}

	/**
	 * Reads the concepts, properties and relations from the triples and replaces
	 * the maps of known names with them.
	 */
	protected void loadDatabaseValues() {
		Map<String, String> conceptHash = new HashMap<>();
		Map<String, String> propHash = new HashMap<>();
		Map<String, String> relationHash = new HashMap<>();

		// The property URIs of these types end with COLUMN/TABLE, so the column is the
		// part before the last one. For the other types the last part is used.
		boolean isRdbms = (this.dbType == IDatabaseEngine.DATABASE_TYPE.RDBMS
				|| this.dbType == IDatabaseEngine.DATABASE_TYPE.IMPALA);

		List<String> concepts = this.getPhysicalConcepts();
		for (String cUri : concepts) {
			String tableName = Utility.getInstanceName(cUri);
			// add to concept hash
			conceptHash.put(tableName, cUri);

			// add all the props as well
			List<String> props = this.getPropertyUris4PhysicalUri(cUri);
			for (String p : props) {
				String propName = null;
				if (isRdbms) {
					propName = Utility.getClassName(p);
				} else {
					propName = Utility.getInstanceName(p);
				}

				// the key has the same form as in addProp: TABLE%COLUMN
				propHash.put(tableName + "%" + propName, p);
			}
		}

		List<String[]> rels = this.getPhysicalRelationships();
		for (String[] r : rels) {
			// key must match addRelation/removeRelation: fromTable + toTable + predicate
			String startT = Utility.getInstanceName(r[0]);
			String endT = Utility.getInstanceName(r[1]);
			String pred = Utility.getInstanceName(r[2]);

			relationHash.put(startT + endT + pred, r[2]);
		}

		setConceptHash(conceptHash);
		setPropHash(propHash);
		setRelationHash(relationHash);
	}

	/**
	 * Replaces the OWL file with an empty one and loads it. This removes all
	 * triples and clears the maps of known concepts, properties and relations.
	 *
	 * @throws Exception if the file cannot be written or loaded
	 */
	public void createEmptyOWLFile() throws Exception {
		this.baseDataEngine.close();
		this.baseDataEngine.deleteFile();
		UploadUtilities.generateEmptyRDFXMLFile(this.baseDataEngine.getFilePath());
		this.baseDataEngine.reloadFile();
		// clear out the values in the maps
		this.loadDatabaseValues();
	}

	/**
	 * Reads the OWL file from disk again. Changes that were not exported are lost.
	 * The maps of known concepts, properties and relations keep their content.
	 *
	 * @throws Exception if the file cannot be loaded
	 */
	public void reloadOWLFile() throws Exception {
		this.baseDataEngine.reloadFile();
	}

	/*
	 * Adding into the OWL
	 */

	// ADDING CONCEPTS INTO THE OWL

	/**
	 * Adds a concept, unless a concept with this name is already known.
	 *
	 * @param tableName  the name of the table or, in an RDF database, of the type
	 *                   of node
	 * @param dataType   the data type of the concept, or null for a concept that
	 *                   has none, such as a table of a relational database
	 * @param conceptual the conceptual name, or null to use the table name
	 * @return the physical URI of the concept
	 */
	public String addConcept(String tableName, String dataType, String conceptual) {
		// an RDF upload adds the same concept many times, so the triples are only
		// created the first time
		if (!conceptHash.containsKey(tableName)) {
			// here is the logic to create the physical uri for the concept
			// the base URI for the concept will be the baseNodeURI
			String subject = BASE_NODE_URI + "/" + tableName;

			// 1) adding the physical URI concept as a subClassOf the baseNodeURI
			this.addToBaseEngine(subject, RDFS.SUBCLASSOF.stringValue(), BASE_NODE_URI);

			// 2) now lets add the dataType of the concept
			// this will only apply if it is RDF
			if (dataType != null) {
				String typeObject = "TYPE:" + dataType;
				this.addToBaseEngine(subject, RDFS.CLASS.stringValue(), typeObject);
			}
			// in these types of databases a concept is only the table and holds no data of
			// its own
			if (MetadataUtility.ignoreConceptData(this.dbType)) {
				// add an ignore data tag so we can easily query
				this.addToBaseEngine(subject, RDFS.DOMAIN.toString(), "noData", false);
			}

			// 3) now lets add the physical URI to the pixel name URI
			// takes out the characters that cannot be used in a pixel
			String pixelName = Utility.cleanVariableString(tableName);
			pixelNames.add(pixelName);
			String pixelUri = BASE_NODE_URI + "/" + pixelName;
			this.addToBaseEngine(subject, PIXEL_RELATION_URI, pixelUri);

			// 4) let us add the original table name as the conceptual name
			if (conceptual == null) {
				conceptual = tableName;
			}
			this.addToBaseEngine(subject, CONCEPTUAL_RELATION_URI, conceptual, false);

			// store it in the hash for future use
			// NOTE : The hash contains the physical URI
			conceptHash.put(tableName, subject);
		}
		return conceptHash.get(tableName);
	}

	/**
	 * Adds a concept with the table name as its conceptual name, unless a concept
	 * with this name is already known.
	 *
	 * @param tableName the name of the table or type of node
	 * @param dataType  the data type of the concept, or null for a concept that has
	 *                  none
	 * @return the physical URI of the concept
	 */
	public String addConcept(String tableName, String dataType) {
		return addConcept(tableName, dataType, null);
	}

	/**
	 * Adds a concept of the type STRING with its own name as the conceptual name,
	 * unless a concept with this name is already known.
	 *
	 * @param concept the name of the concept
	 * @return the physical URI of the concept
	 */
	public String addConcept(String concept) {
		return addConcept(concept, "STRING", null);
	}

	// ADDING RELATIONSHIP INTO THE OWL

	/**
	 * Adds a relation between two concepts, unless it is already known. A concept
	 * that is not known yet is added too.
	 *
	 * @param fromTable the name of the concept where the relation starts
	 * @param toTable   the name of the concept where the relation ends
	 * @param predicate the name of the relation. In a relational database it must
	 *                  be {@code fromTable.fromColumn.toTable.toColumn}.
	 * @return the URI of the relation
	 */
	public String addRelation(String fromTable, String toTable, String predicate) {
		// an RDF upload adds the same relation many times, so the triples are only
		// created the first time
		if (!relationHash.containsKey(fromTable + toTable + predicate)) {

			// Gets the physical URI of both concepts, and adds a concept that is not known
			// yet. The first null means no data type, so a concept that needs one must be
			// added before this call.
			String fromConceptURI = addConcept(fromTable, null, null);
			String toConceptURI = addConcept(toTable, null, null);

			// create the base relationship uri
			String baseRelationURI = SEMOSS_URI_PREFIX + DEFAULT_RELATION_CLASS;
			String predicateSubject = baseRelationURI + "/" + predicate;

			// 1) now add the physical relationship URI
			this.addToBaseEngine(predicateSubject, RDFS.SUBPROPERTYOF.stringValue(), baseRelationURI);

			// 2) now add the relationship between the two nodes
			this.addToBaseEngine(fromConceptURI, predicateSubject, toConceptURI);

			// lastly, store it in the hash for future use
			relationHash.put(fromTable + toTable + predicate, predicateSubject);
		}
		return relationHash.get(fromTable + toTable + predicate);
	}

	// ADDING PROPERTIES TO CONCEPTS IN THE OWL

	/**
	 * Adds a property to a concept, unless it is already known. A concept that is
	 * not known yet is added too.
	 *
	 * @param tableName    the name of the concept that the property belongs to
	 * @param propertyCol  the name of the property, which is the column name in a
	 *                     relational database
	 * @param dataType     the data type of the property
	 * @param adtlDataType the additional data type, or null or empty when there is
	 *                     none
	 * @param conceptual   the conceptual name, or null to use the name of the
	 *                     property
	 * @return the physical URI of the property
	 */
	public String addProp(String tableName, String propertyCol, String dataType, String adtlDataType,
			String conceptual) {
		if (!propHash.containsKey(tableName + "%" + propertyCol)) {
			String conceptURI = addConcept(tableName, null, null);

			// create the property URI
			String property = null;
			if (IRDFDatabase.isRDFDbType(this.dbType)) {
				// In an RDF database the URI does not have the table in it, because the queries
				// that are written for these databases use this short form. A property with the
				// same name on two concepts has one URI that both concepts share.
				property = BASE_PROPERTY_URI + "/" + propertyCol;
			} else {
				property = BASE_PROPERTY_URI + "/" + propertyCol + "/" + tableName;
			}

			// 1) adding the property as type of base property URI
			this.addToBaseEngine(property, RDF.TYPE.stringValue(), BASE_PROPERTY_URI);

			// 2) adding the property to the concept
			this.addToBaseEngine(conceptURI, OWL.DatatypeProperty.toString(), property);

			// 3) adding the property data type
			String typeObject = "TYPE:" + dataType;
			this.addToBaseEngine(property, RDFS.CLASS.stringValue(), typeObject);

			// 4) adding the property additional data type, if available
			if (adtlDataType != null && !adtlDataType.isEmpty()) {
				String adtlTypeObject = "ADTLTYPE:" + adtlDataType;
				this.addToBaseEngine(property, ADDITIONAL_DATATYPE_RELATION_URI, adtlTypeObject, false);
			}

			// 5) now lets add the physical URI to the pixel name URI
			// the pixel URI always ends with COLUMN/TABLE, also in an RDF database
			String pixelName = Utility.cleanVariableString(propertyCol);
			String pixelFullName = pixelName + "/" + Utility.cleanVariableString(tableName);
			String pixelUri = BASE_PROPERTY_URI + "/" + pixelFullName;
			this.addToBaseEngine(property, PIXEL_RELATION_URI, pixelUri);

			// 6) let us add the original column name as the conceptual name
			if (conceptual == null) {
				conceptual = propertyCol;
			}
			this.addToBaseEngine(property, CONCEPTUAL_RELATION_URI, conceptual, false);

			// lastly, store it in the hash for future use
			// NOTE : The hash contains the physical URI
			propHash.put(tableName + "%" + propertyCol, property);
		}

		return propHash.get(tableName + "%" + propertyCol);
	}

	/**
	 * Adds a property to a concept with its own name as the conceptual name, unless
	 * it is already known. A concept that is not known yet is added too.
	 *
	 * @param tableName    the name of the concept that the property belongs to
	 * @param propertyCol  the name of the property, which is the column name in a
	 *                     relational database
	 * @param dataType     the data type of the property
	 * @param adtlDataType the additional data type, or null or empty when there is
	 *                     none
	 * @return the physical URI of the property
	 */
	public String addProp(String tableName, String propertyCol, String dataType, String adtlDataType) {
		return addProp(tableName, propertyCol, dataType, adtlDataType, null);
	}

	/**
	 * Adds a property without an additional data type to a concept, unless it is
	 * already known. A concept that is not known yet is added too.
	 *
	 * @param tableName   the name of the concept that the property belongs to
	 * @param propertyCol the name of the property, which is the column name in a
	 *                    relational database
	 * @param dataType    the data type of the property
	 * @return the physical URI of the property
	 */
	public String addProp(String tableName, String propertyCol, String dataType) {
		return addProp(tableName, propertyCol, dataType, null, null);
	}

	/**
	 * Counts the distinct values of every column and stores the counts in the OWL
	 * file. This runs one query on the database for each column. A column whose
	 * query fails is logged and skipped. An error while the file is written is
	 * logged too.
	 *
	 * @param queryEngine the database that holds the data
	 */
	public void addUniqueCounts(IDatabaseEngine queryEngine) {
		String uniqueCountProp = SEMOSS_URI_PREFIX + DEFAULT_PROP_CLASS + "/UNIQUE";

		List<String> pixelConcepts = queryEngine.getPixelConcepts();
		for (String pixelConcept : pixelConcepts) {
			List<String> pSelectors = queryEngine.getPixelSelectors(pixelConcept);
			for (String selectorPixel : pSelectors) {
				// builds a query that counts the distinct values of one column
				SelectQueryStruct qs = new SelectQueryStruct();
				QueryFunctionSelector newSelector = new QueryFunctionSelector();
				newSelector.setFunction(QueryFunctionHelper.UNIQUE_COUNT);
				newSelector.setDistinct(true);
				QueryColumnSelector innerSelector = new QueryColumnSelector(selectorPixel);
				newSelector.addInnerSelector(innerSelector);
				qs.addSelector(newSelector);
				qs.setQsType(AbstractQueryStruct.QUERY_STRUCT_TYPE.ENGINE);

				try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(queryEngine, qs)) {
					if (!it.hasNext()) {
						continue;
					}
					long uniqueRows = ((Number) it.next().getValues()[0]).longValue();
					// the count is stored on the physical URI, but the selector is a pixel name
					String propertyPhysicalUri = queryEngine.getPhysicalUriFromPixelSelector(selectorPixel);
					this.addToBaseEngine(propertyPhysicalUri, uniqueCountProp, uniqueRows, false);
				} catch (Exception e) {
					classLogger.error("Error calculating unique count for selector {}", selectorPixel, e);
				}
			}
		}

		this.commit();
		try {
			this.export(false);
		} catch (IOException e) {
			classLogger.error("Failed to export OWL file after adding unique counts", e);
		}
	}

	// ADDITIONAL METHODS TO INSERT INTO THE OWL

	/**
	 * Stores the name of the primary key column of a table. A table that is not
	 * known yet is added.
	 *
	 * @param tableName  the name of the table
	 * @param columnName the name of its primary key column
	 */
	public void addLegacyPrimKey(String tableName, String columnName) {
		String physicalUri = conceptHash.get(tableName);
		if (physicalUri == null) {
			physicalUri = addConcept(tableName, null, null);
		}
		this.addToBaseEngine(physicalUri, LEGACY_PRIM_KEY_URI, columnName, false);
	}

	/**
	 * Declares a concept as a subclass of another concept. This is meant for RDF
	 * databases. A concept that is not known yet is added with the data type
	 * STRING.
	 *
	 * @param childType  the name of the concept that is the subclass
	 * @param parentType the name of the concept that is the parent
	 */
	public void addSubclass(String childType, String parentType) {
		String childURI = addConcept(childType);
		String parentURI = addConcept(parentType);
		this.addToBaseEngine(childURI, RDFS.SUBCLASSOF.stringValue(), parentURI);
	}

	/*
	 * REMOVING FROM THE OWL
	 */

	/**
	 * Removes a concept from the metadata, together with its relations, its
	 * properties and all triples that start or end at it. Throws an
	 * {@link IllegalArgumentException} when there is no such concept.
	 *
	 * @param tableName the pixel name of the concept or table to remove
	 * @return the value true with a success message
	 */
	public NounMetadata removeConcept(String tableName) {
		long start = System.currentTimeMillis();

		String conceptPhysical = this.getPhysicalUriFromPixelSelector(tableName);

		// remove relationships to node
		List<String[]> fkRelationships = getPhysicalRelationships(this.baseDataEngine);
		classLogger.info("Removing relationships for concept='{}'", tableName);
		for (String[] relations : fkRelationships) {
			// the relation is named fromTable.fromColumn.toTable.toColumn, so the table
			// names are at the even positions
			String instanceName = Utility.getInstanceName(relations[2]);
			String[] tablesAndPrimaryKeys = instanceName.split("\\.");

			for (int i = 0; i < tablesAndPrimaryKeys.length; i += 2) {
				String key = tablesAndPrimaryKeys[i];

				if (tableName.equalsIgnoreCase(key)) {
					// remove the link between the two concepts, and then the declaration of the
					// relation
					this.baseDataEngine
							.removeStatement(new Object[] { relations[0], relations[2], relations[1], true });
					this.baseDataEngine.removeStatement(
							new Object[] { relations[2], RDFS.SUBPROPERTYOF.toString(), BASE_RELATION_URI, true });
				}
			}
		}

		List<String> properties = this.getPropertyUris4PhysicalUri(conceptPhysical);
		for (String prop : properties) {
			// for a property URI that ends with COLUMN/TABLE, the class name is the column
			String columnName = Utility.getClassName(prop);
			removeProp(tableName, columnName);
		}

		boolean hasTriple = false;

		classLogger.info("Removing downstream triples for concept='{}'", tableName);
		// Downstream means the triples that start at the concept, so the concept is the
		// subject ?s. The braces keep the variable names local, because the next block
		// uses them again.
		{
			String query = "select ?s ?p ?o where { bind(<" + conceptPhysical + "> as ?s) {?s ?p ?o} }";

			try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.baseDataEngine, query)) {
				while (it.hasNext()) {
					hasTriple = true;
					IHeadersDataRow headerRows = it.next();
					executeRemoveQuery(headerRows, this.baseDataEngine);
				}
			} catch (Exception e) {
				classLogger.error("Error removing downstream triples for concept {}", tableName, e);
			}
		}

		classLogger.info("Removing upstream triples for concept='{}'", tableName);
		// upstream means the triples that end at the concept, so the concept is the
		// object ?o
		{
			String query = "select ?s ?p ?o where { bind(<" + conceptPhysical + "> as ?o) {?s ?p ?o} }";

			try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.baseDataEngine, query)) {
				while (it.hasNext()) {
					hasTriple = true;
					IHeadersDataRow headerRows = it.next();
					executeRemoveQuery(headerRows, this.baseDataEngine);
				}
			} catch (Exception e) {
				classLogger.error("Error removing upstream triples for concept {}", tableName, e);
			}
		}

		// the queries found nothing, so the concept is not part of the metadata
		if (!hasTriple) {
			throw new IllegalArgumentException("Cannot find concept in existing metadata to remove");
		}

		// remove from hash
		conceptHash.remove(tableName);

		long end = System.currentTimeMillis();
		classLogger.info("Time for property concept = {}ms", (end - start));

		NounMetadata noun = new NounMetadata(true, PixelDataType.BOOLEAN);
		noun.addAdditionalReturn(new NounMetadata("Successfully removed concept and all its dependencies",
				PixelDataType.CONST_STRING, PixelOperationType.SUCCESS));
		return noun;
	}

	/**
	 * Removes a relation between two concepts.
	 *
	 * @param fromTable the name of the concept where the relation starts
	 * @param toTable   the name of the concept where the relation ends
	 * @param predicate the name of the relation. In a relational database it is
	 *                  {@code fromTable.fromColumn.toTable.toColumn}.
	 */
	public void removeRelation(String fromTable, String toTable, String predicate) {
		// addConcept returns the physical URI, and adds the concept when it is not
		// known yet
		String fromConceptURI = addConcept(fromTable, null, null);
		String toConceptURI = addConcept(toTable, null, null);

		// create the base relationship uri
		String baseRelationURI = SEMOSS_URI_PREFIX + DEFAULT_RELATION_CLASS;
		String predicateSubject = baseRelationURI + "/" + predicate;

		// 1) remove the declaration of the relation
		this.removeFromBaseEngine(predicateSubject, RDFS.SUBPROPERTYOF.stringValue(), baseRelationURI);

		// 2) remove the link between the two concepts
		this.removeFromBaseEngine(fromConceptURI, predicateSubject, toConceptURI);

		// forget the relation, so that it can be added again
		relationHash.remove(fromTable + toTable + predicate);
	}

	/**
	 * Removes a property from the metadata, together with all triples that start or
	 * end at it. In an RDF database all concepts that have a property with this
	 * name share its URI, so it is removed from all of them.
	 *
	 * @param tableName   the name of the concept that the property belongs to
	 * @param propertyCol the name of the property, which is the column name in a
	 *                    relational database
	 * @return the value true with a success message
	 */
	public NounMetadata removeProp(String tableName, String propertyCol) {
		long start = System.currentTimeMillis();
		// create the property URI
		String property = null;
		if (IRDFDatabase.isRDFDbType(this.dbType)) {
			// the URI does not have the table in it in an RDF database, see addProp
			property = BASE_PROPERTY_URI + "/" + propertyCol;
		} else {
			property = BASE_PROPERTY_URI + "/" + propertyCol + "/" + tableName;
		}

		// Downstream means the triples that start at the property, upstream means the
		// triples that end at it. The braces keep the variable names local.
		{
			classLogger.info("Removing downstream of property ='{}/{}'", propertyCol, tableName);
			// remove everything downstream of the property
			String downstreamQuery = "select ?s ?p ?o where { bind(<" + property + "> as ?s) " + "{?s ?p ?o} }";
			try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.baseDataEngine,
					downstreamQuery)) {
				while (it.hasNext()) {
					IHeadersDataRow headerRows = it.next();
					executeRemoveQuery(headerRows, this.baseDataEngine);
				}
			} catch (Exception e) {
				classLogger.error("Error removing downstream triples for property {}/{}", propertyCol, tableName, e);
			}
		}

		{
			classLogger.info("Removing upstream of property ='{}/{}'", propertyCol, tableName);
			// repeat for upstream of the property
			String upstreamQuery = "select ?s ?p ?o where { bind(<" + property + "> as ?o) {?s ?p ?o} }";
			try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.baseDataEngine,
					upstreamQuery)) {
				while (it.hasNext()) {
					IHeadersDataRow headerRows = it.next();
					executeRemoveQuery(headerRows, this.baseDataEngine);
				}
			} catch (Exception e) {
				classLogger.error("Error removing upstream triples for property {}/{}", propertyCol, tableName, e);
			}
		}

		// remove from hash
		this.propHash.remove(tableName + "%" + propertyCol);

		long end = System.currentTimeMillis();
		classLogger.info("Time for property removal = {}ms", (end - start));

		NounMetadata noun = new NounMetadata(true, PixelDataType.BOOLEAN);
		noun.addAdditionalReturn(new NounMetadata("Successfully removed property", PixelDataType.CONST_STRING,
				PixelOperationType.SUCCESS));
		return noun;
	}

	/**
	 * Renames a concept in the metadata. Its URI changes, and so do the URIs of its
	 * properties and relations, because the table name is part of them. The
	 * conceptual name stays the same. Throws an {@link IllegalArgumentException}
	 * when there is no such concept.
	 *
	 * @param oldConceptName    the existing pixel name of the concept
	 * @param newConceptName    the new name, which is used in all URIs
	 * @param newConceptualName not used by this method
	 * @return the value true with a success message
	 */
	public NounMetadata renameConcept(String oldConceptName, String newConceptName, String newConceptualName) {
		// A URI cannot be edited, so each triple that uses it is replaced. The queries
		// below only collect the triples to delete and the triples to add. Both lists
		// are applied at the end.
		String newConceptPhysicalUri = BASE_NODE_URI + "/" + newConceptName;

		// existing URI to new URI
		Map<String, String> newProperties = new HashMap<String, String>();
		Map<String, String> newRelations = new HashMap<String, String>();

		List<String> properties = null;

		// Each array holds the subject, the predicate, the object, and true when the
		// object is a URI. This is the form that addStatement and removeStatement
		// expect.
		List<Object[]> newTriplesToAdd = new ArrayList<>();
		List<Object[]> oldTriplesToDelete = new ArrayList<>();

		String oldConceptPhysical = this.getPhysicalUriFromPixelSelector(oldConceptName);
		properties = this.getPropertyUris4PhysicalUri(oldConceptPhysical);
		// the property URIs in the form that the BINDINGS part of the queries expects:
		// (<uri1>)(<uri2>)
		StringBuilder bindings = new StringBuilder();
		for (String oldProp : properties) {
			bindings.append("(<").append(oldProp).append(">)");

			// store new prop with new table name
			// the table name is the last part of the property URI
			int index = oldProp.lastIndexOf("/");
			String newProp = oldProp.substring(0, index) + "/" + newConceptName;
			newProperties.put(oldProp, newProp);
		}

		// First the relations. The table names are part of the name of a relation, so
		// its declaration and the link between the concepts both change.
		List<String[]> fkRelationships = getPhysicalRelationships(this.baseDataEngine);
		String baseRelationURI = SEMOSS_URI_PREFIX + DEFAULT_RELATION_CLASS;

		for (String[] relations : fkRelationships) {
			// track if change needs to be made
			boolean editRelation = false;
			String start = relations[0];
			String end = relations[1];
			String relURI = relations[2];
			String relationName = Utility.getInstanceName(relURI); // this is either a.b.c.d or x.a.b.y.c.d
			String[] tablesAndPrimaryKeys = relationName.split("\\.");

			String newStart = relations[0];
			String newEnd = relations[1];
			if (start.equals(oldConceptPhysical)) {
				editRelation = true;
				// need to change the start table
				newStart = newConceptPhysicalUri;

				// need to change the a in relationName
				if (tablesAndPrimaryKeys.length == 4) {
					// a.b.c.d
					tablesAndPrimaryKeys[0] = newConceptName;
				} else if (tablesAndPrimaryKeys.length == 6) {
					// this has the schema
					// x.a.b.y.c.d
					tablesAndPrimaryKeys[1] = newConceptName;
				}

			} else if (end.equals(oldConceptPhysical)) {
				editRelation = true;
				// need to change the end table
				newEnd = newConceptPhysicalUri;

				// need to change the c in relationName
				if (tablesAndPrimaryKeys.length == 4) {
					// a.b.c.d
					tablesAndPrimaryKeys[2] = newConceptName;
				} else if (tablesAndPrimaryKeys.length == 6) {
					// this has the schema
					// x.a.b.y.c.d
					tablesAndPrimaryKeys[4] = newConceptName;
				}
			}
			if (editRelation) {
				// create relationship name a.b.c.d or x.a.b.y.c.d
				String newRelName = String.join(".", tablesAndPrimaryKeys);
				String newRelationURI = baseRelationURI + "/" + newRelName;
				newRelations.put(relURI, newRelationURI);

				// store old relationship info
				oldTriplesToDelete.add(new Object[] { relations[0], relations[2], relations[1], true });
				oldTriplesToDelete
						.add(new Object[] { relations[2], RDFS.SUBPROPERTYOF.toString(), BASE_RELATION_URI, true });

				// store new relationship info
				newTriplesToAdd.add(new Object[] { newStart, newRelationURI, newEnd, true });
				newTriplesToAdd
						.add(new Object[] { newRelationURI, RDFS.SUBPROPERTYOF.toString(), BASE_RELATION_URI, true });
			}

		}

		// Then the properties. BINDINGS limits the query to their URIs. Downstream
		// means that the property is the subject of the triple, upstream means that it
		// is the object.
		if (bindings.length() > 0) {
			// get everything downstream of the props
			{
				String query = "select ?s ?p ?o where { {?s ?p ?o} } bindings ?s {" + bindings.toString() + "}";

				try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.baseDataEngine, query)) {
					while (it.hasNext()) {
						IHeadersDataRow headerRows = it.next();
						storeTripleToDelete(headerRows, oldTriplesToDelete);

						// add the new concept downstream props
						Object[] raw = headerRows.getRawValues();
						String s = raw[0].toString();
						String p = raw[1].toString();
						String o = raw[2].toString();
						String newS = newProperties.get(s);
						// the pixel URI ends with the table name too
						if (p.equals(PIXEL_RELATION_URI)) {
							String newO = o.substring(0, o.lastIndexOf("/") + 1);
							o = newO + newConceptName;
						}
						// the raw value of a text has quotes around it, so a text is taken from
						// getValues
						boolean isLiteral = objectIsLiteral(p);
						if (isLiteral) {
							newTriplesToAdd.add(new Object[] { newS, p, headerRows.getValues()[2], false });
						} else {
							newTriplesToAdd.add(new Object[] { newS, p, o, true });
						}
					}
				} catch (Exception e) {
					classLogger.error("Error querying downstream property triples while renaming concept {}",
							oldConceptName, e);
				}
			}

			// repeat for upstream of prop
			{
				String query = "select ?s ?p ?o where { {?s ?p ?o} } bindings ?o {" + bindings.toString() + "}";

				try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.baseDataEngine, query)) {
					while (it.hasNext()) {
						IHeadersDataRow headerRows = it.next();
						storeTripleToDelete(headerRows, oldTriplesToDelete);

						// add the new concept upstream props
						Object[] raw = headerRows.getRawValues();
						String s = raw[0].toString();
						String p = raw[1].toString();
						String o = raw[2].toString();
						String newO = newProperties.get(o);
						if (s.equals(oldConceptPhysical)) {
							newTriplesToAdd.add(new Object[] { newConceptPhysicalUri, p, newO, true });
						} else {
							newTriplesToAdd.add(new Object[] { s, p, newO, true });
						}
					}
				} catch (Exception e) {
					classLogger.error("Error querying upstream property triples while renaming concept {}",
							oldConceptName, e);
				}
			}
		}

		boolean hasTriple = false;

		// Then the triples that start at the concept itself. hasTriple records whether
		// the concept exists.
		{
			String query = "select ?s ?p ?o where { bind(<" + oldConceptPhysical + "> as ?s) {?s ?p ?o} }";

			try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.baseDataEngine, query)) {
				while (it.hasNext()) {
					hasTriple = true;
					IHeadersDataRow headerRows = it.next();

					// add downstream for node props
					Object[] raw = headerRows.getRawValues();

					String p = raw[1].toString();
					if (newRelations.containsKey(p)) {
						// this relation has already been modified
						continue;
					}

					// the object can be a property of the concept or the concept itself, which both
					// have a new URI
					String o = raw[2].toString();
					if (newProperties.containsKey(o)) {
						o = newProperties.get(o);
					} else if (o.equals(oldConceptPhysical)) {
						o = newConceptPhysicalUri;
					}
					boolean isLiteral = objectIsLiteral(p);
					if (isLiteral) {
						newTriplesToAdd
								.add(new Object[] { newConceptPhysicalUri, p, headerRows.getValues()[2], false });
					} else {
						newTriplesToAdd.add(new Object[] { newConceptPhysicalUri, p, o, true });
					}
					storeTripleToDelete(headerRows, oldTriplesToDelete);
				}
			} catch (Exception e) {
				classLogger.error("Error querying downstream node triples while renaming concept {}", oldConceptName,
						e);
			}
		}

		// at last the triples that end at the concept
		{
			String query = "select ?s ?p ?o where { bind(<" + oldConceptPhysical + "> as ?o) {?s ?p ?o} }";

			try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.baseDataEngine, query)) {
				while (it.hasNext()) {
					hasTriple = true;
					IHeadersDataRow headerRows = it.next();

					// add for the upstream of the node
					Object[] raw = headerRows.getRawValues();

					String s = raw[0].toString();
					if (s.equals(oldConceptPhysical)) {
						s = newConceptPhysicalUri;
					} else if (newProperties.containsKey(s)) {
						s = newProperties.get(s);
					}
					String p = raw[1].toString();
					if (newRelations.containsKey(p)) {
						// this relation has already been modified
						continue;
					}
					newTriplesToAdd.add(new Object[] { s, p, newConceptPhysicalUri, true });
					storeTripleToDelete(headerRows, oldTriplesToDelete);
				}
			} catch (Exception e) {
				classLogger.error("Error querying upstream node triples while renaming concept {}", oldConceptName, e);
			}
		}

		if (!hasTriple) {
			throw new IllegalArgumentException("Cannot find concept in existing metadata to remove");
		}

		// delete the old triples
		for (Object[] data : oldTriplesToDelete) {
			this.baseDataEngine.removeStatement(data);
		}

		// add the new triples
		for (Object[] data : newTriplesToAdd) {
			this.baseDataEngine.addStatement(data);
		}

		// keep the in-memory caches consistent with the applied rename; the writer is
		// reused across acquisitions, so stale entries would otherwise persist
		conceptHash.remove(oldConceptName);
		conceptHash.put(newConceptName, newConceptPhysicalUri);
		pixelNames.add(Utility.cleanVariableString(newConceptName));
		for (String propKey : new ArrayList<>(propHash.keySet())) {
			// the key is TABLE%COLUMN, so only the part before the % changes
			if (propKey.startsWith(oldConceptName + "%")) {
				String propSuffix = propKey.substring((oldConceptName + "%").length());
				String oldPropUri = propHash.remove(propKey);
				String newPropUri = newProperties.getOrDefault(oldPropUri, oldPropUri);
				propHash.put(newConceptName + "%" + propSuffix, newPropUri);
			}
		}

		NounMetadata noun = new NounMetadata(true, PixelDataType.BOOLEAN);
		noun.addAdditionalReturn(new NounMetadata("Successfully removed concept and all its dependencies",
				PixelDataType.CONST_STRING, PixelOperationType.SUCCESS));
		return noun;
	}

	/**
	 * Renames a property of a concept in the metadata. The physical URI of the
	 * property changes in all triples that use it, and its conceptual name stays
	 * the same. A relation changes when the column name on either side of it is the
	 * existing name of the property. The URI of the property must end with
	 * {@code COLUMN/TABLE}, which is the form for databases that are not RDF.
	 *
	 * @param tableName   the name of the concept or table that has the property
	 * @param oldPropName the existing name of the property or column
	 * @param newPropName the new name of the property or column
	 * @return the value true with a success message
	 */
	public NounMetadata renameProp(String tableName, String oldPropName, String newPropName) {
		String propPhysicalUri = BASE_PROPERTY_URI + "/" + oldPropName + "/" + tableName;
		String newPropPhysicalUri = BASE_PROPERTY_URI + "/" + newPropName + "/" + tableName;

		// A URI cannot be edited, so each triple that uses it is replaced. Each array
		// holds the subject, the predicate, the object, and true when the object is a
		// URI.
		List<Object[]> newTriplesToAdd = new ArrayList<>();
		List<Object[]> oldTriplesToDelete = new ArrayList<>();

		// first the relations, because the column names are part of the name of a
		// relation
		List<String[]> fkRelationships = getPhysicalRelationships(this.baseDataEngine);
		String baseRelationURI = SEMOSS_URI_PREFIX + DEFAULT_RELATION_CLASS;

		for (String[] relations : fkRelationships) {
			// track if change needs to be made
			boolean editRelation = false;
			String start = relations[0];
			String end = relations[1];
			String relURI = relations[2];
			String relationName = Utility.getInstanceName(relURI); // this is either a.b.c.d or x.a.b.y.c.d
			String[] tablesAndPrimaryKeys = relationName.split("\\.");

			// need to change the b or d in relationName
			if (tablesAndPrimaryKeys.length == 4) {
				String startCol = tablesAndPrimaryKeys[1];
				String endCol = tablesAndPrimaryKeys[3];
				if (startCol.equals(oldPropName)) {
					editRelation = true;
					tablesAndPrimaryKeys[1] = newPropName;
				} else if (endCol.equals(oldPropName)) {
					editRelation = true;
					tablesAndPrimaryKeys[3] = newPropName;
				}
			} else if (tablesAndPrimaryKeys.length == 6) {
				// this has the schema
				// x.a.b.y.c.d
				String startCol = tablesAndPrimaryKeys[2];
				String endCol = tablesAndPrimaryKeys[5];
				if (startCol.equals(oldPropName)) {
					editRelation = true;
					tablesAndPrimaryKeys[2] = newPropName;
				} else if (endCol.equals(oldPropName)) {
					editRelation = true;
					tablesAndPrimaryKeys[5] = newPropName;
				}
			}

			if (editRelation) {
				// create relationship name a.b.c.d or x.a.b.y.c.d
				String newRelName = String.join(".", tablesAndPrimaryKeys);
				String newRelationURI = baseRelationURI + "/" + newRelName;

				// store old relationship info
				oldTriplesToDelete.add(new Object[] { relations[0], relations[2], relations[1], true });
				oldTriplesToDelete
						.add(new Object[] { relations[2], RDFS.SUBPROPERTYOF.toString(), BASE_RELATION_URI, true });

				// store new relationship info
				newTriplesToAdd.add(new Object[] { start, newRelationURI, end, true });
				newTriplesToAdd
						.add(new Object[] { newRelationURI, RDFS.SUBPROPERTYOF.toString(), BASE_RELATION_URI, true });
			}

		}

		// then the triples that start at the property (downstream)
		{
			String downstreamQuery = "select ?s ?p ?o where { bind(<" + propPhysicalUri + "> as ?s) " + "{?s ?p ?o} }";
			try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.baseDataEngine,
					downstreamQuery)) {
				while (it.hasNext()) {
					IHeadersDataRow headerRows = it.next();
					storeTripleToDelete(headerRows, oldTriplesToDelete);

					Object[] raw = headerRows.getRawValues();
					String p = raw[1].toString();
					String o = raw[2].toString();
					// the raw value of a text has quotes around it, so a text is taken from
					// getValues
					boolean isLiteral = objectIsLiteral(p);
					if (isLiteral) {
						newTriplesToAdd.add(new Object[] { newPropPhysicalUri, p, headerRows.getValues()[2], false });
					} else {
						newTriplesToAdd.add(new Object[] { newPropPhysicalUri, p, o, true });
					}
				}
			} catch (Exception e) {
				classLogger.error("Error querying downstream triples while renaming property {} to {} on table {}",
						oldPropName, newPropName, tableName, e);
			}
		}

		// at last the triples that end at the property (upstream)
		{
			String upstreamQuery = "select ?s ?p ?o where { bind(<" + propPhysicalUri + "> as ?o) {?s ?p ?o} }";
			try (IRawSelectWrapper it = WrapperManager.getInstance().getRawWrapper(this.baseDataEngine,
					upstreamQuery)) {
				while (it.hasNext()) {
					IHeadersDataRow headerRows = it.next();
					storeTripleToDelete(headerRows, oldTriplesToDelete);

					Object[] raw = headerRows.getRawValues();
					String s = raw[0].toString();
					String p = raw[1].toString();
					newTriplesToAdd.add(new Object[] { s, p, newPropPhysicalUri, true });
				}
			} catch (Exception e) {
				classLogger.error("Error querying upstream triples while renaming property {} to {} on table {}",
						oldPropName, newPropName, tableName, e);
			}
		}
		// delete the old triples
		for (Object[] data : oldTriplesToDelete) {
			this.baseDataEngine.removeStatement(data);
		}

		// add new triples
		for (Object[] data : newTriplesToAdd) {
			this.baseDataEngine.addStatement(data);
		}

		// keep the in-memory prop cache consistent with the applied rename
		propHash.remove(tableName + "%" + oldPropName);
		propHash.put(tableName + "%" + newPropName, newPropPhysicalUri);

		NounMetadata noun = new NounMetadata(true, PixelDataType.BOOLEAN);
		noun.addAdditionalReturn(new NounMetadata("Successfully removed property", PixelDataType.CONST_STRING,
				PixelOperationType.SUCCESS));
		return noun;
	}

	// UTILITY METHODS TO REMOVE FROM OWL

	/**
	 * Lists the relations between the concepts of an engine.
	 *
	 * @param engine the engine that holds the triples
	 * @return one array for each relation: the physical URI of the start concept,
	 *         the physical URI of the end concept and the URI of the relation
	 */
	private List<String[]> getPhysicalRelationships(IDatabaseEngine engine) {
		// Both ends must be concepts, and ?rel must be declared as a relation. The
		// filters remove the links that the engine works out by itself, such as the one
		// with the base relation.
		String query = "SELECT DISTINCT ?start ?end ?rel WHERE { " + "{?start " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " }"
				+ "{?end " + Q_SUBCLASS_OF + " " + Q_CONCEPT + " }" + "{?rel <" + RDFS.SUBPROPERTYOF + "> " + Q_RELATION
				+ "} " + "{?start ?rel ?end}" + "Filter(?rel != <" + RDFS.SUBPROPERTYOF + ">)" + "Filter(?rel != "
				+ Q_RELATION + ")" + "}";
		return Utility.getVectorArrayOfReturn(query, engine, true);
	}

	/**
	 * Removes one triple from an engine.
	 *
	 * @param headerRows a row with the subject, the predicate and the object
	 * @param owlEngine  the engine to remove the triple from
	 */
	private void executeRemoveQuery(IHeadersDataRow headerRows, RDFFileRDF4JEngine owlEngine) {
		Object[] raw = headerRows.getRawValues();
		String s = raw[0].toString();
		String p = raw[1].toString();
		String o = raw[2].toString();
		// the raw value of a text has quotes around it, so a text is taken from
		// getValues
		boolean isLiteral = objectIsLiteral(p);
		if (isLiteral) {
			owlEngine.removeStatement(new Object[] { s, p, headerRows.getValues()[2], false });
		} else {
			owlEngine.removeStatement(new Object[] { s, p, o, true });
		}
	}

	/**
	 * Adds one triple to a list of triples that are deleted later.
	 *
	 * @param headerRows   a row with the subject, the predicate and the object
	 * @param dataToDelete the list that gets the triple, in the form that
	 *                     {@code removeStatement} expects
	 */
	private void storeTripleToDelete(IHeadersDataRow headerRows, List<Object[]> dataToDelete) {
		Object[] raw = headerRows.getRawValues();
		String s = raw[0].toString();
		String p = raw[1].toString();
		String o = raw[2].toString();
		// the raw value of a text has quotes around it, so a text is taken from
		// getValues
		boolean isLiteral = objectIsLiteral(p);
		if (isLiteral) {
			dataToDelete.add(new Object[] { s, p, headerRows.getValues()[2], false });
		} else {
			dataToDelete.add(new Object[] { s, p, o, true });
		}
	}

	/**
	 * Tells if the object of a triple with this predicate is a text and not a URI.
	 *
	 * @param predicate the URI of the predicate
	 * @return true when the predicate is one of the known predicates that hold a
	 *         text
	 */
	protected boolean objectIsLiteral(String predicate) {
		return LITERAL_PREDICATES.contains(predicate);
	}

	/**
	 * Adds one triple to the metadata. The characters that a URI cannot hold are
	 * replaced in the subject, in the predicate and, when it is a URI, in the
	 * object.
	 *
	 * @param triple the subject, the predicate, the object, and true when the
	 *               object is a URI or false when it is a value such as a text
	 */
	public void addToBaseEngine(Object[] triple) {
		String sub = (String) triple[0];
		String pred = (String) triple[1];
		// is this a URI or a literal?
		boolean concept = (boolean) triple[3];

		String cleanSub = Utility.cleanString(sub, false);
		String cleanPred = Utility.cleanString(pred, false);

		Object objValue = triple[2];
		// a URI is cleaned, any other value is stored as it is
		if (concept) {
			objValue = Utility.cleanString(objValue.toString(), false);
		}

		baseDataEngine.addStatement(new Object[] { cleanSub, cleanPred, objValue, concept });
	}

	/**
	 * Removes one triple from the metadata. The parts are cleaned in the same way
	 * as in {@link #addToBaseEngine(Object[])}, so that they match what is stored.
	 *
	 * @param triple the subject, the predicate, the object, and true when the
	 *               object is a URI or false when it is a value such as a text
	 */
	public void removeFromBaseEngine(Object[] triple) {
		String sub = (String) triple[0];
		String pred = (String) triple[1];
		boolean concept = (boolean) triple[3];

		String cleanSub = Utility.cleanString(sub, false);
		String cleanPred = Utility.cleanString(pred, false);

		Object objValue = triple[2];
		// a URI is cleaned, any other value is matched as it is
		if (concept) {
			objValue = Utility.cleanString(objValue.toString(), false);
		}

		baseDataEngine.removeStatement(new Object[] { cleanSub, cleanPred, objValue, concept });
	}

	/**
	 * Adds one triple whose object is a URI.
	 *
	 * @param subject   the URI of the subject
	 * @param predicate the URI of the predicate
	 * @param object    the URI of the object
	 */
	public void addToBaseEngine(String subject, String predicate, String object) {
		addToBaseEngine(new Object[] { subject, predicate, object, true });
	}

	/**
	 * Adds one triple.
	 *
	 * @param subject   the URI of the subject
	 * @param predicate the URI of the predicate
	 * @param object    the object, which is a URI or a value such as a text
	 * @param isUri     true when the object is a URI
	 */
	public void addToBaseEngine(String subject, String predicate, Object object, boolean isUri) {
		addToBaseEngine(new Object[] { subject, predicate, object, isUri });
	}

	/**
	 * Removes one triple whose object is a URI.
	 *
	 * @param subject   the URI of the subject
	 * @param predicate the URI of the predicate
	 * @param object    the URI of the object
	 */
	public void removeFromBaseEngine(String subject, String predicate, String object) {
		removeFromBaseEngine(new Object[] { subject, predicate, object, true });
	}

	/**
	 * Removes one triple.
	 *
	 * @param subject   the URI of the subject
	 * @param predicate the URI of the predicate
	 * @param object    the object, which is a URI or a value such as a text
	 * @param isUri     true when the object is a URI
	 */
	public void removeFromBaseEngine(String subject, String predicate, Object object, boolean isUri) {
		removeFromBaseEngine(new Object[] { subject, predicate, object, isUri });
	}

	/**
	 * Writes the metadata to the OWL file and stores the time of the export in it.
	 *
	 * @throws IOException if the file cannot be written
	 */
	public void export() throws IOException {
		export(true);
	}

	/**
	 * Writes the metadata to the OWL file.
	 *
	 * @param addTimeStamp true to store the time of the export in the metadata, in
	 *                     place of the time that is there
	 * @throws IOException if the file cannot be written
	 */
	public void export(boolean addTimeStamp) throws IOException {
		try {
			// adding a time-stamp to the OWL file
			if (addTimeStamp) {
				deleteExisitngTimestamp();
				String cleanObj = LocalDateTime.now().format(DATE_FORMATTER);
				this.baseDataEngine.addStatement(new Object[] { TIME_URL, TIME_KEY, cleanObj, false });
			}
			this.baseDataEngine.exportDB();
		} catch (Exception e) {
			classLogger.error("Error writing OWL file", e);
			throw new IOException("Error in writing OWL file. Detailed message = " + e.getMessage(), e);
		}
	}

	/**
	 * Removes the time of the last export from the metadata.
	 */
	private void deleteExisitngTimestamp() {
		String getAllTimestampQuery = "SELECT DISTINCT ?time ?val WHERE { " + "BIND(<" + TIME_URL + "> AS ?time)"
				+ "{?time <" + TIME_KEY + "> ?val} " + "}";

		// holds two entries for each time: the subject, and then the time
		List<String> currTimes = new ArrayList<>();

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(baseDataEngine,
				getAllTimestampQuery)) {
			while (wrapper.hasNext()) {
				IHeadersDataRow row = wrapper.next();
				Object[] rawRow = row.getRawValues();
				Object[] cleanRow = row.getValues();
				currTimes.add(rawRow[0] + "");
				currTimes.add(cleanRow[1] + "");
			}
		} catch (Exception e) {
			classLogger.error("Error querying existing OWL timestamps to delete", e);
		}

		// an entry has two values, so the index moves by two
		for (int delIndex = 0; delIndex < currTimes.size(); delIndex += 2) {
			Object[] delTriples = new Object[4];
			delTriples[0] = currTimes.get(delIndex);
			delTriples[1] = TIME_KEY;
			delTriples[2] = currTimes.get(delIndex + 1);
			delTriples[3] = false;

			this.baseDataEngine.removeStatement(delTriples);
		}
	}

	/**
	 * Commits the open transaction of the engine that holds the triples. This does
	 * not write the file, see {@link #export()}.
	 */
	public void commit() {
		baseDataEngine.commit();
	}

	/**
	 * Gets the engine that holds the triples of the OWL file.
	 *
	 * @return the engine
	 */
	public RDFFileRDF4JEngine getBaseEng() {
		return this.baseDataEngine;
	}

	/**
	 * Closes the engine that holds the triples, for example before the OWL file is
	 * replaced on disk. {@link #reloadOWLFile()} opens it again. This does not
	 * release the write lock, see {@link #close()}.
	 *
	 * @throws IOException if the engine cannot be closed
	 */
	public void closeOwl() throws IOException {
		this.baseDataEngine.close();
	}

	// ADD LOGICAL NAMES AND DESCRIPTIONS INTO THE OWL

	/**
	 * Adds logical names, which are other names for a concept or property. Null and
	 * empty names are skipped.
	 *
	 * @param physicalUri  the physical URI of the concept or property
	 * @param logicalNames the names to add, or null to add none
	 */
	public void addLogicalNames(String physicalUri, String... logicalNames) {
		if (logicalNames != null) {
			for (String lName : logicalNames) {
				if (lName != null && !lName.isEmpty()) {
					this.addToBaseEngine(new Object[] { physicalUri, OWL.sameAs.toString(), lName, false });
				}
			}
		}
	}

	/**
	 * Adds logical names, which are other names for a concept or property. Null and
	 * empty names are skipped.
	 *
	 * @param physicalUri  the physical URI of the concept or property
	 * @param logicalNames the names to add, or null to add none
	 */
	public void addLogicalNames(String physicalUri, Collection<String> logicalNames) {
		if (logicalNames != null) {
			for (String lName : logicalNames) {
				if (lName != null && !lName.isEmpty()) {
					this.addToBaseEngine(new Object[] { physicalUri, OWL.sameAs.toString(), lName, false });
				}
			}
		}
	}

	/**
	 * Removes logical names of a concept or property. Null and empty names are
	 * skipped.
	 *
	 * @param physicalUri  the physical URI of the concept or property
	 * @param logicalNames the names to remove, or null to remove none
	 */
	public void deleteLogicalNames(String physicalUri, String... logicalNames) {
		if (logicalNames != null) {
			for (String lName : logicalNames) {
				if (lName != null && !lName.isEmpty()) {
					this.removeFromBaseEngine(new Object[] { physicalUri, OWL.sameAs.toString(), lName, false });
				}
			}
		}
	}

	/**
	 * Removes logical names of a concept or property. Null and empty names are
	 * skipped.
	 *
	 * @param physicalUri  the physical URI of the concept or property
	 * @param logicalNames the names to remove, or null to remove none
	 */
	public void deleteLogicalNames(String physicalUri, Collection<String> logicalNames) {
		if (logicalNames != null) {
			for (String lName : logicalNames) {
				if (lName != null && !lName.isEmpty()) {
					this.removeFromBaseEngine(new Object[] { physicalUri, OWL.sameAs.toString(), lName, false });
				}
			}
		}
	}

	/**
	 * Adds a description to a concept or property. An existing description stays,
	 * so remove it first to replace it. Characters that are not ASCII are taken
	 * out.
	 *
	 * @param physicalUri the physical URI of the concept or property
	 * @param description the text to add. Nothing is added when it is null or
	 *                    blank.
	 */
	public void addDescription(String physicalUri, String description) {
		if (description != null && !description.trim().isEmpty()) {
			// [^\p{ASCII}] matches every character that is not one of the 128 ASCII
			// characters
			description = description.replaceAll("[^\\p{ASCII}]", "");
			this.addToBaseEngine(new Object[] { physicalUri, RDFS.COMMENT.toString(), description, false });
		}
	}

	/**
	 * Removes a description of a concept or property.
	 *
	 * @param physicalUri the physical URI of the concept or property
	 * @param description the text to remove, which must be the same as the stored
	 *                    one. Nothing is removed when it is null or blank.
	 */
	public void deleteDescription(String physicalUri, String description) {
		if (description != null && !description.trim().isEmpty()) {
			// the text was stored without the characters that are not ASCII, so they are
			// taken out here too
			description = description.replaceAll("[^\\p{ASCII}]", "");
			this.removeFromBaseEngine(new Object[] { physicalUri, RDFS.COMMENT.toString(), description, false });
		}
	}

	/**
	 * Stores a custom start for the URIs of the instances in the database, such as
	 * {@code http://health.mil/ontologies}. The stored value also has the last part
	 * {@code /Concept/}. {@link #getNodeBaseUri()} reads it.
	 *
	 * @param customBaseURI the start of the URIs, without a slash at the end
	 */
	public void addCustomBaseURI(String customBaseURI) {
		this.addToBaseEngine("SEMOSS:ENGINE_METADATA", "CONTAINS:BASE_URI",
				customBaseURI + "/" + DEFAULT_NODE_CLASS + "/");
	}

	/*
	 * The getters exist for the conceptHash, relationHash, and propHash These are
	 * only used during RDF uploading RDF requires the meta data information to also
	 * be stored in the database along with the instance data
	 */

	/**
	 * Gets the known concepts.
	 *
	 * @return table name to physical URI
	 */
	public Map<String, String> getConceptHash() {
		return conceptHash;
	}

	/**
	 * Gets the known relations.
	 *
	 * @return the from table, to table and name of the relation as one text, to the
	 *         URI of the relation
	 */
	public Map<String, String> getRelationHash() {
		return relationHash;
	}

	/**
	 * Gets the known properties.
	 *
	 * @return {@code TABLE%COLUMN} to physical URI
	 */
	public Map<String, String> getPropHash() {
		return propHash;
	}

	/**
	 * Gets the pixel names of the concepts that this object added or renamed.
	 *
	 * @return the pixel names
	 */
	public Set<String> getPixelNames() {
		return pixelNames;
	}

	/**
	 * Replaces the map of known concepts.
	 *
	 * @param conceptHash table name to physical URI
	 */
	public void setConceptHash(Map<String, String> conceptHash) {
		this.conceptHash = conceptHash;
	}

	/**
	 * Replaces the map of known relations.
	 *
	 * @param relationHash the from table, to table and name of the relation as one
	 *                     text, to the URI of the relation
	 */
	public void setRelationHash(Map<String, String> relationHash) {
		this.relationHash = relationHash;
	}

	/**
	 * Replaces the map of known properties.
	 *
	 * @param propHash {@code TABLE%COLUMN} to physical URI
	 */
	public void setPropHash(Map<String, String> propHash) {
		this.propHash = propHash;
	}

	/**
	 * Returns null. {@link #getBaseEng()} gives the engine that holds the triples.
	 */
	@Override
	public RDFFileRDF4JEngine getBaseDataEngine() {
		return null;
	}

	/**
	 * Does nothing, because the writer keeps the engine that it was created with.
	 */
	@Override
	public void setBaseDataEngine(RDFFileRDF4JEngine baseDataEngine) {
	}
}
