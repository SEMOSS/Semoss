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
package prerna.engine.impl.rdf;

import java.text.DateFormat;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.Enumeration;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;

import prerna.date.SemossDate;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDFDatabase;
import prerna.engine.impl.SmssUtilities;
import prerna.engine.impl.owl.AbstractOWLEngine;
import prerna.engine.impl.owl.WriteOWLEngine;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Turns the rows of an RDF upload into statements. A statement, also called a
 * triple, is a subject, a predicate and an object, such as "Avatar", "directed
 * by" and "James Cameron".
 * <p>
 * Everything in RDF is named by a URI. A thing such as the movie Avatar is an
 * instance, and its node type, such as Movie, is a concept. The URI of an
 * instance holds both, see {@link #getInstanceURI(String, String)}. The
 * concepts, relationships and properties of the upload are also recorded in the
 * OWL metadata, which describes what the database holds.
 * <p>
 * The methods that build statements add them to a list as
 * {@code {subject, predicate, object, isUri}}, which is the form that
 * {@link IRDFDatabase#bulkInsert(List)} takes. The last value is true when the
 * object is a URI, and false when it is a plain value such as a text or a
 * number.
 */
public class RdfUploadReactorUtility {

	private static final Logger classLogger = LogManager.getLogger(RdfUploadReactorUtility.class.getName());

	/**
	 * Not used, because every method is static.
	 */
	private RdfUploadReactorUtility() {

	}

	/**
	 * Copies the concepts, relationships and properties of the OWL metadata into
	 * the database, so that a query there can find them. Each one is tied to the
	 * base URI of its kind.
	 *
	 * @param engine    the RDF database that receives the statements
	 * @param owlEngine the writer of the OWL metadata of the database
	 */
	public static void loadMetadataIntoEngine(IRDFDatabase engine, WriteOWLEngine owlEngine) {
		List<Object[]> allStatementInserts = new ArrayList<>();

		// every concept is a subclass of the base Concept
		Map<String, String> hash = owlEngine.getConceptHash();
		String object = AbstractOWLEngine.SEMOSS_URI_PREFIX + AbstractOWLEngine.DEFAULT_NODE_CLASS;
		for (String concept : hash.keySet()) {
			allStatementInserts.add(new Object[] { hash.get(concept), RDFS.SUBCLASSOF + "", object, true });
		}
		// every relationship is a sub property of the base Relation
		hash = owlEngine.getRelationHash();
		object = AbstractOWLEngine.SEMOSS_URI_PREFIX + AbstractOWLEngine.DEFAULT_RELATION_CLASS;
		for (String relation : hash.keySet()) {
			allStatementInserts.add(new Object[] { hash.get(relation), RDFS.SUBPROPERTYOF + "", object, true });
		}
		// every property has the base Relation/Contains as its type
		hash = owlEngine.getPropHash();
		object = AbstractOWLEngine.SEMOSS_URI_PREFIX + AbstractOWLEngine.DEFAULT_PROP_CLASS;
		for (String prop : hash.keySet()) {
			allStatementInserts.add(new Object[] { hash.get(prop), RDF.TYPE + "", object, true });
		}

		engine.bulkInsert(allStatementInserts);
	}

	/**
	 * Adds the statements for one relationship between two instances, and for the
	 * two instances themselves. The two concepts and the relationship are also
	 * added to the OWL metadata.
	 *
	 * @param owlEngine           the writer of the OWL metadata of the database
	 * @param baseUri             the start of the URI of every instance
	 * @param subjectNodeType     the node type of the instance that the
	 *                            relationship starts from
	 * @param objectNodeType      the node type of the instance that the
	 *                            relationship points to
	 * @param instanceSubjectName the name of the instance that the relationship
	 *                            starts from
	 * @param instanceObjectName  the name of the instance that the relationship
	 *                            points to
	 * @param relName             the name of the relationship
	 * @param propHash            the properties of the relationship, by name
	 * @param allStatementInserts the list that receives the statements
	 */
	public static void createRelationship(WriteOWLEngine owlEngine, String baseUri, String subjectNodeType,
			String objectNodeType, String instanceSubjectName, String instanceObjectName, String relName,
			Hashtable<String, Object> propHash, List<Object[]> allStatementInserts) {
		// the names become parts of a URI, so they are cleaned and a slash becomes a
		// dash
		subjectNodeType = Utility.cleanString(subjectNodeType, true);
		objectNodeType = Utility.cleanString(objectNodeType, true);

		instanceSubjectName = Utility.cleanString(instanceSubjectName, true);
		instanceObjectName = Utility.cleanString(instanceObjectName, true);

		// get base URIs for subject node at instance and semoss level
		String subjectSemossBaseURI = owlEngine.addConcept(subjectNodeType, "STRING");
		String subjectInstanceBaseURI = getInstanceURI(baseUri, subjectNodeType);

		// get base URIs for object node at instance and semoss level
		String objectSemossBaseURI = owlEngine.addConcept(objectNodeType, "STRING");
		String objectInstanceBaseURI = getInstanceURI(baseUri, objectNodeType);

		// create the full URI for the subject instance
		// add type and label triples to database
		String subjectNodeURI = subjectInstanceBaseURI + "/" + instanceSubjectName;
		allStatementInserts.add(new Object[] { subjectNodeURI, RDF.TYPE, subjectSemossBaseURI, true });
		allStatementInserts.add(new Object[] { subjectNodeURI, RDFS.LABEL, instanceSubjectName, false });

		// create the full URI for the object instance
		// add type and label triples to database
		String objectNodeURI = objectInstanceBaseURI + "/" + instanceObjectName;
		allStatementInserts.add(new Object[] { objectNodeURI, RDF.TYPE, objectSemossBaseURI, true });
		allStatementInserts.add(new Object[] { objectNodeURI, RDFS.LABEL, instanceObjectName, false });

		// generate URIs for the relationship
		relName = Utility.cleanPredicateString(relName);
		String relSemossBaseURI = owlEngine.addRelation(subjectNodeType, objectNodeType, relName);
		String relInstanceBaseURI = getRelBaseURI(baseUri, relName);

		// This relationship gets a URI of its own, which ends in the names of both
		// instances, such as Avatar:James_Cameron. It is a sub property of the
		// relationship in the OWL metadata, and it connects the two instances.
		String instanceRelURI = relInstanceBaseURI + "/" + instanceSubjectName + Constants.RELATION_URI_CONCATENATOR
				+ instanceObjectName;
		allStatementInserts.add(new Object[] { instanceRelURI, RDFS.SUBPROPERTYOF, relSemossBaseURI, true });
		allStatementInserts.add(new Object[] { instanceRelURI, RDFS.LABEL,
				instanceSubjectName + Constants.RELATION_URI_CONCATENATOR + instanceObjectName, false });
		allStatementInserts.add(new Object[] { subjectNodeURI, instanceRelURI, objectNodeURI, true });

		// the empty node type keeps these properties out of the OWL metadata, since
		// they belong to the relationship and not to a concept
		addProperties(owlEngine, "", instanceRelURI, propHash, allStatementInserts);
	}

	/**
	 * Adds the statements for one instance and its properties. The concept and the
	 * properties are also added to the OWL metadata.
	 *
	 * @param owlEngine           the writer of the OWL metadata of the database
	 * @param baseUri             the start of the URI of every instance
	 * @param nodeType            the node type of the instance
	 * @param instanceName        the name of the instance
	 * @param propHash            the properties of the instance, by name
	 * @param allStatementInserts the list that receives the statements
	 */
	public static void addNodeProperties(WriteOWLEngine owlEngine, String baseUri, String nodeType, String instanceName,
			Hashtable<String, Object> propHash, List<Object[]> allStatementInserts) {
		// create the node in case its not in a relationship
		instanceName = Utility.cleanString(instanceName, true);
		nodeType = Utility.cleanString(nodeType, true);
		String semossBaseURI = owlEngine.addConcept(nodeType);
		String instanceBaseURI = getInstanceURI(baseUri, nodeType);
		String subjectNodeURI = instanceBaseURI + "/" + instanceName;
		allStatementInserts.add(new Object[] { subjectNodeURI, RDF.TYPE, semossBaseURI, true });
		allStatementInserts.add(new Object[] { subjectNodeURI, RDFS.LABEL, instanceName, false });
		addProperties(owlEngine, nodeType, subjectNodeURI, propHash, allStatementInserts);
	}

	/**
	 * Adds the statements for the properties of one instance or relationship. A
	 * number is added as a Double, a date as a {@link Date}, a boolean as a
	 * Boolean, and any other value as a text.
	 *
	 * @param owlEngine           the writer of the OWL metadata of the database
	 * @param subjectNodeType     the node type that the properties are recorded
	 *                            under in the OWL metadata, or null or empty to
	 *                            leave them out of it
	 * @param instanceURI         the URI of the instance or relationship that has
	 *                            the properties
	 * @param propHash            the properties, by name
	 * @param allStatementInserts the list that receives the statements
	 */
	private static void addProperties(WriteOWLEngine owlEngine, String subjectNodeType, String instanceURI,
			Hashtable<String, Object> propHash, List<Object[]> allStatementInserts) {
		Enumeration<String> propKeys = propHash.keys();

		String basePropURI = getBasePropURI();
		while (propKeys.hasMoreElements()) {
			String key = propKeys.nextElement().toString();
			// the property has a URI of its own, and its type marks it as a property
			String propURI = basePropURI + "/" + Utility.cleanString(key, true);
			// logger.info("Processing Property " + key + " for " + instanceURI);
			allStatementInserts.add(new Object[] { propURI, RDF.TYPE, basePropURI, true });
			if (propHash.get(key) instanceof Number) {
				Double value = ((Number) propHash.get(key)).doubleValue();
				// logger.info("Processing Double value " + value);
				allStatementInserts.add(new Object[] { instanceURI, propURI, value.doubleValue(), false });
				if (subjectNodeType != null && !subjectNodeType.isEmpty()) {
					owlEngine.addProp(subjectNodeType, key, "DOUBLE");
				}
			} else if (propHash.get(key) instanceof SemossDate) {
				// the engines save a java.util.Date with a date datatype
				ZonedDateTime value = ((SemossDate) propHash.get(key)).getZonedDateTime();
				Date date = new Date(value.toInstant().toEpochMilli());
				allStatementInserts.add(new Object[] { instanceURI, propURI, date, false });
				if (subjectNodeType != null && !subjectNodeType.isEmpty()) {
					owlEngine.addProp(subjectNodeType, key, "DATE");
				}
			} else if (propHash.get(key) instanceof Boolean) {
				Boolean value = (Boolean) propHash.get(key);
				// logger.info("Processing Boolean value " + value);
				allStatementInserts.add(new Object[] { instanceURI, propURI, value.booleanValue(), false });
				if (subjectNodeType != null && !subjectNodeType.isEmpty()) {
					owlEngine.addProp(subjectNodeType, key, "BOOLEAN");
				}
			} else {
				String value = propHash.get(key).toString();
				// the value can also be a marker that stands for the date or the user of the
				// upload
				if (value.equals(Constants.PROCESS_CURRENT_DATE)) {
					// logger.info("Processing Current Date Property");
					insertCurrentDate(propURI, basePropURI, instanceURI, allStatementInserts);
				} else if (value.equals(Constants.PROCESS_CURRENT_USER)) {
					// logger.info("Processing Current User Property");
					insertCurrentUser(propURI, basePropURI, instanceURI, allStatementInserts);
				} else {
					// the last true marks a property value, which keeps its slashes
					String cleanValue = Utility.cleanString(value, true, false, true);
					// logger.info("Processing String value " + cleanValue);
					allStatementInserts.add(new Object[] { instanceURI, propURI, cleanValue, false });
				}
				if (subjectNodeType != null && !subjectNodeType.isEmpty()) {
					owlEngine.addProp(subjectNodeType, key, "STRING");
				}
			}
		}
	}

	/**
	 * Adds the date and time of the upload as the value of a property. The value
	 * {@link Constants#PROCESS_CURRENT_DATE} in the upload asks for this.
	 *
	 * @param propInstanceURI     the URI of the property
	 * @param basePropURI         the base URI that marks it as a property
	 * @param subjectNodeURI      the URI of the instance or relationship that has
	 *                            the property
	 * @param allStatementInserts the list that receives the statements
	 */
	private static void insertCurrentDate(String propInstanceURI, String basePropURI, String subjectNodeURI,
			List<Object[]> allStatementInserts) {
		// Writing the date as text and reading it back leaves out the milliseconds. The
		// text always fits the format, so a parse error is not expected.
		Date dValue = new Date();
		DateFormat df = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss");
		String date = df.format(dValue);
		Date dateFormatted;
		try {
			dateFormatted = df.parse(date);
			allStatementInserts.add(new Object[] { propInstanceURI, RDF.TYPE, basePropURI, true });
			allStatementInserts.add(new Object[] { subjectNodeURI, propInstanceURI, dateFormatted, false });
		} catch (ParseException e) {
//			logger.error("ERROR: could not parse date: " + date);
		}
	}

	/**
	 * Adds the name of the operating system account that runs the server as the
	 * value of a property. The value {@link Constants#PROCESS_CURRENT_USER} in the
	 * upload asks for this.
	 *
	 * @param propURI             the URI of the property
	 * @param basePropURI         the base URI that marks it as a property
	 * @param subjectNodeURI      the URI of the instance or relationship that has
	 *                            the property
	 * @param allStatementInserts the list that receives the statements
	 */
	private static void insertCurrentUser(String propURI, String basePropURI, String subjectNodeURI,
			List<Object[]> allStatementInserts) {
		String cleanValue = System.getProperty("user.name");
		allStatementInserts.add(new Object[] { propURI, RDF.TYPE, basePropURI, true });
		allStatementInserts.add(new Object[] { subjectNodeURI, propURI, cleanValue, false });
	}

	/**
	 * Deletes every statement from an RDF database.
	 *
	 * @param engine the database
	 * @throws IllegalArgumentException if the database is not an RDF database
	 */
	public static void deleteAllTriples(IDatabaseEngine engine) {
		long start = System.currentTimeMillis();
		classLogger.info("Starting to delete all triples from database {}",
				SmssUtilities.getUniqueName(engine.getEngineName(), engine.getEngineId()));
		if (!(engine instanceof IRDFDatabase rdfEngine)) {
			throw new IllegalArgumentException("Engine is not a valid type to remove triples from");
		}
		rdfEngine.deleteAllStatements();
		long end = System.currentTimeMillis();
		classLogger.info("Done deleting all triples from database {}",
				SmssUtilities.getUniqueName(engine.getEngineName(), engine.getEngineId()));
		classLogger.debug("Deleted the triples in {} ms", end - start);
	}

	/**
	 * Builds the start of the URI of every instance of a node type. A slash and the
	 * name of the instance follow it.
	 *
	 * @param baseUri  the start of the URI of every instance
	 * @param nodeType the node type
	 * @return the base URI, the word Concept and the node type, with a slash
	 *         between them
	 */
	public static String getInstanceURI(String baseUri, String nodeType) {
		return baseUri + "/" + Constants.DEFAULT_NODE_CLASS + "/" + nodeType;
	}

	/**
	 * Builds the start of the URI of every relationship of one name. A slash and
	 * the names of the two instances follow it.
	 *
	 * @param baseUri the start of the URI of every instance
	 * @param relName the name of the relationship
	 * @return the base URI, the word Relation and the name, with a slash between
	 *         them
	 */
	public static String getRelBaseURI(String baseUri, String relName) {
		return baseUri + "/" + Constants.DEFAULT_RELATION_CLASS + "/" + relName;
	}

	/**
	 * Builds the start of the URI of every property. It is made from the
	 * {@code SEMOSS_URI} setting in RDF_Map.prop, so it is the same for every
	 * upload.
	 *
	 * @return the base URI of the properties, which ends in Relation/Contains
	 */
	public static String getBasePropURI() {
		// TODO this does not use custom base input
		String semossURI = Utility.getDIHelperProperty(Constants.SEMOSS_URI);
		return semossURI + "/" + Constants.DEFAULT_RELATION_CLASS + "/" + "Contains";
	}
}
