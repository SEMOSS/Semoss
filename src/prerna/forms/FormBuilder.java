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
package prerna.forms;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.text.DateFormat;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Vector;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;

import com.google.gson.Gson;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRDFDatabase;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.api.ISelectStatement;
import prerna.engine.api.ISelectWrapper;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.reactor.database.upload.rdbms.RDBMSEngineCreationHelper;
import prerna.util.ConnectionUtils;
//import prerna.semoss.web.form.FormResource;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * Saves the data of a form into a database, which is either an RDF or a
 * relational (RDBMS) database.
 * <p>
 * Changes to an RDF database are also written to an audit log. The log is a
 * table in the form database {@link #FORM_BUILDER_ENGINE_NAME}. Each engine has
 * its own log table, named after the engine id with {@link #AUDIT_FORM_SUFFIX}
 * at the end.
 */
public final class FormBuilder {

	private static final Logger classLogger = LogManager.getLogger(FormBuilder.class);

	/** The name of the database that holds the audit logs of the forms. */
	public static final String FORM_BUILDER_ENGINE_NAME = "form_builder_engine";
	/** The end of the name of every audit log table. */
	public static final String AUDIT_FORM_SUFFIX = "_FORM_LOG";

	/** Override type that runs {@link #overrideUpstreamRDBMSRelationship}. */
	private static final String UPSTREAM = "upstream";
	/** Override type that runs {@link #overrideDownstreamRDBMSRelationship}. */
	private static final String DOWNSTREAM = "downstream";
	/**
	 * Form key with a true or false value. For a node or relationship of a
	 * relational database, true replaces what is stored. For an RDF node to remove,
	 * true removes the whole node and not only the properties that are listed.
	 */
	private static final String OVERRIDE = "override";
	/** Form key for the override type of a relationship. */
	private static final String OVERRIDE_TYPE = "overrideType";
	/**
	 * Form key of a relationship for the {@code deleteUnconnectedConcepts} flag.
	 */
	private static final String DELETE_UNCONNECTED_CONCEPTS = "deleteUnconnected";
	/** Form key of a relationship for the {@code removeNode} flag. */
	private static final String REMOVE_NODE = "removeNode";
	/** Audit log action for data that was added. */
	private static final String ADD = "Added";
	/** Audit log action for data that was removed. */
	private static final String REMOVE = "Removed";

	/**
	 * Private, because the class only has static methods.
	 */
	private FormBuilder() {

	}

	/**
	 * Saves the data of one form into an engine and commits it. The engine is an
	 * RDF engine or a relational one (type RDBMS). The audit log table of the
	 * engine is created first when it does not exist.
	 * <p>
	 * The form data can have the keys {@code nodes}, {@code relationships},
	 * {@code removeNodes} and {@code removeRelationships}. Each of them holds a
	 * list of maps. The two remove lists are only read for an RDF engine.
	 *
	 * @param engine     the engine to save the data into
	 * @param engineHash the form data, with the keys above
	 * @param user       the id of the user who sent the form, for the audit log
	 * @throws IOException when the engine is null or has another type
	 */
	public static void commitFormData(IDatabaseEngine engine, Map<String, Object> engineHash, String user)
			throws IOException {
		if (engine == null) {
			throw new IOException("Engine cannot be found");
		}

		// The table name is the engine id without special characters, in upper case,
		// plus the suffix.
		String auditLogTableName = AbstractSqlQueryUtil
				.escapeForSQLStatement(RDBMSEngineCreationHelper.cleanTableName(engine.getEngineId())).toUpperCase()
				+ AUDIT_FORM_SUFFIX;
		IDatabaseEngine formEng = Utility.getDatabase(FORM_BUILDER_ENGINE_NAME);
		// create audit table if doesn't exist
		boolean auditTableExists = false;
		// INFORMATION_SCHEMA.TABLES lists the tables of the database, so one row in the
		// result means that the table exists.
		String checkTableQuery = "SELECT * FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME='" + auditLogTableName + "'";
		IRawSelectWrapper wrapper = null;
		try {
			wrapper = WrapperManager.getInstance().getRawWrapper(formEng, checkTableQuery);
			if (wrapper.hasNext()) {
				auditTableExists = true;
			}
		} catch (Exception e) {
			classLogger.error("Failed to check whether the audit table {} exists", auditLogTableName, e);
		} finally {
			if (wrapper != null) {
				try {
					wrapper.close();
				} catch (IOException e) {
					classLogger.error("Failed to close the query on the audit table {}", auditLogTableName, e);
				}
			}
		}

		if (!auditTableExists) {
			// USER is a reserved word in SQL, so this column name needs quotes.
			String createAuditTable = "CREATE TABLE " + auditLogTableName + " (" + "ID IDENTITY, "
					+ "\"USER\" VARCHAR(255), " + "ACTION VARCHAR(100), " + "START_NODE VARCHAR(255), "
					+ "REL_NAME VARCHAR(255), " + "END_NODE VARCHAR(255), " + "PROP_NAME VARCHAR(255), "
					+ "PROP_VALUE CLOB, " + "TIME TIMESTAMP)";
			try {
				formEng.insertData(createAuditTable);
			} catch (Exception e) {
				classLogger.error("Failed to create the audit table {}", auditLogTableName, e);
			}
		}

		// Cut /Concept/ out of the base URI, because the code that builds a URI adds
		// /Concept/ or /Relation/ itself.
		String semossBaseURI = "http://semoss.org/ontologies";
		String baseURI = engine.getNodeBaseUri();
		if (baseURI != null && !baseURI.isEmpty()) {
			baseURI = baseURI.replace("/Concept/", "");
		} else {
			baseURI = semossBaseURI;
		}

		// Only instances use the base URI of the engine. The types are always under the
		// SEMOSS URI.
		String relationBaseURI = semossBaseURI + "/" + Constants.DEFAULT_RELATION_CLASS;
		String conceptBaseURI = semossBaseURI + "/" + Constants.DEFAULT_NODE_CLASS;
		String propertyBaseURI = semossBaseURI + "/" + Constants.DEFAULT_PROPERTY_CLASS;

		// A list that is not in the form data stays empty.
		List<HashMap<String, Object>> nodes = new ArrayList<HashMap<String, Object>>();
		if (engineHash.containsKey("nodes")) {
			nodes = (List<HashMap<String, Object>>) engineHash.get("nodes");
		}
		List<HashMap<String, Object>> relationships = new ArrayList<HashMap<String, Object>>();
		if (engineHash.containsKey("relationships")) {
			relationships = (List<HashMap<String, Object>>) engineHash.get("relationships");
		}
		List<HashMap<String, Object>> removeNodes = new ArrayList<HashMap<String, Object>>();
		if (engineHash.containsKey("removeNodes")) {
			removeNodes = (List<HashMap<String, Object>>) engineHash.get("removeNodes");
		}
		List<HashMap<String, Object>> removeRelationships = new ArrayList<HashMap<String, Object>>();
		if (engineHash.containsKey("removeRelationships")) {
			removeRelationships = (List<HashMap<String, Object>>) engineHash.get("removeRelationships");
		}

		if (IRDFDatabase.isRDFDbType(engine.getDatabaseType())) {
			saveRDFFormData(engine, baseURI, relationBaseURI, propertyBaseURI, nodes, relationships, removeNodes,
					removeRelationships, formEng, auditLogTableName, user);
		} else if (engine.getDatabaseType() == IDatabaseEngine.DATABASE_TYPE.RDBMS) {
			saveRDBMSFormData(engine, baseURI, relationBaseURI, conceptBaseURI, propertyBaseURI, nodes, relationships,
					formEng, auditLogTableName, user);
		} else {
			throw new IOException("Engine type cannot be found");
		}

		// commit information to db
		formEng.commit();
		engine.commit();
	}

	//////////////////////////////// RDF CODE ////////////////////////////////

	/**
	 * Saves the data of a form into an RDF database. It first removes
	 * relationships, then removes nodes or some of their properties, then adds
	 * relationships, and last adds nodes with their properties.
	 * <p>
	 * The audit log gets a row for every relationship and property that is added or
	 * removed, and for every node that is removed.
	 *
	 * @param engine              the RDF engine to change
	 * @param baseURI             the start of the URI of every instance, without a
	 *                            slash at the end
	 * @param relationBaseURI     the URI of the general relation, which is the
	 *                            parent of every relation type
	 * @param propertyBaseURI     the URI that is the type of every property
	 * @param nodes               the nodes to add, each with {@code conceptName},
	 *                            {@code conceptValue} and maybe {@code properties}
	 * @param relationships       the relationships to add, each with
	 *                            {@code startNodeType}, {@code startNodeVal},
	 *                            {@code endNodeType}, {@code endNodeVal} and
	 *                            {@code relType}
	 * @param removeNodes         the nodes to remove. A node is removed completely
	 *                            when its {@code override} value is true, otherwise
	 *                            only the properties in its list are removed
	 * @param removeRelationships the relationships to remove, with the same keys as
	 *                            the ones to add
	 * @param formEng             the form database that holds the audit log
	 * @param auditLogTableName   the audit log table of the engine
	 * @param user                the id of the user who sent the form, for the
	 *                            audit log
	 */
	private static void saveRDFFormData(IDatabaseEngine engine, String baseURI, String relationBaseURI,
			String propertyBaseURI, List<HashMap<String, Object>> nodes, List<HashMap<String, Object>> relationships,
			List<HashMap<String, Object>> removeNodes, List<HashMap<String, Object>> removeRelationships,
			IDatabaseEngine formEng, String auditLogTableName, String user) {
		// The format of the times in the audit log. hh is the hour from 1 to 12.
		final DateFormat DATE_DF = new SimpleDateFormat("yyyy-MM-dd hh:mm:ss.SSSSSS");
//		final DateFormat SIMPLE_DATE_DF = new SimpleDateFormat("yyyy-MM-dd");
//		final DateFormat GENERIC_DF = new SimpleDateFormat("yyyy-MM-dd'T'hh:mm:ss.SSSSSS'Z'");

		String startNode;
		String endNode;
		String subject;
		String instanceSubjectURI;
		String object;
		String instanceObjectURI;
		String relationType;
		String baseRelationshipURI;
		String instanceRel;
		String instanceRelationshipURI;
		String conceptType;
		String conceptValue;
		String instanceConceptURI;
		Object propertyValue;
		String propertyURI;

		// for deleting existing relationships
		for (int i = 0; i < removeRelationships.size(); i++) {
			Map<String, Object> deleteRelationships = removeRelationships.get(i);
			// The names become part of a URI, so clean them first: spaces become
			// underscores and slashes become dashes.
			startNode = Utility.cleanString(deleteRelationships.get("startNodeVal").toString(), true);
			endNode = Utility.cleanString(deleteRelationships.get("endNodeVal").toString(), true);
			subject = deleteRelationships.get("startNodeType").toString();
			object = deleteRelationships.get("endNodeType").toString();
			instanceSubjectURI = baseURI + "/Concept/" + Utility.getInstanceName(subject) + "/" + startNode;
			instanceObjectURI = baseURI + "/Concept/" + Utility.getInstanceName(object) + "/" + endNode;

			relationType = Utility.getInstanceName(deleteRelationships.get("relType").toString());
			baseRelationshipURI = relationBaseURI + "/" + relationType;
			// The relation between two instances has its own URI, which ends in start:end.
			instanceRel = startNode + ":" + endNode;
			instanceRelationshipURI = baseURI + "/Relation/" + relationType + "/" + instanceRel;

			// Remove only the relationship. Both nodes stay.
			boolean deleteUnconnectedConcepts = false;
			boolean removeNode = false;
			overrideRDFRelationship(engine, instanceSubjectURI, subject, instanceObjectURI, object, baseRelationshipURI,
					true, deleteUnconnectedConcepts, removeNode, formEng, auditLogTableName, user, DATE_DF);
		}

		// for deleting existing concepts
		for (int i = 0; i < removeNodes.size(); i++) {
			Map<String, Object> deleteConcept = removeNodes.get(i);
			conceptType = deleteConcept.get("conceptName").toString();
			conceptValue = Utility.cleanString(deleteConcept.get("conceptValue").toString(), true);
			instanceConceptURI = baseURI + "/Concept/" + Utility.getInstanceName(conceptType) + "/" + conceptValue;

			// With override the whole node goes, without it only the properties in the
			// list.
			boolean removeConcept = false;
			if (deleteConcept.get(OVERRIDE) != null) {
				removeConcept = Boolean.parseBoolean(deleteConcept.get(OVERRIDE).toString());
			}

			if (removeConcept) {
				// need to delete all properties before deleting concept
				Set<String> uriBindingList = new HashSet<String>();
				uriBindingList.add(instanceConceptURI);
				deleteAllRDFConnectionsToConcept(engine, uriBindingList, formEng, auditLogTableName, user, DATE_DF);
				removeRDFNodeAndAllProps(engine, uriBindingList, formEng, auditLogTableName, user, DATE_DF);
			} else if (deleteConcept.containsKey("properties")) {
				List<HashMap<String, Object>> properties = (List<HashMap<String, Object>>) deleteConcept
						.get("properties");

				for (int j = 0; j < properties.size(); j++) {
					Map<String, Object> property = properties.get(j);
					propertyValue = property.get("propertyValue");
					if (propertyValue instanceof String) {
						// check if string val is a date
						SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'");
						try {
							// Not lenient means that a date that does not exist, such as month 13, is not
							// accepted.
							dateFormat.setLenient(false);
							propertyValue = (Date) dateFormat.parse(((String) propertyValue).trim());
						} catch (ParseException e) {
							// Not a date, so keep the text.
							propertyValue = propertyValue.toString();
						}
					}
					propertyURI = property.get("propertyName").toString();

					// A statement is an array of subject, predicate, object and a flag. The flag is
					// true when the object is a URI and false when it is a plain value.
					engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
							new Object[] { instanceConceptURI, propertyURI, propertyValue, false });
					// The stored value can have underscores where the form sends spaces, so remove
					// the cleaned text too.
					engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT, new Object[] { instanceConceptURI,
							propertyURI, Utility.cleanString(propertyValue.toString(), true, false, true), false });

					// add audit log statement
					Calendar cal = Calendar.getInstance();
					String currTime = DATE_DF.format(cal.getTime());
					addAuditLog(formEng, auditLogTableName, user, REMOVE, instanceConceptURI, "", "", propertyURI,
							propertyValue + "", currTime);
					// Remove the statement that gives the predicate the type property.
					engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
							new Object[] { propertyURI, RDF.TYPE, propertyBaseURI, true });
				}
			}
		}

		// for adding new relationships
		for (int i = 0; i < relationships.size(); i++) {
			Map<String, Object> relationship = relationships.get(i);
			startNode = Utility.cleanString(relationship.get("startNodeVal").toString(), true);
			endNode = Utility.cleanString(relationship.get("endNodeVal").toString(), true);
			subject = relationship.get("startNodeType").toString();
			object = relationship.get("endNodeType").toString();
			instanceSubjectURI = baseURI + "/Concept/" + Utility.getInstanceName(subject) + "/" + startNode;
			instanceObjectURI = baseURI + "/Concept/" + Utility.getInstanceName(object) + "/" + endNode;

			relationType = Utility.getInstanceName(relationship.get("relType").toString());
			baseRelationshipURI = relationBaseURI + "/" + relationType;
			instanceRel = startNode + ":" + endNode;
			instanceRelationshipURI = baseURI + "/Relation/" + relationType + "/" + instanceRel;

			// Give both nodes their type. Then link them three times: with the general
			// relation, with the relation type and with the relation of this pair. A query
			// can use any of the three.
			engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceSubjectURI, RDF.TYPE, subject, true });
			engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceObjectURI, RDF.TYPE, object, true });
			engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceSubjectURI, relationBaseURI, instanceObjectURI, true });
			engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceSubjectURI, baseRelationshipURI, instanceObjectURI, true });
			engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceSubjectURI, instanceRelationshipURI, instanceObjectURI, true });
			// add audit log statement
			Calendar cal = Calendar.getInstance();
			String currTime = DATE_DF.format(cal.getTime());
			addAuditLog(formEng, auditLogTableName, user, ADD, instanceSubjectURI, baseRelationshipURI,
					instanceObjectURI, "", "", currTime);
			// Describe the relation of this pair. It is a child of its relation type and of
			// the general relation, and its label is start:end.
			engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceRelationshipURI, RDFS.SUBPROPERTYOF, baseRelationshipURI, true });
			engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceRelationshipURI, RDFS.SUBPROPERTYOF, relationBaseURI, true });
			engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceRelationshipURI, RDF.TYPE, RDF.PROPERTY, true });
			engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceRelationshipURI, RDFS.LABEL, instanceRel, false });
		}

		// for adding concepts and properties of nodes
		for (int i = 0; i < nodes.size(); i++) {
			Map<String, Object> concept = nodes.get(i);
			conceptType = concept.get("conceptName").toString();
			conceptValue = Utility.cleanString(concept.get("conceptValue").toString(), true);

			instanceConceptURI = baseURI + "/Concept/" + Utility.getInstanceName(conceptType) + "/" + conceptValue;
			engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceConceptURI, RDF.TYPE, conceptType, true });
			engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceConceptURI, RDFS.LABEL, conceptValue, false });
			if (concept.containsKey("properties")) {
				List<HashMap<String, Object>> properties = (List<HashMap<String, Object>>) concept.get("properties");

				for (int j = 0; j < properties.size(); j++) {
					Map<String, Object> property = properties.get(j);
					propertyValue = property.get("propertyValue");
					if (propertyValue instanceof String) {
						// check if string val is a date
						SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'");
						try {
							// Lenient means that a date that does not exist rolls over, so month 13 becomes
							// January of the next year.
							dateFormat.setLenient(true);
							propertyValue = (Date) dateFormat.parse(((String) propertyValue).trim());
						} catch (ParseException e) {
							// Not a date, so keep the text.
							propertyValue = propertyValue.toString();
						}
					}
					propertyURI = property.get("propertyName").toString();

					engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
							new Object[] { instanceConceptURI, propertyURI, propertyValue, false });
					// add audit log statement
					Calendar cal = Calendar.getInstance();
					String currTime = DATE_DF.format(cal.getTime());
					addAuditLog(formEng, auditLogTableName, user, ADD, instanceConceptURI, "", "", propertyURI,
							propertyValue + "", currTime);
					// Give the predicate the type property. The queries in this class find
					// properties by this type.
					engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
							new Object[] { propertyURI, RDF.TYPE, propertyBaseURI, true });
				}
			}
		}
	}

//	private static void removeRDFNodeProp(IDatabase engine, String instanceConceptURI, String propertyURI, IDatabase formEng, String auditLogTableName, String user) {
//		String getOldNodePropValuesQuery = "SELECT DISTINCT ?propVal WHERE { BIND(<" + instanceConceptURI + "> AS ?instance) {?instance <" + propertyURI + "> ?propVal} }";
//
//		List<Object> propVals = new ArrayList<Object>();
//		ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(engine, getOldNodePropValuesQuery);
//		String[] names = wrapper.getVariables();
//		while(wrapper.hasNext()) {
//			ISelectStatement ss = wrapper.next();
//			propVals.add(ss.getVar(names[0]));
//		}
//
//		for(Object propertyValue : propVals) {
//			engine.doAction(IDatabase.ACTION_TYPE.REMOVE_STATEMENT, new Object[]{instanceConceptURI, propertyURI, propertyValue, false});
//			// add audit log statement
//			Calendar cal = Calendar.getInstance();
//			String currTime = DATE_DF.format(cal.getTime());
//			addAuditLog(formEng, auditLogTableName, user, REMOVE, instanceConceptURI, "", "", propertyURI, propertyValue + "", currTime);
//		}
//	}

	/**
	 * Deletes the relationships of one type between two instances, together with
	 * the properties of those relationships. After that it can also clean up one of
	 * the two instances.
	 *
	 * @param engine                    the RDF engine to change
	 * @param instanceSubjectURI        the URI of the instance where the
	 *                                  relationship starts
	 * @param subjectTypeURI            the type of that instance
	 * @param instanceObjectURI         the URI of the instance where the
	 *                                  relationship ends
	 * @param objectTypeURI             the type of that instance
	 * @param baseRelationshipURI       the URI of the relation type
	 * @param deleteDownstream          which instance the next two flags are about:
	 *                                  true for the end of the relationship, false
	 *                                  for its start
	 * @param deleteUnconnectedConcepts true to run
	 *                                  {@link #removeUnconnectedRDFNodes} for that
	 *                                  instance. It is not read when
	 *                                  {@code removeNode} is true
	 * @param removeNode                true to delete that instance with all its
	 *                                  relationships and properties
	 * @param formEng                   the form database that holds the audit log
	 * @param auditLogTableName         the audit log table of the engine
	 * @param user                      the id of the user, for the audit log
	 * @param DATE_DF                   the format of the times in the audit log
	 */
	private static void overrideRDFRelationship(IDatabaseEngine engine, String instanceSubjectURI,
			String subjectTypeURI, String instanceObjectURI, String objectTypeURI, String baseRelationshipURI,
			boolean deleteDownstream, boolean deleteUnconnectedConcepts, boolean removeNode, IDatabaseEngine formEng,
			String auditLogTableName, String user, final DateFormat DATE_DF) {
		// Every row is one relationship between the two instances. ?PRED is a relation
		// below the given relation type. The part before UNION finds the relationship
		// and its label. The part after UNION finds it again with one property (?PROP)
		// and its value (?VAL) per row.
		StringBuilder query = new StringBuilder("SELECT DISTINCT ?SUB ?PRED ?OBJ ?LABEL ?PROP ?VAL WHERE { ");
//		if(deleteDownstream) {
		query.append("BIND(<" + instanceSubjectURI + "> AS ?SUB) ");
//		} else {
		query.append("BIND(<" + instanceObjectURI + "> AS ?OBJ) ");
//		}
		query.append("{?SUB <").append(RDF.TYPE).append("> <" + subjectTypeURI + ">} ");
		query.append("{?OBJ <").append(RDF.TYPE).append("> <" + objectTypeURI + ">} ");
		query.append("{ ");
		query.append("{?PRED <").append(RDFS.SUBPROPERTYOF).append("> <" + baseRelationshipURI + ">} ");
		query.append("{?SUB ?PRED ?OBJ} ");
		query.append("OPTIONAL{ ?PRED <").append(RDFS.LABEL).append("> ?LABEL} ");
		query.append("} UNION { ");
		query.append("{?PRED <").append(RDFS.SUBPROPERTYOF).append("> <" + baseRelationshipURI + ">} ");
		query.append("{?SUB ?PRED ?OBJ} ");
		query.append("OPTIONAL{ ?PRED <").append(RDFS.LABEL).append("> ?LABEL} ");
		query.append("{?PROP <").append(RDF.TYPE).append("> <http://semoss.org/ontologies/Relation/Contains>} ");
		query.append("{?PRED ?PROP ?VAL} ");
		query.append("} }");

		ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(engine, query.toString());
		// The columns have the order of the SELECT: SUB, PRED, OBJ, LABEL, PROP, VAL.
		String[] names = wrapper.getVariables();
		Set<String> uriBindingList = new HashSet<String>();
		String baseRelationURI = "http://semoss.org/ontologies/Relation";
		while (wrapper.hasNext()) {
			ISelectStatement ss = wrapper.next();
			String subURI = ss.getRawVar(names[0]) + "";
			String predURI = ss.getRawVar(names[1]) + "";
			String objURI = ss.getRawVar(names[2]) + "";
			Object label = ss.getVar(names[3]);
			Object propURI = ss.getRawVar(names[4]);
			Object propVal = ss.getVar(names[5]);

			// Remove all three links between the instances: with the relation of this pair,
			// with the relation type and with the general relation.
			engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { subURI, predURI, objURI, true });
			engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { subURI, baseRelationshipURI, objURI, true });
			engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { subURI, baseRelationURI, objURI, true });
			// add audit log statement
			Calendar cal = Calendar.getInstance();
			String currTime = DATE_DF.format(cal.getTime());
			addAuditLog(formEng, auditLogTableName, user, REMOVE, subURI, baseRelationshipURI, objURI, "", "",
					currTime);

			// Remove the statements that describe the relation of this pair.
			engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { predURI, RDFS.SUBPROPERTYOF, baseRelationshipURI, true });
			engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { predURI, RDFS.SUBPROPERTYOF, baseRelationURI, true });
			engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { predURI, RDF.TYPE, RDF.PROPERTY, true });
			if (label != null && !label.toString().isEmpty()) {
				engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
						new Object[] { predURI, RDFS.LABEL, label.toString(), false });
			}
			if (propURI != null && !propURI.toString().isEmpty()) {
				engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
						new Object[] { predURI, propURI.toString(), propVal, false });
				// add audit log statement
				currTime = DATE_DF.format(cal.getTime());
				addAuditLog(formEng, auditLogTableName, user, REMOVE, "", predURI, "", propURI.toString(), propVal + "",
						currTime);
			}

			// Remember the instance that the flags are about. It is cleaned up after the
			// loop.
			if (deleteDownstream) {
				uriBindingList.add(objURI);
//				if(removeNode) {
//					deleteAllRDFConnectionsToConcept(engine, objURI);
//				} else if(deleteUnconnectedConcepts) {
//					removeUnconnectedRDFNodes(engine, objURI);
//				}
			} else {
				uriBindingList.add(subURI);
//				if(removeNode) {
//					deleteAllRDFConnectionsToConcept(engine, subURI);
//				} else if(deleteUnconnectedConcepts) {
//					removeUnconnectedRDFNodes(engine, subURI);
//				}
			}
		}

		if (removeNode) {
			deleteAllRDFConnectionsToConcept(engine, uriBindingList, formEng, auditLogTableName, user, DATE_DF);
		} else if (deleteUnconnectedConcepts) {
			removeUnconnectedRDFNodes(engine, uriBindingList, formEng, auditLogTableName, user, DATE_DF);
		}

	}

	/**
	 * Deletes concepts with all their relationships in both directions, the
	 * properties of those relationships and the properties of the concepts.
	 *
	 * @param engine            the RDF engine to change
	 * @param uriBindingList    the URIs of the concepts to delete. Nothing happens
	 *                          when it is empty
	 * @param formEng           the form database that holds the audit log
	 * @param auditLogTableName the audit log table of the engine
	 * @param user              the id of the user, for the audit log
	 * @param DATE_DF           the format of the times in the audit log
	 */
	private static void deleteAllRDFConnectionsToConcept(IDatabaseEngine engine, Set<String> uriBindingList,
			IDatabaseEngine formEng, String auditLogTableName, String user, final DateFormat DATE_DF) {
		// The first query finds the relationships that start at the concepts, the
		// second one those that end at them.
		String[] queries = new String[] { generateDeleteAllRDFConnectionsToConceptQuery(uriBindingList, true),
				generateDeleteAllRDFConnectionsToConceptQuery(uriBindingList, false) };

		for (String query : queries) {
			if (query == null) {
				// There is no query when the list of concepts is empty.
				continue;
			}
			ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(engine, query);
			// The columns have the order of the SELECT: SUB, PRED, OBJ, LABEL, PROP, VAL.
			String[] names = wrapper.getVariables();
			while (wrapper.hasNext()) {
				ISelectStatement ss = wrapper.next();
				String subURI = ss.getRawVar(names[0]) + "";
				String predURI = ss.getRawVar(names[1]) + "";
				String objURI = ss.getRawVar(names[2]) + "";
				Object label = ss.getVar(names[3]);
				Object propURI = ss.getRawVar(names[4]);
				Object propVal = ss.getVar(names[5]);

				engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
						new Object[] { subURI, predURI, objURI, true });
				// add audit log statement
				Calendar cal = Calendar.getInstance();
				String currTime = DATE_DF.format(cal.getTime());
				addAuditLog(formEng, auditLogTableName, user, REMOVE, subURI, predURI, objURI, "", "", currTime);
				if (label != null && label.toString().isEmpty()) {
					engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
							new Object[] { predURI, RDFS.LABEL, label, false });
				}
				if (propURI != null && !propURI.toString().isEmpty()) {
					engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
							new Object[] { predURI, propURI, propVal, false });
					// add audit log statement
					cal = Calendar.getInstance();
					currTime = DATE_DF.format(cal.getTime());
					addAuditLog(formEng, auditLogTableName, user, REMOVE, "", predURI, "", propURI.toString(),
							propVal + "", currTime);
				}
			}
		}

		// lastly, remove the node and all its props
		removeRDFNodeAndAllProps(engine, uriBindingList, formEng, auditLogTableName, user, DATE_DF);
	}

//	private static void deleteAllRDFConnectionsToConcept(IDatabase engine, String conceptURI) {
//		// generate queries to delete all upstream/downstream nodes to concept uri
//		String[] queries = new String[]{
//				generateDeleteAllRDFConnectionsToConceptQuery(conceptURI, true),
//				generateDeleteAllRDFConnectionsToConceptQuery(conceptURI, false)};
//		
//		for(String query : queries) {
//			ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(engine, query);
//			String[] names = wrapper.getVariables();
//			while(wrapper.hasNext()) {
//				ISelectStatement ss = wrapper.next();
//				String subURI = ss.getRawVar(names[0]) + "";
//				String predURI = ss.getRawVar(names[1]) + "";
//				String objURI = ss.getRawVar(names[2]) + "";
//				String label = ss.getVar(names[3]) + "";
//				String propURI = ss.getRawVar(names[4]) + "";
//				Object propVal = ss.getVar(names[5]);
//	
//				engine.doAction(IDatabase.ACTION_TYPE.REMOVE_STATEMENT, new Object[]{subURI, predURI, objURI, true});
//				if(!label.isEmpty()) {
//					engine.doAction(IDatabase.ACTION_TYPE.REMOVE_STATEMENT, new Object[]{predURI, RDFS.LABEL, label, false});
//				}
//				if(!propURI.isEmpty()) {
//					engine.doAction(IDatabase.ACTION_TYPE.REMOVE_STATEMENT, new Object[]{predURI, propURI, propVal, false});
//				}
//			}
//		}
//		
//		// lastly, remove the node and all its props
//		removeRDFNodeAndAllProps(engine, conceptURI);
//	}

	/**
	 * Builds the query that finds the relationships of the given concepts in one
	 * direction. The columns are the start node, the relation, the end node, the
	 * label of the relation, and a property of the relation with its value.
	 *
	 * @param conceptURI the URIs of the concepts
	 * @param downstream true for relationships that start at the concepts, false
	 *                   for relationships that end at them
	 * @return the SPARQL query, or null when there are no concepts
	 */
	private static String generateDeleteAllRDFConnectionsToConceptQuery(Set<String> conceptURI, boolean downstream) {
		if (conceptURI.isEmpty()) {
			return null;
		}
		StringBuilder query = new StringBuilder("SELECT DISTINCT ?SUB ?PRED ?OBJ ?LABEL ?PROP ?VAL WHERE { ");
		// The part before UNION finds every relationship and its label. The part after
		// UNION finds only relationships that have properties, with one property per
		// row.
		query.append("{ ");
		query.append("{?PRED <").append(RDFS.SUBPROPERTYOF).append("> <http://semoss.org/ontologies/Relation>} ");
		query.append("{?SUB ?PRED ?OBJ} ");
		query.append("OPTIONAL{ ?PRED <").append(RDFS.LABEL).append("> ?LABEL} ");
		query.append("} UNION { ");
		query.append("{?PRED <").append(RDFS.SUBPROPERTYOF).append("> <http://semoss.org/ontologies/Relation>} ");
		query.append("{?SUB ?PRED ?OBJ} ");
		query.append("OPTIONAL{ ?PRED <").append(RDFS.LABEL).append("> ?LABEL} ");
		query.append("{?PROP <").append(RDF.TYPE).append("> <http://semoss.org/ontologies/Relation/Contains>} ");
		query.append("{?PRED ?PROP ?VAL} ");
		query.append("} }");
		// BINDINGS lists the values that a variable can have, here the URIs of the
		// concepts. The variable decides the direction: ?SUB is the start of the
		// relationship and ?OBJ is the end.
		if (downstream) {
			query.append("BINDINGS ?SUB {");
		} else {
			query.append("BINDINGS ?OBJ {");
		}
		for (String concept : conceptURI) {
			query.append("(<");
			query.append(concept);
			query.append(">)");
		}
		query.append("}");

		return query.toString();
	}

//	private static String generateDeleteAllRDFConnectionsToConceptQuery(String conceptURI, boolean downstream) {
//		StringBuilder query = new StringBuilder("SELECT DISTINCT ?SUB ?PRED ?OBJ ?LABEL ?PROP ?VAL WHERE { ");
//		if(downstream) {
//			query.append("BIND(<" + conceptURI + "> AS ?SUB) ");
//		} else {
//			query.append("BIND(<" + conceptURI + "> AS ?OBJ) ");
//		}
//		query.append("{ ");
//		query.append("{?PRED <").append(RDFS.SUBPROPERTYOF).append("> <http://semoss.org/ontologies/Relation>} ");
//		query.append("{?SUB ?PRED ?OBJ} ");
//		query.append("OPTIONAL{ ?PRED <").append(RDFS.LABEL).append("> ?LABEL} ");
//		query.append("} UNION { ");
//		query.append("{?PRED <").append(RDFS.SUBPROPERTYOF).append("> <http://semoss.org/ontologies/Relation>} ");
//		query.append("{?SUB ?PRED ?OBJ} ");
//		query.append("OPTIONAL{ ?PRED <").append(RDFS.LABEL).append("> ?LABEL} ");
//		query.append("{?PROP <").append(RDF.TYPE).append("> <http://semoss.org/ontologies/Relation/Contains>} ");
//		query.append("{?PRED ?PROP ?VAL} ");
//		query.append("} }");
//		
//		return query.toString();
//	}

	/**
	 * Counts the relationships between the given concepts and their neighbors, in
	 * both directions, and removes the neighbors with a count of zero together with
	 * their properties.
	 *
	 * @param engine            the RDF engine to change
	 * @param uriBindingList    the URIs of the given concepts. Nothing happens when
	 *                          it is empty
	 * @param formEng           the form database that holds the audit log
	 * @param auditLogTableName the audit log table of the engine
	 * @param user              the id of the user, for the audit log
	 * @param DATE_DF           the format of the times in the audit log
	 */
	private static void removeUnconnectedRDFNodes(IDatabaseEngine engine, Set<String> uriBindingList,
			IDatabaseEngine formEng, String auditLogTableName, String user, final DateFormat DATE_DF) {
		if (uriBindingList.isEmpty()) {
			return;
		}

		// check relationships in one direction
		// ?NODE is one of the given concepts, and ?CONCEPT is a concept that it points
		// to. Each row has one ?CONCEPT and its number of relationships.
		StringBuilder query = new StringBuilder("SELECT DISTINCT ?CONCEPT (COUNT(?REL) AS ?C_RELS) WHERE {");
		query.append(
				"{?REL <http://www.w3.org/2000/01/rdf-schema#subPropertyOf> <http://semoss.org/ontologies/Relation>} ");
		query.append("{?CONCEPT a <http://semoss.org/ontologies/Concept>} ");
		query.append("{?NODE ?REL ?CONCEPT} } ");
		query.append("GROUP BY ?CONCEPT BINDINGS ?NODE {");
		for (String concept : uriBindingList) {
			query.append("(<");
			query.append(concept);
			query.append(">)");
		}
		query.append("}");

		Set<String> allNodes = new HashSet<String>();
		Set<String> connectedNodes = new HashSet<String>();
		ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(engine, query.toString());
		// The columns have the order of the SELECT: CONCEPT, C_RELS.
		String[] names = wrapper.getVariables();
		while (wrapper.hasNext()) {
			ISelectStatement ss = wrapper.next();
			String nodeURI = ss.getRawVar(names[0]) + "";
			int count = ((Number) ss.getVar(names[1])).intValue();

			allNodes.add(nodeURI);
			if (count > 0) {
				connectedNodes.add(nodeURI);
			}
		}

		// make sure to check relationships in the other direction
		// Here ?CONCEPT is a concept that points to ?NODE.
		query = new StringBuilder("SELECT DISTINCT ?CONCEPT (COUNT(?REL) AS ?C_RELS) WHERE {");
		query.append(
				"{?REL <http://www.w3.org/2000/01/rdf-schema#subPropertyOf> <http://semoss.org/ontologies/Relation>} ");
		query.append("{?CONCEPT a <http://semoss.org/ontologies/Concept>} ");
		query.append("{?CONCEPT ?REL ?NODE} } ");
		query.append("GROUP BY ?CONCEPT BINDINGS ?NODE {");
		for (String concept : uriBindingList) {
			query.append("(<");
			query.append(concept);
			query.append(">)");
		}
		query.append("} ");

		wrapper = WrapperManager.getInstance().getSWrapper(engine, query.toString());
		names = wrapper.getVariables();
		while (wrapper.hasNext()) {
			ISelectStatement ss = wrapper.next();
			String nodeURI = ss.getRawVar(names[0]) + "";
			int count = ((Number) ss.getVar(names[1])).intValue();

			allNodes.add(nodeURI);
			if (count > 0) {
				connectedNodes.add(nodeURI);
			}
		}

		// Keep only the concepts that have a count of zero in both directions.
		allNodes.removeAll(connectedNodes);
		if (allNodes.size() > 0) {
			// made sure has no upstream or downstream, so delete it and all its properties
			removeRDFNodeAndAllProps(engine, allNodes, formEng, auditLogTableName, user, DATE_DF);
		}
	}

//	public static void removeUnconnectedRDFNodes(IDatabase engine, String conceptURI) {
//		// check relationships in one direction
//		StringBuilder query = new StringBuilder("SELECT DISTINCT (COUNT(?REL) AS ?C_RELS) WHERE {");
//		query.append("BIND(<" + conceptURI + "> AS ?NODE) ");
//		query.append("{?REL <http://www.w3.org/2000/01/rdf-schema#subPropertyOf> <http://semoss.org/ontologies/Relation>} "); 
//		query.append("{?CONCEPT a <http://semoss.org/ontologies/Concept>} ");
//		query.append("{?NODE ?REL ?CONCEPT} }");
//
//		boolean isConnected = false;
//		ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(engine, query.toString());
//		String[] names = wrapper.getVariables();
//		while(wrapper.hasNext()) {
//			ISelectStatement ss = wrapper.next();
//			Integer count = (Integer) ss.getVar(names[0]);
//			
//			if(count > 0) {
//				isConnected = true;
//			}
//		}
//		
//		if(isConnected) {
//			return;
//		} else {
//			// make sure to check relationships in the other direction
//			query = new StringBuilder("SELECT DISTINCT (COUNT(?REL) AS ?C_RELS) WHERE {");
//			query.append("BIND(<" + conceptURI + "> AS ?NODE) ");
//			query.append("{?REL <http://www.w3.org/2000/01/rdf-schema#subPropertyOf> <http://semoss.org/ontologies/Relation>} "); 
//			query.append("{?CONCEPT a <http://semoss.org/ontologies/Concept>} ");
//			query.append("{?CONCEPT ?REL ?NODE} }");
//
//			wrapper = WrapperManager.getInstance().getSWrapper(engine, query.toString());
//			names = wrapper.getVariables();
//			while(wrapper.hasNext()) {
//				ISelectStatement ss = wrapper.next();
//				Integer count = (Integer) ss.getVar(names[0]);
//				
//				if(count > 0) {
//					isConnected = true;
//				}
//			}
//			
//			if(!isConnected) {
//				// made sure has no upstream or downstream, so delete it and all its properties
//				removeRDFNodeAndAllProps(engine, conceptURI);
//			}
//		}
//	}

	/**
	 * Deletes the properties, the type and the label of the given nodes. The
	 * relationships of the nodes are not touched.
	 *
	 * @param engine            the RDF engine to change
	 * @param uriBindingList    the URIs of the nodes. Nothing happens when it is
	 *                          empty
	 * @param formEng           the form database that holds the audit log
	 * @param auditLogTableName the audit log table of the engine
	 * @param user              the id of the user, for the audit log
	 * @param DATE_DF           the format of the times in the audit log
	 */
	private static void removeRDFNodeAndAllProps(IDatabaseEngine engine, Set<String> uriBindingList,
			IDatabaseEngine formEng, String auditLogTableName, String user, final DateFormat DATE_DF) {
		if (uriBindingList.isEmpty()) {
			return;
		}

		// delete the properties for the instances
		StringBuilder query = new StringBuilder("SELECT DISTINCT ?NODE ?PROP ?VAL WHERE { ");
		query.append("{?PROP <").append(RDF.TYPE).append("> <http://semoss.org/ontologies/Relation/Contains>} ");
		query.append("{?NODE ?PROP ?VAL} } ");
		// BINDINGS limits ?NODE to the given nodes.
		query.append("BINDINGS ?NODE {");
		for (String concept : uriBindingList) {
			query.append("(<");
			query.append(concept);
			query.append(">)");
		}
		query.append("}");

		ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(engine, query.toString());
		String[] names = wrapper.getVariables();
		while (wrapper.hasNext()) {
			ISelectStatement ss = wrapper.next();
			String nodeURI = ss.getRawVar(names[0]) + "";
			String propURI = ss.getRawVar(names[1]) + "";
			Object propVal = ss.getVar(names[2]);

			engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { nodeURI, propURI, propVal, false });
			// add audit log statement
			Calendar cal = Calendar.getInstance();
			String currTime = DATE_DF.format(cal.getTime());
			addAuditLog(formEng, auditLogTableName, user, REMOVE, nodeURI, "", "", propURI, propVal + "", currTime);
		}

		// deletes the instances
		String semossBaseConcept = "http://semoss.org/ontologies/Concept";
		for (String nodeURI : uriBindingList) {
			// The type name is the part of the node URI before the last one, as in
			// .../Concept/type/name.
			String typeURI = semossBaseConcept + "/" + Utility.getClassName(nodeURI);
			engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { nodeURI, RDF.TYPE, typeURI, true });
			// add audit log statement
			Calendar cal = Calendar.getInstance();
			String currTime = DATE_DF.format(cal.getTime());
			addAuditLog(formEng, auditLogTableName, user, REMOVE, nodeURI, "", "", "", "", currTime);
			engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { nodeURI, RDFS.LABEL, Utility.getInstanceName(nodeURI), false });
		}

	}

//	private static void removeRDFNodeAndAllProps(IDatabase engine, String conceptURI) {
//		StringBuilder query = new StringBuilder("SELECT DISTINCT ?NODE ?PROP ?VAL WHERE { ");
//		query.append("BIND(<" + conceptURI + "> AS ?NODE) ");
//		query.append("{?PROP <").append(RDF.TYPE).append("> <http://semoss.org/ontologies/Relation/Contains>} ");
//		query.append("{?NODE ?PROP ?VAL} ");
//		
//		ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(engine, query.toString());
//		String[] names = wrapper.getVariables();
//		while(wrapper.hasNext()) {
//			ISelectStatement ss = wrapper.next();
//			String nodeURI = ss.getRawVar(names[0]) + "";
//			String propURI = ss.getRawVar(names[1]) + "";
//			Object propVal = ss.getVar(names[2]);
//			
//			engine.doAction(IDatabase.ACTION_TYPE.REMOVE_STATEMENT, new Object[]{nodeURI, propURI, propVal, false});
//		}
//		String typeURI = "http://semoss.org/ontologies/Concept/" + Utility.getClassName(conceptURI);
//		engine.doAction(IDatabase.ACTION_TYPE.REMOVE_STATEMENT, new Object[]{conceptURI, RDF.TYPE, typeURI, true});
//		engine.doAction(IDatabase.ACTION_TYPE.REMOVE_STATEMENT, new Object[]{conceptURI, RDFS.LABEL, Utility.getInstanceName(conceptURI), false});
//	}

	//////////////////////////////// RDBMS CODE ////////////////////////////////

	/**
	 * Saves the nodes and relationships of a form into a relational database. A
	 * node is a row in the table of its concept, and its properties are the other
	 * columns. A relationship is a row that holds a concept value and a foreign key
	 * value.
	 * <p>
	 * A statement that fails is logged, and the next statements still run.
	 *
	 * @param engine            the relational engine to change
	 * @param baseURI           not read by this method
	 * @param relationURI       not read by this method
	 * @param conceptBaseURI    not read by this method
	 * @param propertyBaseURI   not read by this method
	 * @param nodes             the nodes to save, each with {@code conceptName},
	 *                          {@code conceptValue}, {@code properties} and maybe
	 *                          {@code override}
	 * @param relationships     the relationships to save, each with
	 *                          {@code startNodeType}, {@code startNodeVal},
	 *                          {@code endNodeType}, {@code endNodeVal},
	 *                          {@code relType} and maybe the override keys
	 * @param formEng           not read by this method
	 * @param auditLogTableName not read by this method
	 * @param user              not read by this method
	 * @throws IllegalArgumentException when a table or column of the form is not in
	 *                                  the database, or when a date cannot be read
	 */
	private static void saveRDBMSFormData(IDatabaseEngine engine, String baseURI, String relationURI,
			String conceptBaseURI, String propertyBaseURI, List<HashMap<String, Object>> nodes,
			List<HashMap<String, Object>> relationships, IDatabaseEngine formEng, String auditLogTableName,
			String user) {

		// GENERIC_DF is the format of the dates in the form. DATE_DF is used to write
		// TIMESTAMP columns and SIMPLE_DATE_DF to write DATE columns. hh is the hour
		// from 1 to 12.
		final DateFormat DATE_DF = new SimpleDateFormat("yyyy-MM-dd hh:mm:ss.SSSSSS");
		final DateFormat SIMPLE_DATE_DF = new SimpleDateFormat("yyyy-MM-dd");
		final DateFormat GENERIC_DF = new SimpleDateFormat("yyyy-MM-dd'T'hh:mm:ss.SSSSSS'Z'");

		String tableName;
		String tableColumn;
		String tableValue;
		Map<String, Map<String, String>> nodeMapping = new HashMap<String, Map<String, String>>();
		// The columns of every table: table name to column name to column type.
		Map<String, Map<String, String>> tableColTypesHash = RDBMSEngineCreationHelper
				.getExistingRDBMSStructure(engine);

		// These two lists belong together: the column at an index is the concept column
		// of the table at the same index.
		List<String> tablesToRemoveDuplicates = new ArrayList<String>();
		List<String> colsForTablesToRemoveDuplicates = new ArrayList<String>();
		for (int j = 0; j < nodes.size(); j++) {
			Map<String, Object> node = nodes.get(j);

			// concept name passed to FE from metamodel so it comes back as a URI
			String nodeURI = node.get("conceptName").toString();
			// The URI ends in /column/table.
			tableName = Utility.getInstanceName(nodeURI);
			tableColumn = Utility.getClassName(nodeURI);
			tableValue = node.get("conceptValue").toString();

			boolean override = false;
			if (node.get(OVERRIDE) != null) {
				override = Boolean.parseBoolean(node.get(OVERRIDE).toString());
			}

			// Check the table and column names, because they become part of the SQL text.
			// They are looked up in upper case.
			Map<String, String> colNamesAndType = tableColTypesHash.get(tableName.toUpperCase());
			if (colNamesAndType == null) {
				throw new IllegalArgumentException("Table name, " + tableName + ", cannot be found.");
			}
			if (!colNamesAndType.containsKey(tableColumn.toUpperCase())) {
				throw new IllegalArgumentException(
						"Table column, " + tableColumn + ", within table name, " + tableName + ", cannot be found.");
			}

			List<Map<String, Object>> properties = (List<Map<String, Object>>) node.get("properties");
			Map<String, String> innerMap = new HashMap<String, String>();
			innerMap.put(tableColumn, tableValue);
			nodeMapping.put(tableName, innerMap);

			// These three lists have the same order: name, value and column type of each
			// property.
			List<String> propNames = new ArrayList<String>();
			List<Object> propValues = new ArrayList<Object>();
			List<String> types = new ArrayList<String>();
			for (int k = 0; k < properties.size(); k++) {
				Map<String, Object> property = properties.get(k);
				String propName = Utility.getInstanceName(property.get("propertyName").toString());
				if (!colNamesAndType.containsKey(propName.toUpperCase())) {
					throw new IllegalArgumentException(
							"Table column, " + propName + ", within table name, " + tableName + ", cannot be found.");
				}
				propNames.add(propName);
				propValues.add(property.get("propertyValue"));
				types.add(colNamesAndType.get(propName.toUpperCase()));
			}

			// With override, update the row when the concept value is in the table. In
			// every other case insert a row.
			if (override && RDBMSEngineCreationHelper.conceptExists(engine, tableName, tableColumn, tableValue)) {
				String updateQuery = createUpdateStatement(tableName, tableColumn, tableValue, propNames, propValues,
						types, DATE_DF, GENERIC_DF, SIMPLE_DATE_DF);
				// TODO: need to enable modifying the actual instance name as opposed to only
				// its properties.. this would set the updateQuery to never return back an empty
				// string
				// The query is empty when the node has no properties.
				if (!updateQuery.isEmpty()) {
					try {
						engine.insertData(updateQuery);
					} catch (Exception e) {
						classLogger.error("Failed to update the row of table {} where {} is {}", tableName, tableColumn,
								Utility.cleanLogString(tableValue), e);
					}
					// Rows can become equal after an update, so remember the table for
					// removeDuplicates.
					if (!tablesToRemoveDuplicates.contains(tableName)) {
						tablesToRemoveDuplicates.add(tableName);
						colsForTablesToRemoveDuplicates.add(tableColumn);
					}
				}
			} else {
				String insertQuery = createInsertStatement(tableName, tableColumn, tableValue, propNames, propValues,
						types, DATE_DF, GENERIC_DF, SIMPLE_DATE_DF);
				try {
					engine.insertData(insertQuery);
				} catch (Exception e) {
					classLogger.error("Failed to insert the row of table {} where {} is {}", tableName, tableColumn,
							Utility.cleanLogString(tableValue), e);
				}
			}
		}

		// table is the table to write to. conceptCol and foreignKeyCol are two of its
		// columns, and conceptVal and foreignKeyVal are the values for them.
		String table = "";
		String conceptCol = "";
		String conceptVal = "";
		String foreignKeyCol = "";
		String foreignKeyVal = "";

		// The overrides that already ran. The next relationship with the same key is
		// only added.
		Set<String> deletedRels = new HashSet<String>();
		Map<String, String> colNamesAndType = null;
		for (int r = 0; r < relationships.size(); r++) {
			Map<String, Object> relationship = relationships.get(r);

			String startURI = relationship.get("startNodeType").toString();
			String startTable = Utility.getInstanceName(startURI);
			String startCol = Utility.getClassName(startURI);

			// Check that the tables and columns of both nodes are in the database.
			colNamesAndType = tableColTypesHash.get(startTable.toUpperCase());
			if (colNamesAndType == null) {
				throw new IllegalArgumentException("Table name, " + startTable + ", cannot be found.");
			}
			if (!colNamesAndType.containsKey(startCol.toUpperCase())) {
				throw new IllegalArgumentException(
						"Table column, " + startCol + ", within table name, " + startTable + ", cannot be found.");
			}

			String endURI = relationship.get("endNodeType").toString();
			String endTable = Utility.getInstanceName(endURI);
			String endCol = Utility.getClassName(endURI);

			colNamesAndType = tableColTypesHash.get(endTable.toUpperCase());
			if (colNamesAndType == null) {
				throw new IllegalArgumentException("Table name, " + endTable + ", cannot be found.");
			}
			if (!colNamesAndType.containsKey(endCol.toUpperCase())) {
				throw new IllegalArgumentException(
						"Table column, " + endCol + ", within table name, " + endTable + ", cannot be found.");
			}

			String[] relVals = Utility.getInstanceName(relationship.get("relType").toString()).split("\\.");
			// use the relationship to get the information
			// format is Title.Title.Studio.Title_FK (OTHER_TABLE_NAME,
			// OTHER_COL_NAME, TABLE_NAME, FOREIGN_KEY)
			if (relVals[0].equalsIgnoreCase(startTable) && relVals[1].equalsIgnoreCase(startCol)) {
				// The start node is the other table, so the foreign key gets its value.
				table = relVals[2];
				conceptCol = endTable;
				conceptVal = relationship.get("endNodeVal").toString();
				foreignKeyCol = relVals[3];
				foreignKeyVal = relationship.get("startNodeVal").toString();
			} else if (relVals[2].equalsIgnoreCase(startTable) && relVals[3].equalsIgnoreCase(startCol)) {
				// The start node is the table and column in the last two parts of the name.
				table = relVals[0];
				conceptCol = startTable;
				conceptVal = relationship.get("endNodeVal").toString();
				foreignKeyCol = relVals[1];
				foreignKeyVal = relationship.get("startNodeVal").toString();
			} else if (relVals[0].equalsIgnoreCase(endTable) && relVals[1].equalsIgnoreCase(endCol)) {
				// The end node is the other table, so the foreign key gets its value.
				table = relVals[2];
				conceptCol = startTable;
				conceptVal = relationship.get("startNodeVal").toString();
				foreignKeyCol = relVals[3];
				foreignKeyVal = relationship.get("endNodeVal").toString();
			} else if (relVals[3].equalsIgnoreCase(endTable) && relVals[4].equalsIgnoreCase(endCol)) {
				// The end node is matched with the fourth and fifth part of the name.
				table = relVals[0];
				conceptCol = startTable;
				conceptVal = relationship.get("startNodeVal").toString();
				foreignKeyCol = relVals[1];
				foreignKeyVal = relationship.get("endNodeVal").toString();
			}

			// Check the table that was picked and both of its columns.
			colNamesAndType = tableColTypesHash.get(table.toUpperCase());
			if (colNamesAndType == null) {
				throw new IllegalArgumentException("Table name, " + table + ", cannot be found.");
			}
			if (!colNamesAndType.containsKey(conceptCol.toUpperCase())) {
				throw new IllegalArgumentException(
						"Table column, " + conceptCol + ", within table name, " + table + ", cannot be found.");
			}
			if (!colNamesAndType.containsKey(foreignKeyCol.toUpperCase())) {
				throw new IllegalArgumentException(
						"Table column, " + foreignKeyCol + ", within table name, " + table + ", cannot be found.");
			}

			boolean override = false;
			if (relationship.get(OVERRIDE) != null) {
				override = Boolean.parseBoolean(relationship.get(OVERRIDE).toString());
			}
			if (override) {
				String type = relationship.get(OVERRIDE_TYPE).toString();
				// A flag that is not in the form is false.
				boolean deleteUnconnectedConcepts = false;
				if (relationship.get(DELETE_UNCONNECTED_CONCEPTS) != null) {
					deleteUnconnectedConcepts = Boolean
							.parseBoolean(relationship.get(DELETE_UNCONNECTED_CONCEPTS).toString());
				}
				boolean removeNode = false;
				if (relationship.get(REMOVE_NODE) != null) {
					removeNode = Boolean.parseBoolean(relationship.get(REMOVE_NODE).toString());
				}
				if (type.equalsIgnoreCase(UPSTREAM)) {
					if (!deletedRels.contains(table + foreignKeyCol + conceptVal)) {
						overrideUpstreamRDBMSRelationship(engine, table, conceptCol, conceptVal, foreignKeyCol,
								foreignKeyVal, tableColTypesHash, deleteUnconnectedConcepts, removeNode);
						deletedRels.add(table + foreignKeyCol + conceptVal);
					} else {
						// already did the override once, now just insert
						addRDBMSRelationship(engine, table, conceptCol, conceptVal, foreignKeyCol, foreignKeyVal,
								tableColTypesHash);
					}
				} else if (type.equalsIgnoreCase(DOWNSTREAM)) {
					if (!deletedRels.contains(table + conceptCol + foreignKeyVal)) {
						overrideDownstreamRDBMSRelationship(engine, table, conceptCol, conceptVal, foreignKeyCol,
								foreignKeyVal, tableColTypesHash, deleteUnconnectedConcepts, removeNode);
						deletedRels.add(table + conceptCol + foreignKeyVal);
					} else {
						// already did the override once, now just insert
						addRDBMSRelationship(engine, table, conceptCol, conceptVal, foreignKeyCol, foreignKeyVal,
								tableColTypesHash);
					}
				}
			} else {
				// adding without any override modifications
				// method checks is value currently exists
				addRDBMSRelationship(engine, table, conceptCol, conceptVal, foreignKeyCol, foreignKeyVal,
						tableColTypesHash);
			}
		}

		// remove duplicates for all tables affected
		removeDuplicates(engine, tablesToRemoveDuplicates, colsForTablesToRemoveDuplicates);
	}

	/**
	 * Replaces the rows that hold a foreign key value with one new relationship. It
	 * deletes every row with this value in the foreign key column and then adds the
	 * relationship. When the delete fails, the error is logged and the relationship
	 * is still added.
	 *
	 * @param engine                    the relational engine to change
	 * @param table                     the table that holds the relationship
	 * @param conceptCol                the column of the concept
	 * @param conceptVal                the value of the concept
	 * @param foreignKeyCol             the foreign key column
	 * @param foreignKeyVal             the foreign key value
	 * @param tableColTypesHash         table name to column name to column type
	 * @param deleteUnconnectedConcepts not read by this method
	 * @param removeNode                not read by this method
	 */
	private static void overrideUpstreamRDBMSRelationship(IDatabaseEngine engine, String table, String conceptCol,
			String conceptVal, String foreignKeyCol, String foreignKeyVal,
			Map<String, Map<String, String>> tableColTypesHash, boolean deleteUnconnectedConcepts, boolean removeNode) {
		StringBuilder queryBuilder = new StringBuilder();
		// override all current values that exist
		// for the relationship to the foreign key
		queryBuilder.append("DELETE FROM ").append(table).append(" WHERE ").append(foreignKeyCol).append("='")
				.append(foreignKeyVal).append("'");
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to delete the rows of table {} where {} is {}", table, foreignKeyCol,
					Utility.cleanLogString(foreignKeyVal), e);
		}
		queryBuilder.setLength(0);
		// insert the new relationship
		addRDBMSRelationship(engine, table, conceptCol, conceptVal, foreignKeyCol, foreignKeyVal, tableColTypesHash);
	}

	/**
	 * Copies the rows of a concept, gives the copies the new foreign key value, and
	 * puts them in the place of all rows that have this foreign key value. The
	 * copies are prepared in a temporary table.
	 * <p>
	 * A step that fails is logged, and the next steps still run.
	 *
	 * @param engine                    the relational engine to change
	 * @param table                     the table that holds the relationship
	 * @param conceptCol                the column of the concept
	 * @param conceptVal                the value of the concept
	 * @param foreignKeyCol             the foreign key column
	 * @param foreignKeyVal             the new foreign key value
	 * @param tableColTypesHash         not read by this method
	 * @param deleteUnconnectedConcepts not read by this method
	 * @param removeNode                not read by this method
	 */
	private static void overrideDownstreamRDBMSRelationship(IDatabaseEngine engine, String table, String conceptCol,
			String conceptVal, String foreignKeyCol, String foreignKeyVal,
			Map<String, Map<String, String>> tableColTypesHash, boolean deleteUnconnectedConcepts, boolean removeNode) {
		final String TEMP_EXTENSION = "____TEMP";

		StringBuilder queryBuilder = new StringBuilder();
		// create a new temp table for the specific instance
		queryBuilder.append("CREATE TABLE ").append(table).append(TEMP_EXTENSION).append(" AS (SELECT DISTINCT * FROM ")
				.append(table).append(" WHERE ").append(conceptCol).append("='").append(conceptVal).append("')");
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to create the temp table {}", table + TEMP_EXTENSION, e);
		}
		queryBuilder.setLength(0);
		// set all the values in the foreign key column to the new value we are adding
		queryBuilder.append("UPDATE ").append(table).append(TEMP_EXTENSION).append(" SET ").append(foreignKeyCol)
				.append("='").append(foreignKeyVal).append("' WHERE ").append(conceptCol).append("='")
				.append(conceptVal).append("';");
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to set column {} of the temp table {}", foreignKeyCol, table + TEMP_EXTENSION, e);
		}
		queryBuilder.setLength(0);
		// Rows that differed only in the foreign key are equal after the update, so
		// remove the duplicates.
		removeDuplicates(engine, table + TEMP_EXTENSION, conceptCol);
		// Delete the rows of the table that have the new foreign key value. The rows of
		// the temp table take their place.
		queryBuilder.append("DELETE FROM ").append(table).append(" WHERE ").append(foreignKeyCol).append("='")
				.append(foreignKeyVal).append("'");
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to delete the rows of table {} where {} is {}", table, foreignKeyCol,
					Utility.cleanLogString(foreignKeyVal), e);
		}
		queryBuilder.setLength(0);
		// add all the values from the temp table into the table we care about
		queryBuilder.append("INSERT INTO ").append(table).append(" SELECT * FROM ").append(table)
				.append(TEMP_EXTENSION);
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to copy the rows of the temp table {} to table {}", table + TEMP_EXTENSION, table,
					e);
		}
		queryBuilder.setLength(0);
		// drop the temp table
		queryBuilder.append("DROP TABLE ").append(table).append(TEMP_EXTENSION);
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to drop the temp table {}", table + TEMP_EXTENSION, e);
		}
	}

	/**
	 * Adds a relationship to a table. When the concept has no row yet, a row with
	 * only the concept and the foreign key column is inserted. Otherwise
	 * {@link #appendRDBMSRelationship} adds the relationship. An insert that fails
	 * is logged.
	 *
	 * @param engine            the relational engine to change
	 * @param table             the table that holds the relationship
	 * @param conceptCol        the column of the concept
	 * @param conceptVal        the value of the concept
	 * @param foreignKeyCol     the foreign key column
	 * @param foreignKeyVal     the foreign key value
	 * @param tableColTypesHash table name to column name to column type
	 */
	private static void addRDBMSRelationship(IDatabaseEngine engine, String table, String conceptCol, String conceptVal,
			String foreignKeyCol, String foreignKeyVal, Map<String, Map<String, String>> tableColTypesHash) {
		// if concept already exists, need to add in manner
		// to preserve many-to-many relationship structure
		if (RDBMSEngineCreationHelper.conceptExists(engine, table, conceptCol, conceptVal)) {
			appendRDBMSRelationship(engine, table, conceptCol, conceptVal, foreignKeyCol, foreignKeyVal,
					tableColTypesHash);
		} else {
			// just perform an insert statement
			StringBuilder queryBuilder = new StringBuilder();
			queryBuilder.append("INSERT INTO ").append(table.toUpperCase()).append(" (").append(conceptCol).append(", ")
					.append(foreignKeyCol).append(") VALUES ('").append(conceptVal).append("', '").append(foreignKeyCol)
					.append("')");
			try {
				engine.insertData(queryBuilder.toString());
			} catch (Exception e) {
				classLogger.error("Failed to insert the relationship of table {} where {} is {}", table, conceptCol,
						Utility.cleanLogString(conceptVal), e);
			}
		}
	}

	/**
	 * Adds a relationship for a concept that already has rows in the table. The
	 * rows are copied with the new foreign key value and added to the table, so the
	 * new rows have the same values in all other columns. The copies are prepared
	 * in a temporary table.
	 * <p>
	 * A step that fails is logged, and the next steps still run.
	 *
	 * @param engine            the relational engine to change
	 * @param table             the table that holds the relationship
	 * @param conceptCol        the column of the concept
	 * @param conceptVal        the value of the concept
	 * @param foreignKeyCol     the foreign key column
	 * @param foreignKeyVal     the new foreign key value
	 * @param tableColTypesHash table name to column name to column type
	 */
	private static void appendRDBMSRelationship(IDatabaseEngine engine, String table, String conceptCol,
			String conceptVal, String foreignKeyCol, String foreignKeyVal,
			Map<String, Map<String, String>> tableColTypesHash) {
		StringBuilder queryBuilder = new StringBuilder();
		// it exists, now need to find all unique values given the instance except the
		// foreign key and append that to the table
		final String TEMP_EXTENSION = "____TEMP";
		StringBuilder cols = new StringBuilder();
		Map<String, String> tableCols = tableColTypesHash.get(table.toUpperCase());
		// find the type of the foreign key column
		String foreignKeyType = tableCols.get(foreignKeyCol.toUpperCase());
		// get the list of all the columns except the foreign key we are looking at
		for (String columnName : tableCols.keySet()) {
			if (columnName.equals(foreignKeyCol.toUpperCase())) {
				continue;
			}
			if (cols.length() == 0) {
				cols.append(columnName.toUpperCase());
			} else {
				cols.append(", ").append(columnName.toUpperCase());
			}
		}

		// create a new temp table that is the unique set of all columns for the
		// specific instance excluding other foreign key values
		queryBuilder.append("CREATE TABLE ").append(table).append(TEMP_EXTENSION).append(" AS (SELECT DISTINCT ")
				.append(cols.toString()).append(" FROM ").append(table).append(" WHERE ").append(conceptCol)
				.append("='").append(conceptVal).append("')");
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to create the temp table {}", table + TEMP_EXTENSION, e);
		}
		queryBuilder.setLength(0);
		// alter the table to add a column for the new foreign key value we are adding
		queryBuilder.append("ALTER TABLE ").append(table).append(TEMP_EXTENSION).append(" ADD ").append(foreignKeyCol)
				.append(" ").append(foreignKeyType);
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to add column {} to the temp table {}", foreignKeyCol, table + TEMP_EXTENSION, e);
		}
		queryBuilder.setLength(0);
		// set all the values in the foreign key column to the new value we are adding
		queryBuilder.append("UPDATE ").append(table).append(TEMP_EXTENSION).append(" SET ").append(foreignKeyCol)
				.append("='").append(foreignKeyVal).append("' WHERE ").append(conceptCol).append("='")
				.append(conceptVal).append("';");
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to set column {} of the temp table {}", foreignKeyCol, table + TEMP_EXTENSION, e);
		}
		queryBuilder.setLength(0);
		// Keep each row of the temp table only once.
		removeDuplicates(engine, table + TEMP_EXTENSION, conceptCol);
		// add all the values from the temp table into the table we care about
		// SELECT * gives the columns in the right order, because the foreign key column
		// was added to the temp table last.
		queryBuilder.append("INSERT INTO ").append(table).append("(").append(cols).append(", ").append(foreignKeyCol)
				.append(")").append(" SELECT * FROM ").append(table).append(TEMP_EXTENSION);
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to copy the rows of the temp table {} to table {}", table + TEMP_EXTENSION, table,
					e);
		}
		queryBuilder.setLength(0);
		// drop the temp table
		queryBuilder.append("DROP TABLE ").append(table).append(TEMP_EXTENSION);
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to drop the temp table {}", table + TEMP_EXTENSION, e);
		}
	}

	/**
	 * Removes the duplicate rows from several tables, one after the other.
	 *
	 * @param engine                          the relational engine to change
	 * @param tablesToRemoveDuplicates        the names of the tables
	 * @param colsForTablesToRemoveDuplicates the concept column of each table, in
	 *                                        the order of the tables
	 */
	private static void removeDuplicates(IDatabaseEngine engine, List<String> tablesToRemoveDuplicates,
			List<String> colsForTablesToRemoveDuplicates) {
		for (int i = 0; i < tablesToRemoveDuplicates.size(); i++) {
			String tableName = tablesToRemoveDuplicates.get(i);
			String colName = colsForTablesToRemoveDuplicates.get(i);
			removeDuplicates(engine, tableName, colName);
		}
	}

	/**
	 * Rebuilds a table with each of its rows only once. Rows that have no value or
	 * only spaces in the given column are left out. The rows are copied to a
	 * temporary table, which then takes the place and the name of the table.
	 * <p>
	 * A step that fails is logged, and the next steps still run.
	 *
	 * @param engine    the relational engine to change
	 * @param tableName the name of the table
	 * @param colName   the column that must have a value
	 */
	private static void removeDuplicates(IDatabaseEngine engine, String tableName, String colName) {
		final String TEMP_EXTENSION = "____TEMP";

		StringBuilder queryBuilder = new StringBuilder();
		// Copy the distinct rows to a temp table.
		queryBuilder.append("CREATE TABLE ").append(tableName).append(TEMP_EXTENSION)
				.append(" AS (SELECT DISTINCT * FROM ").append(tableName).append(" WHERE ").append(colName)
				.append(" IS NOT NULL AND TRIM(").append(colName).append(") <> '' )");
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to copy the distinct rows of table {} to a temp table", tableName, e);
		}
		queryBuilder.setLength(0);
		// Drop the table and give its name to the temp table.
		queryBuilder.append("DROP TABLE ").append(tableName);
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to drop table {}", tableName, e);
		}
		queryBuilder.setLength(0);
		queryBuilder.append("ALTER TABLE ").append(tableName).append(TEMP_EXTENSION).append(" RENAME TO ")
				.append(tableName);
		try {
			engine.insertData(queryBuilder.toString());
		} catch (Exception e) {
			classLogger.error("Failed to rename the temp table {} to {}", tableName + TEMP_EXTENSION, tableName, e);
		}
		queryBuilder.setLength(0);
	}

	/**
	 * Builds the INSERT statement for a node and its properties.
	 *
	 * @param tableName      the table of the concept
	 * @param tableColumn    the column of the concept
	 * @param tableValue     the value of the concept, which is written between
	 *                       quotes as it is
	 * @param propNames      the columns of the properties
	 * @param propValues     the values of the properties, in the order of the
	 *                       columns
	 * @param types          the types of the columns, in the same order. Text,
	 *                       number, date and timestamp types are written, a value
	 *                       of another type is not
	 * @param DATE_DF        the format to write for a TIMESTAMP column
	 * @param GENERIC_DF     the format of the dates in the values
	 * @param SIMPLE_DATE_DF the format to write for a DATE column
	 * @return the SQL statement
	 * @throws IllegalArgumentException when the value for a date or timestamp
	 *                                  column cannot be read as a date
	 */
	private static String createInsertStatement(String tableName, String tableColumn, String tableValue,
			List<String> propNames, List<Object> propValues, List<String> types, final DateFormat DATE_DF,
			final DateFormat GENERIC_DF, final DateFormat SIMPLE_DATE_DF) {
		StringBuilder insertQuery = new StringBuilder();
		insertQuery.append("INSERT INTO ");
		insertQuery.append(tableName.toUpperCase());
		insertQuery.append(" (");
		insertQuery.append(tableColumn.toUpperCase());
		// First the column names of the properties, and after VALUES their values in
		// the same order.
		if (propNames.size() > 0) {
			insertQuery.append(",");
			for (int i = 0; i < propNames.size(); i++) {
				insertQuery.append(propNames.get(i).toUpperCase());
				if (i != propNames.size() - 1) {
					insertQuery.append(",");
				}
			}
		}

		insertQuery.append(") VALUES ('");
		insertQuery.append(tableValue);
		insertQuery.append("'");

		if (propNames.size() > 0) {
			insertQuery.append(",");
			for (int i = 0; i < propValues.size(); i++) {
				Object propertyValue = propValues.get(i);
				String type = types.get(i);
				// The column type decides how the value is written: text in quotes, a number as
				// it is, and a date in the format of the database. The type only has to contain
				// the word, so INT also matches BIGINT.
				if (type.contains("VARCHAR")) {
					insertQuery.append("'");
					insertQuery.append(AbstractSqlQueryUtil.escapeForSQLStatement(propertyValue.toString()));
					insertQuery.append("'");
				} else if (type.contains("INT") || type.contains("DECIMAL") || type.contains("DOUBLE")
						|| type.contains("LONG") || type.contains("BIGINT") || type.contains("TINYINT")
						|| type.contains("SMALLINT")) {
					insertQuery.append(propertyValue);
				} else if (type.contains("DATE")) {
					Date dateValue = null;
					try {
						dateValue = GENERIC_DF.parse(propertyValue + "");
					} catch (ParseException e) {
						classLogger.error("Failed to read value {} of column {} as a date",
								Utility.cleanLogString(String.valueOf(propertyValue)), propNames.get(i), e);
						throw new IllegalArgumentException("Input value, " + propertyValue + " for column "
								+ propNames.get(i) + " cannot be parsed as a date.");
					}
					// A DATE column gets only the day.
					propertyValue = SIMPLE_DATE_DF.format(dateValue);
					insertQuery.append("'");
					insertQuery.append(propertyValue);
					insertQuery.append("'");
				} else if (type.contains("TIMESTAMP")) {
					Date dateValue = null;
					try {
						dateValue = GENERIC_DF.parse(propertyValue + "");
					} catch (ParseException e) {
						classLogger.error("Failed to read value {} of column {} as a date",
								Utility.cleanLogString(String.valueOf(propertyValue)), propNames.get(i), e);
						throw new IllegalArgumentException("Input value, " + propertyValue + " for column "
								+ propNames.get(i) + " cannot be parsed as a date.");
					}
					// A TIMESTAMP column gets the day and the time.
					propertyValue = DATE_DF.format(dateValue);
					insertQuery.append("'");
					insertQuery.append(propertyValue);
					insertQuery.append("'");
				}
				if (i != propNames.size() - 1) {
					insertQuery.append(", ");
				}
			}
		}
		insertQuery.append(");");

		return insertQuery.toString();
	}

	/**
	 * Builds the UPDATE statement that sets the properties of a node. The row is
	 * found by its concept value, which does not change itself.
	 *
	 * @param tableName      the table of the concept
	 * @param tableColumn    the column of the concept
	 * @param tableValue     the value of the concept, which is written between
	 *                       quotes as it is
	 * @param propNames      the columns of the properties
	 * @param propValues     the values of the properties, in the order of the
	 *                       columns
	 * @param types          the types of the columns, in the same order. Text,
	 *                       number, date and timestamp types are written, a value
	 *                       of another type is not
	 * @param DATE_DF        the format to write for a TIMESTAMP column
	 * @param GENERIC_DF     the format of the dates in the values
	 * @param SIMPLE_DATE_DF the format to write for a DATE column
	 * @return the SQL statement, or an empty text when there are no properties
	 * @throws IllegalArgumentException when the value for a date or timestamp
	 *                                  column cannot be read as a date
	 */
	private static String createUpdateStatement(String tableName, String tableColumn, String tableValue,
			List<String> propNames, List<Object> propValues, List<String> types, final DateFormat DATE_DF,
			final DateFormat GENERIC_DF, final DateFormat SIMPLE_DATE_DF) {
		if (propNames.size() == 0) {
			return "";
		}

		StringBuilder insertQuery = new StringBuilder();
		insertQuery.append("UPDATE ");
		insertQuery.append(tableName.toUpperCase());
		insertQuery.append(" SET ");
		for (int i = 0; i < propNames.size(); i++) {
			String propName = propNames.get(i).toUpperCase();
			Object propertyValue = propValues.get(i);
			String type = types.get(i);
			insertQuery.append(propName);
			insertQuery.append("=");
			// The column type decides how the value is written: text in quotes, a number as
			// it is, and a date in the format of the database. The type only has to contain
			// the word, so INT also matches BIGINT.
			if (type.contains("VARCHAR")) {
				insertQuery.append("'");
				insertQuery.append(AbstractSqlQueryUtil.escapeForSQLStatement(propertyValue.toString()));
				insertQuery.append("'");
			} else if (type.contains("INT") || type.contains("DECIMAL") || type.contains("DOUBLE")
					|| type.contains("LONG") || type.contains("BIGINT") || type.contains("TINYINT")
					|| type.contains("SMALLINT")) {
				insertQuery.append(propertyValue);
			} else if (type.contains("DATE")) {
				Date dateValue = null;
				try {
					dateValue = GENERIC_DF.parse(propertyValue + "");
				} catch (ParseException e) {
					classLogger.error("Failed to read value {} of column {} as a date",
							Utility.cleanLogString(String.valueOf(propertyValue)), propNames.get(i), e);
					throw new IllegalArgumentException("Input value, " + propertyValue + " for column "
							+ propNames.get(i) + " cannot be parsed as a date.");
				}
				// A DATE column gets only the day.
				propertyValue = SIMPLE_DATE_DF.format(dateValue);
				insertQuery.append("'");
				insertQuery.append(propertyValue);
				insertQuery.append("'");
			} else if (type.contains("TIMESTAMP")) {
				Date dateValue = null;
				try {
					dateValue = GENERIC_DF.parse(propertyValue + "");
				} catch (ParseException e) {
					classLogger.error("Failed to read value {} of column {} as a date",
							Utility.cleanLogString(String.valueOf(propertyValue)), propNames.get(i), e);
					throw new IllegalArgumentException("Input value, " + propertyValue + " for column "
							+ propNames.get(i) + " cannot be parsed as a date.");
				}
				// A TIMESTAMP column gets the day and the time.
				propertyValue = DATE_DF.format(dateValue);
				insertQuery.append("'");
				insertQuery.append(propertyValue);
				insertQuery.append("'");
			}
			if (i != propNames.size() - 1) {
				insertQuery.append(",");
			}
		}

		insertQuery.append(" WHERE ");
		insertQuery.append(tableColumn);
		insertQuery.append("='");
		insertQuery.append(tableValue);
		insertQuery.append("'");

		return insertQuery.toString();
	}

	/**
	 * Writes one row to the audit log. Nothing happens when there is no form
	 * database or no table name. An error is logged and not passed on, so it does
	 * not stop the save.
	 * <p>
	 * A change to a relationship fills the start node, the relation and the end
	 * node. A change to a property fills the property name and value, and the node
	 * or relation that has the property. The other values are empty.
	 *
	 * @param formEng           the form database that holds the audit log
	 * @param auditLogTableName the audit log table of the engine
	 * @param user              the id of the user who made the change
	 * @param action            what happened, {@link #ADD} or {@link #REMOVE}
	 * @param startNode         the URI of the start node, or of the node that has
	 *                          the property
	 * @param relName           the URI of the relation
	 * @param endNode           the URI of the end node
	 * @param propName          the URI of the property
	 * @param propValue         the value of the property as text
	 * @param timeStamp         the time of the change as text
	 */
	private static void addAuditLog(IDatabaseEngine formEng, String auditLogTableName, String user, String action,
			String startNode, String relName, String endNode, String propName, String propValue, String timeStamp) {
		if (formEng == null || auditLogTableName == null || auditLogTableName.isEmpty()) {
			return;
		}

		IRDBMSEngine rdbmsEng = (IRDBMSEngine) formEng;
		AbstractSqlQueryUtil queryUtil = rdbmsEng.getQueryUtil();
		PreparedStatement ps = null;
		String queryString = "INSERT INTO " + auditLogTableName
				+ "(\"USER\", ACTION, START_NODE, REL_NAME, END_NODE, PROP_NAME, PROP_VALUE, TIME) VALUES(?, ?, ?, ?, ?, ?, ?, ?)";
		try {
			ps = rdbmsEng.getPreparedStatement(queryString);
			int parameterIndex = 1;
			ps.setString(parameterIndex++, user);
			ps.setString(parameterIndex++, action);
			ps.setString(parameterIndex++, startNode);
			ps.setString(parameterIndex++, relName);
			ps.setString(parameterIndex++, endNode);
			ps.setString(parameterIndex++, propName);
			// PROP_VALUE is a CLOB column (long text). Databases write a CLOB in different
			// ways, so the query util of the database sets it.
			queryUtil.handleInsertionOfClob(ps.getConnection(), ps, propValue, parameterIndex++, new Gson());
			ps.setString(parameterIndex++, timeStamp);
			ps.execute();
			// Without auto commit the row is only kept after a commit.
			if (!ps.getConnection().getAutoCommit()) {
				ps.getConnection().commit();
			}
		} catch (Exception e) {
			classLogger.error("Failed to add a row to the audit table {}", auditLogTableName, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(rdbmsEng, ps);
		}
	}

	/**
	 * Reads the whole audit log of an engine.
	 *
	 * @param engineName the id of the engine, which is also the start of the name
	 *                   of the log table
	 * @return a map with {@code headers}, an array of the column names, and
	 *         {@code data}, a list of rows that are arrays in the order of the
	 *         headers
	 */
	public static Map<String, Object> getAuditDataForEngine(String engineName) {
		Map<String, Object> retMap = new Hashtable<String, Object>();
		// Build the table name in the same way as commitFormData.
		String auditLogTableName = AbstractSqlQueryUtil
				.escapeForSQLStatement(RDBMSEngineCreationHelper.cleanTableName(engineName)).toUpperCase()
				+ AUDIT_FORM_SUFFIX;
		IDatabaseEngine formEng = Utility.getDatabase(FORM_BUILDER_ENGINE_NAME);

		String query = "SELECT * FROM " + auditLogTableName;
		ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(formEng, query);
		String[] names = wrapper.getVariables();
		List<Object[]> data = new Vector<Object[]>();
		while (wrapper.hasNext()) {
			ISelectStatement ss = wrapper.next();
			Object[] row = new Object[names.length];
			for (int i = 0; i < names.length; i++) {
				row[i] = ss.getVar(names[i]);
			}
			data.add(row);
		}

		retMap.put("headers", names);
		retMap.put("data", data);
		return retMap;
	}

}
