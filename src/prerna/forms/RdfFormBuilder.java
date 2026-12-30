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
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Calendar;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Vector;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;

import prerna.date.SemossDate;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.api.ISelectStatement;
import prerna.engine.api.ISelectWrapper;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Saves the data of a form into an RDF database, and can rename, delete or
 * certify an instance in it. The changes are also written to the audit log of
 * the engine.
 */
public class RdfFormBuilder extends AbstractFormBuilder {

	protected static final Logger classLogger = LogManager.getLogger(RdfFormBuilder.class);

	//////////////////////////////// RDF CODE ////////////////////////////////

	/**
	 * Creates a form builder for an engine and makes sure that its audit log table
	 * exists.
	 *
	 * @param engine the RDF engine to change
	 */
	protected RdfFormBuilder(IDatabaseEngine engine) {
		super(engine);
	}

	/**
	 * Saves the data of a form into the RDF database. It first removes
	 * relationships, then removes nodes or some of their properties, then adds
	 * relationships with their properties, and last adds nodes with their
	 * properties.
	 * <p>
	 * The audit log gets a row for every relationship and property that is added or
	 * removed, and for every node that is removed.
	 *
	 * @param baseURI             the start of the URI of every instance, without a
	 *                            slash at the end
	 * @param conceptBaseURI      not read by this method
	 * @param relationBaseURI     the URI of the general relation, which is the
	 *                            parent of every relation type
	 * @param propertyBaseURI     the URI that is the type of every property
	 * @param nodes               the nodes to add, each with {@code conceptName},
	 *                            {@code conceptValue} and maybe {@code properties}
	 * @param relationships       the relationships to add, each with
	 *                            {@code startNodeType}, {@code startNodeVal},
	 *                            {@code endNodeType}, {@code endNodeVal},
	 *                            {@code relType} and maybe {@code properties}
	 * @param removeNodes         the nodes to remove. A node is removed completely
	 *                            when its {@code removeNode} value is true,
	 *                            otherwise only the properties in its list are
	 *                            removed
	 * @param removeRelationships the relationships to remove, with the same keys as
	 *                            the ones to add
	 */
	protected void saveFormData(String baseURI, String conceptBaseURI, String relationBaseURI, String propertyBaseURI,
			List<HashMap<String, Object>> nodes, List<HashMap<String, Object>> relationships,
			List<HashMap<String, Object>> removeNodes, List<HashMap<String, Object>> removeRelationships) {
		// The loops below share these variables.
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

			overrideRDFRelationship(instanceSubjectURI, subject, instanceObjectURI, object, baseRelationshipURI);
		}

		// for deleting existing concepts
		for (int i = 0; i < removeNodes.size(); i++) {
			Map<String, Object> deleteConcept = removeNodes.get(i);
			conceptType = deleteConcept.get("conceptName").toString();
			conceptValue = Utility.cleanString(deleteConcept.get("conceptValue").toString(), true);
			instanceConceptURI = baseURI + "/Concept/" + Utility.getInstanceName(conceptType) + "/" + conceptValue;

			// With removeNode the whole node goes, without it only the properties in the
			// list.
			boolean removeConcept = false;
			if (deleteConcept.get("removeNode") != null) {
				removeConcept = Boolean.parseBoolean(deleteConcept.get("removeNode").toString());
			}

			if (removeConcept) {
				// need to delete all properties before deleting concept
				Set<String> uriBindingList = new HashSet<String>();
				uriBindingList.add(instanceConceptURI);
				deleteAllRDFConnectionsToConcept(uriBindingList);
				removeRDFNodeAndAllProps(uriBindingList);
			} else if (deleteConcept.containsKey("properties")) {
				List<Map<String, Object>> properties = (List<Map<String, Object>>) deleteConcept.get("properties");

				for (int j = 0; j < properties.size(); j++) {
					Map<String, Object> property = properties.get(j);
					propertyURI = property.get("propertyName").toString();
					propertyValue = property.get("propertyValue");

					// if it is null, there is nothing to remove
					if (propertyValue == null) {
						continue;
					}

					// The stored value can be the text of the form, the cleaned text, a date or a
					// number. Remove each of these forms. A statement is an array of subject,
					// predicate, object and a flag, which is true when the object is a URI and
					// false when it is a plain value.
					this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
							new Object[] { instanceConceptURI, propertyURI, propertyValue, false });
					this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
							new Object[] { instanceConceptURI, propertyURI,
									Utility.cleanString(propertyValue.toString(), true, false, true), false });

					if (propertyValue instanceof String) {
						// check if string val is a date
						// Three date formats are tried, one after the other. Not lenient means that a
						// date that does not exist, such as month 13, is not accepted.
						SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'");
						try {
							dateFormat.setLenient(false);
							propertyValue = (Date) dateFormat.parse(((String) propertyValue).trim());
						} catch (ParseException e) {
							// The next two formats have underscores, because cleaned text has underscores
							// where the spaces were.
							try {
								dateFormat = new SimpleDateFormat("yyyy-MM-dd_HH:mm:ss");
								dateFormat.setLenient(false);
								propertyValue = (Date) dateFormat.parse(((String) propertyValue).trim());
							} catch (ParseException e2) {
								// The last format is for a date such as Jan_05,_2015.
								dateFormat = new SimpleDateFormat("MMM_dd,_yyyy");
								try {
									dateFormat.setLenient(false);
									propertyValue = (Date) dateFormat.parse(((String) propertyValue).trim());
								} catch (ParseException e4) {
									// Not a date, so keep the text.
									propertyValue = propertyValue.toString();
								}
							}
						}
					}

					if (propertyValue instanceof Date) {
						// A date of a node is saved with the hour 12. Remove the date with its own
						// hour, with hour 12 and with hour 0. setHours changes this Date object itself.
						Date propDateValue = (Date) propertyValue;
						this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
								new Object[] { instanceConceptURI, propertyURI, propDateValue, false });
						propDateValue.setHours(12);
						this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
								new Object[] { instanceConceptURI, propertyURI, propDateValue, false });
						propDateValue.setHours(0);
						this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
								new Object[] { instanceConceptURI, propertyURI, propDateValue, false });
					} else {
						this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
								new Object[] { instanceConceptURI, propertyURI, propertyValue, false });
					}

					if (propertyValue instanceof String) {
						// Text that reads as a number is saved as a number, so remove the number too.
						try {
							Double maybeThisIsANumber = Double.parseDouble(propertyValue.toString().trim());
							this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
									new Object[] { instanceConceptURI, propertyURI, maybeThisIsANumber, false });
						} catch (NumberFormatException e) {
							// do nothing
						}
					}
					// The stored value can have underscores where the form sends spaces, so remove
					// the cleaned text too.
					this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
							new Object[] { instanceConceptURI, propertyURI,
									Utility.cleanString(propertyValue.toString(), true, false, true), false });

					// add audit log statement
					Calendar cal = Calendar.getInstance();
					String currTime = DATE_DF.format(cal.getTime());
					addAuditLog(REMOVE, instanceConceptURI, "", "", propertyURI, propertyValue + "", currTime);
					// Remove the statement that gives the predicate the type property.
					this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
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
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceSubjectURI, RDF.TYPE, subject, true });
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceObjectURI, RDF.TYPE, object, true });
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceSubjectURI, relationBaseURI, instanceObjectURI, true });
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceSubjectURI, baseRelationshipURI, instanceObjectURI, true });
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceSubjectURI, instanceRelationshipURI, instanceObjectURI, true });
			// add audit log statement
			Calendar cal = Calendar.getInstance();
			String currTime = DATE_DF.format(cal.getTime());
			addAuditLog(ADD, instanceSubjectURI, baseRelationshipURI, instanceObjectURI, "", "", currTime);
			// Describe the relation type and the relation of this pair. The relation of the
			// pair is a child of its type and of the general relation, and its label is
			// start:end.
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { baseRelationshipURI, RDFS.SUBPROPERTYOF, relationBaseURI, true });
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceRelationshipURI, RDFS.SUBPROPERTYOF, baseRelationshipURI, true });
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceRelationshipURI, RDFS.SUBPROPERTYOF, relationBaseURI, true });
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceRelationshipURI, RDF.TYPE, RDF.PROPERTY, true });
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceRelationshipURI, RDFS.LABEL, instanceRel, false });

			// add relationship properties
			if (relationship.containsKey("properties")) {
				List<Map<String, Object>> properties = (List<Map<String, Object>>) relationship.get("properties");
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
							((Date) propertyValue).setHours(12);
						} catch (ParseException e) {
							// Not a date, so keep the text.
							propertyValue = propertyValue.toString();
						}
					}
					propertyURI = property.get("propertyName").toString();

					// The property belongs to the relation of this pair, so that relation is the
					// subject.
					this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
							new Object[] { instanceRelationshipURI, propertyURI, propertyValue, false });
					// add audit log statement
					cal = Calendar.getInstance();
					currTime = DATE_DF.format(cal.getTime());
					addAuditLog(ADD, "", instanceRelationshipURI, "", propertyURI, propertyValue + "", currTime);
					// Give the predicate the type property. The queries in this class find
					// properties by this type.
					this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
							new Object[] { propertyURI, RDF.TYPE, propertyBaseURI, true });
				}
			}
		}

		// for adding concepts and properties of nodes
		for (int i = 0; i < nodes.size(); i++) {
			Map<String, Object> concept = nodes.get(i);
			conceptType = concept.get("conceptName").toString();
			conceptValue = Utility.cleanString(concept.get("conceptValue").toString(), true);

			instanceConceptURI = baseURI + "/Concept/" + Utility.getInstanceName(conceptType) + "/" + conceptValue;
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceConceptURI, RDF.TYPE, conceptType, true });
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { instanceConceptURI, RDFS.LABEL, conceptValue, false });
			if (concept.containsKey("properties")) {
				List<HashMap<String, Object>> properties = (List<HashMap<String, Object>>) concept.get("properties");

				for (int j = 0; j < properties.size(); j++) {
					Map<String, Object> property = properties.get(j);
					propertyValue = property.get("propertyValue");
					if (propertyValue instanceof String) {
						// check if string val is a date
						// parse only needs the start of the text to match, so more text after the
						// seconds is fine.
						SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss");
						try {
							dateFormat.setLenient(true);
							propertyValue = (Date) dateFormat.parse(((String) propertyValue).trim());
							// getYear counts from 1900, so 99 is the year 1999.
							if (((Date) propertyValue).getYear() < 99) {
								// A date before 1999 is not saved.
								continue;
							}
							// always set the time to 12
							((Date) propertyValue).setHours(12);
						} catch (ParseException e) {
							// Not a date, so keep the text.
							propertyValue = propertyValue.toString();
						}
					}
					if (propertyValue instanceof String) {
						// Save text that reads as a number as a number.
						try {
							propertyValue = Double.parseDouble(propertyValue.toString().trim());
						} catch (NumberFormatException e) {
							// do nothing
						}
					}
					propertyURI = property.get("propertyName").toString();

					this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
							new Object[] { instanceConceptURI, propertyURI, propertyValue, false });
					// add audit log statement
					Calendar cal = Calendar.getInstance();
					String currTime = DATE_DF.format(cal.getTime());
					addAuditLog(ADD, instanceConceptURI, "", "", propertyURI, propertyValue + "", currTime);
					// Give the predicate the type property.
					this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
							new Object[] { propertyURI, RDF.TYPE, propertyBaseURI, true });
				}
			}
		}
	}

	/**
	 * Deletes the relationships of one type between two instances. The properties
	 * and the label of a relation are only deleted when no other statement uses
	 * that relation.
	 *
	 * @param instanceSubjectURI  the URI of the instance where the relationship
	 *                            starts
	 * @param subjectTypeURI      the type of that instance, which is not read by
	 *                            this method
	 * @param instanceObjectURI   the URI of the instance where the relationship
	 *                            ends
	 * @param objectTypeURI       the type of that instance, which is not read by
	 *                            this method
	 * @param baseRelationshipURI the URI of the relation type
	 */
	private void overrideRDFRelationship(String instanceSubjectURI, String subjectTypeURI, String instanceObjectURI,
			String objectTypeURI, String baseRelationshipURI) {
		// Find the relationships between the two instances. ?PRED is a relation below
		// the given relation type. The label and the properties are optional, and every
		// property is a row of its own.
		StringBuilder query = new StringBuilder("SELECT DISTINCT ?SUB ?PRED ?OBJ ?LABEL ?PROP ?VAL WHERE { ");
		query.append("BIND(<" + instanceSubjectURI + "> AS ?SUB) ");
		query.append("BIND(<" + instanceObjectURI + "> AS ?OBJ) ");
//		query.append("{?SUB <").append(RDF.TYPE).append("> <" + subjectTypeURI + ">} ");
//		query.append("{?OBJ <").append(RDF.TYPE).append("> <" + objectTypeURI + ">} ");
		query.append("{?PRED <").append(RDFS.SUBPROPERTYOF).append("> <" + baseRelationshipURI + ">} ");
		query.append("{?SUB ?PRED ?OBJ} ");
		query.append("OPTIONAL{ ?PRED <").append(RDFS.LABEL).append("> ?LABEL} ");
		query.append("OPTIONAL{ ");
		query.append("{?PROP <").append(RDF.TYPE).append("> <http://semoss.org/ontologies/Relation/Contains>} ");
		query.append("{?PRED ?PROP ?VAL} ");
		query.append("} }");

		ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(this.engine, query.toString());
		// The columns have the order of the SELECT: SUB, PRED, OBJ, LABEL, PROP, VAL.
		String[] names = wrapper.getVariables();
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
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { subURI, predURI, objURI, true });
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { subURI, baseRelationshipURI, objURI, true });
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { subURI, baseRelationURI, objURI, true });
			// add audit log statement
			Calendar cal = Calendar.getInstance();
			String currTime = DATE_DF.format(cal.getTime());
			addAuditLog(REMOVE, subURI, baseRelationshipURI, objURI, "", "", currTime);

			// A URI like .../Relation/type is the relation type itself. Other instances use
			// it too, so keep its description.
			if (predURI.startsWith("http://semoss.org/ontologies/Relation/")
					&& Utility.getClassName(predURI).equals("Relation")) {
				continue;
			}
			// The URI of an instance relation only has the names of the two nodes in it, so
			// nodes of other types with the same names can share it. Look for other
			// statements that use it.
			StringBuilder miniQ = new StringBuilder("select distinct ?s ?p ?o where {");
			miniQ.append("bind(<").append(predURI).append("> as ?p)");
			miniQ.append("{?s ?p ?o} }");

			boolean otherUris = false;
			IRawSelectWrapper wrapper2 = null;
			try {
				wrapper2 = WrapperManager.getInstance().getRawWrapper(this.engine, miniQ.toString());
				if (wrapper2.hasNext()) {
					otherUris = true;
				}
			} catch (Exception e) {
				classLogger.error("Failed to check whether other statements use the relation {}",
						Utility.cleanLogString(predURI), e);
			} finally {
				if (wrapper2 != null) {
					try {
						wrapper2.close();
					} catch (IOException e) {
						classLogger.error("Failed to close the query on the relation {}",
								Utility.cleanLogString(predURI), e);
					}
				}
			}

			if (!otherUris) {
				// No other statement uses the relation, so remove the statements that describe
				// it.
				this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
						new Object[] { predURI, RDFS.SUBPROPERTYOF, baseRelationshipURI, true });
				this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
						new Object[] { predURI, RDFS.SUBPROPERTYOF, baseRelationURI, true });
				this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
						new Object[] { predURI, RDF.TYPE, RDF.PROPERTY, true });
				if (label != null && !label.toString().isEmpty()) {
					this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
							new Object[] { predURI, RDFS.LABEL, label.toString(), false });
				}
				if (propURI != null && !propURI.toString().isEmpty()) {
					this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
							new Object[] { predURI, propURI.toString(), propVal, false });
					// add audit log statement
					currTime = DATE_DF.format(cal.getTime());
					addAuditLog(REMOVE, "", predURI, "", propURI.toString(), propVal + "", currTime);
				}
			}
		}
	}

	/**
	 * Deletes concepts with all their relationships in both directions, the
	 * properties of those relationships and the properties of the concepts.
	 *
	 * @param uriBindingList the URIs of the concepts to delete. Nothing happens
	 *                       when it is empty
	 */
	private void deleteAllRDFConnectionsToConcept(Set<String> uriBindingList) {
		// The first query finds the relationships that start at the concepts, the
		// second one those that end at them.
		String[] queries = new String[] { generateDeleteAllRDFConnectionsToConceptQuery(uriBindingList, true),
				generateDeleteAllRDFConnectionsToConceptQuery(uriBindingList, false) };

		String baseRel = "http://semoss.org/ontologies/Relation";
		for (String query : queries) {
			if (query == null) {
				// There is no query when the list of concepts is empty.
				continue;
			}
			ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(this.engine, query);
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

				this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
						new Object[] { subURI, predURI, objURI, true });
				// add audit log statement
				Calendar cal = Calendar.getInstance();
				String currTime = DATE_DF.format(cal.getTime());
				addAuditLog(REMOVE, subURI, predURI, objURI, "", "", currTime);
				if (label != null && !label.toString().isEmpty()) {
					this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
							new Object[] { predURI, RDFS.LABEL, label, false });
				}
				if (propURI != null && !propURI.toString().isEmpty()) {
					this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
							new Object[] { predURI, propURI, propVal, false });
					// add audit log statement
					cal = Calendar.getInstance();
					currTime = DATE_DF.format(cal.getTime());
					addAuditLog(REMOVE, "", predURI, "", propURI.toString(), propVal + "", currTime);
				}

				// Remove the statements that describe the relation. The general relation is
				// shared by all nodes, so skip it.
				if (!predURI.equals(baseRel)) {
					// The regular expression cuts off everything up to and including
					// "ontologies/Relation/". What is left is type/start:end for the relation of a
					// pair, and only the type for a relation type.
					String suffix = predURI.replaceAll(".*ontologies/Relation/", "");
					if (suffix.contains("/")) {
						String[] split = suffix.split("/");
						String relType = split[0];

						// delete the sub properties around the instance
						String baseRelationURI = baseRel + "/" + relType;
						this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
								new Object[] { predURI, RDFS.SUBPROPERTYOF, baseRel, true });
						this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
								new Object[] { predURI, RDFS.SUBPROPERTYOF, baseRelationURI, true });
						this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
								new Object[] { predURI, RDF.TYPE, RDF.PROPERTY, true });

						// and delete the base rel directly between the subject and object
						this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
								new Object[] { subURI, baseRelationURI, objURI, true });
					}
				}
			}
		}
		// lastly, remove the node and all its props
		removeRDFNodeAndAllProps(uriBindingList);
	}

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
	private String generateDeleteAllRDFConnectionsToConceptQuery(Set<String> conceptURI, boolean downstream) {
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

	/**
	 * Deletes the properties, the type and the label of the given nodes. The
	 * relationships of the nodes are not touched.
	 *
	 * @param uriBindingList the URIs of the nodes. Nothing happens when it is empty
	 */
	private void removeRDFNodeAndAllProps(Set<String> uriBindingList) {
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

		ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(this.engine, query.toString());
		String[] names = wrapper.getVariables();
		while (wrapper.hasNext()) {
			ISelectStatement ss = wrapper.next();
			String nodeURI = ss.getRawVar(names[0]) + "";
			String propURI = ss.getRawVar(names[1]) + "";
			Object propVal = ss.getVar(names[2]);

			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { nodeURI, propURI, propVal, false });
			// add audit log statement
			Calendar cal = Calendar.getInstance();
			String currTime = DATE_DF.format(cal.getTime());
			addAuditLog(REMOVE, nodeURI, "", "", propURI, propVal + "", currTime);
		}

		// deletes the instances
		String semossBaseConcept = "http://semoss.org/ontologies/Concept";
		for (String nodeURI : uriBindingList) {
			// The type name is the part of the node URI before the last one, as in
			// .../Concept/type/name.
			String typeURI = semossBaseConcept + "/" + Utility.getClassName(nodeURI);
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { nodeURI, RDF.TYPE, typeURI, true });
			// add audit log statement
			Calendar cal = Calendar.getInstance();
			String currTime = DATE_DF.format(cal.getTime());
			addAuditLog(REMOVE, nodeURI, "", "", "", "", currTime);
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT,
					new Object[] { nodeURI, RDFS.LABEL, Utility.getInstanceName(nodeURI), false });
		}
	}

	/**
	 * Gives an instance a new URI in every statement of the database, or deletes
	 * all its statements, and commits the change. A query that fails is logged, and
	 * the statements that were read are still changed.
	 *
	 * @param origName              the full URI of the instance
	 * @param newName               the full new URI, whose last part becomes the
	 *                              new label
	 * @param deleteInstanceBoolean true to delete the statements and not add them
	 *                              again with the new URI
	 */
	@Override
	public void modifyInstanceValue(String origName, String newName, boolean deleteInstanceBoolean) {
		String newInstanceName = Utility.getInstanceName(newName);

		// Read the statements that have the instance as subject: its properties, type,
		// label and the relationships that start at it.
		List<Object[]> upTriples = new Vector<Object[]>();
		String upQuery = "SELECT DISTINCT ?s ?p ?o WHERE {" + "BIND(<" + origName + "> AS ?s)" + "{?s ?p ?o}" + "}";
		IRawSelectWrapper upIt = null;
		try {
			upIt = WrapperManager.getInstance().getRawWrapper(this.engine, upQuery);
			storeValues(upIt, upTriples);
		} catch (Exception e) {
			classLogger.error("Failed to read the statements that have {} as subject", Utility.cleanLogString(origName),
					e);
		} finally {
			if (upIt != null) {
				try {
					upIt.close();
				} catch (IOException e) {
					classLogger.error("Failed to close the query on the statements that have {} as subject",
							Utility.cleanLogString(origName), e);
				}
			}
		}

		// Read the statements that have the instance as object, such as the
		// relationships that end at it.
		List<Object[]> downTriples = new Vector<Object[]>();
		String downQuery = "SELECT DISTINCT ?s ?p ?o WHERE {" + "BIND(<" + origName + "> AS ?o)" + "{?s ?p ?o}" + "}";

		IRawSelectWrapper downIt = null;
		try {
			downIt = WrapperManager.getInstance().getRawWrapper(this.engine, downQuery);
			storeValues(downIt, downTriples);
		} catch (Exception e) {
			classLogger.error("Failed to read the statements that have {} as object", Utility.cleanLogString(origName),
					e);
		} finally {
			if (downIt != null) {
				try {
					downIt.close();
				} catch (IOException e) {
					classLogger.error("Failed to close the query on the statements that have {} as object",
							Utility.cleanLogString(origName), e);
				}
			}
		}

		// Remove the statements first. deleteTriples also turns date texts in these
		// lists into Date objects, and the lists are used again below.
		deleteTriples(upTriples);
		deleteTriples(downTriples);

		if (!deleteInstanceBoolean) {
			addUpTriples(upTriples, newName, newInstanceName);
			addDownTriples(downTriples, newName);
		}

		this.engine.commit();
	}

	/**
	 * Adds the statements of an instance again with a new subject. The label is
	 * replaced with the new name.
	 *
	 * @param triples the statements, each an array of subject, predicate, object
	 *                and a flag that is true when the object is a URI
	 * @param newUri  the new URI of the instance
	 * @param newName the new label of the instance
	 */
	protected void addUpTriples(List<Object[]> triples, String newUri, String newName) {
		int size = triples.size();
		for (int i = 0; i < size; i++) {
			Object[] data = triples.get(i);
			// we replace the subject with the new uri we are adding
			Object[] statement = new Object[4];
			statement[0] = newUri;
			statement[1] = data[1];
			statement[2] = data[2];
			statement[3] = data[3];

			// The engine only saves a date as a date when it gets a Date object. If the
			// object is not a text or does not parse as a date, it stays as it is.
			try {
				statement[2] = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.sss'Z'").parse((String) statement[2]);
			} catch (Exception e) {

			}

			// need to take into consideration if this is the label we add for each node
			if (statement[1].toString().equals(RDFS.LABEL.stringValue())) {
				statement[2] = newName;
				statement[3] = false;
			}

			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT, statement);

			// add audit log statement
			Calendar cal = Calendar.getInstance();
			String currTime = DATE_DF.format(cal.getTime());
			addAuditLog(ADD, statement[0].toString(), statement[1].toString(), statement[2].toString(), "", "",
					currTime);
		}
	}

	/**
	 * Adds the statements that point to an instance again with a new object.
	 *
	 * @param triples the statements, each an array of subject, predicate, object
	 *                and a flag that is true when the object is a URI
	 * @param newUri  the new URI of the instance
	 */
	protected void addDownTriples(List<Object[]> triples, String newUri) {
		int size = triples.size();
		for (int i = 0; i < size; i++) {
			Object[] data = triples.get(i);
			// we replace the object with the new uri we are adding
			Object[] statement = new Object[4];
			statement[0] = data[0];
			statement[1] = data[1];
			statement[2] = newUri;
			statement[3] = data[3];

			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT, statement);

			// add audit log statement
			Calendar cal = Calendar.getInstance();
			String currTime = DATE_DF.format(cal.getTime());
			// The flag is true for a relationship and false for a property. The audit log
			// has different columns for the two.
			if ((boolean) statement[3] == true) {
				addAuditLog(ADD, statement[0].toString(), statement[1].toString(), statement[2].toString(), "", "",
						currTime);
			} else {
				addAuditLog(ADD, statement[0].toString(), "", "", statement[1].toString(), statement[2].toString(),
						currTime);
			}
		}
	}

	/**
	 * Removes statements from the database. A date text in the object of a
	 * statement is replaced with a {@link Date} in the given array too.
	 *
	 * @param triples the statements, each an array of subject, predicate, object
	 *                and a flag that is true when the object is a URI
	 */
	protected void deleteTriples(List<Object[]> triples) {
		int size = triples.size();
		for (int i = 0; i < size; i++) {
			Object[] statement = triples.get(i);
			// The engine only finds a stored date when it gets a Date object. If the object
			// is not a text or does not parse as a date, it stays as it is.
			try {
				statement[2] = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.sss'Z'").parse((String) statement[2]);
			} catch (Exception e) {
				// ignore
			}
			this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT, statement);

			// add audit log statement
			Calendar cal = Calendar.getInstance();
			String currTime = DATE_DF.format(cal.getTime());
			// The flag is true for a relationship and false for a property. The audit log
			// has different columns for the two.
			if ((boolean) statement[3] == true) {
				addAuditLog(REMOVE, statement[0].toString(), statement[1].toString(), statement[2].toString(), "", "",
						currTime);
			} else {
				addAuditLog(REMOVE, statement[0].toString(), "", "", statement[1].toString(), statement[2].toString(),
						currTime);
			}
		}
	}

	/**
	 * Reads all rows of a query for subject, predicate and object, and adds each
	 * row to the list as an array of four values. The fourth value is false when
	 * the object is a plain value and true when it is a URI. The iterator is not
	 * closed.
	 *
	 * @param it        the rows of the query
	 * @param listToAdd the list that gets the statements
	 */
	protected void storeValues(IRawSelectWrapper it, List<Object[]> listToAdd) {
		while (it.hasNext()) {
			IHeadersDataRow datarow = it.next();
			// instance uri
			Object[] rawTriple = datarow.getRawValues();
			// only instance name
			Object[] cleanTriple = datarow.getValues();

			// we need to also consider
			// if the last thing is a literal
			// or if it is a uri
			Object[] adjustedTriple = new Object[4];
			for (int i = 0; i < 3; i++) {
				adjustedTriple[i] = rawTriple[i];
			}

			// if its a literal
			// use the clean value
			// checks the relationship to see if this a property or an RDF label
			// NOTE: There is a "/" after contains, because some concepts have the
			// relationship: contains, so need to make sure just properties are grabbed
			if (adjustedTriple[1].toString().startsWith("http://semoss.org/ontologies/Relation/Contains/")
					|| adjustedTriple[1].toString().equals(RDFS.LABEL.toString())) {
				adjustedTriple[2] = cleanTriple[2];
				adjustedTriple[3] = false;
			} else {
				adjustedTriple[3] = true;
			}

			listToAdd.add(adjustedTriple);
		}
	}

	/**
	 * Certifies an instance: raises its certification version by one, sets the date
	 * and the user of the certification, and commits. The first version is 1. The
	 * values that were there are removed, and the certification is also written to
	 * the audit log.
	 *
	 * @param conceptType  the name of the concept, which is added to the base URI
	 *                     of the engine
	 * @param instanceName the name of the instance, which is the last part of its
	 *                     URI
	 */
	@Override
	public void certifyInstance(String conceptType, String instanceName) {
		// All dates and log rows of this certification use this one time.
		Calendar cal = Calendar.getInstance();
		String currTime = null;

		String instanceUri = this.engine.getNodeBaseUri() + conceptType + "/" + instanceName;
		String versionPropUri = Constants.PROPERTY_URI + "CertificationVersion";
		String timePropUri = Constants.PROPERTY_URI + "CertificationDate";
		String userPropUri = Constants.PROPERTY_URI + "CertificationUsername";

		// 1) delete old values
		Double oldVersion = null;
		// A row is only found when the instance has all three properties.
		String getPrevValuesQuery = "select distinct ?i ?v ?t ?u where {BIND(<" + instanceUri + "> as ?i) " + "{?i <"
				+ versionPropUri + "> ?v}" + "{?i <" + timePropUri + "> ?t}" + "{?i <" + userPropUri + "> ?u}" + "}";

		IRawSelectWrapper wrapper = null;
		try {
			wrapper = WrapperManager.getInstance().getRawWrapper(this.engine, getPrevValuesQuery);
			while (wrapper.hasNext()) {
				IHeadersDataRow row = wrapper.next();
				Object[] uris = row.getRawValues();
				Object[] clean = row.getValues();

				// A statement is an array of subject, predicate, object and a flag that is
				// false for a plain value. The array is used again for the next property.
				Object[] statement = new Object[4];
				statement[0] = uris[0];
				statement[1] = versionPropUri;
				// for properties, always grab clean output
				// otherwise, you will get double quotes around stuff
				statement[2] = clean[1];
				statement[3] = false;
				this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT, statement);
				// audit
				currTime = DATE_DF.format(cal.getTime());
				addAuditLog(REMOVE, statement[0].toString(), "", "", statement[1].toString(), statement[2].toString(),
						currTime);

				// repeat for all the props
				statement[1] = timePropUri;
				// The engine only finds a stored date when it gets a Date object.
				if (clean[2] instanceof SemossDate) {
					statement[2] = ((SemossDate) clean[2]).getDate();
				} else {
					statement[2] = clean[2];
				}
				this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT, statement);
				// audit
				currTime = DATE_DF.format(cal.getTime());
				addAuditLog(REMOVE, statement[0].toString(), "", "", statement[1].toString(), statement[2].toString(),
						currTime);

				statement[1] = userPropUri;
				statement[2] = clean[3];
				this.engine.doAction(IDatabaseEngine.ACTION_TYPE.REMOVE_STATEMENT, statement);
				// audit
				currTime = DATE_DF.format(cal.getTime());
				addAuditLog(REMOVE, statement[0].toString(), "", "", statement[1].toString(), statement[2].toString(),
						currTime);

				// get the old version so we can update it
				oldVersion = Double.parseDouble(clean[1] + "");
			}
		} catch (Exception e) {
			classLogger.error("Failed to remove the saved version, time and user of instance {}",
					Utility.cleanLogString(instanceUri), e);
		} finally {
			if (wrapper != null) {
				try {
					wrapper.close();
				} catch (IOException e) {
					classLogger.error("Failed to close the query on the saved version of instance {}",
							Utility.cleanLogString(instanceUri), e);
				}
			}
		}

		// 2) add new values
		if (oldVersion == null) {
			oldVersion = 0.0;
		}
		Double newVersion = oldVersion + 1;

		Object[] statement = new Object[4];
		statement[0] = instanceUri;
		statement[1] = versionPropUri;
		statement[2] = newVersion;
		statement[3] = false;
		this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT, statement);
		// audit
		currTime = DATE_DF.format(cal.getTime());
		addAuditLog(ADD, instanceUri, "", "", versionPropUri, newVersion + "", currTime);

		// repeat for other props
		statement[1] = userPropUri;
		statement[2] = this.user;
		this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT, statement);
		// audit
		currTime = DATE_DF.format(cal.getTime());
		addAuditLog(ADD, instanceUri, "", "", userPropUri, this.user, currTime);

		statement[1] = timePropUri;
		statement[2] = cal.getTime();
		this.engine.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT, statement);
		// audit
		currTime = DATE_DF.format(cal.getTime());
		addAuditLog(ADD, instanceUri, "", "", timePropUri, currTime, currTime);

		// commit engine
		this.engine.commit();

		// add to certified log
		currTime = DATE_DF.format(cal.getTime());
		addAuditLog(ADMIN_SIGN_OFF, instanceUri, "", "", versionPropUri, newVersion + "", currTime);
		addAuditLog(ADMIN_SIGN_OFF, instanceUri, "", "", userPropUri, this.user, currTime);
		addAuditLog(ADMIN_SIGN_OFF, instanceUri, "", "", timePropUri, currTime, currTime);
	}
}
