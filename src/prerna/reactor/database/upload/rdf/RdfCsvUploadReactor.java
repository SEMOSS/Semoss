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
package prerna.reactor.database.upload.rdf;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.eclipse.rdf4j.model.vocabulary.RDF;

import prerna.algorithm.api.SemossDataType;
import prerna.auth.User;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDFDatabase;
import prerna.engine.impl.owl.WriteOWLEngine;
import prerna.engine.impl.rdf.RDFDefaultDatabaseTypeFactory;
import prerna.engine.impl.rdf.RdfUploadReactorUtility;
import prerna.poi.main.helper.CSVFileHelper;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.database.upload.AbstractDatabaseUploadFileReactor;
import prerna.util.Constants;
import prerna.util.UploadInputUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

/**
 * Loads a delimited file, such as a CSV file, into an RDF database as triples.
 * It creates a new database, or adds the rows to an existing one. The metamodel
 * says which columns are nodes, which columns are properties of a node, and how
 * the nodes are related.
 * <p>
 * The parameters are {@code database}, the name of the new database or the id
 * of the existing one, {@code filePath}, the file, {@code existing}, which is
 * true to add to an existing database, {@code delimiter}, {@code dataTypeMap},
 * {@code newHeaders}, {@code additionalDataTypes}, {@code metamodel},
 * {@code propFile}, a file with the metamodel that is used when
 * {@code metamodel} is missing, {@code startRow}, {@code endRow} and
 * {@code customBaseURI}, the base of the URIs for the loaded data.
 * <p>
 * Returns a map with the details of the database.
 */
public class RdfCsvUploadReactor extends AbstractDatabaseUploadFileReactor {

	/**
	 * The reader of the uploaded file, or null when the file is not opened yet.
	 */
	private CSVFileHelper helper;

	/**
	 * Creates the reactor and sets its parameters.
	 */
	public RdfCsvUploadReactor() {
		this.keysToGet = new String[] { UploadInputUtility.DATABASE, UploadInputUtility.FILE_PATH,
				UploadInputUtility.ADD_TO_EXISTING, UploadInputUtility.DELIMITER, UploadInputUtility.DATA_TYPE_MAP,
				UploadInputUtility.NEW_HEADERS, UploadInputUtility.ADDITIONAL_DATA_TYPES, UploadInputUtility.METAMODEL,
				UploadInputUtility.PROP_FILE, UploadInputUtility.START_ROW, UploadInputUtility.END_ROW,
				UploadInputUtility.CUSTOM_BASE_URI };
	}

	/**
	 * Describes the command, and gives the types and descriptions of some of its
	 * parameters.
	 */
	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Uploads a delimited file (CSV, TSV, etc.) to create a new RDF (triplestore) database or append to an existing one. "
						+ "Triples for nodes, properties, and relationships are generated from a user-defined metamodel.")
				.key("additionalDataTypes", key -> key.type(Map.class))
				.key("customBaseURI",
						"The base URI for the instance triples the upload writes, which a new database also keeps as its base URI; defaults to the server's SEMOSS URI.")
				.key("dataTypeMap", key -> key.type(Map.class))
				.key("existing", key -> key.type(Boolean.class).description(
						"Whether to add the file's data to an existing database (true) instead of creating a new one (false, the default)."))
				.key("metamodel", key -> key.type(Map.class)).key("newHeaders", key -> key.type(Map.class))
				.key("startRow", key -> key.type(Integer.class));
	}

	/**
	 * Creates the OWL file, the temporary settings file and an empty RDF database,
	 * and loads the rows of the file into it. The metadata is written to the OWL
	 * and to the database itself, and the metamodel is saved as a JSON file in the
	 * folder of the database.
	 */
	@Override
	public void generateNewDatabase(User user, String newDatabaseName, String filePath) throws Exception {
		final String delimiter = UploadInputUtility.getDelimiter(this.store);
		String baseUri = UploadInputUtility.getCustomBaseURI(this.store);

		int stepCounter = 1;
		logger.info("{}. Create metadata for database...", stepCounter);
		File owlFile = UploadUtilities.generateOwlFile(IEngine.CATALOG_TYPE.DATABASE, this.databaseId, newDatabaseName);
		logger.info("{}. Complete", stepCounter);
		stepCounter++;

		// need instance to write to smss
		this.database = RDFDefaultDatabaseTypeFactory.getDefaultRdfEngine();

		logger.info("{}. Create properties file for database...", stepCounter);
		this.tempSmss = UploadUtilities.createTemporaryRdfSmss(this.database, this.databaseId, newDatabaseName, owlFile,
				baseUri);
		UploadUtilities.addEngineToDIHelperToIgnoreEngineWatchers(this.databaseId, this.tempSmss.getAbsolutePath());
		logger.info("{}. Complete", stepCounter);
		stepCounter++;

		// get metamodel
		Map<String, Object> metamodelProps = UploadInputUtility.getMetamodelProps(this.store, this.insight);
		Map<String, String> dataTypesMap = (Map<String, String>) metamodelProps.get(Constants.DATA_TYPES);

		/*
		 * Load data into rdf database
		 */
		logger.info("{}. Create  database store...", stepCounter);
		this.database.setEngineId(this.databaseId);
		this.database.setEngineName(newDatabaseName);
		this.database.open(this.tempSmss.getAbsolutePath());
		// Declare the base types of the database: Concept is a class, and Relation is a
		// property
		String semossURI = Utility.getDIHelperProperty(Constants.SEMOSS_URI);
		String sub = semossURI + "/" + Constants.DEFAULT_NODE_CLASS;
		String typeOf = RDF.TYPE.stringValue();
		String obj = Constants.CLASS_URI;
		this.database.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT, new Object[] { sub, typeOf, obj, true });
		sub = semossURI + "/" + Constants.DEFAULT_RELATION_CLASS;
		obj = Constants.DEFAULT_PROPERTY_URI;
		this.database.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT, new Object[] { sub, typeOf, obj, true });
		logger.info("{}. Complete", stepCounter);
		stepCounter++;

		logger.info("{}. Start loading data..", stepCounter);
		// Hide the info messages while the rows are loaded
		Configurator.setLevel(logger.getName(), Level.WARN);
		this.helper = UploadUtilities.getHelper(filePath, delimiter, dataTypesMap,
				(Map<String, String>) metamodelProps.get(UploadInputUtility.NEW_HEADERS));

		try (WriteOWLEngine owlEngine = this.database.getOWLEngineFactory().getWriteOWL()) {
			// Keep the base URI in the OWL, so that a query can build the URIs of the
			// loaded data
			owlEngine.addCustomBaseURI(baseUri);
			// The result has three arrays that match by index: the headers, their types and
			// their additional types
			Object[] headerTypesArr = UploadUtilities.getHeadersAndTypes(this.helper, dataTypesMap,
					(Map<String, String>) metamodelProps.get(UploadInputUtility.ADDITIONAL_DATA_TYPES));
			String[] headers = (String[]) headerTypesArr[0];
			SemossDataType[] types = (SemossDataType[]) headerTypesArr[1];
			String[] additionalTypes = (String[]) headerTypesArr[2];
			processRelationships(this.database, owlEngine, this.helper, Arrays.asList(headers), types, metamodelProps);
			logger.info("{}. Complete", stepCounter);
			stepCounter++;

			logger.info("{}. Commit database metadata...", stepCounter);
			// Also store the concepts, relationships and properties of the OWL in the
			// database itself
			RdfUploadReactorUtility.loadMetadataIntoEngine((IRDFDatabase) this.database, owlEngine);
			// add the owl metadata
			UploadUtilities.insertOwlMetadataToGraphicalEngine(owlEngine,
					(Map<String, List<String>>) metamodelProps.get(Constants.NODE_PROP),
					UploadInputUtility.getCsvDescriptions(this.store),
					UploadInputUtility.getCsvLogicalNames(this.store));
			owlEngine.commit();
			owlEngine.export();
		}

		logger.info("Applying inferencing");
		((IRDFDatabase) this.database).infer();
		logger.info("Done with inferencing");
		((IRDFDatabase) this.database).exportDB();
		logger.info("{}. Complete", stepCounter);
		stepCounter++;

		/*
		 * Back to normal upload database stuff
		 */

		logger.info("{}. Save csv metamodel prop file", stepCounter);
		UploadUtilities.createPropFile(this.databaseId, newDatabaseName, filePath, metamodelProps);
		logger.info("{}. Complete", stepCounter);
	}

	/**
	 * Adds the rows of the file to the RDF database, and adds new concepts,
	 * relationships and properties to its OWL. The metamodel is saved as a JSON
	 * file in the folder of the database. An error is thrown when the database is
	 * not an RDF database.
	 */
	@Override
	public void addToExistingDatabase(String filePath) throws Exception {
		// get existing database
		int stepCounter = 1;
		if (!(this.database instanceof IRDFDatabase)) {
			throw new IllegalArgumentException("Invalid database type");
		}

		logger.info("{}. Get database upload input...", stepCounter);
		// Hide the info messages while the rows are loaded
		Configurator.setLevel(logger.getName(), Level.WARN);
		final String delimiter = UploadInputUtility.getDelimiter(this.store);
		Map<String, Object> metamodelProps = UploadInputUtility.getMetamodelProps(this.store, this.insight);
		Map<String, String> dataTypesMap = (Map<String, String>) metamodelProps.get(Constants.DATA_TYPES);

		logger.info("{}. Done", stepCounter);
		stepCounter++;

		logger.info("{}. Parsing file metadata...", stepCounter);
		this.helper = UploadUtilities.getHelper(filePath, delimiter, dataTypesMap,
				(Map<String, String>) metamodelProps.get(UploadInputUtility.NEW_HEADERS));
		// The result has three arrays that match by index: the headers, their types and
		// their additional types
		Object[] headerTypesArr = UploadUtilities.getHeadersAndTypes(this.helper, dataTypesMap,
				(Map<String, String>) metamodelProps.get(UploadInputUtility.ADDITIONAL_DATA_TYPES));
		String[] headers = (String[]) headerTypesArr[0];
		SemossDataType[] types = (SemossDataType[]) headerTypesArr[1];
		String[] additionalTypes = (String[]) headerTypesArr[2];
		logger.info("{}. Complete", stepCounter);
		stepCounter++;

		logger.info("{}. Start loading data..", stepCounter);

		try (WriteOWLEngine owlEngine = this.database.getOWLEngineFactory().getWriteOWL()) {
			processRelationships(this.database, owlEngine, this.helper, Arrays.asList(headers), types, metamodelProps);
			logger.info("{}. Complete", stepCounter);
			stepCounter++;

			logger.warn("{}. Committing database metadata....", stepCounter);
			// Also store the concepts, relationships and properties of the OWL in the
			// database itself
			RdfUploadReactorUtility.loadMetadataIntoEngine((IRDFDatabase) this.database, owlEngine);
			// add the owl metadata
			UploadUtilities.insertOwlMetadataToGraphicalEngine(owlEngine,
					(Map<String, List<String>>) metamodelProps.get(Constants.NODE_PROP),
					UploadInputUtility.getCsvDescriptions(this.store),
					UploadInputUtility.getCsvLogicalNames(this.store));
			owlEngine.commit();
			owlEngine.export();
		}

		logger.info("Applying inferencing");
		((IRDFDatabase) this.database).infer();
		logger.info("Done with inferencing");
		((IRDFDatabase) this.database).exportDB();
		logger.info("{}. Complete", stepCounter);
		stepCounter++;

		logger.info("{}. Save csv metamodel prop file	", stepCounter);
		UploadUtilities.createPropFile(this.databaseId, this.database.getEngineName(), filePath, metamodelProps);
		logger.info("{}. Complete", stepCounter);
	}

	/**
	 * Closes the reader of the file when the file was opened.
	 */
	@Override
	public void closeFileHelpers() {
		if (this.helper != null) {
			this.helper.clear();
		}
	}

	/**
	 * Turns the maps of the metamodel into lists of text, which
	 * {@link #processRelationships} splits again for each row. A part of the
	 * metamodel that is missing adds nothing.
	 *
	 * @param metamodel    the metamodel of the file
	 * @param nodePropList receives each property of a node, as
	 *                     {@code node%property}
	 * @param relationList receives each relationship, as
	 *                     {@code fromNode@relationship@toNode}
	 * @param relPropList  receives each property of a relationship, as
	 *                     {@code relationship%property}
	 */
	private void parseMetamodel(Map<String, Object> metamodel, List<String> nodePropList, List<String> relationList,
			List<String> relPropList) {
		// get node properties
		if (metamodel.get(Constants.NODE_PROP) != null) {
			Map<String, Object> nodeProps = (Map<String, Object>) metamodel.get(Constants.NODE_PROP);
			for (String concept : nodeProps.keySet()) {
				List<String> conceptProps = (List<String>) nodeProps.get(concept);
				for (String property : conceptProps) {
					String relation = concept + "%" + property;
					nodePropList.add(relation);
				}
			}
		}
		// get relationships
		if (metamodel.get(Constants.RELATION) != null) {
			List<Map<String, Object>> edgeList = (List<Map<String, Object>>) metamodel.get(Constants.RELATION);
			for (Map relMap : edgeList) {
				String subject = (String) relMap.get(Constants.FROM_TABLE);
				String object = (String) relMap.get(Constants.TO_TABLE);
				String predicate = (String) relMap.get(Constants.REL_NAME);
				String relation = subject + "@" + predicate + "@" + object;
				relationList.add(relation);
			}
		}
		// get relationship properties
		if (metamodel.get(Constants.RELATION_PROP) != null) {
			Map<String, Object> relPropMap = (Map<String, Object>) metamodel.get(Constants.RELATION_PROP);
			for (String relName : relPropMap.keySet()) {
				List<String> relProps = (List<String>) relPropMap.get(relName);
				for (String property : relProps) {
					String relation = relName + "%" + property;
					relPropList.add(relation);
				}
			}
		}
	}

	///////////////////////////////////////////////////////////////////
	////////////// Methods to insert data///////////////////////////////
	///////////////////////////////////////////////////////////////////
	/**
	 * Reads the rows of the file and writes the triples of their relationships and
	 * node properties to the database. New concepts, relationships and properties
	 * are added to the OWL. The number of the last row that was loaded is stored in
	 * the metamodel as its end row.
	 *
	 * @param database  the RDF database to load into
	 * @param owlEngine the write engine of the OWL of the database
	 * @param helper    the reader of the file, placed after the header row
	 * @param headers   the column names, in the order of the values in a row
	 * @param dataTypes the data type of each column, in the same order
	 * @param metamodel the metamodel of the file, with its start row and its
	 *                  optional end row
	 */
	private void processRelationships(IDatabaseEngine database, WriteOWLEngine owlEngine, CSVFileHelper helper,
			List<String> headers, SemossDataType[] dataTypes, Map<String, Object> metamodel) {
		// TODO user subjects
		// parse metamodel
		String customBaseURI = UploadInputUtility.getCustomBaseURI(this.store);
		List<String> nodePropList = new ArrayList<String>();
		List<String> relationList = new ArrayList<String>();
		List<String> relPropList = new ArrayList<String>();
		parseMetamodel(metamodel, nodePropList, relationList, relPropList);
		// skip rows
		int startRow = (int) metamodel.get(Constants.START_ROW);
		// start count at 1 just row 1 is the header
		int count = 1;
		// Skip the rows before the start row. The default start row is 2, which skips
		// nothing
		while (count < startRow - 1 && helper.getNextRow() != null) {
			count++;
		}
		String[] values = null;
		Integer endRow = (Integer) metamodel.get(Constants.END_ROW);
		if (endRow == null) {
			endRow = UploadInputUtility.END_ROW_INT;
		}

		List<Object[]> allInsertStatements = new ArrayList<>();

		// count is the number of the last row that was loaded, so the end row itself is
		// still loaded
		while ((values = helper.getNextRow()) != null && count < endRow) {
			// process all relationships in row
			for (int relIndex = 0; relIndex < relationList.size(); relIndex++) {
				String relation = relationList.get(relIndex);
				// A relationship is written as fromNode@relationship@toNode
				String[] strSplit = relation.split("@");
				// get the subject and object for triple (the two indexes)
				String sub = strSplit[0].trim();
				String subject = "";
				String predicate = strSplit[1].trim();
				String obj = strSplit[2].trim();
				String object = "";

				// see if subject node URI exists in prop file
				if (metamodel.containsKey(sub)) {
					String userSub = metamodel.get(sub).toString();
					subject = userSub.substring(userSub.lastIndexOf("/") + 1);
				}
				// if no user specified URI, use generic URI
				else {
					// A plus sign joins several columns into one node
					if (sub.contains("+")) {
						subject = processAutoConcat(sub);
					} else {
						subject = sub;
					}
				}
				// see if object node URI exists in prop file
				if (metamodel.containsKey(obj)) {
					String userObj = metamodel.get(obj).toString();
					object = userObj.substring(userObj.lastIndexOf("/") + 1);
				}
				// if no user specified URI, use generic URI
				else {
					if (obj.contains("+")) {
						object = processAutoConcat(obj);
					} else {
						object = obj;
					}
				}

				String subjectValue = createInstanceValue(sub, values, headers);
				String objectValue = createInstanceValue(obj, values, headers);
				// A relationship needs a value for both of its nodes
				if (subjectValue.isEmpty() || objectValue.isEmpty()) {
					continue;
				}

				// Collect the properties of this relationship. The text before the percent sign
				// has to be the whole relationship, as fromNode@relationship@toNode
				Hashtable<String, Object> propHash = new Hashtable<String, Object>();

				for (int relPropIndex = 0; relPropIndex < relPropList.size(); relPropIndex++) {
					String relProp = relPropList.get(relPropIndex);
					String[] relPropSplit = relProp.split("%");
					if (relPropSplit[0].equals(relation)) {
						// loop through all properties on the relationship
						for (int i = 1; i < relPropSplit.length; i++) {
							// add the necessary triples for the relationship
							// property
							String prop = relPropSplit[i];
							String property = "";
							// see if property node URI exists in prop file
							if (metamodel.containsKey(prop)) {
								String userProp = metamodel.get(prop).toString();
								property = userProp.substring(userProp.lastIndexOf("/") + 1);

								// property = rdfMap.get(prop);
							}
							// if no user specified URI, use generic URI
							else {
								if (prop.contains("+")) {
									property = processAutoConcat(prop);
								} else {
									property = prop;
								}
							}
							propHash.put(property, CSVFileHelper.createObject(prop, values, dataTypes, headers));
						}
					}
				}
				RdfUploadReactorUtility.createRelationship(owlEngine, customBaseURI, subject, object, subjectValue,
						objectValue, predicate, propHash, allInsertStatements);
			}

			// look through all node properties
			for (int relIndex = 0; relIndex < nodePropList.size(); relIndex++) {
				Hashtable<String, Object> nodePropHash = new Hashtable<String, Object>();
				String relation = nodePropList.get(relIndex);
				// A node property is written as node%property
				String[] strSplit = relation.split("%");
				// get the subject (the first index) and objects for triple
				String sub = strSplit[0].trim();
				String subject = "";
				// see if subject node URI exists in prop file
				if (metamodel.containsKey(sub)) {
					String userSub = metamodel.get(sub).toString();
					subject = userSub.substring(userSub.lastIndexOf("/") + 1);

					// subject = rdfMap.get(sub);
				}
				// if no user specified URI, use generic URI
				else {
					if (sub.contains("+")) {
						subject = processAutoConcat(sub);
					} else {
						subject = sub;
					}
				}
				String subjectValue = createInstanceValue(sub, values, headers);
				// loop through all properties on the node
				for (int i = 1; i < strSplit.length; i++) {
					String prop = strSplit[i].trim();
					String property = "";
					// see if property node URI exists in prop file
					if (metamodel.containsKey(prop)) {
						String userProp = metamodel.get(prop).toString();
						property = userProp.substring(userProp.lastIndexOf("/") + 1);

						// property = rdfMap.get(prop);
					}
					// if no user specified URI, use generic URI
					else {
						if (prop.contains("+")) {
							property = processAutoConcat(prop);
						} else {
							property = prop;
						}
					}
					Object propObj = CSVFileHelper.createObject(prop, values, dataTypes, headers);
					if (propObj == null || propObj.toString().isEmpty()) {
						continue;
					}
					nodePropHash.put(property, propObj);
				}
				RdfUploadReactorUtility.addNodeProperties(owlEngine, customBaseURI, subject, subjectValue, nodePropHash,
						allInsertStatements);
			}

			if (++count % 1000 == 0) {
				logger.info("Done processing {} number of rows", count);
			}

			// Write the triples in batches, so that they do not all stay in memory
			if (allInsertStatements.size() > 1000) {
				((IRDFDatabase) database).bulkInsert(allInsertStatements);
				logger.info("Bulk inserted {} triples into the database", allInsertStatements.size());
				allInsertStatements.clear();
			}
		}
		if (!allInsertStatements.isEmpty()) {
			((IRDFDatabase) database).bulkInsert(allInsertStatements);
			logger.info("Bulk inserted {} triples into the database", allInsertStatements.size());
			allInsertStatements.clear();
		}
		logger.info("Completed {} number of rows", count);
		// The metamodel is saved to a file after the load, with the last row as its end
		// row
		metamodel.put(Constants.END_ROW, count);
	}

	/**
	 * Gets the name of a node instance from a row. A node can join several columns,
	 * written as {@code First+Last}. Their values are then joined with a dash, and
	 * an empty value becomes the text null. The data type of the column does not
	 * matter, since a URI is always text.
	 *
	 * @param subject the column of the node, or several columns joined with a plus
	 *                sign
	 * @param values  the values of the row
	 * @param headers the column names, in the order of the values
	 * @return the cleaned name, or an empty text when the node is one column
	 *         without a value
	 */
	private String createInstanceValue(String subject, String[] values, List<String> headers) {
		String retString = "";
		// if node is a concatenation
		if (subject.contains("+")) {
			String elements[] = subject.split("\\+");
			for (int i = 0; i < elements.length; i++) {
				String subjectElement = elements[i];
				int colIndex = headers.indexOf(subjectElement);
				if (values[colIndex] != null && !values[colIndex].toString().trim().isEmpty()) {
					String value = values[colIndex] + "";
					value = Utility.cleanString(value, true);

					retString = retString + value + "-";
				} else {
					retString = retString + "null-";
				}
			}
			// a - will show up at the end of this and we need to get rid of
			// that
			if (!retString.equals("")) {
				retString = retString.substring(0, retString.length() - 1);
			}
		} else {
			// if the value is not empty, get the correct value to return
			int colIndex = headers.indexOf(subject);
			if (values[colIndex] != null && !values[colIndex].trim().isEmpty()) {
				retString = Utility.cleanString(values[colIndex], true);
			}
		}
		return retString;
	}

	/**
	 * Builds the name of a concept that joins several columns, such as
	 * {@code FirstLast} for {@code First+Last}.
	 *
	 * @param input the column names, joined with a plus sign
	 * @return the column names without the plus signs, cleaned for use in a URI
	 */
	private String processAutoConcat(String input) {
		String[] split = input.split("\\+");
		String output = "";
		for (int i = 0; i < split.length; i++) {
			output = output + split[i].trim();
		}
		return Utility.cleanString(output, true);
	}

}
