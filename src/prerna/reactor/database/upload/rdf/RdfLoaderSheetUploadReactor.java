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
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Hashtable;
import java.util.List;
import java.util.StringTokenizer;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.CellType;
import org.apache.poi.ss.usermodel.DateUtil;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.ss.usermodel.WorkbookFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;

import prerna.auth.User;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDFDatabase;
import prerna.engine.impl.owl.WriteOWLEngine;
import prerna.engine.impl.rdf.RDFDefaultDatabaseTypeFactory;
import prerna.engine.impl.rdf.RdfUploadReactorUtility;
import prerna.poi.main.helper.excel.ExcelParsing;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.database.upload.AbstractDatabaseUploadFileReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.UploadInputUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

/**
 * Loads an Excel file in the loader sheet format into an RDF database as
 * triples. It creates a new database, or adds the data to an existing one.
 * <p>
 * The sheet {@code Loader} lists the sheets to load, from its second row on,
 * with the name of the sheet in the first column and its type in the second
 * column. A sheet whose type contains {@code Matrix} is read by
 * {@link #loadMatrixSheet}, and any other sheet by {@link #loadSheet}. The
 * optional sheet {@code Subclass} lists pairs of parent and child concepts.
 * <p>
 * The parameters are {@code database}, the name of the new database or the id
 * of the existing one, {@code filePath}, the Excel file, {@code existing},
 * which is true to add to an existing database, and {@code customBaseURI}, the
 * base of the URIs for the data of a new database.
 * <p>
 * Returns a map with the details of the database.
 */
public class RdfLoaderSheetUploadReactor extends AbstractDatabaseUploadFileReactor {

	/**
	 * Creates the reactor and sets its parameters.
	 */
	public RdfLoaderSheetUploadReactor() {
		this.keysToGet = new String[] { UploadInputUtility.DATABASE, UploadInputUtility.FILE_PATH,
				UploadInputUtility.ADD_TO_EXISTING, UploadInputUtility.CUSTOM_BASE_URI };
	}

	/**
	 * Describes the command, and gives the types and descriptions of some of its
	 * parameters.
	 */
	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Uploads an Excel file that follows the SEMOSS loader-sheet format to create an RDF (triplestore) database. "
						+ "Supports node, relationship, matrix, and subclass sheets, generating the corresponding triples.")
				.key("customBaseURI",
						"The base URI for the triples of a new database, which the database also keeps as its base URI; defaults to the server's SEMOSS URI. When adding to an existing database, the database's own base URI is used.")
				.key("existing", key -> key.type(Boolean.class).description(
						"Whether to add the file's data to an existing database (true) instead of creating a new one (false, the default)."));
	}

	/**
	 * Creates the OWL file, the temporary settings file and an empty RDF database,
	 * and loads the sheets of the Excel file into it. The metadata is written to
	 * the OWL and to the database itself. An error is thrown when the file is not
	 * an Excel file.
	 */
	@Override
	public void generateNewDatabase(User user, String newDatabaseName, String filePath) throws Exception {
		if (!ExcelParsing.isExcelFile(filePath)) {
			NounMetadata error = new NounMetadata("Invalid file. Must be .xlsx, .xlsm or .xls",
					PixelDataType.CONST_STRING, PixelOperationType.ERROR);
			SemossPixelException e = new SemossPixelException(error);
			e.setContinueThreadOfExecution(false);
			throw e;
		}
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

		logger.info("{}. Create database store...", stepCounter);
		this.database.setEngineId(this.databaseId);
		this.database.setEngineName(newDatabaseName);
		this.database.open(this.tempSmss.getAbsolutePath());
		// Declare the base types of the database: Concept is a class, and Relation is a
		// property
		String semossURI = Utility.getDIHelperProperty(Constants.SEMOSS_URI);
		String sub = semossURI + "/" + Constants.DEFAULT_NODE_CLASS;
		String typeOf = RDF.TYPE.stringValue();
		String obj = Constants.CLASS_URI;
		((IRDFDatabase) this.database).addStatement(new Object[] { sub, typeOf, obj, true });
		sub = semossURI + "/" + Constants.DEFAULT_RELATION_CLASS;
		obj = Constants.DEFAULT_PROPERTY_URI;
		((IRDFDatabase) this.database).addStatement(new Object[] { sub, typeOf, obj, true });
		logger.info("{}. Complete", stepCounter);
		stepCounter++;

		/*
		 * Load Data
		 */
		logger.info("{}. Parsing file metadata...", stepCounter);

		WriteOWLEngine owlEngine = this.database.getOWLEngineFactory().getWriteOWL();
		// Keep the base URI in the OWL, so that a query can build the URIs of the
		// loaded data
		owlEngine.addCustomBaseURI(baseUri);
		importFile(this.database, owlEngine, filePath, baseUri);
		// Also store the concepts, relationships and properties of the OWL in the
		// database itself
		RdfUploadReactorUtility.loadMetadataIntoEngine((IRDFDatabase) this.database, owlEngine);
		owlEngine.commit();
		owlEngine.export();
		owlEngine.close();

		logger.info("Applying inferencing");
		((IRDFDatabase) this.database).infer();
		logger.info("Done with inferencing");
		((IRDFDatabase) this.database).exportDB();
	}

	/**
	 * Loads the sheets of the Excel file into the RDF database, and adds new
	 * concepts, relationships and properties to its OWL. An error is thrown when
	 * the file is not an Excel file or the database is not an RDF database.
	 */
	@Override
	public void addToExistingDatabase(String filePath) throws Exception {
		if (!ExcelParsing.isExcelFile(filePath)) {
			NounMetadata error = new NounMetadata("Invalid file. Must be .xlsx, .xlsm or .xls",
					PixelDataType.CONST_STRING, PixelOperationType.ERROR);
			SemossPixelException e = new SemossPixelException(error);
			e.setContinueThreadOfExecution(false);
			throw e;
		}
		int stepCounter = 1;
		if (!(this.database instanceof IRDFDatabase)) {
			throw new IllegalArgumentException("Invalid database type");
		}

		// Hide the info messages while the sheets are loaded
		Configurator.setLevel(logger.getName(), Level.ERROR);
		WriteOWLEngine owlEngine = this.database.getOWLEngineFactory().getWriteOWL();
		importFile(this.database, owlEngine, filePath, this.database.getNodeBaseUri());
		// Also store the concepts, relationships and properties of the OWL in the
		// database itself
		RdfUploadReactorUtility.loadMetadataIntoEngine((IRDFDatabase) this.database, owlEngine);
		owlEngine.commit();
		owlEngine.export();
		owlEngine.close();

		logger.info("Applying inferencing");
		((IRDFDatabase) this.database).infer();
		logger.info("Done with inferencing");
		((IRDFDatabase) this.database).exportDB();
		logger.info("{}. Complete", stepCounter);
	}

	/**
	 * Does nothing, because {@link #importFile} closes the Excel file itself.
	 */
	@Override
	public void closeFileHelpers() {

	}

	/**
	 * Reads the Excel file and loads each sheet that is listed in its
	 * {@code Loader} sheet. The {@code Subclass} sheet is loaded first when the
	 * file has one. The file is closed at the end.
	 *
	 * @param database  the RDF database to load into
	 * @param owlEngine the write engine of the OWL of the database
	 * @param fileName  the absolute path of the Excel file
	 * @param baseUri   the base of the URIs for the loaded data
	 * @throws FileNotFoundException if the file does not exist
	 * @throws IOException           if the file cannot be read, has no
	 *                               {@code Loader} sheet, or has a sheet that
	 *                               cannot be loaded
	 */
	public void importFile(IDatabaseEngine database, WriteOWLEngine owlEngine, String fileName, String baseUri)
			throws FileNotFoundException, IOException {
		try (FileInputStream poiReader = new FileInputStream(fileName);
				Workbook workbook = WorkbookFactory.create(poiReader);) {
			// load the Loader tab to determine which sheets to load
			Sheet lSheet = workbook.getSheet("Loader");
			if (lSheet == null) {
				throw new IOException("Could not find Loader Sheet in Excel file " + fileName);
			}
			// check if user is loading subclassing relationships
			Sheet subclassSheet = workbook.getSheet("Subclass");
			if (subclassSheet != null) {
				createSubClassing(database, owlEngine, subclassSheet);
			}
			// determine number of sheets to load
			int lastRow = lSheet.getLastRowNum();
			// first sheet name in second row
			for (int rIndex = 1; rIndex <= lastRow; rIndex++) {
				Row row = lSheet.getRow(rIndex);
				// check to make sure cell is not null
				if (row != null) {
					Cell sheetNameCell = row.getCell(0);
					Cell sheetTypeCell = row.getCell(1);
					if (sheetNameCell != null) {
						// get the name of the sheet
						String sheetToLoad = sheetNameCell.getStringCellValue().trim();
						// determine the type of load
						String loadTypeName = "";
						if (sheetTypeCell != null) {
							loadTypeName = sheetTypeCell.getStringCellValue();
						}
						if (!sheetToLoad.isEmpty()) {
							this.logger.debug("Cell Content is {}", sheetToLoad);
							// A matrix sheet has a subject in each row and an object in each column
							if (loadTypeName.contains("Matrix")) {
								loadMatrixSheet(database, owlEngine, sheetToLoad, workbook, baseUri);
							} else {
								loadSheet(database, owlEngine, sheetToLoad, workbook, baseUri);
							}
						}
					}
				}
			}
		} catch (FileNotFoundException e) {
			// The user gets a message with the path of the file, and the log has the cause
			logger.error("Could not find Excel file at path '{}'", fileName, e);
			throw new FileNotFoundException("Could not find Excel file located at " + fileName);
		} catch (IOException e) {
			logger.error("Error reading Excel file at path '{}'", fileName, e);
			throw new IOException("Could not read Excel file located at " + fileName);
		} catch (Exception e) {
			logger.error("Invalid or unreadable Excel file at path '{}'", fileName, e);
			throw new IOException("File: " + fileName + " is not a valid Microsoft Excel (.xlsx, .xlsm) file");
		}
	}

	/**
	 * Loads the pairs of parent and child concepts from the {@code Subclass} sheet.
	 * The first row has the headers Parent and Child, in this order, and each row
	 * below it has the names of two concepts. Both concepts are added to the OWL,
	 * and the triple that makes the child a subclass of the parent is added to the
	 * database.
	 *
	 * @param database      the RDF database to load into
	 * @param owlEngine     the write engine of the OWL of the database
	 * @param subclassSheet the sheet with the pairs
	 * @throws IOException if a header is not the expected one
	 */
	private void createSubClassing(IDatabaseEngine database, WriteOWLEngine owlEngine, Sheet subclassSheet)
			throws IOException {
		// URI for subclass
		String pred = Constants.SUBCLASS_URI;
		// check parent and child nodes in correct position
		Row row = subclassSheet.getRow(0);
		String parentNode = row.getCell(0).toString().trim().toLowerCase();
		String childNode = row.getCell(1).toString().trim().toLowerCase();
		// check to make sure parent column is in the correct column
		if (!parentNode.equalsIgnoreCase("parent")) {
			throw new IOException("Error with Subclass Sheet.\nError in parent node column.");
		}
		// check to make sure child column is in the correct column
		if (!childNode.equalsIgnoreCase("child")) {
			throw new IOException("Error with Subclass Sheet.\nError in child node column.");
		}
		// loop through and create all the triples for subclassing
		int lastRow = subclassSheet.getLastRowNum();
		for (int i = 1; i <= lastRow; i++) {
			row = subclassSheet.getRow(i);

			String parentURI = owlEngine.addConcept(Utility.cleanString(row.getCell(0).toString(), true), "STRING");
			String childURI = owlEngine.addConcept(Utility.cleanString(row.getCell(1).toString(), true), "STRING");
			// add triples to database
			database.doAction(IDatabaseEngine.ACTION_TYPE.ADD_STATEMENT,
					new Object[] { childURI, pred, parentURI, true });
			// The OWL gets the pair in childNode and parentNode, which hold the headers of
			// the sheet
			owlEngine.addSubclass(childNode, parentNode);
		}
		database.commit();
		owlEngine.commit();
	}

	/**
	 * Loads a sheet that has a node or a relationship in each row.
	 * <p>
	 * The header row has the type of the sheet, then the type of the subject node.
	 * In a sheet of the type {@code Relation} the type of the object node comes
	 * next. The names of the properties follow. The name of the relationship is in
	 * the first cell of the second row. A row without a subject is skipped, and so
	 * is a row of a relationship whose object cell is blank.
	 *
	 * @param database    the RDF database to load into
	 * @param owlEngine   the write engine of the OWL of the database
	 * @param sheetToLoad the name of the sheet
	 * @param workbook    the workbook with the sheet
	 * @param baseUri     the base of the URIs for the loaded data
	 * @throws IOException if the sheet does not exist, or a relationship sheet does
	 *                     not name its relationship
	 */
	public void loadSheet(IDatabaseEngine database, WriteOWLEngine owlEngine, String sheetToLoad, Workbook workbook,
			String baseUri) throws IOException {
		Sheet lSheet = workbook.getSheet(sheetToLoad);
		if (lSheet == null) {
			throw new IOException("Could not find sheet " + sheetToLoad + " in workbook.");
		}
		logger.info("Loading Sheet: {}", sheetToLoad);
		int lastRow = lSheet.getLastRowNum() + 1;

		// Get the first row to get column names
		Row row = lSheet.getRow(0);

		// initialize variables
		String objectNode = "";
		String relName = "";
		List<String> propNames = new ArrayList<>();

		// determine if relationship or property sheet
		String sheetType = row.getCell(0).getStringCellValue();
		String subjectNode = row.getCell(1).getStringCellValue();
		int currentColumn = 0;
		if (sheetType.equalsIgnoreCase("Relation")) {
			objectNode = row.getCell(2).getStringCellValue();
			currentColumn++;
		}

		// Collect the names of the properties. The first entry is the type of the last
		// node, which comes right before the properties
		int lastColumn = 0;
		for (int colIndex = currentColumn + 1; colIndex < row.getLastCellNum(); colIndex++) {
			// add property name to vector
			if (row.getCell(colIndex) != null) {
				propNames.add(row.getCell(colIndex).getStringCellValue());
				lastColumn = colIndex;
			}
		}
		logger.info("{} has number of columns: {}", sheetToLoad, (lastColumn + 1));

		List<Object[]> allInsertStatements = new ArrayList<>();

		// processing starts
		logger.info("{} has number of rows: {}", sheetToLoad, lastRow);
		for (int rowIndex = 1; rowIndex < lastRow; rowIndex++) {
			Row nextRow = lSheet.getRow(rowIndex);

			if (nextRow == null) {
				continue;
			}

			// get the name of the relationship
			if (rowIndex == 1) {
				Cell relCell = nextRow.getCell(0);
				if (relCell != null && !relCell.getStringCellValue().isEmpty()) {
					relName = nextRow.getCell(0).getStringCellValue();
				} else {
					if (sheetType.equalsIgnoreCase("Relation")) {
						throw new IOException("Need to define the relationship on sheet " + sheetToLoad);
					}
					relName = "Ignore";
				}
			}

			// set the name of the subject instance node to be a string
			if (nextRow.getCell(1) != null && nextRow.getCell(1).getCellType() != CellType.BLANK) {
				nextRow.getCell(1).setCellType(CellType.STRING);
			}

			// to prevent errors when java thinks there is a row of data when
			// the row is empty
			Cell instanceSubjectNodeCell = nextRow.getCell(1);
			String instanceSubjectNode = "";
			if (instanceSubjectNodeCell != null && instanceSubjectNodeCell.getCellType() != CellType.BLANK
					&& !instanceSubjectNodeCell.toString().isEmpty()) {
				instanceSubjectNode = nextRow.getCell(1).getStringCellValue();
			} else {
				continue;
			}

			// get the name of the object instance node if relationship
			String instanceObjectNode = "";
			// startCol is the last column with a node, and offset turns a column number
			// into an index of propNames
			int startCol = 1;
			int offset = 1;
			if (sheetType.equalsIgnoreCase("Relation")) {
				if (nextRow.getCell(2) != null) {
					// make it a string so i can easily parse it
					nextRow.getCell(2).setCellType(CellType.STRING);
					Cell instanceObjectNodeCell = nextRow.getCell(2);
					// if empty, ignore
					if (ExcelParsing.isEmptyCell(instanceObjectNodeCell)) {
						continue;
					}
					instanceObjectNode = nextRow.getCell(2).getStringCellValue();
				}
				startCol++;
				offset++;
			}

			Hashtable<String, Object> propHash = new Hashtable<String, Object>();
			// process properties
			for (int colIndex = (startCol + 1); colIndex < nextRow.getLastCellNum(); colIndex++) {
				if (propNames.size() <= (colIndex - offset)) {
					continue;
				}
				String propName = propNames.get(colIndex - offset).toString();
				// ignore bad data
				if (ExcelParsing.isEmptyCell(nextRow.getCell(colIndex))) {
					continue;
				}

				Object propValue = ExcelParsing.getCell(nextRow.getCell(colIndex));
				if (propValue == null || propValue.toString().trim().isEmpty()) {
					continue;
				}
				propHash.put(propName, propValue);
			}

			if (sheetType.equalsIgnoreCase("Relation")) {
				if (rowIndex % 100 == 0) {
					logger.info("Processing Relationship Sheet: {}, row = {}", sheetToLoad, rowIndex);
				}
				RdfUploadReactorUtility.createRelationship(owlEngine, baseUri, subjectNode, objectNode,
						instanceSubjectNode, instanceObjectNode, relName, propHash, allInsertStatements);
			} else {
				if (rowIndex % 100 == 0) {
					logger.info("Processing Node Sheet: {}, row = {}", sheetToLoad, rowIndex);
				}
				RdfUploadReactorUtility.addNodeProperties(owlEngine, baseUri, subjectNode, instanceSubjectNode,
						propHash, allInsertStatements);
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
		logger.info("Done processing: {}. Total rows processed = {}", sheetToLoad, lastRow);
	}

	/**
	 * Loads a sheet in matrix format, which has a subject in each row and an object
	 * in each column. A filled cell relates the subject of its row to the object of
	 * its column.
	 * <p>
	 * The first cell of the header row has the type of the sheet, where
	 * {@code Relation} stands for relationships and any other text for nodes. The
	 * second cell describes the content, as {@code Subject_relationship_Object}, or
	 * as {@code Subject} for nodes. An at sign and the name of a property can
	 * follow, and the cells then hold the values of that property. The names of the
	 * objects start in the third column of the header row, and the name of a
	 * subject is in the second column of its row.
	 *
	 * @param database    the RDF database to load into
	 * @param owlEngine   the write engine of the OWL of the database
	 * @param sheetToLoad the name of the sheet
	 * @param workbook    the workbook with the sheet
	 * @param baseUri     the base of the URIs for the loaded data
	 */
	public void loadMatrixSheet(IDatabaseEngine database, WriteOWLEngine owlEngine, String sheetToLoad,
			Workbook workbook, String baseUri) {
		Sheet lSheet = workbook.getSheet(sheetToLoad);
		logger.info("Loading Sheet: {}", sheetToLoad);
		int lastRow = lSheet.getLastRowNum();
		logger.info("Number of Rows: {}", lastRow);

		// Get the first row to get column names
		Row row = lSheet.getRow(0);
		// initialize variables
		String objectNodeType = "";
		String relName = "";
		boolean propExists = false;

		String sheetType = row.getCell(0).getStringCellValue();
		// Get the string that contains the subject node type, object node type, and
		// properties
		String nodeMap = row.getCell(1).getStringCellValue();

		// The text after the at sign is the name of the property
		String propertyName = "";
		StringTokenizer tokenProperties = new StringTokenizer(nodeMap, "@");
		String triple = tokenProperties.nextToken();
		if (tokenProperties.hasMoreTokens()) {
			propertyName = tokenProperties.nextToken();
			propExists = true;
		}

		// The text before the at sign holds the node types and the relationship, with
		// underscores between them
		StringTokenizer tokenTriple = new StringTokenizer(triple, "_");
		String subjectNodeType = tokenTriple.nextToken();
		if (sheetType.equalsIgnoreCase("Relation")) {
			relName = tokenTriple.nextToken();
			objectNodeType = tokenTriple.nextToken();
		}

		// determine object instance names for the relationship
		ArrayList<String> objectInstanceArray = new ArrayList<String>();
		int lastColumn = 0;
		for (int colIndex = 2; colIndex < row.getLastCellNum(); colIndex++) {
			objectInstanceArray.add(row.getCell(colIndex).getStringCellValue());
			lastColumn = colIndex;
		}
		// The rows are read up to the column before the last header, to account for a
		// shift of the data in the sheet
		lastColumn--;
		logger.info("Number of Columns: {}", lastColumn);

		List<Object[]> allInsertStatements = new ArrayList<>();

		// process all rows (contains subject instances) in the matrix
		for (int rowIndex = 1; rowIndex <= lastRow; rowIndex++) {
			// Whether a filled cell was found. All the cells of a row share this flag
			boolean mapExists = false;
			Row nextRow = lSheet.getRow(rowIndex);
			// get the name subject instance
			String instanceSubjectName = nextRow.getCell(1).getStringCellValue();
			// see what relationships are mapped between subject instances
			// and object instances
			for (int colIndex = 2; colIndex <= lastColumn; colIndex++) {
				String instanceObjectName = objectInstanceArray.get(colIndex - 2);
				Hashtable<String, Object> propHash = new Hashtable<String, Object>();
				// store value in cell between instance subject and object
				// in current iteration of loop
				Cell matrixContent = nextRow.getCell(colIndex);
				// if any value in cell, there should be a mapping
				if (matrixContent != null) {
					if (propExists) {
						if (matrixContent.getCellType() == CellType.NUMERIC) {
							if (DateUtil.isCellDateFormatted(matrixContent)) {
								propHash.put(propertyName, matrixContent.getDateCellValue());
								mapExists = true;
							} else {
								propHash.put(propertyName, Double.valueOf(matrixContent.getNumericCellValue()));
								mapExists = true;
							}
						} else {
							// if not numeric, assume it is a string and
							// check to make sure it is not empty
							if (!matrixContent.getStringCellValue().isEmpty()) {
								propHash.put(propertyName, matrixContent.getStringCellValue());
								mapExists = true;
							}
						}
					} else {
						mapExists = true;
					}
				}

				if (sheetType.equalsIgnoreCase("Relation") && mapExists) {
					if (rowIndex % 100 == 0) {
						logger.info("Processing{} Row {} Column {}", sheetToLoad, rowIndex, colIndex);
					}
					RdfUploadReactorUtility.createRelationship(owlEngine, baseUri, subjectNodeType, objectNodeType,
							instanceSubjectName, instanceObjectName, relName, propHash, allInsertStatements);
				} else {
					// Without a relationship only the subject node is added, with its property when
					// the cell has one
					if (rowIndex % 100 == 0) {
						logger.info("Processing{} Row {} Column {}", sheetToLoad, rowIndex, colIndex);
					}
					RdfUploadReactorUtility.addNodeProperties(owlEngine, baseUri, subjectNodeType, instanceSubjectName,
							propHash, allInsertStatements);
				}
				// Write the triples in batches, so that they do not all stay in memory
				if (allInsertStatements.size() > 1000) {
					((IRDFDatabase) database).bulkInsert(allInsertStatements);
					logger.info("Bulk inserted {} triples into the database", allInsertStatements.size());
					allInsertStatements.clear();
				}
			}
		}
		if (!allInsertStatements.isEmpty()) {
			((IRDFDatabase) database).bulkInsert(allInsertStatements);
			logger.info("Bulk inserted {} triples into the database", allInsertStatements.size());
			allInsertStatements.clear();
		}
		logger.info("Done processing: {}. Total rows processed = {}", sheetToLoad, lastRow);
	}

}
