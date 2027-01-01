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

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.Vector;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.query.Binding;
import org.eclipse.rdf4j.query.BooleanQuery;
import org.eclipse.rdf4j.query.GraphQuery;
import org.eclipse.rdf4j.query.GraphQueryResult;
import org.eclipse.rdf4j.query.MalformedQueryException;
import org.eclipse.rdf4j.query.Query;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.TupleQuery;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.query.Update;
import org.eclipse.rdf4j.query.UpdateExecutionException;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.RDFParseException;
import org.eclipse.rdf4j.rio.rdfxml.RDFXMLWriter;
import org.eclipse.rdf4j.sail.memory.MemoryStore;

import prerna.engine.api.IConstructWrapper;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDFDatabase;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.api.ISelectWrapper;
import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.SmssUtilities;
import prerna.rdf.engine.wrappers.RDF4JConstructWrapper;
import prerna.rdf.engine.wrappers.RDF4JSelectCheater;
import prerna.rdf.engine.wrappers.RDF4JSelectWrapper;
import prerna.rdf.engine.wrappers.RawRDF4JSelectWrapper;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Reads an RDF file into memory with RDF4J and runs SPARQL, the query language
 * of RDF, on it. The OWL file that describes the tables and columns of a
 * database is also held in an engine of this class.
 * <p>
 * The file holds statements, also called triples. Each one is a subject, a
 * predicate and an object, such as "Avatar", "directed by" and "James Cameron".
 * The engine also holds inferred statements. Nobody added those, but they
 * follow from the RDF Schema rules: when Movie is a subclass of Title,
 * everything of type Movie is also of type Title. Queries read both kinds.
 * <p>
 * A change is made in memory only. {@link #exportDB()} writes the statements
 * back to the file.
 */
public class RDFFileRDF4JEngine extends AbstractDatabaseEngine implements IRDFDatabase {

	private static final Logger classLogger = LogManager.getLogger(RDFFileRDF4JEngine.class);

	/** The one connection that every query and change goes through. */
	private RepositoryConnection rc = null;
	/** Builds the URIs and literals that a statement is made of. */
	private ValueFactory vf = null;

	/**
	 * The name of the format that the file is written in, see {@link #loadFile()}.
	 */
	private String rdfFileType = "RDF/XML";
	/** The URI that the relative URIs in the file start from. */
	private String baseURI = "http://semoss.org/ontologies";
	private String filePath = null;
	private boolean connected = false;

	/**
	 * Creates an empty store in memory and reads the RDF file into it. The settings
	 * can name the file, its type and its base URI. A file that does not exist is
	 * logged, and the engine opens without statements.
	 */
	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);
		// the memory store holds the added statements, and the inferencer around it
		// adds the ones that follow from the RDF Schema rules
		Repository myRepository = new SailRepository(new LiteralTolerantRDFSInferencer(new MemoryStore()));
		myRepository.init();

		// setFilePath can also name the file, so an engine without settings is valid
		if (this.smssProp != null && !this.smssProp.isEmpty()) {
			// a full path comes first, and a file name is looked up in the engine folder
			if (this.smssProp.containsKey(Constants.RDF_FILE_PATH)) {
				this.filePath = this.smssProp.getProperty(Constants.RDF_FILE_PATH);
			} else {
				File f = SmssUtilities.getRdfFile(this.smssProp);
				if (f != null) {
					this.filePath = f.getAbsolutePath();
				}
			}

			if (this.smssProp.containsKey(Constants.RDF_FILE_TYPE)) {
				this.rdfFileType = this.smssProp.getProperty(Constants.RDF_FILE_TYPE);
			}

			if (this.smssProp.containsKey(Constants.RDF_FILE_BASE_URI)) {
				this.baseURI = this.smssProp.getProperty(Constants.RDF_FILE_BASE_URI);
			}
		}

		rc = myRepository.getConnection();
		vf = rc.getValueFactory();

		loadFile();
		this.connected = true;
	}

	/**
	 * Reads the RDF file at the file path into the store. Nothing is read when no
	 * path is set, and a path that is not a file is only logged.
	 *
	 * @throws IOException         if the file cannot be read, or its type is not
	 *                             one that this engine knows
	 * @throws RDFParseException   if the content of the file does not match its
	 *                             type
	 * @throws RepositoryException if the statements cannot be added to the store
	 */
	private void loadFile() throws IOException, RDFParseException, RepositoryException {
		if (this.filePath != null) {
			File file = new File(Utility.normalizePath(filePath));
			if (!(file.exists() && file.isFile())) {
				classLogger.warn("Calling open for RDFFileRDF4JEngine with file path set but file does not exist");
			} else {
				// the file type picks the parser that reads the file
				if (rdfFileType.equalsIgnoreCase("RDF/XML"))
					rc.add(file, baseURI, RDFFormat.RDFXML);
				else if (rdfFileType.equalsIgnoreCase("TURTLE"))
					rc.add(file, baseURI, RDFFormat.TURTLE);
				else if (rdfFileType.equalsIgnoreCase("BINARY"))
					rc.add(file, baseURI, RDFFormat.BINARY);
				else if (rdfFileType.equalsIgnoreCase("N3"))
					rc.add(file, baseURI, RDFFormat.N3);
				else if (rdfFileType.equalsIgnoreCase("NTRIPLES"))
					rc.add(file, baseURI, RDFFormat.NTRIPLES);
				else if (rdfFileType.equalsIgnoreCase("TRIG"))
					rc.add(file, baseURI, RDFFormat.TRIG);
				else if (rdfFileType.equalsIgnoreCase("TRIX"))
					rc.add(file, baseURI, RDFFormat.TRIX);
				else
					throw new IOException("Unable to load RDF file type = " + rdfFileType);
			}
		}
	}

	/**
	 * Closes the connection, after the OWL database of the engine. Changes that
	 * were not exported are lost. A connection that fails to close is logged and
	 * not thrown.
	 */
	@Override
	public void close() throws IOException {
		super.close();
		try {
			if (rc != null) {
				rc.close();
			}
			connected = false;
		} catch (Exception e) {
			classLogger.error("Failed to close RDF engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		}
	}

	/**
	 * Closes the engine and opens it again with the same settings, which reads the
	 * file again. Changes in memory that were not exported are lost.
	 *
	 * @throws Exception if the engine cannot be closed or opened
	 */
	public void reloadFile() throws Exception {
		close();
		open(this.smssProp);
	}

	/**
	 * Returns true, so that callers close the engine before they copy or export its
	 * files.
	 */
	@Override
	public boolean holdsFileLocks() {
		return true;
	}

	/**
	 * Runs a SPARQL query on the added and the inferred statements. The type of the
	 * result depends on the kind of query: a {@link TupleQueryResult} for SELECT, a
	 * {@link GraphQueryResult} for CONSTRUCT or DESCRIBE, and a Boolean for ASK.
	 * The caller closes a query result once it is read.
	 *
	 * @param query the SPARQL query
	 * @return the result, or null when the query fails, which is logged
	 */
	@Override
	public Object execQuery(String query) {

		try {
			Query fullQuery = rc.prepareQuery(QueryLanguage.SPARQL, query);
			classLogger.debug("Running SPARQL query {}", Utility.cleanLogString(query));
			fullQuery.setIncludeInferred(true /* includeInferred */);
			// the text of the query decides which of the three kinds it is
			if (fullQuery instanceof TupleQuery) {
				TupleQueryResult sparqlResults = ((TupleQuery) fullQuery).evaluate();
				return sparqlResults;
			} else if (fullQuery instanceof GraphQuery) {
				GraphQueryResult res = ((GraphQuery) fullQuery).evaluate();
				return res;
			} else if (fullQuery instanceof BooleanQuery) {
				Boolean bool = ((BooleanQuery) fullQuery).evaluate();
				return bool;
			}
		} catch (RepositoryException | MalformedQueryException | QueryEvaluationException e) {
			classLogger.error("Failed to run SPARQL query {} on engine {}", Utility.cleanLogString(query),
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		}
		return null;
	}

	/**
	 * Returns {@code RDF4J}.
	 */
	@Override
	public DATABASE_TYPE getDatabaseType() {
		return IDatabaseEngine.DATABASE_TYPE.RDF4J;
	}

	/**
	 * Creates the wrapper that reads the rows of a SELECT query from RDF4J.
	 */
	@Override
	public IRawSelectWrapper createRawSelectWrapper() {
		return new RawRDF4JSelectWrapper();
	}

	/**
	 * Creates the wrapper that reads a SELECT query from RDF4J as statements with a
	 * value for each variable.
	 *
	 * @deprecated use {@link #createRawSelectWrapper()}
	 */
	@Deprecated
	@Override
	public ISelectWrapper createSelectWrapper() {
		return new RDF4JSelectWrapper();
	}

	/**
	 * Creates the wrapper that reads the statements of a CONSTRUCT query from
	 * RDF4J.
	 *
	 * @deprecated the platform does not use construct queries, and nothing replaces
	 *             this method
	 */
	@Deprecated
	@Override
	public IConstructWrapper createConstructWrapper() {
		return new RDF4JConstructWrapper();
	}

	/**
	 * Creates the wrapper that reads a SELECT query from RDF4J as if it was a
	 * CONSTRUCT query.
	 *
	 * @deprecated use {@link #createRawSelectWrapper()}
	 */
	@Deprecated
	@Override
	public IConstructWrapper createSelectAsConstructWrapper() {
		return new RDF4JSelectCheater();
	}

	/**
	 * Runs a SELECT query and collects the values of its {@code entity} variable. A
	 * URI is returned in full, so that the value can be put into another query as
	 * it is. A literal, which is a plain value with a datatype, becomes an Integer,
	 * Double, Float, Boolean or Date by its datatype, and its text for any other
	 * datatype.
	 *
	 * @param sparqlQuery the SELECT query, which has to name its variable
	 *                    {@code entity}
	 * @return the value of each row, or null when the query fails, which is logged
	 */
	public Vector<Object> getCleanSelect(String sparqlQuery) {
		try {
			TupleQuery tq = rc.prepareTupleQuery(QueryLanguage.SPARQL, sparqlQuery);
			classLogger.debug("Running SPARQL query {}", Utility.cleanLogString(sparqlQuery));
			tq.setIncludeInferred(true /* includeInferred */);
			TupleQueryResult sparqlResults = tq.evaluate();
			Vector<Object> retVec = new Vector<>();
			while (sparqlResults.hasNext()) {
				Value val = sparqlResults.next().getValue(Constants.ENTITY);
				Object next = null;
				if (val instanceof Literal) {
					Literal literal = ((Literal) val);
					IRI dataType = literal.getDatatype();
					// the datatype is a URI such as http://www.w3.org/2001/XMLSchema#integer, and
					// its local name is the part after the #
					if (dataType.getLocalName().equals("integer")) {
						next = literal.intValue();
					} else if (dataType.getLocalName().equals("double")) {
						next = literal.doubleValue();
					} else if (dataType.getLocalName().equals("float")) {
						next = literal.floatValue();
					} else if (dataType.getLocalName().equalsIgnoreCase("boolean")) {
						next = literal.booleanValue();
					} else if (dataType.getLocalName().equalsIgnoreCase("dateTime")) {
						next = Date.from(literal.calendarValue().toGregorianCalendar().toInstant());
					} else if (dataType.getLocalName().equalsIgnoreCase("date")) {
						next = Date.from(literal.calendarValue().toGregorianCalendar().toInstant());
					} else {
						next = ((Literal) val).getLabel();
					}
				} else {
					next = "" + val;
				}
				retVec.add(next);
			}
			return retVec;
		} catch (RepositoryException | MalformedQueryException | QueryEvaluationException e) {
			classLogger.error("Failed to run SPARQL query {} on engine {}", Utility.cleanLogString(sparqlQuery),
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		}
		return null;
	}

	/**
	 * Finds everything of one type, such as every movie for the URI of Movie. The
	 * query is the {@code TYPE_QUERY} setting of the engine, or the one in
	 * RDF_Map.prop when the engine has none.
	 *
	 * @param type the full URI of the type
	 * @return the full URI of each instance, or null when the query fails
	 */
	public Vector<Object> getEntityOfType(String type) {
		// Get query from smss
		// If the query is not there, get from RDFMap
		// Fill query with type
		// run through getCleanSelect()
		String query = this.getProperty(Constants.TYPE_QUERY);
		if (query == null) {
			query = Utility.getDIHelperProperty(Constants.TYPE_QUERY);
		}
		// the query holds @entity@ where the type goes, and fillParam replaces it with
		// the first value of the list
		Map<String, List<Object>> paramHash = new Hashtable<>();
		List<Object> retList = new ArrayList<>();
		retList.add(type);
		paramHash.put("entity", retList);
		query = Utility.fillParam(query, paramHash);

		return getCleanSelect(query);
	}

	/**
	 * Returns whether or not an engine is currently connected to the data store.
	 * The connection becomes true when {@link #open(String)} is called and the
	 * connection becomes false when {@link #close()} is called.
	 * 
	 * @return true if the engine is connected to its data store and false if it is
	 *         not
	 */
	@Override
	public boolean isConnected() {
		return connected;
	}

	/**
	 * Adds statements one by one, each given as
	 * {@code {subject, predicate, object, isUri}}. Each is committed on its own, so
	 * a statement that the store refuses is logged and does not undo the others.
	 */
	@Override
	public void bulkInsert(List<Object[]> args) {
		for (Object[] obj : args) {
			addStatement(obj);
		}
	}

	/**
	 * Removes statements one by one, each given as
	 * {@code {subject, predicate, object, isUri}}. Each is committed on its own, so
	 * a removal that the store refuses is logged and does not undo the others.
	 */
	@Override
	public void bulkRemoval(List<Object[]> args) {
		for (Object[] obj : args) {
			removeStatement(obj);
		}
	}

	/**
	 * Adds one statement and commits it. A failure of the store is logged and not
	 * thrown.
	 *
	 * @param args the statement as {@code {subject, predicate, object, isUri}}. The
	 *             subject and the predicate are URIs. The last value is a Boolean:
	 *             true when the object is also a URI (a concept), false when it is
	 *             a plain value (a literal)
	 * @throws IllegalArgumentException if the text of a URI has no colon
	 */
	@Override
	public void addStatement(Object[] args) {
		String subject = args[0] + "";
		String predicate = args[1] + "";
		Object object = args[2];
		Boolean concept = (Boolean) args[3];
		// logger.info("Updating Triple " + subject + "<>" + predicate + "<>" + object);
		try {
			IRI newSub = null;
			IRI newPred = null;
			String subString = null;
			String predString = null;
			String sub = subject.trim();
			String pred = predicate.trim();

			// System.err.println("VF is " + vf);
			// a connection holds one transaction at a time, so an open one is joined
			if (!rc.isActive()) {
				rc.begin();
			}

			// cleanString replaces what a URI cannot hold, such as spaces and angle
			// brackets. The false keeps the forward slashes, which are part of a URI.
			subString = Utility.cleanString(sub, false);
			newSub = vf.createIRI(subString);

			predString = Utility.cleanString(pred, false);
			newPred = vf.createIRI(predString);

			if (concept) {
				IRI newObj = vf.createIRI(Utility.cleanString((object + "").trim(), false));
				rc.add(newSub, newPred, newObj);
			} else {
				// A literal is a text with a datatype. The exact class is compared, so only a
				// Double and a java.util.Date get a datatype of their own. Every other value,
				// such as an Integer, is saved as its text.
				if (object.getClass() == new Double(1).getClass()) {
					classLogger.debug("Found Double {}", object);
					rc.add(newSub, newPred, vf.createLiteral(((Double) object).doubleValue()));
				} else if (object.getClass() == new Date(1).getClass()) {
					classLogger.debug("Found Date {}", object);
					// no zone is written, so this is the local time of the server
					DateFormat df = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss");
					String date = df.format(object);
					IRI datatype = vf.createIRI("http://www.w3.org/2001/XMLSchema#dateTime");
					rc.add(newSub, newPred, vf.createLiteral(date, datatype));
				} else {
					classLogger.debug("Found String {}", object);
					String value = object + "";
					rc.add(newSub, newPred, vf.createLiteral(value));
				}
			}
			rc.commit();
		} catch (RepositoryException re) {
			classLogger.error("Failed to add the statement with subject {} and predicate {} to engine {}",
					Utility.cleanLogString(subject), Utility.cleanLogString(predicate),
					SmssUtilities.getUniqueName(this.engineName, this.engineId), re);
		}
	}

	/**
	 * Removes one statement and commits it. A failure of the store is logged and
	 * not thrown.
	 *
	 * @param args the statement as {@code {subject, predicate, object, isUri}}, the
	 *             same as for {@link #addStatement(Object[])}
	 * @throws IllegalArgumentException if the text of a URI has no colon
	 */
	@Override
	public void removeStatement(Object[] args) {
		String subject = args[0] + "";
		String predicate = args[1] + "";
		Object object = args[2];
		Boolean concept = (Boolean) args[3];
		// logger.info("Updating Triple " + subject + "<>" + predicate + "<>" + object);
		try {
			IRI newSub = null;
			IRI newPred = null;
			String subString = null;
			String predString = null;
			String sub = subject.trim();
			String pred = predicate.trim();

			// System.err.println("VF is " + vf);
			// a connection holds one transaction at a time, so an open one is joined
			if (!rc.isActive()) {
				rc.begin();
			}

			// the URIs are cleaned the same way as when the statement was added
			subString = Utility.cleanString(sub, false);
			newSub = vf.createIRI(subString);

			predString = Utility.cleanString(pred, false);
			newPred = vf.createIRI(predString);

			if (concept) {
				IRI newObj = vf.createIRI(Utility.cleanString((object + "").trim(), false));
				rc.remove(newSub, newPred, newObj);
			} else {
				// Only a statement with the same text and datatype is removed, so the literal
				// is built the same way as when it was added.
				if (object.getClass() == new Double(1).getClass()) {
					classLogger.debug("Found Double {}", object);
					rc.remove(newSub, newPred, vf.createLiteral(((Double) object).doubleValue()));
				} else if (object.getClass() == new Date(1).getClass()) {
					classLogger.debug("Found Date {}", object);
					DateFormat df = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss");
					String date = df.format(object);
					IRI datatype = vf.createIRI("http://www.w3.org/2001/XMLSchema#dateTime");
					rc.remove(newSub, newPred, vf.createLiteral(date, datatype));
				} else {
					classLogger.debug("Found String {}", object);
					String value = object + "";
					rc.remove(newSub, newPred, vf.createLiteral(value));
				}
			}
			rc.commit();
		} catch (RepositoryException re) {
			classLogger.error("Failed to remove the statement with subject {} and predicate {} from engine {}",
					Utility.cleanLogString(subject), Utility.cleanLogString(predicate),
					SmssUtilities.getUniqueName(this.engineName, this.engineId), re);
		}
	}

	/**
	 * Runs a SPARQL update, such as INSERT DATA or DELETE DATA, in a transaction of
	 * its own. A failure is logged and not thrown.
	 */
	@Override
	public void insertData(String query) {
		Update up;
		try {
			up = rc.prepareUpdate(QueryLanguage.SPARQL, query);
			classLogger.debug("Running SPARQL update {}", Utility.cleanLogString(query));
			rc.begin();
			up.execute();
			rc.commit();
		} catch (RepositoryException | MalformedQueryException | UpdateExecutionException e) {
			classLogger.error("Failed to run SPARQL update {} on engine {}", Utility.cleanLogString(query),
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		}
	}

	/**
	 * Writes the statements to the file at the file path as RDF/XML, whatever
	 * format the file had, and replaces what the file held. The inferred statements
	 * are left out, since they are worked out again when the file is read.
	 *
	 * @throws Exception if the file cannot be written
	 */
	@Override
	@Deprecated
	// TODO: need to combine this with commit()
	public void exportDB() throws Exception {
		classLogger.info("Exporting database {}", SmssUtilities.getUniqueName(this.engineName, this.engineId));
		RDFXMLWriter rdfWriter = null;
		try (OutputStreamWriter writer = new OutputStreamWriter(new FileOutputStream(Utility.normalizePath(filePath)),
				StandardCharsets.UTF_8)) {
			rdfWriter = new RDFXMLWriter(writer);
			rc.export(rdfWriter);
		}
	}

	/**
	 * Sets the path of the RDF file. The file is read when the engine opens.
	 *
	 * @param filePath the path of the file
	 */
	public void setFilePath(String filePath) {
		this.filePath = filePath;
	}

	/**
	 * Gets the path of the RDF file that the engine reads and exports to.
	 *
	 * @return the path, or null when none is set
	 */
	public String getFilePath() {
		return filePath;
	}

	/**
	 * Deletes the RDF file, when the path names a file that exists. A path has to
	 * be set. The statements in memory stay.
	 */
	public void deleteFile() {
		File f = new File(this.filePath);
		if (f.exists() && f.isFile()) {
			f.delete();
		}
	}

	/**
	 * Runs a SPARQL update that removes statements. An update can both add and
	 * remove, so this is the same as {@link #insertData(String)}.
	 */
	@Override
	public void removeData(String query) {
		insertData(query);
	}

	/**
	 * Commits the open transaction in memory. Nothing happens when none is open.
	 * The file is not written, which {@link #exportDB()} does.
	 */
	@Override
	public void commit() {
		try {
			rc.commit();
		} catch (RepositoryException e) {
			classLogger.error("Failed to commit to engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		}
	}

	/**
	 * Removes every statement from memory. The file is not changed.
	 */
	@Override
	public void deleteAllStatements() {
		rc.clear();
	}

	/**
	 * Lists every subject, predicate and object that the engine holds, each one as
	 * both the key and the value.
	 *
	 * @return the text of every value in the engine
	 */
	public Map<String, String> createBaseFilterHash() {
		Map<String, String> baseFilterHash = new Hashtable<>();
		TupleQuery tupleQuery = rc.prepareTupleQuery(QueryLanguage.SPARQL, "SELECT ?x ?p ?y WHERE { ?x ?p ?y } ");
		try (TupleQueryResult result = tupleQuery.evaluate()) {
			while (result.hasNext()) {
				// each row has one value for the subject, the predicate and the object
				for (Binding binding : result.next()) {
					String value = binding.getValue().toString();
					baseFilterHash.put(value, value);
				}
			}
		}
		return baseFilterHash;
	}

	/**
	 * Does nothing, because the store adds the inferred statements itself when
	 * statements are added.
	 */
	@Override
	public void infer() {
		// do nothing
	}

	/**
	 * Gets the connection to the store. The engine closes it, not the caller.
	 *
	 * @return the connection, or null before the engine is opened
	 */
	public RepositoryConnection getRc() {
		return this.rc;
	}

	/**
	 * Sets the connection that every query and change goes through.
	 * {@link #setVf(ValueFactory)} sets the factory that belongs to it.
	 *
	 * @param rc the connection
	 */
	public void setRc(RepositoryConnection rc) {
		this.rc = rc;
	}

	/**
	 * Gets the factory that builds the URIs and literals of the statements.
	 *
	 * @return the factory, or null before the engine is opened
	 */
	public ValueFactory getVf() {
		return this.vf;
	}

	/**
	 * Sets the factory that builds the URIs and literals of the statements.
	 *
	 * @param vf the factory
	 */
	public void setVf(ValueFactory vf) {
		this.vf = vf;
	}
}
