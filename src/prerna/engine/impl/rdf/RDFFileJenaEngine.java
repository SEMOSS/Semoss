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

import java.io.IOException;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.Hashtable;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Vector;

import org.apache.jena.datatypes.xsd.XSDDatatype;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryExecution;
import org.apache.jena.query.QueryExecutionFactory;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.QuerySolution;
import org.apache.jena.query.ResultSet;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.rdf.model.Property;
import org.apache.jena.rdf.model.RDFNode;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.rdf.model.ResourceFactory;
import org.apache.jena.reasoner.Reasoner;
import org.apache.jena.reasoner.ReasonerRegistry;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFDataMgr;
import org.apache.jena.update.UpdateAction;
import org.apache.jena.update.UpdateFactory;
import org.apache.jena.update.UpdateRequest;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IConstructWrapper;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDFDatabase;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.api.ISelectWrapper;
import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.SmssUtilities;
import prerna.rdf.engine.wrappers.JenaConstructWrapper;
import prerna.rdf.engine.wrappers.JenaSelectCheater;
import prerna.rdf.engine.wrappers.JenaSelectWrapper;
import prerna.rdf.engine.wrappers.RawJenaSelectWrapper;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Reads an RDF file into memory with Jena and runs SPARQL, the query language
 * of RDF, on it. The statements are held in a Jena model. A statement, also
 * called a triple, is a subject, a predicate and an object. A change is made in
 * memory only and is not written to the file.
 */
public class RDFFileJenaEngine extends AbstractDatabaseEngine implements IRDFDatabase {

	private static final Logger classLogger = LogManager.getLogger(RDFFileJenaEngine.class);

	/** The statements that the engine reads and changes. */
	private Model jenaModel = null;
	private boolean connected = false;

	private String fileLocation = null;
	/** The URI that the relative URIs in the file start from. */
	private String baseURI = null;
	private String rdfFileType = null;
	private Lang type = null;

	/**
	 * Reads the RDF file into a new model in memory. The settings give the file,
	 * its base URI and its type, see {@link #determineLang(String)}.
	 */
	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);
		this.fileLocation = smssProp.getProperty(Constants.RDF_FILE_NAME);
		this.baseURI = smssProp.getProperty(Constants.RDF_FILE_BASE_URI);
		this.rdfFileType = smssProp.getProperty(Constants.RDF_FILE_TYPE);
		this.type = determineLang(rdfFileType);
		this.jenaModel = ModelFactory.createDefaultModel();
		RDFDataMgr.read(this.jenaModel, this.fileLocation, this.baseURI, this.type);
		this.connected = true;
	}

	/**
	 * Closes the model, after the OWL database of the engine. Changes in memory are
	 * lost.
	 */
	@Override
	public void close() throws IOException {
		super.close();
		this.jenaModel.close();
		classLogger.info("Closed the database {}", SmssUtilities.getUniqueName(this.engineName, this.engineId));
	}

	/**
	 * Runs a SPARQL query. The type of the result depends on the kind of query: a
	 * {@link ResultSet} for SELECT, a {@link Model} for CONSTRUCT, and a Boolean
	 * for ASK. A query that fails throws the exception of Jena.
	 *
	 * @param query the SPARQL query
	 * @return the result, or null for any other kind of query, such as DESCRIBE
	 */
	@Override
	public Object execQuery(String query) {
		Query q2 = QueryFactory.create(query);
		QueryExecution qexec = QueryExecutionFactory.create(q2, jenaModel);
		// each kind of query has its own method to run it
		if (q2.isSelectType()) {
			ResultSet rs = qexec.execSelect();
			return rs;
		} else if (q2.isConstructType()) {
			Model resultModel = qexec.execConstruct();
			classLogger.info("Ran the CONSTRUCT query {} on the RDF file", Utility.cleanLogString(query));
			return resultModel;
		} else if (q2.isAskType()) {
			Boolean bool = qexec.execAsk();
			classLogger.info("Ran the ASK query {} on the RDF file", Utility.cleanLogString(query));
			return bool;
		} else {
			return null;
		}
	}

	/**
	 * Runs a SPARQL update, such as INSERT DATA or DELETE DATA, on the model in
	 * memory.
	 */
	@Override
	public void insertData(String query) {
		UpdateRequest request = UpdateFactory.create();
		request.add(query);
		UpdateAction.execute(request, this.jenaModel);
	}

	/**
	 * Runs a SPARQL update that removes statements. An update can both add and
	 * remove, so this does the same as {@link #insertData(String)}.
	 */
	@Override
	public void removeData(String query) {
		UpdateRequest request = UpdateFactory.create();
		request.add(query);
		UpdateAction.execute(request, this.jenaModel);
	}

	/**
	 * Returns {@code JENA}, the type of a database that Jena reads.
	 */
	@Override
	public DATABASE_TYPE getDatabaseType() {
		return IDatabaseEngine.DATABASE_TYPE.JENA;
	}

	/**
	 * Creates the wrapper that reads the rows of a SELECT query from Jena.
	 */
	@Override
	public IRawSelectWrapper createRawSelectWrapper() {
		return new RawJenaSelectWrapper();
	}

	/**
	 * Creates the wrapper that reads a SELECT query from Jena as statements with a
	 * value for each variable.
	 *
	 * @deprecated use {@link #createRawSelectWrapper()}
	 */
	@Deprecated
	@Override
	public ISelectWrapper createSelectWrapper() {
		return new JenaSelectWrapper();
	}

	/**
	 * Creates the wrapper that reads the statements of a CONSTRUCT query from Jena.
	 *
	 * @deprecated the platform does not use construct queries, and nothing replaces
	 *             this method
	 */
	@Deprecated
	@Override
	public IConstructWrapper createConstructWrapper() {
		return new JenaConstructWrapper();
	}

	/**
	 * Creates the wrapper that reads a SELECT query from Jena as if it was a
	 * CONSTRUCT query.
	 *
	 * @deprecated use {@link #createRawSelectWrapper()}
	 */
	@Deprecated
	@Override
	public IConstructWrapper createSelectAsConstructWrapper() {
		return new JenaSelectCheater();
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
	 * Runs a SELECT query and collects the values of its first variable as text. A
	 * URI is returned in full, so that the value can be put into another query as
	 * it is. The text of a number or a date also holds its datatype, such as
	 * {@code "3.5"^^xsd:double}.
	 *
	 * @param sparqlQuery the SELECT query
	 * @return the text of the first variable in each row
	 */
	public Vector<Object> getCleanSelect(String sparqlQuery) {
		Vector<Object> retString = new Vector<Object>();
		ResultSet rs = (ResultSet) execQuery(sparqlQuery);

		// gets only the first variable
		Iterator<String> varIterator = rs.getResultVars().iterator();
		String varName = varIterator.next();
		while (rs.hasNext()) {
			QuerySolution row = rs.next();
			retString.addElement(row.get(varName) + "");
		}
		return retString;
	}

	/**
	 * Finds everything of one type, such as every movie for the URI of Movie. The
	 * query is the {@code TYPE_QUERY} setting of the engine, or the one in
	 * RDF_Map.prop when the engine has none.
	 *
	 * @param type the full URI of the type
	 * @return the full URI of each instance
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
		Map<String, List<Object>> paramHash = new Hashtable<String, List<Object>>();
		List<Object> retList = new ArrayList<Object>();
		retList.add(type);
		paramHash.put("entity", retList);
		query = Utility.fillParam(query, paramHash);

		return getCleanSelect(query);
	}

	/**
	 * Tells whether the RDF file was read. It stays true after {@link #close()}.
	 */
	@Override
	public boolean isConnected() {
		return connected;
	}

	/**
	 * Finds the Jena format for the name of a file type. It is not private so that
	 * tests can call it.
	 *
	 * @param rdfFileType the name of the file type, in upper or lower case
	 * @return the format, or null for a name that is not listed here
	 */
	Lang determineLang(String rdfFileType) {
		// these are the names that the RDF_FILE_TYPE setting can hold
		if (rdfFileType.equalsIgnoreCase("RDF/XML"))
			return Lang.RDFXML;
		else if (rdfFileType.equalsIgnoreCase("TURTLE"))
			return Lang.TURTLE;
		else if (rdfFileType.equalsIgnoreCase("N3"))
			return Lang.N3;
		else if (rdfFileType.equalsIgnoreCase("NTRIPLES"))
			return Lang.NTRIPLES;
		else if (rdfFileType.equalsIgnoreCase("TRIG"))
			return Lang.TRIG;
		else if (rdfFileType.equalsIgnoreCase("TRIX"))
			return Lang.TRIX;

		return null;
	}

	/**
	 * Commits the transaction of the model.
	 *
	 * @throws UnsupportedOperationException if the model has no transactions, such
	 *                                       as the default model that Jena creates
	 *                                       in memory
	 */
	@Override
	public void commit() {
		this.jenaModel.commit();
	}

	/**
	 * Adds one statement to the model, given as
	 * {@code {subject, predicate, object, isUri}}. Nothing is committed.
	 */
	@Override
	public void addStatement(Object[] args) {
		processStatement(args, true);
	}

	/**
	 * Removes one statement from the model, given as
	 * {@code {subject, predicate, object, isUri}}. Nothing is committed.
	 */
	@Override
	public void removeStatement(Object[] args) {
		processStatement(args, false);
	}

	/**
	 * Adds many statements to the model, each given as
	 * {@code {subject, predicate, object, isUri}}. Nothing is committed.
	 */
	@Override
	public void bulkInsert(List<Object[]> args) {
		for (Object[] obj : args) {
			processStatement(obj, true);
		}
	}

	/**
	 * Removes many statements from the model, each given as
	 * {@code {subject, predicate, object, isUri}}. Nothing is committed.
	 */
	@Override
	public void bulkRemoval(List<Object[]> args) {
		for (Object[] obj : args) {
			processStatement(obj, false);
		}
	}

	/**
	 * Adds one statement to the model or removes it.
	 *
	 * @param args the statement as {@code {subject, predicate, object, isUri}}. The
	 *             subject and the predicate are URIs. The last value is a Boolean:
	 *             true when the object is also a URI (a concept), false when it is
	 *             a plain value (a literal)
	 * @param add  true to add the statement, false to remove it
	 */
	private void processStatement(Object[] args, boolean add) {
		String subject = args[0] + "";
		String predicate = args[1] + "";
		Object object = args[2];
		Boolean concept = (Boolean) args[3];

		Resource newSub = null;
		Property newPred = null;
		String subString = null;
		String predString = null;
		String sub = subject.trim();
		String pred = predicate.trim();

		// cleanString replaces what a URI cannot hold, such as spaces and angle
		// brackets. The false keeps the forward slashes, which are part of a URI.
		subString = Utility.cleanString(sub, false);
		newSub = this.jenaModel.createResource(subString);

		predString = Utility.cleanString(pred, false);
		newPred = this.jenaModel.createProperty(predString);

		RDFNode newObject = null;

		if (concept) {
			String objString = Utility.cleanString((object + "").trim(), false);
			newObject = this.jenaModel.createResource(objString);
		} else {
			// A literal is a text with a datatype. Every number is saved as a double, a
			// date and a boolean keep a datatype of their own, and any other value is saved
			// as its text.
			if (object instanceof Number) {
				classLogger.debug("Found Double {}", object);
				newObject = ResourceFactory.createTypedLiteral(((Number) object).doubleValue());
			} else if (object instanceof Date) {
				classLogger.debug("Found Date {}", object);
				// no zone is written, so this is the local time of the server
				DateFormat df = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss");
				String date = df.format(object);
				newObject = ResourceFactory.createTypedLiteral(date, XSDDatatype.XSDdateTime);
			} else if (object instanceof Boolean) {
				classLogger.debug("Found Boolean {}", object);
				newObject = ResourceFactory.createTypedLiteral((Boolean) object);
			} else {
				classLogger.debug("Found String {}", object);
				newObject = ResourceFactory.createTypedLiteral(object + "");
			}
		}

		if (add) {
			this.jenaModel.add(newSub, newPred, newObject);
		} else {
			this.jenaModel.remove(newSub, newPred, newObject);
		}
	}

	/**
	 * Gets the model that holds the statements of the file.
	 *
	 * @return the model, or null before the engine is opened
	 */
	public Model getJenaModel() {
		return this.jenaModel;
	}

	/**
	 * Removes every statement from the model. The file is not changed.
	 */
	@Override
	public void deleteAllStatements() {
		this.jenaModel.removeAll();
	}

	/**
	 * Adds the inferred statements to the model, so that queries see them. Nobody
	 * added those, but they follow from the RDF Schema rules: when Movie is a
	 * subclass of Title, everything of type Movie is also of type Title. It ends
	 * with a {@link #commit()}.
	 */
	@Override
	public void infer() {
		// the reasoner is the part of Jena that knows the RDF Schema rules
		Reasoner reasoner = ReasonerRegistry.getRDFSReasoner();
		// this model shows both the statements of the file and the inferred ones
		Model inferredModel = ModelFactory.createInfModel(reasoner, this.jenaModel);
		// Add inferred triples to the base model
		this.jenaModel.add(inferredModel);
		this.jenaModel.commit();
	}

	/**
	 * Does nothing, so changes in memory are not written to the file.
	 */
	@Override
	public void exportDB() throws Exception {
	}

}
