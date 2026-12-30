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
import java.util.HashMap;
import java.util.Hashtable;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Vector;

import org.apache.jena.datatypes.xsd.XSDDatatype;
import org.apache.jena.query.Dataset;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryExecution;
import org.apache.jena.query.QueryExecutionFactory;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.QuerySolution;
import org.apache.jena.query.ReadWrite;
import org.apache.jena.query.ResultSet;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.rdf.model.Property;
import org.apache.jena.rdf.model.RDFNode;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.rdf.model.ResourceFactory;
import org.apache.jena.reasoner.Reasoner;
import org.apache.jena.reasoner.ReasonerRegistry;
import org.apache.jena.tdb2.TDB2Factory;
import org.apache.jena.update.UpdateAction;
import org.apache.jena.update.UpdateFactory;
import org.apache.jena.update.UpdateRequest;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDFDatabase;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.rdf.engine.wrappers.RawJenaTDBSelectWrapper;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.Utility;

/**
 * Runs SPARQL, the query language of RDF, on a database that Jena TDB2 keeps on
 * disk in the {@code data} folder of the engine.
 * <p>
 * The database is a Jena dataset. It holds statements, also called triples: a
 * subject, a predicate and an object. Queries also read inferred statements.
 * Nobody added those, but they follow from the RDF Schema rules: when Movie is
 * a subclass of Title, everything of type Movie is also of type Title.
 * <p>
 * Every read and write happens inside a transaction of the dataset, which
 * belongs to the thread that begins it. A thread has one at a time. A write is
 * saved by commit, and a transaction that ends without a commit saves nothing.
 */
public class RDFJenaTDBEngine extends AbstractDatabaseEngine implements IRDFDatabase {

	private static final Logger classLogger = LogManager.getLogger(RDFJenaTDBEngine.class);

	/**
	 * The key in the result of a query for the dataset whose transaction the query
	 * started. The reader of the rows ends that transaction.
	 */
	public static final String DATASET_OBJECT = "DATASET_OBJECT";
	/**
	 * The key in the result of a query for the rows, the model or the Boolean.
	 */
	public static final String QUERY_RETURN = "QUERY_RETURN";

	private Dataset dataset = null;
	/**
	 * A view of the statements on disk with the inferred ones. The first query
	 * makes it. A SPARQL update, a change of many statements and a delete of all
	 * statements drop it, so that the next query makes a new one.
	 */
	private Model inferredModel = null;
	private boolean connected = false;

	private String fileLocation = null;
	private String baseURI = null;

	/**
	 * Connects to the dataset in the data folder of the engine. Jena creates an
	 * empty one when there is none.
	 */
	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);
		this.fileLocation = EngineUtility.getSpecificEngineBaseFolder(this.getCatalogType(), this.getEngineId(),
				this.getEngineName());
		this.fileLocation += "/data";
		this.baseURI = smssProp.getProperty(Constants.RDF_FILE_BASE_URI);
		this.dataset = TDB2Factory.connectDataset(this.fileLocation);
		this.connected = true;
	}

	/**
	 * Gives the view that queries read, which shows the statements on disk and the
	 * inferred ones. It is made on the first call and kept, because working out the
	 * inferred statements takes time.
	 *
	 * @return the view of the statements
	 */
	private Model getInferredModel() {
		if (this.inferredModel == null) {
			Model tdbModel = dataset.getDefaultModel();
			// the reasoner is the part of Jena that knows the RDF Schema rules
			Reasoner reasoner = ReasonerRegistry.getRDFSReasoner();
			// the view works out the inferred statements when it is read, and they are not
			// saved in the dataset
			this.inferredModel = ModelFactory.createInfModel(reasoner, tdbModel);
		}
		return this.inferredModel;
	}

	/**
	 * Closes the OWL database of the engine and the inferred model, and calls close
	 * on the dataset.
	 */
	@Override
	public void close() throws IOException {
		super.close();
		if (this.inferredModel != null) {
			this.inferredModel.close();
		}
		this.dataset.close();
		classLogger.info("Closed the database");
	}

	/**
	 * Runs a SPARQL query on the added and the inferred statements. The result is a
	 * map that holds a {@link ResultSet} for SELECT, a {@link Model} for CONSTRUCT
	 * or a Boolean for ASK as {@link #QUERY_RETURN}.
	 * <p>
	 * The rows are read inside a transaction, which belongs to the thread. A query
	 * that starts the transaction returns the dataset as {@link #DATASET_OBJECT},
	 * and its caller ends the transaction once the rows are read. A query inside an
	 * open transaction joins it and returns no dataset.
	 * <p>
	 * A query that fails ends the transaction that it started, and throws the
	 * exception of Jena.
	 *
	 * @param query the SPARQL query
	 * @return the map, or null for any other kind of query, such as DESCRIBE
	 */
	@Override
	public Object execQuery(String query) {
		Map<String, Object> map = new HashMap<>();
		// a thread has one transaction at a time, so an open one is joined and is left
		// for its owner to end
		boolean startsTransaction = !this.dataset.isInTransaction();
		if (startsTransaction) {
			this.dataset.begin(ReadWrite.READ);
			map.put(DATASET_OBJECT, this.dataset);
		}
		try {
			Model inferredModel = getInferredModel();
			Query q2 = QueryFactory.create(query);
			QueryExecution qexec = QueryExecutionFactory.create(q2, inferredModel);
			// each kind of query has its own method to run it
			if (q2.isSelectType()) {
				ResultSet rs = qexec.execSelect();
				map.put(QUERY_RETURN, rs);
			} else if (q2.isConstructType()) {
				Model resultModel = qexec.execConstruct();
				map.put(QUERY_RETURN, resultModel);
			} else if (q2.isAskType()) {
				Boolean bool = qexec.execAsk();
				map.put(QUERY_RETURN, bool);
			} else {
				// nothing is returned that the caller could end the transaction with
				if (startsTransaction) {
					this.dataset.end();
				}
				return null;
			}
		} catch (Exception e) {
			classLogger.error("Failed to run SPARQL query {} on engine {}", Utility.cleanLogString(query),
					this.engineId, e);
			// the caller gets no dataset when the query fails, so the transaction ends here
			if (startsTransaction) {
				this.dataset.end();
			}
			throw e;
		}

		return map;
	}

	/**
	 * Runs a SPARQL update, such as INSERT DATA or DELETE DATA, in a transaction of
	 * its own. The thread must not have a transaction open, such as that of rows
	 * that are still being read. An update that fails throws an exception and saves
	 * nothing.
	 */
	@Override
	public void insertData(String query) {
		handleData(query);
	}

	/**
	 * Runs a SPARQL update that removes statements. An update can both add and
	 * remove, so this does the same as {@link #insertData(String)}.
	 */
	@Override
	public void removeData(String query) {
		handleData(query);
	}

	/**
	 * Runs a SPARQL update in a transaction of its own.
	 *
	 * @param query the SPARQL update
	 */
	private void handleData(String query) {
		this.dataset.begin(ReadWrite.WRITE);
		try {
			Model jenaModel = this.dataset.getDefaultModel();
			UpdateRequest request = UpdateFactory.create();
			request.add(query);
			UpdateAction.execute(request, jenaModel);
			this.dataset.commit();
			// the next query makes a new view with what follows from this update
			this.inferredModel = null;
		} finally {
			this.dataset.end();
		}
	}

	/**
	 * Returns {@code JENA_TDB}, the type of a database that Jena keeps on disk.
	 */
	@Override
	public DATABASE_TYPE getDatabaseType() {
		return IDatabaseEngine.DATABASE_TYPE.JENA_TDB;
	}

	/**
	 * Creates the wrapper that reads the rows of a SELECT query from this engine
	 * and ends its transaction.
	 */
	@Override
	public IRawSelectWrapper createRawSelectWrapper() {
		return new RawJenaTDBSelectWrapper();
	}

	/**
	 * Returns true, because the dataset keeps files open on disk. Callers close the
	 * engine before they copy or export its files.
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
		Vector<Object> retString = new Vector<>();
		Map<?, ?> map = (Map<?, ?>) execQuery(sparqlQuery);
		// this is null when the query joined a transaction that was already open
		Dataset startedTransaction = (Dataset) map.get(DATASET_OBJECT);
		try {
			ResultSet rs = (ResultSet) map.get(QUERY_RETURN);

			// gets only the first variable
			Iterator<String> varIterator = rs.getResultVars().iterator();
			String varName = varIterator.next();
			while (rs.hasNext()) {
				QuerySolution row = rs.next();
				retString.addElement(row.get(varName) + "");
			}
			return retString;
		} finally {
			if (startedTransaction != null) {
				startedTransaction.end();
			}
		}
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
	 * Tells whether the engine was opened. It stays true after {@link #close()}.
	 */
	@Override
	public boolean isConnected() {
		return connected;
	}

	/**
	 * Commits the transaction that the thread has open on the dataset, and fails
	 * when the thread has none. The methods of this engine that change statements
	 * already commit their own.
	 */
	@Override
	public void commit() {
		this.dataset.commit();
	}

	/**
	 * Adds one statement and commits it, given as
	 * {@code {subject, predicate, object, isUri}}. The thread must not have a
	 * transaction open.
	 */
	@Override
	public void addStatement(Object[] args) {
		processStatement(args, true);
	}

	/**
	 * Removes one statement and commits it, given as
	 * {@code {subject, predicate, object, isUri}}. The thread must not have a
	 * transaction open.
	 */
	@Override
	public void removeStatement(Object[] args) {
		processStatement(args, false);
	}

	/**
	 * Adds or removes one statement in a transaction of its own.
	 *
	 * @param args the statement as {@code {subject, predicate, object, isUri}}, see
	 *             {@link #processTriple(Object[], boolean)}
	 * @param add  true to add the statement, false to remove it
	 */
	private void processStatement(Object[] args, boolean add) {
		this.dataset.begin(ReadWrite.WRITE);
		try {
			processTriple(args, add);
			this.dataset.commit();
		} finally {
			this.dataset.end();
		}
	}

	/**
	 * Adds many statements in one transaction, each given as
	 * {@code {subject, predicate, object, isUri}}. When one of them fails, an
	 * exception is thrown and none of them is saved. The thread must not have a
	 * transaction open.
	 */
	@Override
	public void bulkInsert(List<Object[]> args) {
		this.dataset.begin(ReadWrite.WRITE);
		try {
			for (Object[] obj : args) {
				processTriple(obj, true);
			}
			this.dataset.commit();
			// the next query makes a new view with what follows from these statements
			this.inferredModel = null;
		} finally {
			this.dataset.end();
		}
	}

	/**
	 * Removes many statements in one transaction, each given as
	 * {@code {subject, predicate, object, isUri}}. When one of them fails, an
	 * exception is thrown and all of them stay. The thread must not have a
	 * transaction open.
	 */
	@Override
	public void bulkRemoval(List<Object[]> args) {
		this.dataset.begin(ReadWrite.WRITE);
		try {
			for (Object[] obj : args) {
				processTriple(obj, false);
			}
			this.dataset.commit();
			// the next query makes a new view without what followed from these statements
			this.inferredModel = null;
		} finally {
			this.dataset.end();
		}
	}

	/**
	 * Removes every statement in one transaction. The thread must not have a
	 * transaction open.
	 */
	@Override
	public void deleteAllStatements() {
		this.dataset.begin(ReadWrite.WRITE);
		try {
			this.dataset.getDefaultModel().removeAll();
			this.dataset.commit();
			this.inferredModel = null;
		} finally {
			this.dataset.end();
		}
	}

	/**
	 * Adds or removes one statement inside the transaction that the caller opened.
	 *
	 * @param args the statement as {@code {subject, predicate, object, isUri}}. The
	 *             subject and the predicate are URIs. The last value is a Boolean:
	 *             true when the object is also a URI (a concept), false when it is
	 *             a plain value (a literal)
	 * @param add  true to add the statement, false to remove it
	 */
	private void processTriple(Object[] args, boolean add) {
		Model jenaModel = this.dataset.getDefaultModel();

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
		newSub = jenaModel.createResource(subString);

		predString = Utility.cleanString(pred, false);
		newPred = jenaModel.createProperty(predString);

		RDFNode newObject = null;

		if (concept) {
			String objString = Utility.cleanString((object + "").trim(), false);
			newObject = jenaModel.createResource(objString);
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
			jenaModel.add(newSub, newPred, newObject);
		} else {
			jenaModel.remove(newSub, newPred, newObject);
		}
	}

	/**
	 * Gets the dataset that holds the statements. A caller reads and changes it
	 * inside a transaction.
	 *
	 * @return the dataset, or null before the engine is opened
	 */
	public Dataset getDataset() {
		return this.dataset;
	}

	/**
	 * Does nothing, because queries read a view that already shows the inferred
	 * statements.
	 */
	@Override
	public void infer() {
//		// Get the default model from the dataset
//        Model tdbModel = this.dataset.getDefaultModel();
//		 // Create an RDFS reasoner
//        Reasoner reasoner = ReasonerRegistry.getRDFSReasoner();
//        // Create an inferred model by binding the reasoner to the TDB2 model
//        Model inferredModel = ModelFactory.createInfModel(reasoner, tdbModel);
//        // Begin a write transaction to persist inferred triples
//        this.dataset.begin(ReadWrite.WRITE);
//        try {
//            // Add inferred triples to the base model
//        	tdbModel.add(inferredModel);
//        	this.dataset.commit();
//        } finally {
//        	this.dataset.end();
//        }
	}

	/**
	 * Does nothing, because the statements are already saved on disk.
	 */
	@Override
	public void exportDB() throws Exception {
	}

}
