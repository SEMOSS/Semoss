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
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.rio.RDFHandlerException;
import org.eclipse.rdf4j.rio.rdfxml.RDFXMLWriter;
import org.eclipse.rdf4j.sail.SailConnection;
import org.eclipse.rdf4j.sail.SailException;

import prerna.engine.api.IConstructWrapper;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDFDatabase;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.api.ISelectWrapper;
import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.rdf.engine.wrappers.RDF4JConstructWrapper;
import prerna.rdf.engine.wrappers.RDF4JSelectCheater;
import prerna.rdf.engine.wrappers.RDF4JSelectWrapper;
import prerna.rdf.engine.wrappers.RawRDF4JSelectWrapper;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Runs SPARQL, the query language of RDF, on a store that RDF4J holds in
 * memory. The store comes from
 * {@link #setRepositoryConnection(RepositoryConnection)}, so opening this
 * engine does nothing.
 * <p>
 * A store holds statements, also called triples: a subject, a predicate and an
 * object. The first change starts a transaction, and later changes join it.
 * This engine never commits it. A query on this connection sees the changes,
 * and {@link #close()} drops them.
 */
public class InMemoryRDF4JEngine extends AbstractDatabaseEngine implements IRDFDatabase {

	private static final Logger classLogger = LogManager.getLogger(InMemoryRDF4JEngine.class);
	/** The connection that queries go through. */
	private RepositoryConnection rc = null;
	/** The store level connection under {@link #rc}, in the same transaction. */
	private SailConnection sc = null;
	/** Builds the URIs and literals that a statement is made of. */
	private ValueFactory vf = null;
	private boolean connected = false;

	/**
	 * Sets the connection to the store, and marks the engine as connected.
	 *
	 * @param rc the connection, which has to be a {@link SailRepositoryConnection}
	 */
	public void setRepositoryConnection(RepositoryConnection rc) {
		this.rc = rc;
		this.sc = ((SailRepositoryConnection) rc).getSailConnection();
		this.vf = rc.getValueFactory();
		this.connected = true;
	}

	/**
	 * Gets the connection to the store.
	 *
	 * @return the connection, or null when none is set
	 */
	public RepositoryConnection getRepositoryConnection() {
		return this.rc;
	}

	/**
	 * Does nothing, because {@link #setRepositoryConnection(RepositoryConnection)}
	 * gives the engine its store.
	 *
	 * @param smssFilePath the path of the smss file, which is not read
	 */
	public void open(String smssFilePath) {
	}

	/**
	 * Does nothing, because {@link #setRepositoryConnection(RepositoryConnection)}
	 * gives the engine its store.
	 */
	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) {
	}

	/**
	 * Drops the changes of this engine and closes the connection. Does nothing when
	 * the engine is not connected.
	 */
	@Override
	public void close() {
		if (connected) {
			try {
				// With no transaction open, the clear is saved at once and the rollback does
				// nothing. With one open, the rollback drops every change made in it.
				rc.clear();
				rc.rollback();
				rc.close();
				connected = false;
			} catch (RepositoryException e) {
				classLogger.error("Failed to close the in-memory RDF repository", e);
			}
		}
	}

	/**
	 * Runs a SPARQL query on the added and the inferred statements. An inferred
	 * statement was not added by anybody, but follows from the RDF Schema rules.
	 * The type of the result depends on the kind of query: a
	 * {@link TupleQueryResult} for SELECT, a {@link GraphQueryResult} for CONSTRUCT
	 * or DESCRIBE, and a Boolean for ASK. The caller closes a query result once it
	 * is read.
	 *
	 * @param query the SPARQL query
	 * @return the result, or null when the query fails, which is logged
	 */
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
			classLogger.error("Failed to run SPARQL query {}", Utility.cleanLogString(query), e);
		}
		return null;
	}

	/**
	 * Runs a SPARQL update, such as INSERT DATA or DELETE DATA, in the open
	 * transaction. A failure is logged and not thrown.
	 *
	 * @param query the SPARQL update
	 */
	public void insertData(String query) {
		Update up;
		try {
			up = rc.prepareUpdate(QueryLanguage.SPARQL, query);
			// sc.addStatement(vf.createIRI("<http://semoss.org/ontologies/Concept/Service/tom2>"),vf.createIRI("<http://semoss.org/ontologies/Relation/Exposes>"),vf.createIRI("<http://semoss.org/ontologies/Concept/BusinessLogicUnit/tom1>"));
			classLogger.debug("Running SPARQL update {}", Utility.cleanLogString(query));
			// tq.setIncludeInferred(true /* includeInferred */);
			// tq.evaluate();
			// the update joins the transaction that the engine keeps open
			if (!rc.isActive()) {
				rc.begin();
			}
			up.execute();
		} catch (RepositoryException | UpdateExecutionException | MalformedQueryException e) {
			classLogger.error("Failed to run SPARQL update {}", Utility.cleanLogString(query), e);
		}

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
						// any other datatype, such as decimal, is returned as its text
						next = ((Literal) val).getLabel();
					}
				} else {
					next = "" + val;
				}

				retVec.add(next);
			}

			return retVec;
		} catch (RepositoryException | MalformedQueryException | QueryEvaluationException e) {
			classLogger.error("Failed to run SPARQL query {}", Utility.cleanLogString(sparqlQuery), e);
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
		Map<String, List<Object>> paramHash = new Hashtable<String, List<Object>>();
		List<Object> retList = new ArrayList<Object>();
		retList.add(type);
		paramHash.put("entity", retList);
		query = Utility.fillParam(query, paramHash);

		return getCleanSelect(query);
	}

	/**
	 * Tells whether the engine has a store. That is the case from
	 * {@link #setRepositoryConnection(RepositoryConnection)} until
	 * {@link #close()}.
	 *
	 * @return true when the engine is connected to a store
	 */
	public boolean isConnected() {
		return connected;
	}

	/**
	 * Adds many statements to the open transaction, each given as
	 * {@code {subject, predicate, object, isUri}}. A statement that the store
	 * refuses is logged, and the others are still added.
	 */
	@Override
	public void bulkInsert(List<Object[]> args) {
		for (Object[] obj : args) {
			addStatement(obj);
		}
		this.commit();
	}

	/**
	 * Removes many statements in the open transaction, each given as
	 * {@code {subject, predicate, object, isUri}}. A removal that the store refuses
	 * is logged, and the others still go through.
	 */
	@Override
	public void bulkRemoval(List<Object[]> args) {
		for (Object[] obj : args) {
			removeStatement(obj);
		}
		this.commit();
	}

	/**
	 * Adds one statement to the open transaction. A failure of the store is logged
	 * and not thrown.
	 *
	 * @param args the statement as {@code {subject, predicate, object, isUri}}. The
	 *             subject and the predicate are URIs. The last value is a Boolean:
	 *             true when the object is a URI (a concept) or already a
	 *             {@link Value} of RDF4J, false when it is a plain value (a
	 *             literal)
	 * @throws IllegalArgumentException if the text of a URI has no colon
	 */
	@Override
	public void addStatement(Object[] args) {
		String subject = args[0] + "";
		String predicate = args[1] + "";
		Object object = args[2];
		Boolean concept = (Boolean) args[3];
		try {
			// a connection holds one transaction at a time, so an open one is joined
			if (!rc.isActive()) {
				rc.begin();
			}
			// subject and predicate must be URIs
			IRI newSub = vf.createIRI(subject);
			IRI newPred = vf.createIRI(predicate);

			if (!concept) {
				// A literal is a text with a datatype. The exact class is compared, so only a
				// Double, a java.util.Date and a Boolean get a datatype of their own. Every
				// other value, such as an Integer, is saved as its text.
				if (object.getClass() == new Double(1).getClass()) {
					classLogger.debug("Found Double {}", object);
					sc.addStatement(newSub, newPred, vf.createLiteral(((Double) object).doubleValue()));
				} else if (object.getClass() == new Date(1).getClass()) {
					classLogger.debug("Found Date {}", object);
					// no zone is written, so this is the local time of the server
					DateFormat df = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss");
					String date = df.format(object);
					IRI datatype = vf.createIRI("http://www.w3.org/2001/XMLSchema#dateTime");
					sc.addStatement(newSub, newPred, vf.createLiteral(date, datatype));
				} else if (object.getClass() == new Boolean(true).getClass()) {
					classLogger.debug("Found Boolean {}", object);
					sc.addStatement(newSub, newPred, vf.createLiteral((Boolean) object));
				} else {
					classLogger.debug("Found String {}", object);
					String value = object + "";
					// String cleanValue = value.replaceAll("/", "-").replaceAll("\"", "'");
					sc.addStatement(newSub, newPred, vf.createLiteral(value));
				}
			} else {
				// an object that is already an RDF4J value is added as it is, and any other is
				// the text of a URI
				if (object instanceof Literal) {
					sc.addStatement(newSub, newPred, (Literal) object);
				} else if (object instanceof IRI) {
					sc.addStatement(newSub, newPred, (IRI) object);
				} else if (object instanceof Value) {
					sc.addStatement(newSub, newPred, (Value) object);
				} else {
					sc.addStatement(newSub, newPred, vf.createIRI(object + ""));
				}
			}
		} catch (SailException | RepositoryException e) {
			classLogger.error("Failed to add the statement with subject {} and predicate {}",
					Utility.cleanLogString(subject), Utility.cleanLogString(predicate), e);
		}
	}

	/**
	 * Removes one statement in the open transaction. A failure of the store is
	 * logged and not thrown.
	 *
	 * @param args the statement as {@code {subject, predicate, object, isUri}}, see
	 *             {@link #addStatement(Object[])}
	 * @throws IllegalArgumentException if the text of a URI has no colon
	 */
	@Override
	public void removeStatement(Object[] args) {
		String subject = args[0] + "";
		String predicate = args[1] + "";
		Object object = args[2];
		Boolean concept = (Boolean) args[3];
		try {
			// a connection holds one transaction at a time, so an open one is joined
			if (!rc.isActive()) {
				rc.begin();
			}
			// subject and predicate must be URIs
			IRI newSub = vf.createIRI(subject);
			IRI newPred = vf.createIRI(predicate);

			if (!concept) {
				// Only a statement with the same text and datatype is removed. A Double and a
				// java.util.Date are matched with their own datatype, and every other value as
				// a text.
				if (object.getClass() == new Double(1).getClass()) {
					classLogger.debug("Found Double {}", object);
					sc.removeStatements(newSub, newPred, vf.createLiteral(((Double) object).doubleValue()));
				} else if (object.getClass() == new Date(1).getClass()) {
					classLogger.debug("Found Date {}", object);
					DateFormat df = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss");
					String date = df.format(object);
					IRI datatype = vf.createIRI("http://www.w3.org/2001/XMLSchema#dateTime");
					sc.removeStatements(newSub, newPred, vf.createLiteral(date, datatype));
				} else {
					classLogger.debug("Found String {}", object);
					String value = object + "";
					// String cleanValue = value.replaceAll("/", "-").replaceAll("\"", "'");
					sc.removeStatements(newSub, newPred, vf.createLiteral(value));
				}
			} else {
				// an object that is already an RDF4J value is matched as it is, and any other
				// is the text of a URI
				if (object instanceof Literal) {
					sc.removeStatements(newSub, newPred, (Literal) object);
				} else if (object instanceof IRI) {
					sc.removeStatements(newSub, newPred, (IRI) object);
				} else if (object instanceof Value) {
					sc.removeStatements(newSub, newPred, (Value) object);
				} else {
					sc.removeStatements(newSub, newPred, vf.createIRI(object + ""));
				}
			}
		} catch (SailException | RepositoryException e) {
			classLogger.error("Failed to remove the statement with subject {} and predicate {}",
					Utility.cleanLogString(subject), Utility.cleanLogString(predicate), e);
		}
	}

//	@Override
//	public Boolean execAskQuery(String query) {
//		return null;
//	}

	/**
	 * Runs a SPARQL update that removes statements. An update can both add and
	 * remove, so this is the same as {@link #insertData(String)}.
	 */
	@Override
	public void removeData(String query) {
		insertData(query);

	}

	/**
	 * Does nothing. The changes stay in the open transaction, where queries on this
	 * connection see them.
	 */
	@Override
	public void commit() {
	}

	/**
	 * Does nothing, because the database has no files to delete.
	 */
	@Override
	public void delete() {
	}

	/**
	 * Writes every added statement as RDF/XML. The inferred statements are left
	 * out.
	 *
	 * @param writer the writer that receives the statements
	 * @throws RepositoryException if the statements cannot be read from the store
	 * @throws RDFHandlerException if the statements cannot be written
	 */
	public void writeData(RDFXMLWriter writer) throws RepositoryException, RDFHandlerException {
		try {
			rc.export(writer);
		} catch (RepositoryException e) {
			classLogger.error("Failed to read the base relationships to export", e);
			throw new RepositoryException("Could not export base relationships from OWL database");
		} catch (RDFHandlerException e) {
			classLogger.error("Failed to write the base relationships being exported", e);
			throw new RDFHandlerException("Could not export base relationships from OWL database");
		}
	}

	/**
	 * Returns false, because the database is only in memory.
	 */
	@Override
	public boolean holdsFileLocks() {
		return false;
	}

	/**
	 * Does nothing. The store that the engine is given decides whether statements
	 * are inferred.
	 */
	@Override
	public void infer() throws Exception {
		// do nothing
	}

	/**
	 * Does nothing, because the database has no file.
	 * {@link #writeData(RDFXMLWriter)} writes the statements.
	 */
	@Override
	public void exportDB() throws Exception {
		// do nothing
	}
}
