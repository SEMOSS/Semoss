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
import java.util.Date;
import java.util.List;
import java.util.Vector;

import org.apache.jena.datatypes.xsd.XSDDatatype;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryExecution;
import org.apache.jena.query.QueryExecutionFactory;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.ResultSet;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.Property;
import org.apache.jena.rdf.model.RDFNode;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.rdf.model.ResourceFactory;
import org.apache.jena.update.UpdateAction;
import org.apache.jena.update.UpdateFactory;
import org.apache.jena.update.UpdateRequest;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IConstructWrapper;
import prerna.engine.api.IRDFDatabase;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.api.ISelectWrapper;
import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.rdf.engine.wrappers.JenaConstructWrapper;
import prerna.rdf.engine.wrappers.JenaSelectCheater;
import prerna.rdf.engine.wrappers.JenaSelectWrapper;
import prerna.rdf.engine.wrappers.RawJenaSelectWrapper;
import prerna.util.Utility;

/**
 * Runs SPARQL, the query language of RDF, on a Jena model in memory. A model is
 * a set of statements, also called triples: a subject, a predicate and an
 * object. It comes from {@link #setModel(Model)}, so opening this engine does
 * nothing.
 */
public class InMemoryJenaEngine extends AbstractDatabaseEngine implements IRDFDatabase {

	private static final Logger classLogger = LogManager.getLogger(InMemoryJenaEngine.class);

	/** The statements that the engine reads and changes. */
	Model jenaModel = null;

	/**
	 * Does nothing, because {@link #setModel(Model)} gives the engine its model.
	 */
	@Override
	public void open(String propFile) {
	}

	/**
	 * Does nothing, because {@link #setModel(Model)} gives the engine its model.
	 */
	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) {
	}

	/**
	 * Does nothing. The model belongs to the caller that set it.
	 */
	@Override
	public void close() {
	}

	/**
	 * Runs a SPARQL SELECT query. Any other kind of query fails.
	 *
	 * @param query the SPARQL SELECT query
	 * @return the rows as a Jena {@link ResultSet}, or null when the query fails,
	 *         which is logged
	 */
	@Override
	public Object execQuery(String query) {
		ResultSet rs = null;
		try {
			// QueryExecutionFactory.
			Query q2 = QueryFactory.create(query);
			QueryExecution qex = QueryExecutionFactory.create(q2, jenaModel);
			rs = qex.execSelect();
		} catch (RuntimeException e) {
			classLogger.error("Failed to run SPARQL query {}", Utility.cleanLogString(query), e);
		}
		return rs;
	}

	/**
	 * Runs a SPARQL update, such as INSERT DATA or DELETE DATA, on the model.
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
	 * Sets the model that the engine reads and changes.
	 *
	 * @param jenaModel the model
	 */
	public void setModel(Model jenaModel) {
		this.jenaModel = jenaModel;
	}

	/**
	 * Gets the model that the engine reads and changes.
	 *
	 * @return the model, or null when none is set
	 */
	public Model getJenaModel() {
		return this.jenaModel;
	}

	/**
	 * Returns {@code JENA}, the type of a database that Jena reads.
	 */
	@Override
	public DATABASE_TYPE getDatabaseType() {
		return DATABASE_TYPE.JENA;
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
	 * Always returns null, because this engine does not look up the instances of a
	 * type.
	 */
	@Override
	public Vector<Object> getEntityOfType(String sparqlQuery) {
		// TODO: Don't return null
		return null;
	}

	/**
	 * Always returns true, because there is no connection to open.
	 */
	@Override
	public boolean isConnected() {
		return true;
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
	 * Does nothing, because the database has no files to delete.
	 */
	@Override
	public void delete() {
	}

	/**
	 * Returns false, because the database is only in memory.
	 */
	@Override
	public boolean holdsFileLocks() {
		return false;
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
	 * Adds many statements and commits them, each given as
	 * {@code {subject, predicate, object, isUri}}. The model needs transactions,
	 * see {@link #commit()}.
	 */
	@Override
	public void bulkInsert(List<Object[]> args) {
		for (Object[] obj : args) {
			processStatement(obj, true);
		}
		this.commit();
	}

	/**
	 * Removes many statements and commits, each given as
	 * {@code {subject, predicate, object, isUri}}. The model needs transactions,
	 * see {@link #commit()}.
	 */
	@Override
	public void bulkRemoval(List<Object[]> args) {
		for (Object[] obj : args) {
			processStatement(obj, false);
		}
		this.commit();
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
	 * Does nothing. The model that the engine is given decides whether statements
	 * are inferred.
	 */
	@Override
	public void infer() throws Exception {
	}

	/**
	 * Does nothing, because the database has no file.
	 */
	@Override
	public void exportDB() throws Exception {
	}

}
