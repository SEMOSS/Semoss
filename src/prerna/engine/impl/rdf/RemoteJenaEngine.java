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
import java.util.ArrayList;
import java.util.Hashtable;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.StringTokenizer;
import java.util.Vector;

import org.apache.jena.query.Query;
import org.apache.jena.query.QueryExecution;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.QuerySolution;
import org.apache.jena.query.ResultSet;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.sparql.exec.http.QueryExecutionHTTP;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IConstructWrapper;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.api.ISelectWrapper;
import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.SmssUtilities;
import prerna.rdf.engine.wrappers.JenaConstructWrapper;
import prerna.rdf.engine.wrappers.JenaSelectCheater;
import prerna.rdf.engine.wrappers.JenaSelectWrapper;
import prerna.rdf.engine.wrappers.RawJenaSelectWrapper;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Runs SPARQL, the query language of RDF, on a remote database. Each query is
 * sent over HTTP to the address that the {@code SPARQL_QUERY_ENDPOINT} setting
 * gives. The remote database cannot be changed from here.
 */
public class RemoteJenaEngine extends AbstractDatabaseEngine {

	private static final Logger classLogger = LogManager.getLogger(RemoteJenaEngine.class.getName());

	/** Closed with the engine. Queries do not read it. */
	Model jenaModel = null;
	/** The address that queries are sent to. */
	String serviceURI = null;
	boolean connected = false;

	/**
	 * Closes the OWL database of the engine and the model. There is no connection
	 * to close, because each query opens its own.
	 */
	@Override
	public void close() throws IOException {
		super.close();
		jenaModel.close();
		classLogger.info("Closed the database {}", SmssUtilities.getUniqueName(this.engineName, this.engineId));
	}

	/**
	 * Sends a SPARQL query to the remote database. The type of the result depends
	 * on the kind of query: a {@link ResultSet} for SELECT, a {@link Model} for
	 * CONSTRUCT, and a Boolean for ASK. A query that fails throws the exception of
	 * Jena.
	 *
	 * @param query the SPARQL query
	 * @return the result, or null for any other kind of query, such as DESCRIBE
	 */
	@Override
	public Object execQuery(String query) {
		// the query is parsed here only to find out which kind it is
		Query q2 = QueryFactory.create(query);

		// URL_PARAM lists the names of other settings, with a semicolon between them.
		// Each one is added to the address with its value: "a;b" becomes ?a=1&b=2.
		String finalUrl = this.serviceURI;
		String params = smssProp.getProperty(Constants.URL_PARAM);
		StringTokenizer paramTokens = new StringTokenizer(params, ";");
		if (paramTokens.hasMoreTokens()) {
			String token = paramTokens.nextToken();
			finalUrl += "?" + token + "=" + smssProp.getProperty(token);
		}
		while (paramTokens.hasMoreTokens()) {
			String token = paramTokens.nextToken();
			finalUrl += "&" + token + "=" + smssProp.getProperty(token);
		}

		QueryExecution qexec = QueryExecutionHTTP.service(finalUrl).query(query).build();
		// each kind of query has its own method to run it
		if (q2.isSelectType()) {
			ResultSet rs = qexec.execSelect();
			return rs;
		} else if (q2.isConstructType()) {
			Model resultModel = qexec.execConstruct();
			classLogger.info("Ran the CONSTRUCT query {} on the remote database", Utility.cleanLogString(query));
			return resultModel;
		} else if (q2.isAskType()) {
			Boolean bool = qexec.execAsk();
			classLogger.info("Ran the ASK query {} on the remote database", Utility.cleanLogString(query));
			return bool;
		}

		return null;
	}

	/**
	 * Does nothing, because the remote database cannot be changed from here.
	 */
	@Override
	public void insertData(String query) {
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
		Iterator varIterator = rs.getResultVars().iterator();
		String varName = (String) varIterator.next();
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
	 */
	@Override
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
	 * Tells whether {@link #open(String)} was called. It stays true after
	 * {@link #close()}.
	 */
	@Override
	public boolean isConnected() {
		return connected;
	}

	/**
	 * Keeps the address of the remote database. It is read from the settings, which
	 * {@link #setSmssProp(java.util.Properties)} has to give the engine first. No
	 * request is sent yet.
	 *
	 * @param smssFilePath the path of the smss file, which is only remembered and
	 *                     not read
	 */
	@Override
	public void open(String smssFilePath) {
		setSmssFilePath(smssFilePath);
		this.serviceURI = smssProp.getProperty(Constants.SPARQL_QUERY_ENDPOINT);
		this.connected = true;
	}

	/**
	 * Does nothing, because the remote database cannot be changed from here.
	 */
	@Override
	public void removeData(String query) {
		insertData(query);

	}

	/**
	 * Does nothing, because the remote database cannot be changed from here.
	 */
	@Override
	public void commit() {
	}

	/**
	 * Deletes nothing, because the remote database cannot be changed from here.
	 * This is logged.
	 */
	@Override
	public void delete() {
		classLogger.info("Cannot delete remote engine");
	}

	/**
	 * Returns false, because the database is not on this server.
	 */
	@Override
	public boolean holdsFileLocks() {
		return false;
	}
}
