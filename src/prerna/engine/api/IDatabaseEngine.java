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
package prerna.engine.api;

import java.time.ZoneId;
import java.util.Properties;
import java.util.Vector;

import prerna.auth.AccessPermissionEnum;
import prerna.engine.impl.owl.OWLEngineFactory;
import prerna.logging.IgnoreEngineLogging;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.util.Constants;

/**
 * Describes what every database engine can do: run queries, change data, and
 * create the wrappers that read its results. Code works with this interface, so
 * it does not have to know which kind of database it has.
 * <p>
 * The {@code create...Wrapper} methods connect an engine to
 * {@code WrapperManager}, which runs the queries of the platform. An engine
 * overrides the methods for the ways it can be read. The others keep the
 * default, which throws an {@link UnsupportedOperationException}. A new engine
 * needs at least {@link #createRawSelectWrapper()} or
 * {@link #createRawSelectWrapper(SelectQueryStruct)} for its data to be read.
 */
public interface IDatabaseEngine extends IExplorable, IEngine {

	/**
	 * The kinds of database. An engine returns its own kind from
	 * {@link IDatabaseEngine#getDatabaseType()}. Every engine that uses the RDF4J
	 * library returns {@code RDF4J}. {@code SESAME} is for the engines that use the
	 * older Sesame library, which are not in this project. A check that means any
	 * RDF database uses {@link IRDFDatabase#isRDFDbType(DATABASE_TYPE)}.
	 */
	enum DATABASE_TYPE {
		JENA, JENA_TDB, RDF4J, // rdf
		@Deprecated
		SESAME, // legacy rdf
		TINKER, // graph
		RDBMS, // rdbms
		R, // csv as r
		JMES_API, JSON, JSON2, WEB, // json + html
		@Deprecated
		IMPALA
	};

	/**
	 * The changes that {@link IDatabaseEngine#doAction(ACTION_TYPE, Object[])} can
	 * make. Each one belongs to one kind of database.
	 */
	enum ACTION_TYPE {
		ADD_STATEMENT, // this is for rdf
		REMOVE_STATEMENT, // this is for rdf
		BULK_INSERT, // this is for rdbms
		VERTEX_UPSERT, // this is for tinker
		EDGE_UPSERT // this is for tinker
	};

	/**
	 * Runs a query on the database and returns its result in the form of that
	 * database. The query must be in the language of the engine, for example SQL or
	 * SPARQL.
	 * <p>
	 * The form of the result depends on the engine: a relational engine returns a
	 * map with the JDBC statement and result set, an RDF engine returns the result
	 * object of its library, and a JSON engine returns a map with the headers,
	 * types and data. Most code does not call this method. It uses
	 * {@code WrapperManager}, whose wrappers read each form in the same way and
	 * close it.
	 *
	 * @param query the query, in the language of the engine
	 * @return the result in the form of the engine, or null when the engine does
	 *         not run queries as text, or logs a query that fails and does not
	 *         throw
	 * @throws Exception if the query cannot run
	 */
	@EngineAccess(value = AccessPermissionEnum.READ_ONLY, projectCode = AccessPermissionEnum.EDIT)
	Object execQuery(String query) throws Exception;

	/**
	 * Runs a query that adds data to the database. The query must be in the
	 * language of the engine, for example a SQL or SPARQL insert.
	 *
	 * @param query the insert query
	 * @throws Exception if the query cannot run
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	void insertData(String query) throws Exception;

	/**
	 * Runs a query that removes data from the database. The query must be in the
	 * language of the engine, for example a SQL or SPARQL delete.
	 *
	 * @param query the delete query
	 * @throws Exception if the query cannot run
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	void removeData(String query) throws Exception;

	/**
	 * Commits the active transaction, which ends it. A graph engine writes its
	 * graph to its file here. An engine that has nothing to commit does nothing.
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	void commit();

	/**
	 * Gets the type of the database. The database type is often used to determine
	 * what API to use while running queries against the database.
	 * 
	 * @return the type of the database
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	DATABASE_TYPE getDatabaseType();

	/**
	 * Finds every instance of a type, for example all the titles in the data for
	 * the type {@code Title}.
	 *
	 * @param type the type, as its full URI
	 * @return the instances, or null when the engine does not support this or its
	 *         query fails
	 */
	@Deprecated
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	Vector<Object> getEntityOfType(String type);

	/**
	 * Checks whether the engine is connected to its data store. The connection
	 * becomes true when {@link #open(String)} is called and the connection becomes
	 * false when {@link #close()} is called. An engine that does not keep track of
	 * its connection always returns false.
	 *
	 * @return true if the engine is connected to its data store and false if it is
	 *         not
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	boolean isConnected();

	/**
	 * Makes one change to the data. The kind of change decides which arguments it
	 * needs and what it returns. For example, {@link ACTION_TYPE#ADD_STATEMENT}
	 * takes the arguments of {@link IRDFDatabase#addStatement(Object[])}.
	 *
	 * @param actionType the kind of change
	 * @param args       the arguments of the change, in the order that its kind
	 *                   needs
	 * @return the result of the change, or null when it has none or fails
	 */
	@EngineAccess(AccessPermissionEnum.EDIT)
	Object doAction(IDatabaseEngine.ACTION_TYPE actionType, Object[] args);

	/**
	 * Gets the names of the user defined functions of the database, which its
	 * {@code UDF} setting lists with a semicolon between them.
	 *
	 * @return the names, or null when the setting is missing
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	String[] getUDF();

	/**
	 * Gets the factory that gives the reader and the writer of this database's
	 * metadata. The metadata is in the OWL file of the database, and holds its
	 * tables, columns, relations and data types. The reader answers the questions
	 * of {@link IExplorable}.
	 *
	 * @return the factory, or null when no OWL file is loaded
	 */
	@IgnoreEngineLogging
	@EngineAccess(value = AccessPermissionEnum.READ_ONLY, projectCode = AccessPermissionEnum.EDIT)
	OWLEngineFactory getOWLEngineFactory();

	/**
	 * Gets the time zone that the database stores its dates and times in, which is
	 * a setting of the database.
	 *
	 * @return the time zone, or null when the setting is missing or is not a time
	 *         zone
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	ZoneId getDatabaseZoneId();

	/**
	 * Checks whether the database is a big data engine. This is its
	 * {@link Constants#BIG_DATA_ENGINE} setting, and queries on it take that into
	 * account.
	 *
	 * @return true for a big data engine
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default boolean isBigData() {
		Properties smssProp = getSmssProp();
		return smssProp != null && Boolean.parseBoolean(smssProp.getProperty(Constants.BIG_DATA_ENGINE));
	}

	/**
	 * Creates the wrapper that reads the results of a query written in the language
	 * of the engine, as rows with clean and raw values. Each engine returns the
	 * wrapper that knows the result types of its own {@link #execQuery(String)}.
	 * <p>
	 * Each call returns a new wrapper with no engine or query set, and never null.
	 * {@code WrapperManager} sets both and runs it, so the wrapper reads through
	 * the engine it is given and never keeps one of its own.
	 * <p>
	 * The default throws an exception, for an engine that cannot be read from query
	 * text. A graph engine is one: it needs the query structure, so it only
	 * overrides {@link #createRawSelectWrapper(SelectQueryStruct)}.
	 *
	 * @return a new wrapper
	 * @throws UnsupportedOperationException if the engine cannot read query text
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default IRawSelectWrapper createRawSelectWrapper() {
		throw new UnsupportedOperationException(
				getClass().getName() + " does not support reading query text with a raw select wrapper");
	}

	/**
	 * Creates the wrapper that reads the results of a query structure, as rows with
	 * clean and raw values.
	 * <p>
	 * The default returns the wrapper for query text, because most engines turn the
	 * query structure into text and need nothing else to read the rows. An engine
	 * overrides this when its wrapper needs the query structure itself, for example
	 * to apply a limit that is not part of the query text.
	 *
	 * @param qs the query structure that the wrapper reads
	 * @return a new wrapper with no engine or query set, never null
	 * @throws UnsupportedOperationException if the engine has no wrapper for rows
	 */
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default IRawSelectWrapper createRawSelectWrapper(SelectQueryStruct qs) {
		return createRawSelectWrapper();
	}

	/**
	 * Creates the wrapper that reads a select query as statements with a value for
	 * each variable. It is the wrapper of {@code WrapperManager.getSWrapper}.
	 * <p>
	 * The default throws an exception. Only the relational engines and most of the
	 * RDF engines have this wrapper.
	 *
	 * @return a new wrapper with no engine or query set, never null
	 * @throws UnsupportedOperationException if the engine has no such wrapper
	 * @deprecated use {@link #createRawSelectWrapper()}
	 */
	@Deprecated
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default ISelectWrapper createSelectWrapper() {
		throw new UnsupportedOperationException(
				getClass().getName() + " does not support reading a select query as statements");
	}

	/**
	 * Creates the wrapper that reads a construct query as subject, predicate and
	 * object statements. It is the wrapper of {@code WrapperManager.getCWrapper}.
	 * <p>
	 * The default throws an exception. A construct query is a kind of SPARQL query,
	 * so only RDF engines can have this wrapper.
	 *
	 * @return a new wrapper with no engine or query set, never null
	 * @throws UnsupportedOperationException if the engine has no such wrapper
	 * @deprecated the platform does not use construct queries, and nothing replaces
	 *             this method
	 */
	@Deprecated
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default IConstructWrapper createConstructWrapper() {
		throw new UnsupportedOperationException(getClass().getName() + " does not support reading a construct query");
	}

	/**
	 * Creates the wrapper that reads a select query as subject, predicate and
	 * object statements. The columns of the query are the parts of the statements:
	 * the first three are the first statement, and in an RDF engine every next
	 * three are another one. It is the wrapper of
	 * {@code WrapperManager.getChWrapper}.
	 * <p>
	 * The default throws an exception. Only the relational engines and most of the
	 * RDF engines have this wrapper.
	 *
	 * @return a new wrapper with no engine or query set, never null
	 * @throws UnsupportedOperationException if the engine has no such wrapper
	 * @deprecated use {@link #createRawSelectWrapper()}
	 */
	@Deprecated
	@IgnoreEngineLogging
	@EngineAccess(AccessPermissionEnum.READ_ONLY)
	default IConstructWrapper createSelectAsConstructWrapper() {
		throw new UnsupportedOperationException(
				getClass().getName() + " does not support reading a select query as a construct query");
	}
}
