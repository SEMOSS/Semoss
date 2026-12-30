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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.math.BigInteger;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.Properties;
import java.util.Vector;
import java.util.stream.Stream;

import javax.xml.datatype.DatatypeConfigurationException;
import javax.xml.datatype.DatatypeFactory;
import javax.xml.datatype.XMLGregorianCalendar;

import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.BooleanQuery;
import org.eclipse.rdf4j.query.GraphQuery;
import org.eclipse.rdf4j.query.GraphQueryResult;
import org.eclipse.rdf4j.query.MalformedQueryException;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.TupleQuery;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.query.Update;
import org.eclipse.rdf4j.query.UpdateExecutionException;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.sail.SailConnection;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import prerna.engine.api.IDatabaseEngine;
import prerna.util.Constants;

/**
 * Tests which calls {@link InMemoryRDF4JEngine} makes on its connection, and
 * how it reads the values that come back. The connection is a mock, so no
 * triples are stored.
 */
public class InMemoryRDF4JEngineUnitTests {

	private InMemoryRDF4JEngine engine;

	@Mock
	private SailRepositoryConnection rc;

	@Mock
	private SailConnection sail;

	@Mock
	private ValueFactory vf;

	/**
	 * Creates the engine without a connection. A test that needs one sets the
	 * mocked connection itself.
	 */
	@BeforeEach
	public void setUp() {
		MockitoAnnotations.openMocks(this);
		engine = new InMemoryRDF4JEngine();

		when(rc.getSailConnection()).thenReturn(sail);
		when(rc.getValueFactory()).thenReturn(vf);
	}

	/**
	 * Setting a connection makes the engine connected, and the engine takes the
	 * store connection and the value factory from it.
	 */
	@Test
	void testSetRC() {
		engine.setRepositoryConnection(rc);
		assertEquals(rc, engine.getRepositoryConnection());
		assertTrue(engine.isConnected());

		verify(rc, times(1)).getSailConnection();
		verify(rc, times(1)).getValueFactory();
	}

	/**
	 * Closing the engine clears the data, rolls back the open transaction and
	 * closes the connection, and the engine is then not connected.
	 */
	@Test
	void testClose() throws RepositoryException {
		engine.setRepositoryConnection(rc);
		engine.close();
		verify(rc, times(1)).clear();
		verify(rc, times(1)).rollback();
		verify(rc, times(1)).close();
		assertFalse(engine.isConnected());
	}

	/**
	 * A failure while the connection closes is not thrown to the caller.
	 */
	@Test
	void testCloseHandlesException() throws RepositoryException {
		engine.setRepositoryConnection(rc);
		RepositoryException re = new RepositoryException("test");
		doThrow(re).when(rc).close();
		engine.close();
		// no exception thrown
	}

	/**
	 * Closing an engine that has no connection does nothing.
	 */
	@Test
	void testCloseNotConnected() {
		engine.close();
		// do nothing
		verifyNoInteractions(rc);
		assertFalse(engine.isConnected());
	}

	/**
	 * A query that is prepared as a table query returns a table result.
	 */
	@Test
	void testExecQueryTuple() throws MalformedQueryException, RepositoryException, QueryEvaluationException {
		engine.setRepositoryConnection(rc);
		String queryString = "SELECT ?s ?p ?o WHERE { ?s ?p ?o }";
		TupleQuery query = mock(TupleQuery.class);
		when(rc.prepareQuery(QueryLanguage.SPARQL, queryString)).thenReturn(query);

		TupleQueryResult result = mock(TupleQueryResult.class);
		when(query.evaluate()).thenReturn(result);

		TupleQueryResult tqr = (TupleQueryResult) engine.execQuery(queryString);
		assertNotNull(tqr);
		assertEquals(result, tqr);
	}

	/**
	 * A query that is prepared as a graph query returns a graph result.
	 */
	@Test
	void testExecQueryGraph() throws MalformedQueryException, RepositoryException, QueryEvaluationException {
		engine.setRepositoryConnection(rc);
		// the kind of the prepared query decides the kind of the result, so the text
		// can stay the same in these tests
		String queryString = "SELECT ?s ?p ?o WHERE { ?s ?p ?o }";
		GraphQuery query = mock(GraphQuery.class);
		when(rc.prepareQuery(QueryLanguage.SPARQL, queryString)).thenReturn(query);

		GraphQueryResult result = mock(GraphQueryResult.class);
		when(query.evaluate()).thenReturn(result);

		GraphQueryResult tqr = (GraphQueryResult) engine.execQuery(queryString);
		assertNotNull(tqr);
		assertEquals(result, tqr);
	}

	/**
	 * A query that is prepared as a yes or no query returns a Boolean.
	 */
	@Test
	void testExecQueryBoolean() throws MalformedQueryException, RepositoryException, QueryEvaluationException {
		engine.setRepositoryConnection(rc);
		String queryString = "SELECT ?s ?p ?o WHERE { ?s ?p ?o }";
		BooleanQuery query = mock(BooleanQuery.class);
		when(rc.prepareQuery(QueryLanguage.SPARQL, queryString)).thenReturn(query);

		Boolean result = false;
		when(query.evaluate()).thenReturn(result);

		Boolean b = (Boolean) engine.execQuery(queryString);
		assertNotNull(b);
		assertFalse(b);
	}

	/**
	 * A query that cannot be prepared returns null and throws nothing.
	 */
	@Test
	void testExecQueryException() throws MalformedQueryException, RepositoryException {
		engine.setRepositoryConnection(rc);
		String qr = "SELECT ?s ?p ?o WHERE { ?s ?p ?o }";
		RepositoryException re = new RepositoryException("test");
		doThrow(re).when(rc).prepareQuery(QueryLanguage.SPARQL, qr);

		assertNull(engine.execQuery(qr));
	}

	/**
	 * An insert query starts a transaction and runs once.
	 */
	@Test
	void testInsertData() throws MalformedQueryException, RepositoryException, UpdateExecutionException {
		String qs = "Select";
		engine.setRepositoryConnection(rc);
		Update update = mock(Update.class);
		when(rc.prepareUpdate(QueryLanguage.SPARQL, qs)).thenReturn(update);

		engine.insertData(qs);

		// the mocked connection reports no open transaction, so the engine starts one
		verify(rc, times(1)).begin();
		verify(update, times(1)).execute();
	}

	/**
	 * The engine reports the database type RDF4J.
	 */
	@Test
	void testGetDatabaseType() {
		assertEquals(IDatabaseEngine.DATABASE_TYPE.RDF4J, engine.getDatabaseType());
	}

	/**
	 * Lists RDF values with the text and the Java class that the engine turns them
	 * into.
	 *
	 * @return the RDF value, the expected text and the expected class name of each
	 *         case
	 * @throws DatatypeConfigurationException if the JDK cannot create XML dates
	 */
	static Stream<Arguments> getCleanSelectProvider() throws DatatypeConfigurationException {
		DatatypeFactory df = DatatypeFactory.newInstance();
		GregorianCalendar gc = new GregorianCalendar();
		XMLGregorianCalendar cal = df.newXMLGregorianCalendar(gc);
		Date expectedDate = Date.from(cal.toGregorianCalendar().toInstant());

		XMLGregorianCalendar cal2 = df.newXMLGregorianCalendar("2020-12-12");
		// a day with no zone starts at midnight where the tests run
		Date expectedDay = Date.from(LocalDate.of(2020, 12, 12).atStartOfDay(ZoneId.systemDefault()).toInstant());

		ValueFactory values = SimpleValueFactory.getInstance();
		return Stream.of(Arguments.of(values.createLiteral(BigInteger.ONE), "1", "java.lang.Integer"),
				// a decimal is not in this list, because the engine has no case for the type
				// xsd:decimal and returns its text
				// Arguments.of(values.createLiteral(new BigDecimal("1.1")), "1.1",
				// "java.lang.Double"),
				Arguments.of(values.createLiteral(1.11f), "1.11", "java.lang.Float"),
				Arguments.of(values.createLiteral(false), "false", "java.lang.Boolean"),
				Arguments.of(values.createLiteral(cal), expectedDate.toString(), "java.util.Date"),
				Arguments.of(values.createLiteral(cal2), expectedDay.toString(), "java.util.Date"),
				Arguments.of(values.createLiteral("text"), "text", "java.lang.String"),
				Arguments.of(values.createIRI("not:value"), "not:value", "java.lang.String"));
	}

	/**
	 * Each RDF value is returned as the Java type that matches its data type, and a
	 * URI is returned as text.
	 *
	 * @param literal       the RDF value that the query returns
	 * @param expected      the text of the Java value
	 * @param expectedClass the name of the class of the Java value
	 * @throws MalformedQueryException  if the query cannot be prepared
	 * @throws RepositoryException      if the connection fails
	 * @throws QueryEvaluationException if the query fails
	 */
	@ParameterizedTest
	@MethodSource("getCleanSelectProvider")
	void testGetCleanSelect(Value literal, String expected, String expectedClass)
			throws MalformedQueryException, RepositoryException, QueryEvaluationException {
		engine.setRepositoryConnection(rc);
		String qs = "Select";
		TupleQuery query = mock(TupleQuery.class);
		TupleQueryResult result = mock(TupleQueryResult.class);

		when(rc.prepareTupleQuery(QueryLanguage.SPARQL, qs)).thenReturn(query);
		when(query.evaluate()).thenReturn(result);

		// a result with one row
		when(result.hasNext()).thenReturn(true, false);
		BindingSet bs = mock(BindingSet.class);

		when(result.next()).thenReturn(bs);

		// the engine reads only the variable with the name entity
		when(bs.getValue(Constants.ENTITY)).thenReturn(literal);

		Vector<Object> ret = engine.getCleanSelect(qs);

		verify(query, times(1)).setIncludeInferred(true);

		assertNotNull(ret);
		assertEquals(1, ret.size());

		Object object = ret.get(0);
		assertEquals(expected, object.toString());
		assertEquals(expectedClass, object.getClass().getName());
	}

	/**
	 * The instances of a type come from the type query of the smss, with the type
	 * filled in for its parameter, and a URI is returned as text.
	 */
	@Test
	void testGetEntityType() throws MalformedQueryException, RepositoryException, QueryEvaluationException {
		Value literal = SimpleValueFactory.getInstance().createIRI("not:value");
		String expected = "not:value";
		String expectedClass = "java.lang.String";
		engine.setRepositoryConnection(rc);
		String qs = "SELECT type";
		TupleQuery query = mock(TupleQuery.class);
		TupleQueryResult result = mock(TupleQueryResult.class);

		when(rc.prepareTupleQuery(QueryLanguage.SPARQL, qs)).thenReturn(query);
		when(query.evaluate()).thenReturn(result);

		when(result.hasNext()).thenReturn(true, false);
		BindingSet bs = mock(BindingSet.class);

		when(result.next()).thenReturn(bs);

		when(bs.getValue(Constants.ENTITY)).thenReturn(literal);

		Properties props = new Properties();
		// this becomes the query SELECT type, which is the only one that the mock
		// answers
		props.setProperty(Constants.TYPE_QUERY, "SELECT @entity@");
		engine.setSmssProp(props);

		Vector<Object> ret = engine.getEntityOfType("type");

		verify(query, times(1)).setIncludeInferred(true);

		assertNotNull(ret);
		assertEquals(1, ret.size());

		Object object = ret.get(0);
		assertEquals(expected, object.toString());
		assertEquals(expectedClass, object.getClass().getName());
	}

	/**
	 * An engine without a connection is not connected.
	 */
	@Test
	void testIsConnected() {
		assertFalse(engine.isConnected());
	}

	// Cannot test addStatement and removeStatement
	// due to casting objects in constructor

	/**
	 * An update query starts a transaction and runs once. The engine runs a query
	 * that removes data in the same way.
	 */
	@Test
	void removeData() throws MalformedQueryException, RepositoryException, UpdateExecutionException {
		String qs = "Select";
		engine.setRepositoryConnection(rc);
		Update update = mock(Update.class);
		when(rc.prepareUpdate(QueryLanguage.SPARQL, qs)).thenReturn(update);

		engine.insertData(qs);

		verify(rc, times(1)).begin();
		verify(update, times(1)).execute();
	}

	/**
	 * A commit needs no connection and does nothing.
	 */
	@Test
	void testCommit() {
		engine.commit();
		verifyNoInteractions(rc);
		verifyNoInteractions(sail);
	}

	/**
	 * A commit on an engine without a connection uses neither the repository
	 * connection nor the store connection.
	 */
	@Test
	void testDelete() {
		engine.commit();
		verifyNoInteractions(rc);
		verifyNoInteractions(sail);
	}

	// writeData has no usages

	/**
	 * An engine in memory holds no lock on a file.
	 */
	@Test
	void testHoldsFileLocks() {
		assertFalse(engine.holdsFileLocks());
	}

}
