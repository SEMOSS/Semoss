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
package prerna.rdf.engine.wrappers;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.stream.Stream;

import org.apache.jena.query.Dataset;
import org.apache.jena.query.ReadWrite;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.tdb2.TDB2Factory;
import org.apache.jena.update.UpdateAction;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.algorithm.api.SemossDataType;
import prerna.date.SemossDate;
import prerna.engine.api.IConstructStatement;
import prerna.engine.api.IConstructWrapper;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.api.ISelectStatement;
import prerna.engine.api.ISelectWrapper;
import prerna.engine.impl.rdf.InMemoryJenaEngine;
import prerna.engine.impl.rdf.InMemoryRDF4JEngine;
import prerna.engine.impl.rdf.RDFJenaTDBEngine;
import prerna.usertracking.UserQueryTrackingThread;
import prerna.util.Constants;

/**
 * Tests the wrappers that read SPARQL results. Most tests run on RDF4J, on Jena
 * and on a Jena TDB database with the same triples, and expect the same answer
 * from each.
 */
class SparqlWrapperUnitTests {

	private static final String PREFIXES = """
			PREFIX x: <http://x/>
			PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
			""";
	/**
	 * The triples of every engine: a chain from a to d, a subject with a value of
	 * each data type, one with dates, and one that points to a node without a name.
	 */
	private static final String DATA = PREFIXES + """
			INSERT DATA {
				x:a x:next x:b ; x:name "first" .
				x:b x:next x:c ; x:name "second" .
				x:c x:next x:d .
				x:values x:text "N/A" ; x:tagged "hi"@en ; x:integer 7 ; x:int "8"^^xsd:int ;
					x:long "99999999999"^^xsd:long ; x:decimal 2.5 ; x:double "3.5"^^xsd:double ;
					x:float "0.5"^^xsd:float ; x:boolean true .
				x:dates x:day "2020-01-02"^^xsd:date ; x:zoned "2020-01-02T03:04:05+01:00"^^xsd:dateTime ;
					x:unzoned "2020-01-02T03:04:05"^^xsd:dateTime ; x:wrong "soon"^^xsd:dateTime .
				x:blank x:to [ x:name "unnamed" ] .
			}
			""";
	/** Reads the chain, which gives the three rows a to b, b to c and c to d. */
	private static final String CHAIN = PREFIXES + "SELECT ?s ?o WHERE { ?s x:next ?o } ORDER BY ?s";

	/**
	 * Creates an RDF4J engine in memory with the test triples.
	 *
	 * @return the engine
	 */
	private static InMemoryRDF4JEngine rdf4jEngine() {
		SailRepository repository = new SailRepository(new MemoryStore());
		InMemoryRDF4JEngine engine = spy(new InMemoryRDF4JEngine());
		engine.setRepositoryConnection(repository.getConnection());
		engine.insertData(DATA);
		return untracked(engine);
	}

	/**
	 * Creates a Jena engine in memory with the test triples.
	 *
	 * @return the engine
	 */
	private static InMemoryJenaEngine jenaEngine() {
		InMemoryJenaEngine engine = spy(new InMemoryJenaEngine());
		engine.setModel(ModelFactory.createDefaultModel());
		UpdateAction.parseExecute(DATA, engine.getJenaModel());
		return untracked(engine);
	}

	/**
	 * Creates a TDB engine with the test triples.
	 *
	 * @return the engine
	 * @throws IllegalStateException if the engine has no field for its dataset
	 */
	private static RDFJenaTDBEngine tdbEngine() {
		try {
			RDFJenaTDBEngine engine = spy(new RDFJenaTDBEngine());
			// the engine has no setter for its dataset, so a dataset in memory is set on
			// the private field
			Field dataset = RDFJenaTDBEngine.class.getDeclaredField("dataset");
			dataset.setAccessible(true);
			dataset.set(engine, TDB2Factory.createDataset());
			engine.insertData(DATA);
			return untracked(engine);
		} catch (ReflectiveOperationException e) {
			throw new IllegalStateException(e);
		}
	}

	/**
	 * Gives an engine an id whose queries are not tracked.
	 *
	 * @param <T>    the type of the engine
	 * @param engine a spy or mock of an engine
	 * @return the same engine
	 */
	private static <T extends IDatabaseEngine> T untracked(T engine) {
		when(engine.getEngineId()).thenReturn("test_" + Constants.OWL_ENGINE_SUFFIX);
		return engine;
	}

	/**
	 * Lists the engines whose rows can be read.
	 *
	 * @return one engine of each kind
	 */
	private static Stream<IDatabaseEngine> rawEngines() {
		return Stream.of(rdf4jEngine(), jenaEngine(), tdbEngine());
	}

	/**
	 * Lists the engines whose rows can also be read as statements, which a TDB
	 * engine does not support.
	 *
	 * @return one engine of each kind
	 */
	private static Stream<IDatabaseEngine> statementEngines() {
		return Stream.of(rdf4jEngine(), jenaEngine());
	}

	/**
	 * Runs a query on an engine.
	 *
	 * @param engine the engine
	 * @param query  the SPARQL query
	 * @return the wrapper on the first row
	 * @throws Exception if the query fails
	 */
	private static IRawSelectWrapper read(IDatabaseEngine engine, String query) throws Exception {
		return WrapperManager.getInstance().getRawWrapper(engine, query);
	}

	/**
	 * Reads the rows that are left in a wrapper.
	 *
	 * @param wrapper the wrapper
	 * @return the values of each row, with null for a missing value
	 */
	private static List<List<Object>> readRows(IRawSelectWrapper wrapper) {
		List<List<Object>> rows = new ArrayList<>();
		wrapper.forEachRemaining(row -> {
			List<Object> values = new ArrayList<>();
			for (Object value : row.getValues()) {
				values.add(value);
			}
			rows.add(values);
		});
		return rows;
	}

	/**
	 * Counts the rows of a query.
	 *
	 * @param engine the engine
	 * @param query  the SPARQL query
	 * @return the number of rows
	 * @throws Exception if the query fails
	 */
	private static long count(IDatabaseEngine engine, String query) throws Exception {
		// every count is recorded for user tracking, so a mock takes the place of the
		// thread that saves the record
		try (var trackers = mockConstruction(UserQueryTrackingThread.class);
				IRawSelectWrapper wrapper = read(engine, query)) {
			return wrapper.getNumRows();
		}
	}

	/**
	 * Reads the statements that are left in a wrapper.
	 *
	 * @param wrapper the wrapper
	 * @return the subject, predicate and object of each statement in one text
	 */
	private static List<String> readStatements(IConstructWrapper wrapper) {
		List<String> statements = new ArrayList<>();
		while (wrapper.hasNext()) {
			IConstructStatement statement = wrapper.next();
			statements.add(statement.getSubject() + " " + statement.getPredicate() + " " + statement.getObject());
		}
		return statements;
	}

	/**
	 * A reset starts at the first row again, both in the middle of the rows and
	 * after the last one.
	 *
	 * @param engine the engine to read
	 * @throws Exception if the query fails
	 */
	@ParameterizedTest(autoCloseArguments = false)
	@MethodSource("rawEngines")
	void rowsAreReadAgainAfterAReset(IDatabaseEngine engine) throws Exception {
		List<List<Object>> expected = List.of(List.of("a", "b"), List.of("b", "c"), List.of("c", "d"));
		try (IRawSelectWrapper wrapper = read(engine, CHAIN)) {
			assertArrayEquals(new String[] { "s", "o" }, wrapper.getHeaders());
			assertEquals("http://x/a", wrapper.next().getRawValues()[0].toString());
			wrapper.reset();
			assertEquals(expected, readRows(wrapper));
			// the end of the result stays the end
			assertFalse(wrapper.hasNext());
			wrapper.reset();
			assertEquals(expected, readRows(wrapper));
		}
	}

	/**
	 * A variable with the name of a table and a property gives a header with only
	 * the property, and a variable without a value is null.
	 *
	 * @param engine the engine to read
	 * @throws Exception if the query fails
	 */
	@ParameterizedTest(autoCloseArguments = false)
	@MethodSource("rawEngines")
	void aPropertyIsNamedWithoutItsTable(IDatabaseEngine engine) throws Exception {
		String query = PREFIXES
				+ "SELECT ?Item ?Item__Name WHERE { ?Item x:next ?n . OPTIONAL { ?Item x:name ?Item__Name } }"
				+ " ORDER BY ?Item";
		try (IRawSelectWrapper wrapper = read(engine, query)) {
			assertArrayEquals(new String[] { "Item", "Name" }, wrapper.getHeaders());
			List<List<Object>> rows = readRows(wrapper);
			assertEquals(List.of("a", "first"), rows.get(0));
			// a variable without a value is a missing value
			assertNull(rows.get(2).get(1));
		}
	}

	/**
	 * The type of a column is a number when the query calculates it with an
	 * aggregate, and text when it does not.
	 *
	 * @param engine the engine to read
	 * @throws Exception if the query fails
	 */
	@ParameterizedTest(autoCloseArguments = false)
	@MethodSource("rawEngines")
	void onlyAnAggregateIsReadAsANumber(IDatabaseEngine engine) throws Exception {
		String query = PREFIXES + "SELECT ?p (COUNT(?o) AS ?total) WHERE { ?s ?p ?o } GROUP BY ?p";
		try (IRawSelectWrapper wrapper = read(engine, query)) {
			assertArrayEquals(new SemossDataType[] { SemossDataType.STRING, SemossDataType.DOUBLE },
					wrapper.getTypes());
		}
	}

	/**
	 * Text, true and false, and each kind of number are read as Java values, and
	 * the language of a text is left out.
	 *
	 * @param engine the engine to read
	 * @throws Exception if the query fails
	 */
	@ParameterizedTest(autoCloseArguments = false)
	@MethodSource("rawEngines")
	void literalsAreReadAsTheirOwnValues(IDatabaseEngine engine) throws Exception {
		String query = PREFIXES + "SELECT ?text ?tagged ?boolean ?integer ?int ?long ?decimal ?double ?float WHERE {"
				+ " ?s x:text ?text ; x:tagged ?tagged ; x:boolean ?boolean ; x:integer ?integer ; x:int ?int ;"
				+ " x:long ?long ; x:decimal ?decimal ; x:double ?double ; x:float ?float }";
		try (IRawSelectWrapper wrapper = read(engine, query)) {
			List<Object> row = readRows(wrapper).getFirst();
			assertEquals(List.of("N/A", "hi", true), row.subList(0, 3));
			assertEquals(List.of(7L, 8L, 99999999999L),
					row.subList(3, 6).stream().map(value -> ((Number) value).longValue()).toList());
			assertEquals(List.of(2.5, 3.5, 0.5),
					row.subList(6, 9).stream().map(value -> ((Number) value).doubleValue()).toList());
		}
	}

	/**
	 * A date and time with a time zone is changed to UTC, one without a zone is
	 * read as UTC, and a text that is not a date is null.
	 */
	@Test
	void datesAreReadInUtc() throws Exception {
		String query = PREFIXES + "SELECT ?day ?zoned ?unzoned ?wrong WHERE {"
				+ " ?s x:day ?day ; x:zoned ?zoned ; x:unzoned ?unzoned ; x:wrong ?wrong }";
		try (IRawSelectWrapper wrapper = read(rdf4jEngine(), query)) {
			List<Object> row = readRows(wrapper).getFirst();
			assertEquals("2020-01-02", ((SemossDate) row.get(0)).getFormattedDate());
			assertEquals("2020-01-02 02:04:05", ((SemossDate) row.get(1)).getFormattedDate());
			assertEquals("2020-01-02 03:04:05", ((SemossDate) row.get(2)).getFormattedDate());
			assertNull(row.get(3));
		}
	}

	/**
	 * The number of rows follows the limit and the distinct of the query, works
	 * with a comment at its end, and is zero when nothing matches.
	 *
	 * @param engine the engine to read
	 * @throws Exception if a query fails
	 */
	@ParameterizedTest(autoCloseArguments = false)
	@MethodSource("rawEngines")
	void theRowsOfTheWholeQueryAreCounted(IDatabaseEngine engine) throws Exception {
		assertEquals(3, count(engine, CHAIN));
		assertEquals(2, count(engine, CHAIN + " LIMIT 2"));
		assertEquals(1, count(engine, PREFIXES + "SELECT DISTINCT ?p WHERE { ?s ?p ?o . FILTER(?p = x:next) }"));
		assertEquals(3, count(engine, "SELECT ?count WHERE { ?count <http://x/next> ?o } # each row"));
		assertEquals(0, count(engine, "SELECT ?s WHERE { ?s <http://x/none> ?o }"));
	}

	/**
	 * Counting the rows in the middle of a read does not move the read, and the
	 * count runs only once.
	 *
	 * @param engine the engine to read
	 * @throws Exception if the query fails
	 */
	@ParameterizedTest(autoCloseArguments = false)
	@MethodSource("rawEngines")
	void rowsAreCountedWhileTheyAreRead(IDatabaseEngine engine) throws Exception {
		try (var trackers = mockConstruction(UserQueryTrackingThread.class);
				IRawSelectWrapper wrapper = read(engine, CHAIN)) {
			wrapper.next();
			assertEquals(3, wrapper.getNumRows());
			assertEquals(6, wrapper.getNumRecords());
			assertEquals(2, readRows(wrapper).size());
			// the count is kept, so it is one query
			assertEquals(1, trackers.constructed().size());
		}
	}

	/**
	 * A count that fails is thrown to the caller and recorded as failed.
	 */
	@Test
	void aCountThatFailsIsThrownAndTracked() throws Exception {
		InMemoryRDF4JEngine engine = rdf4jEngine();
		try (var trackers = mockConstruction(UserQueryTrackingThread.class);
				IRawSelectWrapper wrapper = read(engine, CHAIN)) {
			when(engine.execQuery(anyString())).thenThrow(new IllegalStateException("closed"));
			assertThrows(IllegalStateException.class, wrapper::getNumRows);
			verify(trackers.constructed().getFirst()).setFailed();
		}
	}

	/**
	 * A TDB read ends its transaction after its last row, when its wrapper closes,
	 * and when its query fails. A transaction that another read started stays open.
	 */
	@Test
	void aTdbTransactionEndsWithItsRowsOrItsWrapper() throws Exception {
		RDFJenaTDBEngine engine = tdbEngine();
		Dataset dataset = engine.getDataset();
		try (IRawSelectWrapper wrapper = read(engine, CHAIN)) {
			assertTrue(dataset.isInTransaction());
			// a read inside another one leaves its transaction open
			try (IRawSelectWrapper inner = read(engine, CHAIN)) {
				assertEquals(3, readRows(inner).size());
			}
			assertTrue(dataset.isInTransaction());
			assertEquals(3, readRows(wrapper).size());
			assertFalse(dataset.isInTransaction());
		}
		read(engine, CHAIN).close();
		assertFalse(dataset.isInTransaction());
		assertEquals(3, engine.getCleanSelect(CHAIN).size());
		assertFalse(dataset.isInTransaction());
		assertThrows(RuntimeException.class, () -> engine.execQuery("not a query"));
		assertFalse(dataset.isInTransaction());

		// a query that fails leaves the transaction to the read that started it
		dataset.begin(ReadWrite.READ);
		assertThrows(RuntimeException.class, () -> engine.execQuery("not a query"));
		assertTrue(dataset.isInTransaction());
		dataset.end();
	}

	/**
	 * A statement has a value for every variable of the query: numbers are doubles,
	 * and a missing value is empty text.
	 *
	 * @param engine the engine to read
	 * @throws Exception if the query fails
	 */
	@ParameterizedTest(autoCloseArguments = false)
	@MethodSource("statementEngines")
	void aStatementHasAValueForEveryVariable(IDatabaseEngine engine) throws Exception {
		String query = PREFIXES
				+ "SELECT ?s ?s__integer ?s__text ?s__none WHERE { ?s x:integer ?s__integer ; x:text ?s__text ."
				+ " OPTIONAL { ?s x:none ?s__none } }";
		ISelectWrapper wrapper = WrapperManager.getInstance().getSWrapper(engine, query);
		String[] names = { "s", "s__integer", "s__text", "s__none" };
		assertArrayEquals(names, wrapper.getDisplayVariables());
		assertArrayEquals(names, wrapper.getPhysicalVariables());
		assertTrue(wrapper.hasNext());
		ISelectStatement statement = wrapper.next();
		assertEquals("values", statement.getVar("s"));
		assertEquals("http://x/values", statement.getRawVar("s").toString());
		assertEquals(7.0, statement.getVar("s__integer"));
		assertEquals("N/A", statement.getVar("s__text"));
		assertEquals("", statement.getVar("s__none"));
		assertFalse(wrapper.hasNext());
	}

	/**
	 * A statement of a construct query keeps its subject and predicate when its
	 * object is a node without a name.
	 */
	@Test
	void aConstructedStatementKeepsItsPredicate() {
		String query = PREFIXES + "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o . FILTER(?p = x:to) }";
		// InMemoryJenaEngine runs every query as a select, so the statements that Jena
		// would construct are supplied here
		Model statements = ModelFactory.createDefaultModel();
		statements.createResource("http://x/blank").addProperty(statements.createProperty("http://x/to"),
				statements.createResource());
		InMemoryJenaEngine jena = jenaEngine();
		doReturn(statements).when(jena).execQuery(query);

		for (IDatabaseEngine engine : List.of(rdf4jEngine(), jena)) {
			IConstructWrapper wrapper = WrapperManager.getInstance().getCWrapper(engine, query);
			assertTrue(wrapper.hasNext());
			IConstructStatement statement = wrapper.next();
			assertEquals("http://x/blank", statement.getSubject());
			assertEquals("http://x/to", statement.getPredicate());
			assertFalse(wrapper.hasNext());
		}
	}

	/**
	 * A select with six variables gives two statements for each row, and a
	 * statement without an object is left out.
	 *
	 * @param engine the engine to read
	 * @throws Exception if the query fails
	 */
	@ParameterizedTest(autoCloseArguments = false)
	@MethodSource("statementEngines")
	void everyThreeVariablesAreAStatement(IDatabaseEngine engine) throws Exception {
		String query = PREFIXES + "SELECT ?s ?p ?o ?s2 ?p2 ?o2 WHERE { VALUES ?p { x:next } VALUES ?p2 { x:name }"
				+ " ?s ?p ?o . OPTIONAL { ?s ?p2 ?o2 } BIND(?s AS ?s2) } ORDER BY ?s";
		// the last row has no name, so it is one statement
		List<String> statements = readStatements(WrapperManager.getInstance().getChWrapper(engine, query)).stream()
				.map(statement -> statement.replace("\"", "")).toList();
		assertEquals(List.of("http://x/a http://x/next http://x/b", "http://x/a http://x/name first",
				"http://x/b http://x/next http://x/c", "http://x/b http://x/name second",
				"http://x/c http://x/next http://x/d"), statements);
	}

	/**
	 * A row with two values gives a statement whose predicate is made from both
	 * values, and a second statement that makes that predicate a relationship.
	 *
	 * @param engine the engine to read
	 * @throws Exception if the query fails
	 */
	@ParameterizedTest(autoCloseArguments = false)
	@MethodSource("statementEngines")
	void aRowWithTwoValuesGetsItsOwnRelationship(IDatabaseEngine engine) throws Exception {
		assertEquals(
				List.of("http://x/c http://semoss.org/Relation/c:d http://x/d",
						"http://semoss.org/Relation/c:d http://www.w3.org/2000/01/rdf-schema#subPropertyOf"
								+ " http://semoss.org/ontologies/Relation"),
				readStatements(WrapperManager.getInstance().getChWrapper(engine,
						PREFIXES + "SELECT ?s ?o WHERE { ?s x:next ?o . FILTER(?s = x:c) }")));
	}

	/**
	 * A query for one variable cannot be read as statements, and the error names
	 * that variable.
	 *
	 * @param engine the engine to read
	 */
	@ParameterizedTest(autoCloseArguments = false)
	@MethodSource("statementEngines")
	void aQueryForOneVariableHasNoStatements(IDatabaseEngine engine) {
		String query = "SELECT ?s WHERE { ?s ?p ?o }";
		String message = assertThrows(IllegalArgumentException.class,
				() -> WrapperManager.getInstance().getChWrapper(engine, query)).getMessage();
		assertTrue(message.contains("[s]"), message);
	}

	/**
	 * A failure while the rows are read is thrown as it is, so it cannot be taken
	 * for the end of the rows.
	 *
	 * @param kind the kind of wrapper: raw, statement or construct
	 * @throws Exception if a mock cannot be set up
	 */
	@ParameterizedTest
	@ValueSource(strings = { "raw", "statement", "construct" })
	void aReadThatFailsIsNotTheEndOfTheRows(String kind) throws Exception {
		IDatabaseEngine engine = mock(IDatabaseEngine.class);
		TupleQueryResult result = mock(TupleQueryResult.class);
		QueryEvaluationException failure = new QueryEvaluationException("connection lost");
		when(result.getBindingNames()).thenReturn(List.of("s", "o"));
		when(result.hasNext()).thenThrow(failure);
		when(engine.execQuery("query")).thenReturn(result);
		var wrapper = switch (kind) {
		case "raw" -> new RawRDF4JSelectWrapper();
		case "statement" -> new RDF4JSelectWrapper();
		default -> new RDF4JSelectCheater();
		};
		wrapper.setEngine(engine);
		wrapper.setQuery("query");
		wrapper.execute();
		assertSame(failure, assertThrows(QueryEvaluationException.class, ((Iterator<?>) wrapper)::hasNext));
	}

	/**
	 * A query that cannot run is thrown by every kind of read, and the error names
	 * the engine.
	 *
	 * @param engine the engine to read
	 */
	@ParameterizedTest(autoCloseArguments = false)
	@MethodSource("statementEngines")
	void aQueryThatFailsIsNotAnEmptyResult(IDatabaseEngine engine) {
		WrapperManager manager = WrapperManager.getInstance();
		for (Executable read : List.<Executable>of(() -> manager.getRawWrapper(engine, "not a query"),
				() -> manager.getSWrapper(engine, "not a query"), () -> manager.getCWrapper(engine, "not a query"),
				() -> manager.getChWrapper(engine, "not a query"))) {
			String message = assertThrows(IllegalArgumentException.class, read).getMessage();
			assertTrue(message.contains(engine.getEngineId()), message);
		}
	}

	/**
	 * A wrapper that reads rows refuses the answer of a yes or no query, and the
	 * error names both kinds of result.
	 */
	@Test
	void aWrapperRefusesTheResultOfAnotherKindOfQuery() {
		String message = assertThrows(IllegalArgumentException.class, () -> read(rdf4jEngine(), "ASK { ?s ?p ?o }"))
				.getMessage();
		assertEquals("The query returns a Boolean, but RawRDF4JSelectWrapper reads a TupleQueryResult", message);
	}

	/**
	 * A read past the last statement fails.
	 */
	@Test
	void readingPastTheLastStatementIsRefused() {
		IConstructWrapper wrapper = WrapperManager.getInstance().getChWrapper(rdf4jEngine(),
				"SELECT ?s ?p ?o WHERE { ?s ?p ?o . FILTER(?p = <http://x/to>) }");
		wrapper.next();
		assertThrows(NoSuchElementException.class, wrapper::next);
	}

}
