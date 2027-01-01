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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.Vector;

import org.apache.commons.io.FileUtils;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.SemossUnitTest;
import prerna.engine.api.IDatabaseEngine;
import prerna.util.Constants;

/**
 * Tests {@link RDFFileRDF4JEngine} on a small RDF/XML file with two movies.
 */
public class RDFFileRDF4JEngineUnitTests extends SemossUnitTest {

	private RDFFileRDF4JEngine engine;

	/**
	 * Writes the file with the two movies to the temp folder and opens the engine
	 * on it.
	 *
	 * @throws Exception if the file cannot be written or opened
	 */
	@BeforeEach
	void setUp() throws Exception {
		FileUtils.cleanDirectory(tempDir.toFile());

		engine = new RDFFileRDF4JEngine();

		Path rdf = tempDir.resolve("rdf.owl");
		Files.createDirectories(rdf.getParent());
		URI uri = rdf.toUri();
		String baseUri = uri.toString();
		String rdfPath = rdf.toAbsolutePath().toString();

		Files.createFile(rdf);

		String[] rdfLines = { "<?xml version=\"1.0\"?>", "<rdf:RDF",
				"    xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\"",
				"    xmlns:ex=\"http://example.org/movies#\"", "    xmlns:xsd=\"http://www.w3.org/2001/XMLSchema#\">",
				"", "    <rdf:Description rdf:about=\"http://example.org/movies#Movie1\">",
				"        <ex:title>Inception</ex:title>",
				"        <ex:length rdf:datatype=\"http://www.w3.org/2001/XMLSchema#integer\">148</ex:length>",
				"        <ex:rating rdf:datatype=\"http://www.w3.org/2001/XMLSchema#double\">8.8</ex:rating>",
				"        <ex:aspectRatio rdf:datatype=\"http://www.w3.org/2001/XMLSchema#float\">2.39</ex:aspectRatio>",
				"        <ex:isAvailable rdf:datatype=\"http://www.w3.org/2001/XMLSchema#boolean\">true</ex:isAvailable>",
				"        <ex:releaseDate rdf:datatype=\"http://www.w3.org/2001/XMLSchema#date\">2010-07-16</ex:releaseDate>",
				"        <ex:lastScreening rdf:datatype=\"http://www.w3.org/2001/XMLSchema#dateTime\">2023-10-01T20:00:00</ex:lastScreening>",
				"    </rdf:Description>", "", "    <rdf:Description rdf:about=\"http://example.org/movies#Movie2\">",
				"        <ex:title>The Matrix</ex:title>",
				"        <ex:length rdf:datatype=\"http://www.w3.org/2001/XMLSchema#integer\">136</ex:length>",
				"        <ex:rating rdf:datatype=\"http://www.w3.org/2001/XMLSchema#double\">8.7</ex:rating>",
				"        <ex:aspectRatio rdf:datatype=\"http://www.w3.org/2001/XMLSchema#float\">2.35</ex:aspectRatio>",
				"        <ex:isAvailable rdf:datatype=\"http://www.w3.org/2001/XMLSchema#boolean\">false</ex:isAvailable>",
				"        <ex:releaseDate rdf:datatype=\"http://www.w3.org/2001/XMLSchema#date\">1999-03-31</ex:releaseDate>",
				"        <ex:lastScreening rdf:datatype=\"http://www.w3.org/2001/XMLSchema#dateTime\">2023-09-15T18:30:00</ex:lastScreening>",
				"    </rdf:Description>", "", "</rdf:RDF>" };

		List<String> lines = Arrays.asList(rdfLines);

		Files.write(rdf, lines);

		Properties props = new Properties();
		props.setProperty(Constants.ENGINE, "engine-01");
		props.setProperty(Constants.ENGINE_ALIAS, "ea");
		props.setProperty(Constants.RDF_FILE_NAME, rdfPath);
		props.setProperty(Constants.RDF_FILE_PATH, rdfPath);
		props.setProperty(Constants.RDF_FILE_BASE_URI, baseUri);
		props.setProperty(Constants.RDF_FILE_TYPE, "RDF/XML");

		// only the query for the instances of a type uses this setting, and no test
		// here needs its result
		String typeQuery = "";
		props.setProperty(Constants.TYPE_QUERY, "");

		engine.setBasic(true);

		engine.open(props);
	}

	/**
	 * An engine that was opened is connected.
	 */
	@Test
	void testOpen() {
		// Open is called in before each. Make sure its connected
		assertTrue(engine.isConnected());
	}

	/**
	 * Closing the engine also closes its connection.
	 */
	@Test
	void testClose() throws IOException, RepositoryException {
		engine.close();
		assertFalse(engine.isConnected());
		assertFalse(engine.getRc().isOpen());
	}

	/**
	 * Reloading the file leaves the engine connected on an open connection.
	 */
	@Test
	void testReopen() throws Exception {
		engine.reloadFile();
		assertTrue(engine.isConnected());
		assertTrue(engine.getRc().isOpen());
	}

	/**
	 * A SELECT query returns the asked columns of both movies.
	 */
	@Test
	void testExecQuery() throws QueryEvaluationException {
		String query = "PREFIX ex: <http://example.org/movies#>\n" + "\n" + "SELECT ?title ?length\n" + "WHERE {\n"
				+ "  ?movie ex:title ?title ;\n" + "         ex:length ?length .\n" + "}";

		TupleQueryResult tqr = (TupleQueryResult) engine.execQuery(query);

		assertEquals(2, tqr.getBindingNames().size());
		assertTrue(tqr.getBindingNames().contains("title"));
		assertTrue(tqr.getBindingNames().contains("length"));
		assertTrue(tqr.hasNext());

		BindingSet bs = tqr.next();

		assertEquals("\"Inception\"", bs.getBinding("title").getValue().toString());
		assertEquals("148", bs.getBinding("length").getValue().stringValue());

		bs = tqr.next();
		assertEquals("\"The Matrix\"", bs.getBinding("title").getValue().toString());
		assertEquals("136", bs.getBinding("length").getValue().stringValue());
	}

	/**
	 * An ASK query returns true when the file has a matching movie.
	 */
	@Test
	void testExecQueryBoolean() {
		String query = "PREFIX ex: <http://example.org/movies#>\n" + "\n" + "ASK WHERE {\n"
				+ "  ?movie ex:title \"Inception\" ;\n" + "         ex:length 148 .\n" + "}";

		Boolean result = (Boolean) engine.execQuery(query);

		assertTrue(result);
	}

	/**
	 * The engine reports the database type RDF4J.
	 */
	@Test
	void testGetDatabaseType() {
		assertEquals(IDatabaseEngine.DATABASE_TYPE.RDF4J, engine.getDatabaseType());
	}

	/**
	 * A clean select returns one value for each row of the query.
	 */
	@Test
	void testGetCleanSelect() {
		String query = "PREFIX ex: <http://example.org/movies#>\n" + "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n"
				+ "\n" + "SELECT ?title ?length ?rating ?aspectRatio ?isAvailable ?releaseDate ?lastScreening\n"
				+ "WHERE {\n" + "  ?movie ex:title ?title ;\n" + "         ex:length ?length ;\n"
				+ "         ex:rating ?rating ;\n" + "         ex:aspectRatio ?aspectRatio ;\n"
				+ "         ex:isAvailable ?isAvailable ;\n" + "         ex:releaseDate ?releaseDate ;\n"
				+ "         ex:lastScreening ?lastScreening .\n" + "}";

		Vector<Object> result = engine.getCleanSelect(query);

		// one value for each movie. A clean select reads only the variable with the
		// name entity, and this query has none, so both values are the text null.
		assertEquals(2, result.size());
	}

	/**
	 * Asking for the instances of a type throws nothing when the smss has an empty
	 * type query.
	 */
	@Test
	void testGetEntityOfType() {
		String type = "integer";

		Vector<Object> result = engine.getEntityOfType(type);
	}

	/**
	 * A statement that is added is found by a query.
	 */
	@Test
	void testAddStatement() {
		String subject = "http://example.org/movies#Movie1";
		String predicate = "http://example.org/movies#title";
		String object = "Men In Black 2";
		// false stores the object as a text value and not as a URI
		Boolean concept = false;

		Object[] args = { subject, predicate, object, concept };

		engine.addStatement(args);

		String query = "PREFIX ex: <http://example.org/movies#>\n" + "\n" + "ASK WHERE {\n"
				+ "  ?movie ex:title \"Men In Black 2\"  .\n" + "}";

		Boolean result = (Boolean) engine.execQuery(query);
		assertTrue(result);
	}

	/**
	 * A statement that is removed is not found by a query.
	 */
	@Test
	void testRemoveStatement() {
		String subject = "http://example.org/movies#Movie1";
		String predicate = "http://example.org/movies#title";
		String object = "Inception";
		// false reads the object as a text value and not as a URI
		Boolean concept = false;

		Object[] args = { subject, predicate, object, concept };

		engine.removeStatement(args);

		String query = "PREFIX ex: <http://example.org/movies#>\n" + "\n" + "ASK WHERE {\n"
				+ "  ?movie ex:title \"Inception\"  .\n" + "}";

		Boolean result = (Boolean) engine.execQuery(query);
		assertFalse(result);
	}

	/**
	 * The triples of an insert query are found by a query that runs after it.
	 */
	@Test
	void testInsertData() {
		String insertQuery = "PREFIX ex: <http://example.org/movies#>\n"
				+ "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n" + "\n" + "INSERT DATA {\n"
				+ "  <http://example.org/movies#Movie3> \n" + "    ex:title \"Interstellar\" ;\n"
				+ "    ex:length \"169\"^^xsd:integer ;\n" + "    ex:rating \"8.6\"^^xsd:double ;\n"
				+ "    ex:aspectRatio \"2.39\"^^xsd:float ;\n" + "    ex:isAvailable \"true\"^^xsd:boolean ;\n"
				+ "    ex:releaseDate \"2014-11-07\"^^xsd:date ;\n"
				+ "    ex:lastScreening \"2023-10-10T19:00:00\"^^xsd:dateTime .\n" + "}";

		engine.insertData(insertQuery);

		String query = "PREFIX ex: <http://example.org/movies#>\n" + "\n" + "ASK WHERE {\n"
				+ "  ?movie ex:title \"Interstellar\"  .\n" + "}";

		Boolean result = (Boolean) engine.execQuery(query);
		assertTrue(result);
	}

	/**
	 * Deleting the file of the engine removes it from the disk.
	 */
	@Test
	void testDeleteFile() throws IOException {
		assertTrue(Files.exists(Paths.get(engine.getFilePath())));
		engine.deleteFile();
		assertFalse(Files.exists(Paths.get(engine.getFilePath())));
	}

}
