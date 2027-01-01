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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Map;
import java.util.Properties;

import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.LinkedHashModel;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import prerna.date.SemossDate;
import prerna.engine.api.IRawSelectWrapper;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.Constants;

/**
 * What {@link RDFFileRDF4JEngine} reads from a file, returns from a query and
 * removes.
 */
class RDFFileRDF4JEngineStoreUnitTests {

	private static final String BASE = "http://semoss.org/ontologies";
	private static final String MOVIE = BASE + "/Concept/Movie";
	private static final String RELEASED = BASE + "/Relation/Contains/Released";

	@TempDir
	Path tempDir;

	/**
	 * Every RDF file type that an smss can name is read by the engine.
	 *
	 * @param fileType the file type in the smss
	 * @param format   the name of the RDF4J format that the file is written in
	 * @throws Exception if the file cannot be written or read
	 */
	@ParameterizedTest
	@CsvSource({ "RDF/XML, RDF/XML", "TURTLE, Turtle", "BINARY, BinaryRDF", "N3, N3", "NTRIPLES, N-Triples",
			"TRIG, TriG", "TRIX, TriX" })
	void everyFileTypeCanBeRead(String fileType, String format) throws Exception {
		ValueFactory values = SimpleValueFactory.getInstance();
		Model model = new LinkedHashModel();
		model.add(values.createIRI(MOVIE), values.createIRI(RELEASED), values.createLiteral("today"));
		Path file = tempDir.resolve("data.rdf");
		try (OutputStream out = Files.newOutputStream(file)) {
			// N3 has no writer and Turtle text is also valid N3
			Rio.write(model, out, formatNamed("N3".equals(format) ? "Turtle" : format));
		}

		RDFFileRDF4JEngine engine = open(file, fileType);

		assertTrue(engine.createBaseFilterHash().containsKey(MOVIE));
		engine.close();
	}

	/**
	 * The base filter values hold each subject, predicate and object, and a text
	 * value keeps its quotes.
	 */
	@Test
	void theFilterHashHoldsEveryValueOnce() throws Exception {
		RDFFileRDF4JEngine engine = open(null, "RDF/XML");
		engine.addStatement(new Object[] { MOVIE, RELEASED, "today", false });

		Map<String, String> hash = engine.createBaseFilterHash();

		assertEquals(MOVIE, hash.get(MOVIE));
		assertEquals(RELEASED, hash.get(RELEASED));
		assertEquals("\"today\"", hash.get("\"today\""));
		engine.close();
	}

	/**
	 * A date and time is read as the same moment in UTC.
	 *
	 * @param text the date and time as it is stored
	 * @throws Exception if the query fails
	 */
	@ParameterizedTest
	@CsvSource({ "2020-03-04T05:06:07.000Z", "2020-03-04T17:06:07Z" })
	void aDateTimeIsReadInUtc(String text) throws Exception {
		ValueFactory values = SimpleValueFactory.getInstance();
		RDFFileRDF4JEngine engine = open(null, "RDF/XML");
		engine.getRc().add(values.createIRI(MOVIE), values.createIRI(RELEASED),
				values.createLiteral(text, XSD.DATETIME));

		Object value = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine,
				"SELECT ?When WHERE { <" + MOVIE + "> <" + RELEASED + "> ?When }")) {
			assertTrue(wrapper.hasNext());
			value = wrapper.next().getValues()[0];
		}

		SemossDate expected = new SemossDate(ZonedDateTime.ofInstant(Instant.parse(text), ZoneId.of("UTC")),
				"yyyy-MM-dd HH:mm:ss");
		assertEquals(expected.getFormattedDate(), ((SemossDate) value).getFormattedDate());
		engine.close();
	}

	/**
	 * Deleting all triples leaves the store and the base filter values empty.
	 */
	@Test
	void everyTripleCanBeRemoved() throws Exception {
		RDFFileRDF4JEngine engine = open(null, "RDF/XML");
		engine.addStatement(new Object[] { MOVIE, RELEASED, "today", false });
		assertFalse(engine.getRc().isEmpty());

		RdfUploadReactorUtility.deleteAllTriples(engine);

		assertTrue(engine.getRc().isEmpty());
		assertNull(engine.createBaseFilterHash().get(MOVIE));
		engine.close();
	}

	/**
	 * Opens an engine on an RDF file.
	 *
	 * @param file     the file, or null for a path without a file, which gives an
	 *                 empty engine
	 * @param fileType the file type in the smss
	 * @return the open engine
	 * @throws Exception if the engine cannot be opened
	 */
	private RDFFileRDF4JEngine open(Path file, String fileType) throws Exception {
		Properties props = new Properties();
		props.setProperty(Constants.RDF_FILE_TYPE, fileType);
		props.setProperty(Constants.RDF_FILE_BASE_URI, BASE);
		props.setProperty(Constants.RDF_FILE_PATH,
				(file == null ? tempDir.resolve("missing.owl") : file).toAbsolutePath().toString());
		RDFFileRDF4JEngine engine = new RDFFileRDF4JEngine();
		// a basic engine needs no OWL file, and the queries of an engine with this
		// suffix in its id are not tracked
		engine.setBasic(true);
		engine.setEngineId("test_" + Constants.OWL_ENGINE_SUFFIX);
		engine.open(props);
		return engine;
	}

	/**
	 * Finds an RDF format by its name.
	 *
	 * @param name the name that RDF4J gives the format
	 * @return the format
	 * @throws IllegalArgumentException if no format has that name
	 */
	private static RDFFormat formatNamed(String name) {
		for (RDFFormat format : new RDFFormat[] { RDFFormat.RDFXML, RDFFormat.TURTLE, RDFFormat.BINARY,
				RDFFormat.NTRIPLES, RDFFormat.TRIG, RDFFormat.TRIX }) {
			if (format.getName().equals(name)) {
				return format;
			}
		}
		throw new IllegalArgumentException("Unknown format " + name);
	}
}
