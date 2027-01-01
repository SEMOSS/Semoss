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
package prerna.reactor.qs.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.engine.api.IDatabaseEngine.DATABASE_TYPE;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.rdf.InMemoryRDF4JEngine;
import prerna.om.Insight;
import prerna.query.querystruct.AbstractQueryStruct.QUERY_STRUCT_TYPE;
import prerna.query.querystruct.TemporalEngineHardQueryStruct;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;

/**
 * Tests {@link RDFFileSourceReactor}: the formats it reads, the query struct it
 * returns and the files it refuses.
 */
class RDFFileSourceReactorUnitTests {

	private static final String QUERY = "SELECT ?s ?name WHERE { ?s a <http://x/Animal> . ?s <http://x/name> ?name }";

	@TempDir
	Path server;

	private Path folder;

	/**
	 * Makes the folder of the insight, next to a file that is not part of it.
	 */
	@BeforeEach
	void makeInsightFolder() throws Exception {
		this.folder = Files.createDirectories(this.server.resolve("insight")).toRealPath();
		writeRdf(this.server.resolve("outside.ttl"), RDFFormat.TURTLE);
	}

	/**
	 * A file in any of the formats is loaded, and the query also finds what the
	 * RDFS rules add: Rex is a dog in the file and an animal by inference.
	 *
	 * @param rdfType    the value the caller sends as the type of the file
	 * @param formatName the name of the RDF4J format that writes the test file
	 */
	@ParameterizedTest
	@CsvSource({ "RDF/XML, RDF/XML", "rdf/xml, RDF/XML", "TURTLE, Turtle", "BINARY, BinaryRDF", "N3, N3",
			"NTRIPLES, N-Triples", "TRIG, TriG", "TRIX, TriX" })
	void everyFormatIsLoadedWithItsInferredStatements(String rdfType, String formatName) throws Exception {
		RDFFormat format = List
				.of(RDFFormat.RDFXML, RDFFormat.TURTLE, RDFFormat.BINARY, RDFFormat.N3, RDFFormat.NTRIPLES,
						RDFFormat.TRIG, RDFFormat.TRIX)
				.stream().filter(candidate -> candidate.getName().equals(formatName)).findFirst().orElseThrow();
		writeRdf(this.folder.resolve("pets.rdf"), format);

		TemporalEngineHardQueryStruct qs = run("pets.rdf", rdfType, QUERY);

		assertEquals(List.of("Rex rex the dog"), readRows(qs));
	}

	/**
	 * The query struct holds the engine, the query and the values the caller sent,
	 * so the source can be shown and run again.
	 */
	@Test
	void theQueryStructKeepsWhatTheCallerSent() throws Exception {
		writeRdf(this.folder.resolve("pets.xml"), RDFFormat.RDFXML);

		TemporalEngineHardQueryStruct qs = run("pets.xml", null, QUERY);

		assertEquals(QUERY_STRUCT_TYPE.RAW_RDF_FILE_ENGINE_QUERY, qs.getQsType());
		assertEquals(QUERY, qs.getQuery());
		assertEquals("pets.xml", qs.getConfig().get("filePath"));
		assertEquals("RDF/XML", qs.getConfig().get("rdfType"));
		assertTrue(qs.getEngine() instanceof InMemoryRDF4JEngine);
		assertEquals(DATABASE_TYPE.RDF4J, qs.getEngine().getDatabaseType());
	}

	/**
	 * A file in the insight folder is found however the caller writes its path.
	 *
	 * @param path the path the caller sends, written in one of the accepted ways
	 */
	@ParameterizedTest
	@ValueSource(strings = { "data/pets.ttl", "/data/pets.ttl", "\\data\\pets.ttl", "INSIGHT_FOLDER/data/pets.ttl" })
	void aPathInTheInsightFolderIsFound(String path) throws Exception {
		Files.createDirectories(this.folder.resolve("data"));
		writeRdf(this.folder.resolve("data/pets.ttl"), RDFFormat.TURTLE);

		assertEquals(List.of("Rex rex the dog"), readRows(run(path, "TURTLE", QUERY)));
	}

	/**
	 * A file outside the insight folder is refused, also by its full path on the
	 * server.
	 */
	@Test
	void aFileOutsideTheInsightFolderIsRefused() {
		String fullPath = this.server.resolve("outside.ttl").toString();
		assertThrows(SemossPixelException.class, () -> run(fullPath, "TURTLE", QUERY));
		assertThrows(SemossPixelException.class, () -> run("missing.ttl", "TURTLE", QUERY));
	}

	/**
	 * A format the reactor does not know is refused with the formats it reads.
	 */
	@Test
	void anUnknownFormatIsRefused() throws Exception {
		writeRdf(this.folder.resolve("pets.ttl"), RDFFormat.TURTLE);
		String message = assertThrows(IllegalArgumentException.class, () -> run("pets.ttl", "CSV", QUERY)).getMessage();
		assertTrue(message.contains("CSV") && message.contains("TURTLE"), message);
	}

	/**
	 * A file that is not in the named format fails with the reason, instead of
	 * returning a query struct without statements.
	 */
	@Test
	void aFileInAnotherFormatIsRefused() throws Exception {
		Files.writeString(this.folder.resolve("broken.ttl"), "this is not turtle");
		String message = assertThrows(IllegalArgumentException.class, () -> run("broken.ttl", "TURTLE", QUERY))
				.getMessage();
		assertTrue(message.startsWith("Unable to load the file as Turtle"), message);
	}

	/**
	 * The definition has no problems, so the reactor can be exported as a tool.
	 */
	@Test
	void theDefinitionIsComplete() {
		assertEquals(List.of(), new RDFFileSourceReactor().getReactorDefinition().getProblems());
	}

	/**
	 * Writes one dog with a name, and the statement that a dog is an animal.
	 *
	 * @param file   the file to write
	 * @param format the format to write it in
	 */
	private static void writeRdf(Path file, RDFFormat format) throws Exception {
		ValueFactory vf = SimpleValueFactory.getInstance();
		List<Statement> statements = List.of(
				vf.createStatement(vf.createIRI("http://x/Dog"), RDFS.SUBCLASSOF, vf.createIRI("http://x/Animal")),
				vf.createStatement(vf.createIRI("http://x/Rex"), RDF.TYPE, vf.createIRI("http://x/Dog")),
				vf.createStatement(vf.createIRI("http://x/Rex"), vf.createIRI("http://x/name"),
						vf.createLiteral("rex the dog")));
		try (OutputStream out = Files.newOutputStream(file)) {
			Rio.write(statements, out, format);
		}
	}

	/**
	 * Runs the reactor in the insight.
	 *
	 * @param path    the path the caller sends
	 * @param rdfType the format the caller names, or null for none
	 * @param query   the query the caller sends
	 * @return the query struct the reactor returns
	 */
	private TemporalEngineHardQueryStruct run(String path, String rdfType, String query) {
		Insight insight = mock(Insight.class);
		when(insight.getInsightFolder()).thenReturn(this.folder.toString());
		RDFFileSourceReactor reactor = new RDFFileSourceReactor();
		reactor.In();
		reactor.setInsight(insight);
		reactor.getNounStore().makeGenRowStruct(ReactorKeysEnum.FILE_PATH.getKey()).addLiteral(path);
		if (rdfType != null) {
			reactor.getNounStore().makeGenRowStruct(RDFFileSourceReactor.RDF_TYPE).addLiteral(rdfType);
		}
		reactor.getNounStore().makeGenRowStruct(ReactorKeysEnum.QUERY_KEY.getKey()).addLiteral(query);
		return (TemporalEngineHardQueryStruct) reactor.execute().getValue();
	}

	/**
	 * Runs the query of a query struct on its engine.
	 *
	 * @param qs the query struct
	 * @return the values of each row, separated by a space
	 */
	private static List<String> readRows(TemporalEngineHardQueryStruct qs) throws Exception {
		List<String> rows = new ArrayList<>();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(qs.getEngine(), qs.getQuery())) {
			while (wrapper.hasNext()) {
				Object[] values = wrapper.next().getValues();
				rows.add(values[0] + " " + values[1]);
			}
		}
		return rows;
	}

}
