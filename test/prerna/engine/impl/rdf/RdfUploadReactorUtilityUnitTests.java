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

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.commons.io.FileUtils;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.SemossUnitTest;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDFDatabase;
import prerna.engine.impl.SmssUtilities;
import prerna.engine.impl.owl.WriteOWLEngine;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.MockedDIHelper;

/**
 * Tests how {@link RdfUploadReactorUtility} copies the metadata of an OWL file
 * into an RDF database.
 */
public class RdfUploadReactorUtilityUnitTests extends SemossUnitTest {

	/**
	 * Empties the temp folder.
	 *
	 * @throws IOException if a file cannot be deleted
	 */
	@BeforeEach
	void setup() throws IOException {
		FileUtils.cleanDirectory(tempDir.toFile());
	}

	/**
	 * Opens an engine on a copy of the file movie-book-title.owl.
	 *
	 * @param tempDir the folder for the copy
	 * @return the open engine
	 * @throws Exception if the file cannot be copied or opened
	 */
	private RDFFileRDF4JEngine setupRdfFileSesameEngine(Path tempDir) throws Exception {
		RDFFileRDF4JEngine engine = new RDFFileRDF4JEngine();
		Path rdf = tempDir.resolve("rdf.owl");
		Files.createDirectories(rdf.getParent());
		URI uri = rdf.toUri();
		String baseUri = uri.toString();
		String rdfPath = rdf.toAbsolutePath().toString();
		URL url = RdfUploadReactorUtility.class.getResource("movie-book-title.owl");
		Path p = Paths.get(url.toURI());
		Files.copy(p, rdf);

		String engineId = "engine-01";
		String engineAlias = "ea";

		Properties props = new Properties();
		props.setProperty(Constants.ENGINE, engineId);
		props.setProperty(Constants.ENGINE_ALIAS, engineAlias);
		props.setProperty(Constants.RDF_FILE_NAME, rdfPath);
		props.setProperty(Constants.RDF_FILE_PATH, rdfPath);
		props.setProperty(Constants.RDF_FILE_BASE_URI, baseUri);
		props.setProperty(Constants.RDF_FILE_TYPE, "RDF/XML");

		String typeQuery = "SELECT ?entity WHERE {?entity <http://www.w3.org/1999/02/22-rdf-syntax-ns#type>  <@entity@>;}";
		props.setProperty(Constants.TYPE_QUERY, typeQuery);

		engine.setBasic(true);

		String engineNameAndId = SmssUtilities.getUniqueName(engineAlias, engineId);
		Path engineFolder = tempDir.resolve(Constants.VECTOR_FOLDER).resolve(engineNameAndId);
		Path engineAssetFolder = engineFolder.resolve("assets");
		Path engineVersionFolder = engineFolder.resolve("version");

		// while the engine opens, the base folder and the folders of the engine all
		// lead to the temp folder
		try (MockedDIHelper dh = MockedDIHelper.start();) {
			dh.withProperty(Constants.BASE_FOLDER, engineFolder.toString());
			try (MockedStatic<EngineUtility> eu = Mockito.mockStatic(EngineUtility.class)) {
				eu.when(() -> EngineUtility.getSpecificEngineBaseFolder(IEngine.CATALOG_TYPE.VECTOR, engineNameAndId))
						.thenReturn(engineFolder.toString());
				eu.when(() -> EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.VECTOR, engineNameAndId))
						.thenReturn(engineAssetFolder.toString());
				eu.when(() -> EngineUtility.getSpecificEngineVersionFolder(IEngine.CATALOG_TYPE.VECTOR,
						engineNameAndId)).thenReturn(engineVersionFolder.toString());

				engine.open(props);
			}
		}

		return engine;
	}

	/**
	 * Creates a writer on the engine of the copied OWL file.
	 *
	 * @param tempDir the folder for the copy of the OWL file
	 * @return the writer
	 * @throws Exception if the OWL file cannot be copied or opened
	 */
	private WriteOWLEngine setupWriteOwlEngine(Path tempDir) throws Exception {
		ReentrantLock writeLock = new ReentrantLock();
		RDFFileRDF4JEngine rdfFileRDF4JEngine = setupRdfFileSesameEngine(tempDir);

		WriteOWLEngine woe = new WriteOWLEngine(writeLock, rdfFileRDF4JEngine, IDatabaseEngine.DATABASE_TYPE.RDF4J,
				"engine-01", "ea");
		return woe;
	}

	/**
	 * Creates an empty RDF database in memory that applies the RDF Schema rules.
	 *
	 * @return the connected database
	 * @throws RepositoryException if the connection cannot be opened
	 */
	private IRDFDatabase setupDatabaseEngine() throws RepositoryException {
		InMemoryRDF4JEngine engine = new InMemoryRDF4JEngine();
		Repository myRepository = new SailRepository(new LiteralTolerantRDFSInferencer(new MemoryStore()));
		myRepository.init();
		engine.setRepositoryConnection(myRepository.getConnection());
		return engine;
	}

	/**
	 * The property that the OWL file describes is found in the database after the
	 * metadata is loaded.
	 */
	@Test
	void testLoadMetadataIntoEngine() throws Exception {
		IRDFDatabase engine = setupDatabaseEngine();
		try (WriteOWLEngine woe = setupWriteOwlEngine(tempDir)) {
			RdfUploadReactorUtility.loadMetadataIntoEngine(engine, woe);
		}
		String query = "ASK WHERE { \n" + "<http://semoss.org/ontologies/Relation/Contains/BOOK/TITLE> ?p ?o .\n" + "}";
		Boolean bool = (Boolean) engine.execQuery(query);
		assertTrue(bool);
	}

	/**
	 * A query for the URI of a property in the OWL file is true once the metadata
	 * of the file is in the database.
	 */
	@Test
	void testCreateRelationship() throws Exception {
		IRDFDatabase engine = setupDatabaseEngine();
		try (WriteOWLEngine woe = setupWriteOwlEngine(tempDir)) {
			RdfUploadReactorUtility.loadMetadataIntoEngine(engine, woe);
		}
		String query = "ASK WHERE { \n" + "<http://semoss.org/ontologies/Relation/Contains/BOOK/TITLE> ?p ?o .\n" + "}";
		Boolean bool = (Boolean) engine.execQuery(query);
		assertTrue(bool);
	}
}
