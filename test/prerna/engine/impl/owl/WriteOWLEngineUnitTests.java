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
package prerna.engine.impl.owl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.SemossUnitTest;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.impl.rdf.RDFFileRDF4JEngine;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.InternalUtility;

/**
 * Tests how {@link WriteOWLEngine} changes an OWL file, and the cached
 * concepts, properties and relationships that it keeps of that file.
 * <p>
 * The file is a copy of movie-book.owl, which has the concept TITLE, two
 * properties of it, and no relationship between concepts.
 */
public class WriteOWLEngineUnitTests extends SemossUnitTest {

	private WriteOWLEngine engine = null;

	private ReentrantLock writeLock = null;

	private RDFFileRDF4JEngine rfse = null;

	private Path rdf = null;

	/**
	 * Copies the OWL file to the temp folder, opens it as an RDF file engine, and
	 * creates the writer on that engine.
	 *
	 * @throws Exception if the file cannot be copied or opened
	 */
	@BeforeEach
	void setup() throws Exception {
		FileUtils.cleanDirectory(tempDir.toFile());

		Properties coreProp = new Properties();
		coreProp.setProperty(Constants.BASE_FOLDER, tempDir.toString());
		InternalUtility.setCoreProp(coreProp);

		writeLock = new ReentrantLock();

		rdf = tempDir.resolve("rdf.owl");
		Files.createDirectories(rdf.getParent());

		URL url = WriteOWLEngineUnitTests.class.getResource("movie-book.owl");
		assert url != null;

		URI uri = rdf.toUri();
		String baseUri = uri.toString();
		String rdfPath = rdf.toAbsolutePath().toString();

		Path p = Paths.get(url.toURI());
		Files.copy(p, rdf);

		Path smss = tempDir.resolve("engine-01.smss");
		Files.createFile(smss);

		Properties props = new Properties();
		props.setProperty(Constants.ENGINE, "engine-01");
		props.setProperty(Constants.ENGINE_ALIAS, "ea");
		props.setProperty(Constants.RDF_FILE_NAME, rdfPath);
		props.setProperty(Constants.RDF_FILE_PATH, rdfPath);
		props.setProperty(Constants.RDF_FILE_BASE_URI, baseUri);

		props.setProperty(Constants.RDF_FILE_TYPE, "RDF/XML");

		// these tests never ask for the instances of a type, so the query for them
		// stays empty
		String typeQuery = "";
		props.setProperty(Constants.TYPE_QUERY, "");

		rfse = new RDFFileRDF4JEngine();
		rfse.setBasic(true);
		rfse.open(props);
		rfse.createBaseRelationEngine();

		Path db = tempDir.resolve("db");
		Path ea = db.resolve("ea__engine-01");
		Files.createDirectories(ea);

		Files.createFile(ea.resolve("ea_OWL.OWL"));

		engine = new WriteOWLEngine(writeLock, rfse, IDatabaseEngine.DATABASE_TYPE.RDF4J, "engine-01", "ea");
	}

	/**
	 * Closing the writer releases the write lock that the current thread holds, and
	 * closing it again without the lock does nothing.
	 */
	@Test
	void testClose() throws IOException {
		// constructing the engine does not take the write lock
		assertFalse(writeLock.isLocked());

		// simulate OWLEngineFactory.getWriteOWL() acquiring the write lock
		writeLock.lock();
		assertTrue(writeLock.isHeldByCurrentThread());

		// close() releases the lock held by this thread
		engine.close();
		assertFalse(writeLock.isHeldByCurrentThread());
		assertFalse(writeLock.isLocked());

		// a second close() without holding the lock is a safe no-op
		engine.close();
		assertFalse(writeLock.isLocked());
	}

	/**
	 * Loading the values reads the concepts and properties of the OWL file, and no
	 * relationship, because the file has none.
	 */
	@Test
	void loadDatabaseValues() {
		engine.loadDatabaseValues();

		Map<String, String> concept = engine.getConceptHash();
		Map<String, String> prop = engine.getPropHash();
		Map<String, String> relation = engine.getRelationHash();

		assertEquals(1, concept.size());
		assertEquals(1, prop.size());
		// the file has no relationship between two concepts
		assertEquals(0, relation.size());

		assertEquals("http://semoss.org/ontologies/Concept/TITLE", concept.get("TITLE"));
		// the key of a property is its concept and the last part of its URI, so the
		// URIs MOVIE/TITLE and BOOK/TITLE share one key
		assertEquals("http://semoss.org/ontologies/Relation/Contains/BOOK/TITLE", prop.get("TITLE%TITLE"));
	}

	/**
	 * Making the OWL file empty also empties the cached concepts, properties and
	 * relationships.
	 */
	@Test
	void testCreateEmptyOWLFile() throws Exception {
		engine.createEmptyOWLFile();

		Map<String, String> concept = engine.getConceptHash();
		Map<String, String> prop = engine.getPropHash();
		Map<String, String> relation = engine.getRelationHash();

		assertEquals(0, concept.size());
		assertEquals(0, prop.size());
		assertEquals(0, relation.size());
	}

	/**
	 * After a reload of a file without concepts, the loaded concepts, properties
	 * and relationships are empty.
	 */
	@Test
	void testReloadFile() throws Exception {
		URL url = WriteOWLEngineUnitTests.class.getResource("empty.owl");
		assert url != null;
		Path p = Paths.get(url.toURI());
		Files.copy(p, rdf, StandardCopyOption.REPLACE_EXISTING);

		engine.reloadOWLFile();

		engine.loadDatabaseValues();
		Map<String, String> concept = engine.getConceptHash();
		Map<String, String> prop = engine.getPropHash();
		Map<String, String> relation = engine.getRelationHash();

		assertEquals(0, concept.size());
		assertEquals(0, prop.size());
		assertEquals(0, relation.size());
	}

	/**
	 * A concept that is added gets the URI of its name and is cached next to the
	 * one of the file.
	 */
	@Test
	void testAddConcept() {
		String val = engine.addConcept("Author");
		assertEquals("http://semoss.org/ontologies/Concept/Author", val);

		Map<String, String> concept = engine.getConceptHash();
		assertEquals(2, concept.size());
		assertEquals("http://semoss.org/ontologies/Concept/TITLE", concept.get("TITLE"));
		assertEquals("http://semoss.org/ontologies/Concept/Author", concept.get("Author"));
	}

	/**
	 * A relationship that is added is cached and written to the file once, together
	 * with the concept and property that it was added with.
	 */
	@Test
	void testAddRelation() throws IOException {
		engine.addConcept("AUTHOR");
		engine.addProp("AUTHOR", "MOVIE", "STRING");
		engine.addRelation("AUTHOR", "TITLE", "MOVIE");

		Map<String, String> relations = engine.getRelationHash();
		assertEquals(1, relations.size());
		// the key is the start, the end and the name of the relationship in one text
		assertEquals("http://semoss.org/ontologies/Relation/MOVIE", relations.get("AUTHORTITLEMOVIE"));

		// false leaves out the time stamp, so the content of the file is always the
		// same
		engine.export(false);

		String fileContents = new String(Files.readAllBytes(rdf), StandardCharsets.UTF_8);

		String val = "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Concept/AUTHOR\">\n"
				+ "\t<DatatypeProperty xmlns=\"http://www.w3.org/2002/07/owl#\" rdf:resource=\"http://semoss.org/ontologies/Relation/Contains/MOVIE\"/>\n"
				+ "</rdf:Description>\n" + "\n"
				+ "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Relation/Contains/MOVIE\">\n"
				+ "\t<Class rdf:resource=\"TYPE:STRING\"/>\n"
				+ "\t<Pixel xmlns=\"http://semoss.org/ontologies/Relation/\" rdf:resource=\"http://semoss.org/ontologies/Relation/Contains/MOVIE/AUTHOR\"/>\n"
				+ "\t<Conceptual xmlns=\"http://semoss.org/ontologies/Relation/\">MOVIE</Conceptual>\n"
				+ "</rdf:Description>\n" + "\n"
				+ "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Relation/MOVIE\">\n"
				+ "\t<subPropertyOf rdf:resource=\"http://semoss.org/ontologies/Relation\"/>\n" + "</rdf:Description>\n"
				+ "\n" + "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Concept/AUTHOR\">\n"
				+ "\t<MOVIE xmlns=\"http://semoss.org/ontologies/Relation/\" rdf:resource=\"http://semoss.org/ontologies/Concept/TITLE\"/>\n"
				+ "</rdf:Description>";

		// a text that occurs once splits the file into two parts
		assertEquals(1, fileContents.split(val).length - 1);
	}

	/**
	 * A property that is added to a concept is cached next to the one of the file,
	 * with a URI that holds only the name of the property.
	 */
	@Test
	void testAddProp() {
		engine.addProp("TITLE", "Author", "STRING");
		Map<String, String> prop = engine.getPropHash();
		assertEquals(2, prop.size());
		assertEquals("http://semoss.org/ontologies/Relation/Contains/BOOK/TITLE", prop.get("TITLE%TITLE"));
		assertEquals("http://semoss.org/ontologies/Relation/Contains/Author", prop.get("TITLE%Author"));
	}

	// @Test
	// Need a bigger fix where we either can reset EngineUtility base folder
	// or we create a parent test class that can then use the same temp directory
	// Second approach would be nice because then we can create utils to create
	// engines for testing faster.
	/**
	 * Checks that adding the unique counts writes one count for the concept and for
	 * each of its properties. JUnit does not run this method, because its test
	 * annotation is commented out.
	 *
	 * @throws IOException if the OWL file cannot be written or read
	 */
	void testAddUniqueCounts() throws IOException {

		ReentrantLock s1 = new ReentrantLock();
		WriteOWLEngine writer = new WriteOWLEngine(s1, rfse.getBaseDataEngine(), IDatabaseEngine.DATABASE_TYPE.RDF4J,
				"engine-01", "ea");
		writer.addConcept("TITLE");
		writer.addProp("TITLE", "MOVIE", "STRING");
		writer.addProp("TITLE", "BOOK", "STRING");

		writer.export(false);

		engine.addUniqueCounts(rfse);

		String fileContents = new String(Files.readAllBytes(rdf), StandardCharsets.UTF_8);

		String unique1 = "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Concept/TITLE\">\n"
				+ "\t<UNIQUE xmlns=\"http://semoss.org/ontologies/Relation/Contains/\">0</UNIQUE>\n"
				+ "</rdf:Description>\n" + "\n"
				+ "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Relation/Contains/MOVIE\">\n"
				+ "\t<UNIQUE xmlns=\"http://semoss.org/ontologies/Relation/Contains/\">0</UNIQUE>\n"
				+ "</rdf:Description>\n" + "\n"
				+ "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Relation/Contains/BOOK\">\n"
				+ "\t<UNIQUE xmlns=\"http://semoss.org/ontologies/Relation/Contains/\">0</UNIQUE>\n"
				+ "</rdf:Description>";

		// assert this string only occurs once
		assertEquals(1, fileContents.split(unique1).length - 1);
	}

	/**
	 * Adding a subclass also adds the child and the parent as concepts, and writes
	 * the link between them to the file once.
	 */
	@Test
	void addSubClass() throws IOException {
		engine.addSubclass("CHILD", "PARENT");
		Map<String, String> concepts = engine.getConceptHash();
		assertEquals(3, concepts.size());
		assertEquals("http://semoss.org/ontologies/Concept/PARENT", concepts.get("PARENT"));
		assertEquals("http://semoss.org/ontologies/Concept/CHILD", concepts.get("CHILD"));

		engine.export(false);

		String fileContents = new String(Files.readAllBytes(rdf), StandardCharsets.UTF_8);

		String val = "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Concept/CHILD\">\n"
				+ "\t<subClassOf rdf:resource=\"http://semoss.org/ontologies/Concept\"/>\n"
				+ "\t<Class rdf:resource=\"TYPE:STRING\"/>\n"
				+ "\t<Pixel xmlns=\"http://semoss.org/ontologies/Relation/\" rdf:resource=\"http://semoss.org/ontologies/Concept/CHILD\"/>\n"
				+ "\t<Conceptual xmlns=\"http://semoss.org/ontologies/Relation/\">CHILD</Conceptual>\n"
				+ "</rdf:Description>\n" + "\n"
				+ "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Concept/PARENT\">\n"
				+ "\t<subClassOf rdf:resource=\"http://semoss.org/ontologies/Concept\"/>\n"
				+ "\t<Class rdf:resource=\"TYPE:STRING\"/>\n"
				+ "\t<Pixel xmlns=\"http://semoss.org/ontologies/Relation/\" rdf:resource=\"http://semoss.org/ontologies/Concept/PARENT\"/>\n"
				+ "\t<Conceptual xmlns=\"http://semoss.org/ontologies/Relation/\">PARENT</Conceptual>\n"
				+ "</rdf:Description>\n" + "\n"
				+ "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Concept/CHILD\">\n"
				+ "\t<subClassOf rdf:resource=\"http://semoss.org/ontologies/Concept/PARENT\"/>\n"
				+ "</rdf:Description>";

		assertEquals(1, fileContents.split(val).length - 1);
	}

	/**
	 * Removing a concept reports success, and removes the concept and the links to
	 * its properties from the cache and the file.
	 */
	@Test
	void testRemoveConcept() throws IOException {
		NounMetadata nm = engine.removeConcept("TITLE");

		assertTrue((Boolean) nm.getValue());
		assertEquals("Successfully removed concept and all its dependencies",
				nm.getAdditionalReturn().get(0).getValue().toString());

		// the triples are checked in the exported file
		engine.export(false);

		String fileContents = new String(Files.readAllBytes(rdf), StandardCharsets.UTF_8);

		String concept = "rdf:Description rdf:about=\"http://semoss.org/ontologies/Concept/TITLE\">\n"
				+ "\t<subClassOf rdf:resource=\"http://semoss.org/ontologies/Concept\"/>\n"
				+ "\t<domain>noData</domain>\n"
				+ "\t<Pixel xmlns=\"http://semoss.org/ontologies/Relation/\" rdf:resource=\"http://semoss.org/ontologies/Concept/TITLE\"/>\n"
				+ "\t<Conceptual xmlns=\"http://semoss.org/ontologies/Relation/\">TITLE</Conceptual>\n"
				+ "</rdf:Description>";

		String movieDataType = "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Concept/TITLE\">\n"
				+ "\t<DatatypeProperty xmlns=\"http://www.w3.org/2002/07/owl#\" rdf:resource=\"http://semoss.org/ontologies/Relation/Contains/MOVIE/TITLE\"/>\n"
				+ "</rdf:Description>";

		String bookDataType = "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Concept/TITLE\">\n"
				+ "\t<DatatypeProperty xmlns=\"http://www.w3.org/2002/07/owl#\" rdf:resource=\"http://semoss.org/ontologies/Relation/Contains/BOOK/TITLE\"/>\n"
				+ "</rdf:Description>";

		assertFalse(fileContents.contains(concept));
		assertFalse(fileContents.contains(movieDataType));
		assertFalse(fileContents.contains(bookDataType));

		Map<String, String> concepts = engine.getConceptHash();
		assertFalse(concepts.containsKey("TITLE"));
	}

	/**
	 * Removing a relationship removes it from the cache and from the file.
	 */
	@Test
	void testRemoveRelation() throws IOException {
		// adds the relationship that is removed below
		testAddRelation();

		// remove relation
		engine.removeRelation("AUTHOR", "TITLE", "MOVIE");

		Map<String, String> relations = engine.getRelationHash();
		assertEquals(0, relations.size());

		engine.export(false);

		String fileContents = new String(Files.readAllBytes(rdf), StandardCharsets.UTF_8);

		String val = "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Concept/AUTHOR\">\n"
				+ "\t<DatatypeProperty xmlns=\"http://www.w3.org/2002/07/owl#\" rdf:resource=\"http://semoss.org/ontologies/Relation/Contains/MOVIE\"/>\n"
				+ "</rdf:Description>\n" + "\n"
				+ "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Relation/Contains/MOVIE\">\n"
				+ "\t<Class rdf:resource=\"TYPE:STRING\"/>\n"
				+ "\t<Pixel xmlns=\"http://semoss.org/ontologies/Relation/\" rdf:resource=\"http://semoss.org/ontologies/Relation/Contains/MOVIE/AUTHOR\"/>\n"
				+ "\t<Conceptual xmlns=\"http://semoss.org/ontologies/Relation/\">MOVIE</Conceptual>\n"
				+ "</rdf:Description>\n" + "\n"
				+ "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Relation/MOVIE\">\n"
				+ "\t<subPropertyOf rdf:resource=\"http://semoss.org/ontologies/Relation\"/>\n" + "</rdf:Description>\n"
				+ "\n" + "<rdf:Description rdf:about=\"http://semoss.org/ontologies/Concept/AUTHOR\">\n"
				+ "\t<MOVIE xmlns=\"http://semoss.org/ontologies/Relation/\" rdf:resource=\"http://semoss.org/ontologies/Concept/TITLE\"/>\n"
				+ "</rdf:Description>";

		assertFalse(fileContents.contains(val));
	}

	/**
	 * Removing a property reports success and removes it from the cache.
	 */
	@Test
	void testRemoveProp() {
		NounMetadata nm = engine.removeProp("TITLE", "TITLE");
		assertTrue((Boolean) nm.getValue());
		assertEquals("Successfully removed property", nm.getAdditionalReturn().get(0).getValue().toString());

		assertEquals(0, engine.getPropHash().size());
	}

	/**
	 * Renaming a concept leaves the new name in as many places of the file as the
	 * replaced name had, and moves its cache entry to the new name.
	 */
	@Test
	void testRenameConcept() throws IOException {
		engine.addConcept("OLD");
		engine.export(false);

		String original = new String(Files.readAllBytes(rdf), StandardCharsets.UTF_8);
		int originalCount = original.split("OLD").length - 1;

		NounMetadata nm = engine.renameConcept("OLD", "NEW", "NEW");
		assertTrue((Boolean) nm.getValue());
		// a rename answers with the same text as a removal
		assertEquals("Successfully removed concept and all its dependencies",
				nm.getAdditionalReturn().get(0).getValue().toString());

		engine.export(false);

		String fileContents = new String(Files.readAllBytes(rdf), StandardCharsets.UTF_8);
		int newCount = fileContents.split("NEW").length - 1;

		// make sure same amount of keywords and length of files are equal
		assertEquals(originalCount, newCount);

		// the concept cache is refreshed: old key removed, new key points to the
		// renamed concept
		assertNull(engine.getConceptHash().get("OLD"));
		assertEquals("http://semoss.org/ontologies/Concept/NEW", engine.getConceptHash().get("NEW"));
	}

	/**
	 * Renaming a property reports success, writes the new name to the file, and
	 * moves its cache entry to the new name.
	 */
	@Test
	void testRenameProp() throws IOException {
		engine.addConcept("CONCEPT");
		engine.addProp("CONCEPT", "OLD", "STRING");
		engine.export(false);

		String original = new String(Files.readAllBytes(rdf), StandardCharsets.UTF_8);
		int originalCount = original.split("OLD").length - 1;

		NounMetadata nm = engine.renameProp("CONCEPT", "OLD", "NEW");
		assertTrue((Boolean) nm.getValue());
		// a rename answers with the same text as a removal
		assertEquals("Successfully removed property", nm.getAdditionalReturn().get(0).getValue().toString());

		engine.export(false);

		String fileContents = new String(Files.readAllBytes(rdf), StandardCharsets.UTF_8);
		int newCount = fileContents.split("NEW").length - 1;

		assertEquals(5, originalCount);
		assertEquals(2, newCount);

		// the prop cache is refreshed: old key removed, new key points to the renamed
		// property
		assertNull(engine.getPropHash().get("CONCEPT%OLD"));
		assertEquals("http://semoss.org/ontologies/Relation/Contains/NEW/CONCEPT",
				engine.getPropHash().get("CONCEPT%NEW"));
	}

}
