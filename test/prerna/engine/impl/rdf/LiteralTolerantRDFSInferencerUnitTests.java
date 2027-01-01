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

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The facts that follow from the RDF Schema rules, and the text values that the
 * rules leave alone.
 */
class LiteralTolerantRDFSInferencerUnitTests {

	private static final ValueFactory VALUES = SimpleValueFactory.getInstance();
	private static final IRI CONCEPT = iri("Concept");
	private static final IRI TITLE = iri("Title");
	private static final IRI MOVIE = iri("Movie");
	private static final IRI INCEPTION = iri("Inception");
	private static final IRI FOX = iri("Fox");
	private static final IRI RELATION = iri("Relation");
	private static final IRI MADE_BY = iri("MadeBy");

	private SailRepository repository;
	private SailRepositoryConnection connection;

	/**
	 * Opens an empty store in memory that uses the inferencer under test.
	 */
	@BeforeEach
	void setUp() {
		repository = new SailRepository(new LiteralTolerantRDFSInferencer(new MemoryStore()));
		repository.init();
		connection = repository.getConnection();
	}

	/**
	 * Closes the connection and the store.
	 */
	@AfterEach
	void tearDown() {
		connection.close();
		repository.shutDown();
	}

	/**
	 * A domain that is a text and not a class stays stored, gives no instance a
	 * type, and does not stop the other rules.
	 */
	@Test
	void textAsADomainIsKeptAndTakesNoPartInTheRules() {
		Value noData = VALUES.createLiteral("noData");
		connection.add(TITLE, RDFS.DOMAIN, noData);
		connection.add(TITLE, RDFS.SUBCLASSOF, CONCEPT);
		connection.add(INCEPTION, TITLE, FOX);

		// the last argument says whether the facts that follow from the rules count as
		// well
		assertTrue(connection.hasStatement(TITLE, RDFS.DOMAIN, noData, false));
		assertFalse(connection.hasStatement(INCEPTION, RDF.TYPE, noData, true));
		assertTrue(connection.hasStatement(TITLE, RDFS.SUBCLASSOF, CONCEPT, true));
	}

	/**
	 * An instance of a class is also an instance of every parent of the class. That
	 * fact follows from the rules and is not stored as an added one.
	 */
	@Test
	void aClassAndItsMembersReachEveryParentClass() {
		// the parent facts arrive both before and after the facts that use them
		connection.add(INCEPTION, RDF.TYPE, MOVIE);
		connection.add(MOVIE, RDFS.SUBCLASSOF, TITLE);
		connection.add(TITLE, RDFS.SUBCLASSOF, CONCEPT);

		assertTrue(connection.hasStatement(MOVIE, RDFS.SUBCLASSOF, CONCEPT, true));
		assertTrue(connection.hasStatement(INCEPTION, RDF.TYPE, CONCEPT, true));
		assertFalse(connection.hasStatement(INCEPTION, RDF.TYPE, CONCEPT, false));
	}

	/**
	 * A relationship also holds for the parent of its property.
	 */
	@Test
	void aRelationshipIsAlsoTrueForTheParentOfItsProperty() {
		connection.add(MADE_BY, RDFS.SUBPROPERTYOF, RELATION);
		connection.add(INCEPTION, MADE_BY, FOX);

		assertTrue(connection.hasStatement(INCEPTION, RELATION, FOX, true));
	}

	/**
	 * The domain of a property gives a type to the start of a relationship, and the
	 * range gives a type to its end.
	 */
	@Test
	void theDomainAndRangeOfAPropertyGiveBothEndsAType() {
		connection.add(INCEPTION, MADE_BY, FOX);
		connection.add(MADE_BY, RDFS.DOMAIN, MOVIE);
		connection.add(MADE_BY, RDFS.RANGE, CONCEPT);

		assertTrue(connection.hasStatement(INCEPTION, RDF.TYPE, MOVIE, true));
		assertTrue(connection.hasStatement(FOX, RDF.TYPE, CONCEPT, true));
	}

	/**
	 * Removing a fact also removes what followed from it, and keeps the other
	 * facts.
	 */
	@Test
	void removingAFactRemovesWhatFollowedFromIt() {
		connection.add(MADE_BY, RDFS.SUBPROPERTYOF, RELATION);
		connection.add(INCEPTION, MADE_BY, FOX);
		connection.remove(MADE_BY, RDFS.SUBPROPERTYOF, RELATION);

		assertTrue(connection.hasStatement(INCEPTION, MADE_BY, FOX, true));
		assertFalse(connection.hasStatement(INCEPTION, RELATION, FOX, true));
	}

	/**
	 * The size of the store counts only the facts that were added, not the ones
	 * that follow from the rules.
	 */
	@Test
	void onlyAddedFactsAreExported() {
		long addedToStart = connection.size();
		connection.add(MOVIE, RDFS.SUBCLASSOF, TITLE);

		assertEquals(0, addedToStart);
		assertEquals(1, connection.size());
	}

	/**
	 * What follows from a change is visible inside its open transaction, and is
	 * gone after a rollback.
	 */
	@Test
	void anOpenTransactionSeesWhatFollowsFromItsOwnChanges() {
		connection.begin();
		connection.add(MADE_BY, RDFS.SUBPROPERTYOF, RELATION);
		connection.add(INCEPTION, MADE_BY, FOX);
		assertTrue(connection.hasStatement(INCEPTION, RELATION, FOX, true));

		connection.rollback();
		assertFalse(connection.hasStatement(INCEPTION, RELATION, FOX, true));
	}

	/**
	 * Creates a URI in the SEMOSS ontology.
	 *
	 * @param name the last part of the URI
	 * @return the URI
	 */
	private static IRI iri(String name) {
		return VALUES.createIRI("http://semoss.org/ontologies/" + name);
	}
}
