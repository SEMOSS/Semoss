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

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.impl.DynamicModelFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.sail.NotifyingSail;
import org.eclipse.rdf4j.sail.Sail;
import org.eclipse.rdf4j.sail.SailException;
import org.eclipse.rdf4j.sail.inferencer.InferencerConnection;
import org.eclipse.rdf4j.sail.inferencer.fc.AbstractForwardChainingInferencer;
import org.eclipse.rdf4j.sail.inferencer.fc.AbstractForwardChainingInferencerConnection;

/**
 * Adds the facts that follow from the RDF Schema rules to a store. A fact,
 * called a statement in RDF, is a subject, a property and an object. A fact
 * that nobody added but that follows from a rule is an inferred fact. For
 * example, when Movie is a subclass of Title, everything of type Movie is also
 * of type Title.
 * <p>
 * The rules run when facts are added, so a query only reads what is already in
 * the store. This is called forward chaining. {@link RDFSConnection} holds the
 * rules.
 * <p>
 * A schema fact can hold plain text where a resource, which is a thing with a
 * URI, is expected. Such a fact is kept in the store and takes no part in the
 * rules. OWL files depend on this because they record
 * {@code rdfs:domain "noData"} on a concept that has no data of its own.
 */
public class LiteralTolerantRDFSInferencer extends AbstractForwardChainingInferencer {

	/**
	 * The start of rdf:_1, rdf:_2 and so on, which list the members of a container.
	 */
	private static final String MEMBERSHIP_PROPERTY_PREFIX = RDF.NAMESPACE + "_";

	// the facts that the RDF Schema specification defines as always true
	private static final Object[][] AXIOMS = {
			// the built in properties
			{ RDF.TYPE, RDF.TYPE, RDF.PROPERTY }, { RDF.SUBJECT, RDF.TYPE, RDF.PROPERTY },
			{ RDF.PREDICATE, RDF.TYPE, RDF.PROPERTY }, { RDF.OBJECT, RDF.TYPE, RDF.PROPERTY },
			{ RDF.FIRST, RDF.TYPE, RDF.PROPERTY }, { RDF.REST, RDF.TYPE, RDF.PROPERTY },
			{ RDF.VALUE, RDF.TYPE, RDF.PROPERTY }, { RDF.NIL, RDF.TYPE, RDF.LIST },
			// what each built in property can be set on
			{ RDF.TYPE, RDFS.DOMAIN, RDFS.RESOURCE }, { RDFS.DOMAIN, RDFS.DOMAIN, RDF.PROPERTY },
			{ RDFS.RANGE, RDFS.DOMAIN, RDF.PROPERTY }, { RDFS.SUBPROPERTYOF, RDFS.DOMAIN, RDF.PROPERTY },
			{ RDFS.SUBCLASSOF, RDFS.DOMAIN, RDFS.CLASS }, { RDF.SUBJECT, RDFS.DOMAIN, RDF.STATEMENT },
			{ RDF.PREDICATE, RDFS.DOMAIN, RDF.STATEMENT }, { RDF.OBJECT, RDFS.DOMAIN, RDF.STATEMENT },
			{ RDFS.MEMBER, RDFS.DOMAIN, RDFS.RESOURCE }, { RDF.FIRST, RDFS.DOMAIN, RDF.LIST },
			{ RDF.REST, RDFS.DOMAIN, RDF.LIST }, { RDFS.SEEALSO, RDFS.DOMAIN, RDFS.RESOURCE },
			{ RDFS.ISDEFINEDBY, RDFS.DOMAIN, RDFS.RESOURCE }, { RDFS.COMMENT, RDFS.DOMAIN, RDFS.RESOURCE },
			{ RDFS.LABEL, RDFS.DOMAIN, RDFS.RESOURCE }, { RDF.VALUE, RDFS.DOMAIN, RDFS.RESOURCE },
			// what each built in property can point to
			{ RDF.TYPE, RDFS.RANGE, RDFS.CLASS }, { RDFS.DOMAIN, RDFS.RANGE, RDFS.CLASS },
			{ RDFS.RANGE, RDFS.RANGE, RDFS.CLASS }, { RDFS.SUBPROPERTYOF, RDFS.RANGE, RDF.PROPERTY },
			{ RDFS.SUBCLASSOF, RDFS.RANGE, RDFS.CLASS }, { RDF.SUBJECT, RDFS.RANGE, RDFS.RESOURCE },
			{ RDF.PREDICATE, RDFS.RANGE, RDFS.RESOURCE }, { RDF.OBJECT, RDFS.RANGE, RDFS.RESOURCE },
			{ RDFS.MEMBER, RDFS.RANGE, RDFS.RESOURCE }, { RDF.FIRST, RDFS.RANGE, RDFS.RESOURCE },
			{ RDF.REST, RDFS.RANGE, RDF.LIST }, { RDFS.SEEALSO, RDFS.RANGE, RDFS.RESOURCE },
			{ RDFS.ISDEFINEDBY, RDFS.RANGE, RDFS.RESOURCE }, { RDFS.COMMENT, RDFS.RANGE, RDFS.LITERAL },
			{ RDFS.LABEL, RDFS.RANGE, RDFS.LITERAL }, { RDF.VALUE, RDFS.RANGE, RDFS.RESOURCE },
			// how the built in classes and properties relate to each other
			{ RDF.ALT, RDFS.SUBCLASSOF, RDFS.CONTAINER }, { RDF.BAG, RDFS.SUBCLASSOF, RDFS.CONTAINER },
			{ RDF.SEQ, RDFS.SUBCLASSOF, RDFS.CONTAINER },
			{ RDFS.CONTAINERMEMBERSHIPPROPERTY, RDFS.SUBCLASSOF, RDF.PROPERTY },
			{ RDFS.ISDEFINEDBY, RDFS.SUBPROPERTYOF, RDFS.SEEALSO }, { RDF.XMLLITERAL, RDF.TYPE, RDFS.DATATYPE },
			{ RDF.XMLLITERAL, RDFS.SUBCLASSOF, RDFS.LITERAL }, { RDFS.DATATYPE, RDFS.SUBCLASSOF, RDFS.CLASS } };

	/**
	 * Creates an inferencer on top of a store.
	 *
	 * @param baseSail the store that holds both the added and the inferred facts
	 */
	public LiteralTolerantRDFSInferencer(NotifyingSail baseSail) {
		super(baseSail);
	}

	/**
	 * Opens the store and adds the facts that are always true, with what follows
	 * from them.
	 */
	@Override
	public void init() throws SailException {
		super.init();
		// an empty store already holds the facts that are always true
		try (RDFSConnection connection = getConnection()) {
			connection.begin();
			// flushUpdates runs the rules on the facts that were just added
			connection.addAxiomStatements();
			connection.flushUpdates();
			connection.commit();
		}
	}

	/**
	 * Opens a connection that keeps the inferred facts up to date.
	 *
	 * @throws SailException if the store under this one has no place for inferred
	 *                       facts
	 */
	@Override
	public RDFSConnection getConnection() throws SailException {
		// only a connection of this type can keep the inferred facts apart from the
		// added ones
		if (super.getConnection() instanceof InferencerConnection connection) {
			return new RDFSConnection(this, connection);
		}
		throw new SailException("The store under the RDF Schema inferencer cannot hold inferred facts");
	}

	/**
	 * Connection that works out the inferred facts each time facts are added or
	 * removed.
	 * <p>
	 * The parent class calls {@link #applyRules(Model)} with the facts that are
	 * new. The facts that the rules add are new as well, so it calls again with
	 * those until a round adds none. When a stored fact is removed, it clears all
	 * the inferred facts and works them out again from the facts that are left.
	 */
	public static class RDFSConnection extends AbstractForwardChainingInferencerConnection {

		/**
		 * Wraps a connection of the store.
		 *
		 * @param sail       the inferencer that opens the connection
		 * @param connection the connection that reads and writes the facts
		 */
		private RDFSConnection(Sail sail, InferencerConnection connection) {
			super(sail, connection);
		}

		/**
		 * Creates the set that collects the new facts between two rounds of the rules.
		 */
		@Override
		protected Model createModel() {
			return new DynamicModelFactory().createEmptyModel();
		}

		/**
		 * Adds the facts that are always true. They are added as inferred facts, so
		 * they are not exported or counted with the added ones.
		 */
		@Override
		protected void addAxiomStatements() throws SailException {
			// each row is a subject, a property and an object
			for (Object[] axiom : AXIOMS) {
				addInferredStatement((Resource) axiom[0], (IRI) axiom[1], (Value) axiom[2]);
			}
		}

		/**
		 * Works out what follows from the new facts and adds it to the store. The
		 * results go in the default context, which is the part of a store for facts
		 * that belong to no named group.
		 *
		 * @return the number of facts that the store did not have yet
		 */
		@Override
		protected int applyRules(Model newStatements) throws SailException {
			// Gather every result before the first write, so that no rule reads from the
			// store while it is changing. The set keeps a result once when two rules give
			// it.
			Set<Statement> results = new LinkedHashSet<>();
			for (Statement statement : newStatements) {
				applyPropertyRules(statement, results);
				applySchemaRules(statement, results);
				applyTypeRules(statement, results);
			}

			int inferred = 0;
			for (Statement result : results) {
				// the store returns true only when it did not have the fact yet
				if (addInferredStatement(result.getSubject(), result.getPredicate(), result.getObject())) {
					inferred++;
				}
			}
			return inferred;
		}

		/**
		 * Applies the rules that hold for every fact, whatever its property is.
		 *
		 * @param statement the new fact
		 * @param results   the set that receives the facts that follow from it
		 */
		private void applyPropertyRules(Statement statement, Set<Statement> results) {
			Resource subject = statement.getSubject();
			IRI predicate = statement.getPredicate();
			Value object = statement.getObject();

			// the property and both ends of the fact are known things
			infer(results, predicate, RDF.TYPE, RDF.PROPERTY);
			infer(results, subject, RDF.TYPE, RDFS.RESOURCE);
			infer(results, object, RDF.TYPE, RDFS.RESOURCE);

			// rdf:_1, rdf:_2 and so on list the members of a container
			if (isMembershipProperty(predicate)) {
				infer(results, predicate, RDF.TYPE, RDFS.CONTAINERMEMBERSHIPPROPERTY);
			}

			// the subject has every type in the domain of the property
			for (Statement domain : find(predicate, RDFS.DOMAIN, null)) {
				infer(results, subject, RDF.TYPE, domain.getObject());
			}

			// the object has every type in the range of the property
			for (Statement range : find(predicate, RDFS.RANGE, null)) {
				infer(results, object, RDF.TYPE, range.getObject());
			}

			// the fact is also true for every parent of the property
			for (Statement parent : find(predicate, RDFS.SUBPROPERTYOF, null)) {
				if (parent.getObject() instanceof IRI parentProperty) {
					infer(results, subject, parentProperty, object);
				}
			}
		}

		/**
		 * Applies the rules that a new schema fact starts for the facts that are
		 * already in the store.
		 *
		 * @param statement the new fact
		 * @param results   the set that receives the facts that follow from it
		 */
		private void applySchemaRules(Statement statement, Set<Statement> results) {
			Resource subject = statement.getSubject();
			IRI predicate = statement.getPredicate();

			// text takes no part in the schema rules, such as the noData marker
			// of a concept
			if (!(statement.getObject() instanceof Resource object)) {
				return;
			}

			if (RDFS.DOMAIN.equals(predicate) && subject instanceof IRI property) {
				// every subject that uses the property has this type
				for (Statement use : find(null, property, null)) {
					infer(results, use.getSubject(), RDF.TYPE, object);
				}
			} else if (RDFS.RANGE.equals(predicate) && subject instanceof IRI property) {
				// every object that the property points to has this type
				for (Statement use : find(null, property, null)) {
					infer(results, use.getObject(), RDF.TYPE, object);
				}
			} else if (RDFS.SUBPROPERTYOF.equals(predicate)) {
				inferThroughParents(statement, object, results);

				// every fact that uses the property is also true for its parent
				if (subject instanceof IRI property && object instanceof IRI parentProperty) {
					for (Statement use : find(null, property, null)) {
						infer(results, use.getSubject(), parentProperty, use.getObject());
					}
				}
			} else if (RDFS.SUBCLASSOF.equals(predicate)) {
				inferThroughParents(statement, object, results);

				// everything of the class is also of its parent class
				for (Statement member : find(null, RDF.TYPE, subject)) {
					infer(results, member.getSubject(), RDF.TYPE, object);
				}
			}
		}

		/**
		 * Applies the rules that start when something is given a type.
		 *
		 * @param statement the new fact
		 * @param results   the set that receives the facts that follow from it
		 */
		private void applyTypeRules(Statement statement, Set<Statement> results) {
			if (!RDF.TYPE.equals(statement.getPredicate()) || !(statement.getObject() instanceof Resource type)) {
				return;
			}
			Resource subject = statement.getSubject();

			// something of a class is also of every parent class
			for (Statement parent : find(type, RDFS.SUBCLASSOF, null)) {
				infer(results, subject, RDF.TYPE, parent.getObject());
			}

			if (RDF.PROPERTY.equals(type)) {
				// a property is its own parent
				infer(results, subject, RDFS.SUBPROPERTYOF, subject);
			} else if (RDFS.CLASS.equals(type)) {
				// a class is its own parent and every class holds resources
				infer(results, subject, RDFS.SUBCLASSOF, subject);
				infer(results, subject, RDFS.SUBCLASSOF, RDFS.RESOURCE);
			} else if (RDFS.CONTAINERMEMBERSHIPPROPERTY.equals(type)) {
				infer(results, subject, RDFS.SUBPROPERTYOF, RDFS.MEMBER);
			} else if (RDFS.DATATYPE.equals(type)) {
				infer(results, subject, RDFS.SUBCLASSOF, RDFS.LITERAL);
			}
		}

		/**
		 * Connects the children of the subject to its parents, for a property where a
		 * parent of a parent is also a parent.
		 *
		 * @param statement the new parent fact
		 * @param parent    the object of the new fact
		 * @param results   the set that receives the facts that follow from it
		 */
		private void inferThroughParents(Statement statement, Resource parent, Set<Statement> results) {
			IRI predicate = statement.getPredicate();
			for (Statement grandparent : find(parent, predicate, null)) {
				infer(results, statement.getSubject(), predicate, grandparent.getObject());
			}
			for (Statement child : find(null, predicate, statement.getSubject())) {
				infer(results, child.getSubject(), predicate, parent);
			}
		}

		/**
		 * Reads the matching facts, both added and inferred.
		 *
		 * @param subject   the subject to match, or null for any
		 * @param predicate the property to match
		 * @param object    the object to match, or null for any
		 * @return the matching facts
		 */
		private List<Statement> find(Resource subject, IRI predicate, Value object) {
			List<Statement> found = new ArrayList<>();
			try (CloseableIteration<? extends Statement> statements = getWrappedConnection().getStatements(subject,
					predicate, object, true)) {
				while (statements.hasNext()) {
					found.add(statements.next());
				}
			}
			return found;
		}

		/**
		 * Records a fact that follows from a rule. Text cannot have facts of its own
		 * and is not a type or a parent, so those results are dropped.
		 *
		 * @param results   the set that receives the fact
		 * @param subject   the subject of the fact
		 * @param predicate the property of the fact
		 * @param object    the object of the fact
		 */
		private static void infer(Set<Statement> results, Value subject, IRI predicate, Value object) {
			if (!(subject instanceof Resource resource)) {
				return;
			}
			if (isSchemaProperty(predicate) && !(object instanceof Resource)) {
				return;
			}
			results.add(SimpleValueFactory.getInstance().createStatement(resource, predicate, object));
		}

		/**
		 * Tells whether the object of a property has to be a resource. That is the case
		 * for the type of a thing and for the parent of a class or a property.
		 *
		 * @param predicate the property
		 * @return true for rdf:type, rdfs:subClassOf and rdfs:subPropertyOf
		 */
		private static boolean isSchemaProperty(IRI predicate) {
			return RDF.TYPE.equals(predicate) || RDFS.SUBCLASSOF.equals(predicate)
					|| RDFS.SUBPROPERTYOF.equals(predicate);
		}

		/**
		 * Tells whether a property lists a member of a container, which is a list of
		 * things in RDF. These properties are named by position: rdf:_1, rdf:_2 and so
		 * on.
		 *
		 * @param predicate the property
		 * @return true for rdf:_ followed by a number from 1 up
		 */
		private static boolean isMembershipProperty(IRI predicate) {
			String uri = predicate.stringValue();
			if (!uri.startsWith(MEMBERSHIP_PROPERTY_PREFIX)) {
				return false;
			}
			// the number has only digits and does not start with zero
			String number = uri.substring(MEMBERSHIP_PROPERTY_PREFIX.length());
			return !number.isEmpty() && number.charAt(0) != '0' && number.chars().allMatch(c -> c >= '0' && c <= '9');
		}
	}
}
