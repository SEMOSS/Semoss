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

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.NoSuchElementException;

import org.eclipse.rdf4j.model.vocabulary.RDFS;

import prerna.engine.api.IConstructStatement;
import prerna.engine.api.IConstructWrapper;
import prerna.util.Utility;

/**
 * Reads a SPARQL select query as if it was a construct query: every three
 * variables are the subject, predicate and object of a statement. A row with
 * two values is a subject and an object, and gets a predicate named after both.
 * A subclass runs the query and reads the rows of its own RDF library.
 */
public abstract class AbstractSelectCheater extends AbstractWrapper implements IConstructWrapper {

	/**
	 * The start of the predicate that a row with only a subject and an object gets.
	 */
	private static final String RELATION_URI = "http://semoss.org/Relation/";
	/** The relationship that every such predicate belongs to. */
	private static final String BASE_RELATION_URI = "http://semoss.org/ontologies/Relation";

	/** The statements that are read from the current row and not returned yet. */
	private final Deque<IConstructStatement> statements = new ArrayDeque<>();

	/**
	 * Moves to the next row of the result and closes the result after the last one.
	 *
	 * @return the values of the row in the order of the variables, null for a
	 *         variable without one, or null when there are no more rows
	 */
	protected abstract Object[] readRow();

	/**
	 * Prepares to read the rows of a new result.
	 *
	 * @param variables the names of the variables that the query returns
	 */
	protected void setVariables(List<String> variables) {
		if (variables.size() < 2) {
			throw new IllegalArgumentException(
					"The query must return a subject, predicate and object, or a subject and object, but it returns "
							+ variables);
		}
		this.numColumns = variables.size();
		this.rawHeaders = variables.toArray(new String[0]);
		this.headers = this.rawHeaders;
		this.statements.clear();
	}

	/**
	 * Checks whether there is another statement. Rows are read until one of them
	 * gives a statement, because a row with too few values gives none.
	 */
	@Override
	public boolean hasNext() {
		while (this.statements.isEmpty()) {
			Object[] row = readRow();
			if (row == null) {
				return false;
			}
			addStatements(row);
		}
		return true;
	}

	/**
	 * Returns the next statement and removes it from the ones that wait.
	 *
	 * @throws NoSuchElementException if there are no more statements
	 */
	@Override
	public IConstructStatement next() {
		if (!hasNext()) {
			throw new NoSuchElementException();
		}
		return this.statements.remove();
	}

	/**
	 * Turns a row into statements and adds them to the ones that wait.
	 *
	 * @param row the values of the row in the order of the variables, null for a
	 *            variable without one
	 */
	private void addStatements(Object[] row) {
		int numValues = 0;
		for (Object value : row) {
			if (value != null) {
				numValues++;
			}
		}

		// i is the position of a subject, and the next two are its predicate and
		// object; two variables that are left at the end are also read
		for (int i = 0; i + 1 < row.length; i += 3) {
			Object subject = row[i];
			Object predicate = row[i + 1];
			if (subject == null || predicate == null) {
				continue;
			}
			if (numValues > 2 && i + 2 < row.length) {
				Object object = row[i + 2];
				if (object != null) {
					addStatement(subject.toString(), predicate.toString(), object);
				}
			} else {
				// the second value is the object, and its predicate is a new relationship
				String relation = RELATION_URI + Utility.getInstanceName(subject.toString()) + ":"
						+ Utility.getInstanceName(predicate.toString());
				addStatement(subject.toString(), relation, predicate);
				// a second statement says that the new predicate is a relationship
				addStatement(relation, RDFS.SUBPROPERTYOF.stringValue(), BASE_RELATION_URI);
			}
		}
	}

	/**
	 * Adds one statement to the ones that wait.
	 *
	 * @param subject   the subject
	 * @param predicate the predicate
	 * @param object    the object
	 */
	private void addStatement(String subject, String predicate, Object object) {
		IConstructStatement statement = new ConstructStatement();
		statement.setSubject(subject);
		statement.setPredicate(predicate);
		statement.setObject(object);
		this.statements.add(statement);
	}

}
