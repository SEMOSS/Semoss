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
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.NoSuchElementException;

import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;

import prerna.engine.api.IConstructStatement;
import prerna.engine.api.IConstructWrapper;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Reads a SQL query as if it was a construct query: the first three columns are
 * the subject, predicate and object of a statement. A row with a predicate also
 * gives a statement that names the relationship the predicate belongs to.
 */
public class RDBMSSelectCheater extends AbstractRDBMSSelectWrapper implements IConstructWrapper {

	/** The parts of a column name that is a URI and not table.column. */
	private static final List<String> URI_NAMES = List.of("http://semoss.org/ontologies", RDF.TYPE.stringValue(),
			RDFS.SUBCLASSOF.stringValue(), RDFS.SUBPROPERTYOF.stringValue());

	/** The statements that are read from the current row and not returned yet. */
	private final Deque<IConstructStatement> statements = new ArrayDeque<>();

	/**
	 * Runs the query and checks that it returns at least three columns. The wrapper
	 * is left closed when it does not.
	 */
	@Override
	public void execute() throws Exception {
		this.statements.clear();
		super.execute();
		if (this.numColumns < 3) {
			close();
			throw new IllegalArgumentException("The query must return a subject, predicate and object, but it returns "
					+ Arrays.toString(this.headers));
		}
	}

	/**
	 * Names each column as the query does, without the table of a table.column
	 * name.
	 */
	@Override
	protected void nameColumns() {
		for (int i = 0; i < this.numColumns; i++) {
			String name = this.headers[i];
			// MOVIE.TITLE becomes TITLE, but a URI has dots too and stays as it is
			if (name.contains(".") && URI_NAMES.stream().noneMatch(name::contains)) {
				this.headers[i] = name.split("\\.")[1].toUpperCase();
			}
		}
		this.rawHeaders = this.headers;
	}

	/**
	 * Checks whether there is another statement. A row can give two statements, so
	 * the next row is read only after both are returned.
	 */
	@Override
	public boolean hasNext() {
		if (this.statements.isEmpty() && moveToNextRow()) {
			readRow();
		}
		return !this.statements.isEmpty();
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
	 * Turns the current row into statements and adds them to the ones that wait.
	 * The first statement is the row itself. The second one says which relationship
	 * the predicate belongs to, and is left out for a row without a predicate.
	 */
	private void readRow() {
		Object predicate = getValue(1);
		String predicateName = predicate == null ? "" : predicate.toString();
		addStatement(getNode(0), predicateName, getNode(2));
		if (predicate != null) {
			// the relationship is the predicate without its last part: .../Relation/Has for
			// .../Relation/Has/x
			String relation = Utility.getQualifiedClassName(predicateName);
			if (relation != null) {
				addStatement(predicateName, RDFS.SUBPROPERTYOF.stringValue(), relation);
			}
		}
	}

	/**
	 * Reads the subject or object of a statement. A column with an upper case name
	 * is a concept, and its values become URIs of that concept.
	 *
	 * @param column the column, starting at 0
	 * @return the URI or the text of the value, which is the word null when the row
	 *         has no value
	 */
	private String getNode(int column) {
		Object value = getValue(column);
		String header = this.headers[column];
		// a name that is in upper case is found in the list by its own upper case form
		if (value != null && !header.isEmpty() && Arrays.asList(this.headers).contains(header.toUpperCase())) {
			return Constants.CONCEPT_URI + header + "/" + value;
		}
		return String.valueOf(value);
	}

	/**
	 * Adds one statement to the ones that wait.
	 *
	 * @param subject   the subject
	 * @param predicate the predicate
	 * @param object    the object
	 */
	private void addStatement(String subject, String predicate, String object) {
		IConstructStatement statement = new ConstructStatement();
		statement.setSubject(subject);
		statement.setPredicate(predicate);
		statement.setObject(object);
		this.statements.add(statement);
	}

}
