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

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.query.parser.ParsedQuery;
import org.eclipse.rdf4j.query.parser.sparql.SPARQLParser;

import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.ThreadStore;
import prerna.usertracking.UserQueryTrackingThread;

/**
 * Reads the rows of a SPARQL select query. The headers, the column types and
 * the row count come from the query and its variables, so they are the same for
 * every RDF library. A subclass runs the query and reads the values of its own
 * library.
 */
public abstract class AbstractRawSparqlSelectWrapper extends AbstractWrapper implements IRawSelectWrapper {

	private static final Logger classLogger = LogManager.getLogger(AbstractRawSparqlSelectWrapper.class);

	/** The name that the count query gives to the number of rows. */
	protected static final String COUNT_VARIABLE = "semossRowCount";

	/**
	 * The prefixes and base that a SPARQL query starts with, such as
	 * {@code PREFIX x: <http://x/>} or {@code BASE <http://x/>}. The pattern
	 * matches any number of them in a row, with any space between them. A part that
	 * ends in {@code *+} never gives back text that it matched, so a query that
	 * does not fit is refused after one try.
	 */
	private static final Pattern PROLOGUE = Pattern.compile("(?:\\s*+(?:PREFIX\\s+[^\\s:]*+:|BASE)\\s*+<[^>]*+>)*+",
			Pattern.CASE_INSENSITIVE);

	/**
	 * Runs a count query on the engine.
	 *
	 * @param countQuery the query, which returns the count as
	 *                   {@link #COUNT_VARIABLE}
	 * @return the number of rows
	 * @throws Exception if the query cannot run
	 */
	protected abstract long runCountQuery(String countQuery) throws Exception;

	/**
	 * Sets the headers from the variables that the query returns. The query builder
	 * names a property table__property, and its header is the property.
	 *
	 * @param variables the names of the variables, in the order of the columns
	 */
	protected void setVariables(List<String> variables) {
		this.numColumns = variables.size();
		this.rawHeaders = variables.toArray(new String[0]);
		this.headers = new String[this.numColumns];
		for (int i = 0; i < this.numColumns; i++) {
			String variable = this.rawHeaders[i];
			// Title__Budget is the property Budget of the table Title
			this.headers[i] = variable.contains("__") ? variable.split("__")[1] : variable;
		}
	}

	/**
	 * Finds the variables of the query that hold a sum, count or other aggregate.
	 *
	 * @return the names of the variables
	 * @throws Exception if the query cannot be parsed
	 */
	protected Set<String> findAggregatedVariables() throws Exception {
		// this parser only reads the text of the query, so it also serves the wrappers
		// of another RDF library; null means that the query has no base URI of its own
		ParsedQuery parsedQuery = new SPARQLParser().parseQuery(this.query, null);
		CustomRdf4JSparqlAggregationParser aggregates = new CustomRdf4JSparqlAggregationParser();
		parsedQuery.getTupleExpr().visit(aggregates);
		return aggregates.getValue();
	}

	/**
	 * Composes the query that counts the rows of this wrapper's query. The whole
	 * query is counted, so its limit and distinct rows apply, and its prefixes stay
	 * at the start, where SPARQL needs them.
	 *
	 * @return the count query, which returns the number as {@link #COUNT_VARIABLE}
	 */
	private String composeCountQuery() {
		Matcher prologue = PROLOGUE.matcher(this.query);
		// the match starts at the first character, and is empty for a query without
		// prefixes
		int start = prologue.lookingAt() ? prologue.end() : 0;
		// The query becomes a query inside the count query. The line break before the
		// last brace ends a comment that the query may finish with, which would hide
		// the brace.
		return this.query.substring(0, start) + " SELECT (COUNT(*) AS ?" + COUNT_VARIABLE + ") WHERE { "
				+ this.query.substring(start) + "\n}";
	}

	/**
	 * Gets the names of the columns. A property has its own name here, without the
	 * name of its table.
	 */
	@Override
	public String[] getHeaders() {
		return this.headers;
	}

	/**
	 * Gets the types of the columns: a number for a sum, count or other aggregate,
	 * and text for every other column. The query is parsed on the first call. When
	 * that fails, the failure is logged and every column is text.
	 */
	@Override
	public SemossDataType[] getTypes() {
		if (this.types == null) {
			this.types = new SemossDataType[this.numColumns];
			// SPARQL variables have no type, so only an aggregate is known to be a number
			Arrays.fill(this.types, SemossDataType.STRING);
			try {
				Set<String> aggregates = findAggregatedVariables();
				for (int i = 0; i < this.numColumns; i++) {
					if (aggregates.contains(this.rawHeaders[i])) {
						this.types[i] = SemossDataType.DOUBLE;
					}
				}
			} catch (Exception e) {
				classLogger.error("Unable to find the aggregates of the query, so every column is read as text", e);
			}
		}
		return this.types;
	}

	/**
	 * Counts the rows with a query of its own, and keeps the number for the next
	 * call. The limit of the query applies to the count.
	 */
	@Override
	public long getNumRows() throws Exception {
		// 0 is also the value before the rows are counted, so an empty result is
		// counted again
		if (this.numRows == 0) {
			// the count is another query on the engine, so user tracking records it with
			// its own time
			UserQueryTrackingThread tracker = new UserQueryTrackingThread(ThreadStore.getUser(),
					this.engine.getEngineId());
			try {
				String countQuery = composeCountQuery();
				tracker.setQuery(countQuery);
				tracker.setStartTimeNow();
				this.numRows = runCountQuery(countQuery);
				tracker.setEndTimeNow();
			} catch (Exception e) {
				tracker.setFailed();
				throw e;
			} finally {
				// saving the record can wait, so it runs on its own thread
				Thread.ofVirtual().start(tracker);
			}
		}
		return this.numRows;
	}

	/**
	 * Counts the values, which is the number of rows times the number of columns.
	 * It counts the rows when that was not done before.
	 */
	@Override
	public long getNumRecords() throws Exception {
		return getNumRows() * this.numColumns;
	}

	/**
	 * Closes the result and runs the query again. The rows are counted again too,
	 * because the data can be different.
	 */
	@Override
	public void reset() throws Exception {
		close();
		this.numRows = 0;
		execute();
	}

	/**
	 * Always returns false, because the rows are read one by one.
	 */
	@Override
	public boolean flushable() {
		return false;
	}

	/**
	 * Always returns null, because this wrapper is not flushable.
	 */
	@Override
	public String flush() {
		return null;
	}

}
