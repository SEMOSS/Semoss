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

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;

import javax.xml.datatype.DatatypeConstants;
import javax.xml.datatype.XMLGregorianCalendar;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.datatypes.XMLDatatypeUtil;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.TupleQueryResult;

import prerna.date.SemossDate;
import prerna.engine.api.IHeadersDataRow;
import prerna.om.HeadersDataRow;
import prerna.util.Utility;

/**
 * Reads the rows of a SPARQL select query that an RDF4J engine runs.
 */
public class RawRDF4JSelectWrapper extends AbstractRawSparqlSelectWrapper {

	private static final Logger classLogger = LogManager.getLogger(RawRDF4JSelectWrapper.class);

	/** The rows that are left to read. */
	private TupleQueryResult tqr = null;

	/**
	 * Runs the select query and reads the names of its variables.
	 */
	@Override
	public void execute() throws Exception {
		this.tqr = runQuery(TupleQueryResult.class);
		setVariables(this.tqr.getBindingNames());
	}

	/**
	 * Checks whether there is another row, and closes the result after the last
	 * one.
	 */
	@Override
	public boolean hasNext() {
		if (this.tqr.hasNext()) {
			return true;
		}
		this.tqr.close();
		return false;
	}

	/**
	 * Reads the next row. The raw value is the RDF4J value itself, and the clean
	 * value is the one that a frame holds. Both are null when the row has no value
	 * for the variable.
	 */
	@Override
	public IHeadersDataRow next() {
		BindingSet row = this.tqr.next();
		Object[] cleanRow = new Object[this.numColumns];
		Object[] rawRow = new Object[this.numColumns];
		for (int i = 0; i < this.numColumns; i++) {
			Value value = row.getValue(this.rawHeaders[i]);
			rawRow[i] = value;
			cleanRow[i] = getRealValue(value);
		}
		return new HeadersDataRow(this.headers, cleanRow, rawRow);
	}

	/**
	 * Converts a value of the result to the value that a frame holds: the number,
	 * boolean, date or text of a literal, or the last part of a URI.
	 *
	 * @param value the value, or null when the row has none
	 * @return the converted value, or the given one when its text does not fit its
	 *         type
	 */
	private static Object getRealValue(Value value) {
		if (value == null) {
			return null;
		}
		// a URI is read as its last part, which is the name of the instance
		if (!(value instanceof Literal literal)) {
			return Utility.getInstanceName(value.toString());
		}

		IRI type = literal.getDatatype();
		try {
			if (XMLDatatypeUtil.isIntegerDatatype(type)) {
				long number = literal.longValue();
				// a number that fits is an Integer, and a larger one stays a Long
				if (number == (int) number) {
					return (int) number;
				}
				return number;
			}
			// the whole numbers are done, so this is a decimal, double or float
			if (XMLDatatypeUtil.isNumericDatatype(type)) {
				return literal.doubleValue();
			}
			if (XSD.BOOLEAN.equals(type)) {
				return literal.booleanValue();
			}
			if (XSD.DATETIME.equals(type)) {
				return new SemossDate(getDateTime(literal), "yyyy-MM-dd HH:mm:ss");
			}
			if (XSD.DATE.equals(type)) {
				return new SemossDate(literal.calendarValue().toGregorianCalendar().getTime(), "yyyy-MM-dd");
			}
		} catch (RuntimeException e) {
			classLogger.debug("The value {} does not fit its type", literal, e);
			// a date and time that cannot be read is a missing value
			return XSD.DATETIME.equals(type) ? null : literal;
		}
		return literal.getLabel();
	}

	/**
	 * Reads a date and time in UTC. One without a time zone is already in UTC.
	 *
	 * @param literal the literal, whose type is a date and time
	 * @return the date and time in UTC
	 */
	private static ZonedDateTime getDateTime(Literal literal) {
		// the calendar belongs to the literal, so a copy is changed
		XMLGregorianCalendar calendar = (XMLGregorianCalendar) literal.calendarValue().clone();
		if (calendar.getTimezone() == DatatypeConstants.FIELD_UNDEFINED) {
			calendar.setTimezone(0);
		}
		return ZonedDateTime.ofInstant(Instant.parse(calendar.toString()), ZoneId.of("UTC"));
	}

	/**
	 * Runs the count query, reads the number from its only row and closes its
	 * result.
	 */
	@Override
	protected long runCountQuery(String countQuery) throws Exception {
		try (TupleQueryResult result = runQuery(countQuery, TupleQueryResult.class)) {
			return ((Literal) result.next().getValue(COUNT_VARIABLE)).longValue();
		}
	}

	/**
	 * Closes the result. A wrapper that never ran has nothing to close.
	 */
	@Override
	public void close() throws IOException {
		if (this.tqr != null) {
			this.tqr.close();
		}
	}

}
