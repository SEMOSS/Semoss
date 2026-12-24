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
package prerna.query.interpreters.sql;

import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import prerna.algorithm.api.ITableDataFrame;
import prerna.algorithm.api.SemossDataType;
import prerna.date.SemossDate;
import prerna.engine.api.IDatabaseEngine;
import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * Writes SQL for Trino and for Athena, which runs on it. Trino does not compare
 * a date with text, so a date in a filter is written as a date.
 */
public class TrinoSqlInterpreter extends SqlInterpreter {

	/**
	 * A date such as 2026-12-28, with or without a time of day.
	 */
	private static final Pattern DATE = Pattern
			.compile("\\d{4}-\\d{2}-\\d{2}(?:[ T]\\d{2}:\\d{2}(?::\\d{2}(?:\\.\\d+)?)?)?");

	public TrinoSqlInterpreter() {

	}

	public TrinoSqlInterpreter(IDatabaseEngine engine) {
		super(engine);
	}

	public TrinoSqlInterpreter(ITableDataFrame frame) {
		super(frame);
	}

	@Override
	protected void addJoin(String fromCol, String joinType, String toCol, String comparator) {
		super.addJoin(fromCol, joinType.equals("outer.join") ? "full.outer.join" : joinType, toCol, comparator);
	}

	/**
	 * The tables and columns to join on, with their names quoted.
	 */
	@Override
	protected List<String[]> getRelationshipConceptProperties(String fromString, String toString) {
		return super.getRelationshipConceptProperties(fromString, toString).stream()
				.map(names -> Arrays.stream(names).map(this.queryUtil::getEscapeKeyword).toArray(String[]::new))
				.toList();
	}

	/**
	 * A column of an unknown type may hold dates or the text of dates. Either is
	 * read as a date when the filter's values are dates.
	 */
	@Override
	protected String buildComparedColumn(String column, String dataType, List<Object> values) {
		return dataType == null && areDates(values) ? "TRY_CAST(" + column + " AS TIMESTAMP)" : column;
	}

	@Override
	public String getFormatedObject(String dataType, List<Object> objects, String comparator) {
		SemossDataType type = dataType == null ? null : SemossDataType.convertStringToDataType(dataType.toUpperCase());
		if (type != SemossDataType.DATE && type != SemossDataType.TIMESTAMP && (type != null || !areDates(objects))) {
			return super.getFormatedObject(dataType, objects, comparator);
		}
		return objects.stream().map(value -> toDateLiteral(formatDate(value, type))).collect(Collectors.joining(" , "));
	}

	/**
	 * Writes a date year first, since it may be shown in any pattern. The time is
	 * written when the date has one other than midnight.
	 */
	@Override
	protected String formatDate(Object value, SemossDataType dateType) {
		if (value instanceof SemossDate date && date.getZonedDateTime() != null) {
			return date.getFormatted(
					date.patternHasTime() && date.dateHasTimeNotZero() ? "yyyy-MM-dd HH:mm:ss" : "yyyy-MM-dd");
		}
		return super.formatDate(value, dateType);
	}

	/**
	 * A number with fractional digits is cast by way of DECIMAL, since Trino writes
	 * 125 as 1.25E2 otherwise. The zeros DECIMAL adds to the end are removed.
	 */
	@Override
	protected String buildTextCast(String column, SemossDataType type) {
		if (type != SemossDataType.DOUBLE) {
			return super.buildTextCast(column, type);
		}
		return super.buildTextCast("TRY_CAST(" + column + " AS DECIMAL(38, 10))", type)
				.transform(text -> "REGEXP_REPLACE(" + text + ", '\\.?0+$')");
	}

	/**
	 * Names the character that escapes another in a pattern, since Trino has none
	 * by default.
	 */
	@Override
	protected String buildTextSearch(String text, String comparator, String pattern) {
		String search = super.buildTextSearch(text, comparator, pattern);
		return pattern.contains("\\") ? search + " ESCAPE '\\'" : search;
	}

	/**
	 * Whether a filter's values are all dates.
	 * 
	 * @param values the values of the filter
	 * @return true when there are values and each is a date
	 */
	private static boolean areDates(List<Object> values) {
		return !values.isEmpty() && values.stream()
				.allMatch(value -> value instanceof SemossDate || DATE.matcher(String.valueOf(value)).matches());
	}

	/**
	 * Writes a date as SQL.
	 * 
	 * @param date a date, with or without a time of day
	 * @return the SQL, such as DATE '2026-12-28'
	 */
	private static String toDateLiteral(String date) {
		return (date.contains(":") ? "TIMESTAMP '" : "DATE '")
				+ AbstractSqlQueryUtil.escapeForSQLStatement(date.replace('T', ' ')) + "'";
	}

}
