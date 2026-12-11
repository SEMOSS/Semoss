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

import java.sql.Timestamp;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import prerna.algorithm.api.ITableDataFrame;
import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IDatabaseEngine;
import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * Writes SQL for Elasticsearch, which has no DISTINCT. A query that returns
 * each row once groups by every value it selects instead.
 */
public class ElasticSearchSqlInterpreter extends SqlInterpreter {

	public ElasticSearchSqlInterpreter() {

	}

	public ElasticSearchSqlInterpreter(IDatabaseEngine engine) {
		super(engine);
	}

	public ElasticSearchSqlInterpreter(ITableDataFrame frame) {
		super(frame);
	}

	@Override
	protected boolean selectsDistinctRows() {
		return super.selectsDistinctRows() && !returnsOneRowPerGroup();
	}

	@Override
	protected String getDistinctSyntax() {
		return "";
	}

	/**
	 * Groups a distinct query by the position of every selected value, so GROUP BY
	 * 1, 2 for a query that selects two.
	 */
	@Override
	public StringBuilder appendGroupBy(StringBuilder query) {
		if (!selectsDistinctRows()) {
			return super.appendGroupBy(query);
		}
		return query.append(" GROUP BY ").append(IntStream.rangeClosed(1, this.selectorAliases.size())
				.mapToObj(String::valueOf).collect(Collectors.joining(", ")));
	}

	/**
	 * Elasticsearch does not take brackets around the pattern of a LIKE.
	 */
	@Override
	protected String buildTextSearch(String text, String comparator, String pattern) {
		return "LCASE(" + text + ")" + comparator + pattern;
	}

	/**
	 * Dates are cast, since Elasticsearch rounds a plain day up to its end in some
	 * comparisons.
	 */
	@Override
	public String getFormatedObject(String dataType, List<Object> objects, String comparator) {
		SemossDataType type = dataType == null ? null : SemossDataType.convertStringToDataType(dataType.toUpperCase());
		if (type != SemossDataType.DATE && type != SemossDataType.TIMESTAMP) {
			return super.getFormatedObject(dataType, objects, comparator);
		}
		return objects.stream().map(value -> "CAST('"
				+ AbstractSqlQueryUtil.escapeForSQLStatement(toInstant(formatDate(value, type))) + "' AS DATETIME)")
				.collect(Collectors.joining(" , "));
	}

	/**
	 * Gives a date the time zone that the dates Elasticsearch returns are shown in,
	 * since it reads one without a zone as UTC.
	 * 
	 * @param date a date, with or without a time
	 * @return the moment in UTC, or the date unchanged when it is in another form
	 */
	private static String toInstant(String date) {
		try {
			return Timestamp.valueOf(date.contains(":") ? date : date + " 00:00:00").toInstant().toString();
		} catch (IllegalArgumentException e) {
			return date;
		}
	}

}
