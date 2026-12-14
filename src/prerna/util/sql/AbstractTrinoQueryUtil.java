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
package prerna.util.sql;

import org.apache.commons.lang3.StringUtils;

import prerna.algorithm.api.ITableDataFrame;
import prerna.engine.api.IDatabaseEngine;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.interpreters.sql.SqlInterpreter;
import prerna.query.interpreters.sql.TrinoSqlInterpreter;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;

/**
 * The SQL of the databases that run queries on Trino, which are Trino itself
 * and Athena.
 */
public abstract class AbstractTrinoQueryUtil extends AnsiSqlQueryUtil {

	AbstractTrinoQueryUtil() {
		super();
	}

	AbstractTrinoQueryUtil(String connectionUrl, String username, String password) {
		super(connectionUrl, username, password);
	}

	@Override
	public IQueryInterpreter getInterpreter(IDatabaseEngine engine) {
		return new TrinoSqlInterpreter(engine);
	}

	@Override
	public IQueryInterpreter getInterpreter(ITableDataFrame frame) {
		return new TrinoSqlInterpreter(frame);
	}

	/**
	 * Every name that is not quoted yet is quoted, since a name may hold a space or
	 * be a reserved word. A quoted name still matches in any case.
	 */
	@Override
	public boolean isSelectorKeyword(String selector) {
		return !StringUtils.startsWithAny(selector, "\"", "`");
	}

	@Override
	public String escapeReferencedAlias(String alias) {
		return getEscapeKeyword(alias);
	}

	/**
	 * A DECIMAL without a size has no fractional digits.
	 */
	@Override
	public String getArithmeticDataTypeName() {
		return "DOUBLE";
	}

	/**
	 * A CHAR pads its value with spaces.
	 */
	@Override
	public String getTextSearchDataTypeName() {
		return "VARCHAR";
	}

	@Override
	public StringBuilder addLimitOffsetToQuery(StringBuilder query, long limit, long offset) {
		return query.append(getOffsetLimit(limit, offset));
	}

	@Override
	public StringBuffer addLimitOffsetToQuery(StringBuffer query, long limit, long offset) {
		return query.append(getOffsetLimit(limit, offset));
	}

	/**
	 * Gives the end of a query that returns some of its rows. The offset comes
	 * before the limit.
	 * 
	 * @param limit  the most rows to return, or 0 or less for all of them
	 * @param offset the rows to skip, or 0 or less for none
	 * @return the SQL to add to the query
	 */
	private static String getOffsetLimit(long limit, long offset) {
		return (offset > 0 ? " OFFSET " + offset : "") + (limit > 0 ? " LIMIT " + limit : "");
	}

	@Override
	public String getMedianFunctionSyntax() {
		return "APPROX_PERCENTILE";
	}

	@Override
	public String getMonthNameFunctionSyntax() {
		return "DATE_FORMAT";
	}

	@Override
	public String getDayNameFunctionSyntax() {
		return "DATE_FORMAT";
	}

	@Override
	public String getDateFormatFunctionSyntax() {
		return "FORMAT_DATETIME";
	}

	/**
	 * Adds the last argument of the functions that take one more than the query
	 * gives them, such as DATE_FORMAT(order_date, '%M') for the name of a month.
	 */
	@Override
	protected String buildGenericFunction(QueryFunctionSelector selector, SqlInterpreter interpreter) {
		String sql = super.buildGenericFunction(selector, interpreter);
		String function = selector.getFunction();
		String lastArgument = null;
		if (QueryFunctionHelper.MEDIAN.equalsIgnoreCase(function)) {
			lastArgument = "0.5";
		} else if (QueryFunctionHelper.MONTH_NAME.equalsIgnoreCase(function)) {
			lastArgument = "'%M'";
		} else if (QueryFunctionHelper.DAY_NAME.equalsIgnoreCase(function)) {
			lastArgument = "'%W'";
		}
		return lastArgument == null ? sql : StringUtils.removeEnd(sql, ")") + ", " + lastArgument + ")";
	}

	@Override
	public String processGroupByFunction(String selectExpression, String separator, boolean distinct) {
		return "ARRAY_JOIN(ARRAY_AGG(" + (distinct ? "DISTINCT " : "") + selectExpression + "), '"
				+ escapeForSQLStatement(separator) + "')";
	}

	@Override
	public String buildDateAddFunctionSyntax(String timeUnit, int value, String dateToModify) {
		return "DATE_ADD('" + timeUnit + "'," + value + "," + dateToModify + ")";
	}

	@Override
	public String buildDateDiffFunctionSyntax(String timeUnit, String dateTimeField1, String dateTimeField2) {
		return "DATE_DIFF('" + timeUnit + "'," + dateTimeField1 + "," + dateTimeField2 + ")";
	}

}
