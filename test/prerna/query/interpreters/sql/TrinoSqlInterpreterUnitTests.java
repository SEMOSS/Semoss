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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import prerna.algorithm.api.SemossDataType;
import prerna.date.SemossDate;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryArithmeticSelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryConstantSelector;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

class TrinoSqlInterpreterUnitTests {

	@ParameterizedTest
	@EnumSource(value = RdbmsTypeEnum.class, names = { "TRINO", "ATHENA" })
	void trinoAndAthenaWriteTheSameSql(RdbmsTypeEnum type) {
		IDatabaseEngine engine = engine(type);
		assertInstanceOf(TrinoSqlInterpreter.class, ((IRDBMSEngine) engine).getQueryUtil().getInterpreter(engine));
	}

	@Test
	void everyNameIsQuotedOnce() {
		var qs = select("group", "unit price");
		qs.addOrderBy("sales__group", "desc");
		assertEquals("""
				SELECT DISTINCT "sales"."group" AS "group" , "sales"."unit price" AS "unit price" \
				FROM "sales" "sales" ORDER BY "sales"."group" DESC""", sql(qs));
	}

	@Test
	void aGroupedQueryIsSortedByItsTotal() {
		var qs = select("region");
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector("Sum", "sales__amount", "total"));
		qs.addGroupBy("sales", "region");
		qs.addOrderBy("total", SelectQueryStruct.PRIM_KEY_PLACEHOLDER, "desc");
		assertTrue(sql(qs).endsWith(" GROUP BY \"sales\".\"region\" ORDER BY \"total\" DESC"), sql(qs));
	}

	@Test
	void aCustomQueryIsSortedByItsColumn() {
		var qs = new SelectQueryStruct();
		qs.addSelector("t", "region");
		qs.setCustomFrom("SELECT region FROM sales");
		qs.setCustomFromAliasName("t");
		qs.addOrderBy("t__region", "asc");
		assertEquals("""
				SELECT DISTINCT "t"."region" AS "region" FROM (SELECT region FROM sales ) AS t \
				ORDER BY t."region" ASC""", sql(qs));
	}

	@ParameterizedTest
	@CsvSource({ "3, 5, ' OFFSET 5 LIMIT 3'", "3, 0, ' LIMIT 3'", "0, 5, ' OFFSET 5'", "-1, -1, ''" })
	void theOffsetComesBeforeTheLimit(long limit, long offset, String end) {
		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.TRINO);
		assertEquals("SELECT 1" + end,
				queryUtil.addLimitOffsetToQuery(new StringBuilder("SELECT 1"), limit, offset).toString());
		assertEquals("SELECT 1" + end,
				queryUtil.addLimitOffsetToQuery(new StringBuffer("SELECT 1"), limit, offset).toString());
	}

	@ParameterizedTest
	@CsvSource({ "inner.join, inner join", "left.outer.join, left outer join", "outer.join, full outer join" })
	void joinedNamesAreQuoted(String relation, String join) {
		var qs = select("order id");
		qs.addRelation("sales__order", "order lines__order", relation);
		assertEquals("""
				SELECT DISTINCT "sales"."order id" AS "order id" FROM "sales" "sales" %s \
				"order lines" "order lines" on "sales"."order"="order lines"."order\"""".formatted(join), sql(qs));
	}

	@Test
	void arithmeticKeepsFractionalDigits() {
		var qs = new SelectQueryStruct();
		qs.addSelector(QueryArithmeticSelector.makeCol2ColSelector("sales__amount", "sales__qty", "/", "ratio"));
		assertTrue(sql(qs).contains("""
				CAST("sales"."amount" AS DOUBLE) / CAST(NULLIF("sales"."qty",0) AS DOUBLE)"""), sql(qs));
	}

	@Test
	void aDateFilterComparesDates() {
		var interpreter = new TrinoSqlInterpreter(engine(RdbmsTypeEnum.TRINO));
		assertEquals("DATE '2026-12-28'", interpreter.getFormatedObject("DATE", List.of("2026-12-28"), ">"));
		assertEquals("TIMESTAMP '2026-12-28 05:00:00' , DATE '2026-12-29'",
				interpreter.getFormatedObject("TIMESTAMP", List.of("2026-12-28 05:00:00", "2026-12-29"), "=="));
		assertEquals("TIMESTAMP '2026-12-28 05:00:00'",
				interpreter.getFormatedObject("TIMESTAMP", List.of("2026-12-28T05:00"), ">"));
		assertEquals("TIMESTAMP '2026-12-28 05:00:00.125'",
				interpreter.getFormatedObject("TIMESTAMP", List.of("2026-12-28 05:00:00.125"), "=="));
		assertEquals("TIMESTAMP '2026-12-28 05:00:00Z'",
				interpreter.getFormatedObject("TIMESTAMP", List.of("2026-12-28T05:00:00Z"), "=="));
		assertEquals("DATE '2026-12-28' , TIMESTAMP '2026-12-28 05:30:00'",
				interpreter
						.getFormatedObject("DATE",
								List.of(new SemossDate("12/28/2026", "MM/dd/yyyy", ZoneId.of("UTC")),
										new SemossDate("12/28/2026 05:30", "MM/dd/yyyy HH:mm", ZoneId.of("UTC"))),
								"=="));
		assertEquals("DATE 'it''s'", interpreter.getFormatedObject("DATE", List.of("it's"), ">"));
	}

	@Test
	void aDateWhosePatternHasNoTimeIsComparedAsItsDay() {
		var interpreter = new TrinoSqlInterpreter(engine(RdbmsTypeEnum.TRINO));
		var moment = ZonedDateTime.of(2026, 12, 28, 5, 30, 0, 0, ZoneId.of("UTC"));
		assertEquals("DATE '2026-12-28' , TIMESTAMP '2026-12-28 05:30:00'", interpreter.getFormatedObject("DATE",
				List.of(new SemossDate(moment, "yyyy-MM-dd"), new SemossDate(moment, "yyyy-MM-dd HH:mm:ss")), "=="));
	}

	@Test
	void aColumnOfAnUnknownTypeIsComparedAsADateWithDatesOnly() {
		assertTrue(sql(filter("ordered", ">", "2026-12-28 05:00:00")).endsWith("""
				WHERE (TRY_CAST("sales"."ordered" AS TIMESTAMP)) > TIMESTAMP '2026-12-28 05:00:00'"""));
		assertTrue(sql(filter("ordered", "==", List.of("2026-12-28", "late")))
				.endsWith("WHERE (\"sales\".\"ordered\") IN ( '2026-12-28' , 'late' )"));
		assertTrue(sql(filter("qty", ">", 5)).endsWith("WHERE (\"sales\".\"qty\") > 5"));
	}

	@Test
	void aTextSearchReadsANumberInPlainDigits() {
		assertTrue(sql(filter("qty", "?like", "A5")).endsWith("""
				WHERE ( LOWER(CAST("sales"."qty" as VARCHAR)) LIKE ('%a5%'))"""));
		var interpreter = new TrinoSqlInterpreter(engine(RdbmsTypeEnum.TRINO));
		assertEquals("CAST(qty as VARCHAR)", interpreter.buildTextCast("qty", SemossDataType.INT));
		assertEquals("REGEXP_REPLACE(CAST(TRY_CAST(price AS DECIMAL(38, 10)) as VARCHAR), '\\.?0+$')",
				interpreter.buildTextCast("price", SemossDataType.DOUBLE));
	}

	@Test
	void aTextSearchForABackslashNamesTheEscapeCharacter() {
		assertTrue(sql(filter("path", "?like", "a\\b")).endsWith(" LIKE ('%a\\\\b%') ESCAPE '\\')"));
	}

	@ParameterizedTest
	@CsvSource(delimiter = '|', value = { "Median | APPROX_PERCENTILE(\"sales\".\"v\", 0.5)",
			"MonthName | DATE_FORMAT(\"sales\".\"v\", '%M')", "DayName | DATE_FORMAT(\"sales\".\"v\", '%W')",
			"GroupConcat | ARRAY_JOIN(ARRAY_AGG(\"sales\".\"v\"), ',')",
			"UniqueGroupConcat | ARRAY_JOIN(ARRAY_AGG(DISTINCT \"sales\".\"v\"), ',')",
			"Average | AVG(\"sales\".\"v\")" }, quoteCharacter = '`')
	void functionsHaveTheirTrinoNames(String function, String expected) {
		assertEquals(expected, function(QueryFunctionSelector.makeFunctionSelector(function, "sales__v", "f")));
	}

	@Test
	void dateFunctionsHaveTheirTrinoNames() {
		var add = QueryFunctionSelector.makeFunctionSelector("DateAdd", "sales__v", "f");
		add.addAdditionalParam(new Object[] { "day", 2 });
		assertEquals("DATE_ADD('day',2,\"sales\".\"v\")", function(add));

		var difference = QueryFunctionSelector.makeFunctionSelector("DateDiff", "sales__v", "f");
		difference.addInnerSelector(new QueryColumnSelector("sales__w"));
		difference.addAdditionalParam(new Object[] { "hour" });
		assertEquals("DATE_DIFF('hour',\"sales\".\"v\",\"sales\".\"w\")", function(difference));

		var format = QueryFunctionSelector.makeFunctionSelector("DateFormat", "sales__v", "f");
		format.addInnerSelector(new QueryConstantSelector("yyyy-MM"));
		assertEquals("FORMAT_DATETIME(\"sales\".\"v\", 'yyyy-MM')", function(format));
	}

	@Test
	void athenaQuotesWithBackticksToChangeATable() {
		AbstractSqlQueryUtil athena = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.ATHENA);
		assertEquals("DROP TABLE `sales`;", athena.dropTable("sales"));
		assertEquals("DROP TABLE IF EXISTS `sales`;", athena.dropTableIfExists("sales"));
		assertEquals("ALTER TABLE `sales` RENAME TO `orders`", athena.alterTableName("sales", "orders"));
		assertTrue(athena.alterTableDropColumn("sales", "qty").startsWith("ALTER TABLE `sales` DROP COLUMN `qty`"));
		assertEquals("DROP TABLE \"sales\";", SqlQueryUtilFactory.initialize(RdbmsTypeEnum.TRINO).dropTable("sales"));
	}

	private static SelectQueryStruct select(String... columns) {
		var qs = new SelectQueryStruct();
		for (String column : columns) {
			qs.addSelector("sales", column);
		}
		return qs;
	}

	private static SelectQueryStruct filter(String column, String comparator, Object value) {
		var qs = select("region");
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("sales__" + column, comparator, value));
		return qs;
	}

	private static IRDBMSEngine engine(RdbmsTypeEnum type) {
		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(type);
		IRDBMSEngine engine = mock(IRDBMSEngine.class);
		when(engine.isBasic()).thenReturn(true);
		when(engine.getQueryUtil()).thenReturn(queryUtil);
		return engine;
	}

	/**
	 * Writes the query for an Athena engine, with each run of spaces as one.
	 */
	private static String sql(SelectQueryStruct qs) {
		IRDBMSEngine engine = engine(RdbmsTypeEnum.ATHENA);
		var interpreter = engine.getQueryUtil().getInterpreter(engine);
		interpreter.setQueryStruct(qs);
		return interpreter.composeQuery().replaceAll(" +", " ").trim();
	}

	private static String function(QueryFunctionSelector selector) {
		return new TrinoSqlInterpreter(engine(RdbmsTypeEnum.TRINO)).processSelector(selector, false);
	}

}
