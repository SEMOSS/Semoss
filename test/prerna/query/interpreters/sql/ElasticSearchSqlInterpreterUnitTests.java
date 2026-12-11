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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import prerna.engine.api.IRDBMSEngine;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryCustomOrderBy;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

class ElasticSearchSqlInterpreterUnitTests {

	@Test
	void aDistinctQueryGroupsByEveryValueItSelects() {
		var qs = select("level", "group");
		qs.addOrderBy("logs-2026.12.10__level", "desc");
		assertEquals("""
				SELECT "logs-2026.12.10"."level" AS "level" , "logs-2026.12.10"."group" AS "group" \
				FROM "logs-2026.12.10" "logs-2026.12.10" GROUP BY 1, 2 ORDER BY "logs-2026.12.10"."level" DESC""",
				sql(qs));
	}

	@Test
	void aQueryThatIsNotDistinctReturnsEveryRow() {
		var qs = select("level");
		qs.setDistinct(false);
		assertEquals("""
				SELECT "logs-2026.12.10"."level" AS "level" FROM "logs-2026.12.10" "logs-2026.12.10\"""", sql(qs));
	}

	@Test
	void aGroupedQueryKeepsItsOwnGroups() {
		var qs = select("level");
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector("Sum", "logs-2026.12.10__count", "total"));
		qs.addGroupBy("logs-2026.12.10", "level");
		assertTrue(sql(qs).endsWith(" GROUP BY \"logs-2026.12.10\".\"level\""), sql(qs));
	}

	@Test
	void totalsAloneAreNotGrouped() {
		var qs = new SelectQueryStruct();
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector("Sum", "logs-2026.12.10__count", "total"));
		assertEquals("""
				SELECT SUM("logs-2026.12.10"."count") AS "total" FROM "logs-2026.12.10" "logs-2026.12.10\"""", sql(qs));
	}

	@Test
	void aCustomSortIsPartOfTheGroups() {
		var qs = select("level");
		var sort = new QueryCustomOrderBy();
		sort.setColumnToSort(new QueryColumnSelector("logs-2026.12.10__level"));
		sort.setCustomOrder(new ArrayList<>(List.of("WARN", "INFO")));
		qs.addOrderBy(sort);
		String sql = sql(qs);
		assertTrue(sql.contains("END) AS \"o0\" FROM"), sql);
		assertTrue(sql.contains(" GROUP BY 1, 2 ORDER BY CASE"), sql);
	}

	@Test
	void aTextSearchUsesLowerCaseAndNoBrackets() {
		var qs = select("count");
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("logs-2026.12.10__count", "?like", "A5"));
		String sql = sql(qs);
		assertTrue(sql.contains("( LCASE(CAST(\"logs-2026.12.10\".\"count\" as STRING)) LIKE '%a5%')"), sql);
	}

	@Test
	void aDateFilterIsTheMomentInTheServersTimeZone() {
		var interpreter = new ElasticSearchSqlInterpreter(engine());
		String moment = Timestamp.valueOf("2026-12-28 05:00:00").toInstant().toString();
		String midnight = Timestamp.valueOf("2026-12-28 00:00:00").toInstant().toString();
		assertEquals("CAST('" + moment + "' AS DATETIME)",
				interpreter.getFormatedObject("DATETIME", List.of("2026-12-28 05:00:00"), ">"));
		assertEquals("CAST('" + midnight + "' AS DATETIME)",
				interpreter.getFormatedObject("DATE", List.of("2026-12-28"), ">"));
		assertEquals("'East' , 'West'", interpreter.getFormatedObject("KEYWORD", List.of("East", "West"), "=="));
	}

	private static SelectQueryStruct select(String... columns) {
		var qs = new SelectQueryStruct();
		for (String column : columns) {
			qs.addSelector("logs-2026.12.10", column);
		}
		return qs;
	}

	private static IRDBMSEngine engine() {
		IRDBMSEngine engine = mock(IRDBMSEngine.class);
		when(engine.isBasic()).thenReturn(true);
		when(engine.getQueryUtil()).thenReturn(SqlQueryUtilFactory.initialize(RdbmsTypeEnum.ELASTIC_SEARCH));
		return engine;
	}

	/**
	 * Writes the query for an Elasticsearch engine, with each run of spaces as one.
	 */
	private static String sql(SelectQueryStruct qs) {
		IRDBMSEngine engine = engine();
		var interpreter = engine.getQueryUtil().getInterpreter(engine);
		interpreter.setQueryStruct(qs);
		return interpreter.composeQuery().replaceAll(" +", " ").trim();
	}

}
