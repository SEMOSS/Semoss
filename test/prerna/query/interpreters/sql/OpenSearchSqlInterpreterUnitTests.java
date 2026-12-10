package prerna.query.interpreters.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;

import prerna.engine.api.IRDBMSEngine;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.QueryArithmeticSelector;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

class OpenSearchSqlInterpreterUnitTests {

	@Test
	void namesAndAliasesAreQuotedWithBackticks() {
		var qs = select("level", "group");
		qs.addOrderBy("logs-2026.12.10__level", "desc");
		assertEquals("SELECT DISTINCT `logs-2026.12.10`.`level` AS `level` , `logs-2026.12.10`.`group` AS `group`"
				+ " FROM `logs-2026.12.10` `logs-2026.12.10` ORDER BY `logs-2026.12.10`.`level` DESC", sql(qs));
	}

	@Test
	void aGroupedQueryLeavesOutDistinct() {
		var qs = select("level");
		qs.addSelector(function("Sum", "total"));
		qs.addGroupBy("logs-2026.12.10", "level");
		assertEquals("SELECT `logs-2026.12.10`.`level` AS `level` , SUM(`logs-2026.12.10`.`count`) AS `total`"
				+ " FROM `logs-2026.12.10` `logs-2026.12.10` GROUP BY `logs-2026.12.10`.`level`", sql(qs));
		assertTrue(qs.isDistinct(), "the caller's query keeps its own setting");
	}

	@Test
	void aValueCalculatedFromAggregatesLeavesOutDistinct() {
		var qs = new SelectQueryStruct();
		qs.addSelector(QueryArithmeticSelector.makeCol2ColSelector((IQuerySelector) function("Sum", "total"),
				(IQuerySelector) function("Count", "n"), "/", "average"));
		assertTrue(sql(qs).startsWith("SELECT ( CAST(SUM("), sql(qs));
	}

	@Test
	void aFunctionOfOneRowKeepsDistinct() {
		var qs = new SelectQueryStruct();
		qs.addSelector(function("Lower", "lower"));
		assertTrue(sql(qs).startsWith("SELECT DISTINCT LOWER("), sql(qs));
	}

	@Test
	void castsUseTheTypeNamesOpenSearchHas() {
		var qs = new SelectQueryStruct();
		qs.addSelector(QueryArithmeticSelector.makeCol2ColSelector("logs-2026.12.10__count", "logs-2026.12.10__size",
				"*", "area"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("logs-2026.12.10__count", "?like", "5"));
		String sql = sql(qs);
		assertTrue(sql.contains("CAST(`logs-2026.12.10`.`size` AS DOUBLE)"), sql);
		assertTrue(sql.contains("CAST(`logs-2026.12.10`.`count` as STRING)"), sql);
	}

	private static SelectQueryStruct select(String... columns) {
		var qs = new SelectQueryStruct();
		for (String column : columns) {
			qs.addSelector("logs-2026.12.10", column);
		}
		return qs;
	}

	private static QueryFunctionSelector function(String name, String alias) {
		return QueryFunctionSelector.makeFunctionSelector(name, "logs-2026.12.10__count", alias);
	}

	/**
	 * Writes the query for an OpenSearch engine, with each run of spaces as one.
	 */
	private static String sql(SelectQueryStruct qs) {
		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.OPEN_SEARCH);
		IRDBMSEngine engine = mock(IRDBMSEngine.class);
		when(engine.isBasic()).thenReturn(true);
		when(engine.getQueryUtil()).thenReturn(queryUtil);
		var interpreter = queryUtil.getInterpreter(engine);
		interpreter.setQueryStruct(qs);
		return interpreter.composeQuery().replaceAll(" +", " ").trim();
	}

}
