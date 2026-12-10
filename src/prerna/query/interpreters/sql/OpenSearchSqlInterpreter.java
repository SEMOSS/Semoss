package prerna.query.interpreters.sql;

import prerna.algorithm.api.ITableDataFrame;
import prerna.engine.api.IDatabaseEngine;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.QueryArithmeticSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.query.querystruct.selectors.QueryIfSelector;

/**
 * Writes SQL for OpenSearch, where backticks quote a name and double quotes
 * make a text value. A query OpenSearch cannot parse runs on its older SQL
 * engine instead, which ignores some sorts and offsets and cuts the rows short
 * without an error.
 */
public class OpenSearchSqlInterpreter extends SqlInterpreter {

	public OpenSearchSqlInterpreter() {

	}

	public OpenSearchSqlInterpreter(IDatabaseEngine engine) {
		super(engine);
	}

	public OpenSearchSqlInterpreter(ITableDataFrame frame) {
		super(frame);
	}

	@Override
	protected void addSelector(IQuerySelector selector) {
		addAliasedSelector(processSelector(selector, true), selector.getAlias());
	}

	@Override
	protected void addOrderBySelector() {
		int counter = 0;
		for (StringBuilder orderBySelector : this.orderBySelectors) {
			addAliasedSelector("(" + orderBySelector + ")", "o" + counter++);
		}
	}

	/**
	 * Adds an expression to the select list under its alias.
	 * 
	 * @param expression the SQL of the selected value
	 * @param alias      the name the value is returned under
	 */
	private void addAliasedSelector(String expression, String alias) {
		String newSelector = expression + " AS " + this.queryUtil.getEscapeKeyword(alias);
		if (this.selectors.isEmpty()) {
			this.selectors = newSelector;
		} else {
			this.selectors += " , " + newSelector;
		}
		this.selectorList.add(newSelector);
		this.selectorAliases.add(alias);
	}

	/**
	 * OpenSearch does not take DISTINCT with a GROUP BY or an aggregate. A grouped
	 * query returns one row per group and an aggregate alone returns one row, so
	 * neither needs it.
	 */
	@Override
	protected boolean selectsDistinctRows() {
		if (!super.selectsDistinctRows() || !((SelectQueryStruct) this.qs).getGroupBy().isEmpty()) {
			return false;
		}
		return this.qs.getSelectors().stream().noneMatch(OpenSearchSqlInterpreter::hasAggregate);
	}

	/**
	 * Whether a selector is an aggregate or is calculated from one, such as a sum
	 * divided by a count.
	 * 
	 * @param selector the selector to look through, or null
	 * @return true when an aggregate is found
	 */
	private static boolean hasAggregate(IQuerySelector selector) {
		if (selector instanceof QueryFunctionSelector function) {
			return QueryFunctionHelper.isAggregate(function.getFunction())
					|| function.getInnerSelector().stream().anyMatch(OpenSearchSqlInterpreter::hasAggregate);
		}
		if (selector instanceof QueryArithmeticSelector arithmetic) {
			return hasAggregate(arithmetic.getLeftSelector()) || hasAggregate(arithmetic.getRightSelector());
		}
		if (selector instanceof QueryIfSelector conditional) {
			return hasAggregate(conditional.getPrecedent()) || hasAggregate(conditional.getAntecedent());
		}
		return false;
	}

}
