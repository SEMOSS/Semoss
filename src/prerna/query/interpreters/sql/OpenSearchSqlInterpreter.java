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

import prerna.algorithm.api.ITableDataFrame;
import prerna.engine.api.IDatabaseEngine;
import prerna.query.querystruct.selectors.IQuerySelector;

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
	 * OpenSearch does not take DISTINCT with a GROUP BY or an aggregate.
	 */
	@Override
	protected boolean selectsDistinctRows() {
		return super.selectsDistinctRows() && !returnsOneRowPerGroup();
	}

}
