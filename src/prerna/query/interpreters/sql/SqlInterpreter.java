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

import java.io.IOException;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.TupleQueryResult;

import prerna.algorithm.api.ITableDataFrame;
import prerna.algorithm.api.SemossDataType;
import prerna.date.SemossDate;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.query.interpreters.AbstractQueryInterpreter;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.BetweenQueryFilter;
import prerna.query.querystruct.filters.FunctionQueryFilter;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter.FILTER_TYPE;
import prerna.query.querystruct.joins.BasicRelationship;
import prerna.query.querystruct.joins.IRelation;
import prerna.query.querystruct.joins.SubqueryRelationship;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.IQuerySort;
import prerna.query.querystruct.selectors.QueryArithmeticSelector;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector.ORDER_BY_DIRECTION;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryConstantSelector;
import prerna.query.querystruct.selectors.QueryCustomOrderBy;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.query.querystruct.selectors.QueryIfSelector;
import prerna.query.querystruct.selectors.QueryOpaqueSelector;
import prerna.reactor.IReactor;
import prerna.reactor.qs.SubQueryExpression;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.ITask;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * Turns a {@link SelectQueryStruct} into a SQL SELECT query.
 * <p>
 * A query struct names tables and columns by their conceptual names. The
 * metadata of a database (the OWL) gives the physical name of each one. Without
 * an engine, or with a basic one that has no OWL, the names are used as they
 * are.
 * <p>
 * This class writes the SQL that most databases share. The
 * {@link AbstractSqlQueryUtil} gives what differs, such as reserved words,
 * function names and the limit, and a subclass overrides the parts that its
 * database writes in another way.
 * <p>
 * The clauses are collected in fields while a query is composed, and they are
 * not cleared afterwards, so every query needs an interpreter of its own.
 */
public class SqlInterpreter extends AbstractQueryInterpreter {

	private static final Logger classLogger = LogManager.getLogger(SqlInterpreter.class);

	// this keeps the table aliases
	protected HashMap<String, String> aliases = new HashMap<>();

	// keep track of processed tables used to ensure we don't re-add tables into the
	// from string
	protected HashMap<String, String> tablesProcessed = new HashMap<>();

	// we will keep track of the conceptual names to physical names so we don't
	// re-query the owl multiple times
	protected transient Map<String, String> conceptualConceptToPhysicalMap = new HashMap<>();
	// need to also keep track of the properties
	protected transient Map<String, String> conceptualPropertyToPhysicalMap = new HashMap<>();
	// need to keep track of the primary key for tables
	protected transient Map<String, String> primaryKeyCache = new HashMap<>();

	// we can create a statement without an engine...
	// but everything needs to be the physical schema
	protected transient IDatabaseEngine engine;
	protected transient ITableDataFrame frame;
	protected AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB);

	// the text of each condition. The WHERE and the HAVING clause join their
	// conditions with AND
	protected List<String> filterStatements = new ArrayList<>();
	protected List<String> havingFilterStatements = new ArrayList<>();

	// the columns that join two tables. The key is the two names of the join with a
	// double underscore between them
	protected transient Map<String, List<String[]>> relationshipConceptPropertiesMap = new HashMap<>();

	// the text between SELECT and FROM, and each selector in it
	protected String selectors = "";
	protected Set<String> selectorList = new HashSet<>();
	// keep selector alias
	protected List<String> selectorAliases = new ArrayList<>();
	// the columns that the query returns, by the table name of the selector. A sort
	// on a column is only added when the column is in here
	protected Map<String, List<String>> retTableToCols = new HashMap<>();

	// the alias of the custom FROM, when the query struct has one
	protected String customFromAliasName = null;
	// each entry is the physical name of a table and its alias
	protected List<String[]> froms = new ArrayList<>();
	// store the joins in the object for easy use
	protected SqlJoinStructList joinStructList = new SqlJoinStructList();
	// the aliases of the joined subqueries, whose columns are not in the OWL
	protected List<String> subQsAliasNames = new ArrayList<>();

	// if we have distinct
	// then custom order bys must be added in
	protected List<StringBuilder> orderBys = new ArrayList<>();
	protected List<StringBuilder> orderBySelectors = new ArrayList<>();

	/**
	 * Creates an interpreter without an engine or a frame, for a query struct that
	 * already uses the physical names. It writes the SQL of an H2 database unless
	 * another query util is set.
	 * <p>
	 * The interpreter of a subquery is also created with this constructor, by
	 * reflection, so every subclass needs one without arguments.
	 */
	public SqlInterpreter() {

	}

	/**
	 * Creates an interpreter for a database.
	 *
	 * @param engine the database, which must be an {@link IRDBMSEngine}, since that
	 *               gives the query util of its type
	 */
	public SqlInterpreter(IDatabaseEngine engine) {
		this.engine = engine;
		this.queryUtil = ((IRDBMSEngine) engine).getQueryUtil();
	}

	/**
	 * Creates an interpreter for a frame.
	 *
	 * @param frame the frame to query, which also gives the data types of its
	 *              columns
	 */
	public SqlInterpreter(ITableDataFrame frame) {
		this.frame = frame;
	}

	/**
	 * Composes the SQL query of the query struct. A {@link HardSelectQueryStruct}
	 * returns the query text it holds.
	 * <p>
	 * The joins are collected before the selectors, since a table is only added to
	 * the FROM tables when there are no joins. The sorts come after the selectors,
	 * since only something that the query returns can be sorted by. The clauses are
	 * then written in the order that SQL needs.
	 */
	@Override
	public String composeQuery() {
		if (this.qs instanceof HardSelectQueryStruct) {
			return ((HardSelectQueryStruct) this.qs).getQuery();
		}
		/*
		 * Need to create the query... This to consider: 1) the user is going to be
		 * using the conceptual names as defined by the OWL (if present and OWL is the
		 * improved version). This has a few consequences: 1.a) when a user enters a
		 * table name, we need to determine what the primary key is for that table 1.b)
		 * need to consider what tables are used within joins and which are not. this
		 * will determine when we add it to the from clause or if the table will be
		 * defined via the join
		 */

		String customFrom = this.qs.getCustomFrom();
		this.customFromAliasName = this.qs.getCustomFromAliasName();
		// we do the joins since when we get to adding the from portion of the query
		// we want to make sure that table is not used within the joins
		addJoins();
		addSelectors();
		addFilters();
		addHavingFilters();
		addOrderBys();
		// a distinct query must also return the custom sorts, which addOrderBys has
		// collected
		addOrderBySelector();

		StringBuilder query = new StringBuilder("SELECT ");
		String distinct = "";
		if (selectsDistinctRows()) {
			distinct = getDistinctSyntax();
		}

		// do we have a custom from?
		if (customFrom != null && !customFrom.isEmpty()) {
			// at the moment
			// no join logic with custom from
			query.append(distinct).append(selectors).append(" FROM (").append(customFrom)
					.append(" ) AS " + this.customFromAliasName);
		} else {
			// logic for adding the selectors + the from statement + the joins
			query.append(distinct).append(selectors);
			// if there is a join
			// can only have one table in from in general sql case
			// thus, the order matters
			// so get a good starting from table
			// we can use any of the froms that is not part of the join
			boolean appendStartingFrom = true;
			if (this.joinStructList.isEmpty()) {
				appendStartingFrom = false;
				// without a join the query reads from one table, or from the frame when no
				// selector named a table
				query.append(" FROM ");
				if (this.froms.isEmpty() && this.frame != null) {
					query.append(frame.getName());
				} else {
					String[] startPoint = this.froms.get(0);
					query.append(startPoint[0]).append(" ").append(startPoint[1]).append(" ");
				}
			} else {
				// the join syntax starts with the FROM and its first table
				query.append(" ").append(joinStructList.getJoinSyntax(appendStartingFrom));
			}
		}

		// add where clause filters
		int numFilters = this.filterStatements.size();
		for (int i = 0; i < numFilters; i++) {
			if (i == 0) {
				query.append(" WHERE ");
			} else {
				query.append(" AND ");
			}
			query.append(this.filterStatements.get(i).toString());
		}

		query = appendGroupBy(query);
		// add having filters
		numFilters = this.havingFilterStatements.size();
		for (int i = 0; i < numFilters; i++) {
			if (i == 0) {
				query.append(" HAVING ");
			} else {
				query.append(" AND ");
			}
			query.append(this.havingFilterStatements.get(i).toString());
		}

		query = appendOrderBy(query);

		long limit = ((SelectQueryStruct) this.qs).getLimit();
		long offset = ((SelectQueryStruct) this.qs).getOffset();

		query = this.queryUtil.addLimitOffsetToQuery(query, limit, offset);

		if (logger.isDebugEnabled()) {
			if (query.length() > 500) {
				logger.debug("SQL query: {}...", query.substring(0, 500));
			} else {
				logger.debug("SQL query: {}", query);
			}
		}

		return query.toString();
	}

	/**
	 * Whether the query removes repeated rows.
	 * 
	 * @return true to return each row once
	 */
	protected boolean selectsDistinctRows() {
		return ((SelectQueryStruct) this.qs).isDistinct();
	}

	/**
	 * Get the syntax that follows SELECT to return each row once
	 * 
	 * @return the syntax, with a space after it
	 */
	protected String getDistinctSyntax() {
		return "DISTINCT ";
	}

	/**
	 * Whether each row the query returns already stands for a group of rows. A
	 * GROUP BY returns one row per group, and an aggregate alone returns one row.
	 * 
	 * @return true when the query groups or aggregates
	 */
	protected boolean returnsOneRowPerGroup() {
		return !((SelectQueryStruct) this.qs).getGroupBy().isEmpty()
				|| this.qs.getSelectors().stream().anyMatch(SqlInterpreter::hasAggregate);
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
					|| function.getInnerSelector().stream().anyMatch(SqlInterpreter::hasAggregate);
		}
		if (selector instanceof QueryArithmeticSelector arithmetic) {
			return hasAggregate(arithmetic.getLeftSelector()) || hasAggregate(arithmetic.getRightSelector());
		}
		if (selector instanceof QueryIfSelector conditional) {
			return hasAggregate(conditional.getPrecedent()) || hasAggregate(conditional.getAntecedent());
		}
		return false;
	}

	//////////////////////////// adding selectors
	//////////////////////////// //////////////////////////////////////////

	/**
	 * Loops through the selectors defined in the QS to add them to the selector
	 * string and considers if the table should be added to the from string
	 */
	public void addSelectors() {
		List<IQuerySelector> selectorData = qs.getSelectors();
		for (IQuerySelector selector : selectorData) {
			addSelector(selector);
		}
	}

	/**
	 * Adds a selector to the SELECT clause under its alias, such as
	 * {@code Title.Budget AS "Budget"}. The alias is stored, since a sort can use
	 * it.
	 *
	 * @param selector the selector to add
	 */
	protected void addSelector(IQuerySelector selector) {
		String alias = selector.getAlias();
		String newSelector = processSelector(selector, true) + " AS " + "\"" + alias + "\"";
		if (selectors.length() == 0) {
			selectors = newSelector;
		} else {
			selectors += " , " + newSelector;
		}
		selectorList.add(newSelector);
		selectorAliases.add(alias);
	}

	/**
	 * Adds the custom sorts of a distinct query to the SELECT clause, under the
	 * aliases {@code o0}, {@code o1} and so on. Many databases only sort a distinct
	 * query by something that it returns.
	 */
	protected void addOrderBySelector() {
		int counter = 0;
		for (StringBuilder orderBySelector : this.orderBySelectors) {
			String alias = "o" + counter++;
			String newSelector = "(" + orderBySelector + ") AS " + "\"" + alias + "\"";
			if (selectors.length() == 0) {
				selectors = newSelector;
			} else {
				selectors += " , " + newSelector;
			}
			selectorList.add(newSelector);
			selectorAliases.add(alias);
		}
	}

	/**
	 * Builds the SQL text of a selector, without its alias. It hands the selector
	 * to the method for its type: constant, column, function, arithmetic, opaque or
	 * if-else. The methods for a selector that holds other selectors call this one
	 * again, so expressions can be nested.
	 *
	 * @param selector           the selector
	 * @param addProcessedColumn whether a column selector is stored as a column
	 *                           that the query returns, which a sort needs. It is
	 *                           false for a column inside an expression or a filter
	 * @return its text, or null when the type of the selector is not supported
	 */
	public String processSelector(IQuerySelector selector, boolean addProcessedColumn) {
		IQuerySelector.SELECTOR_TYPE selectorType = selector.getSelectorType();
		if (selectorType == IQuerySelector.SELECTOR_TYPE.CONSTANT) {
			return processConstantSelector((QueryConstantSelector) selector);
		} else if (selectorType == IQuerySelector.SELECTOR_TYPE.COLUMN) {
			return processColumnSelector((QueryColumnSelector) selector, addProcessedColumn);
		} else if (selectorType == IQuerySelector.SELECTOR_TYPE.FUNCTION) {
			return processFunctionSelector((QueryFunctionSelector) selector);
		} else if (selectorType == IQuerySelector.SELECTOR_TYPE.ARITHMETIC) {
			return processArithmeticSelector((QueryArithmeticSelector) selector);
		} else if (selectorType == IQuerySelector.SELECTOR_TYPE.OPAQUE) {
			return processOpaqueSelector((QueryOpaqueSelector) selector);
		} else if (selectorType == IQuerySelector.SELECTOR_TYPE.IF_ELSE) {
			return processIfElseSelector((QueryIfSelector) selector, addProcessedColumn, false);
		}
		return null;
	}

	/**
	 * Builds the text of an if-else selector, such as
	 * {@code CASE WHEN Title.Budget > 5 THEN 'high' ELSE 'low' END}.
	 * <p>
	 * An else part that is an if-else itself adds another {@code WHEN} to the same
	 * {@code CASE}. A then part that is an if-else becomes a {@code CASE} of its
	 * own, in parentheses.
	 *
	 * @param selector           the if-else selector
	 * @param addProcessedColumn whether a column in it is stored as a column that
	 *                           the query returns
	 * @param anotherCondition   true when the selector is the else part of another
	 *                           one, so it continues that {@code CASE} and does not
	 *                           write {@code CASE} or {@code END}
	 * @return the text of the expression
	 */
	private String processIfElseSelector(QueryIfSelector selector, boolean addProcessedColumn,
			boolean anotherCondition) {
		// get the condition first
		IQueryFilter condition = selector.getCondition();
		StringBuffer buf = null;
		if (anotherCondition) {
			buf = new StringBuffer("WHEN ");
		} else {
			buf = new StringBuffer("CASE WHEN ");
		}

		StringBuilder filterBuilder = new StringBuilder();
		filterBuilder = this.processFilter(condition);

		// the condition is written the same way as a filter
		buf.append(filterBuilder.toString());
		buf.append("  THEN  ");

		// get the precedent
		IQuerySelector precedent = selector.getPrecedent();
		if (precedent.getSelectorType() == IQuerySelector.SELECTOR_TYPE.IF_ELSE) {
			// note - this is a full case when that is embedded and has its own CASE WHEN +
			// END
			buf.append(" ( ").append(processIfElseSelector((QueryIfSelector) precedent, addProcessedColumn, false))
					.append(" ) ");
		} else {
			buf.append(processSelector(precedent, addProcessedColumn));
		}

		IQuerySelector antecedent = selector.getAntecedent();
		if (antecedent != null) {
			// an else part that is another if-else adds its WHEN to this CASE. Anything
			// else becomes the ELSE
			if (antecedent instanceof QueryIfSelector) {
				buf.append(" ");
				buf.append(processIfElseSelector((QueryIfSelector) antecedent, addProcessedColumn, true));
			} else {
				buf.append(" ELSE ");
				buf.append(processSelector(antecedent, addProcessedColumn));
			}
		}
		// only add the end once
		if (!anotherCondition) {
			buf.append(" END ");
		}

		return buf.toString();
	}

	/**
	 * Builds the text of a constant selector. A number is written as it is, null as
	 * {@code NULL}, and any other value as text in single quotes, with each quote
	 * inside it doubled. A boolean is {@code true} or {@code false}, or a cast of 1
	 * or 0 when the database has no boolean type.
	 * <p>
	 * A {@link SubQueryExpression} is run here. When the first value of its first
	 * row is a number, that number is the text. When it is another value, the
	 * constant itself is written as text. When the subquery fails or has no rows,
	 * the text is {@code NULL}.
	 *
	 * @param selector the constant selector
	 * @return the text of the constant
	 */
	protected String processConstantSelector(QueryConstantSelector selector) {
		Object constant = selector.getConstant();
		if (constant instanceof SubQueryExpression) {
			ITask innerTask = null;
			try {
				// run the subquery and read only the first value of its first row
				innerTask = ((SubQueryExpression) constant).generateQsTask();
				innerTask.setLogger(logger);
				if (innerTask.hasNext()) {
					Object value = innerTask.next().getValues()[0];
					if (value instanceof Number) {
						return value.toString();
					} else {
						return "'" + AbstractSqlQueryUtil.escapeForSQLStatement(constant + "") + "'";
					}
				}
			} catch (Exception e) {
				classLogger.error("Failed to get the value of a subquery used as a constant", e);
			} finally {
				if (innerTask != null) {
					try {
						innerTask.close();
					} catch (IOException e) {
						classLogger.error("Failed to close the task of a subquery used as a constant", e);
					}
				}
			}

			// the subquery failed or has no rows
			return "NULL";
		} else if (constant == null) {
			return "NULL";
		} else if (constant instanceof Number) {
			return constant.toString();
		} else if (constant instanceof Boolean) {
			if (queryUtil.allowBooleanDataType()) {
				return Boolean.parseBoolean(constant + "") + "";
			} else {
				// append 1 or 0 based on true/false
				if (Boolean.parseBoolean(constant + "")) {
					return "CAST(1 as " + queryUtil.getBooleanDataTypeName() + ")";
				} else {
					return "CAST(0 as " + queryUtil.getBooleanDataTypeName() + ")";
				}
			}
		} else {
			return "'" + AbstractSqlQueryUtil.escapeForSQLStatement(constant + "") + "'";
		}
	}

	/**
	 * Builds the text of a column selector, such as {@code Title.Budget}, and makes
	 * sure that the query reads from its table.
	 * <p>
	 * The column can come from a joined subquery, from the custom FROM or from a
	 * table. Only a column of a table has a physical name in the OWL.
	 *
	 * @param selector          the column selector
	 * @param notEmbeddedColumn whether the query returns the column itself, so that
	 *                          it is stored for a sort. It is false for a column
	 *                          inside an expression or a filter
	 * @return the alias of the table and the name of the column, with a period
	 *         between them
	 */
	protected String processColumnSelector(QueryColumnSelector selector, boolean notEmbeddedColumn) {
		String table = selector.getTable();
		String colName = selector.getColumn();
		String tableAlias = selector.getTableAlias();
		String physicalColName = null;

		if (this.subQsAliasNames.contains(table)) {
			// this is a column selector from a projection off a subquery
			tableAlias = table;
			physicalColName = colName;
			if (this.queryUtil != null) {
				physicalColName = this.queryUtil.escapeSubqueryColumnName(physicalColName);
			}
		} else {
			// the alias on the selector goes first, then the one of the custom FROM, then
			// the one of the table
			if (tableAlias == null) {
				if (this.customFromAliasName != null && !this.customFromAliasName.isEmpty()) {
					tableAlias = this.customFromAliasName;
				} else {
					tableAlias = getAlias(getPhysicalTableNameFromConceptualName(table));
				}
			}
			// account for keywords
			if (queryUtil.isSelectorKeyword(tableAlias)) {
				tableAlias = queryUtil.getEscapeKeyword(tableAlias);
			}

			if (this.customFromAliasName != null) {
				// the column is not on a table
				// but on the custom from
				physicalColName = queryUtil.escapeReferencedAlias(colName);
			} else {
				// will be getting the physical column name
				physicalColName = colName;
				// if engine is not null, get the info from the engine
				if (engine != null && !engine.isBasic()) {
					// if the colName is the primary key placeholder
					// we will go ahead and grab the primary key from the table
					if (colName.equals(SelectQueryStruct.PRIM_KEY_PLACEHOLDER)) {
						physicalColName = getPrimKey4Table(table);
						// the display name is defaulted to the table name
					} else {
						// default assumption is the info being passed is the conceptual name
						// get the physical from the conceptual
						physicalColName = getPhysicalPropertyNameFromConceptualName(table, colName);
					}
				}
			}

			// without joins the query needs the table in its FROM. With joins, the joins
			// define the tables
			if (this.joinStructList.isEmpty()) {
				addFrom(table, tableAlias);
			}
		}
		// keep track of all the processed columns
		if (notEmbeddedColumn) {
			this.retTableToCols.putIfAbsent(table, new ArrayList<String>());
			this.retTableToCols.get(table).add(physicalColName);
		}

		// a column whose name is a reserved word is escaped, such as with double quotes
		if (queryUtil.isSelectorKeyword(physicalColName)) {
			physicalColName = queryUtil.getEscapeKeyword(physicalColName);
		}

		return tableAlias + "." + physicalColName;
	}

	/**
	 * Builds the text of a function selector, such as
	 * {@code COUNT(DISTINCT Title.Genre)}. The query util writes it, since
	 * databases have different names and arguments for the same function.
	 *
	 * @param selector the function selector
	 * @return the text of the function call
	 */
	protected String processFunctionSelector(QueryFunctionSelector selector) {
		return this.queryUtil.buildFunctionSyntax(selector, this);
	}

	/**
	 * Builds the text of an arithmetic selector, such as
	 * {@code ( CAST(Title.Revenue AS DECIMAL) - CAST(Title.Budget AS DECIMAL) )}.
	 * Both sides are cast, so that the result keeps its fraction. A divisor of 0
	 * becomes null through {@code NULLIF}, so the result is null and the query does
	 * not fail.
	 *
	 * @param selector the arithmetic selector
	 * @return the text of the calculation
	 */
	protected String processArithmeticSelector(QueryArithmeticSelector selector) {
		IQuerySelector leftSelector = selector.getLeftSelector();
		IQuerySelector rightSelector = selector.getRightSelector();
		String mathExpr = selector.getMathExpr();
		String castType = this.queryUtil.getArithmeticDataTypeName();

		if (mathExpr.equals("/")) {
			return "( CAST(" + processSelector(leftSelector, false) + " AS " + castType + ") " + mathExpr
					+ " CAST(NULLIF(" + processSelector(rightSelector, false) + ",0) AS " + castType + ") )";
		} else {
			return "( CAST(" + processSelector(leftSelector, false) + "  AS " + castType + ") " + mathExpr + " CAST("
					+ processSelector(rightSelector, false) + " AS " + castType + ") )";
		}
	}

	/**
	 * Returns the SQL that an opaque selector holds, as it is. When the selector
	 * names a table and the query has no joins, the table is added to the FROM
	 * tables.
	 *
	 * @param selector the opaque selector
	 * @return its SQL
	 */
	protected String processOpaqueSelector(QueryOpaqueSelector selector) {
		if (this.joinStructList.isEmpty() && selector.getTable() != null) {
			addFrom(selector.getTable(), selector.getTable());
		}
		return selector.getQuerySelectorSyntax();
	}

	//////////////////////////////////// end adding selectors
	//////////////////////////////////// /////////////////////////////////////

	/////////////////////////////////// adding from
	/////////////////////////////////// ////////////////////////////////////////////////

	/**
	 * Adds a table to the FROM tables, unless it is already there. The physical
	 * name of the table is used, and a reserved word is escaped.
	 *
	 * @param conceptualTableName the name of the table in the query struct
	 * @param alias               the alias of the table in the query
	 */
	protected void addFrom(String conceptualTableName, String alias) {
		// need to determine if we can have multiple froms or not
		// we don't want to add the from table multiple times as this is invalid in sql
		if (!tablesProcessed.containsKey(conceptualTableName)) {
			tablesProcessed.put(conceptualTableName, "true");

			// we want to use the physical table name
			String physicalTableName = getPhysicalTableNameFromConceptualName(conceptualTableName);

			if (queryUtil.isSelectorKeyword(physicalTableName)) {
				physicalTableName = queryUtil.getEscapeKeyword(physicalTableName);
			}
			froms.add(new String[] { physicalTableName, alias });
		}
	}

	////////////////////////////////////// end adding from
	////////////////////////////////////// ///////////////////////////////////////

	////////////////////////////////////// adding joins
	////////////////////////////////////// /////////////////////////////////////////////

	/**
	 * Adds every relationship of the query struct to the joins. It can be a join of
	 * two tables or a join with a subquery. Any other type is logged and skipped. A
	 * join of two tables without a comparator uses {@code =}.
	 */
	public void addJoins() {
		// the join list uses the query util to escape the columns of a subquery
		if (this.queryUtil != null) {
			this.joinStructList.setQueryUtil(this.queryUtil);
		}
		for (IRelation relationship : qs.getRelations()) {
			if (relationship.getRelationType() == IRelation.RELATION_TYPE.BASIC) {
				BasicRelationship rel = (BasicRelationship) relationship;
				String from = rel.getFromConcept();
				String joinType = rel.getJoinType();
				String to = rel.getToConcept();
				String comparator = rel.getComparator();
				if (comparator == null) {
					comparator = "=";
				}
				addJoin(from, joinType, to, comparator);
			} else if (relationship.getRelationType() == IRelation.RELATION_TYPE.SUBQUERY) {
				addSubqueryJoin((SubqueryRelationship) relationship);
			} else {
				logger.info("Cannot process relationship of type: {}", relationship.getRelationType());
			}
		}
	}

	/**
	 * Adds a join of two tables to the list of joins. The query later has it as
	 * {@code FROM Title Title inner join Studio Studio on Title.Studio=Studio.Studio}.
	 * When several pairs of columns connect the two tables, each pair is added.
	 *
	 * @param fromCol      the left side of the join, a table or
	 *                     {@code table__column}
	 * @param thisJoinType the type of the join, such as {@code left.outer.join},
	 *                     whose periods become spaces
	 * @param toCol        the right side of the join, a table or
	 *                     {@code table__column}
	 * @param comparator   the comparator between the two columns, such as {@code =}
	 */
	protected void addJoin(String fromCol, String thisJoinType, String toCol, String comparator) {
		// each entry holds the source table, source column, target table and target
		// column
		List<String[]> relConPropList = getRelationshipConceptProperties(fromCol, toCol);
		for (String[] relConProp : relConPropList) {
			String sourceTable = relConProp[0];
			String sourceColumn = relConProp[1];
			String targetTable = relConProp[2];
			String targetColumn = relConProp[3];

			String joinType = thisJoinType.replace(".", " ");
			SqlJoinStruct jStruct = new SqlJoinStruct();
			jStruct.setJoinType(joinType);
			// add source
			jStruct.setSourceTable(sourceTable);
			jStruct.setSourceTableAlias(getAlias(sourceTable));
			jStruct.setSourceCol(sourceColumn);
			// add target
			jStruct.setTargetTable(targetTable);
			jStruct.setTargetTableAlias(getAlias(targetTable));
			jStruct.setTargetCol(targetColumn);
			// set the comparator
			jStruct.setComparator(comparator);

			joinStructList.addJoin(jStruct);
		}
	}

	/**
	 * Adds a join with a subquery to the list of joins. The query later has it as
	 * {@code inner join (SELECT ...) as sub on Title.Title=sub.Title}. A new
	 * interpreter of this same class composes the subquery.
	 * <p>
	 * Each condition of the join is an array of a left column, a right column and a
	 * comparator. A column is written as {@code TABLE__COLUMN}, where the table is
	 * a table of the database or the alias of the subquery.
	 *
	 * @param rel the subquery with its alias, join type and conditions
	 * @throws IllegalArgumentException when a column of a condition does not name
	 *                                  its table
	 * @throws NullPointerException     when the interpreter of the subquery cannot
	 *                                  be created
	 */
	protected void addSubqueryJoin(SubqueryRelationship rel) {
		SelectQueryStruct subQs = rel.getQs();
		String queryAlias = rel.getQueryAlias();
		String joinType = rel.getJoinType().replace(".", " ");
		List<String[]> jDetails = rel.getJoinOnDetails();

		// the subquery needs an interpreter of its own, since this one holds the
		// clauses of the outer query. The same class writes the SQL of the same
		// database
		SqlInterpreter innerInterpreter = null;
		try {
			innerInterpreter = this.getClass().getDeclaredConstructor().newInstance();
		} catch (Exception e) {
			logger.error("Failed to create a {} for a subquery join", this.getClass().getSimpleName(), e);
		}
		if (innerInterpreter == null) {
			throw new NullPointerException("innerInterpreter cannot be null here.");
		}
		// set the necessary references
		innerInterpreter.engine = this.engine;
		innerInterpreter.queryUtil = this.queryUtil;
		innerInterpreter.frame = this.frame;

		innerInterpreter.setQueryStruct(subQs);
		innerInterpreter.setLogger(this.logger);
		String innerQuery = innerInterpreter.composeQuery();

		SqlJoinStruct jStruct = new SqlJoinStruct();
		jStruct.setUseSubQuery(true);
		jStruct.setSubQuery(innerQuery);
		jStruct.setSubQueryAlias(queryAlias);
		jStruct.setJoinType(joinType);

		for (String[] jDetail : jDetails) {
			String fromTable = null;
			String fromColumn = null;
			String toTable = null;
			String toColumn = null;
			// the left column of the condition. The block keeps its variables apart from
			// those of the right column
			{
				final String fromConcept = jDetail[0];
				if (!fromConcept.contains("__")) {
					throw new IllegalArgumentException("Subquery Joins require join details in format TABLE__COLUMN");
				}
				String[] split = fromConcept.split("__");
				fromTable = split[0];
				fromColumn = split[1];
				if (engine != null && !engine.isBasic()) {
					// only the names of a database table are in the OWL. A column of the subquery
					// keeps its name
					if (!fromTable.equals(queryAlias)) {
						// if we already have it, just grab from hash
						if (conceptualConceptToPhysicalMap.containsKey(fromTable)) {
							fromTable = conceptualConceptToPhysicalMap.get(fromTable);
						} else {
							// we dont have it.. so query for it
							String physicalTableUri = this.engine.getPhysicalUriFromPixelSelector(fromTable);
							if (physicalTableUri != null) {
								// table name is the instance name of the URI
								String tableName = Utility.getInstanceName(physicalTableUri);
								// store the physical name as well in case we get it later
								conceptualConceptToPhysicalMap.put(fromTable, tableName);
								fromTable = tableName;
							}
						}

						if (conceptualPropertyToPhysicalMap.containsKey(fromConcept)) {
							fromColumn = conceptualPropertyToPhysicalMap.get(fromConcept);
						}
						// ask the OWL for the column. Its answer goes before the name from the map
						String colURI = this.engine.getPhysicalUriFromPixelSelector(fromConcept);
						if (colURI != null) {
							// the class is the name of the column
							String colName = Utility.getClassName(colURI);
							conceptualPropertyToPhysicalMap.put(fromConcept, colName);
							fromColumn = colName;
						}
					}
				}
			}
			// the right column of the condition, handled like the left one
			{
				final String toConcept = jDetail[1];
				if (!toConcept.contains("__")) {
					throw new IllegalArgumentException("Subquery Joins require join details in format TABLE__COLUMN");
				}
				String[] split = toConcept.split("__");
				toTable = split[0];
				toColumn = split[1];

				if (engine != null && !engine.isBasic()) {
					if (!toTable.equals(queryAlias)) {
						// if we already have it, just grab from hash
						if (conceptualConceptToPhysicalMap.containsKey(toTable)) {
							toTable = conceptualConceptToPhysicalMap.get(toTable);
						} else {
							// we dont have it.. so query for it
							String physicalTableUri = this.engine.getPhysicalUriFromPixelSelector(toTable);
							if (physicalTableUri != null) {
								// table name is the instance name of the URI
								String tableName = Utility.getInstanceName(physicalTableUri);
								// store the physical name as well in case we get it later
								conceptualConceptToPhysicalMap.put(toTable, tableName);
								toTable = tableName;
							}
						}

						if (conceptualPropertyToPhysicalMap.containsKey(toConcept)) {
							toColumn = conceptualPropertyToPhysicalMap.get(toConcept);
						}
						// ask the OWL for the column. Its answer goes before the name from the map
						String colURI = this.engine.getPhysicalUriFromPixelSelector(toConcept);
						if (colURI != null) {
							// the class is the name of the column
							String colName = Utility.getClassName(colURI);
							conceptualPropertyToPhysicalMap.put(toConcept, colName);
							toColumn = colName;
						}
					}
				}
			}
			String comparator = jDetail[2];
			jStruct.addJoinOnList(new String[] { fromTable, fromColumn, toTable, toColumn, comparator });
		}

		joinStructList.addJoin(jStruct);

		// store the query alias
		// so we can reference this and not go to the OWL metadata
		subQsAliasNames.add(queryAlias);
	}

	////////////////////////////////////////// end adding joins
	////////////////////////////////////////// ///////////////////////////////////////

	////////////////////////////////////////// adding filters
	////////////////////////////////////////// ////////////////////////////////////////////

	/**
	 * Adds the having filters of the query struct, which are the filters on
	 * aggregated values, to the conditions of the HAVING clause.
	 */
	public void addHavingFilters() {
		List<IQueryFilter> filters = qs.getHavingFilters().getFilters();
		for (IQueryFilter filter : filters) {
			StringBuilder filterSyntax = processFilter(filter);
			if (filterSyntax != null) {
				this.havingFilterStatements.add(filterSyntax.toString());
			}
		}
	}

	/**
	 * Adds the filters of the query struct to the conditions of the WHERE clause.
	 */
	public void addFilters() {
		List<IQueryFilter> filters = qs.getCombinedFilters().getFilters();
		for (IQueryFilter filter : filters) {
			StringBuilder filterSyntax = processFilter(filter);
			if (filterSyntax != null) {
				this.filterStatements.add(filterSyntax.toString());
			}
		}
	}

	/**
	 * Builds the SQL text of a filter. It hands the filter to the method for its
	 * type: simple, AND, OR, function or between.
	 *
	 * @param filter the filter
	 * @return the condition, or null when the type of the filter is not supported
	 *         or it has nothing to add
	 */
	protected StringBuilder processFilter(IQueryFilter filter) {
		IQueryFilter.QUERY_FILTER_TYPE filterType = filter.getQueryFilterType();
		if (filterType == IQueryFilter.QUERY_FILTER_TYPE.SIMPLE) {
			return processSimpleQueryFilter((SimpleQueryFilter) filter);
		} else if (filterType == IQueryFilter.QUERY_FILTER_TYPE.AND) {
			return processAndQueryFilter((AndQueryFilter) filter);
		} else if (filterType == IQueryFilter.QUERY_FILTER_TYPE.OR) {
			return processOrQueryFilter((OrQueryFilter) filter);
		} else if (filterType == IQueryFilter.QUERY_FILTER_TYPE.FUNCTION) {
			return processFunctionQueryFilter((FunctionQueryFilter) filter);
		} else if (filterType == IQueryFilter.QUERY_FILTER_TYPE.BETWEEN) {
			return processBetweenQueryFilter((BetweenQueryFilter) filter);
		}
		return null;
	}

	/**
	 * Builds the text of an OR filter, which joins the filters inside it with
	 * {@code OR}, such as {@code (Title.Budget > 5 OR Title.Budget < 1)}.
	 *
	 * @param filter the OR filter
	 * @return the condition in parentheses
	 */
	protected StringBuilder processOrQueryFilter(OrQueryFilter filter) {
		StringBuilder filterBuilder = new StringBuilder();
		List<IQueryFilter> filterList = filter.getFilterList();
		int numAnds = filterList.size();
		for (int i = 0; i < numAnds; i++) {
			if (i == 0) {
				filterBuilder.append("(");
			} else {
				filterBuilder.append(" OR ");
			}
			filterBuilder.append(processFilter(filterList.get(i)));
		}
		filterBuilder.append(")");
		return filterBuilder;
	}

	/**
	 * Builds the text of an AND filter, which joins the filters inside it with
	 * {@code AND}, such as {@code (Title.Budget > 1 AND Title.Budget < 5)}.
	 *
	 * @param filter the AND filter
	 * @return the condition in parentheses
	 */
	protected StringBuilder processAndQueryFilter(AndQueryFilter filter) {
		StringBuilder filterBuilder = new StringBuilder();
		List<IQueryFilter> filterList = filter.getFilterList();
		int numAnds = filterList.size();
		for (int i = 0; i < numAnds; i++) {
			if (i == 0) {
				filterBuilder.append("(");
			} else {
				filterBuilder.append(" AND ");
			}
			filterBuilder.append(processFilter(filterList.get(i)));
		}
		filterBuilder.append(")");
		return filterBuilder;
	}

	/**
	 * Builds the text of a filter that is a function call, such as
	 * {@code REGEXP_LIKE(Title.Title,'abc','i')}. The call is the whole condition,
	 * so the function must return true or false. Its arguments are the inner
	 * selectors and then the additional parameters of the function.
	 *
	 * @param filter the function filter
	 * @return the function call
	 */
	protected StringBuilder processFunctionQueryFilter(FunctionQueryFilter filter) {
		QueryFunctionSelector functionSelector = filter.getFunctionSelector();
		List<IQuerySelector> innerSelectors = functionSelector.getInnerSelector();
		String function = functionSelector.getFunction();

		StringBuilder expression = new StringBuilder();
		expression.append(this.queryUtil.getSqlFunctionSyntax(function)).append("(");
		if (functionSelector.isDistinct()) {
			expression.append("DISTINCT ");
		}
		int size = innerSelectors.size();
		for (int i = 0; i < size; i++) {
			if (i == 0) {
				expression.append(processSelector(innerSelectors.get(i), false));
			} else {
				expression.append(",").append(processSelector(innerSelectors.get(i), false));
			}
		}

		// an additional parameter is an array of a name and then its values, written as
		// the name, a space and the values. The name noname marks a parameter without
		// one
		List<Object[]> additionalParams = functionSelector.getAdditionalFunctionParams();
		for (int i = 0; i < additionalParams.size(); i++) {
			expression.append(",");
			Object[] param = additionalParams.get(i);
			String name = param[0].toString();
			if (!name.equals("noname")) {
				expression.append(name).append(" ");
			}
			for (int j = 1; j < param.length; j++) {
				if (j > 1) {
					expression.append(",");
				}
				expression.append(param[j]);
			}
		}
		expression.append(")");
		return expression;
	}

	/**
	 * Builds the text of a between filter, such as
	 * {@code Title.Budget BETWEEN 1 AND 5}. The start and the end are written as
	 * the filter holds them, without quotes or a format.
	 *
	 * @param filter the between filter
	 * @return the condition
	 */
	protected StringBuilder processBetweenQueryFilter(BetweenQueryFilter filter) {
		StringBuilder retBuilder = new StringBuilder();
		retBuilder.append(processSelector(filter.getColumn(), true));
		retBuilder.append("  BETWEEN  ");
		retBuilder.append(filter.getStart());
		retBuilder.append("  AND  ");
		retBuilder.append(filter.getEnd());
		return retBuilder;
	}

	/**
	 * Builds the text of a filter with a single comparison. What stands on each
	 * side of the comparison decides the method that builds it: a column, values, a
	 * subquery or a reactor (a lambda).
	 * <p>
	 * A filter with values or a reactor on the left of a column is turned around
	 * first, so {@code 5 < Title.Budget} is built as {@code Title.Budget > 5}.
	 *
	 * @param filter the comparison
	 * @return the condition, or null when its two sides are not supported or it has
	 *         nothing to add
	 */
	protected StringBuilder processSimpleQueryFilter(SimpleQueryFilter filter) {
		NounMetadata leftComp = filter.getLComparison();
		NounMetadata rightComp = filter.getRComparison();
		String thisComparator = filter.getComparator();

		FILTER_TYPE fType = filter.getSimpleFilterType();
		if (fType == FILTER_TYPE.COL_TO_COL) {
			return addSelectorToSelectorFilter(leftComp, rightComp, thisComparator);
		} else if (fType == FILTER_TYPE.COL_TO_VALUES) {
			return addSelectorToValuesFilter(leftComp, rightComp, thisComparator);
		} else if (fType == FILTER_TYPE.VALUES_TO_COL) {
			// same logic as above, just switch the order and reverse the comparator if it
			// is numeric
			return addSelectorToValuesFilter(rightComp, leftComp,
					IQueryFilter.getReverseNumericalComparator(thisComparator));
		} else if (fType == FILTER_TYPE.COL_TO_QUERY) {
			return addSelectorToQueryFilter(leftComp, rightComp, thisComparator);
		} else if (fType == FILTER_TYPE.QUERY_TO_COL) {
			return addSelectorToQueryFilter(leftComp, rightComp,
					IQueryFilter.getReverseNumericalComparator(thisComparator));
		} else if (fType == FILTER_TYPE.COL_TO_LAMBDA) {
			return addSelectorToLambda(leftComp, rightComp, thisComparator);
		} else if (fType == FILTER_TYPE.LAMBDA_TO_COL) {
			// same logic as above, just switch the order and reverse the comparator if it
			// is numeric
			return addSelectorToLambda(rightComp, leftComp, IQueryFilter.getReverseNumericalComparator(thisComparator));
		} else if (fType == FILTER_TYPE.VALUE_TO_VALUE) {
			// two constants, where the right one is written first
			return addValueToValueFilter(rightComp, leftComp, thisComparator);
		}
		return null;
	}

	/**
	 * Builds the filter that compares a selector with the result of a reactor. The
	 * reactor is run here, and its result is the value of the filter.
	 *
	 * @param leftComp       the noun that holds the selector
	 * @param rightComp      the noun that holds the reactor
	 * @param thisComparator the comparator between the two
	 * @return the condition, or null when it has nothing to add
	 * @throws IllegalArgumentException when the reactor does not give a scalar
	 */
	private StringBuilder addSelectorToLambda(NounMetadata leftComp, NounMetadata rightComp, String thisComparator) {
		// need to evaluate the lambda on the right
		IReactor reactor = (IReactor) rightComp.getValue();
		NounMetadata nounEvaluated = reactor.execute();

		// the reactor says how its result can be merged into a query. Only a scalar can
		// be the value of a filter
		Map<String, Object> mergeMetadata = reactor.mergeIntoQsMetadata();
		if (mergeMetadata.get(IReactor.MERGE_INTO_QS_FORMAT).equals(IReactor.MERGE_INTO_QS_FORMAT_SCALAR)) {
			return addSelectorToValuesFilter(leftComp, nounEvaluated, thisComparator);
		}

		throw new IllegalArgumentException("Unknown qs format to merge");
	}

	/**
	 * Builds the filter that compares a selector with the result of a subquery. A
	 * new interpreter of this same class composes the subquery.
	 * <p>
	 * The comparator {@code ==} gives {@code Title.Title IN ( SELECT ... )}, and
	 * {@code !=} or {@code <>} gives {@code NOT IN}. Any other comparator is
	 * written as it is, such as {@code Title.Budget > (SELECT ...)}.
	 *
	 * @param leftComp       the noun that holds the selector
	 * @param rightComp      the noun that holds the query struct of the subquery
	 * @param thisComparator the comparator between the two
	 * @return the condition
	 * @throws NullPointerException when the interpreter of the subquery cannot be
	 *                              created
	 */
	protected StringBuilder addSelectorToQueryFilter(NounMetadata leftComp, NounMetadata rightComp,
			String thisComparator) {
		// get the left side
		IQuerySelector leftSelector = (IQuerySelector) leftComp.getValue();
		String leftSelectorExpression = processSelector(leftSelector, false);

		SelectQueryStruct subQs = (SelectQueryStruct) rightComp.getValue();
		// the subquery needs an interpreter of its own, since this one holds the
		// clauses of the outer query. The same class writes the SQL of the same
		// database
		SqlInterpreter innerInterpreter = null;
		try {
			innerInterpreter = this.getClass().getDeclaredConstructor().newInstance();
		} catch (Exception e) {
			logger.error("Failed to create a {} for a subquery filter", this.getClass().getSimpleName(), e);
		}
		if (innerInterpreter == null) {
			throw new NullPointerException("innerInterpreter cannot be null here.");
		}
		// set the necessary references
		innerInterpreter.engine = this.engine;
		innerInterpreter.queryUtil = this.queryUtil;
		innerInterpreter.frame = this.frame;

		innerInterpreter.setQueryStruct(subQs);
		innerInterpreter.setLogger(this.logger);
		String innerQuery = innerInterpreter.composeQuery();

		StringBuilder filterBuilder = new StringBuilder(leftSelectorExpression);
		// a subquery can return several rows, so equals becomes IN and not equals
		// becomes NOT IN
		if (thisComparator.trim().equals("==")) {
			filterBuilder.append(" IN ( ").append(innerQuery).append(" ) ");
		} else if (thisComparator.trim().equals("!=") || thisComparator.equals("<>")) {
			filterBuilder.append(" NOT IN ( ").append(innerQuery).append(" ) ");
		} else {
			filterBuilder.append(" ").append(thisComparator).append(" (").append(innerQuery).append(")");
		}
		return filterBuilder;
	}

	/**
	 * Builds the filter that compares a selector with one or more values.
	 * <p>
	 * The comparator {@code ==} gives
	 * {@code (Title.Genre) IN ( 'Drama' , 'Action' )}, and {@code !=} or {@code <>}
	 * gives {@code NOT IN}. A search comparator, such as {@code ?like}, gives a
	 * {@code LIKE} or {@code NOT LIKE} for each value, joined with {@code OR}. Any
	 * other comparator is written as it is, such as {@code (Title.Budget) > 5}.
	 * <p>
	 * A null among the values is a check of its own, such as
	 * {@code ( (Title.Genre) IS NULL OR (Title.Genre) IN ( 'Drama' ) )}.
	 *
	 * @param leftComp       the noun that holds the selector
	 * @param rightComp      the noun that holds the value or the collection of
	 *                       values
	 * @param thisComparator the comparator between the two
	 * @return the condition, or null when null is the only value and the comparator
	 *         has no null check, such as {@code >}
	 */
	protected StringBuilder addSelectorToValuesFilter(NounMetadata leftComp, NounMetadata rightComp,
			String thisComparator) {
		thisComparator = thisComparator.trim();
		// get the left side
		IQuerySelector leftSelector = (IQuerySelector) leftComp.getValue();
		String leftSelectorExpression = processSelector(leftSelector, false);
		String leftDataType = leftSelector.getDataType();

		// if it is null, then we know we have a column
		// need to grab from metadata
		if (leftDataType == null) {
			String leftConceptProperty = leftSelector.getQueryStructName();
			String[] leftConProp = getConceptProperty(leftConceptProperty);
			String leftConcept = leftConProp[0];
			String leftProperty = leftConProp[1];

			// the OWL stores the type of a key column on its Concept URI, and the type of
			// any other column on its property URI
			if (engine != null && !engine.isBasic()) {
				leftDataType = this.engine
						.getDataTypes("http://semoss.org/ontologies/Concept/" + leftProperty + "/" + leftConcept);
				if (leftDataType == null) {
					leftDataType = this.engine.getDataTypes(
							"http://semoss.org/ontologies/Relation/Contains/" + leftProperty + "/" + leftConcept);
				}
				if (leftDataType != null) {
					leftDataType = leftDataType.replace("TYPE:", "");
				}
			} else if (frame != null) {
				leftDataType = this.frame.getMetaData().getHeaderTypeAsString(leftConceptProperty);
			}
		}

		List<Object> objects = new ArrayList<>();
		// the noun holds a single value or a collection of values
		if (rightComp.getValue() instanceof Collection) {
			objects.addAll((Collection) rightComp.getValue());
		} else {
			objects.add(rightComp.getValue());
		}

		// a null cannot be in a list of values, so it is taken out and checked with IS
		// NULL
		boolean addNullCheck = objects.remove(null);
		boolean nullCheckWithEquals = true;
		// in a column that is not text, the words null and nan cannot be real values,
		// so they also mean null. An empty text does too for an equals filter
		if (leftDataType != null && SemossDataType.isNotString(leftDataType)) {
			if (objects.remove("null")) {
				addNullCheck = true;
			}
			if (objects.remove("nan")) {
				addNullCheck = true;
			}
			if (thisComparator.equals("==") && objects.remove("")) {
				addNullCheck = true;
			}
		}
		if (!addNullCheck) {
			// a search for the word null, or for the letters it starts with, also looks for
			// null
			addNullCheck = IQueryInterpreter.getAllSearchComparators().contains(thisComparator)
					&& (objects.contains("n") || objects.contains("nu") || objects.contains("nul")
							|| objects.contains("null"));
		}

		StringBuilder filterBuilder = null;
		// the first bracket stays open until the end, so that the null check and the
		// values are one condition
		if (addNullCheck) {
			if (thisComparator.equals("==") || IQueryInterpreter.getPosSearchComparators().contains(thisComparator)) {
				filterBuilder = new StringBuilder();
				filterBuilder.append("( (").append(leftSelectorExpression).append(") IS NULL ");
			} else if (thisComparator.equals("!=") || thisComparator.equals("<>")
					|| IQueryInterpreter.getNegSearchComparators().contains(thisComparator)) {
				nullCheckWithEquals = false;
				filterBuilder = new StringBuilder();
				filterBuilder.append("( (").append(leftSelectorExpression).append(") IS NOT NULL ");
			}
		}
		// if there are other instances as well
		// also add that
		// if objects is empty but we didn't add the null check
		// then we will filter on nothing
		if (!objects.isEmpty() || !addNullCheck) {
			if (filterBuilder == null) {
				filterBuilder = new StringBuilder();
			} else {
				// we added a null check above
				if (nullCheckWithEquals) {
					filterBuilder.append("OR ");
				} else {
					filterBuilder.append("AND ");
				}
			}
			boolean isSearch = IQueryInterpreter.getPosSearchComparators().contains(thisComparator);
			boolean isNotSearch = IQueryInterpreter.getNegSearchComparators().contains(thisComparator);
			if (isSearch || isNotSearch) {
				String thisFilterSearch = " LIKE ";
				if (isNotSearch) {
					thisFilterSearch = " NOT" + thisFilterSearch;
				}
				// LIKE takes one pattern, so each value needs its own LIKE. The first value is
				// written here and the loop adds the others
				int i = 0;
				int size = objects.size();
				List<Object> newObjects = new ArrayList<>();
				newObjects.add(objects.get(i));
				// LIKE works on text, so the value is always written as text, and a column that
				// is not known to be text is cast. The pattern is in lower case, since the
				// search ignores case
				String myFilterFormatted = getFormatedObject("STRING", newObjects, thisComparator);
				String searchedText = leftSelectorExpression;
				SemossDataType leftType = SemossDataType.convertStringToDataType(leftDataType);
				if (leftType != SemossDataType.STRING) {
					searchedText = buildTextCast(leftSelectorExpression, leftType);
				}
				filterBuilder.append("( ")
						.append(buildTextSearch(searchedText, thisFilterSearch, myFilterFormatted.toLowerCase()));
				i++;
				for (; i < size; i++) {
					newObjects = new ArrayList<>();
					newObjects.add(objects.get(i));
					myFilterFormatted = getFormatedObject("STRING", newObjects, thisComparator);
					filterBuilder.append(" OR ")
							.append(buildTextSearch(searchedText, thisFilterSearch, myFilterFormatted.toLowerCase()));
				}
				filterBuilder.append(")");
			} else {
				// one comparison covers all the values
				filterBuilder.append("(").append(buildComparedColumn(leftSelectorExpression, leftDataType, objects))
						.append(")");
				String myFilterFormatted = getFormatedObject(leftDataType, objects, thisComparator);

				if (thisComparator.trim().equals("==")) {
					filterBuilder.append(" IN ( ").append(myFilterFormatted).append(" ) ");
				} else if (thisComparator.trim().equals("!=") || thisComparator.equals("<>")) {
					filterBuilder.append(" NOT IN ( ").append(myFilterFormatted).append(" ) ");
				} else {
					filterBuilder.append(" ").append(thisComparator).append(" ").append(myFilterFormatted);
				}
			}
		}

		// close the bracket that the null check opened
		if (addNullCheck && filterBuilder != null) {
			filterBuilder.append(" )");
		}

		return filterBuilder;
	}

	/**
	 * Build the column that a filter compares with its values
	 * 
	 * @param column   the SQL of the column
	 * @param dataType the type of the column, or null when it is not known
	 * @param values   the values it is compared with, without nulls
	 * @return the SQL to compare
	 */
	protected String buildComparedColumn(String column, String dataType, List<Object> values) {
		return column;
	}

	/**
	 * Build the text of a column that is not text, so it can be searched
	 * 
	 * @param column the SQL of the column
	 * @param type   the type of the column, or null when it is not known
	 * @return the SQL of the text
	 */
	protected String buildTextCast(String column, SemossDataType type) {
		return "CAST(" + column + " as " + this.queryUtil.getTextSearchDataTypeName() + ")";
	}

	/**
	 * Build the search of a text value for a pattern, ignoring case
	 * 
	 * @param text       the SQL of the value to search
	 * @param comparator LIKE or NOT LIKE, with a space on each side
	 * @param pattern    the quoted pattern in lower case
	 * @return the SQL of the search
	 */
	protected String buildTextSearch(String text, String comparator, String pattern) {
		return "LOWER(" + text + ") " + comparator + " (" + pattern + ")";
	}

	/**
	 * Builds the filter that compares two selectors, such as
	 * {@code Title.Revenue > Title.Budget}. The comparator {@code ==} is written as
	 * {@code =}, and {@code <>} as {@code !=}.
	 *
	 * @param leftComp       the noun that holds the selector on the left
	 * @param rightComp      the noun that holds the selector on the right
	 * @param thisComparator the comparator between the two
	 * @return the condition
	 */
	protected StringBuilder addSelectorToSelectorFilter(NounMetadata leftComp, NounMetadata rightComp,
			String thisComparator) {
		// get the left side
		IQuerySelector leftSelector = (IQuerySelector) leftComp.getValue();
		IQuerySelector rightSelector = (IQuerySelector) rightComp.getValue();

		/*
		 * Add the filter syntax here once we have the correct physical names
		 */

		StringBuilder filterBuilder = new StringBuilder();
		filterBuilder.append(processSelector(leftSelector, false));
		if (thisComparator.equals("==")) {
			thisComparator = "=";
		} else if (thisComparator.equals("<>")) {
			thisComparator = "!=";
		}
		filterBuilder.append(" ").append(thisComparator).append(" ").append(processSelector(rightSelector, false));

		return filterBuilder;
	}

	/**
	 * Builds the filter that compares constants with constants, such as
	 * {@code 'a' = 'b'}. A side whose type is a decimal is written as numbers, and
	 * any other side as text in single quotes. The comparator {@code ==} is written
	 * as {@code =}, and {@code <>} as {@code !=}.
	 *
	 * @param leftComp   the noun that is written on the left
	 * @param rightComp  the noun that is written on the right
	 * @param comparator the comparator between the two
	 * @return the condition
	 */
	protected StringBuilder addValueToValueFilter(NounMetadata leftComp, NounMetadata rightComp, String comparator) {
		// no side is a column, so there is no column type to follow. The type of the
		// noun decides how its value is written

		PixelDataType lCompType = leftComp.getNounType();
		List<Object> leftObjects = new ArrayList<>();
		// the noun holds a single value or a list of values
		if (leftComp.getValue() instanceof List) {
			leftObjects.addAll((List) leftComp.getValue());
		} else {
			leftObjects.add(leftComp.getValue());
		}
		String leftDataType = null;
		if (lCompType == PixelDataType.CONST_DECIMAL) {
			leftDataType = "NUMBER";
		} else {
			leftDataType = "STRING";
		}
		String leftFilterFormatted = getFormatedObject(leftDataType, leftObjects, comparator);

		PixelDataType rCompType = rightComp.getNounType();
		List<Object> rightObjects = new ArrayList<>();
		// the noun holds a single value or a collection of values
		if (rightComp.getValue() instanceof Collection) {
			rightObjects.addAll((Collection) rightComp.getValue());
		} else {
			rightObjects.add(rightComp.getValue());
		}

		String rightDataType = null;
		if (rCompType == PixelDataType.CONST_DECIMAL) {
			rightDataType = "NUMBER";
		} else {
			rightDataType = "STRING";
		}
		String rightFilterFormatted = getFormatedObject(rightDataType, rightObjects, comparator);

		/*
		 * Add the filter syntax here once we have the correct physical names
		 */

		StringBuilder filterBuilder = new StringBuilder();
		filterBuilder.append(leftFilterFormatted);
		if (comparator.equals("==")) {
			comparator = "=";
		} else if (comparator.equals("<>")) {
			comparator = "!=";
		}
		filterBuilder.append(" ").append(comparator).append(" ").append(rightFilterFormatted);

		return filterBuilder;
	}

	/**
	 * Builds the SQL text of values, separated by commas, such as
	 * {@code 'Drama' , 'Action'}. A number or a boolean is written as it is. A date
	 * and any other value go in single quotes, and in text each quote inside it is
	 * doubled.
	 * <p>
	 * A search comparator adds the wildcard of {@code LIKE} to text:
	 * {@code '%abc%'} for a search, {@code 'abc%'} for begins and {@code '%abc'}
	 * for ends.
	 *
	 * @param dataType   the data type of the values, or null to go by the Java type
	 *                   of the first value
	 * @param objects    the values
	 * @param comparator the comparator that the values are used with
	 * @return the text, which is empty when there are no values
	 */
	public String getFormatedObject(String dataType, List<Object> objects, String comparator) {
		// this will hold the sql acceptable format of the object
		StringBuilder myObj = new StringBuilder();

		// defining variables for looping
		int i = 0;
		int size = objects.size();
		if (size == 0) {
			return "";
		}
		// if we can get the data type from the OWL, lets just use that
		// if we dont have it, we will do type casting...
		if (dataType != null) {
			dataType = dataType.toUpperCase();
			SemossDataType type = SemossDataType.convertStringToDataType(dataType);
			if (SemossDataType.INT == type || SemossDataType.DOUBLE == type || SemossDataType.BOOLEAN == type) {
				// get the first value
				myObj.append(objects.get(0));
				i++;
				// loop through all the other values
				for (; i < size; i++) {
					myObj.append(" , ").append(objects.get(i));
				}
			} else if (SemossDataType.DATE == type || SemossDataType.TIMESTAMP == type) {
				// a search matches any part of the date, so it gets a wildcard on both sides
				String leftWrapper = null;
				String rightWrapper = null;
				boolean isSearch = comparator.equalsIgnoreCase(SEARCH_COMPARATOR)
						|| comparator.equals(NOT_SEARCH_COMPARATOR);
				if (isSearch) {
					leftWrapper = "'%";
					rightWrapper = "%'";
				} else {
					leftWrapper = "'";
					rightWrapper = "'";
				}

				// get the first value
				Object val = objects.get(0);
				String d = formatDate(val, type);
				myObj.append(leftWrapper).append(d).append(rightWrapper);
				i++;
				for (; i < size; i++) {
					val = objects.get(i).toString();
					d = formatDate(val, type);
					myObj.append(" , ").append(leftWrapper).append(d).append(rightWrapper);
				}
			} else {
				// the comparator decides on which side of the text any other text may stand
				String leftWrapper = null;
				String rightWrapper = null;
				boolean isSearch = IQueryInterpreter.getAllSearchComparators().contains(comparator);
				if (comparator.equalsIgnoreCase(SEARCH_COMPARATOR) || comparator.equals(NOT_SEARCH_COMPARATOR)) {
					leftWrapper = "'%";
					rightWrapper = "%'";
				} else if (comparator.equalsIgnoreCase(BEGINS_COMPARATOR) || comparator.equals(NOT_BEGINS_COMPARATOR)) {
					leftWrapper = "'";
					rightWrapper = "%'";
				} else if (comparator.equalsIgnoreCase(ENDS_COMPARATOR) || comparator.equals(NOT_ENDS_COMPARATOR)) {
					leftWrapper = "'%";
					rightWrapper = "'";
				} else {
					leftWrapper = "'";
					rightWrapper = "'";
				}

				// get the first value
				String val = AbstractSqlQueryUtil.escapeForSQLStatement(objects.get(i).toString());
				// a backslash is the escape character of LIKE, so two of them search for one
				if (isSearch && val.contains("\\")) {
					myObj.append(leftWrapper).append(val.replace("\\", "\\\\")).append(rightWrapper);
				} else {
					myObj.append(leftWrapper).append(val).append(rightWrapper);
				}
				i++;
				for (; i < size; i++) {
					val = AbstractSqlQueryUtil.escapeForSQLStatement(objects.get(i).toString());
					// get the other values
					if (isSearch && val.contains("\\")) {
						myObj.append(" , ").append(leftWrapper).append(val.replace("\\", "\\\\")).append(rightWrapper);
					} else {
						myObj.append(" , ").append(leftWrapper).append(val).append(rightWrapper);
					}
				}
			}
		} else {
			// do it based on type casting
			// can't have mixed types
			// so only using first value
			Object object = objects.get(0);
			if (object instanceof Number || object instanceof Boolean) {
				// get the first value
				myObj.append(objects.get(0));
				i++;
				// loop through all the other values
				for (; i < size; i++) {
					myObj.append(" , ").append(objects.get(i));
				}
			} else if (object instanceof java.util.Date || object instanceof java.sql.Date) {
				// a search matches any part of the date, so it gets a wildcard on both sides
				String leftWrapper = null;
				String rightWrapper = null;
				boolean isSearch = comparator.equalsIgnoreCase(SEARCH_COMPARATOR)
						|| comparator.equals(NOT_SEARCH_COMPARATOR);
				if (isSearch) {
					leftWrapper = "'%";
					rightWrapper = "%'";
				} else {
					leftWrapper = "'";
					rightWrapper = "'";
				}

				// get the first value
				String val = objects.get(0).toString();
				String d = Utility.getDate(val);
				myObj.append(leftWrapper).append(d).append(rightWrapper);
				i++;
				for (; i < size; i++) {
					val = objects.get(i).toString();
					d = Utility.getDate(val);
					myObj.append(" , ").append(leftWrapper).append(d).append(rightWrapper);
				}
			} else {
				// the comparator decides on which side of the text any other text may stand
				String leftWrapper = null;
				String rightWrapper = null;
				boolean isSearch = IQueryInterpreter.getAllSearchComparators().contains(comparator);
				if (comparator.equalsIgnoreCase(SEARCH_COMPARATOR) || comparator.equals(NOT_SEARCH_COMPARATOR)) {
					leftWrapper = "'%";
					rightWrapper = "%'";
				} else if (comparator.equalsIgnoreCase(BEGINS_COMPARATOR) || comparator.equals(NOT_BEGINS_COMPARATOR)) {
					leftWrapper = "'";
					rightWrapper = "%'";
				} else if (comparator.equalsIgnoreCase(ENDS_COMPARATOR) || comparator.equals(NOT_ENDS_COMPARATOR)) {
					leftWrapper = "'%";
					rightWrapper = "'";
				} else {
					leftWrapper = "'";
					rightWrapper = "'";
				}

				// get the first value
				String val = AbstractSqlQueryUtil.escapeForSQLStatement(objects.get(i).toString());
				// a backslash is the escape character of LIKE, so two of them search for one
				if (isSearch && val.contains("\\")) {
					myObj.append(leftWrapper).append(val.replace("\\", "\\\\")).append(rightWrapper);
				} else {
					myObj.append(leftWrapper).append(val).append(rightWrapper);
				}
				i++;
				for (; i < size; i++) {
					val = AbstractSqlQueryUtil.escapeForSQLStatement(objects.get(i).toString());
					// get the other values
					if (isSearch && val.contains("\\")) {
						myObj.append(" , ").append(leftWrapper).append(val.replace("\\", "\\\\")).append(rightWrapper);
					} else {
						myObj.append(" , ").append(leftWrapper).append(val).append(rightWrapper);
					}
				}
			}
		}

		return myObj.toString();
	}

	/**
	 * Builds the text of a date or a timestamp, without quotes.
	 * <p>
	 * A {@link SemossDate} is written in its own format, and a
	 * {@link ZonedDateTime} as {@code yyyy-MM-dd HH:mm:ss} in its own zone. Any
	 * other value is read from its text and written as {@code yyyy-MM-dd} for a
	 * date, or with its time for a timestamp. Text that cannot be read this way is
	 * returned as it is.
	 *
	 * @param o        the value
	 * @param dateType {@code DATE} for a date, or any other type for a timestamp
	 * @return the text, or null for a {@link SemossDate} that is not valid
	 */
	protected String formatDate(Object o, SemossDataType dateType) {
		if (o instanceof SemossDate) {
			return ((SemossDate) o).getFormattedDate();
		} else if (o instanceof ZonedDateTime) {
			DateTimeFormatter formatter = new DateTimeFormatterBuilder().appendPattern("yyyy-MM-dd HH:mm:ss")
					.parseDefaulting(ChronoField.HOUR_OF_DAY, 0).parseDefaulting(ChronoField.MINUTE_OF_HOUR, 0)
					.parseDefaulting(ChronoField.SECOND_OF_MINUTE, 0).toFormatter(Locale.ENGLISH);
			return ((ZonedDateTime) o).toLocalDateTime().format(formatter);
		} else {
			if (dateType == SemossDataType.DATE) {
				SemossDate value = SemossDate.genDateObj(o + "");
				if (value != null) {
					return value.getFormatted("yyyy-MM-dd");
				}
			} else {
				SemossDate value = SemossDate.genTimeStampDateObj(o + "");
				// Text with an offset names an exact moment, so it goes to the database as
				// it is, which knows the zone of its own column
				if (value != null && !value.getPattern().contains("X")) {
					return value.getFormattedTimestamp();
				}
			}
		}
		return o + "";
	}

	////////////////////////////////////// end adding filters
	////////////////////////////////////// ////////////////////////////////////////////

	////////////////////////////////////// append order by
	////////////////////////////////////// ////////////////////////////////////////////

	/**
	 * Builds the text of every sort and stores it for
	 * {@link #appendOrderBy(StringBuilder)}.
	 * <p>
	 * A sort on a column gives {@code Title.Budget ASC}. A custom sort, which lists
	 * the values in the order to show them, gives a {@code CASE} expression. A
	 * distinct query must also return that expression, so it is stored for
	 * {@link #addOrderBySelector()} as well.
	 * <p>
	 * A sort is only added when the query returns its alias or column. Any other
	 * sort is skipped.
	 */
	public void addOrderBys() {
		// the sorts of the query struct, and then those of its panels
		List<IQuerySort> orderByList = ((SelectQueryStruct) this.qs).getCombinedOrderBy();

		for (IQuerySort orderBy : orderByList) {
			if (orderBy.getQuerySortType() == IQuerySort.QUERY_SORT_TYPE.COLUMN) {
				QueryColumnOrderBySelector orderBySelector = (QueryColumnOrderBySelector) orderBy;
				String tableConceptualName = orderBySelector.getTable();
				String columnConceptualName = orderBySelector.getColumn();
				ORDER_BY_DIRECTION orderByDir = orderBySelector.getSortDir();

				// a sort without a column names a table, or the alias of a calculated selector
				boolean origPrim = false;
				if (columnConceptualName.equals(SelectQueryStruct.PRIM_KEY_PLACEHOLDER)) {
					origPrim = true;
					columnConceptualName = getPrimKey4Table(tableConceptualName);
				} else if (this.customFromAliasName == null || this.customFromAliasName.isEmpty()) {
					columnConceptualName = getPhysicalPropertyNameFromConceptualName(tableConceptualName,
							columnConceptualName);
				}

				StringBuilder thisOrderBy = new StringBuilder();

				// might want to order by a derived column being returned
				if (origPrim && this.selectorAliases.contains(tableConceptualName)) {
					// an alias stands alone, without a table in front of it
					if (queryUtil.isSelectorKeyword(tableConceptualName)) {
						thisOrderBy.append(queryUtil.getEscapeKeyword(tableConceptualName));
					} else {
						thisOrderBy.append(queryUtil.escapeReferencedAlias(tableConceptualName));
					}
				}
				// account for custom from + sort is a valid column being returned
				else if (this.customFromAliasName != null && !this.customFromAliasName.isEmpty()) {
					String orderByTable = this.customFromAliasName;
					String orderByColumn = queryUtil.escapeReferencedAlias(columnConceptualName);

					if (this.retTableToCols.get(orderByTable).contains(orderByColumn)) {
						thisOrderBy.append(orderByTable).append(".").append(orderByColumn);
					} else {
						continue;
					}
				}
				// account for sort being on table/column being returned
				else if (this.retTableToCols.containsKey(tableConceptualName)
						&& this.retTableToCols.get(tableConceptualName).contains(columnConceptualName)) {
					// these are the physical names
					String orderByTable = getAlias(getPhysicalTableNameFromConceptualName(tableConceptualName));
					String orderByColumn = columnConceptualName;

					// if(columnConceptualName.equals(SelectQueryStruct.PRIM_KEY_PLACEHOLDER)){
					// orderByColumn = getPrimKey4Table(tableConceptualName);
					// } else {
					// orderByColumn =
					// getPhysicalPropertyNameFromConceptualName(tableConceptualName,
					// columnConceptualName);
					// }

					if (queryUtil.isSelectorKeyword(orderByTable)) {
						orderByTable = queryUtil.getEscapeKeyword(orderByTable);
					}
					if (queryUtil.isSelectorKeyword(orderByColumn)) {
						orderByColumn = queryUtil.getEscapeKeyword(orderByColumn);
					}
					thisOrderBy.append(orderByTable).append(".").append(orderByColumn);
				}
				// well, this is not a valid order by to add
				else {
					continue;
				}

				if (orderByDir == ORDER_BY_DIRECTION.ASC) {
					thisOrderBy.append(" ASC ");
				} else {
					thisOrderBy.append(" DESC ");
				}
				this.orderBys.add(thisOrderBy);

			} else if (orderBy.getQuerySortType() == IQuerySort.QUERY_SORT_TYPE.CUSTOM) {
				QueryCustomOrderBy customSort = (QueryCustomOrderBy) orderBy;
				List<Object> customOrder = customSort.getCustomOrder();
				if (customOrder == null || customOrder.isEmpty()) {
					continue;
				}

				QueryColumnSelector orderBySelector = customSort.getColumnToSort();
				String tableConceptualName = orderBySelector.getTable();
				String columnConceptualName = orderBySelector.getColumn();

				boolean origPrim = false;
				if (columnConceptualName.equals(SelectQueryStruct.PRIM_KEY_PLACEHOLDER)) {
					origPrim = true;
					columnConceptualName = getPrimKey4Table(tableConceptualName);
				} else if (this.customFromAliasName == null || this.customFromAliasName.isEmpty()) {
					columnConceptualName = getPhysicalPropertyNameFromConceptualName(tableConceptualName,
							columnConceptualName);
				}

				String oTableName = null;
				String oColumnName = null;
				// might want to order by a derived column being returned
				if (origPrim && this.selectorAliases.contains(tableConceptualName)) {
					// an alias stands alone, without a table in front of it
					if (queryUtil.isSelectorKeyword(tableConceptualName)) {
						oTableName = queryUtil.getEscapeKeyword(tableConceptualName);
					} else {
						oTableName = queryUtil.escapeReferencedAlias(tableConceptualName);
					}
				}
				// account for custom from + sort is a valid column being returned
				else if (this.customFromAliasName != null && !this.customFromAliasName.isEmpty()) {
					String orderByTable = this.customFromAliasName;
					String orderByColumn = queryUtil.escapeReferencedAlias(columnConceptualName);

					if (this.retTableToCols.get(orderByTable).contains(orderByColumn)) {
						oTableName = orderByTable;
						oColumnName = orderByColumn;
					} else {
						continue;
					}
				}
				// account for sort being on table/column being returned
				else if (this.retTableToCols.containsKey(tableConceptualName)
						&& this.retTableToCols.get(tableConceptualName).contains(columnConceptualName)) {
					// these are the physical names
					String orderByTable = getAlias(getPhysicalTableNameFromConceptualName(tableConceptualName));
					String orderByColumn = columnConceptualName;

					// if(columnConceptualName.equals(SelectQueryStruct.PRIM_KEY_PLACEHOLDER)){
					// orderByColumn = getPrimKey4Table(tableConceptualName);
					// } else {
					// orderByColumn =
					// getPhysicalPropertyNameFromConceptualName(tableConceptualName,
					// columnConceptualName);
					// }

					if (queryUtil.isSelectorKeyword(orderByTable)) {
						orderByTable = queryUtil.getEscapeKeyword(orderByTable);
					}
					if (queryUtil.isSelectorKeyword(orderByColumn)) {
						orderByColumn = queryUtil.getEscapeKeyword(orderByColumn);
					}
					oTableName = orderByTable;
					oColumnName = orderByColumn;
				}
				// well, this is not a valid order by to add
				else {
					continue;
				}

				// a column needs its table in front of it. An alias has no column name here
				String identifier = oTableName;
				if (oColumnName != null) {
					identifier += "." + oColumnName;
				}

				StringBuilder thisSort = createCustomOrderBy(identifier, customOrder);
				this.orderBys.add(thisSort);
				if (selectsDistinctRows()) {
					this.orderBySelectors.add(thisSort);
				}
			}
		}
	}

	/**
	 * Adds the stored sorts to the query, such as
	 * {@code ORDER BY Title.Title ASC , Title.Budget DESC}. The query stays as it
	 * is when there are none.
	 *
	 * @param query the query so far, which is changed
	 * @return the same query
	 */
	public StringBuilder appendOrderBy(StringBuilder query) {
		int size = this.orderBys.size();
		for (int i = 0; i < size; i++) {
			if (i == 0) {
				query.append(" ORDER BY ");
			} else {
				query.append(", ");
			}
			query.append(this.orderBys.get(i).toString());
		}
		return query;
	}

	/**
	 * Builds the expression for a custom sort. It gives each value its position in
	 * the list, such as
	 * {@code CASE WHEN Title.Genre='Drama' THEN 0 WHEN Title.Genre='Action' THEN 1 END}.
	 * The expression is null for a value that is not in the list.
	 *
	 * @param identifier the SQL of the column or alias to sort by
	 * @param values     the values in the order to show them; one of them can be
	 *                   null
	 * @return the expression
	 */
	private StringBuilder createCustomOrderBy(String identifier, List<Object> values) {
		int counter = 0;
		StringBuilder builder = new StringBuilder("CASE");
		for (Object val : values) {
			builder.append(" WHEN ").append(identifier);
			if (val == null) {
				builder.append(" IS NULL");
			} else if (val instanceof Number) {
				builder.append("=").append(val);
			} else {
				builder.append("=").append("'").append(AbstractSqlQueryUtil.escapeForSQLStatement(val + ""))
						.append("'");
			}

			builder.append(" THEN ").append(counter++);
		}
		builder.append(" END");
		return builder;
	}

	////////////////////////////////////// end append order
	////////////////////////////////////// by////////////////////////////////////////////

	////////////////////////////////////// append group by
	////////////////////////////////////// ////////////////////////////////////////////

	/**
	 * Adds the GROUP BY clause to the query, such as
	 * {@code GROUP BY Title.Genre, Title.Studio}. A query can group by a column, a
	 * function or an if-else. The query stays as it is when there is nothing to
	 * group by.
	 *
	 * @param query the query so far, which is changed
	 * @return the same query
	 * @throws IllegalArgumentException when a selector to group by has another type
	 */
	public StringBuilder appendGroupBy(StringBuilder query) {
		List<IQuerySelector> groupBy = ((SelectQueryStruct) this.qs).getGroupBy();
		StringBuilder groupByName = new StringBuilder();
		int numGroups = groupBy.size();

		QueryColumnSelector queryColumnSelector = null;
		QueryFunctionSelector queryFunctionSelector = null;

		for (int i = 0; i < numGroups; i++) {
			IQuerySelector groupBySelector = groupBy.get(i);

			String tableConceptualName = null;
			String columnConceptualName = null;

			// a function or an if-else is written as an expression. A column goes on to the
			// lookup of its names below
			if (groupBySelector.getSelectorType() == IQuerySelector.SELECTOR_TYPE.COLUMN) {
				queryColumnSelector = (QueryColumnSelector) groupBySelector;
				tableConceptualName = queryColumnSelector.getTable();
				columnConceptualName = queryColumnSelector.getColumn();
			} else if (groupBySelector.getSelectorType() == IQuerySelector.SELECTOR_TYPE.FUNCTION) {
				if (i > 0) {
					groupByName.append(", ");
				}
				queryFunctionSelector = (QueryFunctionSelector) groupBySelector;
				groupByName.append(processFunctionSelector(queryFunctionSelector));
				continue;
			} else if (groupBySelector.getSelectorType() == IQuerySelector.SELECTOR_TYPE.IF_ELSE) {
				if (i > 0) {
					groupByName.append(", ");
				}
				groupByName.append(processIfElseSelector((QueryIfSelector) groupBySelector, false, false));
				continue;
			} else {
				String errorMessage = "Cannot group by non QueryColumnSelector and QueryFunctionSelector and QueryIfSelector types yet...";
				logger.error("Cannot group by a selector of type {}", groupBySelector.getSelectorType());
				throw new IllegalArgumentException(errorMessage);
			}

			// these are the physical names
			String groupByTable = null;
			String groupByColumn = null;

			// a column of a subquery or of the custom FROM keeps its name. Only a column of
			// a table has a physical name in the OWL
			if (this.subQsAliasNames.contains(tableConceptualName)) {
				// this is a column selector from a projection off a subquery
				groupByTable = tableConceptualName;
				groupByColumn = columnConceptualName;
			} else if (this.customFromAliasName != null && !this.customFromAliasName.isEmpty()) {
				groupByTable = this.customFromAliasName;
				groupByColumn = queryUtil.escapeReferencedAlias(columnConceptualName);
			} else {
				groupByTable = getAlias(getPhysicalTableNameFromConceptualName(tableConceptualName));
				if (columnConceptualName.equals(SelectQueryStruct.PRIM_KEY_PLACEHOLDER)) {
					groupByColumn = getPrimKey4Table(tableConceptualName);
				} else {
					groupByColumn = getPhysicalPropertyNameFromConceptualName(tableConceptualName,
							columnConceptualName);
				}
			}

			// escape reserved words
			if (queryUtil.isSelectorKeyword(groupByTable)) {
				groupByTable = queryUtil.getEscapeKeyword(groupByTable);
			}
			if (queryUtil.isSelectorKeyword(groupByColumn)) {
				groupByColumn = queryUtil.getEscapeKeyword(groupByColumn);
			}

			if (i > 0) {
				groupByName.append(", ");
			}

			groupByName.append(groupByTable).append(".").append(groupByColumn);
		}

		if (numGroups > 0) {
			query.append(" GROUP BY ").append(groupByName);
		}
		return query;
	}

	////////////////////////////////////// end append group
	////////////////////////////////////// by////////////////////////////////////////////

	//////////////////////////////////// caching utility methods
	//////////////////////////////////// /////////////////////////////////////////

	//////////////////////////////////// caching utility methods
	//////////////////////////////////// /////////////////////////////////////////

	/**
	 * Gets the physical name of a table. It is looked up in the OWL once and then
	 * kept. Without an engine, or with a basic one that has no OWL, the given name
	 * is already the physical name.
	 *
	 * @param tablePixelName the name of the table in the query struct
	 * @return the physical name of the table
	 */
	protected String getPhysicalTableNameFromConceptualName(String tablePixelName) {
		// if engine present
		// get the appropriate physical storage name for the table
		if (engine != null && !engine.isBasic()) {
			// if we already have it, just grab from hash
			if (conceptualConceptToPhysicalMap.containsKey(tablePixelName)) {
				return conceptualConceptToPhysicalMap.get(tablePixelName);
			}

			// we dont have it.. so query for it
			String physicalTableUri = this.engine.getPhysicalUriFromPixelSelector(tablePixelName);
			// table name is the instance name of the URI
			String tableName = Utility.getInstanceName(physicalTableUri);
			// store the physical name as well in case we get it later
			conceptualConceptToPhysicalMap.put(tablePixelName, tableName);
			return tableName;
		} else {
			// no engine is defined, just return the value
			return tablePixelName;
		}
	}

	/**
	 * Gets the physical name of a column. It is looked up in the OWL once and then
	 * kept. Without an engine, or with a basic one that has no OWL, the given name
	 * is already the physical name.
	 *
	 * @param tablePixelName  the name of the table in the query struct
	 * @param columnPixelName the name of the column in the query struct
	 * @return the physical name of the column
	 */
	protected String getPhysicalPropertyNameFromConceptualName(String tablePixelName, String columnPixelName) {
		String pixelName = tablePixelName + "__" + columnPixelName;
		if (engine != null && !engine.isBasic()) {
			// if we already have it, just grab from hash
			if (conceptualPropertyToPhysicalMap.containsKey(pixelName)) {
				return conceptualPropertyToPhysicalMap.get(pixelName);
			}
			// we don't have it... so query for it
			String colURI = this.engine.getPhysicalUriFromPixelSelector(pixelName);
			// the class is the name of the column
			String colName = Utility.getClassName(colURI);
			conceptualPropertyToPhysicalMap.put(pixelName, colName);
			return colName;
		} else {
			// no engine is defined, just return the value
			return columnPixelName;
		}
	}

	/**
	 * Gets the key column of a table, for a selector or a join that names a table
	 * without a column. It is looked up in the OWL once and then kept.
	 *
	 * @param conceptualTableName the name of the table in the query struct
	 * @return the key column, which is null when the OWL has none for the table.
	 *         Without an engine, or when the OWL does not know the table, it is the
	 *         given name
	 */
	@Deprecated
	protected String getPrimKey4Table(String conceptualTableName) {
		if (primaryKeyCache.containsKey(conceptualTableName)) {
			return primaryKeyCache.get(conceptualTableName);
		} else if (engine != null && !engine.isBasic()) {
			// we dont have it.. so query for it
			String physicalUri = this.engine.getPhysicalUriFromPixelSelector(conceptualTableName);
			if (physicalUri != null) {
				String primKey = this.engine.getLegacyPrimKey4Table(physicalUri);
				primaryKeyCache.put(conceptualTableName, primKey);
				return primKey;
			}
		}
		return conceptualTableName;
	}

	/**
	 * Gets the alias that the query uses for a table, which is the name of the
	 * table itself.
	 *
	 * @param curTableName the physical name of the table
	 * @return the alias
	 */
	public String getAlias(String curTableName) {
		return curTableName;
		/*
		 * // try to find if the table name has schema in it String [] tableTokens =
		 * curTableName.split("[.]");
		 * 
		 * // now just take the latest one String tableName =
		 * tableTokens[tableTokens.length - 1];
		 * 
		 * // alias already exists if(aliases.containsKey(tableName)) { return
		 * aliases.get(tableName); } else { boolean aliasComplete = false; int count =
		 * 0; String tryAlias = ""; while(!aliasComplete) { if(tryAlias.length()>0){
		 * tryAlias+="_"; //prevent an error where you may create an alias that is a
		 * reserved word (ie, we did this with "as") } tryAlias = (tryAlias +
		 * tableName.charAt(count)).toUpperCase(); aliasComplete =
		 * !aliases.containsValue(tryAlias); count++; } aliases.put(tableName,
		 * tryAlias); return tryAlias; }
		 */
	}

	////////////////////////////// end caching utility methods
	////////////////////////////// //////////////////////////////////////

	/////////////////////////////// other utility methods
	/////////////////////////////// /////////////////////////////////////////

	/**
	 * Gets the columns that join two tables, by their physical names. Each side is
	 * a table or {@code table__column}:
	 * <p>
	 * When both sides name a column, those two columns are the join. When only one
	 * side does, it is joined to the key column of the other table. When neither
	 * side does, the OWL has a relationship between the two tables that names the
	 * columns, and it can hold several pairs. Without an OWL to look in, the names
	 * of that last case are all null.
	 * <p>
	 * The result is kept, so a pair of tables is looked up once.
	 *
	 * @param fromString the left side of the join
	 * @param toString   the right side of the join
	 * @return the pairs of columns, each an array of the left table, left column,
	 *         right table and right column. The list is empty when the OWL has no
	 *         relationship
	 */
	protected List<String[]> getRelationshipConceptProperties(String fromString, String toString) {
		if (relationshipConceptPropertiesMap.containsKey(fromString + "__" + toString)) {
			return relationshipConceptPropertiesMap.get(fromString + "__" + toString);
		}

		String fromTable = null;
		String fromCol = null;
		String toTable = null;
		String toCol = null;

		// see if both the table name and column name are specified for the fromString
		if (fromString.contains("__")) {
			String fromConceptualTable = fromString.substring(0, fromString.indexOf("__"));
			String fromConceptualColumn = fromString.substring(fromString.indexOf("__") + 2);

			// need to make these the physical names
			if (engine != null && !engine.isBasic()) {
				fromTable = getPhysicalTableNameFromConceptualName(fromConceptualTable);
				fromCol = getPhysicalPropertyNameFromConceptualName(fromConceptualTable, fromConceptualColumn);
			} else {
				fromTable = fromConceptualTable;
				fromCol = fromConceptualColumn;
			}
		}

		// see if both the table name and column name are specified for the toString
		if (toString.contains("__")) {
			String toConceptualTable = toString.substring(0, toString.indexOf("__"));
			String toConceptualColumn = toString.substring(toString.indexOf("__") + 2);

			// need to make these the physical names
			if (engine != null && !engine.isBasic()) {
				toTable = getPhysicalTableNameFromConceptualName(toConceptualTable);
				toCol = getPhysicalPropertyNameFromConceptualName(toConceptualTable, toConceptualColumn);
			} else {
				toTable = toConceptualTable;
				toCol = toConceptualColumn;
			}
		}

		// will return an array of values
		List<String[]> retArr = new ArrayList<>();

		// if both have table and property defined, then we know exactly what we need to
		// do
		// for the join... so we are done!

		// however, if one has a property specified and the other doesn't
		// then we want to connect the one table with col specified to the other table
		// using the primary key of that table
		// lets try this for both cases of either toTable or fromTable not being
		// specified
		if (fromTable != null && toTable == null) {
			String[] toConProp = getConceptProperty(toString);
			toTable = toConProp[0];
			toCol = toConProp[1];
			// store the single result
			retArr.add(new String[] { fromTable, fromCol, toTable, toCol });
		}

		else if (fromTable == null && toTable != null) {
			String[] fromConProp = getConceptProperty(fromString);
			fromTable = fromConProp[0];
			fromCol = fromConProp[1];
			// store the single result
			retArr.add(new String[] { fromTable, fromCol, toTable, toCol });
		}

		// if neither has a property specified, use owl to look up foreign key
		// relationship
		else if (engine != null && !engine.isBasic() && (fromCol == null && toCol == null)) // in this case neither has
																							// a property specified.
																							// time to go to owl to get
																							// fk relationship
		{
			String fromURI = null;
			String toURI = null;

			// String fromConceptual = "http://semoss.org/ontologies/Concept/" + fromString;
			// String toConceptual = "http://semoss.org/ontologies/Concept/" + toString;

			fromURI = this.engine.getPhysicalUriFromPixelSelector(fromString);
			toURI = this.engine.getPhysicalUriFromPixelSelector(toString);

			// need to figure out what the predicate is from the owl
			// also need to determine the direction of the relationship -- if it is forward
			// or backward
			String query = "SELECT ?relationship WHERE {<" + fromURI + "> ?relationship <" + toURI
					+ "> } ORDER BY DESC(?relationship)";
			TupleQueryResult res = (TupleQueryResult) this.engine.execOntoSelectQuery(query);
			String predURI = " unable to get pred from owl for " + fromURI + " and " + toURI;
			try {
				if (!res.hasNext()) {
					// the relationship can also be stored from the second table to the first
					query = "SELECT ?relationship WHERE {<" + toURI + "> ?relationship <" + fromURI
							+ "> } ORDER BY DESC(?relationship)";
					if (logger.isDebugEnabled()) {
						logger.debug("Relationship query: {}", query);
					}
					res = (TupleQueryResult) this.engine.execOntoSelectQuery(query);
				}

				// now loop through all of them
				while (res.hasNext()) {
					predURI = res.next().getBinding(res.getBindingNames().get(0)).getValue().toString();
					// the general Relation predicate does not name the columns of the join
					if (predURI.equals("http://semoss.org/ontologies/Relation")) {
						continue;
					}

					// the last part of the predicate names the columns as
					// table.column.table.column. A table can have its schema in front, which makes
					// six parts
					String[] predPieces = Utility.getInstanceName(predURI).split("[.]");
					if (predPieces.length == 4) {
						fromTable = predPieces[0];
						fromCol = predPieces[1];
						toTable = predPieces[2];
						toCol = predPieces[3];
					} else if (predPieces.length == 6) // this is coming in with the schema
					{
						// EHUB_CLM_SDS . EHUB_CLM_EVNT . CLM_EVNT_KEY . EHUB_CLM_SDS .
						// EHUB_CLM_PROV_DMGRPHC . CLM_EVNT_KEY
						// [0] [1] [2] [3] [4] [5]
						fromTable = predPieces[0] + "." + predPieces[1];
						fromCol = predPieces[2];
						toTable = predPieces[3] + "." + predPieces[4];
						toCol = predPieces[5];
					}

					// store all the results
					retArr.add(new String[] { fromTable, fromCol, toTable, toCol });
				}
			} catch (QueryEvaluationException e) {
				logger.error("Failed to query the metadata of relationship {}", predURI, e);
			}
		}
		// if everything is provided
		else {
			retArr.add(new String[] { fromTable, fromCol, toTable, toCol });
		}
		relationshipConceptPropertiesMap.put(fromString + "__" + toString, retArr);
		return retArr;
	}

	/**
	 * Gets the physical table and column of a name. A name such as
	 * {@code Title__Budget} gives that table and column. A name such as
	 * {@code Title} gives the table and its key column.
	 *
	 * @param concept_property the name of a table, or {@code table__column}
	 * @return an array of the physical table and the physical column
	 */
	protected String[] getConceptProperty(String concept_property) {
		String conceptPhysical = null;
		String propertyPhysical = null;

		// if it contains a "__"
		// break the string and get the physical for both parts
		if (concept_property.contains("__")) {
			String concept = concept_property.substring(0, concept_property.indexOf("__"));
			String property = concept_property.substring(concept_property.indexOf("__") + 2);

			conceptPhysical = getPhysicalTableNameFromConceptualName(concept);
			propertyPhysical = getPhysicalPropertyNameFromConceptualName(concept, property);
		} else {
			// if it doesn't contain a "__", then it is just a concept
			// get the physical and the prim key
			conceptPhysical = getPhysicalTableNameFromConceptualName(concept_property);
			propertyPhysical = getPrimKey4Table(concept_property);
		}

		return new String[] { conceptPhysical, propertyPhysical };
	}

	/**
	 * Gets the conditions of the WHERE clause, which are filled when the query is
	 * composed. The clause joins them with {@code AND}.
	 *
	 * @return the text of each condition
	 */
	public List<String> getFilterStatements() {
		return this.filterStatements;
	}

	////////////////////////////////////////// end other utility methods
	////////////////////////////////////////// ///////////////////////////////////////////

	///////////////////////////////////////// test method
	///////////////////////////////////////// /////////////////////////////////////////////////

	// public static void main(String[] args) throws Exception {
	// // load in the engine
	// TestUtilityMethods.loadDIHelper();
	//
	// //TODO: put in correct path for your database
	// String engineProp = "C:\\workspace\\Semoss_Dev\\db\\Movie_RDBMS.smss";
	// RDBMSNativeEngine coreEngine = new RDBMSNativeEngine();
	// coreEngine.setEngineId("Movie_RDBMS");
	// coreEngine.open(engineProp);
	// DIHelper.getInstance().setLocalProperty("Movie_RDBMS", coreEngine);
	// }

	///////////////////////////////////////// end test methods
	///////////////////////////////////////// //////////////////////////////////////////////

}