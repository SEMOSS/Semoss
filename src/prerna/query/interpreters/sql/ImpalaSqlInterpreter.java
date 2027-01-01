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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.TupleQueryResult;

import prerna.algorithm.api.ITableDataFrame;
import prerna.algorithm.api.SemossDataType;
import prerna.engine.api.IDatabaseEngine;
import prerna.query.interpreters.AbstractQueryInterpreter;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter.FILTER_TYPE;
import prerna.query.querystruct.joins.BasicRelationship;
import prerna.query.querystruct.joins.IRelation;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.IQuerySelector.SELECTOR_TYPE;
import prerna.query.querystruct.selectors.IQuerySort;
import prerna.query.querystruct.selectors.QueryArithmeticSelector;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector.ORDER_BY_DIRECTION;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryConstantSelector;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.query.querystruct.selectors.QueryOpaqueSelector;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * Turns a {@link SelectQueryStruct} into a SQL SELECT query for an Impala
 * database.
 * <p>
 * A query struct names tables and columns by their conceptual names. The
 * metadata of the database (the OWL) gives the physical name of each one.
 * Without an engine, or with a basic one that has no OWL, the names are used as
 * they are.
 * <p>
 * Three things are specific to this class. Every alias is in lower case. The
 * query always groups by its selectors, see
 * {@link #appendGroupBy(StringBuilder)}. A query with more than one unique
 * count is written as a join of subqueries, see
 * {@link #createUniqueCountQuery()}.
 * <p>
 * The clauses are collected in fields while a query is composed, and they are
 * not cleared afterwards, so every query needs an interpreter of its own.
 */
public class ImpalaSqlInterpreter extends AbstractQueryInterpreter {

	// this keeps the table aliases
	private Map<String, String> aliases = new HashMap<String, String>();

	// keep track of processed tables used to ensure we don't re-add tables into the
	// from string
	private Map<String, String> tableProcessed = new HashMap<String, String>();

	// we will keep track of the conceptual names to physical names so we don't
	// re-query the owl multiple times
	private transient Map<String, String> conceptualConceptToPhysicalMap = new HashMap<String, String>();
	// need to also keep track of the properties
	private transient Map<String, String> conceptualPropertyToPhysicalMap = new HashMap<String, String>();
	// need to keep track of the primary key for tables
	private transient Map<String, String> primaryKeyCache = new HashMap<String, String>();

	// we can create a statement without an engine...
	// but everything needs to be the physical schema
	private IDatabaseEngine engine;
	private ITableDataFrame frame;

	// the text of each condition, which the WHERE clause joins with AND
	private List<String> filterStatements = new ArrayList<String>();

	// the columns that join two tables. The key is the two names of the join with a
	// double underscore between them
	private transient Map<String, String[]> relationshipConceptPropertiesMap = new HashMap<String, String[]>();

	// the text between SELECT and FROM, and each selector in it
	private String selectors = "";
	private Set<String> selectorList = new HashSet<String>();
	// keep selector alias
	private List<String> selectorAliases = new ArrayList<String>();
	// the columns that the query returns, by the table name of the selector. A sort
	// on a column is only added when the column is in here
	private Map<String, List<String>> retTableToCols = new HashMap<String, List<String>>();
	// how many of the selectors are a unique count
	private int uniqueSelectorCount;
	// each entry is the physical name of a table and its alias
	private List<String[]> froms = new ArrayList<String[]>();
	// store the joins in the object for easy use
	private SqlJoinStructList joinStructList = new SqlJoinStructList();

	private AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.IMPALA);

	/**
	 * Creates an interpreter without an engine or a frame, for a query struct that
	 * already uses the physical names. The interpreter of a subquery is also
	 * created with this constructor, by reflection.
	 */
	public ImpalaSqlInterpreter() {

	}

	/**
	 * Creates an interpreter for a database.
	 *
	 * @param engine the database, whose OWL gives the physical names and the data
	 *               types
	 */
	public ImpalaSqlInterpreter(IDatabaseEngine engine) {
		this.engine = engine;
		this.queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.IMPALA);
	}

	/**
	 * Creates an interpreter for a frame.
	 *
	 * @param frame the frame to query, which also gives the data types of its
	 *              columns
	 */
	public ImpalaSqlInterpreter(ITableDataFrame frame) {
		this.frame = frame;
	}

	/**
	 * Composes the SQL query of the query struct. A {@link HardSelectQueryStruct}
	 * returns the query text it holds.
	 * <p>
	 * The joins are collected before the selectors, since a table is only added to
	 * the FROM tables when there are no joins. A query with more than one unique
	 * count is composed by {@link #createUniqueCountQuery()}.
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

		// we do the joins since when we get to adding the from portion of the query
		// we want to make sure that table is not used within the joins
		addJoins();
		addSelectors();
		addFilters();
		// more than one unique count needs a subquery for each of them, so the query
		// has another form
		if (uniqueSelectorCount > 1) {
			String query = createUniqueCountQuery();
			return query;
		}

		StringBuilder query = new StringBuilder("SELECT ");
		// distinct stays empty. The GROUP BY on every selector already returns each row
		// once
		String distinct = "";
		if (((SelectQueryStruct) this.qs).isDistinct()) {
			// distinct = "DISTINCT ";
		}
		if (this.engine != null && !engine.isBasic() && joinStructList.isEmpty()) {
			// if there are no joins, we know we are querying from a single table
			// the vast majority of the time, there shouldn't be any duplicates if
			// we are selecting all the columns
			String table = froms.get(0)[0];
			if (engine != null && !engine.isBasic()) {
				String physicalUri = engine.getPhysicalUriFromPixelSelector(table);
				if ((engine.getPhysicalConcepts().size() == 1)
						&& (engine.getPropertyUris4PhysicalUri(physicalUri).size() + 1) == selectorList.size()) {
					// plus one is for the concept itself
					// no distinct needed
					query.append(selectors);
				} else {
					query.append(distinct).append(selectors);
				}
			} else {
				query.append(distinct).append(selectors).append(" FROM ");
			}
		} else {
			query.append(distinct).append(selectors);
		}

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

		int numFilters = this.filterStatements.size();
		for (int i = 0; i < numFilters; i++) {
			if (i == 0) {
				query.append(" WHERE ");
			} else {
				query.append(" AND ");
			}
			query.append(this.filterStatements.get(i).toString());
		}
		// boolean firstTime = true;
		// for(String key : this.andWhereFilters.keySet()) {
		// String whereStatement = this.andWhereFilters.get(key);
		// if(firstTime) {
		// firstTime = false;
		// query.append(" WHERE ").append(whereStatement);
		// } else {
		// query.append(" AND ").append(whereStatement);
		// }
		// }
		// for(String key : this.orWhereFilters.keySet()) {
		// String whereStatement = this.orWhereFilters.get(key);
		// if(firstTime) {
		// firstTime = false;
		// query.append(" WHERE ").append(whereStatement);
		// } else {
		// query.append(" OR ").append(whereStatement);
		// }
		// }

		query = appendGroupBy(query);
		query = appendOrderBy(query);

		long limit = ((SelectQueryStruct) this.qs).getLimit();
		long offset = ((SelectQueryStruct) this.qs).getOffset();

		query = this.queryUtil.addLimitOffsetToQuery(query, limit, offset);

		if (query.length() > 500) {
			logger.info("SQL QUERY....  {}...", Utility.cleanLogString(query.substring(0, 500)));
		} else {
			logger.info("SQL QUERY....  {}", Utility.cleanLogString(query.toString()));
		}

		return query.toString();
	}

	////////////////////// MULTIPLE UNIQUE COUNTS////////////////////
	/**
	 * Composes the query for more than one unique count. The columns and the other
	 * functions go in a subquery {@code t0}. Each unique count goes in a subquery
	 * of its own with the same columns, {@code t1}, {@code t2} and so on. The
	 * subqueries are matched on the first column:
	 * <p>
	 * {@code SELECT t0.genre, t1.titles, t2.studios FROM (...) t0 inner join (...) t1 inner join (...) t2 WHERE t0.genre = t1.genre AND t0.genre = t2.genre}
	 * <p>
	 * Each subquery reads from the first FROM table, which {@link #addSelectors()}
	 * must have collected before this is called. The query has the limit and the
	 * offset of the query struct. The filters, the joins and the sorts are not part
	 * of it.
	 *
	 * @return the query
	 */
	public String createUniqueCountQuery() {
		// the selectors are split over the subqueries, so their text is built again
		// from the start
		selectors = "";
		selectorList.clear();
		selectorAliases.clear();
		StringBuilder query1 = new StringBuilder("SELECT ");
		List<IQuerySelector> selectorData = qs.getSelectors();
		// column selectors stored here
		List<IQuerySelector> columnSelectors = new ArrayList<IQuerySelector>();
		// unique selectors stored here
		List<IQuerySelector> unSelectors = new ArrayList<IQuerySelector>();
		// other math/other selectors stored here
		List<IQuerySelector> mathSelectors = new ArrayList<IQuerySelector>();

		// for each selector, add it to the proper list and start appending column and
		// other selectors to the query
		for (int i = 0; i < selectorData.size(); i++) {
			IQuerySelector selector = selectorData.get(i);
			if ((selector.getSelectorType() == IQuerySelector.SELECTOR_TYPE.COLUMN)) {
				columnSelectors.add(selector);
				query1.append("t0." + selector.getAlias() + ", ");
			}
			if ((selector.getSelectorType() == IQuerySelector.SELECTOR_TYPE.FUNCTION)) {
				if (((QueryFunctionSelector) selector).getFunction().equalsIgnoreCase("uniquecount")) {
					unSelectors.add(selector);
				} else {
					mathSelectors.add(selector);
					query1.append("t0." + selector.getAlias() + ", ");
				}
			}

		}
		// add unique selectors to the query
		for (int j = 0; j < unSelectors.size(); j++) {
			IQuerySelector selector = unSelectors.get(j);
			// unique count number j is in the subquery t(j + 1). The last one has no comma
			// after it
			if (j < unSelectors.size() - 1) {
				query1.append("t" + (j + 1) + "." + selector.getAlias() + ", ");
			} else {
				query1.append("t" + (j + 1) + "." + selector.getAlias() + " ");
			}
		}
		query1.append("FROM ");

		for (IQuerySelector selector : columnSelectors) {
			addSelector(selector);
		}

		for (IQuerySelector selector : mathSelectors) {
			addSelector(selector);
		}

		// get the database/table name and add to string

		StringBuilder tableName = new StringBuilder();
		String[] startPoint = froms.get(0);
		tableName.append(startPoint[0]).append(" ").append(startPoint[1]).append(" ");
		query1.append("(SELECT ").append(selectors).append(" FROM ").append(tableName);
		query1 = appendGroupBy(query1);
		query1.append(") t0 inner join ");
		logger.info("{}", query1);

		// the conditions that match each subquery to t0
		StringBuilder queryWhere = new StringBuilder();
		for (int k = 0; k < unSelectors.size(); k++) {
			// a subquery for one unique count, with the same columns as t0 in front of it
			selectors = "";
			for (IQuerySelector selector : columnSelectors) {
				addSelector(selector);
			}
			// query2 is the subquery and query3 is its condition in the WHERE clause
			StringBuilder query2 = new StringBuilder();
			StringBuilder query3 = new StringBuilder();

			IQuerySelector selector = unSelectors.get(k);
			addSelector(selector);
			query2.append("(SELECT ").append(selectors).append(" FROM ").append(tableName);
			query2 = appendGroupBy(query2);
			query2.append(") t").append(k + 1);
			query3.append("t0.").append(columnSelectors.get(0).getAlias()).append(" = t").append(k + 1).append(".")
					.append(columnSelectors.get(0).getAlias());
			if (k < unSelectors.size() - 1) {
				query2.append(" inner join ");
				query3.append(" AND ");
			}
			queryWhere.append(query3);
			query1.append(query2);
		}

		query1.append(" WHERE ").append(queryWhere);

		long limit = ((SelectQueryStruct) this.qs).getLimit();
		long offset = ((SelectQueryStruct) this.qs).getOffset();

		query1 = this.queryUtil.addLimitOffsetToQuery(query1, limit, offset);

		if (query1.length() > 500) {
			logger.info("SQL QUERY....  {}...", Utility.cleanLogString(query1.substring(0, 500)));
		} else {
			logger.info("SQL QUERY....  {}", Utility.cleanLogString(query1.toString()));
		}
		logger.info("{}", query1);
		return query1.toString();
	}

	//////////////////////////// adding selectors
	//////////////////////////// //////////////////////////////////////////

	/**
	 * Adds every selector of the query struct to the SELECT clause, and their
	 * tables to the FROM tables when the query has no joins. It also counts the
	 * selectors that are a unique count.
	 */
	public void addSelectors() {
		uniqueSelectorCount = 0;
		List<IQuerySelector> selectorData = qs.getSelectors();
		for (IQuerySelector selector : selectorData) {
			if (selector.getSelectorType() == IQuerySelector.SELECTOR_TYPE.FUNCTION) {
				// composeQuery writes another query when there is more than one unique count
				if (((QueryFunctionSelector) selector).getFunction().equalsIgnoreCase("uniquecount")) {
					uniqueSelectorCount++;
				}
			}
			addSelector(selector);
		}

	}

	/**
	 * Adds a selector to the SELECT clause under its alias in lower case, such as
	 * {@code Title.Budget AS "budget"}. The selector itself also gets that alias.
	 * The alias is stored, since a sort can use it.
	 *
	 * @param selector the selector to add, whose alias is changed
	 */
	private void addSelector(IQuerySelector selector) {
		String alias = selector.getAlias();
		alias = alias.toLowerCase();
		selector.setAlias(alias);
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
	 * Builds the SQL text of a selector, without its alias. It hands the selector
	 * to the method for its type: constant, column, function, arithmetic or opaque.
	 * The function and arithmetic methods call this one again for the selectors
	 * inside them, so expressions can be nested.
	 *
	 * @param selector           the selector
	 * @param addProcessedColumn whether a column selector is stored as a column
	 *                           that the query returns, which a sort needs. It is
	 *                           false for a column inside an expression or a filter
	 * @return its text, or null when the type of the selector is not supported
	 */
	/*
	 * private String processSelector(IQuerySelector selector, boolean
	 * addProcessedColumn) { IQuerySelector.SELECTOR_TYPE selectorType =
	 * selector.getSelectorType(); if(selectorType ==
	 * IQuerySelector.SELECTOR_TYPE.CONSTANT) {
	 * System.out.println("Selector Type = Constant"); return
	 * processConstantSelector((QueryConstantSelector) selector); } else
	 * if(selectorType == IQuerySelector.SELECTOR_TYPE.COLUMN) {
	 * System.out.println("Selector Type = Column");
	 * 
	 * return processColumnSelector((QueryColumnSelector) selector,
	 * addProcessedColumn); } else if(selectorType ==
	 * IQuerySelector.SELECTOR_TYPE.FUNCTION) {
	 * System.out.println("Selector Type = MultiMath");
	 * 
	 * return processFunctionSelector((QueryFunctionSelector) selector); } else
	 * if(selectorType == IQuerySelector.SELECTOR_TYPE.ARITHMETIC) {
	 * System.out.println("Selector Type = Arithmetic");
	 * 
	 * return processArithmeticSelector((QueryArithmeticSelector) selector); } else
	 * if(selectorType == IQuerySelector.SELECTOR_TYPE.OPAQUE) { return
	 * processOpaqueSelector((QueryOpaqueSelector) selector); }
	 * 
	 * return null; }
	 */
	private String processSelector(IQuerySelector selector, boolean addProcessedColumn) {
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
		}
		return null;
	}

	/**
	 * Builds the text of a constant selector. A number is written as it is, such as
	 * {@code 5}, and any other constant in double quotes, such as {@code "abc"}.
	 *
	 * @param selector the constant selector
	 * @return the text of the constant
	 */
	private String processConstantSelector(QueryConstantSelector selector) {
		Object constant = selector.getConstant();
		if (constant instanceof Number) {
			return constant.toString();
		} else {
			return "\"" + constant + "\"";
		}
	}

	/**
	 * Builds the text of a column selector, such as {@code Title.Budget}, from the
	 * physical names of its table and column. When the query has no joins, the
	 * table is added to the FROM tables.
	 *
	 * @param selector          the column selector
	 * @param notEmbeddedColumn whether the query returns the column itself, so that
	 *                          it is stored for a sort. It is false for a column
	 *                          inside an expression or a filter
	 * @return the alias of the table and the name of the column, with a period
	 *         between them
	 */
	private String processColumnSelector(QueryColumnSelector selector, boolean notEmbeddedColumn) {
		String table = selector.getTable();
		String colName = selector.getColumn();

		String tableAlias = getAlias(getPhysicalTableNameFromConceptualName(table));
		// will be getting the physical column name
		String physicalColName = colName;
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

		// need to perform this check
		// if there are no joins
		// we need to have a from table
		if (this.joinStructList.isEmpty()) {
			addFrom(table, tableAlias);
		}

		// keep track of all the processed columns
		if (notEmbeddedColumn) {
			this.retTableToCols.putIfAbsent(table, new ArrayList<String>());
			this.retTableToCols.get(table).add(colName);
		}

		return tableAlias + "." + physicalColName;
	}

	/**
	 * Builds the text of a function selector, such as
	 * {@code COUNT(DISTINCT Title.Genre)}. The query util gives the name of the
	 * function. Several inner selectors are separated by commas.
	 *
	 * @param selector the function selector
	 * @return the text of the function call
	 */
	private String processFunctionSelector(QueryFunctionSelector selector) {
		List<IQuerySelector> innerSelectors = selector.getInnerSelector();
		String function = selector.getFunction();
		StringBuilder expression = new StringBuilder();
		expression.append(this.queryUtil.getSqlFunctionSyntax(function)).append("(");
		if (selector.isDistinct()) {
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
		expression.append(")");
		return expression.toString();
	}

	/**
	 * Builds the text of an arithmetic selector, such as
	 * {@code (Title.Revenue - Title.Budget)}. A divisor goes in {@code NULLIF},
	 * such as {@code (Title.Revenue / NULLIF(Title.Budget,0))}, so that dividing by
	 * 0 gives null.
	 *
	 * @param selector the arithmetic selector
	 * @return the text of the calculation
	 */
	private String processArithmeticSelector(QueryArithmeticSelector selector) {
		IQuerySelector leftSelector = selector.getLeftSelector();
		IQuerySelector rightSelector = selector.getRightSelector();
		String mathExpr = selector.getMathExpr();

		if (mathExpr.equals("/")) {
			return "(" + processSelector(leftSelector, false) + " " + mathExpr + " NULLIF("
					+ processSelector(rightSelector, false) + ",0))";
		} else {
			return "(" + processSelector(leftSelector, false) + " " + mathExpr + " "
					+ processSelector(rightSelector, false) + ")";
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
	private String processOpaqueSelector(QueryOpaqueSelector selector) {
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
	 * Adds a table to the FROM tables under its physical name, unless it is already
	 * there.
	 *
	 * @param conceptualTableName the name of the table in the query struct
	 * @param alias               the alias of the table in the query
	 */
	private void addFrom(String conceptualTableName, String alias) {
		// need to determine if we can have multiple froms or not
		// we don't want to add the from table multiple times as this is invalid in sql
		if (!tableProcessed.containsKey(conceptualTableName)) {
			tableProcessed.put(conceptualTableName, "true");

			// we want to use the physical table name
			String physicalTableName = getPhysicalTableNameFromConceptualName(conceptualTableName);

			froms.add(new String[] { physicalTableName, alias });
		}
	}

	////////////////////////////////////// end adding from
	////////////////////////////////////// ///////////////////////////////////////

	////////////////////////////////////// adding joins
	////////////////////////////////////// /////////////////////////////////////////////

	/**
	 * Adds every relationship of the query struct that joins two tables to the
	 * joins. Any other type is logged and skipped. The tables are always joined on
	 * equal columns, and the comparator of the relationship is not read.
	 */
	public void addJoins() {
		for (IRelation relationship : qs.getRelations()) {
			if (relationship.getRelationType() == IRelation.RELATION_TYPE.BASIC) {
				BasicRelationship rel = (BasicRelationship) relationship;
				String from = rel.getFromConcept();
				String joinType = rel.getJoinType();
				String to = rel.getToConcept();
//				String comparator = rel.getComparator();
//				if(comparator == null) {
//					comparator = "=";
//				}
				addJoin(from, joinType, to);
			} else {
				logger.info("Cannot process relationship of type: {}", relationship.getRelationType());
			}
		}
//		Map<String, Map<String, List>> relationsData = qs.getRelations();
//		// loop through all the relationships
//		// realize we can be joining on properties within a table
//		for(String startConceptProperty : relationsData.keySet() ) {
//			// the key for this object is the specific type of join to be used
//			// between this instance and all the other ones
//			Map<String, List> joinMap = relationsData.get(startConceptProperty);
//			for(String comparator : joinMap.keySet()) {
//				List<String> joinColumns = joinMap.get(comparator);
//				for(String endConceptProperty : joinColumns) {
//					// go through and perform the actual join
//					addJoin(startConceptProperty, comparator, endConceptProperty);
//				}
//			}
//		}
	}

	/**
	 * Adds a join of two tables to the list of joins. The table of {@code toCol} is
	 * the source of the join and the table of {@code fromCol} its target. A join
	 * from {@code Title} to {@code Studio} is then in the query as
	 * {@code FROM Studio Studio inner join Title Title on Studio.Studio=Title.Studio}.
	 *
	 * @param fromCol  the left side of the relationship, a table or
	 *                 {@code table__column}
	 * @param joinType the type of the join, such as {@code left.outer.join}, whose
	 *                 periods become spaces
	 * @param toCol    the right side of the relationship, a table or
	 *                 {@code table__column}
	 */
	private void addJoin(String fromCol, String joinType, String toCol) {
		// the first two names are the table and column of fromCol, and the last two
		// those of toCol
		String[] relConProp = getRelationshipConceptProperties(fromCol, toCol);
		String targetTable = relConProp[0];
		String targetColumn = relConProp[1];
		String sourceTable = relConProp[2];
		String sourceColumn = relConProp[3];

		String compName = joinType.replace(".", " ");
		SqlJoinStruct jStruct = new SqlJoinStruct();
		jStruct.setJoinType(compName);
		// add source
		jStruct.setSourceTable(sourceTable);
		jStruct.setSourceTableAlias(getAlias(sourceTable));
		jStruct.setSourceCol(sourceColumn);
		// add target
		jStruct.setTargetTable(targetTable);
		jStruct.setTargetTableAlias(getAlias(targetTable));
		jStruct.setTargetCol(targetColumn);

		joinStructList.addJoin(jStruct);
	}

	////////////////////////////////////////// end adding joins
	////////////////////////////////////////// ///////////////////////////////////////

	////////////////////////////////////////// adding filters
	////////////////////////////////////////// ////////////////////////////////////////////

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
	 * type: simple, AND or OR.
	 *
	 * @param filter the filter
	 * @return the condition, or null when the type of the filter is not supported
	 *         or it has nothing to add
	 */
	private StringBuilder processFilter(IQueryFilter filter) {
		IQueryFilter.QUERY_FILTER_TYPE filterType = filter.getQueryFilterType();
		if (filterType == IQueryFilter.QUERY_FILTER_TYPE.SIMPLE) {
			return processSimpleQueryFilter((SimpleQueryFilter) filter);
		} else if (filterType == IQueryFilter.QUERY_FILTER_TYPE.AND) {
			return processAndQueryFilter((AndQueryFilter) filter);
		} else if (filterType == IQueryFilter.QUERY_FILTER_TYPE.OR) {
			return processOrQueryFilter((OrQueryFilter) filter);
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
	private StringBuilder processOrQueryFilter(OrQueryFilter filter) {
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
	private StringBuilder processAndQueryFilter(AndQueryFilter filter) {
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
	 * Builds the text of a filter with a single comparison. What stands on each
	 * side of the comparison decides the method that builds it: a column, values or
	 * a subquery. A filter with values on the left of a column is turned around
	 * first, so {@code 5 < Title.Budget} is built as {@code Title.Budget > 5}.
	 *
	 * @param filter the comparison
	 * @return the condition, or null when its two sides are not supported, such as
	 *         a column against a reactor
	 */
	private StringBuilder processSimpleQueryFilter(SimpleQueryFilter filter) {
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
		} else if (fType == FILTER_TYPE.VALUE_TO_VALUE) {
			// two constants, where the right one is written first
			return addValueToValueFilter(rightComp, leftComp, thisComparator);
		}
		return null;
	}

	/**
	 * Builds the filter that compares a selector with the result of a subquery. The
	 * comparator {@code ==} gives {@code Title.Title IN ( SELECT ... )}, and
	 * {@code !=} or {@code <>} gives {@code NOT IN}. Any other comparator is
	 * written as it is, such as {@code Title.Budget > (SELECT ...)}.
	 * <p>
	 * A new interpreter composes the subquery. It has no engine, so the names in
	 * the subquery are used as they are.
	 *
	 * @param leftComp       the noun that holds the selector
	 * @param rightComp      the noun that holds the query struct of the subquery
	 * @param thisComparator the comparator between the two
	 * @return the condition, or null when the interpreter of the subquery cannot be
	 *         created
	 */
	private StringBuilder addSelectorToQueryFilter(NounMetadata leftComp, NounMetadata rightComp,
			String thisComparator) {
		// get the left side
		IQuerySelector leftSelector = (IQuerySelector) leftComp.getValue();
		String leftSelectorExpression = processSelector(leftSelector, false);

		SelectQueryStruct subQs = (SelectQueryStruct) rightComp.getValue();
		// the subquery needs an interpreter of its own, since this one holds the
		// clauses of the outer query
		ImpalaSqlInterpreter innerInterpreter;
		try {
			innerInterpreter = this.getClass().newInstance();
			if (this.frame != null) {
				// subQs = QueryStructConverter.getPhysicalQs(subQs, this.frame.getMetaData());
			}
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
		} catch (InstantiationException | IllegalAccessException e) {
			logger.error("Failed to instantiate inner SQL interpreter for subquery filter", e);
		}

		return null;
	}

	/**
	 * Builds the filter that compares a selector with one or more values. The
	 * comparator {@code ==} gives {@code (Title.Genre) IN ( 'Drama' , 'Action' )},
	 * and {@code !=} or {@code <>} gives {@code NOT IN}. The search {@code ?like}
	 * gives a {@code LIKE} for each value, joined with {@code OR}. Any other
	 * comparator is written as it is, such as {@code (Title.Budget) > 5}.
	 *
	 * @param leftComp       the noun that holds the selector
	 * @param rightComp      the noun that holds the value or the list of values
	 * @param thisComparator the comparator between the two
	 * @return the condition
	 */
	private StringBuilder addSelectorToValuesFilter(NounMetadata leftComp, NounMetadata rightComp,
			String thisComparator) {
		// get the left side
		IQuerySelector leftSelector = (IQuerySelector) leftComp.getValue();
		String leftSelectorExpression = processSelector(leftSelector, false);
		String leftDataType = leftSelector.getDataType();

		// if it is null, then we know we have a column
		// need to grab from metadata
		if (leftDataType == null) {
			String left_concept_property = leftSelector.getQueryStructName();
			String[] leftConProp = getConceptProperty(left_concept_property);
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
				leftDataType = this.frame.getMetaData().getHeaderTypeAsString(left_concept_property);
			}
		}

		List<Object> objects = new ArrayList<Object>();
		// the noun holds a single value or a list of values
		if (rightComp.getValue() instanceof List) {
			objects.addAll((List) rightComp.getValue());
		} else {
			objects.add(rightComp.getValue());
		}

		StringBuilder filterBuilder = new StringBuilder();
		if (thisComparator.trim().equals("?like")) {
			// LIKE takes one pattern, so each value needs its own LIKE. The first value is
			// written here and the loop adds the others. Both sides are in lower case, so
			// the search ignores case
			int i = 0;
			int size = objects.size();
			List<Object> newObjects = new ArrayList<Object>();
			newObjects.add(objects.get(i));
			String myFilterFormatted = getFormatedObject(leftDataType, newObjects, thisComparator);
			filterBuilder.append("( LOWER(").append(leftSelectorExpression);
			filterBuilder.append(") LIKE (").append(myFilterFormatted.toLowerCase()).append(")");
			i++;
			for (; i < size; i++) {
				newObjects = new ArrayList<Object>();
				newObjects.add(objects.get(i));
				myFilterFormatted = getFormatedObject(leftDataType, newObjects, thisComparator);
				filterBuilder.append(" OR LOWER(").append(leftSelectorExpression);
				filterBuilder.append(") LIKE (").append(myFilterFormatted.toLowerCase()).append(")");
			}
			filterBuilder.append(")");
		} else {
			// one comparison covers all the values
			filterBuilder.append("(").append(leftSelectorExpression).append(")");
			String myFilterFormatted = getFormatedObject(leftDataType, objects, thisComparator);

			if (thisComparator.trim().equals("==")) {
				filterBuilder.append(" IN ( ").append(myFilterFormatted).append(" ) ");
			} else if (thisComparator.trim().equals("!=") || thisComparator.equals("<>")) {
				filterBuilder.append(" NOT IN ( ").append(myFilterFormatted).append(" ) ");
			} else {
				filterBuilder.append(" ").append(thisComparator).append(" ").append(myFilterFormatted);
			}
		}

		return filterBuilder;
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
	private StringBuilder addSelectorToSelectorFilter(NounMetadata leftComp, NounMetadata rightComp,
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
	private StringBuilder addValueToValueFilter(NounMetadata leftComp, NounMetadata rightComp, String comparator) {
		// no side is a column, so there is no column type to follow. The type of the
		// noun decides how its value is written

		PixelDataType lCompType = leftComp.getNounType();
		List<Object> leftObjects = new ArrayList<Object>();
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
		// TODO: NEED TO CONSIDER DATES!!!
		String leftFilterFormatted = getFormatedObject(leftDataType, leftObjects, comparator);

		PixelDataType rCompType = rightComp.getNounType();
		List<Object> rightObjects = new ArrayList<Object>();
		// the noun holds a single value or a list of values
		if (rightComp.getValue() instanceof List) {
			rightObjects.addAll((List) rightComp.getValue());
		} else {
			rightObjects.add(rightComp.getValue());
		}

		String rightDataType = null;
		if (rCompType == PixelDataType.CONST_DECIMAL) {
			rightDataType = "NUMBER";
		} else {
			rightDataType = "STRING";
		}
		// TODO: NEED TO CONSIDER DATES!!!
		String rightFilterFormatted = getFormatedObject(rightDataType, rightObjects, comparator);

		/*
		 * Add the filter syntax here once we have the correct physical names
		 */

		StringBuilder filterBuilder = new StringBuilder();
		filterBuilder.append(leftFilterFormatted.toString());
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
	 * {@code 'Drama' , 'Action'}. A number is written as it is, a date as
	 * {@code 'yyyy-MM-dd'}, and any other value as text in single quotes. In text,
	 * each single quote is doubled, and double quotes and outer spaces are left
	 * out. The search {@code ?like} puts a wildcard on both sides, such as
	 * {@code '%abc%'}.
	 *
	 * @param dataType   the data type of the values, or null to go by the Java type
	 *                   of the first value
	 * @param objects    the values
	 * @param comparator the comparator that the values are used with
	 * @return the text, which is empty when there are no values
	 */
	private String getFormatedObject(String dataType, List<Object> objects, String comparator) {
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
			if (SemossDataType.INT == type || SemossDataType.DOUBLE == type) {
				// get the first value
				myObj.append(objects.get(0));
				i++;
				// loop through all the other values
				for (; i < size; i++) {
					myObj.append(" , ").append(objects.get(i));
				}
			} else if (SemossDataType.DATE == type) {
				// a search matches any part of the date, so it gets a wildcard on both sides
				String leftWrapper = null;
				String rightWrapper = null;
				if (!comparator.equalsIgnoreCase(SEARCH_COMPARATOR)) {
					leftWrapper = "\'";
					rightWrapper = "\'";
				} else {
					leftWrapper = "'%";
					rightWrapper = "%'";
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
				// a search matches any part of the text, so it gets a wildcard on both sides
				String leftWrapper = null;
				String rightWrapper = null;
				if (!comparator.equalsIgnoreCase(SEARCH_COMPARATOR)) {
					leftWrapper = "\'";
					rightWrapper = "\'";
				} else {
					leftWrapper = "'%";
					rightWrapper = "%'";
				}

				// two single quotes inside a SQL text stand for one
				String val = objects.get(0).toString().replace("\"", "").replace("'", "''").trim();
				myObj.append(leftWrapper).append(val).append(rightWrapper);
				i++;
				for (; i < size; i++) {
					val = objects.get(i).toString().replace("\"", "").replace("'", "''").trim();
					myObj.append(" , ").append(leftWrapper).append(val).append(rightWrapper);
				}
			}
		} else {
			// do it based on type casting
			// can't have mixed types
			// so only using first value
			Object object = objects.get(0);
			if (object instanceof Number) {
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
				if (!comparator.equalsIgnoreCase(SEARCH_COMPARATOR)) {
					leftWrapper = "\'";
					rightWrapper = "\'";
				} else {
					leftWrapper = "'%";
					rightWrapper = "%'";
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
				// a search matches any part of the text, so it gets a wildcard on both sides
				String leftWrapper = null;
				String rightWrapper = null;
				if (!comparator.equalsIgnoreCase(SEARCH_COMPARATOR)) {
					leftWrapper = "\'";
					rightWrapper = "\'";
				} else {
					leftWrapper = "'%";
					rightWrapper = "%'";
				}

				// two single quotes inside a SQL text stand for one
				String val = objects.get(0).toString().replace("\"", "").replace("'", "''").trim();
				myObj.append(leftWrapper).append(val).append(rightWrapper);
				i++;
				for (; i < size; i++) {
					val = objects.get(i).toString().replace("\"", "").replace("'", "''").trim();
					myObj.append(" , ").append(leftWrapper).append(val).append(rightWrapper);
				}
			}
		}

		return myObj.toString();
	}

	////////////////////////////////////// end adding filters
	////////////////////////////////////// ////////////////////////////////////////////

	////////////////////////////////////// append order by
	////////////////////////////////////// ////////////////////////////////////////////

	/**
	 * Adds the ORDER BY clause to the query, such as
	 * {@code ORDER BY Title.Title ASC , Title.Budget DESC}. A sort is only added
	 * when the query returns its alias or column. Any other sort, and a custom
	 * sort, is skipped. The query stays as it is when there is no sort to add.
	 *
	 * @param query the query so far, which is changed
	 * @return the same query
	 */
	public StringBuilder appendOrderBy(StringBuilder query) {
		// the sorts of the query struct, and then those of its panels
		List<IQuerySort> orderByList = ((SelectQueryStruct) this.qs).getCombinedOrderBy();
		List<StringBuilder> validOrderBys = new ArrayList<>();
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
				} else {
					columnConceptualName = getPhysicalPropertyNameFromConceptualName(tableConceptualName,
							columnConceptualName);
				}

				StringBuilder thisOrderBy = new StringBuilder();

				// might want to order by a derived column being returned
				if (origPrim && this.selectorAliases.contains((tableConceptualName.toLowerCase()))) {
					// an alias stands alone, without a table in front of it
					// thisOrderBy.append("\"").append(tableConceptualName).append("\"");
					thisOrderBy.append(tableConceptualName);
				}
				// we need to make sure the sort is a valid one!
				// if it is not already processed, there is no way to sort it...
				else if (this.retTableToCols.containsKey(tableConceptualName)) {
					if (this.retTableToCols.get(tableConceptualName).contains(columnConceptualName)) {
						thisOrderBy.append(getAlias(tableConceptualName)).append(".").append(columnConceptualName);
					} else {
						continue;
					}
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
				validOrderBys.add(thisOrderBy);
			}
		}

		int size = validOrderBys.size();
		for (int i = 0; i < size; i++) {
			if (i == 0) {
				query.append(" ORDER BY ");
			} else {
				query.append(", ");
			}
			query.append(validOrderBys.get(i).toString());
		}
		return query;
	}

	////////////////////////////////////// end append order
	////////////////////////////////////// by////////////////////////////////////////////

	////////////////////////////////////// append group by
	////////////////////////////////////// ////////////////////////////////////////////

	/**
	 * Adds the GROUP BY clause to the query, such as
	 * {@code GROUP BY Title.Genre, Title.Studio}. It holds every selector of the
	 * query, where a function is written as its call. The group by of the query
	 * struct is not read.
	 *
	 * @param query the query so far, which is changed
	 * @return the same query
	 * @throws IllegalArgumentException when a selector is not a column or a
	 *                                  function
	 */
	public StringBuilder appendGroupBy(StringBuilder query) {

		List<IQuerySelector> selectorTest = qs.getSelectors();
		String groupByName = null;

		// all columns must be grouped by, This is because if there is a aggregate
		// function, all columns need to be grouped to that aggregate
		for (IQuerySelector iterate : selectorTest) {
			SELECTOR_TYPE type = iterate.getSelectorType();
			// System.out.println(type.toString());
			if (type == IQuerySelector.SELECTOR_TYPE.COLUMN) {
				QueryColumnSelector groupBySelector = (QueryColumnSelector) iterate;
				String tableConceptualName = groupBySelector.getTable();
				String columnConceptualName = groupBySelector.getColumn();

				if (columnConceptualName.equals(SelectQueryStruct.PRIM_KEY_PLACEHOLDER)) {
					columnConceptualName = getPrimKey4Table(tableConceptualName);
				} else {
					columnConceptualName = getPhysicalPropertyNameFromConceptualName(tableConceptualName,
							columnConceptualName);
				}

				if (groupByName == null) {
					groupByName = getAlias(tableConceptualName) + "." + columnConceptualName;
				} else {
					groupByName += ", " + getAlias(tableConceptualName) + "." + columnConceptualName;
				}
			} else if (type == IQuerySelector.SELECTOR_TYPE.FUNCTION) {
				QueryFunctionSelector queryFunctionSelector = (QueryFunctionSelector) iterate;
				groupByName += ", " + processFunctionSelector(queryFunctionSelector);
			} else {
				String errorMessage = "Cannot group by non QueryColumnSelector and QueryFunctionSelector types yet...";
				logger.error("Cannot group by a selector of type {}", type);
				throw new IllegalArgumentException(errorMessage);
			}
		}

		if (groupByName != null) {
			query.append(" GROUP BY ").append(groupByName);
		}
		return query;
	}

	////////////////////////////////////// end append group
	////////////////////////////////////// by////////////////////////////////////////////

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
	 *         Without an engine it is the given name
	 */
	@Deprecated
	protected String getPrimKey4Table(String conceptualTableName) {
		if (primaryKeyCache.containsKey(conceptualTableName)) {
			return primaryKeyCache.get(conceptualTableName);
		} else if (engine != null && !engine.isBasic()) {
			// we dont have it.. so query for it
			String physicalUri = this.engine.getPhysicalUriFromPixelSelector(conceptualTableName);
			String primKey = this.engine.getLegacyPrimKey4Table(physicalUri);
			primaryKeyCache.put(conceptualTableName, primKey);
			return primKey;
		}
		return conceptualTableName;
	}

	/**
	 * Gets the alias that the query uses for a table, which is the name of the
	 * table itself.
	 *
	 * @param curTableName the name of the table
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
	 * columns.
	 * <p>
	 * The result is kept, so a pair of tables is looked up once.
	 *
	 * @param fromString the left side of the join
	 * @param toString   the right side of the join
	 * @return an array of the left table, left column, right table and right
	 *         column. All four are null when neither side names a column and the
	 *         OWL has no relationship to use
	 */
	private String[] getRelationshipConceptProperties(String fromString, String toString) {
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
		}

		else if (fromTable == null && toTable != null) {
			String[] fromConProp = getConceptProperty(fromString);
			fromTable = fromConProp[0];
			fromCol = fromConProp[1];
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

//			String fromConceptual = "http://semoss.org/ontologies/Concept/" + fromString;
//			String toConceptual = "http://semoss.org/ontologies/Concept/" + toString;

			fromURI = this.engine.getPhysicalUriFromPixelSelector(fromString);
			toURI = this.engine.getPhysicalUriFromPixelSelector(toString);

			// need to figure out what the predicate is from the owl
			// also need to determine the direction of the relationship -- if it is forward
			// or backward
			// the sort puts the general Relation predicate after the ones that name the
			// columns of a join
			String query = "SELECT ?relationship WHERE {<" + fromURI + "> ?relationship <" + toURI
					+ "> } ORDER BY DESC(?relationship)";
			logger.info("{}", query);
			TupleQueryResult res = (TupleQueryResult) this.engine.execOntoSelectQuery(query);
			String predURI = " unable to get pred from owl for " + fromURI + " and " + toURI;
			try {
				if (res.hasNext()) {
					predURI = res.next().getBinding(res.getBindingNames().get(0)).getValue().toString();
				} else {
					// the relationship can also be stored from the second table to the first
					query = "SELECT ?relationship WHERE {<" + toURI + "> ?relationship <" + fromURI
							+ "> } ORDER BY DESC(?relationship)";
					logger.info("{}", query);
					res = (TupleQueryResult) this.engine.execOntoSelectQuery(query);
					if (res.hasNext()) {
						predURI = res.next().getBinding(res.getBindingNames().get(0)).getValue().toString();
					}
				}
			} catch (QueryEvaluationException e) {
				logger.info("{}", predURI);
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
		}

		String[] retArr = new String[] { fromTable, fromCol, toTable, toCol };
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
	private String[] getConceptProperty(String concept_property) {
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

	////////////////////////////////////////// end other utility methods
	////////////////////////////////////////// ///////////////////////////////////////////

	///////////////////////////////////////// test method
	///////////////////////////////////////// /////////////////////////////////////////////////

//	public static void main(String[] args) throws Exception {
//		// load in the engine
//		TestUtilityMethods.loadDIHelper();
//
//		//TODO: put in correct path for your database
//		String engineProp = "C:\\workspace\\Semoss_Dev\\db\\Movie_RDBMS.smss";
//		RDBMSNativeEngine coreEngine = new RDBMSNativeEngine();
//		coreEngine.setEngineId("Movie_RDBMS");
//		coreEngine.open(engineProp);
//		DIHelper.getInstance().setLocalProperty("Movie_RDBMS", coreEngine);
//	}

	///////////////////////////////////////// end test methods
	///////////////////////////////////////// //////////////////////////////////////////////

}