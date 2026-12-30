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
package prerna.query.interpreters;

import java.io.IOException;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Vector;

import org.apache.jena.vocabulary.XSD;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.TupleQueryResult;

import prerna.engine.api.IDatabaseEngine;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.AbstractListFilter;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.GenRowFilters;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.query.querystruct.filters.IQueryFilter.QUERY_FILTER_TYPE;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter.FILTER_TYPE;
import prerna.query.querystruct.joins.BasicRelationship;
import prerna.query.querystruct.joins.IRelation;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.IQuerySort;
import prerna.query.querystruct.selectors.QueryArithmeticSelector;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector;
import prerna.query.querystruct.selectors.QueryColumnOrderBySelector.ORDER_BY_DIRECTION;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryConstantSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.reactor.IReactor;
import prerna.reactor.qs.SubQueryExpression;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.ITask;
import prerna.util.Utility;

/**
 * Turns a {@link SelectQueryStruct} into a SPARQL SELECT query for an RDF
 * database.
 * <p>
 * In the query, a concept such as {@code Title} is the variable {@code ?Title},
 * and a property of it such as {@code Budget} is the variable
 * {@code ?Title__Budget}. The WHERE clause ties each variable to its physical
 * URI, which the engine looks up in its metadata (the OWL).
 * <p>
 * Each clause is built in a field of its own, and {@link #composeQuery()} puts
 * them together in the order SPARQL needs. The fields hold one query at a time,
 * so an instance must not build two queries at once.
 */
public class SparqlInterpreter extends AbstractQueryInterpreter {

	private static final Logger classLogger = LogManager.getLogger(SparqlInterpreter.class);

	// string containing the return variable section of the query
	private StringBuilder selectors;
	// keep track of the selectors that are added
	// stores the variable name to the physical uri
	private Map<String, String> addedSelectors;
	// string containing the concept and property definitions
	private StringBuilder selectorWhereClause;
	// string containing the relationships
	private StringBuilder relationshipWhereClause;
	// string containing the filters
	private StringBuilder filtersWhereClause;
	// string containing the bind
	private StringBuilder bindWhereClause;
	// string containing the bindings
	private StringBuilder bindingsWhereClause;
	// string containing the group by clause
	private StringBuilder groupByClause;
	// string containing the havings
	private StringBuilder havingsClause;
	// string containing the sort by clause
	private StringBuilder sortByClause;

	// true once a filter has taken the BINDINGS clause, which a query has only once
	private boolean bindingsAdded = false;

	// map to store the variable name of a column to its alias
	private Map<String, String> selectorAlias;

	// the columns that have a filter, and those that have a filter with a null
	// value
	private Set<String> qsFilteredColumns;
	private Set<String> qsFilteredColumnsToNull;
	// store the engine
	private IDatabaseEngine engine;

	/**
	 * Creates an interpreter without an engine. It can only compose a
	 * {@link HardSelectQueryStruct}, which already holds its query, since the URI
	 * of every concept comes from an engine.
	 */
	public SparqlInterpreter() {

	}

	/**
	 * Creates an interpreter for a database.
	 *
	 * @param engine the engine that gives the URIs of the concepts and properties
	 */
	public SparqlInterpreter(IDatabaseEngine engine) {
		this.engine = engine;
	}

	/**
	 * Composes the SPARQL query of the query struct. A
	 * {@link HardSelectQueryStruct} returns the query text it holds.
	 */
	@Override
	public String composeQuery() {
		// a hard query struct already holds the full text of its query
		if (this.qs instanceof HardSelectQueryStruct) {
			return ((HardSelectQueryStruct) this.qs).getQuery();
		}

		String baseUri = "http://semoss.org/ontologies";
		if (this.engine != null) {
			baseUri = this.engine.getNodeBaseUri();
		}

		// start with empty state, which the steps below fill
		this.selectorAlias = new HashMap<String, String>();
		this.selectorWhereClause = new StringBuilder();
		this.addedSelectors = new HashMap<String, String>();
		GenRowFilters combinedFilters = this.qs.getCombinedFilters();
		// a property with a filter must be there in each row, unless the filter looks
		// for null. Both sets are read when the pattern of a property is added
		qsFilteredColumns = combinedFilters.getAllQsFilteredColumns();
		qsFilteredColumnsToNull = getFilteredColumnsToNull(combinedFilters.getFilters());
		// the joins go before the selectors. An outer join registers the concept that
		// may be missing, and a selector on that concept then does not add a pattern
		// that requires it
		addJoins(this.qs.getRelations());

		addSelectors(this.qs.getSelectors());

		// add the filters
		addFilters(combinedFilters, baseUri);

		// add the havings
		addHavings(this.qs.getHavingFilters(), baseUri);

		// add the group bys
		addGroupClause(((SelectQueryStruct) this.qs).getGroupBy());

		// add sort bys
		addOrderByClause(((SelectQueryStruct) this.qs).getCombinedOrderBy());

		// combine the pieces and return
		StringBuilder query = new StringBuilder();
		String distinct = "";
		if (((SelectQueryStruct) this.qs).isDistinct()) {
			distinct = "DISTINCT ";
		}
		query.append("SELECT ").append(distinct).append(this.selectors.toString());
		query.append(" WHERE { ");
		// a BIND must stand before the patterns that use its variable
		query.append(this.bindWhereClause.toString());
		query.append(this.selectorWhereClause.toString());
		query.append(this.filtersWhereClause.toString());
		query.append(this.relationshipWhereClause.toString());
		query.append("}");
		query.append(this.groupByClause.toString());
		query.append(" ");
		String havingsClauseString = this.havingsClause.toString().trim();
		if (!havingsClauseString.isEmpty()) {
			query.append("HAVING(").append(havingsClauseString).append(") ");
		}
		query.append(this.sortByClause);

		long limit = ((SelectQueryStruct) this.qs).getLimit();
		long offset = ((SelectQueryStruct) this.qs).getOffset();
		if (limit > 0) {
			query.append(" LIMIT ").append(limit);
		}
		if (offset > 0) {
			query.append(" OFFSET ").append(offset);
		}
		query.append(" ");
		// the BINDINGS clause, when a filter made one, closes the query
		query.append(this.bindingsWhereClause.toString());

		if (logger.isDebugEnabled()) {
			if (query.length() > 500) {
				logger.debug("SPARQL QUERY: {}...", query.substring(0, 500));
			} else {
				logger.debug("SPARQL QUERY: {}", query);
			}
		}
		return query.toString();
	}

	/**
	 * Builds the list of variables that the query returns. A selector whose text is
	 * already {@code ?alias} is added as it is. Any other selector is renamed, such
	 * as {@code (COUNT(?Title) AS ?Count_of_Title)}.
	 *
	 * @param selectors the selectors to return, in order
	 */
	private void addSelectors(List<IQuerySelector> selectors) {
		this.selectors = new StringBuilder();
		int numSelectors = selectors.size();
		for (int i = 0; i < numSelectors; i++) {
			IQuerySelector selector = selectors.get(i);
			String alias = selector.getAlias();

			String var = processSelector(selector);
			if (var.equals("?" + alias)) {
				this.selectors.append(var).append(" ");
			} else {
				this.selectors.append("(").append(var).append(" AS ?").append(alias).append(") ");
			}
		}
	}

	/**
	 * Builds the SPARQL text of a selector, without its alias. It hands the
	 * selector to the method for its type: constant, column, function or
	 * arithmetic. The function and arithmetic methods call this one again for the
	 * selectors inside them, so expressions can be nested.
	 *
	 * @param selector the selector
	 * @return its text, or null when the type of the selector is not supported
	 */
	private String processSelector(IQuerySelector selector) {
		IQuerySelector.SELECTOR_TYPE selectorType = selector.getSelectorType();
		if (selectorType == IQuerySelector.SELECTOR_TYPE.CONSTANT) {
			return processConstantSelector((QueryConstantSelector) selector);
		} else if (selectorType == IQuerySelector.SELECTOR_TYPE.COLUMN) {
			return processColumnSelector((QueryColumnSelector) selector);
		} else if (selectorType == IQuerySelector.SELECTOR_TYPE.FUNCTION) {
			return processFunctionSelector((QueryFunctionSelector) selector);
		} else if (selectorType == IQuerySelector.SELECTOR_TYPE.ARITHMETIC) {
			return processArithmeticSelector((QueryArithmeticSelector) selector);
		}
		return null;
	}

	/**
	 * Builds the text of a constant selector. A number is written as it is, such as
	 * {@code 5}, and any other constant in double quotes, such as {@code "abc"}.
	 * <p>
	 * A {@link SubQueryExpression} is run here. When the first value of its first
	 * row is a number, that number is the text. When it is another value, the
	 * constant itself is written in double quotes. When the subquery fails or has
	 * no rows, the text is {@code "NULL"}.
	 *
	 * @param selector the constant selector
	 * @return the text of the constant
	 */
	private String processConstantSelector(QueryConstantSelector selector) {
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
						return "\"" + constant + "\"";
					}
				}
			} catch (Exception e) {
				classLogger.error("Failed to run the subquery of a constant selector", e);
			} finally {
				if (innerTask != null) {
					try {
						innerTask.close();
					} catch (IOException e) {
						classLogger.error("Failed to close the subquery of a constant selector", e);
					}
				}
			}

			// the subquery failed or has no rows
			return "\"NULL\"";
		} else if (constant instanceof Number) {
			return constant.toString();
		} else {
			return "\"" + constant + "\"";
		}
	}

	/**
	 * Builds the text of a column selector, which is a variable such as
	 * {@code ?Title} for a concept or {@code ?Title__Budget} for a property. It
	 * also adds the pattern that defines the variable to the WHERE clause, and
	 * stores the alias of the selector for the ORDER BY clause.
	 *
	 * @param selector the column selector
	 * @return the variable, with its question mark
	 */
	private String processColumnSelector(QueryColumnSelector selector) {
		String concept = selector.getTable();
		String property = selector.getColumn();
		String alias = selector.getAlias();

		/*
		 * START THIS SECTION IS SO WE PROCESS THE COLUMNS THAT ARE NEEDED AND MAKE SURE
		 * THEY ARE DEFINED WITHIN THE WHERE CLAUSE
		 */
		String conceptCleanVarName = Utility.cleanVariableString(concept);
		String cleanVarName = conceptCleanVarName;
		// add the node to the where statement
		addNodeSelectorTriple(conceptCleanVarName, concept);
		// and the property if it is a prop
		if (!property.equals(SelectQueryStruct.PRIM_KEY_PLACEHOLDER)) {
			// make unique based on property
			cleanVarName += "__" + Utility.cleanVariableString(property);
			addNodePropertySelectorTriple(cleanVarName, property, concept, conceptCleanVarName);
		}
		this.selectorAlias.put(cleanVarName, alias);
		return "?" + cleanVarName;
	}

	/**
	 * Builds the text of a function selector, such as
	 * {@code COUNT(DISTINCT ?Title)}. Several inner selectors are separated by
	 * commas. When the selector has a cast, each inner selector is put inside it,
	 * so {@code SUM(?Title__Budget)} becomes {@code SUM(cast(?Title__Budget))}.
	 *
	 * @param selector the function selector
	 * @return the text of the function call
	 */
	private String processFunctionSelector(QueryFunctionSelector selector) {
		List<IQuerySelector> innerSelectors = selector.getInnerSelector();
		String function = selector.getFunction();
		String colCast = selector.getColCast();

		StringBuilder expression = new StringBuilder();
		expression.append(QueryFunctionHelper.convertFunctionToSparqlSyntax(function)).append("(");
		if (selector.isDistinct()) {
			expression.append("DISTINCT ");
		}
		int size = innerSelectors.size();
		for (int i = 0; i < size; i++) {
			if (i > 0) {
				expression.append(",");
			}
			// a cast is itself a function in SPARQL, so it goes around the argument
			if (!colCast.isEmpty()) {
				expression.append(colCast).append("(").append(processSelector(innerSelectors.get(i))).append(")");
			} else {
				expression.append(processSelector(innerSelectors.get(i)));
			}
		}
		expression.append(")");
		return expression.toString();
	}

	/**
	 * Builds the text of an arithmetic selector, which is its two sides with the
	 * operator between them, such as {@code (?Title__Revenue - ?Title__Budget)}.
	 * The parentheses keep the order of a nested calculation.
	 *
	 * @param selector the arithmetic selector
	 * @return the text of the calculation
	 */
	private String processArithmeticSelector(QueryArithmeticSelector selector) {
		IQuerySelector leftSelector = selector.getLeftSelector();
		IQuerySelector rightSelector = selector.getRightSelector();
		String mathExpr = selector.getMathExpr();
		return "(" + processSelector(leftSelector) + " " + mathExpr + " " + processSelector(rightSelector) + ")";
	}

	/**
	 * Adds the pattern that gives the variable of a concept its type,
	 * {@code {?Title <type URI> <concept URI>}}. Nothing is added when the variable
	 * is already registered.
	 *
	 * @param nodeVarName the variable of the concept, without the question mark
	 * @param concept     the name of the concept in the query struct
	 * @return the physical URI of the concept
	 */
	private String addNodeSelectorTriple(String nodeVarName, String concept) {
		if (!this.addedSelectors.containsKey(nodeVarName)) {
			String nodeUri = engine.getPhysicalUriFromPixelSelector(concept);
			// add the pattern around the concept
			this.selectorWhereClause.append("{?").append(nodeVarName).append(" <").append(RDF.TYPE).append("> <")
					.append(nodeUri).append(">}");
			this.addedSelectors.put(nodeVarName, nodeUri);
		}
		return this.addedSelectors.get(nodeVarName);
	}

	/**
	 * Adds the pattern that reads a property of a concept,
	 * {@code {?Title <property URI> ?Title__Budget}}. The pattern is
	 * {@code OPTIONAL} unless the property has a filter that does not look for
	 * null. Nothing is added when the variable is already registered.
	 *
	 * @param propVarName    the variable of the property, without the question mark
	 * @param property       the name of the property in the query struct
	 * @param concept        the name of the concept that has the property
	 * @param conceptVarName the variable of the concept, without the question mark
	 * @return the physical URI of the property
	 */
	private String addNodePropertySelectorTriple(String propVarName, String property, String concept,
			String conceptVarName) {
		if (!this.addedSelectors.containsKey(propVarName)) {
			String propUri = engine.getPhysicalUriFromPixelSelector(concept + "__" + property);
			// a filter on a value can only match a row that has the property, so the
			// pattern is required. In any other case it is OPTIONAL, so that a row without
			// the property is still returned
			if (this.qsFilteredColumns.contains(propVarName) && !this.qsFilteredColumnsToNull.contains(propVarName)) {
				this.selectorWhereClause.append("{?").append(conceptVarName).append(" <").append(propUri).append("> ?")
						.append(propVarName).append("}");
			} else {
				this.selectorWhereClause.append("OPTIONAL{?").append(conceptVarName).append(" <").append(propUri)
						.append("> ?").append(propVarName).append("}");
			}
			this.addedSelectors.put(propVarName, propUri);
		}
		return this.addedSelectors.get(propVarName);
	}

	/**
	 * Adds every relationship of the query struct to the WHERE clause. A
	 * relationship that is not a {@link BasicRelationship} is logged and skipped.
	 *
	 * @param relations the relationships to add
	 */
	private void addJoins(Set<IRelation> relations) {
		this.relationshipWhereClause = new StringBuilder();
		for (IRelation relationship : relations) {
			if (relationship.getRelationType() == IRelation.RELATION_TYPE.BASIC) {
				BasicRelationship rel = (BasicRelationship) relationship;
				String fromNode = rel.getFromConcept();
				String joinType = rel.getJoinType();
				String toNode = rel.getToConcept();
				addJoin(fromNode, joinType, toNode);
			} else {
				logger.info("Cannot process relationship of type: {}", relationship.getRelationType());
			}
		}
	}

	/**
	 * Adds the pattern that connects two concepts,
	 * {@code {?Title <predicate> ?Studio}}. The predicate is the one that the OWL
	 * has from the first concept to the second.
	 * <p>
	 * An inner join requires both concepts and the connection. For the three outer
	 * joins the connection is {@code OPTIONAL}. A left or right outer join also
	 * puts the concept that may be missing inside the {@code OPTIONAL}. Any other
	 * join type adds no pattern.
	 *
	 * @param fromNode the name of the concept on the left of the join
	 * @param joinType {@code inner.join}, {@code left.outer.join},
	 *                 {@code right.outer.join} or {@code outer.join}
	 * @param toNode   the name of the concept on the right of the join
	 * @throws IllegalArgumentException when the OWL has no predicate from the first
	 *                                  concept to the second
	 */
	private void addJoin(String fromNode, String joinType, String toNode) {
		String fromNodeVarName = Utility.cleanVariableString(fromNode);
		String fromURI = this.engine.getPhysicalUriFromPixelSelector(fromNode);
		String toNodeVarName = Utility.cleanVariableString(toNode);
		String toURI = this.engine.getPhysicalUriFromPixelSelector(toNode);

		// look up the predicate in the OWL. The general Relation predicate is filtered
		// out, since it does not say how the two concepts are connected
		String query = "SELECT ?relationship WHERE { {<" + fromURI + "> ?relationship <" + toURI
				+ "> } filter(?relationship != <http://semoss.org/ontologies/Relation>) } ORDER BY DESC(?relationship)";
		TupleQueryResult res = (TupleQueryResult) this.engine.execOntoSelectQuery(query);
		String predURI = null;
		try {
			if (res.hasNext()) {
				predURI = res.next().getBinding(res.getBindingNames().get(0)).getValue().toString();
			}
		} catch (QueryEvaluationException e) {
			logger.error("ERROR in query for metadata between {} and {}", fromURI, toURI);
		}
		if (predURI == null) {
			throw new IllegalArgumentException(
					"Unable to add join because we are unable to find the predicate on the owl");
		}

		// create a random variable name that is unique
//		String randomRelVarName = Utility.getRandomString(6);
		// the join types differ only in which patterns are OPTIONAL. The selectors use
		// the variable of each concept as it is, without a COALESCE of the two sides
		if (joinType.equals("inner.join")) {
			addNodeSelectorTriple(fromNodeVarName, fromNode);
			addNodeSelectorTriple(toNodeVarName, toNode);
//			this.relationshipWhereClause.append("{?").append(randomRelVarName).append(" <").append(RDFS.SUBPROPERTYOF).append("> <").append(predURI).append(">}");
			this.relationshipWhereClause.append("{?").append(fromNodeVarName).append(" <").append(predURI).append("> ?")
					.append(toNodeVarName).append("}");

		} else if (joinType.equals("left.outer.join")) {
			// the left concept is required. The type of the right concept and the
			// connection are optional together
			addNodeSelectorTriple(fromNodeVarName, fromNode);
			this.relationshipWhereClause.append("OPTIONAL {")
//				.append("{?").append(randomRelVarName).append(" <").append(RDFS.SUBPROPERTYOF).append("> <").append(predURI).append(">}")
					.append("{?").append(toNodeVarName).append(" <").append(RDF.TYPE).append("> <").append(toURI)
					.append(">} ").append("{?").append(fromNodeVarName).append(" <").append(predURI).append("> ?")
					.append(toNodeVarName).append("}").append("}");

			// register the right concept, so that a selector on it does not add a pattern
			// that requires it
			this.addedSelectors.put(toNodeVarName, toURI);

		} else if (joinType.equals("right.outer.join")) {
			// the right concept is required. The type of the left concept and the
			// connection are optional together
			addNodeSelectorTriple(toNodeVarName, toNode);
			this.relationshipWhereClause.append("OPTIONAL {")
//			.append("{?").append(randomRelVarName).append(" <").append(RDFS.SUBPROPERTYOF).append("> <").append(predURI).append(">}")
					.append("{?").append(fromNodeVarName).append(" <").append(RDF.TYPE).append("> <").append(fromURI)
					.append(">} ").append("{?").append(fromNodeVarName).append(" <").append(predURI).append("> ?")
					.append(toNodeVarName).append("}").append("}");

			// register the left concept, so that a selector on it does not add a pattern
			// that requires it
			this.addedSelectors.put(fromNodeVarName, fromURI);

		} else if (joinType.equals("outer.join")) {
			// both concepts are required, and only the connection between them is optional
			addNodeSelectorTriple(fromNodeVarName, fromNode);
			addNodeSelectorTriple(toNodeVarName, toNode);
			this.relationshipWhereClause.append("OPTIONAL {")
//				.append("{?").append(randomRelVarName).append(" <").append(RDFS.SUBPROPERTYOF).append("> <").append(predURI).append(">}")
					.append("{?").append(fromNodeVarName).append(" <").append(predURI).append("> ?")
					.append(toNodeVarName).append("}").append("}");
		}
	}

	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////
	//////////////////////// FILTERING //////////////////////////////////
	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////

	/**
	 * Adds the filters to the WHERE clause. Each filter becomes a
	 * {@code FILTER( ... )} of its own, so a row must pass all of them. A filter
	 * that is a single equals comparison can become a {@code BIND} or
	 * {@code BINDINGS} instead, see
	 * {@link #addColToValuesFilter(String, String, List, PixelDataType, boolean, String, boolean)}.
	 *
	 * @param grf     the filters to add
	 * @param baseUri the start of the URI of every instance
	 */
	private void addFilters(GenRowFilters grf, String baseUri) {
		this.filtersWhereClause = new StringBuilder();
		this.bindWhereClause = new StringBuilder();
		this.bindingsWhereClause = new StringBuilder();

		List<IQueryFilter> filters = grf.getFilters();
		for (IQueryFilter filter : filters) {
			// only a filter that stands alone can become a BIND or BINDINGS, since those
			// apply to the whole query. A filter inside an AND or OR must stay a condition
			boolean startSimple = filter.getQueryFilterType() == IQueryFilter.QUERY_FILTER_TYPE.SIMPLE;
			StringBuilder filterSyntax = processFilter(filter, baseUri, startSimple);
			if (filterSyntax != null) {
				// NOTE! we add the filter here and not within the individual methods
				// so we can correctly do AND/OR filtering
				this.filtersWhereClause.append(" FILTER( ").append(filterSyntax.toString()).append(")");
			}
		}
	}

	/**
	 * Builds the condition of the HAVING clause. Each filter is put in parentheses,
	 * and they are joined with {@code &&}.
	 *
	 * @param grf     the filters on aggregated values
	 * @param baseUri the start of the URI of every instance
	 */
	private void addHavings(GenRowFilters grf, String baseUri) {
		this.havingsClause = new StringBuilder();

		List<IQueryFilter> filters = grf.getFilters();
		boolean first = true;
		for (IQueryFilter filter : filters) {
			// do not want this to go through the simple process which would try to add
			// bind() and bindings()
			StringBuilder filterSyntax = processFilter(filter, baseUri, false);
			if (filterSyntax != null) {
				if (first) {
					this.havingsClause.append(" ( ").append(filterSyntax.toString()).append(") ");
					first = false;
				} else {
					this.havingsClause.append(" && ( ").append(filterSyntax.toString()).append(") ");
				}
			}
		}
	}

	/**
	 * Builds the text of a filter. It hands the filter to the method for its type:
	 * simple, AND or OR.
	 *
	 * @param filter      the filter
	 * @param baseUri     the start of the URI of every instance
	 * @param startSimple whether a simple filter may become a {@code BIND} or
	 *                    {@code BINDINGS}
	 * @return the condition, or null when the filter became a {@code BIND} or
	 *         {@code BINDINGS}, or when its type is not supported
	 */
	private StringBuilder processFilter(IQueryFilter filter, String baseUri, boolean startSimple) {
		IQueryFilter.QUERY_FILTER_TYPE filterType = filter.getQueryFilterType();
		if (filterType == IQueryFilter.QUERY_FILTER_TYPE.SIMPLE) {
			return processSimpleQueryFilter((SimpleQueryFilter) filter, baseUri, startSimple);
		} else if (filterType == IQueryFilter.QUERY_FILTER_TYPE.AND) {
			return processAndQueryFilter((AndQueryFilter) filter, baseUri);
		} else if (filterType == IQueryFilter.QUERY_FILTER_TYPE.OR) {
			return processOrQueryFilter((OrQueryFilter) filter, baseUri);
		}
		return null;
	}

	/**
	 * Builds the text of an OR filter, which joins the filters inside it with
	 * {@code ||}, such as {@code (?Title__Budget > "5" || ?Title__Budget < "1")}.
	 *
	 * @param filter  the OR filter
	 * @param baseUri the start of the URI of every instance
	 * @return the condition in parentheses
	 */
	private StringBuilder processOrQueryFilter(OrQueryFilter filter, String baseUri) {
		StringBuilder filterBuilder = new StringBuilder("(");
		List<IQueryFilter> filterList = filter.getFilterList();
		int numAnds = filterList.size();
		for (int i = 0; i < numAnds; i++) {
			if (i != 0) {
				filterBuilder.append(" || ");
			}
			filterBuilder.append(processFilter(filterList.get(i), baseUri, false));
		}
		filterBuilder.append(")");
		return filterBuilder;
	}

	/**
	 * Builds the text of an AND filter, which joins the filters inside it with
	 * {@code &&}, such as {@code (?Title__Budget > "1" && ?Title__Budget < "5")}.
	 *
	 * @param filter  the AND filter
	 * @param baseUri the start of the URI of every instance
	 * @return the condition in parentheses
	 */
	private StringBuilder processAndQueryFilter(AndQueryFilter filter, String baseUri) {
		StringBuilder filterBuilder = new StringBuilder("(");
		List<IQueryFilter> filterList = filter.getFilterList();
		int numAnds = filterList.size();
		for (int i = 0; i < numAnds; i++) {
			if (i != 0) {
				filterBuilder.append(" && ");
			}
			filterBuilder.append(processFilter(filterList.get(i), baseUri, false));
		}
		filterBuilder.append(")");
		return filterBuilder;
	}

	/**
	 * Builds the text of a filter with a single comparison. What stands on each
	 * side of the comparison decides the method that builds it. A filter with its
	 * column on the right is turned around first, so {@code 5 < ?Title__Budget} is
	 * built as {@code ?Title__Budget > 5}.
	 *
	 * @param filter      the comparison
	 * @param baseUri     the start of the URI of every instance
	 * @param startSimple whether the filter may become a {@code BIND} or
	 *                    {@code BINDINGS}
	 * @return the condition, or null when the filter became a {@code BIND} or
	 *         {@code BINDINGS}, or when its two sides are not supported, such as a
	 *         value against a value
	 */
	private StringBuilder processSimpleQueryFilter(SimpleQueryFilter filter, String baseUri, boolean startSimple) {
		NounMetadata leftComp = filter.getLComparison();
		NounMetadata rightComp = filter.getRComparison();
		String thisComparator = filter.getComparator();

		FILTER_TYPE fType = filter.getSimpleFilterType();
		if (fType == FILTER_TYPE.COL_TO_COL) {
			return addSelectorToSelectorFilter(leftComp, rightComp, thisComparator);
		} else if (fType == FILTER_TYPE.COL_TO_VALUES) {
			return addSelectorToValuesFilter(leftComp, rightComp, thisComparator, baseUri, startSimple);
		} else if (fType == FILTER_TYPE.VALUES_TO_COL) {
			// same logic as above, just switch the order and reverse the comparator if it
			// is numeric
			return addSelectorToValuesFilter(rightComp, leftComp,
					IQueryFilter.getReverseNumericalComparator(thisComparator), baseUri, startSimple);
		} else if (fType == FILTER_TYPE.COL_TO_LAMBDA) {
			return addSelectorToLambda(leftComp, rightComp, thisComparator, baseUri, startSimple);
		} else if (fType == FILTER_TYPE.LAMBDA_TO_COL) {
			// same logic as above, just switch the order and reverse the comparator if it
			// is numeric
			return addSelectorToLambda(rightComp, leftComp, IQueryFilter.getReverseNumericalComparator(thisComparator),
					baseUri, startSimple);
		} else if (fType == FILTER_TYPE.VALUE_TO_VALUE) {
			// two constants do not filter a column, so nothing is added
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
	 * @param baseUri        the start of the URI of every instance
	 * @param startSimple    whether the filter may become a {@code BIND} or
	 *                       {@code BINDINGS}
	 * @return the condition, or null when the filter became a {@code BIND} or
	 *         {@code BINDINGS}
	 * @throws IllegalArgumentException when the reactor does not give a scalar
	 */
	private StringBuilder addSelectorToLambda(NounMetadata leftComp, NounMetadata rightComp, String thisComparator,
			String baseUri, boolean startSimple) {
		// need to evaluate the lambda on the right
		IReactor reactor = (IReactor) rightComp.getValue();
		NounMetadata nounEvaluated = reactor.execute();

		// the reactor says how its result can be merged into a query. Only a scalar can
		// be the value of a filter
		Map<String, Object> mergeMetadata = reactor.mergeIntoQsMetadata();
		if (mergeMetadata.get(IReactor.MERGE_INTO_QS_FORMAT).equals(IReactor.MERGE_INTO_QS_FORMAT_SCALAR)) {
			return addSelectorToValuesFilter(leftComp, nounEvaluated, thisComparator, baseUri, startSimple);
		}

		throw new IllegalArgumentException("Unknown qs format to merge");
	}

	/**
	 * Builds the filter that compares two selectors, such as
	 * {@code ?Title__Revenue > ?Title__Budget}. The comparator is written as it is
	 * given.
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

		StringBuilder filterBuilder = new StringBuilder(processSelector(leftSelector)).append(" ")
				.append(thisComparator).append(" ").append(processSelector(rightSelector));

		return filterBuilder;
	}

	/**
	 * Builds the filter that compares a selector with one or more values. A column
	 * selector goes to
	 * {@link #addColToValuesFilter(String, String, List, PixelDataType, boolean, String, boolean)},
	 * and any other selector, such as a function, to
	 * {@link #addComplexExpressionToValuesFilter(String, String, List, PixelDataType)}.
	 *
	 * @param leftComp       the noun that holds the selector
	 * @param rightComp      the noun that holds the value or the collection of
	 *                       values
	 * @param thisComparator the comparator between the two
	 * @param baseUri        the start of the URI of every instance
	 * @param isSimple       whether the filter may become a {@code BIND} or
	 *                       {@code BINDINGS}
	 * @return the condition, or null when the filter became a {@code BIND} or
	 *         {@code BINDINGS}
	 */
	private StringBuilder addSelectorToValuesFilter(NounMetadata leftComp, NounMetadata rightComp,
			String thisComparator, String baseUri, boolean isSimple) {
		IQuerySelector leftSelector = (IQuerySelector) leftComp.getValue();
		String columnExpression = processSelector(leftSelector);

		List<Object> rightObjects = new Vector<Object>();
		// the noun holds a single value or a collection of values
		if (rightComp.getValue() instanceof Collection) {
			rightObjects.addAll((Collection) rightComp.getValue());
		} else {
			rightObjects.add(rightComp.getValue());
		}

		// if we have a simple column, we can try to do optimizations with bind,
		// bindings, etc.
		// if it is complex, we must do Filter
		if (leftSelector instanceof QueryColumnSelector) {
			// the variable starts with a question mark, which the filter methods add
			// themselves
			columnExpression = columnExpression.substring(1);
			boolean isProp = false;
			// the variable of a property is Concept__Property. The names themselves are
			// cleaned and hold no double underscore, so one is only there for a property
			if (columnExpression.contains("__")) {
				isProp = true;
			}
			return addColToValuesFilter(columnExpression, thisComparator, rightObjects, rightComp.getNounType(), isProp,
					baseUri, isSimple);
		} else {
			return addComplexExpressionToValuesFilter(columnExpression, thisComparator, rightObjects,
					rightComp.getNounType());
		}
	}

	/**
	 * Builds the filter that compares an expression with values, such as
	 * {@code (COUNT(?Title)) > "5"^^<double URI>}. A number is written as a typed
	 * double, and any other value as text in double quotes. Several text values are
	 * joined with {@code ||}. For several numbers that separator is added to the
	 * FILTER clause of the query.
	 *
	 * @param leftExpression the SPARQL text of the expression
	 * @param thisComparator the comparator between the expression and each value
	 * @param rightObjects   the values
	 * @param nounType       the type of the values, which decides whether they are
	 *                       written as numbers
	 * @return the condition
	 */
	private StringBuilder addComplexExpressionToValuesFilter(String leftExpression, String thisComparator,
			List<Object> rightObjects, PixelDataType nounType) {
		int numObjects = rightObjects.size();
		StringBuilder filterBuilder = new StringBuilder();
		// modify the == comparator to work on sparql
		if (thisComparator.equals("==")) {
			thisComparator = "=";
		}
		if (nounType == PixelDataType.CONST_DECIMAL || nounType == PixelDataType.CONST_INT) {
			for (int i = 0; i < numObjects; i++) {
				if (i != 0) {
					this.filtersWhereClause.append(" || ");
				}
				filterBuilder.append("(").append(leftExpression).append(") ").append(thisComparator).append(" ")
						.append("\"").append(rightObjects.get(i)).append("\"^^<").append(XSD.xdouble).append(">");
			}
		} else {
			for (int i = 0; i < numObjects; i++) {
				if (i != 0) {
					filterBuilder.append(" || ");
				}
				filterBuilder.append("(").append(leftExpression).append(") ").append(thisComparator).append(" ")
						.append("\"").append(rightObjects.get(i)).append("\"");
			}
		}
		return filterBuilder;
	}

	/**
	 * Builds the filter that compares one variable with values, in the shortest
	 * form that fits:
	 * <p>
	 * An equals filter that stands alone, without a null, needs no condition. One
	 * value becomes {@code BIND("Drama" AS ?Title__Genre)} at the start of the
	 * WHERE clause. Several values become
	 * {@code BINDINGS ?Title__Genre{("Drama")("Action")}} at the end of the query.
	 * Only the first such filter can use {@code BINDINGS}, since a query has one.
	 * <p>
	 * Every other filter is returned as a condition. A search comparator uses
	 * {@code REGEX} without case, a null uses {@code BOUND}, and any other
	 * comparator compares the variable with each value. The conditions of several
	 * values are joined with {@code ||}.
	 * <p>
	 * The value of a property is a literal. The value of a concept is an instance,
	 * so it is written as a URI: the base URI, the type of the concept, a slash and
	 * the value.
	 *
	 * @param leftCleanVarName the variable to filter, without the question mark
	 * @param thisComparator   the comparator between the variable and each value
	 * @param rightObjects     the values to compare with; a null is removed from
	 *                         this list
	 * @param nounType         the type of the values, which decides whether they
	 *                         are written as numbers
	 * @param isProp           true when the variable is a property, false when it
	 *                         is a concept
	 * @param baseUri          the start of the URI of every instance
	 * @param isSimple         whether the filter may become a {@code BIND} or
	 *                         {@code BINDINGS}
	 * @return the condition, or null when the filter became a {@code BIND} or
	 *         {@code BINDINGS}
	 */
	private StringBuilder addColToValuesFilter(String leftCleanVarName, String thisComparator,
			List<Object> rightObjects, PixelDataType nounType, boolean isProp, String baseUri, boolean isSimple) {

		// a null cannot be compared like a value, so it is taken out of the list and
		// tested with BOUND
		boolean addNullCheck = rightObjects.remove(null);
		boolean nullCheckWithEquals = true;
		if (!addNullCheck) {
			// a search for the word null, or for the letters it starts with, also looks for
			// rows without a value
			addNullCheck = IQueryInterpreter.getAllSearchComparators().contains(thisComparator)
					&& (rightObjects.contains("n") || rightObjects.contains("nu") || rightObjects.contains("nul")
							|| rightObjects.contains("null"));
		}
		boolean hasMoreValuesThanNull = !rightObjects.isEmpty();
		if (addNullCheck) {
			// with not equals, the null check and the values must both hold, so they are
			// joined with && further down
			if (thisComparator.equals("!=") || thisComparator.equals("<>")) {
				nullCheckWithEquals = false;
			}
		}

		int numObjects = rightObjects.size();
		if (!addNullCheck && numObjects == 1 && isSimple && thisComparator.equals("==")) {
			// one value: give the variable that value at the start of the WHERE clause
			if (isProp) {
				if (nounType == PixelDataType.CONST_DECIMAL || nounType == PixelDataType.CONST_INT) {
					this.bindWhereClause.append("BIND(\"").append(rightObjects.get(0)).append("\"^^<")
							.append(XSD.xdouble).append("> AS ?").append(leftCleanVarName).append(")");
				} else {
					this.bindWhereClause.append("BIND(\"").append(rightObjects.get(0)).append("\" AS ?")
							.append(leftCleanVarName).append(")");
				}
			} else {
				// the instance name of the concept URI is its type, such as Title
				String concpetType = Utility.getInstanceName(this.addedSelectors.get(leftCleanVarName));
				this.bindWhereClause.append("BIND(<").append(baseUri).append(concpetType).append("/")
						.append(rightObjects.get(0)).append("> AS ?").append(leftCleanVarName).append(")");
			}
			// there is no condition to return, since the BIND does the filtering
			return null;
		} else if (!addNullCheck && !bindingsAdded && isSimple && numObjects > 1 && thisComparator.equals("==")) {
			// several values: list them in the BINDINGS clause. bindingsAdded keeps a
			// second filter from replacing the clause of the first
			this.bindingsWhereClause = new StringBuilder();
			this.bindingsWhereClause.append("BINDINGS ?").append(leftCleanVarName).append("{");
			if (isProp) {
				if (nounType == PixelDataType.CONST_DECIMAL || nounType == PixelDataType.CONST_INT) {
					for (int i = 0; i < numObjects; i++) {
						this.bindingsWhereClause.append("(\"").append(rightObjects.get(i)).append("\"^^<")
								.append(XSD.xdouble).append(">)");
					}
				} else {
					for (int i = 0; i < numObjects; i++) {
						this.bindingsWhereClause.append("(\"").append(rightObjects.get(i)).append("\")");
					}
				}
			} else {
				String concpetType = Utility.getInstanceName(this.addedSelectors.get(leftCleanVarName));
				for (int i = 0; i < numObjects; i++) {
					this.bindingsWhereClause.append("(<").append(baseUri).append(concpetType).append("/")
							.append(rightObjects.get(i)).append(">)");
				}
			}
			this.bindingsWhereClause.append("}");
			this.bindingsAdded = true;
			// there is no condition to return, since the BINDINGS at the end of the query
			// does the filtering
			return null;
		} else {
			// every other filter is written as a condition
			StringBuilder filterBuilder = new StringBuilder();
			// modify the == comparator to work on sparql
			if (thisComparator.equals("==")) {
				thisComparator = "=";
			}

			if (addNullCheck) {
				// BOUND tells whether a variable has a value. A search accepts a row without
				// one, and a not equals or a negative search requires one
				if (thisComparator.equals("==")
						|| IQueryInterpreter.getPosSearchComparators().contains(thisComparator)) {
					filterBuilder.append("!BOUND(?").append(leftCleanVarName).append(")");
				} else if (thisComparator.equals("!=") || thisComparator.equals("<>")
						|| IQueryInterpreter.getNegSearchComparators().contains(thisComparator)) {
					filterBuilder.append("BOUND(?").append(leftCleanVarName).append(")");
				}
			}

			if (hasMoreValuesThanNull) {

				// join the null check to the conditions of the values, which go in parentheses
				if (addNullCheck) {
					if (nullCheckWithEquals) {
						filterBuilder.append(" || (");
					} else {
						filterBuilder.append(" && (");
					}
				}

				// based on the input, set the filter information
				// if it is a like, we will use a regex filter
				// otherwise, normal filter
				if (thisComparator.equals(SEARCH_COMPARATOR) || thisComparator.equals(NOT_SEARCH_COMPARATOR)) {
					// a negative search puts ! in front of each REGEX
					String notFilter = thisComparator.equals(NOT_SEARCH_COMPARATOR) ? "!" : "";
					if (isProp) {
						for (int i = 0; i < numObjects; i++) {
							if (i != 0) {
								filterBuilder.append(" || ");
							}
							filterBuilder.append(notFilter).append("REGEX(STR(?").append(leftCleanVarName)
									.append("), \"").append(rightObjects.get(i)).append("\", 'i')");
						}
					} else {
						// the text of an instance is its URI, so the pattern starts with the URI of its
						// type, and .* allows any text before the value. A percent sign gets two
						// backslashes: the string literal uses up one, and the regular expression reads
						// the other
						String concpetType = Utility.getInstanceName(this.addedSelectors.get(leftCleanVarName));
						for (int i = 0; i < numObjects; i++) {
							if (i != 0) {
								filterBuilder.append(" || ");
							}
							filterBuilder.append(notFilter).append("REGEX(STR(?").append(leftCleanVarName)
									.append("), \"").append(baseUri).append(concpetType).append("/.*")
									.append(rightObjects.get(i).toString().replace("%", "\\\\%")).append("\", 'i')");
						}
					}
				} else if (thisComparator.equals(BEGINS_COMPARATOR) || thisComparator.equals(NOT_BEGINS_COMPARATOR)) {
					// a pattern that starts with ^ only matches at the start of the text
					String notFilter = thisComparator.equals(NOT_BEGINS_COMPARATOR) ? "!" : "";
					if (isProp) {
						for (int i = 0; i < numObjects; i++) {
							if (i != 0) {
								filterBuilder.append(" || ");
							}
							filterBuilder.append(notFilter).append("REGEX(STR(?").append(leftCleanVarName)
									.append("), \"^").append(rightObjects.get(i)).append("\", 'i')");
						}
					} else {
						// the value comes right after the URI of its type, so the name of the instance
						// must start with it
						String concpetType = Utility.getInstanceName(this.addedSelectors.get(leftCleanVarName));
						for (int i = 0; i < numObjects; i++) {
							if (i != 0) {
								filterBuilder.append(" || ");
							}
							filterBuilder.append(notFilter).append("REGEX(STR(?").append(leftCleanVarName)
									.append("), \"").append(baseUri).append(concpetType).append("/")
									.append(rightObjects.get(i).toString().replace("%", "\\\\%")).append("\", 'i')");
						}
					}
				} else if (thisComparator.equals(ENDS_COMPARATOR) || thisComparator.equals(NOT_ENDS_COMPARATOR)) {
					// a pattern that ends with $ only matches at the end of the text
					String notFilter = thisComparator.equals(NOT_ENDS_COMPARATOR) ? "!" : "";
					if (isProp) {
						for (int i = 0; i < numObjects; i++) {
							if (i != 0) {
								filterBuilder.append(" || ");
							}
							filterBuilder.append(notFilter).append("REGEX(STR(?").append(leftCleanVarName)
									.append("), \"").append(rightObjects.get(i)).append("$\", 'i')");
						}
					} else {
						String concpetType = Utility.getInstanceName(this.addedSelectors.get(leftCleanVarName));
						for (int i = 0; i < numObjects; i++) {
							if (i != 0) {
								filterBuilder.append(" || ");
							}
							filterBuilder.append(notFilter).append("REGEX(STR(?").append(leftCleanVarName)
									.append("), \"").append(baseUri).append(concpetType).append("/.*")
									.append(rightObjects.get(i).toString().replace("%", "\\\\%")).append("$\", 'i')");
						}
					}
				} else {
					// compare the variable with each value: a typed double for a number, quoted
					// text for another literal, and a URI for an instance
					if (isProp) {
						if (nounType == PixelDataType.CONST_DECIMAL || nounType == PixelDataType.CONST_INT) {
							for (int i = 0; i < numObjects; i++) {
								if (i != 0) {
									filterBuilder.append(" || ");
								}
								filterBuilder.append("?").append(leftCleanVarName).append(" ").append(thisComparator)
										.append(" ").append("\"").append(rightObjects.get(i)).append("\"^^<")
										.append(XSD.xdouble).append(">");
							}
						} else {
							for (int i = 0; i < numObjects; i++) {
								if (i != 0) {
									filterBuilder.append(" || ");
								}
								filterBuilder.append("?").append(leftCleanVarName).append(" ").append(thisComparator)
										.append(" ").append("\"").append(rightObjects.get(i)).append("\"");
							}
						}
					} else {
						String concpetType = Utility.getInstanceName(this.addedSelectors.get(leftCleanVarName));
						for (int i = 0; i < numObjects; i++) {
							if (i != 0) {
								filterBuilder.append(" || ");
							}
							filterBuilder.append("?").append(leftCleanVarName).append(" ").append(thisComparator)
									.append(" ").append("<").append(baseUri).append(concpetType).append("/")
									.append(rightObjects.get(i)).append(">");
						}
					}
				}

				// close if added null check
				if (addNullCheck) {
					filterBuilder.append(")");
				}
			}

			return filterBuilder;
		}
	}

	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////
	//////////////////////// OTHER PARAMS ///////////////////////////////
	/////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////

	/**
	 * Builds the GROUP BY clause, such as {@code GROUP BY ?Title ?Title__Genre}.
	 * The clause is empty when there is nothing to group by.
	 *
	 * @param groupBy the selectors to group by
	 * @throws IllegalArgumentException when one of them is not a column selector
	 */
	private void addGroupClause(List<IQuerySelector> groupBy) {
		this.groupByClause = new StringBuilder();
		int numGroups = groupBy.size();
		if (numGroups == 0) {
			return;
		}

		this.groupByClause.append(" GROUP BY");
		for (int i = 0; i < numGroups; i++) {
			IQuerySelector groupBySelector = groupBy.get(i);

			if (groupBySelector.getSelectorType() == IQuerySelector.SELECTOR_TYPE.COLUMN) {
				QueryColumnSelector gSelect = (QueryColumnSelector) groupBySelector;
				String tableName = gSelect.getTable();
				String columnName = gSelect.getColumn();

				// build the variable name the same way as processColumnSelector does
				String varName = Utility.cleanVariableString(tableName);
				if (!columnName.equals(SelectQueryStruct.PRIM_KEY_PLACEHOLDER)) {
					varName += "__" + Utility.cleanVariableString(columnName);
				}
				this.groupByClause.append(" ?").append(varName);
			} else {
				String errorMessage = "Error: Cannot group by non QueryColumnSelector type yet...";
				logger.error("Cannot group by a selector of type {}", groupBySelector.getSelectorType());
				throw new IllegalArgumentException(errorMessage);
			}
		}
	}

	/**
	 * Builds the ORDER BY clause, such as
	 * {@code ORDER BY ASC(?Title) DESC(?Title__Budget)}. A column that has an alias
	 * in the query is sorted by that alias. A sort that is not on a column is
	 * skipped. The clause is empty when there is nothing to sort by.
	 *
	 * @param orderByList the sorts, the most important one first
	 */
	private void addOrderByClause(List<IQuerySort> orderByList) {
		this.sortByClause = new StringBuilder();
		int numOrders = orderByList.size();
		if (numOrders == 0) {
			return;
		}

		this.sortByClause.append(" ORDER BY");
		for (int i = 0; i < numOrders; i++) {
			IQuerySort orderBy = orderByList.get(i);
			if (orderBy.getQuerySortType() == IQuerySort.QUERY_SORT_TYPE.COLUMN) {
				QueryColumnOrderBySelector gSelect = (QueryColumnOrderBySelector) orderBy;
				String tableName = gSelect.getTable();
				String columnName = gSelect.getColumn();
				ORDER_BY_DIRECTION sortDirection = gSelect.getSortDir();

				// build the variable name the same way as processColumnSelector does
				String varName = Utility.cleanVariableString(tableName);
				if (!columnName.equals(SelectQueryStruct.PRIM_KEY_PLACEHOLDER)) {
					varName += "__" + Utility.cleanVariableString(columnName);
				}

				if (sortDirection == ORDER_BY_DIRECTION.ASC) {
					this.sortByClause.append(" ASC(");
				} else {
					this.sortByClause.append(" DESC(");
				}

				// use the alias when the column is one that a selector uses
				if (this.selectorAlias.containsKey(varName)) {
					this.sortByClause.append("?").append(this.selectorAlias.get(varName));
				} else {
					this.sortByClause.append("?").append(varName);
				}
				// remember to close the direction block
				this.sortByClause.append(") ");
			}
		}
	}

	/**
	 * Finds the columns that have a filter with a null among its values. The
	 * pattern of such a property must stay {@code OPTIONAL}, since a required
	 * pattern leaves out the rows without a value. The filters inside an AND or OR
	 * filter are looked through as well.
	 *
	 * @param filters the filters to look through
	 * @return the names of the columns, such as {@code Title__Budget}
	 */
	private Set<String> getFilteredColumnsToNull(List<IQueryFilter> filters) {
		Set<String> qsColumnsEqualNull = new HashSet<String>();
		for (IQueryFilter f : filters) {
			if (f.getQueryFilterType() == QUERY_FILTER_TYPE.SIMPLE) {
				SimpleQueryFilter simpleF = (SimpleQueryFilter) f;

				IQuerySelector selector = null;
				Object val = null;
				if (simpleF.getSimpleFilterType() == SimpleQueryFilter.FILTER_TYPE.COL_TO_VALUES) {
					selector = (IQuerySelector) simpleF.getLComparison().getValue();
					val = simpleF.getRComparison().getValue();
				} else if (simpleF.getSimpleFilterType() == SimpleQueryFilter.FILTER_TYPE.VALUES_TO_COL) {
					val = simpleF.getLComparison().getValue();
					selector = (IQuerySelector) simpleF.getRComparison().getValue();
				} else {
					// ignore other types
					continue;
				}

				if (val == null) {
					qsColumnsEqualNull.add(selector.getQueryStructName());
				} else {
					if (val instanceof List) {
						if (((List) val).contains(null)) {
							qsColumnsEqualNull.add(selector.getQueryStructName());
						}
					}
				}
			} else if (f.getQueryFilterType() == QUERY_FILTER_TYPE.OR
					|| f.getQueryFilterType() == QUERY_FILTER_TYPE.AND) {
				AbstractListFilter listF = (AbstractListFilter) f;
				qsColumnsEqualNull.addAll(getFilteredColumnsToNull(listF.getFilterList()));
			}
		}

		return qsColumnsEqualNull;
	}
}
