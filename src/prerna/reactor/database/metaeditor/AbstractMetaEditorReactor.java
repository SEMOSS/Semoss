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
package prerna.reactor.database.metaeditor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.jena.vocabulary.OWL;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.vocabulary.RDFS;

import prerna.ds.r.RDataTable;
import prerna.ds.r.RSyntaxHelper;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.impl.owl.AbstractOWLEngine;
import prerna.engine.impl.owl.WriteOWLEngine;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.reactor.AbstractReactor;
import prerna.reactor.frame.r.util.IRJavaTranslator;
import prerna.reactor.imports.ImportUtility;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

/**
 * Base class of the reactors that read and edit the OWL metadata of a database,
 * such as its tables, columns, descriptions and relationships. It holds the
 * steps that several of them share: choosing the tables to look at, removing a
 * triple, and keeping the relationship edits of the user in an R frame.
 * <p>
 * The R frame is passed with the {@code store} key. Each of its rows is one
 * edit, with the columns {@code sourceTable}, {@code sourceCol},
 * {@code targetTable}, {@code targetCol} and {@code action}.
 */
public abstract class AbstractMetaEditorReactor extends AbstractReactor {

	/**
	 * The predicates whose object is a plain value and not a URI, see
	 * {@link #objectIsLiteral(String)}.
	 */
	protected static Set<String> literalPreds = new HashSet<String>();
	static {
		literalPreds.add(RDFS.LABEL.toString());
		literalPreds.add(RDFS.DOMAIN.toString());
		literalPreds.add(OWL.sameAs.toString());
		literalPreds.add(RDFS.COMMENT.toString());
		literalPreds.add(AbstractOWLEngine.SEMOSS_URI_PREFIX + AbstractOWLEngine.DEFAULT_PROP_CLASS + "/UNIQUE");
		literalPreds.add(AbstractOWLEngine.CONCEPTUAL_RELATION_URI);
	}

	/** The key of the parameter with the conceptual name of a table or column. */
	protected static final String CONCEPTUAL_NAME = "conceptual";
	/** The key of the parameter with the names of the tables to look at. */
	protected static final String TABLES_FILTER = ReactorKeysEnum.TABLES.getKey();
	/**
	 * The key of the parameter with the R frame that stores the edits of the user.
	 */
	protected static final String STORE_VALUES_FRAME = "store";

	/**
	 * Gets the base folder of the application.
	 *
	 * @return the folder, or null when it cannot be read
	 */
	protected String getBaseFolder() {
		String baseFolder = null;
		try {
			baseFolder = Utility.getBaseFolder();
		} catch (Exception ignored) {
			// logger.info("No BaseFolder detected... most likely running as test...");
		}
		return baseFolder;
	}

	/**
	 * Removes one triple from the OWL. The triple is a row of a query on the OWL.
	 *
	 * @param headerRows the row, with the subject, the predicate and the object in
	 *                   this order
	 * @param owlEngine  the write engine of the OWL that holds the triple
	 */
	protected void executeRemoveQuery(IHeadersDataRow headerRows, WriteOWLEngine owlEngine) {
		Object[] raw = headerRows.getRawValues();
		String s = raw[0].toString();
		String p = raw[1].toString();
		String o = raw[2].toString();
		// The last element of the triple tells the engine whether the object is a URI
		boolean isLiteral = objectIsLiteral(p);
		if (isLiteral) {
			// The raw form of a literal has quotes and can carry its data type, so the
			// plain value is used
			owlEngine.removeFromBaseEngine(new Object[] { s, p, headerRows.getValues()[2], !isLiteral });
		} else {
			owlEngine.removeFromBaseEngine(new Object[] { s, p, o, !isLiteral });
		}
	}

	/**
	 * Reads the tables that the user wants to look at from the {@code tables}
	 * parameter.
	 *
	 * @return the table names, or an empty list when the parameter is missing,
	 *         which stands for every table
	 * @throws IllegalArgumentException if exactly one table is given, since a
	 *                                  relationship needs two
	 */
	protected List<String> getTableFilters() {
		List<String> filters = new ArrayList<>();
		GenRowStruct grs = this.store.getGenRowStruct(TABLES_FILTER);
		if (grs != null && !grs.isEmpty()) {
			for (int i = 0; i < grs.size(); i++) {
				filters.add(grs.get(i).toString());
			}
		}

		if (filters.size() == 1) {
			throw new IllegalArgumentException("Must define at least 2 tables");
		}

		return filters;
	}

	/**
	 * Lists the columns of a database as two lists that belong together. The first
	 * list has the table and the second list the column, so the same index in both
	 * describes one column. A table is repeated for each of its columns.
	 *
	 * @param database     the database whose metadata is read
	 * @param tableFilters the names of the tables to include, or an empty list for
	 *                     every table
	 * @return an array with the list of tables, then the list of columns
	 */
	protected List<String>[] getTablesAndColumnsList(IDatabaseEngine database, List<String> tableFilters) {
		// store 2 lists
		// of all table names
		// and column names
		// matched by index
		List<String> tableNamesList = new ArrayList<>();
		List<String> columnNamesList = new ArrayList<>();

		List<String> concepts = database.getPhysicalConcepts();
		for (String cUri : concepts) {
			String tableName = Utility.getInstanceName(cUri);

			// An empty list means that no tables were chosen, so every table is used
			if (!tableFilters.isEmpty()) {
				// Skip a table that was not chosen
				if (!tableFilters.contains(tableName)) {
					continue;
				}
			}
			// grab all the properties
			List<String> properties = database.getPropertyUris4PhysicalUri(cUri);
			for (String pUri : properties) {
				tableNamesList.add(tableName);
				// The URI of a column ends with the column and then the table, so the column is
				// the part before the last one
				columnNamesList.add(Utility.getClassName(pUri));
			}
		}

		return new List[] { tableNamesList, columnNamesList };
	}

	/**
	 * Builds a query for the most frequent values of one column, without null and
	 * empty values. Each row of the result has a value and how often it occurs,
	 * with the most frequent value first.
	 *
	 * @param qsName the column, written as {@code TABLE__COLUMN}
	 * @param limit  the largest number of values to return
	 * @return the query, which has no engine or frame set yet
	 */
	protected SelectQueryStruct getMostOccuringSingleColumnNonEmptyQs(String qsName, int limit) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(qsName));
		// Count how often each value occurs
		QueryFunctionSelector cSelector = new QueryFunctionSelector();
		cSelector.addInnerSelector(new QueryColumnSelector(qsName));
		cSelector.setFunction("count");
		cSelector.setAlias("OccuranceCountForColumn");
		qs.addSelector(cSelector);
		// order
		qs.addOrderBy("OccuranceCountForColumn", "desc");
		// group
		qs.addGroupBy(new QueryColumnSelector(qsName));
		qs.setLimit(limit);

		// Leave out the rows without a value
		{
			NounMetadata lComparison = new NounMetadata(new QueryColumnSelector(qsName), PixelDataType.COLUMN);
			NounMetadata rComparison = new NounMetadata(null, PixelDataType.NULL_VALUE);
			SimpleQueryFilter f = new SimpleQueryFilter(lComparison, "!=", rComparison);
			qs.addExplicitFilter(f);
		}
		// Leave out the rows with an empty text
		{
			NounMetadata lComparison = new NounMetadata(new QueryColumnSelector(qsName), PixelDataType.COLUMN);
			NounMetadata rComparison = new NounMetadata("", PixelDataType.CONST_STRING);
			SimpleQueryFilter f = new SimpleQueryFilter(lComparison, "!=", rComparison);
			qs.addExplicitFilter(f);
		}

		return qs;
	}

	/**
	 * Gets the R frame that stores the edits of the user, from the {@code store}
	 * parameter.
	 *
	 * @return the frame, or null when the parameter is missing or is not a frame
	 */
	protected RDataTable getStore() {
		GenRowStruct grs = this.store.getGenRowStruct(STORE_VALUES_FRAME);
		if (grs != null && !grs.isEmpty()) {
			NounMetadata noun = grs.getNoun(0);
			if (noun.getNounType() == PixelDataType.FRAME) {
				return (RDataTable) noun.getValue();
			}
		}

		return null;
	}

	/**
	 * Builds the text of an R vector that repeats one value, such as
	 * {@code c("added","added")}. The value is written between the quotes as it is,
	 * without escaping.
	 *
	 * @param value the value to repeat
	 * @param size  how many times the value is in the vector
	 * @return the R vector, which is empty for a size of zero or less
	 */
	protected String getRColumnOfSameValue(String value, int size) {
		if (size <= 0) {
			return "c()";
		}
		StringBuilder b = new StringBuilder("c(");
		b.append("\"").append(value).append("\"");
		for (int i = 1; i < size; i++) {
			b.append(",\"").append(value).append("\"");
		}
		b.append(")");
		return b.toString();
	}

	/**
	 * Adds relationship edits that all have the same action to the store frame.
	 * Nothing happens when the user did not pass a store frame. The four lists have
	 * the same length, and the same index in each of them describes one edit.
	 *
	 * @param logger     the logger for the R connection
	 * @param startTList the table that each relationship starts from
	 * @param startCList the column that each relationship starts from
	 * @param endTList   the table that each relationship points to
	 * @param endCList   the column that each relationship points to
	 * @param action     what was done with every relationship, such as
	 *                   {@code added} or {@code removed}
	 */
	protected void storeUserInputs(Logger logger, List<String> startTList, List<String> startCList,
			List<String> endTList, List<String> endCList, String action) {
		RDataTable storeFrame = getStore();
		boolean storeResults = (storeFrame != null);
		if (storeResults) {
			IRJavaTranslator rJavaTranslator = this.insight.getRJavaTranslator(logger);
			rJavaTranslator.startR();

			// Build an R table with one row for each edit, with the action repeated for
			// each row
			StringBuilder tableCreationBuilder = new StringBuilder();
			tableCreationBuilder.append("data.table(").append(RSyntaxHelper.createStringRColVec(startTList)).append(",")
					.append(RSyntaxHelper.createStringRColVec(startCList)).append(",")
					.append(RSyntaxHelper.createStringRColVec(endTList)).append(",")
					.append(RSyntaxHelper.createStringRColVec(endCList)).append(",")
					.append(getRColumnOfSameValue(action, startTList.size())).append(");");

			execQueryStore(storeFrame, rJavaTranslator, tableCreationBuilder);
		}
	}

	/**
	 * Adds relationship edits to the store frame, each with its own action. Nothing
	 * happens when the user did not pass a store frame. The five lists have the
	 * same length, and the same index in each of them describes one edit.
	 *
	 * @param logger     the logger for the R connection
	 * @param startTList the table that each relationship starts from
	 * @param startCList the column that each relationship starts from
	 * @param endTList   the table that each relationship points to
	 * @param endCList   the column that each relationship points to
	 * @param actionList what was done with each relationship, such as {@code added}
	 *                   or {@code removed}
	 */
	protected void storeUserInputs(Logger logger, List<String> startTList, List<String> startCList,
			List<String> endTList, List<String> endCList, List<String> actionList) {
		RDataTable storeFrame = getStore();
		boolean storeResults = (storeFrame != null);
		if (storeResults) {
			IRJavaTranslator rJavaTranslator = this.insight.getRJavaTranslator(logger);
			rJavaTranslator.startR();

			// Build an R table with one row for each edit
			StringBuilder tableCreationBuilder = new StringBuilder();
			tableCreationBuilder.append("data.table(").append(RSyntaxHelper.createStringRColVec(startTList)).append(",")
					.append(RSyntaxHelper.createStringRColVec(startCList)).append(",")
					.append(RSyntaxHelper.createStringRColVec(endTList)).append(",")
					.append(RSyntaxHelper.createStringRColVec(endCList)).append(",")
					.append(RSyntaxHelper.createStringRColVec(actionList)).append(");");

			execQueryStore(storeFrame, rJavaTranslator, tableCreationBuilder);
		}
	}

	/**
	 * Writes new edits into the store frame. An empty frame is created from the
	 * edits, and a frame with rows gets the edits that it does not have yet.
	 *
	 * @param storeFrame       the frame that stores the edits
	 * @param rJavaTranslator  the connection to R, which is already started
	 * @param newValuesBuilder the R command that builds a table with the new edits,
	 *                         which ends with a semicolon
	 */
	private void execQueryStore(RDataTable storeFrame, IRJavaTranslator rJavaTranslator,
			StringBuilder newValuesBuilder) {
		String frameName = storeFrame.getName();
		if (storeFrame.isEmpty()) {
			// The frame has no rows yet, so the new edits become the frame
			rJavaTranslator.runR(frameName + "<-" + newValuesBuilder.toString());
			rJavaTranslator.runR("names(" + frameName + ")<-" + RSyntaxHelper.createStringRColVec(
					new String[] { "sourceTable", "sourceCol", "targetTable", "targetCol", "action" }));
			// Register the columns in the metadata of the frame
			ImportUtility.parseTableColumnsAndTypesToFlatTable(storeFrame.getMetaData(),
					new String[] { "sourceTable", "sourceCol", "targetTable", "targetCol", "action" },
					new String[] { "STRING", "STRING", "STRING", "STRING", "STRING" }, frameName);
		} else {
			// Load the new edits into a temporary R variable, add them with funion, which
			// leaves out duplicate rows, and remove the variable
			String randomVar = "storeDataFrame_" + Utility.getRandomString(6);
			String rename = "names(" + randomVar + ")<-" + RSyntaxHelper.createStringRColVec(
					new String[] { "sourceTable", "sourceCol", "targetTable", "targetCol", "action" });
			rJavaTranslator.runR(randomVar + "<-" + newValuesBuilder.toString() + ";" + rename + ";"
					+ storeFrame.getName() + "<-funion(" + frameName + "," + randomVar + ");rm(" + randomVar + ");");
		}
	}

	/**
	 * Filters the rows of a results frame against the edits in the store frame that
	 * have one of the given actions. The R filter compares the rows by position,
	 * and it drops a row when its two tables and two columns all differ from those
	 * of the stored edit. Nothing happens when the user did not pass a store frame.
	 *
	 * @param resultsFrame       the name of the R variable with the results, which
	 *                           is changed
	 * @param storeTypesToRemove the actions of the stored edits to compare with,
	 *                           such as {@code added}
	 * @param logger             the logger for the progress messages and the R
	 *                           connection
	 */
	protected void removeStoredValues(String resultsFrame, Object[] storeTypesToRemove, Logger logger) {
		RDataTable storeFrame = getStore();
		boolean storeResults = (storeFrame != null);
		if (storeResults) {
			logger.info("Removing previously mastered data from the results...");
			String storeFrameName = storeFrame.getName();
			String filter = RSyntaxHelper.createStringRColVec(storeTypesToRemove);

			String subsetVar = "subset_" + Utility.getRandomString(6);
//			String indexVar = "indices_" + Utility.getRandomString(6);

			IRJavaTranslator rJavaTranslator = this.insight.getRJavaTranslator(logger);
			rJavaTranslator.startR();

			// First take the stored edits with one of the given actions, then filter the
			// results against them
			String script = subsetVar + "<-" + storeFrameName + "[" + storeFrameName + "$action %in% " + filter + "];"
//					+ indexVar + "<- !("
//					+ "match(" + resultsFrame + "$sourceTable," + subsetVar + "$sourceTable) "
//					+ "& match(" + resultsFrame + "$sourceCol," + subsetVar + "$sourceCol) "
//					+ "& match(" + resultsFrame + "$targetTable," + subsetVar + "$targetTable) "
//					+ "& match(" + resultsFrame + "$targetCol," + subsetVar + "$targetCol));"
					+ resultsFrame + "<-" + resultsFrame + "[ !( " + resultsFrame + "$sourceTable != " + subsetVar
					+ "$sourceTable " + "& " + resultsFrame + "$sourceCol != " + subsetVar + "$sourceCol " + "& "
					+ resultsFrame + "$targetTable != " + subsetVar + "$targetTable " + "& " + resultsFrame
					+ "$targetCol != " + subsetVar + "$targetCol " + ") ];" + "gc(" + subsetVar + ");";
//					," + indexVar + ");";
			rJavaTranslator.runR(script);

			logger.info("Finsihed removing previously mastered data from the results");
		}
	}

	/**
	 * Determines whether the object of a triple is a plain value, based on the
	 * predicate of the triple.
	 *
	 * @param predicate the URI of the predicate
	 * @return true when the object is a literal, false when it is a URI
	 */
	protected boolean objectIsLiteral(String predicate) {
		return literalPreds.contains(predicate);
	}

	/**
	 * Picks up to n distinct values from a list and sorts them from the most to the
	 * least frequent. The method starts with any n distinct values and tracks one
	 * of them. Each further value takes the place of the tracked value when it
	 * occurs more often, or when it occurs equally often and is shorter.
	 *
	 * @param results the values, where a value can occur many times
	 * @param n       the largest number of values to return
	 * @return the picked values, with the most frequent value first
	 */
	protected static List<String> getTopNResults(List<String> results, int n) {
		// Count how often each value occurs
		Map<String, Integer> freqMap = new HashMap<>();
		for (String value : results) {
			Integer freq = freqMap.get(value);
			freqMap.put(value, (freq == null) ? 1 : freq + 1);
		}

		// Pick the values, and track the one that is replaced next
		boolean init = true;
		String minValue = null;
		int minFreq = 0;
		Map<String, Integer> topN = new HashMap<>(n);
		for (String value : freqMap.keySet()) {
			int freq = freqMap.get(value);
			if (topN.keySet().size() < n) {
				// we just add
				topN.put(value, freq);
				// While there is space, the tracked value is the one with the highest count so
				// far
				if (init) {
					minValue = value;
					minFreq = freq;
					init = false;
				} else {
					if (minFreq < freq) {
						minFreq = freq;
						minValue = value;
					}
				}
			} else {
				// we have the max # of positions filled
				// need to do substitutions
				if (freq > minFreq) {
					// occurred more times
					// going to sub you in
					topN.remove(minValue);
					topN.put(value, freq);

					// Track the least frequent of the picked values, since that one is replaced
					// next
					String findNewMinValue = null;
					int findNewMinFreq = 0;
					for (String minV : topN.keySet()) {
						int minF = topN.get(minV);
						if (findNewMinFreq == 0 || minF < findNewMinFreq) {
							findNewMinValue = minV;
							findNewMinFreq = minF;
						}
					}
					minFreq = findNewMinFreq;
					minValue = findNewMinValue;
				} else if (freq == minFreq) {
					// let us compare to get the thing that has the least # of characters
					if (minValue != null && minValue.length() > value.length()) {
						// The new value is shorter, so it takes the place of the tracked one
						topN.remove(minValue);
						topN.put(value, freq);

						// Track the least frequent of the picked values again
						String findNewMinValue = null;
						int findNewMinFreq = 0;
						for (String minV : topN.keySet()) {
							int minF = topN.get(minV);
							if (findNewMinFreq == 0 || minF < findNewMinFreq) {
								findNewMinValue = minV;
								findNewMinFreq = minF;
							}
						}
						minFreq = findNewMinFreq;
						minValue = findNewMinValue;
					}
				}
			}
		}

		// Sort by the count, with the highest count first
		List<String> sortedTopN = topN.entrySet().stream()
				.sorted(Collections.reverseOrder(Map.Entry.comparingByValue())).map(p -> p.getKey())
				.collect(Collectors.toList());

		return sortedTopN;
	}
}
