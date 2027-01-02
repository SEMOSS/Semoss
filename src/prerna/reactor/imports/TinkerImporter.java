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
package prerna.reactor.imports;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.Vector;
import java.util.stream.Collectors;

import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.ITableDataFrame;
import prerna.ds.OwlTemporalEngineMeta;
import prerna.ds.TinkerFrame;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IDatabaseEngine.DATABASE_TYPE;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRDFDatabase;
import prerna.query.querystruct.AbstractFileQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.sablecc2.om.Join;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

/**
 * Loads rows into a graph frame. The values of a row become nodes, and the edge
 * map gives the columns whose nodes are connected: for each column, the columns
 * that its node points to.
 */
public class TinkerImporter extends AbstractImporter {

	private static final Logger classLogger = LogManager.getLogger(TinkerImporter.class);

	private TinkerFrame dataframe;
	private SelectQueryStruct qs;
	private Iterator<IHeadersDataRow> it;

	/**
	 * Creates an importer that runs the query structure to get its rows.
	 *
	 * @param dataframe the frame to load the rows into
	 * @param qs        the query structure of the rows
	 */
	public TinkerImporter(TinkerFrame dataframe, SelectQueryStruct qs) {
		this(dataframe, qs, null);
	}

	/**
	 * Creates an importer for the rows of an iterator.
	 *
	 * @param dataframe the frame to load the rows into
	 * @param qs        the query structure of the rows
	 * @param it        the rows, or null to run the query structure for them
	 */
	public TinkerImporter(TinkerFrame dataframe, SelectQueryStruct qs, Iterator<IHeadersDataRow> it) {
		this.dataframe = dataframe;
		this.qs = qs;
		this.it = it;
		if (this.it == null) {
			try {
				this.it = ImportUtility.generateIterator(this.qs, this.dataframe);
			} catch (Exception e) {
				classLogger.error("Failed to run the query for frame {}", dataframe.getName(), e);
				throw new SemossPixelException(
						new NounMetadata("Error occurred executing query before loading into frame",
								PixelDataType.CONST_STRING, PixelOperationType.ERROR));
			}
		}
	}

	@Override
	public void insertData() {
		try {
			if (this.qs instanceof AbstractFileQueryStruct) {
				Map<String, Set<String>> edgeHash = genFileEdgeHash((AbstractFileQueryStruct) qs);
				ImportUtility.parseFileQueryStructAsGraph(this.dataframe, this.qs, edgeHash);
				processFileImport(edgeHash, ((AbstractFileQueryStruct) qs).getNewHeaderNames(),
						edgeHash.keySet().iterator().next());
			} else {
				boolean processFlat = processAsFlat(this.qs);
				Map<String, Set<String>> edgeHash = getEdgeMap(this.qs, processFlat);
				if (processFlat) {
					ImportUtility.parseFlatEdgeHashAsGraph(this.dataframe, this.qs, edgeHash);
				} else {
					ImportUtility.parseQueryStructAsGraph(this.dataframe, this.qs, edgeHash);
				}
				processImport(edgeHash, null);
			}
		} finally {
			closeSource(this.it, this.dataframe);
		}
	}

	@Override
	public void insertData(OwlTemporalEngineMeta metaData) {
		try {
			this.dataframe.setMetaData(metaData);
			processImport(getEdgeMap(this.qs), null);
		} finally {
			closeSource(this.it, this.dataframe);
		}
	}

	/**
	 * Adds the rows to the graph.
	 *
	 * @param edgeHash    the edge map
	 * @param headerAlias the name in the frame for each column that has another
	 *                    name in the rows, or null
	 */
	private void processImport(Map<String, Set<String>> edgeHash, Map<String, String> headerAlias) {
		Map<Integer, Set<Integer>> cardinality = null;
		String[] headers = null;
		while (this.it.hasNext()) {
			IHeadersDataRow row = it.next();
			if (cardinality == null) {
				headers = row.getHeaders();
				// a node has the name that its column has in the frame
				if (headerAlias != null && !headerAlias.isEmpty()) {
					for (int i = 0; i < headers.length; i++) {
						if (headerAlias.containsKey(headers[i])) {
							headers[i] = headerAlias.get(headers[i]);
							continue;
						}
					}
				}
				// the edge map has the new names too
				cardinality = Utility.getCardinalityOfValues(headers, edgeHash);
			}
			dataframe.addRelationship(headers, row.getValues(), cardinality);
		}
	}

	/**
	 * Adds the rows of a file to the graph. Each row also gets a node with its
	 * number, which connects its values.
	 *
	 * @param edgeHash    the edge map
	 * @param headerAlias the name in the frame for each column that has another
	 *                    name in the rows, or null
	 * @param autoRowIdx  the name of the column with the number of the row
	 */
	private void processFileImport(Map<String, Set<String>> edgeHash, Map<String, String> headerAlias,
			String autoRowIdx) {
		Map<Integer, Set<Integer>> cardinality = null;
		String[] headers = null;
		int counter = 1;
		while (this.it.hasNext()) {
			IHeadersDataRow row = it.next();
			if (cardinality == null) {
				headers = row.getHeaders();
				String[] newHeaders = new String[headers.length + 1];
				newHeaders[0] = autoRowIdx;
				System.arraycopy(headers, 0, newHeaders, 1, headers.length);
				headers = newHeaders;
				// a node has the name that its column has in the frame
				if (headerAlias != null && !headerAlias.isEmpty()) {
					for (int i = 0; i < headers.length; i++) {
						if (headerAlias.containsKey(headers[i])) {
							headers[i] = headerAlias.get(headers[i]);
							continue;
						}
					}
				}
				// the edge map has the new names too
				cardinality = Utility.getCardinalityOfValues(headers, edgeHash);
			}

			Object[] values = row.getValues();
			Object[] newValues = new Object[values.length + 1];
			newValues[0] = counter++;
			System.arraycopy(values, 0, newValues, 1, values.length);
			dataframe.addRelationship(headers, newValues, cardinality);
		}
	}

	@Override
	public ITableDataFrame mergeData(List<Join> joins) {
		try {
			List<String[]> existingRels = this.dataframe.getMetaData().getAllRelationships();
			Map<String, String> joinMods = qsJoinMod(joins);
			if (!joinMods.isEmpty()) {
				modifyQsSelectorAlias(joinMods);
			}

			Map<String, Set<String>> edgeHash = getEdgeMap(this.qs);
			processEdgeHash(edgeHash, joins);
			List<String[]> loopRels = getLoopRels(edgeHash, existingRels);
			if (loopRels.isEmpty()) {
				return processMerge(edgeHash, joinMods);
			} else {
				return processLoop(loopRels, joinMods, joins);
			}
		} finally {
			closeSource(this.it, this.dataframe);
		}
	}

	/**
	 * Connects the joined columns when the edge map has no edges. That happens when
	 * the query only has properties and no concept.
	 *
	 * @param edgeHash the edge map, which gets the new edges
	 * @param joins    the joins
	 */
	private void processEdgeHash(Map<String, Set<String>> edgeHash, List<Join> joins) {
		Set<String> availableKeys = new HashSet<String>();
		for (String k : edgeHash.keySet()) {
			if (!edgeHash.get(k).isEmpty()) {
				return;
			}
			availableKeys.add(k);
		}

		for (Join j : joins) {
			String frameValue = j.getLColumn();
			String newValue = j.getRColumn();
			if (newValue.contains("__")) {
				newValue = newValue.split("__")[1];
			}
			// the column of the frame points to all the others
			if (availableKeys.contains(frameValue) && availableKeys.contains(newValue)) {
				edgeHash.get(frameValue)
						.addAll(availableKeys.stream().filter(p -> !p.equals(frameValue)).collect(Collectors.toList()));
			}
		}
	}

	/**
	 * Adds rows that do not point back to a column of the frame.
	 *
	 * @param edgeHash the edge map
	 * @param joinMods the name in the frame for each join column of the query
	 * @return the frame
	 */
	private ITableDataFrame processMerge(Map<String, Set<String>> edgeHash, Map<String, String> joinMods) {
		ImportUtility.parseQueryStructAsGraph(this.dataframe, this.qs, edgeHash);
		processImport(edgeHash, joinMods);
		return this.dataframe;
	}

	/**
	 * Adds rows with an edge that goes the other way than one of the frame, such as
	 * b to a when the frame has a to b. The second a then is a column of its own,
	 * with {@code _2} after its name, that uses the same nodes.
	 *
	 * @param loopRels the edges that go the other way
	 * @param joinMods the name in the frame for each join column of the query
	 * @param joins    the joins
	 * @return the frame
	 */
	private ITableDataFrame processLoop(List<String[]> loopRels, Map<String, String> joinMods, List<Join> joins) {
		Map<String, Set<String>> originalEdgeHash = getEdgeMap(this.qs);

		Set<String> joinCols = new HashSet<String>();
		for (Join j : joins) {
			joinCols.add(j.getRColumn());
		}
		Map<String, String> oldAliasToNew = new HashMap<String, String>();
		for (IQuerySelector selector : this.qs.getSelectors()) {
			String curAlias = selector.getAlias();
			// the join column is in the frame already, so it keeps its name
			if (joinCols.contains(curAlias)) {
				continue;
			}
			for (String[] loop : loopRels) {
				if (loop[0].equals(curAlias)) {
					String newAlias = curAlias + "_2";
					selector.setAlias(newAlias);
					oldAliasToNew.put(curAlias, newAlias);
				} else if (loop[1].equals(curAlias)) {
					String newAlias = curAlias + "_2";
					selector.setAlias(newAlias);
					oldAliasToNew.put(curAlias, newAlias);
				}
			}
		}

		Map<String, Set<String>> updatedEdgeHash = getEdgeMap(this.qs);
		ImportUtility.parseQueryStructAsGraph(this.dataframe, this.qs, updatedEdgeHash);
		OwlTemporalEngineMeta meta = this.dataframe.getMetaData();
		for (String oldAlias : oldAliasToNew.keySet()) {
			// the new column uses the nodes of the old one
			meta.setPhysicalNameToVertex(oldAliasToNew.get(oldAlias), oldAlias);
		}

		// the rows still have the old names, so they need the edge map with those
		processImport(originalEdgeHash, joinMods, oldAliasToNew);
		return this.dataframe;
	}

	/**
	 * Adds the rows to the graph, with other names for some of the columns.
	 *
	 * @param edgeHash      the edge map, with the old names
	 * @param headerAlias   the name in the frame for each column that has another
	 *                      name in the rows, or null
	 * @param oldAliasToNew the new name for each column that gets one
	 */
	private void processImport(Map<String, Set<String>> edgeHash, Map<String, String> headerAlias,
			Map<String, String> oldAliasToNew) {
		Map<Integer, Set<Integer>> cardinality = null;
		String[] headers = null;
		while (this.it.hasNext()) {
			IHeadersDataRow row = it.next();
			if (cardinality == null) {
				headers = row.getHeaders();
				// a node has the name that its column has in the frame
				if (headerAlias != null && !headerAlias.isEmpty()) {
					for (int i = 0; i < headers.length; i++) {
						if (headerAlias.containsKey(headers[i])) {
							headers[i] = headerAlias.get(headers[i]);
							continue;
						}
					}
				}
				// the edge map has the new names too
				cardinality = Utility.getCardinalityOfValues(headers, edgeHash);
			}
			dataframe.addRelationship(headers, row.getValues(), cardinality, oldAliasToNew);
		}
	}

	/**
	 * Finds the new edges that go the other way than an edge of the frame, such as
	 * b to a when the frame has a to b. Longer loops are not looked for.
	 *
	 * @param edgeHash     the edge map of the new rows
	 * @param existingRels the edges of the frame
	 * @return the new edges, each as the column it starts at and the column it
	 *         points to
	 */
	private List<String[]> getLoopRels(Map<String, Set<String>> edgeHash, List<String[]> existingRels) {
		List<String[]> loopRels = new Vector<String[]>();
		for (String[] relArray : existingRels) {
			String upNode = relArray[0];
			String downNode = relArray[1];

			if (edgeHash.containsKey(downNode) && edgeHash.get(downNode).contains(upNode)) {
				loopRels.add(new String[] { downNode, upNode });
			}
		}
		return loopRels;
	}

	/**
	 * Gives the join columns of the query the name that they have in the frame.
	 *
	 * @param joinMods the name in the frame for each join column of the query
	 */
	private void modifyQsSelectorAlias(Map<String, String> joinMods) {
		for (String valToFind : joinMods.keySet()) {
			String newValue = joinMods.get(valToFind);
			for (IQuerySelector selector : this.qs.getSelectors()) {
				if (selector.getAlias().equals(valToFind)) {
					selector.setAlias(newValue);
					break;
				}
			}
		}
	}

	/**
	 * Finds the joins whose columns have different names.
	 *
	 * @param joins the joins
	 * @return the name in the frame for each of those columns of the query
	 */
	private Map<String, String> qsJoinMod(List<Join> joins) {
		Map<String, String> joinMap = new HashMap<String, String>();
		for (Join j : joins) {
			// s is the frame name
			String s = j.getLColumn();
			// q is the query name
			String q = j.getRColumn();
			if (!s.equals(q)) {
				joinMap.put(q, s);
			}
		}
		return joinMap;
	}

	/**
	 * Makes the edge map of a file, where a column with the number of the row
	 * points to every column of the file.
	 *
	 * @param qs the query structure of the file
	 * @return the edge map
	 */
	private Map<String, Set<String>> genFileEdgeHash(AbstractFileQueryStruct qs) {
		String autoRowIdx = qs.getFilePath();
		autoRowIdx = FilenameUtils.getBaseName(autoRowIdx);
		// an upload adds this to the name of the file to make it unique
		if (autoRowIdx.contains("_____UNIQUE")) {
			autoRowIdx = autoRowIdx.substring(0, autoRowIdx.indexOf("_____UNIQUE"));
		}
		autoRowIdx = autoRowIdx + "_ROW_ID";
		Set<String> cols = new TreeSet<String>();
		List<IQuerySelector> selectors = qs.getSelectors();
		for (int i = 0; i < selectors.size(); i++) {
			QueryColumnSelector c = (QueryColumnSelector) selectors.get(i);
			cols.add(c.getColumn());
		}

		Map<String, Set<String>> edgeMap = new HashMap<String, Set<String>>();
		edgeMap.put(autoRowIdx, cols);
		return edgeMap;
	}

	/**
	 * Gets the edge map of a query structure.
	 *
	 * @param qs the query structure
	 * @return the edge map
	 */
	private Map<String, Set<String>> getEdgeMap(SelectQueryStruct qs) {
		return getEdgeMap(qs, processAsFlat(qs));
	}

	/**
	 * Gets the edge map of a query structure.
	 *
	 * @param qs            the query structure
	 * @param processAsFlat whether the rows come from tables and not from a graph
	 * @return the edge map
	 */
	private Map<String, Set<String>> getEdgeMap(SelectQueryStruct qs, boolean processAsFlat) {
		Map<String, Set<String>> edgeHash = null;
		if (processAsFlat) {
			edgeHash = ImportUtility.getFlatEngineEdgeHash(this.qs);
		} else {
			edgeHash = ImportUtility.getGraphEdgeHash(qs);
		}
		return edgeHash;
	}

	/**
	 * Checks whether the rows come from tables, such as those of a relational
	 * database, and not from a graph.
	 *
	 * @param qs the query structure
	 * @return true for a database that is not a graph or RDF database
	 */
	private boolean processAsFlat(SelectQueryStruct qs) {
		IDatabaseEngine engine = qs.getEngine();
		DATABASE_TYPE dbType = engine == null ? null : engine.getDatabaseType();
		if (dbType == null || dbType == DATABASE_TYPE.TINKER || IRDFDatabase.isRDFDbType(dbType)) {
			return false;
		}

		return true;
	}

}
