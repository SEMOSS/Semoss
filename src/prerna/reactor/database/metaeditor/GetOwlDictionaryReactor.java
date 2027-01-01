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

import java.io.IOException;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Vector;

import org.apache.jena.vocabulary.OWL;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.RDFS;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

/**
 * Returns the data dictionary of a database: the tables and columns in its OWL
 * metadata, with their data types, descriptions and logical names. A concept
 * that is marked as having no data of its own, such as a table of a relational
 * database, has no entry for itself, only entries for its columns.
 * <p>
 * The parameter is {@code database}, the id of the database. The user needs at
 * least read access to it.
 * <p>
 * The result is a list of maps with the operation type
 * {@link PixelOperationType#DATABASE_DICTIONARY}. Each map has the keys
 * {@code table}, {@code column}, {@code isPrimKey}, {@code dataType},
 * {@code description} and {@code logical}, where the last two are lists. The
 * list is sorted by table, then by primary key, then by column.
 */
public class GetOwlDictionaryReactor extends AbstractMetaEditorReactor {

	private static final Logger classLogger = LogManager.getLogger(GetOwlDictionaryReactor.class);

	/**
	 * Creates the reactor and sets its parameter, the database.
	 */
	public GetOwlDictionaryReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.DATABASE.getKey() };
	}

	/**
	 * Reads the concepts and properties from the OWL and builds one dictionary
	 * entry for each of them. When the query fails, the error is logged and the
	 * entries that were read until then are returned.
	 */
	@Override
	public NounMetadata execute() {
		organizeKeys();
		String databaseId = this.keyValue.get(this.keysToGet[0]);
		// Throws an error when the user cannot view the database
		databaseId = testDatabaseId(databaseId, false);

		// we have some ordering requirements
		// so can't just flush these results straight to the FE

		IDatabaseEngine database = Utility.getDatabase(databaseId);
		// The first part of the query finds the concepts and the second part finds the
		// properties. A missing description or logical name becomes an empty text, and
		// a missing data type becomes STRING
		String query = "SELECT DISTINCT " + "?URI " + "(COALESCE(?DESCRIPTION, '') AS ?desc) "
				+ "(COALESCE(?LOGICAL_NAME, '') AS ?logical) " + "(COALESCE(?TYPE, 'STRING') AS ?type) " + "WHERE {"
				+ "{" + "{?URI <" + RDFS.SUBCLASSOF + "> <http://semoss.org/ontologies/Concept> } " + "OPTIONAL{?URI <"
				+ RDFS.COMMENT.toString() + "> ?DESCRIPTION} " + "OPTIONAL{?URI <" + OWL.sameAs.toString()
				+ "> ?LOGICAL_NAME} " + "OPTIONAL{?URI <" + RDFS.CLASS.toString() + "> ?TYPE} "
				+ "Filter(?URI != <http://semoss.org/ontologies/Concept>)"
				// currently not returning the table names
				// in RDBMS/R/etc. data source structures
				+ "MINUS{?URI <" + RDFS.DOMAIN.toString() + "> \"noData\" }" + "}" + "UNION " + "{" + "{?URI <"
				+ RDF.TYPE.toString() + "> <http://semoss.org/ontologies/Relation/Contains> } " + "OPTIONAL{?URI <"
				+ RDFS.COMMENT.toString() + "> ?DESCRIPTION} " + "OPTIONAL{?URI <" + OWL.sameAs.toString()
				+ "> ?LOGICAL_NAME} " + "OPTIONAL{?URI <" + RDFS.CLASS.toString() + "> ?TYPE} " + "}"
				+ "} ORDER BY ?CONCEPT ?LOGICAL_NAME";

		Map<String, Map<String, Object>> results = new HashMap<String, Map<String, Object>>();

		IRawSelectWrapper wrapper = null;
		try {
			wrapper = database.getOWLEngineFactory().getReadOWL().query(query);
			while (wrapper.hasNext()) {
				IHeadersDataRow row = wrapper.next();
				Object[] raw = row.getRawValues();
				Object[] clean = row.getValues();

				String uri = raw[0].toString();
				// The last part of the URI is used as the table and the part before it as the
				// column, as in a URI that ends with COLUMN/TABLE
				String tableName = Utility.getInstanceName(uri);
				String columnName = Utility.getClassName(uri);

				// get the other values
				String description = clean[1].toString();
				String logical = clean[2].toString();
				String type = clean[3].toString();

				// A URI with several descriptions or logical names comes back as several rows,
				// which are merged into one entry
				if (results.containsKey(uri)) {
					// table, column, primkey, dataType will not change
					// just appending to the description and logical names
					Map<String, Object> record = results.get(uri);

					List<String> descArr = (List<String>) record.get("description");
					if (description != null && !description.isEmpty() && !descArr.contains(description)) {
						descArr.add(description);
					}

					List<String> logicalArr = (List<String>) record.get("logical");
					if (logical != null && !logical.isEmpty() && !logicalArr.contains(logical)) {
						logicalArr.add(logical);
					}
				} else {
					Map<String, Object> record = new HashMap<String, Object>();
					record.put("table", tableName);
					record.put("column", columnName);
					// A URI below Concept is the table itself, and not one of its properties
					if (uri.startsWith("http://semoss.org/ontologies/Concept")) {
						record.put("isPrimKey", true);
					} else {
						record.put("isPrimKey", false);
					}
					record.put("dataType", type.replace("TYPE:", ""));

					List<String> descArr = new Vector<String>();
					if (description != null && !description.isEmpty()) {
						descArr.add(description);
					}
					record.put("description", descArr);

					List<String> logicalArr = new Vector<String>();
					if (logical != null && !logical.isEmpty()) {
						logicalArr.add(logical);
					}
					record.put("logical", logicalArr);

					// store
					results.put(uri, record);
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to read the dictionary from the OWL of database {}", databaseId, e);
		} finally {
			if (wrapper != null) {
				try {
					wrapper.close();
				} catch (IOException e) {
					classLogger.error("Failed to close the query on the OWL of database {}", databaseId, e);
				}
			}
		}

		// need to order the information
		List<Map<String, Object>> values = new Vector<Map<String, Object>>(results.values());
		Collections.sort(values, new Comparator<Map<String, Object>>() {
			@Override
			public int compare(Map<String, Object> o1, Map<String, Object> o2) {
				// going to first order by table
				// then put prim key first
				// then by column

				String o1Table = (String) o1.get("table");
				String o2Table = (String) o2.get("table");

				int tableCompare = o1Table.compareTo(o2Table);
				if (tableCompare == 0) {
					// is one a prim key?
					boolean o1Key = (boolean) o1.get("isPrimKey");
					boolean o2Key = (boolean) o2.get("isPrimKey");

					if (o1Key) {
						return -1;
					} else if (o2Key) {
						return 1;
					}

					// okay, lets try the column now
					String o1Colum = (String) o1.get("column");
					String o2Colum = (String) o2.get("column");

					int columnCompare = o1Colum.compareTo(o2Colum);
					return columnCompare;
				}

				return tableCompare;
			}
		});

		return new NounMetadata(values, PixelDataType.CUSTOM_DATA_STRUCTURE, PixelOperationType.DATABASE_DICTIONARY);
	}

}
