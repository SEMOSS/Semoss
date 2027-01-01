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
package prerna.engine.impl.json;

import java.io.File;
import java.io.IOException;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeType;
import com.fasterxml.jackson.databind.node.NullNode;

import io.burt.jmespath.Expression;
import io.burt.jmespath.JmesPath;
import io.burt.jmespath.jackson.JacksonRuntime;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.SmssUtilities;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.interpreters.JsonInterpreter;
import prerna.util.Utility;

/**
 * Reads JSON from a web service or a file as a table, and takes the values out
 * with JMESPath. The requests and settings are the ones of
 * {@link JsonAPIEngine}. One more setting, {@link #ROOT}, names the array in
 * the JSON that has one item for each row, and the paths of a query start from
 * such an item.
 */
public class JsonAPIEngine2 extends JsonAPIEngine {

	private static final Logger classLogger = LogManager.getLogger(JsonAPIEngine2.class);

	/** Reads JSON text and files. It is null until the first document is read. */
	ObjectMapper mapper = null;
	/** The JSON of the file, or null when the source is a web service. */
	JsonNode input = null;
	/** Runs the JMESPath expressions on the documents. */
	JmesPath<JsonNode> jmespath = new JacksonRuntime();

	/** The setting for the path of the array that has the rows. */
	public static final String ROOT = "root";
	/** The key of the number of rows in the result of a query. */
	public static final String COUNT = "COUNT";

	/**
	 * Reads the JSON file of the engine and keeps it in memory. A web service has
	 * nothing to load here. A file that cannot be read is logged, and the engine
	 * opens without it.
	 */
	@Override
	protected void loadDocument() {
		try {
			getMapper();
			if (smssProp.containsKey("input_type") && ((String) smssProp.get("input_type")).equalsIgnoreCase("file"))
				input = mapper.readTree(
						new File(baseFolder + "/" + Utility.normalizePath(smssProp.getProperty("input_url"))));
		} catch (IOException ioe) {
			classLogger.error("Failed to load the JSON file of engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), ioe);
		}
	}

	/**
	 * Gets the reader for JSON, and creates it on the first call.
	 *
	 * @return the reader
	 */
	private ObjectMapper getMapper() {
		if (this.mapper == null) {
			mapper = new ObjectMapper();
		}

		return mapper;
	}

	/**
	 * Parses the JSON of a reply. When there is no text or it cannot be parsed, it
	 * returns the file that is in memory, which is null for a web service.
	 */
	@Override
	protected Object getDocument(String json) {
		getMapper();
		JsonNode retNode = input; // if it is a document return it
		if (json != null) {
			try {
				retNode = mapper.readTree(json);
			} catch (Exception ex) {
				classLogger.error("Failed to parse the JSON document of engine {}",
						SmssUtilities.getUniqueName(this.engineName, this.engineId), ex);
			}
		}
		return retNode;
	}

	/**
	 * Reads the paths from a document with one expression and adds the rows to the
	 * result. A path is {@code header=path}, the name of a setting that holds the
	 * path, or the path itself, which is then also the header.
	 * <p>
	 * The data of the result is one array of values for each row, and not for each
	 * column. The result also gets the {@code SEPARATOR} setting when there is one.
	 */
	@Override
	protected Map<String, Object> getOutput(Object doc, String[] jsonPaths, Map<String, Object> retHash,
			String repeaterHeader, String repeaterValue) {
		JsonNode data = null;

		// For the root "movies" and the paths "title" and "year", the expression is
		// movies[].[title,year]. It gives one array with a title and a year for each
		// movie.
		String root = smssProp.getProperty(ROOT) + "[].";
		String selects = null;
		StringBuffer composer = new StringBuffer("[");
		String[] headers = null;
		if (repeaterHeader != null) {
			headers = new String[jsonPaths.length + 1];
		} else {
			headers = new String[jsonPaths.length];
		}

		for (int pathIndex = 0; pathIndex < jsonPaths.length; pathIndex++) {
			// for multi
			// separate with comma
			if (pathIndex != 0) {
				composer.append(",");
			}

			String jsonHeader = jsonPaths[pathIndex];
			String queryHeader = jsonHeader;
			// a path can be the name of a setting that holds the real path
			if (this.smssProp.get(jsonHeader) != null) {
				queryHeader = (String) this.smssProp.get(jsonHeader);
			}
			if (jsonHeader.contains("=")) {
				String[] split = jsonHeader.split("=");
				composer.append(split[1]);
				headers[pathIndex] = split[0];
			} else {
				// normal case
				composer.append(queryHeader);
				headers[pathIndex] = jsonHeader;
			}
		}
		composer.append("]");
		selects = composer.toString();

		// add the last header which is repeater
		if (repeaterHeader != null) {
			headers[jsonPaths.length] = repeaterHeader;
		}

		int numRows = 0;
		int totalRows = 0;

		ArrayNode input = null;
		if (retHash.containsKey("DATA"))
			input = (ArrayNode) retHash.get("DATA");

		if (retHash.containsKey(COUNT))
			totalRows = (Integer) retHash.get(COUNT);

		Expression<JsonNode> expression = jmespath.compile(root + selects);
		data = expression.search((JsonNode) doc);

		// the expression gives a null node when the document does not have the root
		if (!(data instanceof NullNode)) {
			numRows = data.size();
			totalRows = totalRows + numRows;

			// one more array has the value of the list parameter for each row, and is not
			// part of the number of rows
			if (REPEATER != null) {
				ArrayNode repeaterNode = mapper.createArrayNode();
				for (int repeatIndex = 0; repeatIndex < numRows; repeatIndex++)
					repeaterNode.add(repeaterValue);
				((ArrayNode) data).add(repeaterNode);
			}

			if (input != null) {

				int colIndex = 0;

				// the arrays are joined by their position: the values of the first one go to
				// the end of the first one in the result, and so on
				for (colIndex = 0; colIndex < data.size(); colIndex++) {
					ArrayNode colNode = (ArrayNode) data.get(colIndex);
					((ArrayNode) input.get(colIndex)).addAll(colNode);
				}
			}
		}

		if (!retHash.containsKey("TYPES"))
			retHash.put("TYPES", getTypes(data));

		retHash.put("HEADERS", headers);
		if (input == null)
			retHash.put("DATA", data);
		else
			retHash.put("DATA", input);

		retHash.put("COUNT", totalRows);

		if (smssProp.containsKey("SEPARATOR"))
			retHash.put("SEPARATOR", smssProp.get("SEPARATOR"));

		classLogger.info("Output: {}", Utility.cleanLogString(data.toString()));

		return retHash;
	}

	/**
	 * Finds the type of each column from the first row. The types are
	 * {@code double}, {@code int} and {@code String}. Data without rows gives an
	 * array with one null.
	 */
	@Override
	protected String[] getTypes(Object data2) {
		String[] types = new String[1];
		if (!(data2 instanceof NullNode)) {
			ArrayNode mainData = (ArrayNode) data2;
			ArrayNode data = null;
			if (mainData.size() > 0 && mainData.get(0) instanceof ArrayNode) {
				data = (ArrayNode) mainData.get(0);

				types = new String[data.size()];

				for (int dataIndex = 0; dataIndex < data.size(); dataIndex++) {

					JsonNode firstOne = data.get(dataIndex);
					JsonNodeType nt = firstOne.getNodeType();
					if (nt == JsonNodeType.NUMBER)
						// check if it double,
						if (firstOne.isDouble()) {
							types[dataIndex] = "double";
						} else {
							types[dataIndex] = "int";
						}
					else
						types[dataIndex] = "String";
				}
			}
		}
		return types;
	}

	/**
	 * Creates the interpreter that composes the query text of this engine.
	 */
	@Override
	public IQueryInterpreter getQueryInterpreter() {
		return new JsonInterpreter(this);
	}

	/**
	 * Returns {@code JSON2}.
	 */
	@Override
	public DATABASE_TYPE getDatabaseType() {
		return IDatabaseEngine.DATABASE_TYPE.JSON2;
	}

	/**
	 * Creates the wrapper that reads one array of values for each row.
	 */
	@Override
	public IRawSelectWrapper createRawSelectWrapper() {
		return new JsonWrapper2();
	}

}
