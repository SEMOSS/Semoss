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

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Reader;
import java.util.Hashtable;
import java.util.Map;
import java.util.Properties;

import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.BasicResponseHandler;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.github.wnameless.json.flattener.JsonFlattener;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.InvalidJsonException;
import com.jayway.jsonpath.JsonPath;

import net.minidev.json.JSONArray;
import prerna.util.Utility;

/**
 * Reads JSON and turns it into flat values: the values of JSON paths as columns
 * of a table, or a map with one entry for each value.
 */
public class FlatXML {

	private static final Logger classLogger = LogManager.getLogger(FlatXML.class);

	public static final String INPUT_TYPE = "input_type";
	public static final String OUTPUT_TYPE = "output_type";
	public static final String PATH_PATTERNS = "path_patterns";
	public static final String CONCAT = "concat";
	public static final String DELIM = "delim";

	Properties prop = null;
	Object document = null;

	/**
	 * Loads a properties file and runs its path patterns.
	 *
	 * @param propFile the path of the file, which has the patterns as
	 *                 {@link #PATH_PATTERNS} and the header of each JSON path under
	 *                 the path itself
	 */
	public void loadProp(String propFile) {
		this.prop = Utility.loadProperties(propFile);
		execQuery(this.prop.getProperty(PATH_PATTERNS));
	}

	/**
	 * Reads the content of a URL and writes it to the debug log.
	 *
	 * @param url the URL to read
	 */
	public void getURLData(String url) {
		try (CloseableHttpClient httpClient = HttpClients.createDefault();
				CloseableHttpResponse response = httpClient.execute(new HttpGet(url))) {
			String content = new BasicResponseHandler().handleResponse(response);
			classLogger.debug("Content of {}: {}", Utility.cleanLogString(url), Utility.cleanLogString(content));
		} catch (IOException e) {
			classLogger.error("Failed to read {}", Utility.cleanLogString(url), e);
		}
	}

	/**
	 * Reads the values of JSON paths from the document, each path as one column,
	 * and writes them to a CSV file.
	 *
	 * @param pathPatterns the JSON paths, separated by {@code ;}. Input parameters
	 *                     can come first, followed by {@code @@@}, and are not used
	 * @return the types, the headers, the values and the number of rows, under
	 *         {@code TYPES}, {@code HEADERS}, {@code DATA} and {@code COUNT}
	 */
	public Object execQuery(String pathPatterns) {
		String[] pathParts = pathPatterns.split("@@@");
		String[] jsonPaths = pathParts[pathParts.length == 2 ? 1 : 0].split(";");

		JSONArray[] data = new JSONArray[jsonPaths.length];
		String[] types = new String[jsonPaths.length];
		int numRows = 0;
		StringBuffer headers = null;

		for (int pathIndex = 0; pathIndex < jsonPaths.length; pathIndex++) {
			data[pathIndex] = JsonPath.read(this.document, jsonPaths[pathIndex]);

			if (headers == null) {
				headers = new StringBuffer(this.prop.getProperty(jsonPaths[pathIndex]));
			} else {
				headers.append(",").append(this.prop.getProperty(jsonPaths[pathIndex]));
			}

			// the table has as many rows as the shortest column
			if (numRows == 0 || numRows > data[pathIndex].size()) {
				numRows = data[pathIndex].size();
			}
			classLogger.debug("Path {} has {} values: {}", jsonPaths[pathIndex], data[pathIndex].size(),
					data[pathIndex]);

			// the first value decides the type of the column
			Object firstOne = data[pathIndex].get(0);
			if (firstOne instanceof Integer) {
				types[pathIndex] = "int";
			}
			if (firstOne instanceof JSONArray) {
				types[pathIndex] = "String";
			}
			if (firstOne instanceof Double) {
				types[pathIndex] = "Double";
			}
		}

		Hashtable retHash = new Hashtable();
		retHash.put("TYPES", types);
		retHash.put("HEADERS", headers);
		retHash.put("DATA", data);
		retHash.put("COUNT", numRows);

		if (headers != null) {
			writeCSV(data, "random.csv", numRows, headers.toString());
		}

		return retHash;
	}

	/**
	 * Writes columns of values to a CSV file. A comma in a value becomes an
	 * underscore.
	 *
	 * @param data     the values of each column
	 * @param fileName the path of the file
	 * @param numRows  the number of rows to write
	 * @param headers  the first line of the file
	 */
	public void writeCSV(JSONArray[] data, String fileName, int numRows, String headers) {
		try (BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(fileName)))) {
			writer.write(headers);
			writer.write("\n");

			for (int rowIndex = 0; rowIndex < numRows; rowIndex++) {
				for (int colIndex = 0; colIndex < data.length; colIndex++) {
					if (colIndex > 0) {
						writer.write(",");
					}
					writer.write(data[colIndex].get(rowIndex).toString().replace(",", "_"));
				}
				writer.write("\n");
			}
		} catch (IOException e) {
			classLogger.error("Failed to write the CSV file {}", Utility.cleanLogString(fileName), e);
		}
	}

	/**
	 * Reads a JSON file of drug interactions, which is a single line, and writes
	 * the drugs and their interactions of high severity to the debug log.
	 *
	 * @param file the path of the file
	 */
	public void getData(String file) {
		try (BufferedReader reader = new BufferedReader(new InputStreamReader(new FileInputStream(file)))) {
			Object interactions = Configuration.defaultConfiguration().jsonProvider().parse(reader.readLine());
			Object drugIds = JsonPath.read(interactions, "$..minConcept[*].rxcui");
			JSONArray severe = JsonPath.read(interactions, "$..interactionPair[?(@.severity == \"high\")])");

			// the names are read from the severe interactions only
			Object severeInteractions = Configuration.defaultConfiguration().jsonProvider()
					.parse(severe.toJSONString());
			Object names = JsonPath.read(severeInteractions, "$..minConceptItem['name']");

			classLogger.debug("Drugs {} have the severe interactions {} with {}", drugIds, severe, names);
		} catch (InvalidJsonException | IOException e) {
			classLogger.error("Failed to read the JSON file {}", Utility.cleanLogString(file), e);
		}
	}

	/**
	 * Turns JSON into a map with one entry for each value, such as {@code a.b} for
	 * the value of b in a.
	 *
	 * @param json the JSON, or null for a small example
	 * @return the values by their path
	 */
	public Map<String, Object> flattenJson(String json) {
		if (json == null) {
			json = "{ \"a\" : { \"b\" : 1, \"c\": null, \"d\": [false, true] }, \"e\": \"f\", \"g\":2.3 }";
		}
		Map<String, Object> flattenJson = JsonFlattener.flattenAsMap(json);
		classLogger.debug("Flattened JSON: {}", flattenJson);
		return flattenJson;
	}

	/**
	 * Turns the JSON of a file into a map with one entry for each value, such as
	 * {@code a.b} for the value of b in a.
	 *
	 * @param file the path of the file
	 * @return the values by their path
	 * @throws IllegalArgumentException if the file cannot be read as JSON
	 */
	public Map<String, Object> flattenJsonFromFile(String file) {
		try (Reader reader = new InputStreamReader(new FileInputStream(file))) {
			return new JsonFlattener(reader).flattenAsMap();
		} catch (Exception e) {
			classLogger.error("Failed to flatten the JSON file {}", Utility.cleanLogString(file), e);
			throw new IllegalArgumentException("Could not flatten JSON from File: " + file);
		}
	}

}
