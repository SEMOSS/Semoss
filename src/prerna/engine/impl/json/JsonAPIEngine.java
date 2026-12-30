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
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Vector;

import org.apache.commons.io.FilenameUtils;
import org.apache.http.NameValuePair;
import org.apache.http.client.ResponseHandler;
import org.apache.http.client.entity.UrlEncodedFormEntity;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.impl.client.BasicResponseHandler;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.message.BasicNameValuePair;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.PathNotFoundException;

import net.minidev.json.JSONArray;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.SmssUtilities;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.interpreters.JsonInterpreter;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Reads JSON from a web service or a file as a table. The settings of the
 * engine say where the JSON is and how to request it. A query picks the values,
 * one JSONPath for each column.
 * <p>
 * The text of a query is {@code paths@@@parameters}. It has one or more paths,
 * and then the parameters of the request, with a semicolon between the items of
 * each part. {@link JsonInterpreter} composes this text from a query structure.
 * The engine only reads its source, so the methods that change data do nothing.
 */
public class JsonAPIEngine extends AbstractDatabaseEngine {

	private static final Logger classLogger = LogManager.getLogger(JsonAPIEngine.class);

	/** The marker at both ends of a parameter value that is a list. */
	private static final String ARRAY = "ARRAY";
	/** The key of the number of rows in the result of a query. */
	public static final String COUNT = "COUNT";
	private static final String STRING = "String";

	/**
	 * The setting for the kind of source: {@code file}, or any other value for a
	 * web service.
	 */
	public static final String INPUT_TYPE = "input_type";
	/**
	 * The setting for the HTTP method: {@code GET}, or any other value for a POST
	 * request.
	 */
	public static final String INPUT_METHOD = "input_method";
	/**
	 * The setting for the source: the URL of the web service, or the path of the
	 * file inside the base folder.
	 */
	public static final String INPUT_URL = "input_url";
	public static final String INPUT_PARAMS = "input_params";
	/**
	 * The setting that lists the parameters of the request, with a semicolon
	 * between the names.
	 */
	public static final String MANDATORY_INPUT = "mandatory_input";
	public static final String OUTPUT_TYPE = "output_type";
	public static final String PATH_PATTERNS = "path_patterns";
	public static final String CONCAT = "concat";
	public static final String DELIM = "delim";
	public static final String REPEATER = "repeater";

	/** The JSON of the file, or null when the source is a web service. */
	Object document = null;
	/**
	 * The base folder of the platform, which the path of the file starts from.
	 */
	String baseFolder = null;

	/**
	 * Loads the metadata of the engine from its OWL file and, when the source is a
	 * file, the JSON.
	 */
	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		baseFolder = Utility.getBaseFolder();
		if (this.smssProp != null) {
			// load the rdf owl db
			String owlFile = smssProp.getProperty(Constants.OWL);

			if (owlFile != null) {
				File owlF = new File(Utility.normalizePath(owlFile));
				// the setting REMAKE asks for a new OWL file, and a file that does not exist is
				// created too
				if (!owlF.exists() || owlFile.equalsIgnoreCase("REMAKE")) {
					// the OWL file is made from the columns of the data file, so without a data
					// file there is no metadata to load
					if (this.smssProp.containsKey(USE_FILE)) {
						String owlFileName = null;
						String dataFile = SmssUtilities.getDataFile(this.smssProp).getAbsolutePath();
						if (owlFile.equals("REMAKE")) {
							// we will make the name
							File dF = new File(dataFile);
							owlFileName = this.engineName + "_OWL.OWL";
							owlFile = dF.getParentFile() + FILE_SEPARATOR + owlFileName;
						} else {
							owlFileName = FilenameUtils.getName(owlFile);
						}

						owlFile = generateOwlFromFlatFile(dataFile, owlFile, owlFileName);
					} else {
						owlFile = null;
					}
				}
				// set the owl file
				if (owlFile != null) {
					owlFile = SmssUtilities.getOwlFile(this.smssFilePath, this.smssProp).getAbsolutePath();
					classLogger.info("Loading OWL: {}", Utility.cleanLogString(owlFile));
					setOwlFilePath(owlFile);
				}
			}
			// these properties are kept apart from the settings of the engine
			String genEngPropFile = smssProp.getProperty(Constants.ENGINE_PROPERTIES);
			if (genEngPropFile != null) {
				generalEngineProp = Utility.loadProperties(baseFolder + "/" + genEngPropFile);
			}
		}
		loadDocument();
	}

	/**
	 * Reads the JSON file of the engine and keeps it in memory. A web service has
	 * nothing to load here. A file that cannot be read is logged, and the engine
	 * opens without it.
	 */
	protected void loadDocument() {
		try {
			if (this.smssProp.containsKey(INPUT_TYPE)
					&& ((String) this.smssProp.get(INPUT_TYPE)).equalsIgnoreCase("file")) {
				this.document = Configuration.defaultConfiguration().jsonProvider()
						.parse(new FileInputStream(
								this.baseFolder + "/" + Utility.normalizePath(this.smssProp.getProperty(INPUT_URL))),
								"utf-8");
			}
		} catch (IOException ioe) {
			classLogger.error("Failed to load the JSON file of engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), ioe);
		}
	}

	/**
	 * Reads the values of a query as a table, from the file or from one or more
	 * requests to the web service.
	 * <p>
	 * Returns a {@code Map} with the names of the columns as {@code HEADERS}, their
	 * types as {@code TYPES}, one array of values for each column as {@code DATA}
	 * and the number of rows as {@link #COUNT}.
	 */
	@Override
	public Object execQuery(String query) {
		// the text is paths@@@parameters, and has only the first part when there are no
		// parameters
		String[] pathParts = query.split("@@@");
		String[] inputParams = null;
		String[] jsonPaths = null;
		Map<String, Object> retHash = new HashMap<>();

		// a file is in memory since the engine opened, and a web service gives null
		// here
		Object curDoc = getDocument(null);
		// JSONArray [] data = new JSONArray[jsonPaths.length];

		if (pathParts.length == 2) {
			jsonPaths = pathParts[0].split(";");
			inputParams = pathParts[1].split(";");
		} else {
			jsonPaths = pathParts[0].split(";");
		}
		// A list looks like ARRAYv1<>v2ARRAY and leads to one request for each of its
		// values. When more than one parameter has a list, the last one is used.
		String listKey = null;
		String listValue = null;

		boolean array = false;
		for (int paramIndex = 0; inputParams != null && paramIndex < inputParams.length; paramIndex++) {
			String[] keyValue = inputParams[paramIndex].split("=");
			String key = keyValue[0];
			String value = keyValue[1];

			if (value.startsWith(ARRAY)) {
				array = true;
				listKey = key;
				listValue = value.replace(ARRAY, "");
			}
		}

		// without a file, the JSON comes from the web service
		if (curDoc == null) {
			String inputData = "";

			Map<String, String> inputHash = getMandatoryInputs();
			Map<String, String> finalValHash = getParamHash(inputParams);

			// fills in the default values, and takes the parameters without a value out of
			// the URL
			finalValHash = fillParams(inputHash, finalValHash);

			// one request for each value of the list; retHash collects the rows of all of
			// them
			if (array && listValue != null) {
				String[] multiValue = listValue.split("<>");
				for (int valIndex = 0; valIndex < multiValue.length; valIndex++) {
					finalValHash.put(listKey, multiValue[valIndex]);
					String url = constructURL(finalValHash);

					if (smssProp.getProperty(INPUT_METHOD).equalsIgnoreCase("GET")) {
						inputData = doGet(url);
					} else {
						inputData = doPost(finalValHash);
					}

					curDoc = getDocument(inputData);
					// send the data to add to it
					retHash = getOutput(curDoc, jsonPaths, retHash, listKey, multiValue[valIndex]);
				}
			} else // this is not a list.. one time pull call it a day
			{
				String url = constructURL(finalValHash);
				if (smssProp.getProperty(INPUT_METHOD).equalsIgnoreCase("GET"))
					inputData = doGet(url);
				else
					inputData = doPost(finalValHash);

				curDoc = getDocument(inputData);

				// send the data to add to it
				retHash = getOutput(curDoc, jsonPaths, retHash, null, null);

			}

		}

		else // it is a file
		{
			retHash = getOutput(curDoc, jsonPaths, retHash, null, null);
		}

		// return the data
		return retHash;
	}

	/**
	 * Parses the JSON of a reply.
	 *
	 * @param json the text of the reply, or null to get the file that is in memory
	 * @return the parsed document; when the text cannot be parsed this is the file
	 *         in memory, which is null for a web service
	 */
	protected Object getDocument(String json) {
		Object retNode = document;
		if (json != null) {
			try {
				retNode = Configuration.defaultConfiguration().jsonProvider().parse(json);
			} catch (Exception ex) {
				classLogger.error("Failed to parse the JSON document of engine {}",
						SmssUtilities.getUniqueName(this.engineName, this.engineId), ex);
			}
		}

		return retNode;
	}

	/**
	 * Reads the paths from a document and adds their values to the result.
	 * <p>
	 * A path is {@code header=path}, or the name of a setting that holds the path,
	 * and the header is then that name. A path that the document does not have is
	 * logged.
	 *
	 * @param doc            the parsed document
	 * @param jsonPaths      the paths to read, one for each column
	 * @param retHash        the result so far, which is empty for the first
	 *                       document; this method changes it
	 * @param repeaterHeader the name of the list parameter, which becomes one more
	 *                       column, or null when there is none
	 * @param repeaterValue  the value of the list parameter for this document,
	 *                       which every row of that column gets
	 * @return the given result, in the form that {@link #execQuery(String)} returns
	 */
	protected Map<String, Object> getOutput(Object doc, String[] jsonPaths, Map<String, Object> retHash,
			String repeaterHeader, String repeaterValue) {

		JSONArray[] data = null;
		String[] headers = new String[jsonPaths.length];

		if (repeaterHeader != null) {
			data = new JSONArray[jsonPaths.length + 1];
			headers = new String[jsonPaths.length + 1];
		} else {
			data = new JSONArray[jsonPaths.length];
		}

		int numRows = 0;
		int totalRows = 0;

		JSONArray[] input = null;
		if (retHash.containsKey("DATA"))
			input = (JSONArray[]) retHash.get("DATA");

		if (retHash.containsKey(COUNT))
			totalRows = (Integer) retHash.get(COUNT);

		boolean foundData = true;

		for (int pathIndex = 0; pathIndex < jsonPaths.length; pathIndex++) {

			String thisHeader = null;
			String thisPath = null;

			if (jsonPaths[pathIndex].contains("=")) {
				String[] pathToks = jsonPaths[pathIndex].split("=");
				thisHeader = pathToks[0];
				thisPath = pathToks[1];
			} else {
				thisPath = smssProp.getProperty(jsonPaths[pathIndex]);
				thisHeader = jsonPaths[pathIndex];
			}

			try {
				// JsonPath gives an array for a path that can match many values, and the value
				// itself for a path that matches only one
				Object object = JsonPath.read(doc, thisPath);

				if (object instanceof JSONArray)
					data[pathIndex] = (JSONArray) object;
				else // if it is a single item just add it to the list of things
				{
					if (data[pathIndex] == null)
						data[pathIndex] = new JSONArray();
					data[pathIndex].add(object);
				}
				// the values go after the ones of the earlier documents
				if (input != null)
					input[pathIndex].addAll(data[pathIndex]);

				// set the headers
				headers[pathIndex] = thisHeader;

				// the column with the fewest values sets the number of rows, so that every row
				// has a value in each column; 0 means that no column was counted yet
				if (numRows == 0 || numRows > data[pathIndex].size())
					numRows = data[pathIndex].size();

				classLogger.info("Values of path {}: {}", Utility.cleanLogString(thisPath),
						Utility.cleanLogString(data[pathIndex].toString()));
				classLogger.info("Number of values: {}", data[pathIndex].size());

			} catch (PathNotFoundException ex) {
				classLogger.info("Path not found: {}", Utility.cleanLogString(thisPath));
				foundData = false;
			}
		}

		// add the repeater
		if (repeaterHeader != null && foundData) {
			headers[jsonPaths.length] = repeaterHeader;

			// fill it with the repeater value
			JSONArray repeaterData = new JSONArray();
			for (int rowIndex = 0; rowIndex < numRows; rowIndex++)
				repeaterData.add(repeaterValue);

			data[jsonPaths.length] = repeaterData;

			if (input != null)
				input[jsonPaths.length].addAll(data[jsonPaths.length]);
		}

		totalRows = totalRows + numRows;
		// the types come from the first document
		if (!retHash.containsKey("TYPES"))
			retHash.put("TYPES", getTypes(data));
		retHash.put("HEADERS", headers);
		if (input == null)
			retHash.put("DATA", data);
		else
			retHash.put("DATA", input);

		retHash.put(COUNT, totalRows);

		classLogger.info("Output: {}", Utility.cleanLogString(Arrays.toString(data)));

		return retHash;
	}

	/**
	 * Finds the type of each column from its first value.
	 *
	 * @param data2 the values, as one {@code JSONArray} for each column; a subclass
	 *              can take another form
	 * @return {@code int}, {@code Double} or {@code String} for each column, or
	 *         null for a column without values
	 */
	protected String[] getTypes(Object data2) {
		JSONArray[] data = (JSONArray[]) data2;

		String[] types = new String[data.length];
		for (int dataIndex = 0; data != null && dataIndex < data.length; dataIndex++) {
			if (!data[dataIndex].isEmpty()) {
				Object firstOne = data[dataIndex].get(0);
				if (firstOne == null)
					types[dataIndex] = STRING;
				else if (firstOne instanceof Integer)
					types[dataIndex] = "int";
				// an array becomes one text when the row is read
				else if (firstOne instanceof JSONArray)
					types[dataIndex] = STRING;
				else if (firstOne instanceof Double)
					types[dataIndex] = "Double";
				else
					types[dataIndex] = STRING;
			}
		}

		return types;
	}

	/**
	 * Does nothing, because the engine only reads its source.
	 */
	@Override
	public void insertData(String query) {

	}

	/**
	 * Returns {@code JSON}.
	 */
	@Override
	public DATABASE_TYPE getDatabaseType() {
		return prerna.engine.api.IDatabaseEngine.DATABASE_TYPE.JSON;
	}

	/**
	 * Creates the wrapper that reads one array of values for each column.
	 */
	@Override
	public IRawSelectWrapper createRawSelectWrapper() {
		return new JsonWrapper();
	}

	/**
	 * Returns null, because JSON has no types whose instances could be found.
	 */
	@Override
	public Vector<Object> getEntityOfType(String type) {
		return null;
	}

	/**
	 * Does nothing, because the engine only reads its source.
	 */
	@Override
	public void removeData(String query) {

	}

	/**
	 * Does nothing, because the engine only reads its source.
	 */
	@Override
	public void commit() {

	}

	/**
	 * Sends a GET request with the headers of the {@code HEADERS} setting.
	 *
	 * @param url the URL to request
	 * @return the body of the reply, or null when the request fails or the status
	 *         of the reply is 300 or higher
	 */
	public String doGet(String url) {
		String retString = null;

		CloseableHttpClient httpclient = null;
		try {

			httpclient = HttpClients.createDefault();
			HttpGet httpget = new HttpGet(url);

			// need to set headers if the headers are there
			if (smssProp.containsKey("HEADERS")) {
				Map<?, ?> headersMap = (Map<?, ?>) smssProp.get("HEADERS");
				for (Map.Entry<?, ?> header : headersMap.entrySet()) {
					httpget.addHeader((String) header.getKey(), (String) header.getValue());
				}
			}

			ResponseHandler<String> handler = new BasicResponseHandler();
			CloseableHttpResponse response = httpclient.execute(httpget);

			// the handler throws an exception for a status of 300 or higher, which is
			// logged below
			retString = handler.handleResponse(response);
		} catch (IOException e) {
			classLogger.error("Failed to send the GET request of engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		} finally {
			if (httpclient != null) {
				try {
					httpclient.close();
				} catch (IOException e) {
					classLogger.warn("Failed to close the HTTP client of engine {}",
							SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
				}
			}
		}

		return retString;
	}

	/**
	 * Sends a POST request to the URL in the {@link #INPUT_URL} setting, with the
	 * headers of the {@code HEADERS} setting.
	 *
	 * @param params the names and values to send as form fields, all of them text
	 * @return the body of the reply without its line breaks, whatever the status
	 *         is, or null when the request fails
	 */
	public String doPost(Map<String, String> params) {
		String retString = null;
		CloseableHttpClient httpclient = null;
		try {
			String url = smssProp.getProperty(INPUT_URL);

			httpclient = HttpClients.createDefault();
			HttpPost httppost = new HttpPost(url);

			// need to set headers if the headers are there
			if (smssProp.containsKey("HEADERS")) {
				Map<?, ?> headersMap = (Map<?, ?>) smssProp.get("HEADERS");
				for (Map.Entry<?, ?> header : headersMap.entrySet()) {
					httppost.addHeader((String) header.getKey(), (String) header.getValue());
				}
			}

			List<NameValuePair> paramList = new ArrayList<>();
			for (Map.Entry<String, String> param : params.entrySet()) {
				paramList.add(new BasicNameValuePair(param.getKey(), param.getValue()));
			}

			// set entity
			httppost.setEntity(new UrlEncodedFormEntity(paramList));

			ResponseHandler<String> handler = new BasicResponseHandler();
			CloseableHttpResponse response = httpclient.execute(httppost);

			classLogger.info("Response code: {}", response.getStatusLine().getStatusCode());

			int status = response.getStatusLine().getStatusCode();

			BufferedReader rd = new BufferedReader(new InputStreamReader(response.getEntity().getContent()));

			StringBuffer result = new StringBuffer();
			String line = "";
			while ((line = rd.readLine()) != null) {
				result.append(line);
			}

			retString = result.toString();
		} catch (IOException e) {
			classLogger.error("Failed to send the POST request of engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		} finally {
			if (httpclient != null) {
				try {
					httpclient.close();
				} catch (IOException e) {
					classLogger.warn("Failed to close the HTTP client of engine {}",
							SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
				}
			}
		}

		return retString;
	}

	/**
	 * Sends the same request as {@link #doPost(Map)} and returns the body of the
	 * reply as a stream.
	 *
	 * @param params the names and values to send as form fields, all of them text
	 * @return the body of the reply, whatever the status is, or null when the
	 *         request fails
	 */
	public InputStream doPostI(Map<String, String> params) {
		InputStream retStream = null;
		CloseableHttpClient httpclient = null;
		try {
			String url = smssProp.getProperty(INPUT_URL);

			httpclient = HttpClients.createDefault();
			HttpPost httppost = new HttpPost(url);

			// need to set headers if the headers are there
			if (smssProp != null && smssProp.containsKey("HEADERS")) {
				Map<?, ?> headersMap = (Map<?, ?>) smssProp.get("HEADERS");
				for (Map.Entry<?, ?> header : headersMap.entrySet()) {
					httppost.addHeader((String) header.getKey(), (String) header.getValue());
				}
			}

			List<NameValuePair> paramList = new ArrayList<>();
			for (Map.Entry<String, String> param : params.entrySet()) {
				paramList.add(new BasicNameValuePair(param.getKey(), param.getValue()));
			}

			// set entity
			httppost.setEntity(new UrlEncodedFormEntity(paramList));

			ResponseHandler<String> handler = new BasicResponseHandler();
			CloseableHttpResponse response = httpclient.execute(httppost);
			retStream = response.getEntity().getContent();
		} catch (IOException e) {
			classLogger.error("Failed to send the POST request of engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		} finally {
			if (httpclient != null) {
				try {
					httpclient.close();
				} catch (IOException e) {
					classLogger.warn("Failed to close the HTTP client of engine {}",
							SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
				}
			}
		}

		return retStream;
	}

	/**
	 * Sends a GET request with the headers of the {@code HEADERS} setting and
	 * returns the body of the reply as a stream.
	 *
	 * @param url the URL to request
	 * @return the body of the reply, whatever the status is, or null when the
	 *         request fails
	 */
	public InputStream doGetI(String url) {
		InputStream retStream = null;
		CloseableHttpClient httpclient = null;
		try {
			httpclient = HttpClients.createDefault();
			HttpGet httpget = new HttpGet(url);

			// need to set headers if the headers are there
			if (smssProp != null && smssProp.containsKey("HEADERS")) {
				Map<?, ?> headersMap = (Map<?, ?>) smssProp.get("HEADERS");
				for (Map.Entry<?, ?> header : headersMap.entrySet()) {
					httpget.addHeader((String) header.getKey(), (String) header.getValue());
				}
			}

			ResponseHandler<String> handler = new BasicResponseHandler();
			CloseableHttpResponse response = httpclient.execute(httpget);

			retStream = response.getEntity().getContent();
		} catch (IOException e) {
			classLogger.error("Failed to send the GET request of engine {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		} finally {
			if (httpclient != null) {
				try {
					httpclient.close();
				} catch (IOException e) {
					classLogger.warn("Failed to close the HTTP client of engine {}",
							SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
				}
			}
		}

		return retStream;
	}

	/**
	 * Finds the names of the parameters that a request can have. They are in the
	 * {@link #MANDATORY_INPUT} setting. Without it, they are the names between two
	 * at signs in the URL.
	 *
	 * @return the names as keys; the values are only placeholders
	 */
	private Map<String, String> getMandatoryInputs() {
		Map<String, String> inputHash = new HashMap<>();

		String inputs = smssProp.getProperty(MANDATORY_INPUT);

		if (inputs != null && inputs.length() > 0) {
			String[] inputArr = inputs.split(";");
			for (int inputIndex = 0; inputIndex < inputArr.length; inputIndex++)
				inputHash.put(inputArr[inputIndex], "EMPTY");
		} else {
			inputHash = Utility.getParams(smssProp.getProperty(INPUT_URL));
		}

		return inputHash;
	}

	/**
	 * Splits the parameters of a query into names and values.
	 *
	 * @param params the parameters, each in the form {@code name=value}, or null
	 *               when there are none
	 * @return the value of each parameter by its name, empty when there are none
	 */
	private Map<String, String> getParamHash(String[] params) {
		String[] paramToks = params;
		Map<String, String> paramHash = new HashMap<>();

		if (params != null) {
			for (int paramIndex = 0; paramIndex < paramToks.length; paramIndex++) {
				String thisParam = paramToks[paramIndex];

				String[] thisParamToks = thisParam.split("=");

				paramHash.put(thisParamToks[0], thisParamToks[1]);
			}
		}
		return paramHash;
	}

	/**
	 * Completes the values for a request. A parameter that the query has no value
	 * for gets the one in its {@code <name>_DEFAULT} setting. A parameter without
	 * either is taken out of the URL.
	 *
	 * @param inputParam the parameters that the request can have, by name
	 * @param valParam   the values of the query by name; this method changes it
	 * @return the given values, with the ones that were added and the URL as
	 *         {@link #INPUT_URL}
	 */
	private Map<String, String> fillParams(Map<String, String> inputParam, Map<String, String> valParam) {
		String url = smssProp.getProperty(INPUT_URL);

		Map<String, String> retHash = valParam;
		retHash.put(INPUT_URL, url);

		// replace with the new values
		for (String key : inputParam.keySet()) {
			String value = null;
			if (valParam.containsKey(key))
				value = valParam.get(key);
			else if (smssProp.containsKey(key + "_DEFAULT"))
				value = smssProp.getProperty(key + "_DEFAULT");
			else {
				// the value to remove is key:@key@ or key=@key@
				url = url.replace(key + ":@" + key + "@", "");
				url = url.replace(key + "=@" + key + "@", "");
				// the parts around the removed one leave two separators next to each other
				url = url.replace("++", "+");
				url = url.replace("&&", "&");
				retHash.put(INPUT_URL, url);
			}
			if (value != null)
				retHash.put(key, value);
		}

		return retHash;
	}

	/**
	 * Puts the values of the parameters into the URL.
	 *
	 * @param params the values by name, with the URL as {@link #INPUT_URL}
	 * @return the URL to request
	 */
	private String constructURL(Map<String, String> params) {

		// the place of a value is the name of its parameter between two at signs
		String inputUrl = params.get(INPUT_URL);
		String mandatoryInputs = smssProp.getProperty(MANDATORY_INPUT);

		// compose the final URL
		return Utility.fillParam2(inputUrl, params);
	}

	/**
	 * Creates the interpreter that composes the query text of this engine.
	 */
	@Override
	public IQueryInterpreter getQueryInterpreter() {
		return new JsonInterpreter(this);
	}

	/**
	 * Returns false, so the engine does not have to close before its files are
	 * exported.
	 */
	@Override
	public boolean holdsFileLocks() {
		return false;
	}

}
