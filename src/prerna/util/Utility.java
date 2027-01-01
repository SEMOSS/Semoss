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
package prerna.util;

import java.io.BufferedWriter;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.StringReader;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.sql.Timestamp;
import java.text.DecimalFormat;
import java.text.Normalizer;
import java.text.Normalizer.Form;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.StringTokenizer;
import java.util.Vector;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;

import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.poi.ss.usermodel.Workbook;
import org.json.JSONArray;
import org.json.JSONObject;
import org.owasp.encoder.Encode;
import org.owasp.esapi.ESAPI;
import org.owasp.esapi.codecs.MySQLCodec;
import org.owasp.html.PolicyFactory;
import org.owasp.html.Sanitizers;
import org.quartz.CronExpression;

import prerna.algorithm.api.SemossDataType;
import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.date.SemossDate;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngine;
import prerna.engine.api.IFunctionEngine;
import prerna.engine.api.IGuardrailReactorFunctionEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.api.IReactorFunctionEngine;
import prerna.engine.api.IStorageEngine;
import prerna.engine.api.IVectorDatabaseEngine;
import prerna.engine.api.IVenvEngine;
import prerna.engine.impl.pipeline.EngineProxyFactory;
import prerna.om.IStringExportProcessor;
import prerna.project.api.IProject;
import prerna.project.impl.ProjectHelper;
import prerna.query.parsers.PropertiesTextParser;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.sablecc2.om.task.ITask;
import prerna.sablecc2.om.task.TaskUtility;

/**
 * The Utility class contains a variety of miscellaneous functions implemented
 * extensively throughout SEMOSS. Some of these functionalities include getting
 * concept names, printing messages, loading engines, and writing Excel
 * workbooks.
 */
public final class Utility {

	private static final Logger classLogger = LogManager.getLogger(Utility.class);

	public static int id = 0;
	// A query parameter such as @Title@, or @Title-value@ where the value can hold
	// slashes, dots and colons
	private static final String SPECIFIED_PATTERN = "[@]{1}\\w+[-]*[\\w/.:]+[@]";

	/**
	 * Finds the parameters in a query. A parameter is a name between two at signs,
	 * such as {@code @Title@}, or a name with a value, such as
	 * {@code @Title-http://x/y@}.
	 *
	 * @param query the query
	 * @return each parameter's text without its at signs, mapped to
	 *         {@link Constants#EMPTY}
	 */
	public static Hashtable getParams(String query) {
		Hashtable paramHash = new Hashtable();
		Pattern pattern = Pattern.compile(SPECIFIED_PATTERN);

		Matcher matcher = pattern.matcher(query);
		while (matcher.find()) {
			String data = matcher.group();
			data = data.substring(1, data.length() - 1);
			classLogger.debug(data);
			// put something to strip the @
			paramHash.put(data, Constants.EMPTY);
		}

		return paramHash;
	}

	/**
	 * Makes text from a user safe to show in a page and to place in a SQL string.
	 * Scripts and other unsafe HTML are removed, while formatting, links, blocks,
	 * styles, images and tables stay, and the result is escaped for SQL as
	 * {@link #inputSQLSanitizer(String)} does.
	 *
	 * @param stringToNormalize the text, or null
	 * @return the safe text, or null for null
	 */
	public static String inputSanitizer(String stringToNormalize) {
		if (stringToNormalize == null) {
			classLogger.debug("input to sanitzer is null, returning null");
			return stringToNormalize;
		}

		PolicyFactory policy = Sanitizers.FORMATTING.and(Sanitizers.LINKS).and(Sanitizers.BLOCKS).and(Sanitizers.STYLES)
				.and(Sanitizers.IMAGES).and(Sanitizers.TABLES);
		MySQLCodec mySQLCodec = new MySQLCodec(MySQLCodec.Mode.ANSI);
		return ESAPI.encoder().encodeForSQL(mySQLCodec, policy.sanitize(stringToNormalize));
	}

	/**
	 * Escapes text for use inside a quoted SQL string, so a quote in it cannot end
	 * the string.
	 *
	 * @param stringToNormalize the text, or null
	 * @return the escaped text, or null for null
	 */
	public static String inputSQLSanitizer(String stringToNormalize) {
		if (stringToNormalize == null) {
			classLogger.debug("input to sanitzer is null, returning null");
			return stringToNormalize;
		}

		MySQLCodec mySQLCodec = new MySQLCodec(MySQLCodec.Mode.ANSI);
		return ESAPI.encoder().encodeForSQL(mySQLCodec, (stringToNormalize));
	}

	/**
	 * Reads the folder SEMOSS is installed in, from the setting
	 * {@link Constants#BASE_FOLDER}.
	 *
	 * @return the path of the folder, or null when it is not set
	 */
	public static String getBaseFolder() {
		return getDIHelperProperty(Constants.BASE_FOLDER);
	}

	/**
	 * Reads the folder that holds the files of open insights, from the setting
	 * {@link Constants#INSIGHT_CACHE_DIR}.
	 *
	 * @return the path of the folder, or null when it is not set
	 */
	public static String getInsightCacheDir() {
		return getDIHelperProperty(Constants.INSIGHT_CACHE_DIR);
	}

	/**
	 * Reads a setting of the server, such as one from RDF_Map.prop.
	 *
	 * @param prop the setting's name
	 * @return its value, or null when it is not set
	 */
	public static String getDIHelperProperty(String prop) {
		if (DIHelper.getInstance() == null) {
			return null;
		}
		return DIHelper.getInstance().getProperty(prop);
	}

	/**
	 * Reduces each parameter of a query that carries a value to its name, so
	 * {@code @Title-value@} becomes {@code @Title@}. The name is the part before
	 * the first dash.
	 *
	 * @param query the query
	 * @return the query with only plain parameters in it
	 */
	public static String normalizeParam(String query) {
		Map<String, List<Object>> paramHash = new Hashtable<>();
		Pattern pattern = Pattern.compile(SPECIFIED_PATTERN);

		Matcher matcher = pattern.matcher(query);
		while (matcher.find()) {
			String data = matcher.group();
			data = data.substring(1, data.length() - 1);
			// A parameter with a value, such as @Title-value@, is put back as @Title@
			if (data.contains("-")) {
				String paramName = data.substring(0, data.indexOf('-'));

				classLogger.debug(data);
				// put something to strip the @
				List<Object> retList = new ArrayList<>();
				retList.add("@" + paramName + "@");
				paramHash.put(data, retList);
			}
		}

		return fillParam(query, paramHash);
	}

	/**
	 * Replaces each parameter of a query with the first of its values. A parameter
	 * whose value is {@link Constants#EMPTY} stays in the query as it is.
	 *
	 * @param query     the query, with its parameters between at signs
	 * @param paramHash the values of each parameter, by its text without the at
	 *                  signs
	 * @return the query with its parameters filled in
	 */
	public static String fillParam(String query, Map<String, List<Object>> paramHash) {
		// NOTE: this process always assumes only one parameter is selected
		// Hashtable is of pattern <String to be replaced> <replacement>
		// key will be surrounded with @ just to be in sync
		classLogger.debug("Param Hash is {}", paramHash);

		Iterator keys = paramHash.keySet().iterator();
		while (keys.hasNext()) {
			String key = (String) keys.next();
			String value = paramHash.get(key).get(0) + "";
			classLogger.debug("Replacing {}<<>>{}{}", key, value, query.indexOf("@" + key + "@"));
			if (!value.equalsIgnoreCase(Constants.EMPTY)) {
				query = query.replace("@" + key + "@", value);
			}
		}

		return query;
	}

	/**
	 * Replaces each parameter of a query with its value. A parameter whose value is
	 * {@link Constants#EMPTY} stays in the query as it is.
	 *
	 * @param query     the query, with its parameters between at signs
	 * @param paramHash the value of each parameter, by its text without the at
	 *                  signs
	 * @return the query with its parameters filled in
	 */
	public static String fillParam2(String query, Map<String, String> paramHash) {
		// NOTE: this process always assumes only one parameter is selected
		// Hashtable is of pattern <String to be replaced> <replacement>
		// key will be surrounded with @ just to be in sync
		classLogger.debug("Param Hash is {}", paramHash);

		Iterator keys = paramHash.keySet().iterator();
		while (keys.hasNext()) {
			String key = (String) keys.next();
			String value = paramHash.get(key);
			if (!value.equalsIgnoreCase(Constants.EMPTY)) {
				query = query.replace("@" + key + "@", value);
			}
		}

		return query;
	}

	/**
	 * Gives the last part of a URI, which is the name of the instance:
	 * {@code Avatar} for {@code http://semoss.org/ontologies/Concept/Title/Avatar}.
	 *
	 * @param uri the URI
	 * @return its last part, or null when it has no parts
	 */
	public static String getInstanceName(String uri) {
		StringTokenizer tokens = new StringTokenizer(uri + "", "/");
		int totalTok = tokens.countTokens();
		String instanceName = null;

		// The instance name is the last part of the uri
		for (int tokIndex = 0; tokIndex <= totalTok && tokens.hasMoreElements(); tokIndex++) {
			if (tokIndex + 2 == totalTok) {
				tokens.nextToken();
			} else if (tokIndex + 1 == totalTok) {
				instanceName = tokens.nextToken();
			} else {
				tokens.nextToken();
			}
		}

		return instanceName;
	}

	/**
	 * Gives the second to last part of a URI, which is the name of the class:
	 * {@code Title} for {@code http://semoss.org/ontologies/Concept/Title/Avatar}.
	 *
	 * @param uri the URI
	 * @return its second to last part, or null when it has fewer than two parts
	 */
	public static String getClassName(String uri) {
		// there are three patterns
		// one is the /
		// the other is the #
		// need to have a check upfront to see

		StringTokenizer tokens = new StringTokenizer(uri + "", "/");
		int totalTok = tokens.countTokens();
		String className = null;

		// The class name is the part of the uri before the last one
		for (int tokIndex = 0; tokIndex <= totalTok && tokens.hasMoreElements(); tokIndex++) {
			if (tokIndex + 2 == totalTok) {
				className = tokens.nextToken();
			} else if (tokIndex + 1 == totalTok) {
				tokens.nextToken();
			} else {
				tokens.nextToken();
			}

		}

		return className;
	}

	/**
	 * Raises the shared counter {@link #id} and makes a blank URI that ends in it.
	 *
	 * @return the URI, which starts with {@link Constants#BLANK_URL}
	 */
	public static String getNextID() {
		id++;
		return Constants.BLANK_URL + "/" + id;
	}

	/**
	 * Gives the URI of an instance's class, which is the instance's URI without its
	 * last part: {@code http://semoss.org/ontologies/Concept/Title} for
	 * {@code http://semoss.org/ontologies/Concept/Title/Avatar}.
	 *
	 * @param uri the URI of the instance
	 * @return the URI of its class
	 */
	public static String getQualifiedClassName(String uri) {
		// there are three patterns
		// one is the /
		// the other is the #
		// need to have a check upfront to see

		String instanceName = getInstanceName(uri);

		String className = getClassName(uri);
		String qualUri = "";
		if (uri.indexOf('/') >= 0) {
			instanceName = "/" + instanceName;
		}

		// remove this in the end
		if (className == null) {
			qualUri = uri.replace(instanceName, "");
		} else {
			qualUri = uri.replace(className + instanceName, className);
		}

		return qualUri;
	}

	/**
	 * Builds the path of a file that does not exist yet in a folder. When the name
	 * is taken, a number is added to it, such as {@code report (2).csv}. For an H2
	 * file the number goes before {@code .mv.db}, since H2 needs that ending. The
	 * file itself is not created.
	 *
	 * @param directory    the folder
	 * @param fileLocation the file's name, or a path whose last part is its name
	 * @return the absolute path of the file
	 */
	public static String getUniqueFilePath(String directory, String fileLocation) {
		String fileName = Utility.normalizePath(FilenameUtils.getBaseName(fileLocation).trim());
		String fileExtension = FilenameUtils.getExtension(fileLocation).trim();

		// h2 is weird and will not work if it doesn't end in .mv.db
		boolean isH2 = fileLocation.endsWith(".mv.db");
		File f = new File(directory + "/" + fileName + "." + fileExtension);
		int counter = 2;
		while (f.exists()) {
			// For x.mv.db the base name is x.mv and the extension db, so the counter
			// goes in before .mv.db
			if (isH2) {
				f = new File(directory + "/" + fileName.replace(".mv", "") + " (" + counter + ")" + ".mv.db");
			} else {
				f = new File(directory + "/" + fileName + " (" + counter + ")" + "." + fileExtension);
			}
			counter++;
		}

		return f.getAbsolutePath();
	}

	/**
	 * Cleans text for use as a name in RDF. This is
	 * {@link #cleanString(String, boolean, boolean, boolean)} for RDF text that is
	 * not a property value.
	 *
	 * @param original            the text
	 * @param replaceForwardSlash whether a forward slash becomes a dash
	 * @return the cleaned text
	 */
	public static String cleanString(String original, boolean replaceForwardSlash) {
		return cleanString(original, replaceForwardSlash, true, false);
	}

	/**
	 * Cleans text for use as a name. The text is trimmed, each run of spaces and
	 * tabs becomes one underscore, curly and angle brackets become parentheses, a
	 * vertical bar becomes a dash, a line feed becomes a space and an apostrophe is
	 * left out.
	 *
	 * @param original            the text
	 * @param replaceForwardSlash whether a forward slash becomes a dash, when the
	 *                            text is not a property value
	 * @param replaceForRDF       whether a double quote becomes an apostrophe, for
	 *                            RDF
	 * @param property            whether the text is a property value, which keeps
	 *                            its forward slashes and backslashes; in any other
	 *                            text a backslash becomes a dash
	 * @return the cleaned text
	 */
	public static String cleanString(String original, boolean replaceForwardSlash, boolean replaceForRDF,
			boolean property) {
		String retString = original;

		retString = retString.trim();
		retString = retString.replace("\t", " ");// replace tabs with spaces
		while (retString.contains("  ")) {
			retString = retString.replace("  ", " ");
		}
		retString = retString.replace("{", "(");
		retString = retString.replace("}", ")");
		retString = retString.replace("'", "");// remove apostrophe
		if (replaceForRDF) {
			retString = retString.replace("\"", "'");// replace double quotes with single quotes
		}
		retString = retString.replace(" ", "_");// replace spaces with underscores
		if (!property) {
			if (replaceForwardSlash) {
				retString = retString.replace("/", "-");// replace forward slashes with dashes
			}
			retString = retString.replace("\\", "-");// replace backslashes with dashes
		}

		retString = retString.replace("|", "-");// replace vertical lines with dashes
		retString = retString.replace("\n", " ");
		retString = retString.replace("<", "(");
		retString = retString.replace(">", ")");

		return retString;
	}

	/**
	 * Cleans text for use as the name of a variable, such as one in a SPARQL query.
	 * It is cleaned with {@link #cleanString(String, boolean)}, and then commas,
	 * percent signs, dashes and parentheses are left out, an ampersand becomes the
	 * word and, and each run of underscores becomes one.
	 *
	 * @param original the text
	 * @return the cleaned text
	 */
	public static String cleanVariableString(String original) {
		String cleaned = cleanString(original, true);
		cleaned = cleaned.replace(",", "");
		cleaned = cleaned.replace("%", "");
		cleaned = cleaned.replace("-", "");
		cleaned = cleaned.replace("(", "");
		cleaned = cleaned.replace(")", "");
		cleaned = cleaned.replace("&", "and");
		while (cleaned.contains("__")) {
			cleaned = cleaned.replace("__", "_");
		}

		return cleaned;
	}

	/**
	 * Reduces text to letters, digits and underscores, for use as a name such as
	 * that of a table. A space becomes an underscore, any other character is left
	 * out, and each run of underscores becomes one.
	 *
	 * @param s the text
	 * @return the reduced text
	 */
	public static String makeAlphaNumeric(String s) {
		s = s.trim();
		s = s.replace(" ", "_");
		s = s.replaceAll("[^a-zA-Z0-9\\_]", "");
		while (s.contains("__")) {
			s = s.replace("__", "_");
		}
		return s;
	}

	/**
	 * Cleans text for use as the name of a relationship in RDF. It is cleaned with
	 * {@link #cleanString(String, boolean)}, and then parentheses, commas, question
	 * marks and ampersands are left out.
	 *
	 * @param original the text
	 * @return the cleaned text
	 */
	public static String cleanPredicateString(String original) {
		String cleaned = cleanString(original, true);
		cleaned = cleaned.replaceAll("[()]", "");
		cleaned = cleaned.replace(",", "");
		cleaned = cleaned.replace("?", "");
		cleaned = cleaned.replace("&", "");
		return cleaned;
	}

	/**
	 * Writes an Excel workbook to a file, and makes the file's folder when it does
	 * not exist. A failure to write is logged and not thrown.
	 *
	 * @param wb           the workbook
	 * @param fileLocation the path of the file
	 */
	public static void writeWorkbook(Workbook wb, String fileLocation) {
		fileLocation = Utility.normalizePath(fileLocation);
		// make sure the directory exists
		{
			File file = new File(fileLocation);
			if (!file.getParentFile().exists() || !file.getParentFile().isDirectory()) {
				file.getParentFile().mkdirs();
			}
		}

		try (FileOutputStream newExcelFile = new FileOutputStream(fileLocation)) {
			wb.write(newExcelFile);
			newExcelFile.flush();
		} catch (IOException ioe) {
			classLogger.error("Failed to write workbook to disk: {}", ioe.getMessage(), ioe);
		}
	}

	/**
	 * Runs a query and collects the first value of each row as text. A failure is
	 * logged and not thrown, and the values read before it are returned.
	 *
	 * @param query  the query
	 * @param engine the database to run it on
	 * @param raw    whether to read the raw values, such as full URIs in an RDF
	 *               database, and not the cleaned ones
	 * @return the first value of each row, null where the row has none
	 */
	public static Vector<String> getVectorOfReturn(String query, IDatabaseEngine engine, Boolean raw) {
		Vector<String> retArray = new Vector<>();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, query)) {
			while (wrapper.hasNext()) {
				Object[] values = null;
				if (raw) {
					values = wrapper.next().getRawValues();
				} else {
					values = wrapper.next().getValues();
				}

				if (values[0] != null) {
					retArray.add(values[0].toString());
				} else {
					retArray.add(null);
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to build vector query results: {}", e.getMessage(), e);
		}

		return retArray;
	}

	/**
	 * Runs a query and collects its rows as text. A failure is logged and not
	 * thrown, and the rows read before it are returned.
	 *
	 * @param query  the query
	 * @param engine the database to run it on
	 * @param raw    whether to read the raw values, such as full URIs in an RDF
	 *               database, and not the cleaned ones
	 * @return the values of each row, null where a column has none
	 */
	public static Vector<String[]> getVectorArrayOfReturn(String query, IDatabaseEngine engine, Boolean raw) {
		Vector<String[]> retArray = new Vector<>();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, query)) {
			while (wrapper.hasNext()) {
				Object[] values = null;
				if (raw) {
					values = wrapper.next().getRawValues();
				} else {
					values = wrapper.next().getValues();
				}

				String[] valArray = new String[values.length];
				for (int i = 0; i < values.length; i++) {
					if (values[i] != null) {
						valArray[i] = values[i] + "";
					}
				}
				retArray.add(valArray);
			}
		} catch (Exception e) {
			classLogger.error("Failed to build vector array query results: {}", e.getMessage(), e);
		}

		return retArray;
	}

	/**
	 * Works out the type of a value that is given as text. The types are tried in
	 * this order: boolean, date, timestamp, integer, double and string. Dollar
	 * signs, commas and spaces are left out when the text is tried as a number.
	 *
	 * @param input the text, or null
	 * @return three entries: the value as its type, the {@link SemossDataType}, and
	 *         the pattern of a date or timestamp, which is null for any other type.
	 *         All three are null for null
	 */
	public static Object[] determineInputType(String input) {
		Object[] retObject = new Object[3];
		if (input != null) {
			Object retO = null;
			// is it a boolean ?
			if (input.equalsIgnoreCase("true") || input.equalsIgnoreCase("false")) {
				retObject[0] = Boolean.parseBoolean(input);
				retObject[1] = SemossDataType.BOOLEAN;
			}
			// is it a date ?
			else if ((retO = SemossDate.genDateObj(input)) != null) {
				retObject[0] = retO;
				retObject[1] = SemossDataType.DATE;
				retObject[2] = ((SemossDate) retO).getPattern();
			}
			// is it a timestamp ?
			else if ((retO = SemossDate.genTimeStampDateObj(input)) != null) {
				retObject[0] = retO;
				retObject[1] = SemossDataType.TIMESTAMP;
				retObject[2] = ((SemossDate) retO).getPattern();
			}
			// is it an integer ?
			else if ((retO = getInteger(input.replaceAll("[$,\\s]", ""))) != null) {
				retObject[0] = retO;
				retObject[1] = SemossDataType.INT;
			}
			// is it a double ?
			else if ((retO = getDouble(input.replaceAll("[$,\\s]", ""))) != null) {
				retObject[0] = retO;
				retObject[1] = SemossDataType.DOUBLE;
			}
			// well, i guess it is a string
			else {
				retObject[0] = input;
				retObject[1] = SemossDataType.STRING;
			}
		}
		return retObject;
	}

	/**
	 * Reads a date, with or without a time of day, and writes it as yyyy-MM-dd. The
	 * text is read as {@link SemossDate#genDateOrTimeStampObj(String, ZoneId)}
	 * reads it, so {@code 1/2/2020} is the second of January. An underscore counts
	 * as a space, as in {@code Jan_05,_2020}. A time with an offset gives its date
	 * in UTC.
	 *
	 * @param input the text, or null
	 * @return the date as yyyy-MM-dd, or null when the text is not a date
	 * @deprecated use {@link SemossDate#genDateObj(String, ZoneId)}
	 */
	@Deprecated
	public static String getDate(String input) {
		if (input == null) {
			return null;
		}
		SemossDate date = SemossDate.genDateOrTimeStampObj(input.replace('_', ' '), ZoneId.of("UTC"));
		return date == null ? null : date.getFormatted("yyyy-MM-dd");
	}

	/**
	 * Reads a number from text. A number in parentheses is negative, as in
	 * accounting, so {@code (5)} is -5.
	 *
	 * @param input the text, not null
	 * @return the number, or null when the text is not a number
	 */
	public static Double getDouble(String input) {
		// try to do some basic clean up if it fails and try again
		try {
			// A number in parentheses, such as (5), is accounting notation for -5
			if (input.startsWith("(") && input.endsWith(")")) {
				input = "-" + input.substring(1, input.length() - 1);
			}
			Double num = Double.parseDouble(input);
			return num;
		} catch (NumberFormatException e) {
			return null;
		}
	}

	/**
	 * Reads a whole number from text. A number in parentheses is negative, as in
	 * accounting, so {@code (5)} is -5, and a whole number in decimal form, such as
	 * 5.0, counts.
	 *
	 * @param input the text, not null
	 * @return the number, or null when the text is not a whole number or an Integer
	 *         cannot hold it
	 */
	public static Integer getInteger(String input) {
		// try to do some basic clean up if it fails and try again
		try {
			// A number in parentheses, such as (5), is accounting notation for -5
			if (input.startsWith("(") && input.endsWith(")")) {
				input = "-" + input.substring(1, input.length() - 1);
			}
			Integer num = Integer.parseInt(input);
			return num;
		} catch (NumberFormatException e) {
			// A whole number in decimal form, such as 5.0, still counts as an integer
			Double db = getDouble(input);
			if (db != null && db == db.intValue()) {
				return db.intValue();
			}
			return null;
		}
	}

	/**
	 * Turns the edges between columns from the columns' names into their positions.
	 *
	 * @param newHeaders the names of the columns, compared without regard to case
	 * @param edgeHash   the columns each column leads to, by name, or null
	 * @return the positions of the columns each column leads to, by its own
	 *         position, where -1 stands for a name that is not in the headers;
	 *         empty when there are no edges
	 */
	public static Map<Integer, Set<Integer>> getCardinalityOfValues(String[] newHeaders,
			Map<String, Set<String>> edgeHash) {
		Map<Integer, Set<Integer>> retMapping = new Hashtable<>();

		if (edgeHash == null) {
			return retMapping;
		}

		for (String startNode : edgeHash.keySet()) {
			Integer startIndex = ArrayUtilityMethods.arrayContainsValueAtIndex(newHeaders, startNode);

			// for nulls and stuff
			Set<String> set = edgeHash.get(startNode);
			if (set == null) {
				continue;
			}

			// finish the mappings
			for (String endNode : set) {
				Integer endIndex = ArrayUtilityMethods.arrayContainsValueAtIndex(newHeaders, endNode);

				// add mapping
				if (!retMapping.containsKey(startIndex)) {
					Set<Integer> downstream = new HashSet<>();
					downstream.add(endIndex);
					retMapping.put(startIndex, downstream);
				} else {
					Set<Integer> downstream = retMapping.get(startIndex);
					downstream.add(endIndex);
					retMapping.put(startIndex, downstream);
				}
			}
		}
		return retMapping;
	}

	/**
	 * Reduces the name of a data type to one of three groups: NUMBER, DATE or
	 * STRING.
	 *
	 * @param origDataType the type's name in a database, R or pandas, or null
	 * @return NUMBER for a whole or decimal number, DATE for a date or timestamp,
	 *         and STRING for any other type
	 */
	public static String getCleanDataType(String origDataType) {
		if (origDataType == null || origDataType.isEmpty()) {
			return "STRING";
		}
		origDataType = origDataType.toUpperCase();

		if (isIntegerType(origDataType) || isDoubleType(origDataType)) {
			return "NUMBER";
		}

		if (isDateType(origDataType) || isTimeStamp(origDataType)) {
			return "DATE";
		}

		if (isStringType(origDataType)) {
			return "STRING";
		}

		return "STRING";
	}

	/**
	 * Checks whether the name of a data type stands for a number, whole or decimal.
	 *
	 * @param dataType the type's name
	 * @return whether {@link #isIntegerType(String)} or
	 *         {@link #isDoubleType(String)} accepts it
	 */
	public static boolean isNumericType(String dataType) {
		if (isIntegerType(dataType) || isDoubleType(dataType)) {
			return true;
		}

		return false;
	}

	/**
	 * Checks whether the name of a data type stands for a whole number, such as
	 * INT, BIGINT, SERIAL or the int64 of pandas. Only the start of a database type
	 * is compared, without regard to case, so a size after it does not matter.
	 *
	 * @param dataType the type's name in a database or pandas
	 * @return whether it is a whole number type
	 */
	public static boolean isIntegerType(String dataType) {
		dataType = dataType.toUpperCase().trim();
		return (dataType.startsWith("IDENTITY") || dataType.startsWith("LONG") || dataType.startsWith("INT")
				|| dataType.startsWith("INTEGER") || dataType.startsWith("MEDIUMINT") || dataType.startsWith("INT4")
				|| dataType.startsWith("SIGNED") || dataType.startsWith("SERIAL")

				// TINYINT TYPE
				|| dataType.startsWith("TINYINT")

				// SMALLINT TYPE
				|| dataType.startsWith("SMALLINT") || dataType.startsWith("INT2") || dataType.startsWith("YEAR")

				// BIGINT TYPE
				|| dataType.startsWith("BIGINT") || dataType.startsWith("INT8")

				// PANDAS
				|| dataType.contains("DTYPE('INT64')"));
	}

	/**
	 * Checks whether the name of a data type stands for true or false, which is a
	 * name that starts with BOOL or BIT in any case.
	 *
	 * @param dataType the type's name
	 * @return whether it is a boolean type
	 */
	public static boolean isBoolean(String dataType) {
		dataType = dataType.toUpperCase().trim();
		return (dataType.startsWith("BOOL") || dataType.startsWith("BIT"));
	}

	/**
	 * Checks whether the name of a data type stands for a decimal number, such as
	 * DOUBLE, DECIMAL, FLOAT, MONEY or the float64 of pandas. Only the start of a
	 * database type is compared, without regard to case, so a precision after it
	 * does not matter.
	 *
	 * @param dataType the type's name in a database or pandas
	 * @return whether it is a decimal number type
	 */
	public static boolean isDoubleType(String dataType) {
		dataType = dataType.toUpperCase().trim();
		return (dataType.startsWith("NUMBER") || dataType.startsWith("MONEY") || dataType.startsWith("SMALLMONEY")
				|| dataType.startsWith("DECIMAL") || dataType.startsWith("DEC") || dataType.startsWith("NUMERIC")
				|| dataType.startsWith("DOUBLE") || dataType.startsWith("PRECISION") || dataType.startsWith("FLOAT")
				|| dataType.startsWith("FLOAT8")
				// REAL TYPE
				|| dataType.startsWith("REAL") || dataType.startsWith("FLOAT4")
				// PANDAS
				|| dataType.contains("DTYPE('FLOAT64')"));
	}

	/**
	 * Checks whether the name of a data type stands for text, such as STRING,
	 * VARCHAR, TEXT, CHAR, the FACTOR of R or the object type of pandas. Only the
	 * start of a database type is compared, without regard to case, so a length
	 * after it does not matter; STRING has to be the whole name.
	 *
	 * @param dataType the type's name in a database, R or pandas
	 * @return whether it is a text type
	 */
	public static boolean isStringType(String dataType) {
		dataType = dataType.toUpperCase().trim();
		return (dataType.equals("STRING")
				// VARCHAR TYPE
				|| dataType.startsWith("VARCHAR") || dataType.startsWith("TEXT") || dataType.startsWith("LONGVARCHAR")
				|| dataType.startsWith("VARCHAR2") || dataType.startsWith("NVARCHAR")
				|| dataType.startsWith("NVARCHAR2") || dataType.startsWith("VARCHAR_CASESENSITIVE")

				// VARCHAR_IGNORECASE TYPE
				|| dataType.startsWith("VARCHAR_IGNORECASE")

				// CHAR TYPE
				|| dataType.startsWith("CHAR") || dataType.startsWith("CHARACTER") || dataType.startsWith("NCHAR")

				// R TYPE
				|| dataType.startsWith("FACTOR")

				// PANDAS
				|| dataType.contains("DTYPE('O')"));
	}

	/**
	 * Checks whether the name of a data type is DATE, in any case. A type with a
	 * time of day is one for {@link #isTimeStamp(String)}.
	 *
	 * @param dataType the type's name
	 * @return whether it is the date type
	 */
	public static boolean isDateType(String dataType) {
		dataType = dataType.toUpperCase().trim();
		return dataType.equals("DATE");
	}

	/**
	 * Checks whether the name of a data type stands for a date with a time of day,
	 * which is a name that starts with TIMESTAMP or DATETIME in any case.
	 *
	 * @param dataType the type's name
	 * @return whether it is a timestamp type
	 */
	public static boolean isTimeStamp(String dataType) {
		dataType = dataType.toUpperCase().trim();
		return dataType.startsWith("TIMESTAMP") || dataType.startsWith("DATETIME");
	}

	/**
	 * Checks whether the name of a data type stands for a factor of R, ordered or
	 * not, which is a name that starts with FACTOR or ORDER in any case.
	 *
	 * @param dataType the type's name
	 * @return whether it is a factor type
	 */
	public static boolean isFactorType(String dataType) {
		dataType = dataType.toUpperCase().trim();
		return dataType.startsWith("FACTOR") || dataType.startsWith("ORDER");
	}

	/**
	 * Gives the name of an uploaded file without the time that can be added to it
	 * to make it unique, which is written as {@code yyyy_MM_dd_HH_mm_ss_SSSS}
	 * before the extension. An underscore in front of the time is left out with it.
	 *
	 * @param FILE_LOCATION the path or name of the file
	 * @return the file's name with its extension and without the time
	 */
	public static String getOriginalFileName(final String FILE_LOCATION) {
		String fileName = FilenameUtils.getName(FILE_LOCATION);
		// A name that is only a time stays as it is, so there is always a name left
		String original = FilenameUtils.getBaseName(fileName).replaceFirst("(?<=.)_?\\d{4}(_\\d{2}){5}_\\d{4}$", "");
		String extension = FilenameUtils.getExtension(fileName);
		return extension.isEmpty() ? original : original + "." + extension;
	}

	/**
	 * Makes a random string of letters and digits. It always starts with the letter
	 * a, so it can be used where a name has to start with a letter.
	 *
	 * @param len how many random characters follow the first letter
	 * @return the string, of one character more than the given length
	 */
	public static String getRandomString(int len) {
		String alpha = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ123456789";

		// The string starts with the letter a, then len random characters
		String retString = "a";
		SecureRandom secureRandom = new SecureRandom();
		for (int i = 0; i < len; i++) {
			double num = secureRandom.nextInt(alpha.length());
			retString = retString + alpha.charAt(Double.valueOf(num).intValue());
		}

		return retString;
	}

	/**
	 * Checks whether an engine is loaded on this server. It does not load the
	 * engine.
	 *
	 * @param engineId the engine's id
	 * @return whether it is loaded
	 */
	public static boolean engineLoaded(String engineId) {
		return DIHelper.getInstance().getEngineProperty(engineId) != null;
	}

	/**
	 * Checks whether a project is loaded on this server. It does not load the
	 * project.
	 *
	 * @param projectId the project's id
	 * @return whether it is loaded
	 */
	public static boolean projectLoaded(String projectId) {
		return DIHelper.getInstance().getProjectProperty(projectId) != null;
	}

	/**
	 * Returns a project, loading it when it is not loaded yet. On a cluster its
	 * files are pulled from cloud storage first.
	 *
	 * @param projectId the project's id
	 * @return the project, or null when there is no smss file for it or it could
	 *         not be loaded
	 */
	public static IProject getProject(String projectId) {
		return getProject(projectId, true);
	}

	/**
	 * Returns a project, loading it when it is not loaded yet. Only one call at a
	 * time loads a project, and the others wait for it. The project comes in the
	 * proxy that {@link EngineProxyFactory} makes for it. In the socket server
	 * process, which loads no projects, it is the one registered for the socket.
	 *
	 * @param projectId    the project's id
	 * @param pullIfNeeded whether to pull the project's files from cloud storage
	 *                     before loading it, which only happens on a cluster
	 * @return the project, or null when there is no smss file for it, it could not
	 *         be loaded or, in the socket server process, none is registered
	 */
	public static IProject getProject(String projectId, boolean pullIfNeeded) {
		IProject project = null;

		// The main server, with core unset or true, loads the project itself. The
		// socket server process sets core to false and uses the project it
		// registered under <projectId>__SOCKET
		if ((DIHelper.getInstance().getLocalProp("core") == null
				|| DIHelper.getInstance().getLocalProp("core").toString().equalsIgnoreCase("true"))) {
			if (DIHelper.getInstance().getProjectProperty(projectId) != null) {
				project = (IProject) DIHelper.getInstance().getProjectProperty(projectId);
			} else {
				// Acquire the lock on the project, don't want several calls to try and load the
				// engine at the same time
				classLogger.info("Applying lock for project {}", Utility.cleanLogString(projectId));
				ReentrantLock lock = null;
				try {
					lock = ProjectSyncUtility.getProjectLock(projectId);
					lock.lock();
					classLogger.info("Project {} is locked", Utility.cleanLogString(projectId));

					// Need to do a double check here,
					// so if a different thread was waiting for the project to load,
					// it doesn't go through this process again
					if (DIHelper.getInstance().getProjectProperty(projectId) != null) {
						return EngineProxyFactory
								.createGuardedProject((IProject) DIHelper.getInstance().getProjectProperty(projectId));
					}

					// If in a clustered environment, then pull the project first
					if (pullIfNeeded && ClusterUtil.IS_CLUSTER) {
						ClusterUtil.pullProject(projectId);
					}

					// Now that the project has been pulled, grab the smss file
					String smssFile = (String) DIHelper.getInstance()
							.getProjectProperty(projectId + "_" + Constants.STORE);

					// Start up the project using the details in the smss
					if (smssFile != null) {
						// actual load engine process
						project = InternalUtility.loadProject(smssFile, Utility.loadProperties(smssFile));
						// a legacy insights db was recreated on load; replace the 1.x copy in storage
						if (project != null && ProjectHelper.consumeRecreatedLegacyInsights(projectId)) {
							try {
								ClusterUtil.pushInsightDB(projectId);
							} catch (Exception e) {
								classLogger.warn("Unable to push the recreated insights database for project {}",
										Utility.cleanLogString(projectId), e);
							}
						}
					} else {
						classLogger.debug("There is no SMSS File for the project {}...", projectId);
					}
				} finally {
					if (lock != null) {
						lock.unlock();
						classLogger.info("Project {} is unlocked", Utility.cleanLogString(projectId));
					}
				}
			}
		} else {
			String projectSock = projectId + "__SOCKET";

			if (DIHelper.getInstance().getProjectProperty(projectSock) != null) {
				project = (IProject) DIHelper.getInstance().getProjectProperty(projectSock);
			}
		}

		// pipeline
		return EngineProxyFactory.createGuardedProject(project);
	}

	/**
	 * Returns an engine of any type, loading it when it is not loaded yet. On a
	 * cluster its files are pulled from cloud storage first. The type is read from
	 * the security database.
	 *
	 * @param engineId the engine's id
	 * @return the engine, or null when it cannot be loaded
	 * @throws IllegalArgumentException when no engine has the id
	 */
	public static IEngine getEngine(String engineId) {
		return getEngine(engineId, true);
	}

	/**
	 * Returns an engine of any type, loading it when it is not loaded yet. The type
	 * is read from the security database.
	 *
	 * @param engineId     the engine's id
	 * @param pullIfNeeded whether to pull the engine's files from cloud storage
	 *                     before loading it, which only happens on a cluster
	 * @return the engine, or null when it cannot be loaded
	 * @throws IllegalArgumentException when no engine has the id
	 */
	public static IEngine getEngine(String engineId, boolean pullIfNeeded) {
		Object[] typeAndSubtype = SecurityEngineUtils.getEngineTypeAndSubtype(engineId);
		IEngine.CATALOG_TYPE type = (IEngine.CATALOG_TYPE) typeAndSubtype[0];
		return getEngine(engineId, type, pullIfNeeded);
	}

	/**
	 * Returns an engine of a known type, loading it when it is not loaded yet, with
	 * the getter for that type.
	 *
	 * @param engineId     the engine's id
	 * @param type         the engine's type
	 * @param pullIfNeeded whether to pull the engine's files from cloud storage
	 *                     before loading it, which only happens on a cluster
	 * @return the engine, or null when it cannot be loaded
	 * @throws IllegalArgumentException when the type is null or not a type of
	 *                                  engine, such as a project
	 * @throws ClassCastException       when the engine is of another type
	 */
	public static IEngine getEngine(String engineId, IEngine.CATALOG_TYPE type, boolean pullIfNeeded) {
		if (IEngine.CATALOG_TYPE.DATABASE == type) {
			return getDatabase(engineId, pullIfNeeded);
		} else if (IEngine.CATALOG_TYPE.STORAGE == type) {
			return getStorage(engineId, pullIfNeeded);
		} else if (IEngine.CATALOG_TYPE.MODEL == type) {
			return getModel(engineId, pullIfNeeded);
		} else if (IEngine.CATALOG_TYPE.VECTOR == type) {
			return getVectorDatabase(engineId, pullIfNeeded);
		} else if (IEngine.CATALOG_TYPE.FUNCTION == type) {
			return getFunctionEngine(engineId, pullIfNeeded);
		} else if (IEngine.CATALOG_TYPE.GUARDRAIL == type) {
			return getGuardrailEngine(engineId, pullIfNeeded);
		} else if (IEngine.CATALOG_TYPE.VENV == type) {
			return getVenvEngine(engineId, pullIfNeeded);
		}

		throw new IllegalArgumentException("Unknown engine type with value " + type);
	}

	/**
	 * Returns a database engine, loading it when it is not loaded yet. On a cluster
	 * its files are pulled from cloud storage first.
	 *
	 * @param engineId the engine's id
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a database engine
	 */
	public static IDatabaseEngine getDatabase(String engineId) {
		return getDatabase(engineId, true);
	}

	/**
	 * Returns a database engine, loading it when it is not loaded yet. The engine
	 * comes in the proxy that {@link EngineProxyFactory} makes for it, which checks
	 * the access of the user and runs the engine's pipeline around each call.
	 *
	 * @param engineId     the engine's id
	 * @param pullIfNeeded whether to pull the engine's files from cloud storage
	 *                     before loading it, which only happens on a cluster
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a database engine
	 */
	public static IDatabaseEngine getDatabase(String engineId, boolean pullIfNeeded) {
		IEngine engine = InternalUtility.baseGetEngine(engineId, pullIfNeeded);
		// get the pipeline
		engine = EngineProxyFactory.createGuardedDatabaseEngine((IDatabaseEngine) engine);
		return (IDatabaseEngine) engine;
	}

	/**
	 * Returns a storage engine, loading it when it is not loaded yet. On a cluster
	 * its files are pulled from cloud storage first.
	 *
	 * @param engineId the engine's id
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a storage engine
	 */
	public static IStorageEngine getStorage(String engineId) {
		return getStorage(engineId, true);
	}

	/**
	 * Returns a storage engine, loading it when it is not loaded yet. The engine
	 * comes in the proxy that {@link EngineProxyFactory} makes for it, which checks
	 * the access of the user and runs the engine's pipeline around each call.
	 *
	 * @param engineId     the engine's id
	 * @param pullIfNeeded whether to pull the engine's files from cloud storage
	 *                     before loading it, which only happens on a cluster
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a storage engine
	 */
	public static IStorageEngine getStorage(String engineId, boolean pullIfNeeded) {
		IEngine engine = InternalUtility.baseGetEngine(engineId, pullIfNeeded);
		// get the pipeline
		engine = EngineProxyFactory.createGuardedStorageEngine((IStorageEngine) engine);
		return (IStorageEngine) engine;
	}

	/**
	 * Returns a model engine, loading it when it is not loaded yet. On a cluster
	 * its files are pulled from cloud storage first.
	 *
	 * @param engineId the engine's id
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a model engine
	 */
	public static IModelEngine getModel(String engineId) {
		return getModel(engineId, true);
	}

	/**
	 * Returns a model engine, loading it when it is not loaded yet. The engine
	 * comes in the proxy that {@link EngineProxyFactory} makes for it, which checks
	 * the access of the user and runs the engine's pipeline around each call.
	 *
	 * @param engineId     the engine's id
	 * @param pullIfNeeded whether to pull the engine's files from cloud storage
	 *                     before loading it, which only happens on a cluster
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a model engine
	 */
	public static IModelEngine getModel(String engineId, boolean pullIfNeeded) {
		IEngine engine = InternalUtility.baseGetEngine(engineId, pullIfNeeded);
		// get the pipeline
		engine = EngineProxyFactory.createGuardedModelEngine((IModelEngine) engine);
		return (IModelEngine) engine;
	}

	/**
	 * Returns a vector database engine, loading it when it is not loaded yet. On a
	 * cluster its files are pulled from cloud storage first.
	 *
	 * @param engineId the engine's id
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a vector database engine
	 */
	public static IVectorDatabaseEngine getVectorDatabase(String engineId) {
		return getVectorDatabase(engineId, true);
	}

	/**
	 * Returns a vector database engine, loading it when it is not loaded yet. The
	 * engine comes in the proxy that {@link EngineProxyFactory} makes for it, which
	 * checks the access of the user and runs the engine's pipeline around each
	 * call.
	 *
	 * @param engineId     the engine's id
	 * @param pullIfNeeded whether to pull the engine's files from cloud storage
	 *                     before loading it, which only happens on a cluster
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a vector database engine
	 */
	public static IVectorDatabaseEngine getVectorDatabase(String engineId, boolean pullIfNeeded) {
		IEngine engine = InternalUtility.baseGetEngine(engineId, pullIfNeeded);
		// get the pipeline
		engine = EngineProxyFactory.createGuardedVectorEngine((IVectorDatabaseEngine) engine);
		return (IVectorDatabaseEngine) engine;
	}

	/**
	 * Returns a function engine that runs a reactor, loading it when it is not
	 * loaded yet. On a cluster its files are pulled from cloud storage first.
	 *
	 * @param engineId the engine's id
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a function engine that runs
	 *                            a reactor
	 */
	public static IReactorFunctionEngine getReactorEngine(String engineId) {
		return getReactorEngine(engineId, true);
	}

	/**
	 * Returns a function engine that runs a reactor, loading it when it is not
	 * loaded yet. The engine comes in the proxy that {@link EngineProxyFactory}
	 * makes for it, which checks the access of the user and runs the engine's
	 * pipeline around each call.
	 *
	 * @param engineId     the engine's id
	 * @param pullIfNeeded whether to pull the engine's files from cloud storage
	 *                     before loading it, which only happens on a cluster
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a function engine that runs
	 *                            a reactor
	 */
	public static IReactorFunctionEngine getReactorEngine(String engineId, boolean pullIfNeeded) {
		IEngine engine = InternalUtility.baseGetEngine(engineId, pullIfNeeded);
		// get the pipeline
		engine = EngineProxyFactory.createGuardedFunctionEngine((IReactorFunctionEngine) engine);
		return (IReactorFunctionEngine) engine;
	}

	/**
	 * Returns a function engine, loading it when it is not loaded yet. On a cluster
	 * its files are pulled from cloud storage first.
	 *
	 * @param engineId the engine's id
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a function engine
	 */
	public static IFunctionEngine getFunctionEngine(String engineId) {
		return getFunctionEngine(engineId, true);
	}

	/**
	 * Returns a function engine, loading it when it is not loaded yet. The engine
	 * comes in the proxy that {@link EngineProxyFactory} makes for it, which checks
	 * the access of the user and runs the engine's pipeline around each call.
	 *
	 * @param engineId     the engine's id
	 * @param pullIfNeeded whether to pull the engine's files from cloud storage
	 *                     before loading it, which only happens on a cluster
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a function engine
	 */
	public static IFunctionEngine getFunctionEngine(String engineId, boolean pullIfNeeded) {
		IEngine engine = InternalUtility.baseGetEngine(engineId, pullIfNeeded);
		// get the pipeline
		engine = EngineProxyFactory.createGuardedFunctionEngine((IFunctionEngine) engine);
		return (IFunctionEngine) engine;
	}

	/**
	 * Returns a guardrail engine, loading it when it is not loaded yet. On a
	 * cluster its files are pulled from cloud storage first.
	 *
	 * @param engineId the engine's id
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a guardrail engine
	 */
	public static IGuardrailReactorFunctionEngine getGuardrailEngine(String engineId) {
		return getGuardrailEngine(engineId, true);
	}

	/**
	 * Returns a guardrail engine, loading it when it is not loaded yet. The engine
	 * comes in the proxy that {@link EngineProxyFactory} makes for it, which checks
	 * the access of the user and runs the engine's pipeline around each call.
	 *
	 * @param engineId     the engine's id
	 * @param pullIfNeeded whether to pull the engine's files from cloud storage
	 *                     before loading it, which only happens on a cluster
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a guardrail engine
	 */
	public static IGuardrailReactorFunctionEngine getGuardrailEngine(String engineId, boolean pullIfNeeded) {
		IEngine engine = InternalUtility.baseGetEngine(engineId, pullIfNeeded);
		// get the pipeline
		engine = EngineProxyFactory.createGuardedFunctionEngine((IFunctionEngine) engine);
		return (IGuardrailReactorFunctionEngine) engine;
	}

	/**
	 * Returns a virtual environment engine, loading it when it is not loaded yet.
	 * On a cluster its files are pulled from cloud storage first.
	 *
	 * @param engineId the engine's id
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a virtual environment
	 *                            engine
	 */
	public static IVenvEngine getVenvEngine(String engineId) {
		return getVenvEngine(engineId, true);
	}

	/**
	 * Returns a virtual environment engine, loading it when it is not loaded yet.
	 * The engine comes in the proxy that {@link EngineProxyFactory} makes for it,
	 * which checks the access of the user and runs the engine's pipeline around
	 * each call.
	 *
	 * @param engineId     the engine's id
	 * @param pullIfNeeded whether to pull the engine's files from cloud storage
	 *                     before loading it, which only happens on a cluster
	 * @return the engine, or null when it cannot be loaded
	 * @throws ClassCastException when the engine is not a virtual environment
	 *                            engine
	 */
	public static IVenvEngine getVenvEngine(String engineId, boolean pullIfNeeded) {
		IEngine engine = InternalUtility.baseGetEngine(engineId, pullIfNeeded);
		// get the pipeline
		engine = EngineProxyFactory.createGuardedVenvEngine((IVenvEngine) engine);
		return (IVenvEngine) engine;
	}

	/**
	 * Checks whether an engine is loaded on this server, as
	 * {@link #engineLoaded(String)} does. It does not load the engine.
	 *
	 * @param engineId the engine's id
	 * @return whether it is loaded
	 */
	public static boolean isEngineLoaded(String engineId) {
		return DIHelper.getInstance().getEngineProperty(engineId) != null;
	}

	/**
	 * Writes rows to a text file, with every column written as text. The file is
	 * written as
	 * {@link #writeResultToFile(String, Iterator, Map, String, IStringExportProcessor...)}
	 * describes.
	 *
	 * @param fileLocation the path of the file
	 * @param it           the rows
	 * @param separator    the text between two columns, such as a comma
	 * @return the file
	 */
	public static File writeResultToFile(String fileLocation, Iterator<IHeadersDataRow> it, String separator) {
		return Utility.writeResultToFile(fileLocation, it, null, separator);
	}

	/**
	 * Writes the rows of a task to a text file, with the types of the columns taken
	 * from the task. The file is written as
	 * {@link #writeResultToFile(String, Iterator, Map, String, IStringExportProcessor...)}
	 * describes.
	 *
	 * @param fileLocation the path of the file
	 * @param task         the task
	 * @param seperator    the text between two columns, such as a comma
	 * @return the file
	 */
	public static File writeResultToFile(String fileLocation, ITask task, String seperator) {
		Map<String, SemossDataType> typesMap = TaskUtility.getTypesMapFromTask(task);
		return Utility.writeResultToFile(fileLocation, task, typesMap, seperator);
	}

	/**
	 * Writes rows to a text file in UTF-8, with a line of column names first. A
	 * file that is already there is replaced. A failure to write is logged and not
	 * thrown.
	 * <p>
	 * A value of a text column is written between double quotes. A quote inside the
	 * value is written as it is, so values that can hold one need an export
	 * processor that escapes it. A value of any other type is written without
	 * quotes. A missing value is an empty pair of quotes in a text column and the
	 * word null in any other column. When there are no rows, the column names are
	 * only written if the rows come from an {@link IRawSelectWrapper}.
	 *
	 * @param fileLocation     the path of the file
	 * @param it               the rows
	 * @param typesMap         the type of each column by its name, where a column
	 *                         that is not in it is text, or null when every column
	 *                         is text
	 * @param seperator        the text between two columns, such as a comma
	 * @param exportProcessors changes made in this order to each value of a text
	 *                         column before it is written
	 * @return the file
	 */
	public static File writeResultToFile(String fileLocation, Iterator<IHeadersDataRow> it,
			Map<String, SemossDataType> typesMap, String seperator, IStringExportProcessor... exportProcessors) {
		long start = System.currentTimeMillis();

		// make sure file is empty so we are only inserting the new values
		File f = new File(fileLocation);
		if (f.exists()) {
			classLogger.debug("File currently exists.. deleting file");
			f.delete();
		}
		try {
			f.createNewFile();
		} catch (IOException ioe) {
			classLogger.error("Failed to write result rows to output file: {}", ioe.getMessage(), ioe);
		}

		try (FileOutputStream fos = new FileOutputStream(f);
				OutputStreamWriter osw = new OutputStreamWriter(fos, StandardCharsets.UTF_8);
				BufferedWriter bufferedWriter = new BufferedWriter(osw)) {

			// store some variables and just reset
			// should be faster than creating new ones each time
			int i = 0;
			int size = 0;
			StringBuilder builder = null;
			// create typesArr as an array for faster searching
			String[] headers = null;
			SemossDataType[] typesArr = null;

			// we need to iterate and write the headers during the first time
			if (it.hasNext()) {
				IHeadersDataRow row = it.next();

				// generate the header row
				// and define constants used throughout like size, and types
				i = 0;
				headers = row.getHeaders();
				size = headers.length;
				typesArr = new SemossDataType[size];
				builder = new StringBuilder();
				for (; i < size; i++) {
					builder.append("\"").append(headers[i]).append("\"");
					if ((i + 1) != size) {
						builder.append(seperator);
					}
					if (typesMap == null) {
						typesArr[i] = SemossDataType.STRING;
					} else {
						typesArr[i] = typesMap.get(headers[i]);
						if (typesArr[i] == null) {
							typesArr[i] = SemossDataType.STRING;
						}
					}
				}
				// write the header to the file
				bufferedWriter.write(builder.append("\n").toString());

				// generate the data row
				Object[] dataRow = row.getValues();
				builder = new StringBuilder();
				i = 0;
				for (; i < size; i++) {
					if (typesArr[i] == SemossDataType.STRING) {
						// use empty quotes
						if (dataRow[i] == null) {
							builder.append("\"\"");
						} else {
							String thisStringVal = null;
							if (dataRow[i] instanceof Object[]) {
								thisStringVal = Arrays.toString((Object[]) dataRow[i]);
							} else {
								thisStringVal = dataRow[i] + "";
							}
							if (exportProcessors != null) {
								for (IStringExportProcessor process : exportProcessors) {
									thisStringVal = process.processString(thisStringVal);
								}
							}
							builder.append("\"").append(thisStringVal).append("\"");
						}
					} else {
						// print out null
						if (dataRow[i] == null) {
							builder.append("null");
						} else {
							builder.append(dataRow[i]);
						}
					}
					// add sep between columns
					if ((i + 1) != size) {
						builder.append(seperator);
					}
				}
				// write row to file
				bufferedWriter.write(builder.append("\n").toString());
			} else {
				// we have no rows... can we at least export an empty file with headers?
				if (it instanceof IRawSelectWrapper) {
					i = 0;
					headers = ((IRawSelectWrapper) it).getHeaders();
					size = headers.length;
					builder = new StringBuilder();
					for (; i < size; i++) {
						builder.append("\"").append(headers[i]).append("\"");
						if ((i + 1) != size) {
							builder.append(seperator);
						}
					}
					// write the header to the file
					bufferedWriter.write(builder.append("\n").toString());
				}
			}

			// now loop through all the data
			while (it.hasNext()) {
				IHeadersDataRow row = it.next();
				// generate the data row
				Object[] dataRow = row.getValues();
				builder = new StringBuilder();
				i = 0;
				for (; i < size; i++) {
					if (typesArr[i] == SemossDataType.STRING) {
						// use empty quotes
						if (dataRow[i] == null) {
							builder.append("\"\"");
						} else {
							String thisStringVal = null;
							if (dataRow[i] instanceof Object[]) {
								thisStringVal = Arrays.toString((Object[]) dataRow[i]);
							} else {
								thisStringVal = dataRow[i] + "";
							}
							if (exportProcessors != null) {
								for (IStringExportProcessor process : exportProcessors) {
									thisStringVal = process.processString(thisStringVal);
								}
							}
							builder.append("\"").append(thisStringVal).append("\"");
						}
					} else {
						// print out null
						if (dataRow[i] == null) {
							builder.append("null");
						} else {
							builder.append(dataRow[i]);
						}
					}
					// add sep between columns
					if ((i + 1) != size) {
						builder.append(seperator);
					}
				}
				// write row to file
				bufferedWriter.write(builder.append("\n").toString());
			}

		} catch (IOException ioe) {
			classLogger.error("Failed to write result rows to output file: {}", ioe.getMessage(), ioe);
		}

		long end = System.currentTimeMillis();
		classLogger.info("Time to output file = {} ms. File written to:{}", (end - start),
				Utility.normalizePath(fileLocation));

		return f;
	}

	/**
	 * Writes rows to a JSON file, with every column written as text. The file is
	 * written as
	 * {@link #writeResultToJson(String, Iterator, Map, IStringExportProcessor...)}
	 * describes.
	 *
	 * @param fileLocation the path of the file
	 * @param it           the rows
	 * @return the file
	 */
	public static File writeResultToJson(String fileLocation, Iterator<IHeadersDataRow> it) {
		return writeResultToJson(fileLocation, it, null);
	}

	/**
	 * Writes rows to a JSON file in UTF-8, as a list with one object for each row
	 * that holds its values by column name. A file that is already there is
	 * replaced. A failure to write is logged and not thrown.
	 * <p>
	 * A missing value is an empty string in a text column and a JSON null in any
	 * other column. A double that is not a finite number is a JSON null too.
	 *
	 * @param fileLocation     the path of the file
	 * @param it               the rows
	 * @param typesMap         the type of each column by its name, where a column
	 *                         that is not in it is text, or null when every column
	 *                         is text
	 * @param exportProcessors changes made in this order to each value of a text
	 *                         column before it is written
	 * @return the file
	 */
	public static File writeResultToJson(String fileLocation, Iterator<IHeadersDataRow> it,
			Map<String, SemossDataType> typesMap, IStringExportProcessor... exportProcessors) {
		long start = System.currentTimeMillis();

		// make sure file is empty so we are only inserting the new values
		File f = new File(fileLocation);
		if (f.exists()) {
			classLogger.debug("File currently exists.. deleting file");
			f.delete();
		}
		try {
			f.createNewFile();
		} catch (IOException ioe) {
			classLogger.error("Failed to write result rows to JSON file: {}", ioe.getMessage(), ioe);
		}

		try (FileOutputStream fos = new FileOutputStream(f);
				OutputStreamWriter osw = new OutputStreamWriter(fos, StandardCharsets.UTF_8);
				BufferedWriter bufferedWriter = new BufferedWriter(osw)) {
			bufferedWriter.write("[");
			// store some variables and just reset
			// should be faster than creating new ones each time
			int i = 0;
			int size = 0;
			// create typesArr as an array for faster searching
			String[] headers = null;
			SemossDataType[] typesArr = null;

			// we need to iterate and write the headers during the first time
			if (it.hasNext()) {
				IHeadersDataRow row = it.next();

				// generate the header row
				// and define constants used throughout like size, and types
				i = 0;
				headers = row.getHeaders();
				size = headers.length;
				typesArr = new SemossDataType[size];
				for (; i < size; i++) {
					if (typesMap == null) {
						typesArr[i] = SemossDataType.STRING;
					} else {
						typesArr[i] = typesMap.get(headers[i]);
						if (typesArr[i] == null) {
							typesArr[i] = SemossDataType.STRING;
						}
					}
				}

				// generate the data row
				Object[] dataRow = row.getValues();
				i = 0;
				JSONObject json = new JSONObject();
				for (; i < size; i++) {
					if (typesArr[i] == SemossDataType.STRING) {
						// use empty quotes
						if (dataRow[i] == null) {
							json.put(headers[i], "");
						} else {
							String thisStringVal = null;
							if (dataRow[i] instanceof Object[]) {
								thisStringVal = Arrays.toString((Object[]) dataRow[i]);
							} else {
								thisStringVal = dataRow[i] + "";
							}
							if (exportProcessors != null) {
								for (IStringExportProcessor process : exportProcessors) {
									thisStringVal = process.processString(thisStringVal);
								}
							}
							json.put(headers[i], thisStringVal);
						}
					} else {
						// print out null
						if (dataRow[i] == null || (dataRow[i] instanceof Double && Double.isNaN((double) dataRow[i]))
								|| (dataRow[i] instanceof Double && Double.isInfinite((double) dataRow[i]))) {
							json.put(headers[i], JSONObject.NULL);
						} else {
							json.put(headers[i], dataRow[i]);
						}
					}
				}
				bufferedWriter.write(json.toString());
				bufferedWriter.flush();
			}

			// now loop through all the data
			while (it.hasNext()) {
				IHeadersDataRow row = it.next();
				// generate the data row
				Object[] dataRow = row.getValues();
				i = 0;

				JSONObject json = new JSONObject();
				for (; i < size; i++) {
					if (typesArr[i] == SemossDataType.STRING) {
						// use empty quotes
						if (dataRow[i] == null) {
							json.put(headers[i], "");
						} else {
							String thisStringVal = null;
							if (dataRow[i] instanceof Object[]) {
								thisStringVal = Arrays.toString((Object[]) dataRow[i]);
							} else {
								thisStringVal = dataRow[i] + "";
							}
							if (exportProcessors != null) {
								for (IStringExportProcessor process : exportProcessors) {
									thisStringVal = process.processString(thisStringVal);
								}
							}
							json.put(headers[i], thisStringVal);
						}
					} else {
						// print out null
						if (dataRow[i] == null || (dataRow[i] instanceof Double && Double.isNaN((double) dataRow[i]))
								|| (dataRow[i] instanceof Double && Double.isInfinite((double) dataRow[i]))) {
							json.put(headers[i], JSONObject.NULL);
						} else {
							json.put(headers[i], dataRow[i]);
						}
					}
				}
				// write row to file
				bufferedWriter.write(",");
				bufferedWriter.write(json.toString());
				bufferedWriter.flush();
			}

			// close the array
			bufferedWriter.write("]");
			bufferedWriter.flush();

		} catch (IOException ioe) {
			classLogger.error("Failed to write result rows to JSON file: {}", ioe.getMessage(), ioe);
		}

		long end = System.currentTimeMillis();
		classLogger.info("Time to output file = {} ms. File written to:{}", (end - start),
				Utility.normalizePath(fileLocation));

		return f;
	}

	/**
	 * Collects rows in a JSON list, with one object for each row that holds its
	 * values by column name. A missing value is an empty string in a text column
	 * and the text null in any other column.
	 *
	 * @param it               the rows
	 * @param typesMap         the type of each column by its name, where a column
	 *                         that is not in it is text, or null when every column
	 *                         is text
	 * @param exportProcessors changes made in this order to each value of a text
	 *                         column before it is added
	 * @return the rows
	 * @throws org.json.JSONException when a value that is not in a text column is a
	 *                                number that is not finite
	 */
	public static JSONArray writeResultToJsonObject(Iterator<IHeadersDataRow> it, Map<String, SemossDataType> typesMap,
			IStringExportProcessor... exportProcessors) {
		long start = System.currentTimeMillis();

		JSONArray jsonArray = new JSONArray();
		try {
			// store some variables and just reset
			// should be faster than creating new ones each time
			int i = 0;
			int size = 0;
			// create typesArr as an array for faster searching
			String[] headers = null;
			SemossDataType[] typesArr = null;

			// we need to iterate and write the headers during the first time
			if (it.hasNext()) {
				IHeadersDataRow row = it.next();
				// generate the header row
				// and define constants used throughout like size, and types
				i = 0;
				headers = row.getHeaders();
				size = headers.length;
				typesArr = new SemossDataType[size];
				for (; i < size; i++) {
					if (typesMap == null) {
						typesArr[i] = SemossDataType.STRING;
					} else {
						typesArr[i] = typesMap.get(headers[i]);
						if (typesArr[i] == null) {
							typesArr[i] = SemossDataType.STRING;
						}
					}
				}

				// generate the data row
				Object[] dataRow = row.getValues();
				i = 0;
				JSONObject json = new JSONObject();
				for (; i < size; i++) {
					if (typesArr[i] == SemossDataType.STRING) {
						// use empty quotes
						if (dataRow[i] == null) {
							json.put(headers[i], "");
						} else {
							String thisStringVal = null;
							if (dataRow[i] instanceof Object[]) {
								thisStringVal = Arrays.toString((Object[]) dataRow[i]);
							} else {
								thisStringVal = dataRow[i] + "";
							}
							if (exportProcessors != null) {
								for (IStringExportProcessor process : exportProcessors) {
									thisStringVal = process.processString(thisStringVal);
								}
							}
							json.put(headers[i], thisStringVal);
						}
					} else {
						// print out null
						if (dataRow[i] == null) {
							json.put(headers[i], "null");
						} else {
							json.put(headers[i], dataRow[i]);
						}
					}
				}
				jsonArray.put(json);
			}

			// now loop through all the data
			while (it.hasNext()) {
				IHeadersDataRow row = it.next();
				// generate the data row
				Object[] dataRow = row.getValues();
				i = 0;

				JSONObject json = new JSONObject();
				for (; i < size; i++) {
					if (typesArr[i] == SemossDataType.STRING) {
						// use empty quotes
						if (dataRow[i] == null) {
							json.put(headers[i], "");
						} else {
							String thisStringVal = null;
							if (dataRow[i] instanceof Object[]) {
								thisStringVal = Arrays.toString((Object[]) dataRow[i]);
							} else {
								thisStringVal = dataRow[i] + "";
							}
							if (exportProcessors != null) {
								for (IStringExportProcessor process : exportProcessors) {
									thisStringVal = process.processString(thisStringVal);
								}
							}
							json.put(headers[i], thisStringVal);
						}
					} else {
						// print out null
						if (dataRow[i] == null) {
							json.put(headers[i], "null");
						} else {
							json.put(headers[i], dataRow[i]);
						}
					}
				}
				// write row to file
				jsonArray.put(json);
			}
		} catch (Exception e) {
			throw e;
		}

		long end = System.currentTimeMillis();
		classLogger.info("Time to output file = {} ms.", (end - start));
		return jsonArray;
	}

	/**
	 * Encodes text for use as one part of a URL, such as the value of a query
	 * parameter. Letters, digits and {@code -_.*} stay as they are, and every other
	 * character is written as the {@code %XX} sequences of its UTF-8 bytes, so a
	 * space is {@code %20}.
	 *
	 * @param s the text, or null
	 * @return the encoded text, or null for null
	 */
	public static String encodeURIComponent(String s) {
		if (s == null) {
			return null;
		}
		s = URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20").replace("!", "\\%21").replace("'", "\\%27")
				.replace("(", "\\%28").replace(")", "\\%29").replace("~", "\\%7E");
		return s;
	}

	/**
	 * Decodes URL encoded text, and gives back text that holds no {@code %XX}
	 * sequence as it is, so a plus sign in it stays a plus sign.
	 *
	 * @param s the text, or null
	 * @return the decoded text, or null for null
	 * @throws IllegalArgumentException when the text holds a {@code %XX} sequence
	 *                                  and also a percent sign that does not start
	 *                                  one
	 */
	public static String decodeURIComponent(String s) {
		return decodeURIComponent(s, true);
	}

	/**
	 * Decodes URL encoded text, read as UTF-8. A plus sign in the text that is
	 * decoded becomes a space.
	 *
	 * @param s            the text, or null
	 * @param performCheck whether to give back text that holds no {@code %XX}
	 *                     sequence as it is, so a plus sign in it stays a plus sign
	 * @return the decoded text, or null for null
	 * @throws IllegalArgumentException when the text that is decoded holds a
	 *                                  percent sign that does not start a
	 *                                  {@code %XX} sequence
	 */
	public static String decodeURIComponent(String s, boolean performCheck) {
		if (s == null) {
			return null;
		}
		// Text with no %XX sequence comes back as it is, so a + in it stays a plus
		// sign rather than being read as a space
		if (performCheck) {
			final Pattern PERCENT_ENCODED = Pattern.compile("%[0-9A-Fa-f]{2}");
			if (!PERCENT_ENCODED.matcher(s).find()) {
				return s; // can't be percent-encoded, return as-is
			}
		}

		String newS = s.replace("%20", "+").replace("%21", "!").replace("%27", "'").replace("%28", "(")
				.replace("%29", ")").replace("%7E", "~");
		s = URLDecoder.decode(newS, StandardCharsets.UTF_8);
		return s;
	}

	/**
	 * Decodes text that is entirely URI-encoded and keeps any other text as it is,
	 * so text that only holds a percent sign, such as {@code like '%F23r2%'}, is
	 * never decoded. The text is URI-encoded when it holds a {@code %XX} sequence,
	 * every other character is one {@code encodeURIComponent} leaves as it is
	 * (letters, digits and {@code -_.!~*'()}), and the bytes decode as UTF-8. That
	 * covers what the JavaScript {@code encodeURIComponent} and
	 * {@link #encodeURIComponent(String)} write. Text with a space, a double quote,
	 * a bracket, an equals sign, a colon, a slash or a plus sign is kept as it is.
	 *
	 * @param text the text as sent, or null
	 * @return the decoded text, or the text as sent
	 */
	public static String decodeURIComponentWhenEncoded(String text) {
		if (text == null || text.indexOf('%') < 0) {
			return text;
		}
		ByteArrayOutputStream bytes = new ByteArrayOutputStream(text.length());
		int index = 0;
		while (index < text.length()) {
			char current = text.charAt(index);
			if (current == '%') {
				int high = index + 1 < text.length() ? hexValue(text.charAt(index + 1)) : -1;
				int low = index + 2 < text.length() ? hexValue(text.charAt(index + 2)) : -1;
				if (high < 0 || low < 0) {
					return text;
				}
				bytes.write((high << 4) | low);
				index += 3;
			} else if (isLeftAsIsByUriEncoding(current)) {
				bytes.write(current);
				index++;
			} else {
				return text;
			}
		}
		try {
			return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes.toByteArray())).toString();
		} catch (CharacterCodingException e) {
			return text;
		}
	}

	/**
	 * Gives the value of an ASCII hex digit.
	 *
	 * @param digit the character
	 * @return its value, or -1 when it is not a hex digit
	 */
	private static int hexValue(char digit) {
		if (digit >= '0' && digit <= '9') {
			return digit - '0';
		}
		if (digit >= 'a' && digit <= 'f') {
			return digit - 'a' + 10;
		}
		if (digit >= 'A' && digit <= 'F') {
			return digit - 'A' + 10;
		}
		return -1;
	}

	/**
	 * Checks whether {@code encodeURIComponent} writes a character as it is.
	 *
	 * @param character the character
	 * @return whether it is an ASCII letter or digit or one of {@code -_.!~*'()}
	 */
	private static boolean isLeftAsIsByUriEncoding(char character) {
		return (character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z')
				|| (character >= '0' && character <= '9') || "-_.!~*'()".indexOf(character) >= 0;
	}

	/**
	 * Makes a value safe to write to the log. Line breaks and tabs become
	 * underscores, so a value cannot add a log line of its own, and when the
	 * setting {@link Constants#LOG_ENCODING} is on the value is HTML encoded too.
	 *
	 * @param message the value, or null
	 * @return the safe value, or null for null
	 */
	public static String cleanLogString(String message) {
		if (message == null) {
			return message;
		}
		message = message.replace('\n', '_').replace('\r', '_').replace('\t', '_');

		if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.LOG_ENCODING) + "")) {
			message = ESAPI.encoder().encodeForHTML(message);
		}

		return message;
	}

	/**
	 * Makes a value safe to write to an HTTP response. Line breaks and tabs, also
	 * when written as {@code %0D}, {@code %0A} or {@code %09} in either case,
	 * become underscores, so a value cannot start a line of its own, and the result
	 * is HTML encoded.
	 * <p>
	 * {@code WebUtility.cleanHttpResponse} in Monolith is a copy of this method for
	 * code scanners, so change both together.
	 *
	 * @param message the value, or null
	 * @return the safe value, or null for null
	 */
	public static String cleanHttpResponse(String message) {
		if (message == null) {
			return message;
		}
		String cleaned = message.replace('\n', '_').replace('\r', '_').replace('\t', '_').replaceAll("%0[aAdD9]", "_");
		return Encode.forHtml(cleaned);
	}

	/**
	 * Tidies the text of a path. Backslashes become forward slashes, repeated
	 * slashes become one, and the segments {@code .} and {@code ..} are resolved.
	 * The text is also put in the Unicode form NFKC, which replaces some
	 * characters: a full-width bracket becomes a plain one, so the result can name
	 * another file than the text did.
	 * <p>
	 * It only works on the text, so it is not a check that a path stays inside a
	 * folder. A folder joined with {@code ../secret.txt} becomes a path beside the
	 * folder, an absolute path stays absolute, and symbolic links are not looked
	 * at. Use it for a path the server builds itself. A path or name that a caller
	 * sent goes through one of these:
	 * <ul>
	 * <li>{@link #resolveContainedFile(String, String)} for a file that exists</li>
	 * <li>{@link #resolveWithin(Path, String)} for a path that may not exist
	 * yet</li>
	 * <li>{@link #fileInFolder(String, String)} for a path where a leading slash or
	 * a blank path is the folder itself</li>
	 * <li>{@link #childPath(String, String, String)} for one name, such as an
	 * id</li>
	 * </ul>
	 *
	 * @param stringToNormalize the path, or null
	 * @return the tidied path, with forward slashes, or null for null
	 * @throws IllegalArgumentException when {@code ..} segments climb above the
	 *                                  start of the path, or the path holds a null
	 *                                  character
	 */
	public static String normalizePath(String stringToNormalize) {
		if (stringToNormalize == null) {
			return stringToNormalize;
		}
		// replacing \\ with /
		stringToNormalize = stringToNormalize.replace("\\", "/");
		// ensuring no double //
		while (stringToNormalize.contains("//")) {
			stringToNormalize = stringToNormalize.replace("//", "/");
		}

		// NFKC turns lookalike forms, such as a full-width dot or slash, into the
		// plain characters, so FilenameUtils.normalize resolves every . and ..
		// segment, and gives null for a path that climbs above its root
		String normalizedString = Normalizer.normalize(stringToNormalize, Form.NFKC);
		normalizedString = FilenameUtils.normalize(normalizedString);
		if (normalizedString == null) {
			classLogger.error("Refused a path that climbs above its start: {}", cleanLogString(stringToNormalize));
			throw new IllegalArgumentException("The filepath passed in is invalid");
		}
		normalizedString = normalizedString.replace("\\", "/");

		return normalizedString;
	}

	/**
	 * Checks whether a value, such as an id from a database or a remote API, is the
	 * name of one folder or file: not blank, not {@code .} or {@code ..}, and
	 * without a slash, backslash or null character. The value is checked again in
	 * the Unicode form NFKC, which {@link #normalizePath(String)} applies, since
	 * full-width characters can turn into a slash or a dot there.
	 *
	 * @param value the value, or null
	 * @return whether it is one safe name
	 */
	public static boolean isSafePathSegment(String value) {
		return value != null && isSingleName(value) && isSingleName(Normalizer.normalize(value, Form.NFKC));
	}

	/**
	 * Checks whether a value is one name as it is written, without looking at other
	 * Unicode forms of it.
	 *
	 * @param value the value, not null
	 * @return whether it is not blank, not {@code .} or {@code ..}, and has no
	 *         slash, backslash or null character
	 */
	private static boolean isSingleName(String value) {
		return !value.isBlank() && !".".equals(value) && !"..".equals(value) && value.indexOf('/') < 0
				&& value.indexOf('\\') < 0 && value.indexOf('\0') < 0;
	}

	/**
	 * Gives back a value that {@link #isSafePathSegment(String)} accepts, and logs
	 * and refuses any other.
	 *
	 * @param value the value
	 * @param what  what the value is, for the log and the error, such as engine id
	 * @return the value as it was given
	 * @throws IllegalArgumentException when the value is not one safe name
	 */
	public static String requireSafePathSegment(String value, String what) {
		if (!isSafePathSegment(value)) {
			classLogger.warn("Refused {} that is not a single safe folder name: {}", what, cleanLogString(value));
			throw new IllegalArgumentException("Not a valid " + what);
		}
		return value;
	}

	/**
	 * Builds the path of a file or folder directly in a folder from one name, such
	 * as an id from a database or a remote API. A name that is refused is logged.
	 *
	 * @param folder the folder
	 * @param name   the name
	 * @param what   what the name is, for the log and the error, such as engine id
	 * @return the folder as it was given, followed by the name
	 * @throws IllegalArgumentException when the name is not one safe name, or the
	 *                                  folder is blank
	 */
	public static String childPath(String folder, String name, String what) {
		requireSafePathSegment(name, what);
		Path base = checkedBaseFolder(folder, what);
		Path child = base.resolve(checkedPath(name, what)).normalize();
		if (!child.startsWith(base) || !base.equals(child.getParent())) {
			classLogger.warn("Refused {} that leaves its folder: {}", what, cleanLogString(name));
			throw new IllegalArgumentException("Not a valid " + what);
		}
		// the folder is returned the way the caller wrote it, followed by the checked
		// name
		return folder + File.separator + child.getFileName();
	}

	/**
	 * Builds the path of a file or folder anywhere below a folder, and checks that
	 * it stays inside the folder. The path can name something that does not exist
	 * yet. It has to be the same in the Unicode form NFKC, so
	 * {@link #normalizePath(String)} cannot change which file it names later on;
	 * {@link #resolveWithin(Path, String)} takes names with any characters. A path
	 * that is refused is logged.
	 *
	 * @param folder   the folder everything has to stay in
	 * @param relative the path below it, which can go through other folders
	 * @param what     what the path is, for the log and the error
	 * @return the resolved path
	 * @throws IllegalArgumentException when the folder is blank, or the path is
	 *                                  blank, absolute, changed by NFKC, the folder
	 *                                  itself, or outside the folder, also through
	 *                                  a symbolic link
	 */
	public static String pathWithin(String folder, String relative, String what) {
		if (relative == null || relative.isBlank() || relative.indexOf('\0') >= 0
				|| !relative.equals(Normalizer.normalize(relative, Form.NFKC))) {
			classLogger.warn("Refused {} that is not a plain relative path: {}", what, cleanLogString(relative));
			throw new IllegalArgumentException("Not a valid " + what);
		}
		Path rel = checkedPath(relative.replace('\\', '/'), what);
		Path target = rel.isAbsolute() ? null : containedPath(checkedBaseFolder(folder, what), rel);
		if (target == null) {
			classLogger.warn("Refused {} that leaves its folder: {}", what, cleanLogString(relative));
			throw new IllegalArgumentException("Not a valid " + what);
		}
		return target.toString();
	}

	/**
	 * Joins a relative path to a folder and checks that the result is still inside
	 * that folder. The path can name something that does not exist yet, and its
	 * names can use any characters, as the names a user or a remote service gives
	 * files do.
	 *
	 * @param folder   the folder everything has to stay in
	 * @param relative the path below it
	 * @return the resolved path
	 * @throws IllegalArgumentException when the path is blank, is not a valid path,
	 *                                  is the folder itself or would leave the
	 *                                  folder, also through a symbolic link
	 */
	public static Path resolveWithin(Path folder, String relative) {
		Path target = null;
		if (relative != null && !relative.isBlank()) {
			try {
				target = containedPath(folder, Path.of(relative.replace('\\', '/')));
			} catch (InvalidPathException e) {
				// not a path at all, so it is refused below like one that leaves the folder
				target = null;
			}
		}
		if (target == null) {
			classLogger.warn("Refused a path that is not inside its folder: {}", cleanLogString(relative));
			throw new IllegalArgumentException("Not a path inside the folder: " + relative);
		}
		return target;
	}

	/**
	 * Finds the file or folder a caller names in a folder it may use, such as the
	 * assets of a project. A leading slash is the root of that folder rather than
	 * of the server, and a blank path is the folder itself. The path can name
	 * something that does not exist yet.
	 *
	 * <p>
	 * The path is tidied with {@link #normalizePath(String)} before it is checked,
	 * so tidying the result again cannot change which file it names.
	 * </p>
	 *
	 * @param folder the folder everything has to stay in
	 * @param path   the path the caller sent, or null for the folder itself
	 * @return the file or folder, below the folder as it was given
	 * @throws IllegalArgumentException when the folder is blank, or the path leads
	 *                                  out of the folder, also through a symbolic
	 *                                  link
	 */
	public static File fileInFolder(String folder, String path) {
		checkedBaseFolder(folder, "file");
		String relative = path == null ? "" : normalizePath(path.trim()).replaceFirst("^/+", "");
		if (relative.isEmpty()) {
			return new File(folder);
		}
		resolveWithin(Path.of(folder), relative);
		// below the folder as the caller of this method names it, since a link above
		// the folder would make the real location look like one outside of it
		return new File(folder, relative);
	}

	/**
	 * Checks whether a full path of the server names something below a folder. It
	 * is for a path that is opened just as it is written, such as by a database
	 * driver, so a path that {@link #fileInFolder(String, String)} would tidy into
	 * another one is not accepted.
	 *
	 * @param folder the folder everything has to stay in
	 * @param path   the full path, which can name something that does not exist yet
	 * @return whether the path is below the folder, also after following symbolic
	 *         links. The folder itself, and a path that is not a full one, are not
	 * @throws IllegalArgumentException when the folder is blank
	 */
	public static boolean isFullPathInFolder(String folder, String path) {
		Path base = checkedBaseFolder(folder, "file");
		try {
			Path file = Path.of(path);
			if (!file.isAbsolute() || !file.startsWith(base) || file.equals(base)) {
				return false;
			}
			// a .. in the path, or a character that tidying replaces, gives another path
			Path checked = fileInFolder(folder, base.relativize(file).toString()).toPath();
			return checked.toAbsolutePath().normalize().equals(file);
		} catch (IllegalArgumentException e) {
			classLogger.debug("The path is not one inside the folder", e);
			return false;
		}
	}

	/**
	 * Checks whether an address is one of the web, for a browser on the server that
	 * is about to open it. Such a browser opens any file of the server when the
	 * address is one of a file.
	 *
	 * @param address the full address, or null
	 * @return whether it starts with {@code http://} or {@code https://}
	 */
	public static boolean isWebAddress(String address) {
		String page = address == null ? "" : address.trim().toLowerCase(Locale.ROOT);
		return page.startsWith("http://") || page.startsWith("https://");
	}

	/**
	 * Checks whether something found while going through a folder, such as to zip
	 * or to copy it, is a symbolic link that leads out of the folder. A link that
	 * cannot be resolved counts as one.
	 *
	 * @param folder the folder everything has to stay in
	 * @param found  the file or folder found below it
	 * @return whether it has to be left out
	 */
	public static boolean isLinkOutOfFolder(Path folder, Path found) {
		if (!Files.isSymbolicLink(found)) {
			return false;
		}
		try {
			if (found.toRealPath().startsWith(folder.toRealPath())) {
				return false;
			}
		} catch (IOException e) {
			classLogger.debug("Could not resolve the link {}", cleanLogString(found.toString()), e);
		}
		classLogger.info("Left out a link that leads out of its folder: {}", cleanLogString(found.toString()));
		return true;
	}

	/**
	 * Reduces a file name to its last part with its extension, for a file that is
	 * saved directly in one folder whatever folders its name carries.
	 *
	 * @param fileName the name a caller or a remote service sent
	 * @return the last part of the name, or null when nothing usable is left
	 */
	public static String baseName(String fileName) {
		if (fileName == null) {
			return null;
		}
		String slashed = fileName.replace('\\', '/');
		String name = slashed.substring(slashed.lastIndexOf('/') + 1).trim();
		return name.isEmpty() || name.equals(".") || name.equals("..") ? null : name;
	}

	/**
	 * Joins a relative path to a folder. The folder is taken at its real location,
	 * so a symbolic link above it makes no difference.
	 *
	 * @param folder   the folder everything has to stay in
	 * @param relative the path below it
	 * @return the resolved path, or null when it is the folder itself or leaves the
	 *         folder, also through a symbolic link
	 */
	private static Path containedPath(Path folder, Path relative) {
		// real path of the folder, so a link above it compares as it really is
		Path base = realPathOfExisting(folder.toAbsolutePath().normalize());
		Path target = base.resolve(relative).normalize();
		if (!target.startsWith(base) || target.equals(base) || leavesThroughLink(base, target)) {
			return null;
		}
		return target;
	}

	/**
	 * Makes the folder that a path is joined to absolute. A blank folder is
	 * refused, since it would stand for the working directory of the server.
	 *
	 * @param folder the folder
	 * @param what   what the path below it is, for the error
	 * @return the absolute path of the folder
	 * @throws IllegalArgumentException when the folder is blank
	 */
	private static Path checkedBaseFolder(String folder, String what) {
		if (folder == null || folder.isBlank()) {
			throw new IllegalArgumentException("The folder for the " + what + " must not be blank");
		}
		return Path.of(folder).toAbsolutePath().normalize();
	}

	/**
	 * Reads text as a path. Text with characters the file system does not allow,
	 * such as a colon on Windows, is logged and refused like any other bad value.
	 *
	 * @param value the text
	 * @param what  what the path is, for the log and the error
	 * @return the path
	 * @throws IllegalArgumentException when the text is not a valid path
	 */
	private static Path checkedPath(String value, String what) {
		try {
			return Path.of(value);
		} catch (InvalidPathException e) {
			classLogger.warn("Refused {} that is not a valid path: {}", what, cleanLogString(value));
			throw new IllegalArgumentException("Not a valid " + what, e);
		}
	}

	/**
	 * Resolves the symbolic links in the part of a path that exists, and keeps the
	 * rest as it is, so a folder that is not created yet can still be compared.
	 *
	 * @param path the absolute path
	 * @return the path from the real location of its nearest existing part
	 * @throws IllegalArgumentException when the existing part cannot be resolved
	 */
	private static Path realPathOfExisting(Path path) {
		Path existing = path;
		while (existing != null && !Files.exists(existing)) {
			existing = existing.getParent();
		}
		if (existing == null) {
			return path;
		}
		try {
			return existing.toRealPath().resolve(existing.relativize(path)).normalize();
		} catch (IOException e) {
			throw new IllegalArgumentException("The folder cannot be resolved: " + path.getFileName(), e);
		}
	}

	/**
	 * Checks whether a symbolic link below a folder, or the target itself, leads
	 * outside the folder.
	 *
	 * @param base   the real location of the folder
	 * @param target the path below it, which may not exist yet
	 * @return whether a link leads outside, which a link that cannot be resolved
	 *         counts as
	 */
	private static boolean leavesThroughLink(Path base, Path target) {
		Path existing = target;
		while (existing != null && !Files.exists(existing, LinkOption.NOFOLLOW_LINKS)) {
			existing = existing.getParent();
		}
		if (existing == null) {
			return true;
		}
		if (!existing.startsWith(base)) {
			// nothing below the folder exists yet
			return false;
		}
		try {
			return !existing.toRealPath().startsWith(base);
		} catch (IOException e) {
			// e.g. a link to nothing
			return true;
		}
	}

	/**
	 * Resolves a file inside a folder and returns the real location of the file.
	 * The file path must be relative to the folder. Both the folder and the file
	 * are resolved to their real locations, so neither a {@code ..} segment nor a
	 * symbolic link inside the folder can reach a file outside it.
	 *
	 * @param folderPath   the folder the file must be in
	 * @param relativePath the file, relative to the folder
	 * @return the real location of the file
	 * @throws IOException              when the folder or the file cannot be found
	 * @throws IllegalArgumentException when either path is blank, or the file path
	 *                                  is absolute, leads outside the folder or
	 *                                  names something other than a regular file
	 */
	public static Path resolveContainedFile(String folderPath, String relativePath) throws IOException {
		if (folderPath == null || folderPath.isBlank()) {
			throw new IllegalArgumentException("The folder must not be blank");
		}
		if (relativePath == null || relativePath.isBlank()) {
			throw new IllegalArgumentException("The file path must not be blank");
		}

		Path reference = Path.of(relativePath);
		if (reference.isAbsolute()) {
			throw new IllegalArgumentException("The file path " + relativePath + " must be relative to its folder");
		}

		Path root = Path.of(folderPath).toAbsolutePath().normalize().toRealPath();
		Path candidate = root.resolve(reference).normalize();
		if (!candidate.startsWith(root)) {
			throw new IllegalArgumentException("The file path " + relativePath + " is outside its folder");
		}

		Path file = candidate.toRealPath();
		if (!file.startsWith(root)) {
			throw new IllegalArgumentException("The file path " + relativePath + " links outside its folder");
		}
		if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
			throw new IllegalArgumentException("The file path " + relativePath + " is not a file");
		}
		return file;
	}

	/**
	 * Trims each path of a list and tidies it with {@link #normalizePath(String)},
	 * which does not check that a path stays inside a folder.
	 *
	 * @param filePaths the paths
	 * @return the tidied paths, in the same order
	 * @throws NullPointerException     when the list or a path in it is null
	 * @throws IllegalArgumentException when a path is empty or
	 *                                  {@link #normalizePath(String)} refuses it
	 */
	public static List<String> normalizeFilePaths(List<String> filePaths) {
		if (filePaths == null) {
			throw new NullPointerException("File paths cannot be null");
		}

		List<String> normalizedPaths = new ArrayList<>(filePaths.size());
		for (String rawFilePath : filePaths) {
			if (rawFilePath == null) {
				throw new NullPointerException("File path cannot be null");
			}

			String normalizedPath = normalizePath(rawFilePath.trim());
			if (normalizedPath == null || normalizedPath.isEmpty()) {
				throw new IllegalArgumentException("Must provide a valid filePath");
			}
			normalizedPaths.add(normalizedPath);
		}
		return normalizedPaths;
	}

	/**
	 * Loads a properties file, such as an smss file, with the spaces around each
	 * value left out. The file can be UTF-8 or ISO-8859-1, see
	 * {@link PropertiesTextParser#decode(byte[])}. A file that cannot be read is
	 * logged and not thrown.
	 *
	 * @param filePath the path of the file, or null
	 * @return the properties, empty for null or a file that cannot be read
	 * @throws IllegalArgumentException when {@link #normalizePath} refuses the
	 *                                  path, or a value holds a unicode escape that
	 *                                  is not complete
	 */
	public static Properties loadProperties(String filePath) {
		Properties retProp = new Properties();
		if (filePath != null) {
			try (FileInputStream fis = new FileInputStream(Utility.normalizePath(filePath))) {
				retProp.load(new StringReader(PropertiesTextParser.decode(fis.readAllBytes())));
			} catch (IOException ioe) {
				classLogger.error("Failed to load properties file: {}", ioe.getMessage(), ioe);
			}
		}
		// Properties.load keeps the spaces after a value, so every value is trimmed
		for (String name : retProp.stringPropertyNames()) {
			String value = retProp.getProperty(name);
			if (value != null) {
				retProp.setProperty(name, value.trim());
			}
		}
		return retProp;
	}

	/**
	 * Loads a properties file, such as an smss file, with the spaces around each
	 * value left out. The file can be UTF-8 or ISO-8859-1, see
	 * {@link PropertiesTextParser#decode(byte[])}. A file that cannot be read is
	 * logged and not thrown.
	 *
	 * @param file the file, or null
	 * @return the properties, empty for null or a file that cannot be read
	 * @throws IllegalArgumentException when a value holds a unicode escape that is
	 *                                  not complete
	 */
	public static Properties loadProperties(File file) {
		Properties retProp = new Properties();
		if (file != null) {
			try (FileInputStream fis = new FileInputStream(file)) {
				retProp.load(new StringReader(PropertiesTextParser.decode(fis.readAllBytes())));
			} catch (IOException ioe) {
				classLogger.error("Failed to load properties file: {}", ioe.getMessage(), ioe);
			}
		}
		// Properties.load keeps the spaces after a value, so every value is trimmed
		for (String name : retProp.stringPropertyNames()) {
			String value = retProp.getProperty(name);
			if (value != null) {
				retProp.setProperty(name, value.trim());
			}
		}
		return retProp;
	}

	/**
	 * Loads properties from text that is written like a properties file. Spaces at
	 * the end of a value are part of the value.
	 *
	 * @param propertiesAsString the text, not null
	 * @return the properties
	 */
	public static Properties loadPropertiesString(String propertiesAsString) {
		Properties retProp = new Properties();
		try (StringReader is = new StringReader(propertiesAsString)) {
			try {
				retProp.load(is);
			} catch (IOException e) {
				classLogger.error("Failed to load properties from string input: {}", e.getMessage(), e);
			}
		}
		return retProp;
	}

	/**
	 * Reads whether only admins can give users access to an insight, from the
	 * setting {@link Constants#ADMIN_ONLY_INSIGHT_ADD_ACCESS}.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean getApplicationAdminOnlyInsightAddAccess() {
		String boolString = Utility.getDIHelperProperty(Constants.ADMIN_ONLY_INSIGHT_ADD_ACCESS);
		if (boolString == null) {
			// default false
			return false;
		}

		return Boolean.parseBoolean(boolString);
	}

	/**
	 * Reads whether only admins can share an insight, from the setting
	 * {@link Constants#ADMIN_ONLY_INSIGHT_SHARE}.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean getApplicationAdminOnlyInsightShare() {
		String boolString = Utility.getDIHelperProperty(Constants.ADMIN_ONLY_INSIGHT_SHARE);
		if (boolString == null) {
			// default false
			return false;
		}

		return Boolean.parseBoolean(boolString);
	}

	/**
	 * Reads whether only admins can make an insight public, from the setting
	 * {@link Constants#ADMIN_ONLY_INSIGHT_SET_PUBLIC}.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean getApplicationAdminOnlyInsightSetPublic() {
		String boolString = Utility.getDIHelperProperty(Constants.ADMIN_ONLY_INSIGHT_SET_PUBLIC);
		if (boolString == null) {
			// default false
			return false;
		}

		return Boolean.parseBoolean(boolString);
	}

	/**
	 * Reads the ids of the widgets to filter on for the landing page of the
	 * pipeline, from the comma separated setting
	 * {@link Constants#PIPELINE_LANDING_FILTER}.
	 *
	 * @return the ids, or null when the setting is blank
	 */
	@Deprecated
	public static String[] getApplicationPipelineLandingFilter() {
		String filterList = Utility.getDIHelperProperty(Constants.PIPELINE_LANDING_FILTER);
		if (filterList == null || (filterList = filterList.trim()).isEmpty()) {
			// default null
			return null;
		}

		return filterList.split(",");
	}

	/**
	 * Reads the ids of the widgets to filter on for the sources of the pipeline,
	 * from the comma separated setting {@link Constants#PIPELINE_SOURCE_FILTER}.
	 *
	 * @return the ids, or null when the setting is blank
	 */
	@Deprecated
	public static String[] getApplicationPipelineSourceFilter() {
		String filterList = Utility.getDIHelperProperty(Constants.PIPELINE_SOURCE_FILTER);
		if (filterList == null || (filterList = filterList.trim()).isEmpty()) {
			// default null
			return null;
		}

		return filterList.split(",");
	}

	/**
	 * Reads the ids of the widgets to filter on for the share and export tab, from
	 * the comma separated setting {@link Constants#WIDGET_TAB_SHARE_EXPORT_LIST}.
	 *
	 * @return the ids, or null when the setting is blank
	 */
	@Deprecated
	public static String[] getApplicationWidgetTabShareExportList() {
		String filterList = Utility.getDIHelperProperty(Constants.WIDGET_TAB_SHARE_EXPORT_LIST);
		if (filterList == null || (filterList = filterList.trim()).isEmpty()) {
			// default null
			return null;
		}

		return filterList.split(",");
	}

	/**
	 * Reads whether a new insight is cached by default, from the setting
	 * {@link Constants#DEFAULT_INSIGHT_CACHEABLE}.
	 *
	 * @return the setting, or true when it is not set
	 */
	public static boolean getApplicationCacheInsight() {
		String cacheSetting = Utility.getDIHelperProperty(Constants.DEFAULT_INSIGHT_CACHEABLE);
		if (cacheSetting == null) {
			// default cache is true
			return true;
		}

		return Boolean.parseBoolean(cacheSetting);
	}

	/**
	 * Reads how many minutes the cache of a new insight is kept by default, from
	 * the setting {@link Constants#DEFAULT_INSIGHT_CACHE_MINUTES}.
	 *
	 * @return the minutes, or -1 for no limit when the setting is not set
	 * @throws NumberFormatException when the setting is not a whole number
	 */
	public static int getApplicationCacheInsightMinutes() {
		String cacheSetting = Utility.getDIHelperProperty(Constants.DEFAULT_INSIGHT_CACHE_MINUTES);
		if (cacheSetting == null) {
			// default is no limit
			return -1;
		}

		return Integer.parseInt(cacheSetting);
	}

	/**
	 * Reads the schedule on which the cache of a new insight is refreshed by
	 * default, from the setting {@link Constants#DEFAULT_INSIGHT_CACHE_CRON}. A
	 * value that is not a cron expression is logged and not used.
	 *
	 * @return the cron expression, or null for no schedule
	 */
	public static String getApplicationCacheCron() {
		String cacheSetting = Utility.getDIHelperProperty(Constants.DEFAULT_INSIGHT_CACHE_CRON);
		if (cacheSetting == null) {
			// default is false
			return null;
		}

		cacheSetting = cacheSetting.trim();

		if (!CronExpression.isValidExpression(cacheSetting)) {
			classLogger.error("Application DEFAULT_INSIGHT_CACHE_CRON value '{}' is not a valid cron expression",
					cacheSetting);
			return null;
		}

		return cacheSetting;
	}

	/**
	 * Reads whether the cache of a new insight is encrypted by default, from the
	 * setting {@link Constants#DEFAULT_INSIGHT_CACHE_ENCRYPT}.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean getApplicationCacheEncrypt() {
		String cacheSetting = Utility.getDIHelperProperty(Constants.DEFAULT_INSIGHT_CACHE_ENCRYPT);
		if (cacheSetting == null) {
			// default is false
			return false;
		}

		return Boolean.parseBoolean(cacheSetting);
	}

	/**
	 * Reads whether secrets are kept in a secrets store, such as HashiCorp Vault,
	 * from the setting {@link Constants#SECRET_STORE_ENABLED}.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean isSecretsStoreEnabled() {
		String hashiCorpEnabled = Utility.getDIHelperProperty(Constants.SECRET_STORE_ENABLED);
		if (hashiCorpEnabled == null) {
			// default configuration is false
			return false;
		}

		return Boolean.parseBoolean(hashiCorpEnabled);
	}

	/**
	 * Reads whether files are scanned for viruses, from the setting
	 * {@link Constants#VIRUS_SCANNING_ENABLED}.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean isVirusScanningEnabled() {
		String virusScanning = Utility.getDIHelperProperty(Constants.VIRUS_SCANNING_ENABLED);
		if (virusScanning == null) {
			// default configuration is false
			return false;
		}

		return Boolean.parseBoolean(virusScanning);
	}

	/**
	 * Reads whether files are not scanned for viruses, the opposite of
	 * {@link #isVirusScanningEnabled()}.
	 *
	 * @return whether virus scanning is off
	 */
	public static boolean isVirusScanningDisabled() {
		return !isVirusScanningEnabled();
	}

	/**
	 * Reads whether user tracking is on, from the setting
	 * {@link Constants#USER_TRACKING_ENABLED}.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean isUserTrackingEnabled() {
		String userTracking = Utility.getDIHelperProperty(Constants.USER_TRACKING_ENABLED);
		if (userTracking == null) {
			// default configuration is false
			return false;
		}

		return Boolean.parseBoolean(userTracking);
	}

	/**
	 * Reads whether the model inference logs database is on, from the setting
	 * {@link Constants#MODEL_INFERENCE_LOGS_ENABLED}.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean isModelInferenceLogsEnabled() {
		String modelInferenceLogs = Utility.getDIHelperProperty(Constants.MODEL_INFERENCE_LOGS_ENABLED);
		if (modelInferenceLogs == null) {
			// default configuration is false
			return false;
		}

		return Boolean.parseBoolean(modelInferenceLogs);
	}

	/**
	 * Reads whether the prompt database is on, from the setting
	 * {@link Constants#PROMPT_DB_ENABLED}.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean isPromptDatabaseEnabled() {
		String promptDB = Utility.getDIHelperProperty(Constants.PROMPT_DB_ENABLED);
		if (promptDB == null) {
			// default configuration is false
			return false;
		}

		return Boolean.parseBoolean(promptDB);
	}

	/**
	 * Reads whether the audit logs database is on, from the setting
	 * {@link Constants#AUDIT_LOGS_DATABASE_ENABLED}.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean isAuditLogsDatabaseEnabled() {
		String auditLogsDb = Utility.getDIHelperProperty(Constants.AUDIT_LOGS_DATABASE_ENABLED);
		if (auditLogsDb == null) {
			// default configuration is false
			return false;
		}

		return Boolean.parseBoolean(auditLogsDb);
	}

	/**
	 * Reads whether the scheduler is switched off on this server, from the setting
	 * {@link Constants#SCHEDULER_FORCE_DISABLE}. The scheduler database is not
	 * loaded then.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean schedulerForceDisable() {
		String schedulerForceDisable = Utility.getDIHelperProperty(Constants.SCHEDULER_FORCE_DISABLE);
		if (schedulerForceDisable == null) {
			// default configuration is false
			return false;
		}

		return Boolean.parseBoolean(schedulerForceDisable);
	}

	/**
	 * Reads whether user tracking is off, the opposite of
	 * {@link #isUserTrackingEnabled()}.
	 *
	 * @return whether user tracking is off
	 */
	public static boolean isUserTrackingDisabled() {
		return !isUserTrackingEnabled();
	}

	/**
	 * Reads how users are tracked, such as GEOIP2, from the setting
	 * {@link Constants#USER_TRACKING_METHOD}.
	 *
	 * @return the method, or null when it is not set
	 */
	public static String getUserTrackingMethod() {
		return Utility.getDIHelperProperty(Constants.USER_TRACKING_METHOD);
	}

	/**
	 * Reads which terminal is used on Windows, cmd or powershell, from the setting
	 * {@link Constants#TERMINAL_MODE}. Any other value is logged as a warning and
	 * not used.
	 *
	 * @return cmd or powershell, in lower case, or cmd when the setting is blank or
	 *         not one of them
	 */
	public static String getDefaultTerminalMode() {
		String terminalMode = ValueUtils.defaultIfBlank(Utility.getDIHelperProperty(Constants.TERMINAL_MODE), "cmd")
				.trim().toLowerCase(Locale.ROOT);
		if (!terminalMode.equals("cmd") && !terminalMode.equals("powershell")) {
			classLogger.warn("Invalid terminal mode = '{}'. Must be 'cmd' or 'powershell'. Using 'cmd'", terminalMode);
			return "cmd";
		}
		return terminalMode;
	}

	/**
	 * Reads whether the welcome dialog is shown when the application opens, from
	 * the setting {@link Constants#SHOW_WELCOME_BANNER}.
	 *
	 * @return the setting, or true when it is not set
	 */
	public static boolean getWelcomeBannerOption() {
		String welcomeDialog = Utility.getDIHelperProperty(Constants.SHOW_WELCOME_BANNER);
		if (welcomeDialog == null) {
			// default option is true
			return true;
		}

		return Boolean.parseBoolean(welcomeDialog);
	}

	/**
	 * Reads the time zone of the application, from the setting
	 * {@link Constants#DEFAULT_TIME_ZONE}, with US Eastern time as the default.
	 *
	 * @return the id of the zone, or America/New_York when the setting is blank
	 * @deprecated use {@link #getApplicationZoneId()}, whose default is the zone of
	 *             the server
	 */
	@Deprecated
	public static String getApplicationTimeZoneId() {
		String timeZone = Utility.getDIHelperProperty(Constants.DEFAULT_TIME_ZONE);
		if (timeZone == null || (timeZone = timeZone.trim()).isEmpty()) {
			// default to ET
			return "America/New_York";
		}

		return timeZone.trim();
	}

	/**
	 * Reads the time zone of the application, from the setting
	 * {@link Constants#DEFAULT_TIME_ZONE}, with the zone of the server as the
	 * default.
	 *
	 * @return the id of the zone
	 */
	public static String getApplicationZoneId() {
		String timeZone = Utility.getDIHelperProperty(Constants.DEFAULT_TIME_ZONE);
		if (timeZone == null || (timeZone = timeZone.trim()).isEmpty()) {
			// default to system location
			return ZoneId.systemDefault().getId();
		}

		return timeZone.trim();
	}

	/**
	 * Gives the time zone of the application, which {@link #getApplicationZoneId()}
	 * reads, as a {@link ZoneId}.
	 *
	 * @return the zone
	 * @throws java.time.DateTimeException when the setting is not the id of a zone
	 */
	public static ZoneId getApplicationZoneIdObj() {
		return ZoneId.of(getApplicationZoneId());

	}

	/**
	 * Reads whether only admins can create an API user, from the setting
	 * {@link Constants#ADMIN_ONLY_CREATE_API_USER}.
	 *
	 * @return the setting, or true when it is blank
	 */
	public static Boolean getApplicationAdminOnlyCreateAPIUser() {
		String boolString = Utility.getDIHelperProperty(Constants.ADMIN_ONLY_CREATE_API_USER);
		if (boolString == null || (boolString = boolString.trim()).isEmpty()) {
			// default to true
			return true;
		}

		return Boolean.parseBoolean(boolString);
	}

	/**
	 * Reads the SameSite value of the cookies the server sets, from the setting
	 * {@link Constants#SAMESITE_COOKIE}. A value other than strict, lax or none is
	 * logged as a warning and not used.
	 *
	 * @return strict, lax or none as the setting writes it, or none when it is
	 *         blank or not one of them
	 */
	public static String getSameSiteCookieValue() {
		String sameSiteString = Utility.getDIHelperProperty(Constants.SAMESITE_COOKIE);
		if (sameSiteString == null || (sameSiteString = sameSiteString.trim()).isEmpty()) {
			return "none";
		}

		if (!sameSiteString.equalsIgnoreCase("strict") && !sameSiteString.equalsIgnoreCase("lax")
				&& !sameSiteString.equalsIgnoreCase("none")) {
			classLogger.warn("Invalid samesite cookie option = '{}'. Must be 'strict', 'lax', or 'none'",
					sameSiteString);
			classLogger.warn("Default to samesite cookie option 'none'");
			return "none";
		}

		return sameSiteString;
	}

	/**
	 * Gives the scheme, host and port that users reach the server at, taken from
	 * the redirect address in social.properties.
	 *
	 * @return the URL without a path, such as https://example.com:8443, or null
	 *         when the redirect address is malformed
	 * @throws IllegalArgumentException when the redirect address has no scheme,
	 *                                  such as example.com/Monolith
	 * @throws NullPointerException     when there is no redirect address
	 */
	public static String getApplicationBaseUrl() {
		// derived from the social.properties redirect value
		try {
			String redirectUrlStr = SocialPropertiesUtil.getInstance().getProperty("redirect");
			URL redirectUrl = new URI(redirectUrlStr).toURL();
			String protocol = redirectUrl.getProtocol();
			int port = redirectUrl.getPort();
			String host = redirectUrl.getHost();
			// getPort gives -1 when the redirect url names no port, which leaves the
			// scheme's default port
			if (port > 0) {
				return protocol + "://" + host + ":" + port;
			} else {
				return protocol + "://" + host;
			}
		} catch (URISyntaxException | MalformedURLException e) {
			classLogger.error("Failed to resolve application base URL: {}", e.getMessage(), e);
		}
		return null;
	}

	/**
	 * Gives the context path the web application runs under, such as Monolith.
	 *
	 * @return the path without a slash at its start and end, or null when it is not
	 *         known
	 */
	public static String getApplicationContextPath() {
		String contextPath = (String) DIHelper.getInstance().getLocalProp(Constants.CONTEXT_PATH_KEY);
		if (contextPath == null || (contextPath = contextPath.trim()).isEmpty()) {
			return null;
		}

		if (contextPath.startsWith("/")) {
			contextPath = contextPath.substring(1);
		}
		if (contextPath.endsWith("/")) {
			contextPath = contextPath.substring(0, contextPath.length() - 1);
		}
		return contextPath;
	}

	/**
	 * Reads the route in front of the context path, for a server that is reached
	 * through one. It comes from the setting {@link Constants#MONOLITH_ROUTE} or,
	 * when that is not set, from the environment variable of the same name.
	 *
	 * @return the route without a slash at its start and end, or null when there is
	 *         none
	 */
	public static String getApplicationOptionalRoutePath() {
		String route = Utility.getDIHelperProperty(Constants.MONOLITH_ROUTE);
		// Without an RDF_Map value, the route comes from the environment variable of
		// the same name
		if (route == null) {
			Map<String, String> envMap = System.getenv();
			if (envMap.containsKey(Constants.MONOLITH_ROUTE)) {
				route = envMap.get(Constants.MONOLITH_ROUTE);
			}
		}
		if (route == null || (route = route.trim()).isEmpty()) {
			return null;
		}

		if (route.startsWith("/")) {
			route = route.substring(1);
		}
		if (route.endsWith("/")) {
			route = route.substring(0, route.length() - 1);
		}
		return route;
	}

	/**
	 * Gives the URL that users reach the web application at:
	 * {@link #getApplicationBaseUrl()}, the route of
	 * {@link #getApplicationOptionalRoutePath()} when there is one, and
	 * {@link #getApplicationContextPath()}.
	 *
	 * @return the URL, without a slash at its end
	 */
	public static String getApplicationUrl() {
		// derived from the social.properties redirect value
		String baseUrl = getApplicationBaseUrl();
		String optionalRoute = getApplicationOptionalRoutePath();
		String contextPath = getApplicationContextPath();
		String url = baseUrl;
		if (optionalRoute != null && !(optionalRoute = optionalRoute.trim()).isEmpty()) {
			url = url + "/" + optionalRoute;
		}
		url = url + "/" + contextPath;
		return url;
	}

	/**
	 * Gives the path of the web application on its server: the route of
	 * {@link #getApplicationOptionalRoutePath()} when there is one, and
	 * {@link #getApplicationContextPath()}.
	 *
	 * @return the path, with a slash at its start and none at its end
	 */
	public static String getApplicationRouteAndContextPath() {
		String optionalRoute = getApplicationOptionalRoutePath();
		String contextPath = getApplicationContextPath();
		String routeAndContext = "/" + contextPath;
		if (optionalRoute != null && !(optionalRoute = optionalRoute.trim()).isEmpty()) {
			routeAndContext = "/" + optionalRoute + routeAndContext;
		}
		return routeAndContext;
	}

	/**
	 * Reads the name of the web application that serves the user interface, from
	 * the setting {@link Constants#FE_WEB_APP_NAME}.
	 *
	 * @return the name, or SemossWeb when the setting is blank
	 */
	public static String getFEWebAppName() {
		String feWebAppName = "SemossWeb";
		if (Utility.getDIHelperProperty(Constants.FE_WEB_APP_NAME) != null) {
			String candidate = Utility.getDIHelperProperty(Constants.FE_WEB_APP_NAME);
			if (candidate != null && !(candidate = candidate.trim()).isEmpty()) {
				feWebAppName = candidate;
			}
		}
		return feWebAppName;
	}

	/**
	 * Reads the name of the folder that published projects are served from, from
	 * the setting {@link Settings#PUBLIC_HOME}.
	 *
	 * @return the folder without a slash at its start and end, or public_home when
	 *         the setting is not set
	 */
	public static String getPublicHomeFolder() {
		String publicHomeFolder = "public_home";
		if (Utility.getDIHelperProperty(Settings.PUBLIC_HOME) != null) {
			publicHomeFolder = Utility.getDIHelperProperty(Settings.PUBLIC_HOME);
		}
		// assume public home is clean for lower paths
		if (publicHomeFolder.startsWith("/")) {
			publicHomeFolder = publicHomeFolder.substring(1);
		}
		if (publicHomeFolder.endsWith("/")) {
			publicHomeFolder = publicHomeFolder.substring(0, publicHomeFolder.length() - 1);
		}
		return publicHomeFolder;
	}

	/**
	 * Checks whether a value counts as missing, which is null or a Double that is
	 * not a number.
	 *
	 * @param obj the value
	 * @return whether it is missing
	 */
	public static boolean isNullValue(Object obj) {
		return (Objects.isNull(obj) || (obj instanceof Double && Double.isNaN((Double) obj)));
	}

	/**
	 * Gives the current date and time in UTC.
	 *
	 * @return the current date and time
	 */
	public static ZonedDateTime getCurrentZonedDateTimeUTC() {
		ZonedDateTime zdt = ZonedDateTime.now();
		return convertZonedDateTimeToUTC(zdt);
	}

	/**
	 * Converts a date and time to UTC. It stays the same moment.
	 *
	 * @param zdt the date and time, in any zone
	 * @return the same moment in UTC
	 */
	public static ZonedDateTime convertZonedDateTimeToUTC(ZonedDateTime zdt) {
		ZonedDateTime gmt = zdt.withZoneSameInstant(ZoneId.of("UTC"));
		return gmt;
	}

	/**
	 * Gives the current date and time in UTC as a SQL timestamp, for storing in a
	 * database.
	 *
	 * @return a timestamp that reads as the current UTC date and time
	 */
	public static java.sql.Timestamp getCurrentSqlTimestampUTC() {
		return java.sql.Timestamp.valueOf(getCurrentZonedDateTimeUTC().toLocalDateTime());
	}

	/**
	 * Converts a date and time to UTC and gives it as a SQL timestamp, for storing
	 * in a database.
	 *
	 * @param zdt the date and time, in any zone
	 * @return a timestamp that reads as the UTC date and time of the same moment
	 */
	public static java.sql.Timestamp getSqlTimestampUTC(ZonedDateTime zdt) {
		ZonedDateTime gmt = zdt.withZoneSameInstant(ZoneId.of("UTC"));
		return java.sql.Timestamp.valueOf(gmt.toLocalDateTime());
	}

	/**
	 * Gives a date and time that is already in UTC as a SQL timestamp, for storing
	 * in a database. Nothing is converted, since a {@link LocalDateTime} has no
	 * zone.
	 *
	 * @param ldt the date and time, in UTC
	 * @return a timestamp that reads as the same date and time
	 */
	public static java.sql.Timestamp getSqlTimestampUTC(LocalDateTime ldt) {
		ZonedDateTime gmt = ldt.atZone(ZoneId.of("UTC"));
		return java.sql.Timestamp.valueOf(gmt.toLocalDateTime());
	}

	/**
	 * Gives the date and time of a {@link SemossDate}, taken as UTC, as a SQL
	 * timestamp, for storing in a database. The zone of the date is not looked at,
	 * so nothing is converted.
	 *
	 * @param semossdate the date
	 * @return a timestamp that reads as the same date and time
	 */
	public static java.sql.Timestamp getSqlTimestampUTC(SemossDate semossdate) {
		ZonedDateTime gmt = semossdate.getLocalDateTime().atZone(ZoneId.of("UTC"));
		return java.sql.Timestamp.valueOf(gmt.toLocalDateTime());
	}

	/**
	 * A timestamp that holds UTC time, as {@link #getCurrentSqlTimestampUTC()}
	 * gives, as ISO text, such as 2026-10-29T18:30:00Z.
	 *
	 * @param timestamp the UTC timestamp
	 * @return the ISO text, ending in Z
	 */
	public static String getSqlTimestampToString(Timestamp timestamp) {
		return timestamp.toLocalDateTime().toInstant(ZoneOffset.UTC).toString();
	}

	/**
	 * Converts a date and time in the server's time zone, such as
	 * {@code LocalDateTime.now()}, to UTC.
	 *
	 * @param ldt the date and time, in the server's time zone
	 * @return the same moment as a date and time in UTC
	 */
	public static LocalDateTime getLocalDateTimeUTC(LocalDateTime ldt) {
		return convertZonedDateTimeToUTC(ldt.atZone(ZoneId.systemDefault())).toLocalDateTime();
	}

	/**
	 * Gives the current date and time in the user's time zone.
	 *
	 * @param user the user, or null
	 * @return the current date and time, in UTC when there is no user or the user's
	 *         zone is not known
	 */
	public static ZonedDateTime getCurrentZonedDateTimeForUser(User user) {
		ZoneId zoneId = ZoneId.of("UTC");
		if (user != null) {
			ZoneId userZoneId = user.getZoneId();
			if (userZoneId != null) {
				zoneId = userZoneId;
			}
		}

		return ZonedDateTime.now(zoneId);
	}

	/**
	 * Checks whether a name can be given to something users create, such as an
	 * engine. It has to start with a letter, and can hold letters, digits, spaces,
	 * underscores and dashes.
	 *
	 * @param name the name, not null
	 * @return whether the name is allowed
	 */
	public static Boolean validateName(String name) {
		String regex = "^[a-zA-Z][a-zA-Z0-9 _-]*$";
		return name.matches(regex);
	}

	/**
	 * Turns text, such as a display name, into a name {@link #validateName(String)}
	 * accepts: each run of characters a name cannot hold becomes one space, and
	 * anything before the first letter is left out.
	 *
	 * @param text the text, or null
	 * @return the name, or an empty string when the text has no letter
	 */
	public static String toValidName(String text) {
		if (text == null) {
			return "";
		}
		return text.replaceAll("[^a-zA-Z0-9_-]+", " ").replaceFirst("^[^a-zA-Z]+", "").trim();
	}

	/**
	 * Builds the name a clone gets when none is given for it, for an engine or a
	 * skill: the source's name made valid with {@link #toValidName(String)},
	 * followed by {@link Constants#CLONE_NAME_SUFFIX}. The result always passes
	 * {@link #validateName(String)}.
	 *
	 * @param sourceName the name of what is cloned, or null
	 * @return the clone's default name, such as "Sales 2024 Copy"
	 */
	public static String defaultCloneName(String sourceName) {
		return (toValidName(sourceName) + " " + Constants.CLONE_NAME_SUFFIX).trim();
	}

	/**
	 * Writes a file size the way people read it, with at most one decimal and a
	 * unit from B to EB, such as 1.5 KB for 1536.
	 *
	 * @param size the size in bytes
	 * @return the size with its unit, or 0 B for a size of zero or less
	 */
	public static String getReadableFileSize(long size) {
		if (size <= 0) {
			return "0 B";
		}
		final String[] units = new String[] { "B", "KB", "MB", "GB", "TB", "PB", "EB" };
		// Each unit is 1024, or 2 to the power of 10, times the one before it, so the
		// position of the size's highest bit picks the unit
		int unit = (Long.SIZE - 1 - Long.numberOfLeadingZeros(size)) / 10;
		return new DecimalFormat("#,##0.#").format(size / Math.pow(1024, unit)) + " " + units[unit];
	}

	/**
	 * Reads whether only admins see the menu on the left, from the setting
	 * {@link Constants#ADMIN_ONLY_VIEW_MENU_BAR}.
	 *
	 * @return the setting, or true when it is not set
	 */
	public static boolean getAdminOnlyViewMenuBarFlag() {
		String coreFlag = Utility.getDIHelperProperty(Constants.ADMIN_ONLY_VIEW_MENU_BAR);
		if (coreFlag == null) {
			// default option is true
			return true;
		}

		return Boolean.parseBoolean(coreFlag);
	}

	/**
	 * Reads whether only admins can create engines that are not approved, from the
	 * setting {@link Constants#ADMIN_ONLY_NON_APPROVED_PROD_ITEM}.
	 *
	 * @return the setting, or true when it is not set
	 */
	public static boolean getAdminOnlyNonApprovedFlag() {
		String nonApprovedFlag = Utility.getDIHelperProperty(Constants.ADMIN_ONLY_NON_APPROVED_PROD_ITEM);
		if (nonApprovedFlag == null) {
			// default option is true
			return true;
		}

		return Boolean.parseBoolean(nonApprovedFlag);
	}

	/**
	 * Checks whether a folder has at least one file directly in it. Folders inside
	 * it do not count, so this tells whether a folder was filled with files;
	 * {@link #folderIsNotEmpty(String)} counts anything.
	 *
	 * @param folderPath the path of the folder
	 * @return whether the folder exists and has a file directly in it
	 */
	public static boolean folderHasAnyFiles(String folderPath) {
		File folder = new File(folderPath);
		if (!folder.exists() || !folder.isDirectory()) {
			return false;
		}
		// Check for at least one non-directory file
		File[] files = folder.listFiles(f -> f.isFile());
		return files != null && files.length > 0;
	}

	/**
	 * Checks whether a folder has anything in it: a file, a folder or a hidden
	 * file. It is for a caller that only needs to know there is something there,
	 * such as before a room's folder, which can hold its data in folders of its
	 * own, is pushed to cloud storage.
	 *
	 * @param folderPath the path of the folder
	 * @return whether the folder exists and is not empty
	 */
	public static boolean folderIsNotEmpty(String folderPath) {
		File folder = new File(folderPath);
		if (!folder.exists() || !folder.isDirectory()) {
			return false;
		}
		File[] entries = folder.listFiles();
		return entries != null && entries.length > 0;
	}

	/**
	 * Reads whether the notification database is on, from the setting
	 * {@link Constants#NOTIFICATION_DATABASE_ENABLED}.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean isNotificationDatabaseEnabled() {
		String notificationDb = Utility.getDIHelperProperty(Constants.NOTIFICATION_DATABASE_ENABLED);
		if (notificationDb == null) {
			// default configuration is false
			return false;
		}

		return Boolean.parseBoolean(notificationDb);
	}

	/**
	 * Reads whether the collaboration database is on, from the setting
	 * {@link Constants#COLLABORATION_DATABASE_ENABLED}.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean isCollaborationDatabaseEnabled() {
		String collaborationDb = Utility.getDIHelperProperty(Constants.COLLABORATION_DATABASE_ENABLED);
		if (collaborationDb == null) {
			// default configuration is false
			return false;
		}

		return Boolean.parseBoolean(collaborationDb);
	}

	/**
	 * Reads whether the web search platform MCP is on, from the setting
	 * {@link Constants#WEB_SEARCH_ENABLED}. It needs a SearXNG service that not
	 * every server has, so it is off by default.
	 *
	 * @return the setting, or false when it is not set
	 */
	public static boolean isWebSearchEnabled() {
		String webSearch = Utility.getDIHelperProperty(Constants.WEB_SEARCH_ENABLED);
		if (webSearch == null) {
			// default configuration is false
			return false;
		}

		return Boolean.parseBoolean(webSearch.trim());
	}

	/**
	 * Makes a factory for parsers that can safely read XML from outside. A document
	 * type declaration is refused, and external entities, external DTDs and
	 * includes are not loaded, so a document cannot make the server read other
	 * files or addresses.
	 *
	 * @return the factory
	 * @throws IllegalArgumentException when the XML parser does not support one of
	 *                                  these limits
	 */
	public static DocumentBuilderFactory getDocumentBuilderFactory() {
		DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
		try {
			factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
			factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
			factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
			factory.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
			factory.setXIncludeAware(false); // Do not allow XInclude
			factory.setExpandEntityReferences(false);
		} catch (ParserConfigurationException e) {
			throw new IllegalArgumentException("Unable to get DocumentBuilderFactory instance.");
		}
		return factory;
	}

}
