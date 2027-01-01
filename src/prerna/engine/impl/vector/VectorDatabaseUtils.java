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
package prerna.engine.impl.vector;

import java.io.File;
import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.reactor.frame.gaas.processors.AbstractFileProcessor;
import prerna.reactor.frame.gaas.processors.IFileProcessor;
import prerna.util.Utility;
import prerna.util.ValueUtils;

public class VectorDatabaseUtils {

	private static final Logger classLogger = LogManager.getLogger(VectorDatabaseUtils.class);

	/** Splits the text of all the pages of a document together */
	private static final String DEFAULT_CHUNKING_STRATEGY = "ALL";
	/** The strategies {@code vector_database.split_text} knows by name */
	private static final List<String> CHUNKING_STRATEGIES = List.of(DEFAULT_CHUNKING_STRATEGY, "PAGE_BY_PAGE",
			"MARKDOWN");

	/**
	 * Reads the chunking strategy set on a vector database, which its uploads use
	 * unless they ask for another one. A name that is not a strategy is logged and
	 * read as the default, so the vector database still opens.
	 *
	 * @param setting  the {@code CHUNKING_STRATEGY} setting, or null when it has
	 *                 none
	 * @param engineId the vector database, for the log
	 * @return the name of the strategy
	 */
	static String readChunkingStrategy(String setting, String engineId) {
		String strategy = ValueUtils.defaultIfBlank(setting, DEFAULT_CHUNKING_STRATEGY).trim().toUpperCase(Locale.ROOT);
		if (CHUNKING_STRATEGIES.contains(strategy)) {
			return strategy;
		}
		classLogger.warn("Vector database {} has the chunking strategy {}, which is not one of {}. Using {}", engineId,
				strategy, CHUNKING_STRATEGIES, DEFAULT_CHUNKING_STRATEGY);
		return DEFAULT_CHUNKING_STRATEGY;
	}

	/**
	 * Reads which index class a call works in. An index class is a folder of the
	 * vector database that holds one set of documents, so its name has to be a
	 * single folder name.
	 *
	 * @param parameters        the parameters of the call, or null
	 * @param defaultIndexClass the index class of a call that names none
	 * @return the name of the index class
	 * @throws IllegalArgumentException when the index class is not text, or not a
	 *                                  single safe folder name
	 */
	static String getIndexClass(Map<String, Object> parameters, String defaultIndexClass) {
		return checkedIndexClass(getIndexClassValue(parameters), defaultIndexClass);
	}

	/**
	 * Reads which index classes a search looks in, for a vector database that can
	 * search several at once.
	 *
	 * @param parameters        the parameters of the call, where the index class is
	 *                          one name or a list of names, or null
	 * @param defaultIndexClass the index class of a call that names none
	 * @return the names of the index classes
	 * @throws IllegalArgumentException when an index class is not text, or not a
	 *                                  single safe folder name
	 */
	static List<String> getIndexClasses(Map<String, Object> parameters, String defaultIndexClass) {
		Object value = getIndexClassValue(parameters);
		if (!(value instanceof Collection<?> names)) {
			return List.of(checkedIndexClass(value, defaultIndexClass));
		}
		// An empty list names no index class, the same as leaving it out
		return names.isEmpty() ? List.of(checkedIndexClass(null, defaultIndexClass))
				: names.stream().map(name -> checkedIndexClass(name, defaultIndexClass)).toList();
	}

	/**
	 * Reads the index class of a call as it was sent.
	 *
	 * @param parameters the parameters of the call, or null
	 * @return the value, or null when the call names no index class
	 */
	private static Object getIndexClassValue(Map<String, Object> parameters) {
		return parameters == null ? null : parameters.get(AbstractVectorDatabaseEngine.INDEX_CLASS);
	}

	/**
	 * Checks one index class.
	 *
	 * @param value             the index class as it was sent, or null
	 * @param defaultIndexClass the index class a null or blank value means
	 * @return the name of the index class
	 * @throws IllegalArgumentException when the value is not text, or not a single
	 *                                  safe folder name
	 */
	private static String checkedIndexClass(Object value, String defaultIndexClass) {
		if (value != null && !(value instanceof String)) {
			throw new IllegalArgumentException("The index class must be text");
		}
		String indexClass = ValueUtils.defaultIfBlank((String) value, defaultIndexClass);
		// an smss can leave INDEX_CLASSES empty, and its documents are then directly in
		// the schema folder
		if (indexClass != null && indexClass.isEmpty()) {
			return indexClass;
		}
		Utility.requireSafePathSegment(indexClass, "index class");
		return indexClass;
	}

	/**
	 * 
	 * @param csvFileName
	 * @param file
	 * @return
	 * @throws IOException
	 */
	public static int convertFilesToCSV(String csvFileName, File file) throws Exception {
		try (VectorDatabaseCSVWriter writer = new VectorDatabaseCSVWriter(csvFileName)) {
			classLogger.info("Processing file : " + file.getName());
			IFileProcessor processor = AbstractFileProcessor.getFileProcessor(file, writer);
			if (processor != null) {
				processor.process();
				classLogger.info("Completed Processing file : " + file.getAbsolutePath());
			} else {
				classLogger.info("No file processor for file : " + file.getAbsolutePath());
			}
			return writer.getRowsInCsv();
		}
	}

}