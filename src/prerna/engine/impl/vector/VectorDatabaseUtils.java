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
import java.util.List;
import java.util.Locale;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.reactor.frame.gaas.processors.AbstractFileProcessor;
import prerna.reactor.frame.gaas.processors.IFileProcessor;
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