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
package prerna.wikidata;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.wikidata.wdtk.wikibaseapi.WbSearchEntitiesResult;
import org.wikidata.wdtk.wikibaseapi.WikibaseDataFetcher;

import prerna.util.Utility;

public class WikiLogicalNameExtractor {

	public static final Logger LOGGER = LogManager.getLogger(WikiLogicalNameExtractor.class);
	private Logger logger;

	public WikiLogicalNameExtractor() {

	}

	public List<String> getLogicalNames(String searchTerm) throws Exception {
		Logger logger = getLogger();
		List<String> logicalNames = new ArrayList<>();

		WikibaseDataFetcher wbdf = WikibaseDataFetcher.getWikidataDataFetcher();
		searchTerm = splitCamelCase(searchTerm.trim().replace("_", " ")).replaceAll("\\s+", " ");
		List<WbSearchEntitiesResult> searchResults = wbdf.searchEntities(searchTerm, new Long(10));
		int numReturns = searchResults.size();
		if (numReturns == 0) {
			logger.info("Found no wikidata results for {}", Utility.cleanLogString(searchTerm));
			return logicalNames;
		}
		logger.info("Querying wikidata returned {} results for {}", numReturns, Utility.cleanLogString(searchTerm));
		List<Callable<List<String>>> logicalNamesExtractors = new ArrayList<>();
		for (int i = 0; i < searchResults.size(); i++) {
			WbSearchEntitiesResult res = searchResults.get(i);
			WikiLogicalNameCallable callable = new WikiLogicalNameCallable(wbdf, res);
			callable.setLogger(this.logger);
			logicalNamesExtractors.add(callable);
		}

		ExecutorService executorService = Executors.newFixedThreadPool(searchResults.size());
		CompletionService<List<String>> completionService = new ExecutorCompletionService<>(executorService);
		for (Callable<List<String>> logicalNameExtractor : logicalNamesExtractors) {
			completionService.submit(logicalNameExtractor);
		}

		// Continue until all have completed
		while (numReturns > 0) {
			try {
				List<String> foundLogicalNames = completionService.take().get();
				logicalNames.addAll(foundLogicalNames);
				numReturns--;
			} catch (Exception e) {
				logger.error("Failed to get wikidata logical names for {}", Utility.cleanLogString(searchTerm), e);
				executorService.shutdownNow();
				throw e;
			}
		}
		// shut down after every fetch finishes; an
		// interrupt aborts an in-flight request
		executorService.shutdown();

		return logicalNames;
	}

	public void setLogger(Logger logger) {
		this.logger = logger;
	}

	/**
	 * Get the correct logger
	 * 
	 * @return
	 */
	private Logger getLogger() {
		if (this.logger == null) {
			return LOGGER;
		}
		return this.logger;
	}

	static String splitCamelCase(String s) {
		return s.replaceAll(String.format("%s|%s|%s", "(?<=[A-Z])(?=[A-Z][a-z])", "(?<=[^A-Z])(?=[A-Z])",
				"(?<=[A-Za-z])(?=[^A-Za-z])"), " ");
	}
}
