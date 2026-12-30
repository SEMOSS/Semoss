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
package prerna.reactor.qs.source;

import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.RDFParseException;
import org.eclipse.rdf4j.sail.memory.MemoryStore;

import prerna.engine.impl.rdf.InMemoryRDF4JEngine;
import prerna.engine.impl.rdf.LiteralTolerantRDFSInferencer;
import prerna.query.querystruct.AbstractQueryStruct;
import prerna.query.querystruct.TemporalEngineHardQueryStruct;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.qs.AbstractQueryStructReactor;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.Utility;

/**
 * Loads an RDF file of the insight into memory and returns a query struct that
 * runs a SPARQL query on it.
 * <p>
 * The file is loaded into a store of its own, which only the returned query
 * struct uses. The store also answers with the statements that follow from the
 * RDFS rules, such as the parent class of an instance.
 */
public class RDFFileSourceReactor extends AbstractQueryStructReactor {

	private static final Logger classLogger = LogManager.getLogger(RDFFileSourceReactor.class);

	public static final String RDF_TYPE = "rdfType";
	public static final String BASE_URI = "baseUri";

	private static final String DEFAULT_RDF_TYPE = "RDF/XML";
	private static final List<String> RDF_TYPES = List.of(DEFAULT_RDF_TYPE, "TURTLE", "BINARY", "N3", "NTRIPLES",
			"TRIG", "TRIX");
	/** The start of a path that names the insight folder itself. */
	private static final String INSIGHT_FOLDER_PREFIX = "INSIGHT_FOLDER";

	/**
	 * Creates the reactor with the file path, the format of the file, the base URI
	 * and the query as its keys.
	 */
	public RDFFileSourceReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), RDF_TYPE, BASE_URI,
				ReactorKeysEnum.QUERY_KEY.getKey() };
	}

	/**
	 * Loads the file and creates the query struct that reads it.
	 *
	 * @return the query struct, which holds the engine with the statements of the
	 *         file and the query when the caller sent one
	 */
	@Override
	protected AbstractQueryStruct createQueryStruct() {
		organizeKeys();

		String filePath = Utility.normalizePath(this.keyValue.get(ReactorKeysEnum.FILE_PATH.getKey()));
		String rdfFileType = this.keyValue.get(RDF_TYPE);
		if (rdfFileType == null || rdfFileType.isEmpty()) {
			rdfFileType = DEFAULT_RDF_TYPE;
		}
		String baseURI = this.keyValue.get(BASE_URI);
		String query = this.keyValue.get(ReactorKeysEnum.QUERY_KEY.getKey());

		// the UI reads these values back to show the source as the caller defined it
		Map<String, Object> config = new HashMap<>();
		config.put(ReactorKeysEnum.FILE_PATH.getKey(), filePath);
		config.put(RDF_TYPE, rdfFileType);
		config.put(BASE_URI, baseURI);

		String insightPath = filePath;
		if (insightPath != null && insightPath.startsWith(INSIGHT_FOLDER_PREFIX)) {
			insightPath = insightPath.substring(INSIGHT_FOLDER_PREFIX.length());
		}
		File file = getInsightFile(insightPath);

		InMemoryRDF4JEngine temporalEngine = new InMemoryRDF4JEngine();
		temporalEngine.setRepositoryConnection(loadFile(file, baseURI, getRdfFormat(rdfFileType)));
		temporalEngine.setEngineId("FAKE_ENGINE");
		temporalEngine.setBasic(true);

		TemporalEngineHardQueryStruct qs = new TemporalEngineHardQueryStruct();
		qs.setQsType(AbstractQueryStruct.QUERY_STRUCT_TYPE.RAW_RDF_FILE_ENGINE_QUERY);
		qs.setConfig(config);
		qs.setEngine(temporalEngine);
		if (query != null && !query.isEmpty()) {
			qs.setQuery(query);
		}
		this.qs = qs;
		return qs;
	}

	/**
	 * Finds the RDF4J format for the type a caller names.
	 *
	 * @param rdfFileType the type, in upper or lower case
	 * @return the format to read the file with
	 * @throws IllegalArgumentException when the type is not one this reactor reads
	 */
	private static RDFFormat getRdfFormat(String rdfFileType) {
		return switch (rdfFileType.toUpperCase(Locale.ROOT)) {
		case DEFAULT_RDF_TYPE -> RDFFormat.RDFXML;
		case "TURTLE" -> RDFFormat.TURTLE;
		case "BINARY" -> RDFFormat.BINARY;
		case "N3" -> RDFFormat.N3;
		case "NTRIPLES" -> RDFFormat.NTRIPLES;
		case "TRIG" -> RDFFormat.TRIG;
		case "TRIX" -> RDFFormat.TRIX;
		default -> throw new IllegalArgumentException(
				"The RDF type " + rdfFileType + " is not supported. Use one of " + RDF_TYPES);
		};
	}

	/**
	 * Loads a file into a new store in memory.
	 *
	 * @param file    the file to load
	 * @param baseURI the URI that relative URIs in the file start with, or null to
	 *                use the location of the file
	 * @param format  the format of the file
	 * @return the open connection to the store, which the caller has to close
	 * @throws IllegalArgumentException when the file cannot be read in this format
	 */
	private static RepositoryConnection loadFile(File file, String baseURI, RDFFormat format) {
		// this inferencer accepts files that use a text value where the RDFS rules
		// expect a URI
		Repository repository = new SailRepository(new LiteralTolerantRDFSInferencer(new MemoryStore()));
		repository.init();
		RepositoryConnection rc = repository.getConnection();
		try {
			rc.add(file, baseURI, format);
			return rc;
		} catch (IOException | RDFParseException | RepositoryException e) {
			classLogger.error("Failed to load the RDF file {} as {}", Utility.cleanLogString(file.getName()),
					format.getName(), e);
			// nobody receives this store, so it is closed here
			rc.close();
			repository.shutDown();
			throw new IllegalArgumentException(
					"Unable to load the file as " + format.getName() + ". Detailed message = " + e.getMessage(), e);
		}
	}

	/**
	 * Describes the command and its keys for the help text and the MCP tool.
	 */
	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Loads an RDF file from the insight folder into memory and returns a query struct that runs a SPARQL query on it, for a following step such as an import.")
				.key(ReactorKeysEnum.FILE_PATH, key -> key.required(true))
				.key(RDF_TYPE,
						key -> key.description("The format of the file").allowedValues(RDF_TYPES)
								.defaultValue(DEFAULT_RDF_TYPE).required(false))
				.key(BASE_URI,
						key -> key.description("The URI that relative URIs in the file start with").required(false))
				.key(ReactorKeysEnum.QUERY_KEY,
						key -> key.description("The SPARQL query to run on the file").required(false));
	}

}
