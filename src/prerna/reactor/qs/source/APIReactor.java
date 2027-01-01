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

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.impl.json.JsonAPIEngine;
import prerna.engine.impl.json.JsonAPIEngine2;
import prerna.engine.impl.web.WebScrapeEngine;
import prerna.query.querystruct.AbstractQueryStruct;
import prerna.query.querystruct.ConfigSelectQueryStruct;
import prerna.reactor.EmbeddedRoutineReactor;
import prerna.reactor.EmbeddedScriptReactor;
import prerna.reactor.GenericReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.qs.AbstractQueryStructReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

/**
 * Starts a query on a web service or a web page that is not in the catalog. The
 * {@code api_type} input is {@code JSON}, {@code JSON2} or {@code WEB}, the
 * {@code aliasMap} input holds the settings of the source and the {@code
 * headersMap} input the headers of the request.
 */
public class APIReactor extends AbstractQueryStructReactor {

	private static final String API_TYPE = "api_type";
	private static final String ALIAS_MAP = "aliasMap";
	private static final String HEADERS_MAP = ReactorKeysEnum.HEADERS_MAP.getKey();

	public APIReactor() {
		this.keysToGet = new String[] { API_TYPE, ALIAS_MAP, HEADERS_MAP };
		this.keyRequired = new int[] { 1, 1, 0 };
	}

	@Override
	protected AbstractQueryStruct createQueryStruct() {
		createTemporalStruct();
		this.qs.setQsType(AbstractQueryStruct.QUERY_STRUCT_TYPE.DIRECT_API_QUERY);
		return this.qs;
	}

	/**
	 * Points the query struct at an engine that is made for this call only: one
	 * that reads JSON, or one that reads a web page. The caller passes the settings
	 * of the engine, such as its address, in the alias map.
	 *
	 * @throws IllegalArgumentException when the type or the alias map is missing,
	 *                                  or the type is not one of the three
	 */
	private void createTemporalStruct() {
		GenRowStruct apiTypeGrs = this.getNounStore().getGenRowStruct(API_TYPE);
		if (apiTypeGrs == null || apiTypeGrs.isEmpty()) {
			throw new IllegalArgumentException("Must pass " + API_TYPE + ", which is JSON, JSON2 or WEB");
		}
		GenRowStruct aliasMapGrs = this.getNounStore().getGenRowStruct(ALIAS_MAP);
		if (aliasMapGrs == null || aliasMapGrs.isEmpty()) {
			throw new IllegalArgumentException("Must pass " + ALIAS_MAP + " with the settings of the source");
		}
		String apiType = apiTypeGrs.getNoun(0).getValue() + "";

		// the type says which engine can read the answer
		IDatabaseEngine engine;

		if (apiType.equalsIgnoreCase("JSON")) {
			engine = new JsonAPIEngine();
		} else if (apiType.equalsIgnoreCase("JSON2")) {
			engine = new JsonAPIEngine2();
		} else if (apiType.equalsIgnoreCase("WEB")) {
			engine = new WebScrapeEngine();
		} else {
			throw new IllegalArgumentException(
					"Unknown " + API_TYPE + " " + apiType + ". It has to be JSON, JSON2 or WEB");
		}

		Map<?, ?> aliasMap = (Map<?, ?>) aliasMapGrs.getNoun(0).getValue();
		Properties aliasProp = new Properties();
		aliasProp.putAll(aliasMap);

		// the headers of the request come in a map of their own
		GenRowStruct headersMapGrs = this.getNounStore().getGenRowStruct(HEADERS_MAP);
		if (headersMapGrs != null && !headersMapGrs.isEmpty()) {
			aliasProp.put("HEADERS", headersMapGrs.getNoun(0).getValue());
		}

		// the engine expects this setting, also when no input is mandatory
		if (!aliasProp.containsKey("mandatory_input")) {
			aliasProp.put("mandatory_input", "");
		}

		engine.setSmssProp(aliasProp);
		String engineName = apiType + Utility.getRandomString(6);
		this.qs.setEngineId(engineName);
		this.qs.setEngine(engine);
		engine.setEngineId(engineName);
	}

	@Override
	public void mergeUp() {
		// merge this reactor into the parent reactor
		init();
		createQueryStructPlan();
		if (parentReactor != null) {
			// this is only called lazy
			// have to init to set the qs
			// to them add to the parent
			NounMetadata data = new NounMetadata(this.qs, PixelDataType.QUERY_STRUCT);
			if (parentReactor instanceof EmbeddedScriptReactor || parentReactor instanceof EmbeddedRoutineReactor
					|| parentReactor instanceof GenericReactor) {
				parentReactor.getCurRow().add(data);
			} else {
				GenRowStruct parentQSInput = parentReactor.getNounStore()
						.makeGenRowStruct(PixelDataType.QUERY_STRUCT.getKey());
				parentQSInput.add(data);
			}
		}
	}

	/**
	 * Replaces the query struct with one that only holds the inputs of this call,
	 * for the parent reactor to work with before the call runs. No engine is made
	 * and no request is sent.
	 *
	 * @return the new query struct
	 */
	private AbstractQueryStruct createQueryStructPlan() {
		// keep the first value of every input
		Map<String, Object> configMap = new HashMap<>();
		for (String key : this.store.getNounKeys()) {
			GenRowStruct grs = this.store.getGenRowStruct(key);
			if (grs != null && !grs.isEmpty()) {
				configMap.put(key, grs.get(0));
			}
		}

		ConfigSelectQueryStruct qs = new ConfigSelectQueryStruct();
		qs.setQsType(AbstractQueryStruct.QUERY_STRUCT_TYPE.DIRECT_API_QUERY);
		qs.setConfig(configMap);
		qs.setEngineId("FAKE_ENGINE");
		this.qs = qs;
		return this.qs;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Starts a query on a web service or a web page that is not in the catalog")
				.key(API_TYPE,
						"How to read the source: JSON or JSON2 for a web service that answers with JSON, WEB for a table of a web page")
				.key(ALIAS_MAP,
						"Map with the settings of the source, such as input_url and input_method, and the JSON path of each column");
	}
}
