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
package prerna.reactor.function;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

import prerna.engine.impl.function.RESTFunctionEngine;
import prerna.engine.impl.function.http.HttpRequestTemplate;
import prerna.engine.impl.function.http.HttpRequestTemplate.ParameterSpec;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Describes a REST function engine without revealing any secret: where it
 * calls, how it signs in (the type, never the secret), the call's template and
 * its parameters.
 *
 * <p>
 * Pixel: {@code GetRestFunctionEngineInfo(engine=["engineId"])}
 */
public class GetRestFunctionEngineInfoReactor extends AbstractReactor {

	public GetRestFunctionEngineInfoReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ENGINE.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String engineId = this.keyValue.get(this.keysToGet[0]);
		Properties props = RestFunctionEngineAccess.properties(this.insight.getUser(), engineId);
		return new NounMetadata(describe(engineId, props), PixelDataType.MAP);
	}

	/** Builds the description from an engine's settings; the secret is never copied. */
	static Map<String, Object> describe(String engineId, Properties props) {
		RESTFunctionEngine.Settings settings = RESTFunctionEngine.parse(props);
		HttpRequestTemplate template = settings.template();

		Map<String, Object> info = new LinkedHashMap<>();
		info.put("engineId", engineId);
		info.put("name", props.getProperty("FUNCTION_NAME"));
		info.put("description", props.getProperty("FUNCTION_DESCRIPTION"));
		info.put("baseUrl", settings.baseUrl());
		info.put("authType", settings.authType().name().toLowerCase(Locale.ROOT));
		info.put("authUsername", props.getProperty(RESTFunctionEngine.AUTH_USERNAME_KEY));
		info.put("authHeaderName", props.getProperty(RESTFunctionEngine.AUTH_HEADER_NAME_KEY));
		info.put("method", template.method());
		info.put("path", template.path());
		info.put("query", rows(template.query()));
		// An original engine's HEADERS often hold a credential; viewers never see those values.
		info.put("headers", template.isLegacy() ? maskedRows(template.headers()) : rows(template.headers()));
		info.put("bodyType", template.bodyType().name().toLowerCase(Locale.ROOT));
		boolean form = template.bodyType() == HttpRequestTemplate.BodyType.FORM;
		info.put("body", form ? "" : template.body());
		info.put("formRows", rows(template.formRows()));
		// An engine written before templates existed is shown the same way; saving it writes the new format.
		info.put("legacy", template.isLegacy());
		info.put("timeoutSeconds", template.timeoutSeconds());
		List<Map<String, Object>> parameters = new ArrayList<>();
		for (ParameterSpec spec : template.parameters()) {
			Map<String, Object> parameter = new LinkedHashMap<>();
			parameter.put("name", spec.name());
			parameter.put("type", spec.type());
			parameter.put("description", spec.description());
			parameter.put("required", spec.required());
			parameter.put("defaultValue", spec.defaultValue());
			parameters.add(parameter);
		}
		info.put("parameters", parameters);
		return info;
	}

	private static List<Map<String, Object>> maskedRows(List<HttpRequestTemplate.Row> rows) {
		List<Map<String, Object>> result = new ArrayList<>();
		for (HttpRequestTemplate.Row row : rows) {
			boolean credential = HttpRequestTemplate.isCredentialHeader(row.name());
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("name", row.name());
			entry.put("value", credential ? "" : row.value());
			entry.put("enabled", row.enabled());
			entry.put("description", row.description());
			if (credential) {
				entry.put("masked", true);
			}
			result.add(entry);
		}
		return result;
	}

	private static List<Map<String, Object>> rows(List<HttpRequestTemplate.Row> rows) {
		List<Map<String, Object>> result = new ArrayList<>();
		for (HttpRequestTemplate.Row row : rows) {
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("name", row.name());
			entry.put("value", row.value());
			entry.put("enabled", row.enabled());
			entry.put("description", row.description());
			result.add(entry);
		}
		return result;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Returns a REST function engine's base URL, auth type, request template and parameters. "
						+ "Never returns a secret; an original engine's credential headers come back with an empty value and masked=true.")
				.key(ReactorKeysEnum.ENGINE, "The id of the REST function engine")
				.output(Map.class, "The engine's address, sign-in type, request rows, body and parameters");
	}
}
