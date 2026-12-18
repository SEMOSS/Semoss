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
package prerna.reactor.agent.a2ui;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.json.JSONArray;
import org.json.JSONObject;

import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.a2ui.A2uiPayloadValidator.ValidationResult;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Non-blocking A2UI 1.0 interface tool that renders rich visual summaries,
 * dashboards, KPI cards, tables, or tabbed views beside the chat without pausing.
 */
public class RenderUIReactor extends AbstractReactor {

	public static final String TOOL_NAME = "RenderUI";
	public static final String UI_RESOURCE_URI = "component://a2ui/surface?mode=display";

	public RenderUIReactor() {
		this.keysToGet = new String[] { "title", "messages" };
		this.keyRequired = new int[] { 1, 1 };
	}

	@Override
	public NounMetadata execute() {
		String title = getString("title");
		Object rawMessages = extractMessages();
		Map<String, Object> result = validateAndSummarize(title, rawMessages);
		return new NounMetadata(result, PixelDataType.MAP, PixelOperationType.OPERATION);
	}

	/**
	 * Executes {@code RenderUI} from platform default tool handlers and returns a JSON payload
	 * or an {@code Error: ...} message when validation fails.
	 */
	public static String executeTool(Map<String, Object> params) {
		try {
			return new JSONObject(summarize(A2uiPayloadValidator.validateArguments(params, false))).toString();
		} catch (IllegalArgumentException e) {
			return "Error: " + e.getMessage();
		}
	}

	private static Map<String, Object> validateAndSummarize(String title, Object rawMessages) {
		return summarize(A2uiPayloadValidator.validate(title, rawMessages, false));
	}

	private static Map<String, Object> summarize(ValidationResult validation) {
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("status", "validated");
		result.put("title", validation.title());
		result.put("surfaceId", validation.surfaceId());
		result.put("componentCount", validation.componentCount());
		return result;
	}

	private Object extractMessages() {
		GenRowStruct grs = getGenRowStruct("messages");
		if (grs != null && !grs.isEmpty()) {
			List<Object> values = grs.getAllValues();
			if (values.size() == 1) {
				Object first = values.get(0);
				if (first instanceof Collection<?> || first instanceof JSONArray || first instanceof String) {
					return first;
				}
				if (first instanceof GenRowStruct nestedGrs) {
					return nestedGrs.getAllValues();
				}
			}
			return values;
		}
		return getString("messages");
	}

	@Override
	public Map<String, String> getMcpToolMetadata() {
		Map<String, String> meta = super.getMcpToolMetadata();
		meta.put(MCPUtility.SMSS_MCP_EXECUTION, MCPUtility.MCPExecution.AUTO.getValue());
		meta.put(MCPUtility.UI_RESOURCE_URI, UI_RESOURCE_URI);
		meta.put(MCPUtility.UI_DISPLAY_LOCATION, MCPUtility.MCPDisplayOption.SIDEBAR.getValue());
		meta.put(MCPUtility.UI_AUTO_OPEN, "true");
		return meta;
	}

	@Override
	public JSONObject getMcpProperties() {
		JSONObject properties = super.getMcpProperties();
		properties.getJSONObject("title").put("maxLength", A2uiPayloadValidator.MAX_TITLE_LENGTH);
		properties.getJSONObject("messages").put("type", "array").put("minItems", 1)
				.put("maxItems", A2uiPayloadValidator.MAX_MESSAGES)
				.put("items", new JSONObject().put("type", "object"));
		return properties;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Render a non-blocking A2UI 1.0 visual interface (dashboards, KPI summaries, tables, "
						+ "tabs, comparison cards, or structured views) in the Visual Summary beside the chat. "
						+ "Use ShowUI instead when you need the user to submit a form or click an interactive action button. "
						+ "Use catalogId \"urn:semoss:a2ui:1\". Load the a2ui skill for detailed schemas if needed. "
						+ "Available components: Heading, Text (variants h1-h5, body, caption), Row, Column, Grid, List, Card, "
						+ "Stat, Tabs, Divider, Badge, Callout, Table, ComparisonTable, Button, TextField, CheckBox, ChoicePicker, "
						+ "Slider, DateTimeInput. Lead with a Heading. Use a ComparisonTable for comparisons, and Stat cards for "
						+ "quantitative metrics. No scripts, HTML, remote URLs, or functionCall.")
				.key("title", "A short, descriptive title for the rendered view")
				.key("messages", key -> key.list(Map.class)
						.description("Ordered A2UI 1.0 createSurface, updateComponents, updateDataModel, or deleteSurface "
								+ "messages. Leave exactly one active surface, at most 128 components, and at most 64 KiB "
								+ "of JSON."));
	}
}
