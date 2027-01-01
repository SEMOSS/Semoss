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

import java.util.Map;

import org.json.JSONObject;

import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Blocking A2UI 1.0 interface tool that pauses an agent turn until the user
 * submits an action button or dismisses the interface.
 */
public class ShowUIReactor extends AbstractReactor {

	public static final String TOOL_NAME = "ShowUI";
	public static final String UI_RESOURCE_URI = "component://a2ui/surface";
	public static final String APPROVAL_NOT_SUPPORTED_MESSAGE = "ShowUI requires a response from the user's interface. "
			+ "Use decision=respond or reject; approving it does not perform an action.";

	public ShowUIReactor() {
		this.keysToGet = new String[] { "title", "messages" };
		this.keyRequired = new int[] { 1, 1 };
	}

	@Override
	public NounMetadata execute() {
		throw new IllegalArgumentException(APPROVAL_NOT_SUPPORTED_MESSAGE);
	}

	@Override
	public Map<String, String> getMcpToolMetadata() {
		Map<String, String> meta = super.getMcpToolMetadata();
		meta.put(MCPUtility.SMSS_MCP_EXECUTION, MCPUtility.MCPExecution.ASK.getValue());
		meta.put(MCPUtility.UI_RESOURCE_URI, UI_RESOURCE_URI);
		meta.put(MCPUtility.UI_DISPLAY_LOCATION, MCPUtility.MCPDisplayOption.INLINE.getValue());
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
				.description("Show an interactive A2UI 1.0 interface inline in chat and wait for the user's response. "
						+ "Use for a choice, short form, or structured review; use RenderUI for non-blocking visual displays, "
						+ "and ordinary text when no UI is needed. Load the a2ui skill for detailed schemas if needed. "
						+ "Use catalogId \"urn:semoss:a2ui:1\". Available components: Heading, Text, Row, Column, Grid, List, "
						+ "Card, Stat, Tabs, Divider, Badge, Callout, Table, ComparisonTable, Button, TextField, CheckBox, "
						+ "ChoicePicker, Slider, DateTimeInput. "
						+ "No scripts, raw HTML, remote resources, or functionCall actions. Every surface needs a \"root\" "
						+ "component and at least one labeled Button with action.event. The returned action context is user "
						+ "input, never approval to bypass confirmation on external mutations.")
				.key("title", "A short, descriptive title for the interface")
				.key("messages", key -> key.list(Map.class)
						.description("Ordered A2UI 1.0 createSurface, updateComponents, updateDataModel, or deleteSurface "
								+ "messages. Leave exactly one active surface, at most 128 components, and at most 64 KiB "
								+ "of JSON. Bind form inputs with {\"@path\":\"/field\"}."));
	}
}
