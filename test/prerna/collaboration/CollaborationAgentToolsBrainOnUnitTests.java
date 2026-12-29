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
package prerna.collaboration;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import prerna.reactor.agent.mcp.MCPUtility;

/**
 * The view and approval schema checks of
 * {@link CollaborationAgentToolsUnitTests} with Brain on, so that the tools only
 * Brain offers are checked too.
 */
@ExtendWith(BrainOnExtension.class)
class CollaborationAgentToolsBrainOnUnitTests {

	@Test
	void everyToolOfferedWithBrainOnHasAViewAndItsOwnApprovalSchema() throws Exception {
		Method definitions = CollaborationAgentTools.class.getDeclaredMethod("definitions", boolean.class,
				boolean.class, boolean.class);
		definitions.setAccessible(true);
		Set<String> checked = new HashSet<>();
		for (Object value : (List<?>) definitions.invoke(null, true, true, true)) {
			JSONObject tool = new JSONObject((Map<?, ?>) value);
			String name = tool.getString("name");
			JSONObject meta = tool.getJSONObject("_meta");
			String uri = meta.getJSONObject(MCPUtility.SMSS_MCP_UI).getString(MCPUtility.UI_RESOURCE_URI);
			assertTrue(uri.startsWith(MCPUtility.UI_COMPONENT_SCHEME), name);
			assertTrue(tool.getJSONObject("inputSchema").similar(meta.getJSONObject("SMSS_TOOL_INPUT_SCHEMA")), name);
			checked.add(name);
		}
		assertTrue(checked.containsAll(List.of("ListTopics", "EditTopic", "TagTopic", "RelatedThreads", "EditThread")),
				checked.toString());
		assertFalse(checked.contains("WorkWhatNeedsMe"), checked.toString());
	}
}
