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
package prerna.reactor.collaboration;

import java.util.Map;

import prerna.collaboration.WorkTwinFiles;
import prerna.engine.impl.model.RoomUtils;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/** Removes one shared document copy from the signed-in creator's twin, after chat approval. */
public class WorkRemoveFromTwinReactor extends AbstractCollaborationReactor {

	private static final String PATH = "path";

	public WorkRemoveFromTwinReactor() {
		this.keysToGet = new String[] { PATH };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		String roomId = this.insight.getRoomId();
		if (roomId == null) {
			throw new IllegalArgumentException("RemoveFromDigitalTwin only works inside a chat");
		}
		return mapResult(WorkTwinFiles.remove(getUser(), RoomUtils.getOrLoadRoom(roomId, this.insight), getString(PATH)));
	}

	@Override
	public Map<String, String> getMcpToolMetadata() {
		Map<String, String> meta = super.getMcpToolMetadata();
		meta.put(MCPUtility.SMSS_MCP_EXECUTION, MCPUtility.MCPExecution.ASK.getValue());
		return meta;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Delete one document copy from this persona after the owner approves. Everyone the persona is "
						+ "shared with loses access to that copy through the persona. Original documents are unaffected.")
				.key(PATH, "The exact shared file path from the persona, such as agent:/files/Travel plan.pdf")
				.output(Map.class, "file, the agent:/ path of the removed copy");
	}
}
