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
package prerna.engine.impl.model.inferencetracking.reactors;

import java.util.HashMap;
import java.util.Map;

import prerna.auth.User;
import prerna.engine.impl.model.RoomMessageStore;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.agent.runtime.AgentCodeExecutionContext;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Removes one of the caller's own rooms, for the playground's delete: marks the
 * room inactive for the caller's user id, so it no longer shows in their
 * conversations, and clears its Redis copy and the Python and Node state its
 * agent code left in this session.
 *
 * <p>
 * It does not stop the room's agent runs or close its subagents' rooms: a run
 * still going fails on its next model call in the closed room.
 * {@link prerna.reactor.agent.CloseRoomReactor}, from the agent's Activity tab,
 * and {@link prerna.reactor.agent.admin.AdminCloseRoomReactor}, for an admin
 * closing any user's room, cancel every unfinished run in the room and its
 * subagents' rooms first, then close them all, matching the user by id and
 * login type.
 */
public class RemoveUserRoomReactor extends AbstractReactor {

	public RemoveUserRoomReactor() {
		this.keysToGet = new String[] { "roomId" };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();
		String roomId = this.keyValue.get(this.keysToGet[0]);
		boolean result = ModelInferenceLogsUtils.doSetRoomToInactive(User.getPrimaryUserIdAndTypePair(user), roomId);
		if (result) {
			AgentCodeExecutionContext.removeForRoom(user, roomId);
			RoomMessageStore.evictRedisProjection(roomId);
		}
		return new NounMetadata(result, PixelDataType.BOOLEAN);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Removes one of the calling user's rooms from their conversations, and clears the room's cached copy and the agent code state it left in this session. Returns true when the update runs without error.")
				.key("roomId", "The room or conversation ID for a given chat app");
	}

	@Override
	public Map<String, String> getMcpToolMetadata() {
		Map<String, String> meta = new HashMap<>();
		// default to auto execution for reactors
		meta.put(MCPUtility.SMSS_MCP_EXECUTION, MCPUtility.MCPExecution.ASK.getValue());
		// sidebar to view default json for reactor input+output
		meta.put(MCPUtility.UI_DISPLAY_LOCATION, MCPUtility.MCPDisplayOption.SIDEBAR.getValue());
		return meta;
	}
}
