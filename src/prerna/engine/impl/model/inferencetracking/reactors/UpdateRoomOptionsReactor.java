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
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.collaboration.CollaborationUtils;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomMessageStore;
import prerna.engine.impl.model.RoomUtils;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.agent.AgentRunner;
import prerna.reactor.agent.RoomSkillFolder;
import prerna.reactor.agent.run.DeferredAgentTools;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

public class UpdateRoomOptionsReactor extends AbstractReactor {

	@SuppressWarnings("unused")
	private static final Logger classLogger = LogManager.getLogger(UpdateRoomOptionsReactor.class);

	public UpdateRoomOptionsReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ROOM_ID.getKey(), "roomOptions" };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();

		String roomId = this.keyValue.get(ReactorKeysEnum.ROOM_ID.getKey());

		// Create Room in memory if doesn't exist, add options
		Room room = RoomUtils.createRoomIfNotExists(roomId, this.insight, null, null);
		Map<String, Object> roomOptions = getRoomOptionsMap();
		if (roomOptions == null) {
			roomOptions = new HashMap<>();
		}
		boolean skillsChanged;
		try (var ignored = RoomMessageStore.acquireOptionsLock(room)) {
			// Preserve server-owned state while serializing settings updates with tool
			// loads.
			preserveInternalOption(roomOptions, room.getOptionsMap(), AgentRunner.ROOM_OPTION_WORKING_DIR);
			preserveInternalOption(roomOptions, room.getOptionsMap(), AgentRunner.ROOM_OPTION_WORKING_DIR_SOURCE_ROOM);
			for (String key : CollaborationUtils.SERVER_OWNED_ROOM_OPTIONS) {
				preserveInternalOption(roomOptions, room.getOptionsMap(), key);
			}
			DeferredAgentTools.preserveLoadedState(room, roomOptions);
			Set<String> skillsBefore = RoomSkillFolder.attachedSkillIds(room);
			ModelInferenceLogsUtils.setRoomOptions(roomId, User.getPrimaryUserIdAndTypePair(user), roomOptions);
			room.setOptionsMap(roomOptions);
			skillsChanged = !skillsBefore.equals(RoomSkillFolder.attachedSkillIds(room));
		}
		// Copying files can take longer than another save waits for the lock, so it is
		// done after the lock is released
		if (skillsChanged) {
			RoomSkillFolder.sync(room, this.insight);
		}
		return new NounMetadata(true, PixelDataType.BOOLEAN);
	}

	private static void preserveInternalOption(Map<String, Object> requestedOptions,
			Map<String, Object> existingOptions, String key) {
		if (existingOptions != null && existingOptions.containsKey(key)) {
			requestedOptions.put(key, existingOptions.get(key));
		} else {
			requestedOptions.remove(key);
		}
	}

	/**
	 * 
	 * @return
	 */
	private Map<String, Object> getRoomOptionsMap() {
		GenRowStruct mapGrs = this.store.getGenRowStruct(keysToGet[1]);
		if (mapGrs != null && !mapGrs.isEmpty()) {
			List<NounMetadata> mapInputs = mapGrs.getNounsOfType(PixelDataType.MAP);
			if (mapInputs != null && !mapInputs.isEmpty()) {
				return ValueUtils.toStringKeyMap(mapInputs.get(0).getValue());
			}
		}
		List<NounMetadata> mapInputs = this.curRow.getNounsOfType(PixelDataType.MAP);
		if (mapInputs != null && !mapInputs.isEmpty()) {
			return ValueUtils.toStringKeyMap(mapInputs.get(0).getValue());
		}
		return null;
	}
}
