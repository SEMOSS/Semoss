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
package prerna.reactor.agent;

import java.util.Map;

import org.apache.commons.lang3.StringUtils;

import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.agent.run.AgentRunService;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Pixel entry point for a room's message queue: the caller's run working in the
 * room, and the messages they sent while a run worked there that still wait.
 *
 * <p>
 * Delegates to {@link AgentRunService#getQueue}. A message sent with RunAgent
 * while a run works waits as a run of its own; sent with {@code delivery} it is
 * listed here until the working run reads it, it starts as the room's next run,
 * or its sender removes it with RemoveQueuedAgentRun.
 */
public class GetQueuedAgentRunsReactor extends AbstractReactor {

	public GetQueuedAgentRunsReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ROOM_ID.getKey() };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String roomId = StringUtils.trimToNull(this.keyValue.get(ReactorKeysEnum.ROOM_ID.getKey()));
		Map<String, Object> result = AgentRunService.get().getQueue(roomId, this.insight);
		return new NounMetadata(result, PixelDataType.MAP, PixelOperationType.OPERATION);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"List what waits in a room while an agent run works there. Returns activeRun, the caller's run that "
						+ "holds the room's turn (runId, status, and steerable: whether it reads a message sent "
						+ "with delivery=steer at its next step), or null; and waiting, the messages the caller sent "
						+ "with RunAgent delivery=steer or delivery=after that have not started, oldest first, each "
						+ "with runId, delivery, input, hasAttachments, dateCreated and state. state is WAITING, or "
						+ "STALLED when the message did not start and will not: remove it and send it again. A message "
						+ "the working run read leaves this list and shows in the room's messages, on the tool results "
						+ "message that carries it, under the agentSteers ornament.")
				.key(ReactorKeysEnum.ROOM_ID, "The id of the room.")
				.output(Map.class, "The room's working run and the caller's waiting messages");
	}
}
