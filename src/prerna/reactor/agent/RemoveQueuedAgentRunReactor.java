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
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Pixel entry point for removing a message that waits behind a working run.
 *
 * <p>
 * Delegates to {@link AgentRunService#removeQueued}, which removes the message
 * with one conditional update. When the message started as a run, or the
 * working run read it, first, nothing is removed and the answer says so.
 */
public class RemoveQueuedAgentRunReactor extends AbstractReactor {

	private static final String RUN_ID_KEY = "runId";

	public RemoveQueuedAgentRunReactor() {
		this.keysToGet = new String[] { RUN_ID_KEY };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String runId = StringUtils.trimToNull(this.keyValue.get(RUN_ID_KEY));
		Map<String, Object> result = AgentRunService.get().removeQueued(runId, this.insight);
		return new NounMetadata(result, PixelDataType.MAP, PixelOperationType.OPERATION);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Remove a message that waits behind a working agent run, so it never runs. Only a message the caller "
						+ "sent with RunAgent delivery=steer or delivery=after that has not started can be removed. "
						+ "Returns runId, removed, and the message's status and queueState after the call: removed is "
						+ "false when it already started as a run or the working run already read it (queueState "
						+ "READ). To stop a run that is working, use StopAgentRun.")
				.key(RUN_ID_KEY, "The runId RunAgent returned for the waiting message.")
				.output(Map.class, "Whether the message was removed, and what became of it");
	}
}
