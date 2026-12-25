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
package prerna.reactor.agent.a2a;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.codec.digest.DigestUtils;

import prerna.engine.impl.model.message.AbstractMessage;
import prerna.util.ValueUtils;

/**
 * Where a room stands with an external agent: the agent's own id for the
 * conversation, and the task that waits for the next message, if one does. Both
 * are kept on the messages of the run they came with, so they follow the room's
 * history.
 *
 * @param contextId the agent's id for the conversation, or null for a new one
 * @param taskId    the task the next message continues, or null
 */
record A2AConversation(String contextId, String taskId) {

	/** The ornament that holds the ids on a message. */
	static final String ORNAMENT = "externalAgent";

	private static final String AGENT = "agent";
	private static final String CONTEXT_ID = "contextId";
	private static final String TASK_ID = "taskId";
	private static final String WAITING = "waiting";

	/** A conversation that has not begun. */
	private static final A2AConversation NEW = new A2AConversation(null, null);

	/**
	 * A value that stands for one agent at one address, so an id one agent gave is
	 * never sent to another, also when an agent is moved.
	 */
	static String agentKey(String workspaceId, String address) {
		return DigestUtils.sha256Hex((workspaceId + "\n" + address).getBytes(StandardCharsets.UTF_8)).substring(0, 32);
	}

	/**
	 * Where a room stands with an agent, from the latest message that has its ids.
	 *
	 * @param messages the room's messages, in order
	 * @param agentKey the agent
	 */
	static A2AConversation latest(List<AbstractMessage> messages, String agentKey) {
		for (int i = messages.size() - 1; i >= 0; i--) {
			if (messages.get(i).getOrnament(ORNAMENT) instanceof Map<?, ?> ids && agentKey.equals(ids.get(AGENT))) {
				// Only a task that waits for an answer takes another message
				boolean waiting = Boolean.TRUE.equals(ids.get(WAITING));
				return new A2AConversation(ValueUtils.trimToNull(ids.get(CONTEXT_ID)),
						waiting ? ValueUtils.trimToNull(ids.get(TASK_ID)) : null);
			}
		}
		return NEW;
	}

	/** The ornament for a message of a run, from the agent's reply so far. */
	static Map<String, Object> ornament(String agentKey, A2AReply reply) {
		Map<String, Object> ids = new HashMap<>();
		ids.put(AGENT, agentKey);
		ids.put(CONTEXT_ID, ValueUtils.trimToEmpty(reply.contextId()));
		ids.put(TASK_ID, ValueUtils.trimToEmpty(reply.taskId()));
		ids.put(WAITING, reply.state().isWaiting() && reply.taskId() != null);
		return ids;
	}

	/** The same conversation without the task. */
	A2AConversation withoutTask() {
		return new A2AConversation(contextId, null);
	}

	/** Whether neither id is known. */
	boolean isNew() {
		return contextId == null && taskId == null;
	}
}
