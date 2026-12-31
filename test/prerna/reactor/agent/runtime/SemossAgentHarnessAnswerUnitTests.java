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
package prerna.reactor.agent.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.engine.impl.model.message.ResponseMessage;
import prerna.engine.impl.model.message.TextMessagePart;
import prerna.engine.impl.model.message.ThinkingMessagePart;
import prerna.engine.impl.model.message.ToolCallMessagePart;
import prerna.engine.impl.model.message.ToolResultMessagePart;
import prerna.engine.impl.model.message.ToolResultPart;

class SemossAgentHarnessAnswerUnitTests {

	private static void search(ResponseMessage reply, String id, String flag) {
		reply.addPart(new ToolCallMessagePart(Map.of("id", id, "name", "web_search", flag, true)));
		reply.addPart(new ToolResultMessagePart(new ToolResultPart(id, "web_search", "private", null, null, true)));
	}

	@Test
	void aProviderSearchSeparatesUpdatesFromTheWholeAnswer() {
		ResponseMessage reply = ResponseMessage.text("Checking");
		search(reply, "one", "server_tool");
		reply.addPart(new TextMessagePart("Verifying"));
		search(reply, "two", "server_tool");
		reply.addPart(new ThinkingMessagePart("summary"));
		reply.addPart(new TextMessagePart("Answer\u00b9"));
		reply.addPart(new TextMessagePart("Limit"));
		assertEquals("Answer\u00b9\n\nLimit", SemossAgentHarness.finalAnswerText(reply));
		assertEquals("Checking", reply.getContent());
	}

	@Test
	void aSearchWithoutFollowingTextKeepsTheOnlyUsefulText() {
		ResponseMessage reply = ResponseMessage.text("Partial");
		search(reply, "server_tool_use", "serverTool");
		assertEquals("Partial", SemossAgentHarness.finalAnswerText(reply));
		reply.addPart(new TextMessagePart("Final"));
		assertEquals("Final", SemossAgentHarness.finalAnswerText(reply));
	}

	@Test
	void ambiguousTextSurvivesAnUnmatchedOrOrdinaryCall() {
		ResponseMessage reply = ResponseMessage.text("First");
		reply.addPart(new ToolCallMessagePart(Map.of("id", "search", "server_tool", true)));
		reply.addPart(new TextMessagePart("Second"));
		assertEquals("First\n\nSecond", SemossAgentHarness.finalAnswerText(reply));
		reply.addPart(new ToolCallMessagePart(Map.of("id", "read", "name", "read")));
		reply.addPart(new ToolResultMessagePart(new ToolResultPart("read", "read", "private", null, null, false)));
		reply.addPart(new TextMessagePart("Third"));
		assertEquals("First\n\nSecond\n\nThird", SemossAgentHarness.finalAnswerText(reply));
	}

	@Test
	void aToolOnlyResponseHasNoText() {
		ResponseMessage reply = ResponseMessage.builder().withToolResponse(Map.of("id", "one", "name", "read")).build();
		assertNull(SemossAgentHarness.finalAnswerText(reply));
	}
}
