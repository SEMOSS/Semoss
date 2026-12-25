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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.json.JSONObject;
import org.junit.jupiter.api.Test;

class A2AReplyUnitTests {

	private final A2AReply reply = new A2AReply();

	@Test
	void aMessageIsAWholeReply() {
		assertEquals("Hello", accept("{'message':{'messageId':'1','contextId':'c','parts':[{'text':'Hello'}]}}").text());

		assertTrue(reply.isDone());
		assertEquals(A2AReply.State.COMPLETED, reply.state());
		assertEquals("Hello", reply.text());
		assertEquals("c", reply.contextId());
		assertNull(reply.taskId());
	}

	@Test
	void piecesOfAnArtifactAreShownAsTheyCome() {
		accept("{'task':{'id':'t','contextId':'c','status':{'state':'TASK_STATE_SUBMITTED'}}}");
		assertFalse(reply.isDone());
		assertEquals("One ", accept(artifact("a", "One ", false)).text());
		assertEquals("two", accept(artifact("a", "two", true)).text());
		assertEquals("\n\nThree", accept(artifact("b", "Three", false)).text());
		accept(status("COMPLETED", null));

		assertTrue(reply.isDone());
		assertEquals("One two\n\nThree", reply.text());
		assertEquals("t", reply.taskId());
	}

	@Test
	void anArtifactSentAgainReplacesItsText() {
		assertEquals("Draft", accept(artifact("a", "Draft", false)).text());
		assertNull(accept(artifact("a", "Final", false)).text());
		assertNull(accept(artifact("a", " text", true)).text());

		assertEquals("Final text", reply.text());
	}

	@Test
	void aTaskReadAgainShowsOnlyWhatIsNew() {
		accept(artifact("a", "One", false));
		A2AReply.Update update = accept("""
				{'id':'t','contextId':'c','status':{'state':'TASK_STATE_COMPLETED'},
				'artifacts':[{'artifactId':'a','parts':[{'text':'One and two'}]}]}""");

		assertEquals(" and two", update.text());
		assertEquals("One and two", reply.text());
	}

	@Test
	void whatTheAgentSaysWhileItWorksIsProgress() {
		assertEquals("Looking", accept(status("WORKING", "Looking")).progress());
		accept(status("COMPLETED", "Done looking"));

		assertEquals("Done looking", reply.text());
	}

	@Test
	void progressIsOnlyTheReplyWhenNothingElseIs() {
		accept(status("WORKING", "Looking"));
		accept(status("COMPLETED", null));
		assertEquals("Looking", reply.text());

		accept(artifact("a", "The answer", false));
		assertEquals("The answer", reply.text());
	}

	@Test
	void aQuestionEndsTheReplyAndKeepsTheTask() {
		accept(artifact("a", "So far", false));
		accept(status("INPUT_REQUIRED", "Which city?"));

		assertTrue(reply.isDone());
		assertTrue(reply.state().isWaiting());
		assertEquals("So far\n\nWhich city?", reply.text());
	}

	@Test
	void whatTheTaskHeldBeforeTheMessageIsNotTheReply() {
		String before = """
				{'id':'t','contextId':'c','status':{'state':'TASK_STATE_INPUT_REQUIRED',
				'message':{'messageId':'q','parts':[{'text':'Which city?'}]}},
				'artifacts':[{'artifactId':'a','parts':[{'text':'So far'}]}]}""";
		A2AReply next = new A2AReply(new JSONObject(before));

		assertNull(next.accept(new JSONObject("{'task':" + before + "}")).text());
		assertTrue(next.isAsBefore());
		assertFalse(next.isDone());

		assertEquals(" and more", next.accept(new JSONObject(artifact("a", " and more", true))).text());
		next.accept(new JSONObject(artifact("b", "Sunny", false)));
		next.accept(new JSONObject(status("COMPLETED", null)));
		assertEquals(" and more\n\nSunny", next.text());
	}

	@Test
	void aTaskThatNeverMovedOnAsksTheSameAgain() {
		String before = """
				{'id':'t','status':{'state':'TASK_STATE_INPUT_REQUIRED','message':{'parts':[{'text':'Which city?'}]}}}""";
		A2AReply next = new A2AReply(new JSONObject(before));
		next.accept(new JSONObject(before));
		assertFalse(next.isDone());

		next.acceptAsBefore();

		assertTrue(next.state().isWaiting());
		assertEquals("Which city?", next.text());
	}

	@Test
	void aStatusThatRepeatsTheResultIsNotShownTwice() {
		accept(artifact("a", "The answer", false));
		accept(status("COMPLETED", "The answer"));

		assertEquals("The answer", reply.text());
	}

	@Test
	void dataAndFilesAreShownAsText() {
		accept("""
				{'message':{'messageId':'1','parts':[{'text':'See'},{'data':{'a':1}},
				{'url':'https://x.example/f','filename':'f.pdf'}]}}""");

		assertEquals("See\n```json\n{\"a\": 1}\n```\n[File: f.pdf]", reply.text());
	}

	@Test
	void aVeryLongReplyIsCut() {
		String half = "x".repeat(A2AReply.MAX_REPLY_CHARS / 2 + 10);
		accept(artifact("a", half, false));
		accept(artifact("a", half, true));
		accept(artifact("a", "more", true));
		accept(status("COMPLETED", null));

		assertEquals(A2AReply.MAX_REPLY_CHARS + A2AReply.CUT_NOTE.length(), reply.text().length());
		assertTrue(reply.text().endsWith(A2AReply.CUT_NOTE));
	}

	@Test
	void statesReadInEitherSpelling() {
		assertEquals(A2AReply.State.INPUT_REQUIRED, A2AReply.State.of("input-required"));
		assertEquals(A2AReply.State.CANCELED, A2AReply.State.of("TASK_STATE_CANCELED"));
		assertEquals(A2AReply.State.WORKING, A2AReply.State.of("TASK_STATE_SOMETHING_NEW"));
	}

	private A2AReply.Update accept(String json) {
		return reply.accept(new JSONObject(json));
	}

	private static String artifact(String id, String text, boolean append) {
		return "{'artifactUpdate':{'taskId':'t','contextId':'c','append':" + append + ",'artifact':{'artifactId':'" + id
				+ "','parts':[{'text':'" + text + "'}]}}}";
	}

	private static String status(String state, String text) {
		return "{'statusUpdate':{'taskId':'t','contextId':'c','status':{'state':'TASK_STATE_" + state + "'"
				+ (text == null ? "" : ",'message':{'messageId':'m','parts':[{'text':'" + text + "'}]}") + "}}}";
	}
}
