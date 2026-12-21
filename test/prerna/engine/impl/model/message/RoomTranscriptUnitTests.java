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
package prerna.engine.impl.model.message;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.gson.Gson;

import prerna.engine.impl.model.message.RoomTranscript.Hit;
import prerna.engine.impl.model.message.RoomTranscript.Transcript;
import prerna.engine.impl.model.message.RoomTranscript.Turn;
import prerna.engine.impl.model.message.RoomTranscript.Window;

class RoomTranscriptUnitTests {

	private static final Gson GSON = new Gson();

	private static Map<String, Object> message(String io, String id, String parent, List<Map<String, Object>> parts) {
		Map<String, Object> message = new java.util.LinkedHashMap<>();
		message.put("io", io);
		message.put("messageId", id);
		if (parent != null) {
			message.put("parentMessageId", parent);
		}
		message.put("dateCreated", "2026-12-01 10:00:00");
		message.put("parts", parts);
		return message;
	}

	private static Map<String, Object> text(String value) {
		return Map.of("type", "TEXT", "text", value, "uiText", value);
	}

	private static Map<String, Object> toolCall(String name, Map<String, Object> args) {
		return Map.of("type", "TOOL_CALL", "toolCall", Map.of("id", "c-" + name, "name", name, "arguments", args));
	}

	private static Map<String, Object> toolResult(String name, String output) {
		return Map.of("type", "TOOL_RESULT", "toolResult", Map.of("toolCallId", "c-" + name, "toolName", name, "output", output));
	}

	private static Transcript transcript(List<Map<String, Object>> messages) {
		return RoomTranscript.fromJson(GSON.toJson(messages));
	}

	@Test
	void dropsSystemThinkingAndToolBodiesAndFoldsToolSteps() {
		String context = "[SEMOSS_WORK_CONTEXT_V1]\n{\"threadId\":\"t1\"}\n[/SEMOSS_WORK_CONTEXT_V1]\n\n";
		List<Map<String, Object>> messages = List.of(
				message("INPUT", "u1", null, List.of(Map.of("type", "SYSTEM", "prompt", "SECRET SYSTEM PROMPT"),
						text(context + "find the budget mail"))),
				message("OUTPUT", "a1", "u1", List.of(Map.of("type", "THINKING", "thinking", "hmm"),
						toolCall("SearchMail", Map.of("query", "budget")))),
				message("INPUT", "r1", "a1", List.of(toolResult("SearchMail", "BODY OF THE MAIL ".repeat(50)))),
				message("OUTPUT", "a2", "r1", List.of(text("The budget is 40k."))),
				message("INPUT", "u2", "a2", List.of(Map.of("type", "MEDIA", "mediaInfo",
						Map.of("fileName", "chart.png", "mimeType", "image/png")), text("and this chart?"))));
		Transcript transcript = transcript(messages);

		assertEquals(3, transcript.size());
		Turn first = transcript.turns().get(0);
		assertEquals(RoomTranscript.USER, first.role());
		assertEquals("find the budget mail", first.text());
		Turn second = transcript.turns().get(1);
		assertEquals(2, second.number());
		assertEquals("a2", second.messageId());
		assertTrue(second.text().startsWith("[tool SearchMail {\"query\":\"budget\"}]"));
		assertTrue(second.text().contains("[result of SearchMail: 850 chars, not shown]"));
		assertTrue(second.text().endsWith("The budget is 40k."));
		assertTrue(transcript.turns().get(2).text().startsWith("[image: chart.png]"));
		String all = RoomTranscript.toText("Budget", transcript);
		assertFalse(all.contains("SECRET SYSTEM PROMPT"));
		assertFalse(all.contains("BODY OF THE MAIL"));
		assertFalse(all.contains("hmm"));
		assertFalse(all.contains("SEMOSS_WORK_CONTEXT_V1"));
		assertEquals(1, transcript.toolResults());
		assertEquals(1, transcript.thinking());
		assertEquals(1, transcript.media());
		// a folded tool message still points at the turn holding it
		assertEquals(1, transcript.indexOf("r1"));
		assertEquals(1, transcript.indexOf("a1"));
		assertEquals(-1, transcript.indexOf("missing"));
	}

	@Test
	void skipsHiddenAndPlatformMessagesAndOtherBranches() {
		Map<String, Object> hidden = message("INPUT", "h", "a1b", List.of(text("hidden note")));
		hidden.put("visible", false);
		Map<String, Object> platform = message("OUTPUT", "p", "h", List.of(text("platform note")));
		platform.put("platform_generated", true);
		List<Map<String, Object>> messages = new ArrayList<>(List.of(
				message("INPUT", "u1", null, List.of(text("question"))),
				message("OUTPUT", "a1", "u1", List.of(text("old answer"))),
				// an edit: a second answer to the same question is the visible branch
				message("OUTPUT", "a1b", "u1", List.of(text("new answer"))), hidden, platform));
		messages.add(message("INPUT", "u2", "p", List.of(text("follow up"))));
		Transcript transcript = transcript(messages);

		List<String> texts = transcript.turns().stream().map(Turn::text).toList();
		assertEquals(List.of("question", "new answer", "follow up"), texts);
	}

	@Test
	void toolStepsBeforeAUserTurnBecomeTheirOwnAssistantTurn() {
		Transcript transcript = transcript(List.of(message("INPUT", "u1", null, List.of(text("go"))),
				message("OUTPUT", "a1", "u1", List.of(toolCall("ListTasks", Map.of()))),
				message("INPUT", "u2", "a1", List.of(text("stop")))));

		assertEquals(3, transcript.size());
		assertEquals(RoomTranscript.ASSISTANT, transcript.turns().get(1).role());
		assertEquals("[tool ListTasks]", transcript.turns().get(1).text());
		assertEquals("a1", transcript.turns().get(1).messageId());
		assertEquals("stop", transcript.turns().get(2).text());
	}

	private static Transcript numbered(int count, int length) {
		List<Map<String, Object>> messages = new ArrayList<>();
		String parent = null;
		for (int i = 1; i <= count; i++) {
			String id = "m" + i;
			String body = ("turn" + i + " ").repeat(length / 6 + 1).substring(0, length);
			messages.add(message(i % 2 == 1 ? "INPUT" : "OUTPUT", id, parent, List.of(text(body))));
			parent = id;
		}
		return transcript(messages);
	}

	@Test
	void windowKeepsTheNearestTurnsWithinTheBudget() {
		Transcript transcript = numbered(10, 100);
		Window window = RoomTranscript.window(transcript, 4, 2, 6, 450, RoomTranscript.TURN_CHARS);
		// center turn 5, then 6, 4, 7 fit in 450 chars; 3 and 8 do not
		assertEquals(List.of(4, 5, 6, 7), window.turns().stream().map(Turn::number).toList());
		assertEquals(4, window.from());
		assertEquals(7, window.to());
		assertEquals(3, window.prev());
		assertEquals(8, window.next());

		Window all = RoomTranscript.window(transcript, 0, 2, 20, 100_000, RoomTranscript.TURN_CHARS);
		assertEquals(10, all.turns().size());
		assertNull(all.prev());
		assertNull(all.next());
	}

	@Test
	void longTurnsAreCutUnlessReadAlone() {
		Transcript transcript = numbered(3, 5000);
		Window window = RoomTranscript.window(transcript, 1, 1, 1, 16_000, 2000);
		Turn middle = window.turns().get(1);
		assertTrue(middle.text().contains("[turn 2 cut: 3000 more chars; read it alone with turn=2 before=0 after=0]"));

		Window alone = RoomTranscript.window(transcript, 1, 0, 0, 8000, 2000);
		assertEquals(5000, alone.turns().get(0).text().length());

		// the center comes back even when it alone is over the budget
		Window small = RoomTranscript.window(transcript, 1, 0, 0, 1000, 2000);
		assertEquals(1, small.turns().size());
		assertTrue(small.turns().get(0).text().contains("cut: 4000 more chars"));
	}

	@Test
	void termsMatchAndHits() {
		assertEquals(List.of("budget", "q3 plan", "paris"), RoomTranscript.terms("Budget \"Q3 plan\"  paris budget"));
		assertEquals(List.of(), RoomTranscript.terms("  "));
		assertEquals("q3 plan", RoomTranscript.narrowestTerm(List.of("budget", "q3 plan", "paris")));

		Transcript transcript = transcript(List.of(message("INPUT", "u1", null, List.of(text("Trip to Paris next week"))),
				message("OUTPUT", "a1", "u1", List.of(text("The Paris budget is set"))),
				message("INPUT", "u2", "a1", List.of(text("unrelated")))));
		assertTrue(RoomTranscript.matchesAll(transcript, "Planning", List.of("paris", "budget")));
		assertTrue(RoomTranscript.matchesAll(transcript, "Budget review", List.of("budget")));
		assertFalse(RoomTranscript.matchesAll(transcript, "Planning", List.of("paris", "london")));

		List<Hit> hits = RoomTranscript.hits(transcript, List.of("paris", "budget"), 3);
		assertEquals(2, hits.size());
		// the turn holding both terms leads
		assertEquals(2, hits.get(0).turn());
		assertEquals("a1", hits.get(0).messageId());
		assertEquals("The Paris budget is set", hits.get(0).snippet());
	}

	@Test
	void snippetCentersOnTheTerm() {
		String text = "a".repeat(500) + " needle " + "b".repeat(500);
		String snippet = RoomTranscript.snippet(text, List.of("needle"));
		assertTrue(snippet.startsWith("..."));
		assertTrue(snippet.endsWith("..."));
		assertTrue(snippet.contains("needle"));
		assertTrue(snippet.length() <= RoomTranscript.SNIPPET_CHARS + 6);
	}

	@Test
	void outlineAndFileText() {
		Transcript transcript = numbered(4, 20);
		assertEquals(List.of("#1 " + transcript.turns().get(0).text(), "#3 " + transcript.turns().get(2).text()),
				RoomTranscript.outline(transcript));
		String file = RoomTranscript.toText("Plans", transcript);
		assertTrue(file.startsWith("# Plans\n"));
		assertTrue(file.contains("#2 [assistant 2026-12-01 10:00:00] at=m2\n"));
	}

	@Test
	void cursorRoundTrip() {
		String cursor = RoomTranscript.cursor(1_765_000_000_000L, "room-1");
		Map.Entry<Long, String> read = RoomTranscript.readCursor(cursor);
		assertEquals(1_765_000_000_000L, read.getKey());
		assertEquals("room-1", read.getValue());
		assertNull(RoomTranscript.readCursor("not a cursor"));
		assertNull(RoomTranscript.readCursor(""));
	}
}
