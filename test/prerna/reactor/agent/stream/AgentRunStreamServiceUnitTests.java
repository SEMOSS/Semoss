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
package prerna.reactor.agent.stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.sablecc2.comm.PixelJobManager;

/**
 * A run's live stream completes each model call's reply with its final text.
 * Once the run has ended, the stream sends no more of a reply, so a stopped
 * run's stream ends with the text the user saw.
 */
class AgentRunStreamServiceUnitTests {

	private final AgentRunStreamService streams = AgentRunStreamService.get();
	private String runId;

	@BeforeEach
	void setup() {
		// Each test has a run of its own, since every test shares the service
		runId = "run-" + UUID.randomUUID();
		streams.register(runId);
	}

	@AfterEach
	void close() {
		streams.clear(runId);
	}

	@Test
	void aStreamedReplyCompletesWithItsFinalText() {
		streams.acceptEnvelope(runId, replyText("Hel"));
		streams.completeActiveMessage(runId, "m1", "Hello");

		List<Map<?, ?>> completed = items(streams.drain(runId).getEvents(), "item.completed");
		assertEquals(1, completed.size());
		assertEquals("Hello", completed.get(0).get("text"));
		assertEquals("m1", completed.get(0).get("messageId"));
	}

	@Test
	void aReplyThatReturnsAfterAStopIsNotCompleted() {
		streams.acceptEnvelope(runId, replyText("Hel"));
		streams.markTerminal(runId);
		streams.completeActiveMessage(runId, "m1", "Hello");

		assertTrue(items(streams.drain(runId).getEvents(), "item.completed").isEmpty());
		assertEquals("Hel", streams.getTextAtEnd(runId));
	}

	@Test
	void aWholeReplyThatReturnsAfterAStopIsNotSent() {
		streams.markTerminal(runId);
		streams.completeActiveMessage(runId, "m1", "Hello");

		assertTrue(streams.drain(runId).getEvents().isEmpty());
		assertNull(streams.getTextAtEnd(runId));
	}

	@Test
	void replyTextThatArrivesAfterAStopIsNotSent() {
		streams.acceptEnvelope(runId, replyText("Hel"));
		streams.markTerminal(runId);
		streams.acceptEnvelope(runId, replyText("lo"));

		List<Object> deltas = new ArrayList<>();
		for (Map<String, Object> event : streams.drain(runId).getEvents()) {
			if ("item.updated".equals(event.get("type"))) {
				deltas.add(event.get("delta"));
			}
		}
		assertEquals(List.of("Hel"), deltas);
		assertEquals("Hel", streams.getTextAtEnd(runId));
	}

	@Test
	void ordinaryPixelJobsDoNotExposeInternalProviderItems() {
		PixelJobManager jobs = PixelJobManager.getManager();
		String job = "plain-" + runId;
		try {
			jobs.addStreamOut(job, replyText("Answer"));
			jobs.addStreamOut(job, item(0, "Answer"));
			jobs.addStreamOut(job, search("internal"));
			assertEquals(List.of(replyText("Answer")), jobs.getStreamOut(job));
		} finally {
			jobs.clearJob(job);
		}
	}

	@Test
	void providerOutputKeepsEachMessageSeparateAndSearchesInOrder() {
		streams.acceptEnvelope(runId, indexedText(0, "Checking"));
		streams.acceptEnvelope(runId, item(0, "Checking"));
		streams.acceptEnvelope(runId, search("one"));
		streams.acceptEnvelope(runId, indexedText(2, "Verifying"));
		streams.acceptEnvelope(runId, item(2, "Verifying"));
		streams.acceptEnvelope(runId, search("two"));
		streams.acceptEnvelope(runId, indexedText(4, "Answer"));
		streams.acceptEnvelope(runId, item(4, "Answer with citation"));
		streams.completeActiveMessage(runId, "saved", "Answer with citation");
		streams.publishProviderTool(runId, Map.of("id", "one", "name", "web_search", "output", "result"));

		var events = streams.drain(runId).getEvents();
		var started = items(events, "item.started");
		var completed = items(events, "item.completed");
		assertEquals(List.of("Checking", "one", "Verifying", "two", "Answer with citation"),
				completed.stream().map(i -> i.containsKey("text") ? i.get("text") : i.get("id")).toList());
		assertEquals(5, started.stream().map(i -> i.get("id")).distinct().count());
		assertEquals(started.stream().map(i -> i.get("id")).toList(), completed.stream().map(i -> i.get("id")).toList());
		assertEquals("saved", completed.getLast().get("messageId"));
		assertEquals("result", completed.get(1).get("output"));
		assertEquals(List.of(started.get(0).get("id"), started.get(2).get("id"), started.get(4).get("id")),
				events.stream().filter(e -> "item.updated".equals(e.get("type"))).map(e -> e.get("itemId")).toList());
	}

	@Test
	void completionWithoutDeltasAndASecondCallDoNotReuseMessageIds() {
		streams.acceptEnvelope(runId, item(0, "First"));
		streams.completeActiveMessage(runId, "m1", "First");
		streams.beginModelCall(runId);
		streams.acceptEnvelope(runId, indexedText(0, "Next"));
		streams.acceptEnvelope(runId, indexedText(1, "Last"));
		streams.completeActiveMessage(runId, "m2", "Next\n\nLast");
		var completed = items(streams.drain(runId).getEvents(), "item.completed");
		assertEquals(List.of("First", "Next", "Last"), completed.stream().map(i -> i.get("text")).toList());
		assertEquals(3, completed.stream().map(i -> i.get("id")).distinct().count());
	}

	@Test
	void stoppingDuringASearchPreservesThePrecedingMessage() {
		streams.acceptEnvelope(runId, indexedText(0, "Checking"));
		streams.acceptEnvelope(runId, search("one"));
		streams.markTerminal(runId);
		streams.completeActiveMessage(runId, "m1", "Late");
		assertEquals("Checking", streams.getTextAtEnd(runId));
	}

	@Test
	void stoppingMidMessagePreservesEarlierItemsOfOnlyTheUnfinishedCall() {
		streams.acceptEnvelope(runId, indexedText(0, "Previous"));
		streams.completeActiveMessage(runId, "m1", "Previous");
		streams.beginModelCall(runId);
		streams.acceptEnvelope(runId, indexedText(0, "First"));
		streams.acceptEnvelope(runId, item(0, "First with citation"));
		streams.acceptEnvelope(runId, indexedText(1, "Part"));
		streams.markTerminal(runId);
		streams.acceptEnvelope(runId, indexedText(1, "ial"));
		assertEquals("First with citation\n\nPart", streams.getTextAtEnd(runId));
	}

	@Test
	void aSeparateDeliveryAfterAStreamedReplyGetsItsOwnItem() {
		streams.acceptEnvelope(runId, indexedText(0, "Generating"));
		streams.completeActiveMessage(runId, "m1", "Generating");
		streams.completeActiveMessage(runId, "m1", "Generating");
		streams.completeActiveMessage(runId, "delivery", "Download");
		streams.markTerminal(runId);
		var completed = items(streams.drain(runId).getEvents(), "item.completed");
		assertEquals(List.of("Generating", "Download"), completed.stream().map(i -> i.get("text")).toList());
		assertEquals("delivery", completed.getLast().get("messageId"));
		assertEquals(2, completed.stream().map(i -> i.get("id")).distinct().count());
		assertNull(streams.getTextAtEnd(runId));
	}

	@Test
	void lateProviderEventsDoNotOverwriteAStoppedReply() {
		streams.acceptEnvelope(runId, indexedText(0, "Partial"));
		streams.drain(runId);
		streams.markTerminal(runId);
		streams.acceptEnvelope(runId, item(0, "Partial and more"));
		streams.acceptEnvelope(runId, search("late"));
		assertTrue(streams.drain(runId).getEvents().isEmpty());
		assertEquals("Partial", streams.getTextAtEnd(runId));
	}

	private static Map<String, Object> indexedText(int index, String text) {
		return Map.of("stream_type", "content", "data", Map.of("output_index", index, "content", text));
	}

	private static Map<String, Object> item(int index, String text) {
		return Map.of("stream_type", "response_item", "data", Map.of("output_index", index, "text", text));
	}

	private static Map<String, Object> search(String id) {
		return Map.of("stream_type", "response_item", "data",
				Map.of("id", id, "name", "web_search", "arguments", Map.of(), "output", "result"));
	}

	/** A model stream envelope carrying one piece of reply text. */
	private static Map<String, Object> replyText(String text) {
		return Map.of("stream_type", "content", "data", Map.of("content", text));
	}

	/** The items the events of one type carry, oldest first. */
	private static List<Map<?, ?>> items(List<Map<String, Object>> events, String type) {
		List<Map<?, ?>> items = new ArrayList<>();
		for (Map<String, Object> event : events) {
			if (type.equals(event.get("type")) && event.get("item") instanceof Map<?, ?> item) {
				items.add(item);
			}
		}
		return items;
	}
}
