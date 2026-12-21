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
