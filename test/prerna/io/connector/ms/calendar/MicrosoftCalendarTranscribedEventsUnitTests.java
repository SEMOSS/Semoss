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
package prerna.io.connector.ms.calendar;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;

import org.junit.jupiter.api.Test;

import prerna.io.connector.calendar.CalendarEvent;
import prerna.security.HttpStatusException;

/**
 * Which events a calendar marks as having a transcript, against transcripts
 * written here: the lookups run on other threads, where a mocked Graph is not
 * seen.
 */
class MicrosoftCalendarTranscribedEventsUnitTests {

	private static final Instant NOW = Instant.parse("2026-11-13T12:00:00Z");
	private static final String SERIES = "https://teams.microsoft.com/l/meetup-join/series";
	private static final String ONE_OFF = "https://teams.microsoft.com/l/meetup-join/one-off";
	private static final String TO_COME = "https://teams.microsoft.com/l/meetup-join/to-come";

	@Test
	void aSittingIsMarkedOnlyWhenATranscriptStartedAroundItsOwnTime() {
		List<String> looked = Collections.synchronizedList(new ArrayList<>());
		// only last week's sitting of the series was transcribed, and the one-off was held a day late
		Map<String, NavigableMap<Instant, String>> meetings = Map.of(SERIES, transcripts("2026-11-05T15:01:00Z"),
				ONE_OFF, transcripts("2026-11-10T09:00:00Z"));

		Set<String> marked = MicrosoftCalendarHelper.findTranscribedEvents(
				List.of(event("last-week", SERIES, "2026-11-05T15:00:00", true),
						event("this-week", SERIES, "2026-11-12T15:00:00", true),
						event("one-off", ONE_OFF, "2026-11-09T09:00:00", false),
						event("in-person", null, "2026-11-12T10:00:00", false),
						event("to-come", TO_COME, "2026-11-14T15:00:00", false)),
				NOW, joinUrl -> {
					looked.add(joinUrl);
					return meetings.get(joinUrl);
				});

		assertEquals(Set.of("last-week", "one-off"), marked);
		// a series is looked up once; an event with no meeting, or one still to come, not at all
		assertEquals(List.of(ONE_OFF, SERIES), looked.stream().sorted().toList());
	}

	@Test
	void oneMeetingThatIsRefusedLeavesTheRestMarkedAndAllRefusedSaysWhy() {
		Function<String, NavigableMap<Instant, String>> lookup = joinUrl -> {
			if (joinUrl.equals(SERIES)) {
				throw new HttpStatusException("GET request returned HTTP 403. Response body: {\"error\":{\"code\":"
						+ "\"Forbidden\",\"innerError\":{\"code\":\"GraphAccessToTranscriptsDisabled\"}}}", 403);
			}
			return transcripts("2026-11-09T09:00:00Z");
		};
		List<CalendarEvent> events = List.of(event("series", SERIES, "2026-11-12T15:00:00", true),
				event("one-off", ONE_OFF, "2026-11-09T09:00:00", false));

		assertEquals(Set.of("one-off"), MicrosoftCalendarHelper.findTranscribedEvents(events, NOW, lookup));

		IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
				() -> MicrosoftCalendarHelper.findTranscribedEvents(events.subList(0, 1), NOW, lookup));
		assertTrue(failure.getMessage().contains("turned off reading meeting transcripts"), failure.getMessage());
	}

	/** A meeting's transcripts, by when each started. */
	private static NavigableMap<Instant, String> transcripts(String... started) {
		NavigableMap<Instant, String> transcripts = new TreeMap<>();
		for (String moment : started) {
			transcripts.put(Instant.parse(moment), "t-" + moment);
		}
		return transcripts;
	}

	/** A half hour event the way Graph lists one. */
	private static CalendarEvent event(String id, String joinUrl, String start, boolean recurring) {
		Map<String, Object> event = new LinkedHashMap<>();
		event.put("id", id);
		event.put("start", Map.of("dateTime", start + ".0000000", "timeZone", "UTC"));
		event.put("end", Map.of("dateTime", start.replace(":00:00", ":30:00") + ".0000000", "timeZone", "UTC"));
		if (joinUrl != null) {
			event.put("isOnlineMeeting", true);
			event.put("onlineMeeting", Map.of("joinUrl", joinUrl));
		}
		if (recurring) {
			event.put("type", "occurrence");
			event.put("seriesMasterId", "series-1");
		}
		return MicrosoftCalendarEventMapper.toEvent(event);
	}
}
