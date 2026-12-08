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

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;

import prerna.io.connector.ConnectorPage;
import prerna.io.connector.calendar.AbstractCalendarReactor;
import prerna.io.connector.calendar.CalendarApp;
import prerna.io.connector.calendar.CalendarEvent;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.reactor.agent.mcp.MCPUtility.MCPExecution;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Says which of the events in a window on a Microsoft 365 calendar have a
 * transcript of their Teams meeting to read, without reading any, so that a
 * calendar can mark them.
 *
 * <p>
 * Required delegated Microsoft Graph scopes, beside {@code Calendars.Read} for
 * the events: {@code OnlineMeetings.Read} to find their meetings, and
 * {@code OnlineMeetingTranscript.Read.All}, which an administrator consents
 * to, to list the transcripts.
 * </p>
 *
 * <p>
 * Google Calendar has nothing to read a transcript from, so this stands on its
 * own instead of under an operation both calendars share.
 * </p>
 */
public class MicrosoftCalendarListMeetingTranscriptsReactor extends AbstractCalendarReactor {

	/** The most events one call looks through, which is what a calendar shows at once. */
	private static final int MAX_EVENTS = 100;

	public MicrosoftCalendarListMeetingTranscriptsReactor() {
		this.keysToGet = new String[] { START, END, TIME_ZONE, CALENDAR_ID, MAILBOX };
		this.keyRequired = requiredKeys(this.keysToGet, START, END);
	}

	@Override
	protected CalendarApp getCalendarApp() {
		return CalendarApp.MICROSOFT_CALENDAR;
	}

	@Override
	protected NounMetadata executeAuthenticated() {
		this.organizeKeys();
		return run("look for meeting transcripts", () -> {
			// both ends are required, so no number of days is ever read
			Instant[] window = readWindow(0);
			String accessToken = MicrosoftLoginUtils.getValidAccessToken(this.insight.getUser());
			ConnectorPage<CalendarEvent> page = MicrosoftCalendarHelper.listEvents(accessToken, readString(MAILBOX),
					readString(CALENDAR_ID), window[0], window[1], null, false, 0, MAX_EVENTS);

			Map<String, Object> output = new LinkedHashMap<>();
			output.put("events",
					new ArrayList<>(MicrosoftCalendarHelper.findTranscribedEvents(accessToken, page.items())));
			// events past the ones looked through were not checked
			output.put("hasMore", page.hasMore());
			return output;
		});
	}

	@Override
	protected MCPExecution getExecution() {
		return MCPExecution.AUTO;
	}

	@Override
	protected String getView() {
		return null;
	}

	@Override
	protected String describe() {
		return "List which events in a window on a " + calendar() + " have a transcript of their Teams meeting to "
				+ "read, without reading any: the ids of those events, as " + reactorName("ListEvents")
				+ " returns them. Only a meeting that was transcribed has one, and only its organizer and the people "
				+ "invited can read it. The first " + MAX_EVENTS + " events of the window are looked through; hasMore "
				+ "says when the window holds more. Read one with " + reactorName("GetMeetingTranscript") + ".";
	}
}
