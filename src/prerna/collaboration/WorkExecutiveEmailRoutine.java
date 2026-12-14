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
package prerna.collaboration;

import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.engine.impl.model.Room;
import prerna.om.Insight;

/** A fixed Outlook reply review. Only the schedule is editable, and the report stays in Routines. */
public final class WorkExecutiveEmailRoutine {
	public static final String ID = "executive-email-assistant";
	private static final String NAME = "Executive Email Assistant";
	// This unattended room can only read mail, check the owner's style and save native reply drafts.
	static final String DELIVERY = "reply-drafts";
	static final List<String> TOOLS = List.of("ListM365Mail", "GetWritingStyle", "SaveReplyDraft");
	static final WorkRoutine.Kind KIND = new WorkRoutine.Kind(ID, "WORK_EXECUTIVE_EMAIL_ROUTINE",
			"WorkRunExecutiveEmailRoutine();", NAME, ID + ".automation.json", "answer", NAME, "report",
			Map.of("time", "08:00", "days", WorkRoutine.WEEKDAYS.subList(0, 5), "timezone", "UTC"),
			(input, config) -> { }, (row, config) -> Map.of(), WorkExecutiveEmailRoutine::agent);

	private static final String PROMPT = """
			Act as my executive email assistant. Review my Outlook inbox for the last 24 hours and create reply drafts for emails that genuinely require a response from me.

			1. Identify emails requiring my response

			Review emails received in the last 24 hours.
			Check the full conversation and my Sent Items to determine whether I have already responded.
			Only draft replies where a response from me is reasonably expected and I have not yet replied.
			Prioritize direct questions, requests for input or approval, decisions, information requests, scheduling questions, and substantive messages from colleagues or business contacts.
			Skip FYI-only messages that do not reasonably require acknowledgment or action.

			2. Aggressively exclude noise

			Do not draft replies to:
			Newsletters, digests, alerts, automated/system-generated messages, or no-reply senders
			Marketing, promotional, or mass-distribution emails
			Broad announcements or large distribution-list messages
			Meeting acceptances/declines or routine calendar notifications
			FYI-only messages
			Conversations where I have already responded

			3. Match my writing style

			Review a representative sample of my recent Sent Items, especially messages to similar recipients or on similar topics. Mirror my usual tone, formality, greetings, sign-offs, sentence length, vocabulary, brevity, and use of bullets versus prose.

			Drafts should sound like me, not generic AI-generated business correspondence. Keep them concise, direct, polished, warm, and executive-appropriate. Avoid unnecessary restatement, excessive pleasantries, filler, and overly formal language.

			4. Draft an accurate response

			Open and review the full email conversation before drafting.
			Address all substantive questions or requests that can be answered confidently from the conversation and available context.
			Do not invent facts, commitments, decisions, approvals, dates, or availability.
			If necessary information is unavailable, acknowledge the request concisely without making up an answer.

			5. Create a TRUE REPLY and preserve the complete email history

			Create each draft by using Reply or Reply All on the most recent original message. Do NOT compose a new standalone email to the sender.
			The draft must remain part of the existing Outlook conversation/thread.
			My response should appear at the top, with the complete existing quoted email history underneath it, exactly as Outlook normally preserves history when I manually use Reply or Reply All.
			Preserve the original message and all prior quoted history, including sender, recipients, date, subject, and previous message content.
			Do not remove, summarize, truncate, rewrite, or replace the prior email history.
			Use Reply All when the existing recipients should reasonably remain on the conversation; otherwise use Reply.
			Before saving, verify that the prior conversation history appears beneath my response.
			If the email history cannot be preserved, do not create a standalone replacement draft.

			6. Save only, never send

			Save each completed reply in my Outlook Drafts folder.
			Do not send any email under any circumstances.
			Create no more than one draft per conversation.
			Do not delete or modify the original email.

			7. Report results

			After processing, give me a concise summary of:
			Emails reviewed
			Emails that genuinely required my response
			Reply drafts successfully created
			Any response-required emails where a draft could not be created with the original thread history preserved
			Messages intentionally skipped because they were newsletters, automated/mass communications, FYI-only, or already answered

			Standard: Be selective. I prefer fewer, high-quality drafts for emails that truly require my attention. Never create a new standalone message when a reply to the existing email thread is required.
			""";

	private WorkExecutiveEmailRoutine() { }

	/** Only the unattended review is restricted. A later follow-up is an ordinary owner chat. */
	public static boolean isReview(Room room) {
		return CollaborationUtils.isUnattendedRoom(room) && DELIVERY.equals(CollaborationUtils.routineDelivery(room));
	}

	/** Enforce the same restriction for tool calls as for the definitions shown to the model. */
	public static boolean allowsTool(Room room, String name) {
		if (isReview(room)) {
			return name != null && TOOLS.contains(name);
		}
		return !"SaveReplyDraft".equals(name) || !CollaborationAgentTools.appliesTo(room);
	}

	private static Map<String, Object> agent(User user, Map<String, Object> settings) {
		Map<String, Object> task = Map.of("name", NAME, "timezone", settings.get("timezone"), "prompt", PROMPT);
		return Map.of("routineDelivery", DELIVERY, "command", WorkCustomRoutine.command(task, List.of(), List.of()));
	}

	public static Map<String, Object> get(Insight insight) {
		return WorkRoutine.get(KIND, insight);
	}

	public static Map<String, Object> save(User user, Map<String, Object> changes) {
		return WorkRoutine.save(KIND, user, changes);
	}

	public static Map<String, Object> run(Insight insight, boolean manual) {
		return WorkRoutine.run(KIND, insight, null, manual);
	}

	public static void runNow(User user) {
		WorkRoutine.runNow(KIND, user, null, "WorkRunExecutiveEmailRoutine(manual=[true]);");
	}
}
