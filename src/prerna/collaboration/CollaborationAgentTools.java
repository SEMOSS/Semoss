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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONObject;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.api.ToolExecutionResult;
import prerna.engine.impl.model.Room;
import prerna.io.connector.ConnectorScopeAccess;
import prerna.io.connector.ms.calendar.MicrosoftCalendarCreateEventReactor;
import prerna.io.connector.ms.calendar.MicrosoftCalendarDeleteEventReactor;
import prerna.io.connector.ms.calendar.MicrosoftCalendarGetEventReactor;
import prerna.io.connector.ms.calendar.MicrosoftCalendarGetMeetingTranscriptReactor;
import prerna.io.connector.ms.calendar.MicrosoftCalendarGetScheduleReactor;
import prerna.io.connector.ms.calendar.MicrosoftCalendarHelper;
import prerna.io.connector.ms.calendar.MicrosoftCalendarListCalendarsReactor;
import prerna.io.connector.ms.calendar.MicrosoftCalendarListEventsReactor;
import prerna.io.connector.ms.calendar.MicrosoftCalendarRespondToEventReactor;
import prerna.io.connector.ms.calendar.MicrosoftCalendarUpdateEventReactor;
import prerna.io.connector.ms.onedrive.MicrosoftOneDriveCreateFolderReactor;
import prerna.io.connector.ms.onedrive.MicrosoftOneDriveDownloadFileReactor;
import prerna.io.connector.ms.onedrive.MicrosoftOneDriveGetFileReactor;
import prerna.io.connector.ms.onedrive.MicrosoftOneDriveListDrivesReactor;
import prerna.io.connector.ms.onedrive.MicrosoftOneDriveListFilesReactor;
import prerna.io.connector.ms.onedrive.MicrosoftOneDriveListSharedFilesReactor;
import prerna.io.connector.ms.onedrive.MicrosoftOneDriveSearchFilesReactor;
import prerna.io.connector.ms.onedrive.MicrosoftOneDriveUploadFileReactor;
import prerna.io.connector.ms.outlook.MicrosoftOutlookListMailReactor;
import prerna.io.connector.ms.outlook.MicrosoftOutlookSaveDraftReactor;
import prerna.io.connector.ms.outlook.MicrosoftOutlookSaveReplyDraftReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsDownloadFileReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsDownloadMessageAttachmentReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsGetChatMessageReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsGetChatReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsListChannelsReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsListChatMessagesReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsListChatsReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsListFilesReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsListTeamsReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsSendChatMessageReactor;
import prerna.io.connector.ms.teams.MicrosoftTeamsUploadFileReactor;
import prerna.om.Insight;
import prerna.reactor.AbstractReactor;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.collaboration.BrainEditThreadReactor;
import prerna.reactor.collaboration.BrainEditTopicReactor;
import prerna.reactor.collaboration.BrainForgetReactor;
import prerna.reactor.collaboration.BrainGetRelatedItemsReactor;
import prerna.reactor.collaboration.BrainGetThreadMessagesReactor;
import prerna.reactor.collaboration.BrainGetWritingStyleReactor;
import prerna.reactor.collaboration.BrainListTopicsReactor;
import prerna.reactor.collaboration.BrainListTopicM365FoldersReactor;
import prerna.reactor.collaboration.BrainLinkTopicM365FolderReactor;
import prerna.reactor.collaboration.BrainRememberReactor;
import prerna.reactor.collaboration.BrainSearchMemoriesReactor;
import prerna.reactor.collaboration.BrainSearchThreadsReactor;
import prerna.reactor.collaboration.BrainTagTopicReactor;
import prerna.reactor.collaboration.WorkAddStepReactor;
import prerna.reactor.collaboration.WorkComposeEmailReactor;
import prerna.reactor.collaboration.WorkDeleteMySkillReactor;
import prerna.reactor.collaboration.WorkDownloadAttachmentReactor;
import prerna.reactor.collaboration.WorkGetWorkReactor;
import prerna.reactor.collaboration.WorkListCustomRoutinesReactor;
import prerna.reactor.collaboration.WorkListMySkillsReactor;
import prerna.reactor.collaboration.WorkListMyWorkReactor;
import prerna.reactor.collaboration.WorkManageCustomRoutineReactor;
import prerna.reactor.collaboration.WorkOpenSkillReactor;
import prerna.reactor.collaboration.WorkPublishSkillReactor;
import prerna.reactor.collaboration.WorkSaveCustomRoutineReactor;
import prerna.reactor.collaboration.WorkSaveRoutinePreferencesReactor;
import prerna.reactor.collaboration.WorkRemoveFromTwinReactor;
import prerna.reactor.collaboration.WorkSaveToTwinReactor;
import prerna.reactor.collaboration.WorkSaveWorkReactor;
import prerna.reactor.collaboration.WorkSendEmailReactor;
import prerna.reactor.collaboration.WorkShowItemReactor;
import prerna.reactor.collaboration.WorkShowOrgChartReactor;
import prerna.reactor.collaboration.WorkUpdateStepReactor;
import prerna.reactor.collaboration.WorkUseSkillInAssistantReactor;

/**
 * Tools every agent gets in a collaboration room, next to FindPerson:
 * ComposeEmail and SendEmail, which work on the email in Work's editor and pick
 * the mailbox themselves, and the Microsoft 365 mail reading, calendar, Teams
 * and OneDrive reactors. Provider mail-writing reactors stay out, so the model
 * never chooses between providers' send tools. Each definition is built from
 * its reactor (description, arguments, ask or auto) under a short name; each
 * call runs the reactor as the room's user. The owner's own assistant also gets
 * Remember, Forget and SearchMemories while its owner has memory on.
 */
public final class CollaborationAgentTools {

	private static final Logger classLogger = LogManager.getLogger(CollaborationAgentTools.class);

	/**
	 * Stamped into each tool's _meta so an approved call can be told apart from a
	 * room tool.
	 */
	public static final String TOOL_KIND = "semoss_collaboration_tool";

	// These tools are handed only to a twin in its owner's chat.
	private static final List<String> TWIN_FILE_TOOLS = List.of("SaveToDigitalTwin", "RemoveFromDigitalTwin");
	public static final String TWIN_APPROVAL_PROJECT = "SMSS_TWIN_APPROVAL_PROJECT";

	// tool name the model sees -> reactor it runs
	private static final Map<String, Class<? extends AbstractReactor>> REACTORS = new LinkedHashMap<>();
	static {
		REACTORS.put("ListCalendars", MicrosoftCalendarListCalendarsReactor.class);
		REACTORS.put("ListEvents", MicrosoftCalendarListEventsReactor.class);
		REACTORS.put("GetEvent", MicrosoftCalendarGetEventReactor.class);
		// what was said in an event's Teams meeting; offered only where the sign in asks
		// for its scope (see TRANSCRIPT_TOOL)
		REACTORS.put("GetMeetingTranscript", MicrosoftCalendarGetMeetingTranscriptReactor.class);
		REACTORS.put("GetSchedule", MicrosoftCalendarGetScheduleReactor.class);
		REACTORS.put("CreateEvent", MicrosoftCalendarCreateEventReactor.class);
		REACTORS.put("UpdateEvent", MicrosoftCalendarUpdateEventReactor.class);
		REACTORS.put("DeleteEvent", MicrosoftCalendarDeleteEventReactor.class);
		REACTORS.put("RespondToEvent", MicrosoftCalendarRespondToEventReactor.class);
		// mail through Brain first: the owner's classified threads, with never-ingest
		// and exclusions applied
		// the owner's work items and to-do list
		REACTORS.put("ListMyWork", WorkListMyWorkReactor.class);
		REACTORS.put("GetWork", WorkGetWorkReactor.class);
		REACTORS.put("SaveWork", WorkSaveWorkReactor.class);
		REACTORS.put("AddStep", WorkAddStepReactor.class);
		REACTORS.put("UpdateStep", WorkUpdateStepReactor.class);
		REACTORS.put("ListTopics", BrainListTopicsReactor.class);
		REACTORS.put("SearchMail", BrainSearchThreadsReactor.class);
		REACTORS.put("ReadThread", BrainGetThreadMessagesReactor.class);
		REACTORS.put("RelatedThreads", BrainGetRelatedItemsReactor.class);
		// change the owner's Brain; both wait for the owner to approve
		REACTORS.put("EditTopic", BrainEditTopicReactor.class);
		REACTORS.put("EditThread", BrainEditThreadReactor.class);
		// tags the chat it runs in with a topic; no approval, the owner can undo or
		// dismiss it
		REACTORS.put("TagTopic", BrainTagTopicReactor.class);
		// link and list M365 folders to topics
		REACTORS.put("ListTopicM365Folders", BrainListTopicM365FoldersReactor.class);
		REACTORS.put("LinkTopicM365Folder", BrainLinkTopicM365FolderReactor.class);
		// then Outlook directly, for what Brain does not hold; Brain's rules do not
		// apply to it
		REACTORS.put("ListM365Mail", MicrosoftOutlookListMailReactor.class);
		// the email in the Work editor: written there, sent from it once the owner
		// presses Send
		REACTORS.put("GetWritingStyle", BrainGetWritingStyleReactor.class);
		REACTORS.put("ComposeEmail", WorkComposeEmailReactor.class);
		REACTORS.put("SendEmail", WorkSendEmailReactor.class);
		// a routine has no editor: it saves drafts straight into the owner's Outlook,
		// never sent
		REACTORS.put("SaveDraft", MicrosoftOutlookSaveDraftReactor.class);
		REACTORS.put("SaveReplyDraft", MicrosoftOutlookSaveReplyDraftReactor.class);
		// one email attachment of this thread, on request, into the room's working
		// directory
		REACTORS.put("DownloadAttachment", WorkDownloadAttachmentReactor.class);
		// puts one found email, thread, Teams chat, or room file beside the owner's
		// chat, on request
		REACTORS.put("ShowItem", WorkShowItemReactor.class);
		REACTORS.put("ShowOrgChart", WorkShowOrgChartReactor.class);
		REACTORS.put("ListTeams", MicrosoftTeamsListTeamsReactor.class);
		REACTORS.put("ListChannels", MicrosoftTeamsListChannelsReactor.class);
		REACTORS.put("ListChannelFiles", MicrosoftTeamsListFilesReactor.class);
		REACTORS.put("DownloadChannelFile", MicrosoftTeamsDownloadFileReactor.class);
		REACTORS.put("UploadChannelFile", MicrosoftTeamsUploadFileReactor.class);
		REACTORS.put("ListChats", MicrosoftTeamsListChatsReactor.class);
		REACTORS.put("GetChat", MicrosoftTeamsGetChatReactor.class);
		REACTORS.put("ListChatMessages", MicrosoftTeamsListChatMessagesReactor.class);
		REACTORS.put("GetChatMessage", MicrosoftTeamsGetChatMessageReactor.class);
		REACTORS.put("SendChatMessage", MicrosoftTeamsSendChatMessageReactor.class);
		REACTORS.put("DownloadMessageAttachment", MicrosoftTeamsDownloadMessageAttachmentReactor.class);
		REACTORS.put("ListDrives", MicrosoftOneDriveListDrivesReactor.class);
		REACTORS.put("ListDriveFiles", MicrosoftOneDriveListFilesReactor.class);
		REACTORS.put("ListSharedFiles", MicrosoftOneDriveListSharedFilesReactor.class);
		REACTORS.put("SearchFiles", MicrosoftOneDriveSearchFilesReactor.class);
		REACTORS.put("GetFile", MicrosoftOneDriveGetFileReactor.class);
		REACTORS.put("DownloadDriveFile", MicrosoftOneDriveDownloadFileReactor.class);
		// write to the owner's OneDrive; both wait for the owner to approve, so a
		// routine never gets them
		REACTORS.put("CreateDriveFolder", MicrosoftOneDriveCreateFolderReactor.class);
		REACTORS.put("UploadDriveFile", MicrosoftOneDriveUploadFileReactor.class);
		// the owner's memory: the owner's chat or routine, with memory on (see
		// definitions(Room, User, boolean))
		REACTORS.put("Remember", BrainRememberReactor.class);
		REACTORS.put("Forget", BrainForgetReactor.class);
		REACTORS.put("SearchMemories", BrainSearchMemoriesReactor.class);
		// the owner's routines and skills; saving, running and changing them wait for
		// the owner
		REACTORS.put("CreateRoutine", WorkSaveCustomRoutineReactor.class);
		REACTORS.put("ListRoutines", WorkListCustomRoutinesReactor.class);
		REACTORS.put("ManageRoutine", WorkManageCustomRoutineReactor.class);
		// the Preferences text of the inbox brief, which
		// read it and no memories
		REACTORS.put("SetRoutinePreferences", WorkSaveRoutinePreferencesReactor.class);
		REACTORS.put("ListMySkills", WorkListMySkillsReactor.class);
		REACTORS.put("OpenSkill", WorkOpenSkillReactor.class);
		REACTORS.put("PublishSkill", WorkPublishSkillReactor.class);
		REACTORS.put("UseSkillInAssistant", WorkUseSkillInAssistantReactor.class);
		REACTORS.put("DeleteMySkill", WorkDeleteMySkillReactor.class);
		REACTORS.put("SaveToDigitalTwin", WorkSaveToTwinReactor.class);
		REACTORS.put("RemoveFromDigitalTwin", WorkRemoveFromTwinReactor.class);
	}

	private static final Set<String> MEMORY_TOOLS = Set.of("Remember", "Forget", "SearchMemories");
	// a routine's only words from the owner are its task, so it never saves or
	// drops a memory
	private static final Set<String> MEMORY_WRITE_TOOLS = Set.of("Remember", "Forget");

	// calendar reads that take a timeZone, filled in with the owner's when the
	// model leaves it out
	// times the model writes are read in the owner's zone too: CreateEvent at 09:00 with no zone was 09:00 UTC
	private static final Set<String> ZONED_TOOLS = Set.of("ListEvents", "GetEvent", "CreateEvent", "UpdateEvent");

	// These tools display or change the owner's current chat.
	private static final Set<String> CHAT_TOOLS = Set.of("TagTopic", "ShowItem", "ShowOrgChart");

	// the email editor is open in the owner's chat; a routine has none, its
	// delivery step sends the result
	private static final Set<String> EDITOR_TOOLS = Set.of("ComposeEmail");

	// only a routine: the chat writes email in the editor and the owner saves it
	// there
	private static final Set<String> ROUTINE_TOOLS = Set.of("SaveDraft", "SaveReplyDraft");

	// the owner's routines and skills: at the root of the owner's chat or routine;
	// a routine keeps only the auto ones
	private static final Set<String> OWNER_TOOLS = Set.of("CreateRoutine", "ListRoutines", "ManageRoutine",
			"SetRoutinePreferences", "ListMySkills", "OpenSkill", "PublishSkill", "UseSkillInAssistant",
			"DeleteMySkill");

	// reading a transcript takes a Microsoft scope an administrator consents to, and
	// until the sign in asks for it every call is refused, so it is offered only
	// where the sign in does
	private static final String TRANSCRIPT_TOOL = "GetMeetingTranscript";

	// tools the model loads on demand (SearchTools/LoadTools): direct Microsoft 365
	// mail after Brain's own search,
	// calendar changes, Teams channels and their files, one Teams chat or message
	// by id, skills, Brain edits, and listing or managing routines
	private static final Set<String> DEFERRED = Set.of("ListM365Mail", "DeleteMySkill", "CreateEvent", "UpdateEvent",
			"DeleteEvent", "RespondToEvent", "ListChannels", "ListChannelFiles", "DownloadChannelFile",
			"UploadChannelFile", "GetChat", "GetChatMessage", "ListMySkills", "OpenSkill", "PublishSkill",
			"UseSkillInAssistant", "EditTopic", "EditThread", "ListRoutines", "ManageRoutine");

	private static final Set<String> LIVE_DROPPED = Set.of("ListTopics", "EditTopic", "TagTopic", "RelatedThreads",
			"EditThread");

	private static final Map<String, String> LIVE_WORK_DESCRIPTIONS = Map.of(
			"ListMyWork",
			"The owner's tracked to-do list: their open work items (outcomes they are driving), each with its open "
					+ "steps, plus loose steps. Use it when the owner asks what is on their plate, for their to-do "
					+ "list, or what they owe someone. For mail waiting on a reply, use WorkWhatNeedsMe or SearchMail.",
			"GetWork",
			"One of the owner's tracked work items in full: every step and its status, the timeline of updates and "
					+ "decisions, and linked threads.",
			"SaveWork",
			"Creates or changes one of the owner's tracked work items: an outcome they are driving (add single asks "
					+ "with AddStep). Leave out taskId to create one with a title. Pass taskId to rename it, set status "
					+ "(active, waiting, blocked, done, dropped), next step, who it waits on, due date, or add a note.",
			"AddStep",
			"Adds a to-do step to the owner's tracked list when they ask (\"add X to my list\", \"remind me to Y by "
					+ "Friday\"): under a work item when it serves one, or as a standalone step. A step for someone else "
					+ "(assigneeId) is something the owner is waiting on.",
			"UpdateStep",
			"Changes a step on the owner's tracked list when they say what happened: mark it done, dropped, or waiting, "
					+ "with an outcome note; change its text or due date; or move it under a work item.");

	private static final Set<String> LIVE_STRIPPED_WORK_PARAMS = Set.of("topicId", "topicIds", "removeTopicIds",
			"includeSuggested");

	// what the chat card calls a tool when its words alone would not say it
	private static final Map<String, String> TITLES = Map.of("ShowItem", "Open Beside Chat", "UseSkillInAssistant",
			"Digital Twin Skills", "SaveToDigitalTwin", "Add a File to This Persona", "RemoveFromDigitalTwin",
			"Remove a File From This Persona", "WorkWhatNeedsMe", "What Needs Me");

	// said first in a mail tool's description, so the model knows which side of
	// Brain it is on
	private static final Map<String, String> SOURCE_NOTES = Map.of("ListMyWork",
			"[Brain: the owner's to-do list and work items, start here for what is on their plate]", "ListTopics",
			"[Brain: topics, or one topic in full with its people]", "EditTopic",
			"[Brain: changes a topic, or creates one]", "EditThread", "[Brain: changes a thread's topics]", "TagTopic",
			"[Brain: tags this chat with a topic]", "SaveDraft",
			"[Outlook: saves a draft in the owner's drafts folder for them to review; it never sends]", "SearchMail",
			"[Brain: the owner's classified mail, start here; one topic or all]", "ReadThread",
			"[Brain: reads a thread found in Brain]", "RelatedThreads",
			"[Brain: other mail, meetings, and chats that belong with a thread you already have]", "ListM365Mail",
			"[Microsoft 365, direct: Outlook as it is now, outside Brain. Brain's never-ingest rules "
					+ "and exclusions do NOT apply here, and mail Brain has not classified can show up. Use it after "
					+ "SearchMail finds nothing, or when the owner asks about Outlook itself or about their Online "
					+ "Archive, which Brain does not read.]");

	private static final Map<String, String> LIVE_SOURCE_NOTES = Map.of(
			"ListMyWork", "[Work: the owner's tracked to-do list and work items]",
			"SaveDraft", "[Outlook: saves a draft in the owner's drafts folder for them to review; it never sends]",
			"SearchMail",
			"[Microsoft 365, live: searches the owner's mail across subject, body, and participants (sender: mail from one "
					+ "person), or filters by "
					+ "folder, dates, unreadOnly, or focusedOnly, with keep-out rules applied]",
			"ReadThread",
			"[Microsoft 365, live: reads an email conversation's messages as clean text with keep-out rules applied]",
			"WorkWhatNeedsMe",
			"[Microsoft 365, live: scans recent Focused Inbox mail on demand for asks needing the owner's reply or action]",
			"ListM365Mail",
			"[Microsoft 365, raw folder listing: lists messages directly from a specific Outlook folder. Use "
					+ "SearchMail for searching, person lookup, or keep-out-filtered reads.]");

	private static volatile Map<String, JSONObject> legacyToolsByName;
	private static volatile Map<String, JSONObject> liveToolsByName;

	private CollaborationAgentTools() {
	}

	/** Whether agents in this room get the collaboration tools. */
	public static boolean appliesTo(Room room) {
		return CollaborationUtils.isCollaborationRoom(room);
	}

	/**
	 * Fresh copies of the tool definitions, safe for the caller to change; the
	 * memory and chat tools are left out.
	 */
	public static List<Map<String, Object>> definitions() {
		List<Map<String, Object>> tools = definitions(false, false, false);
		tools.removeIf(tool -> ROUTINE_TOOLS.contains(String.valueOf(tool.get("name"))));
		return tools;
	}

	/**
	 * The tools for one run in a collaboration room. Memory and the owner's routine
	 * and skill tools come to the root of the owner's chat or routine run, memory
	 * only with memory on; chat tools to the chat alone.
	 */
	public static List<Map<String, Object>> definitions(Room room, User user, boolean rootRun) {
		if (WorkExecutiveEmailRoutine.isReview(room)) {
			// Outlook is the primary source for this routine, so its listing tool is available immediately.
			List<Map<String, Object>> review = new ArrayList<>();
			for (String name : WorkExecutiveEmailRoutine.TOOLS) {
				JSONObject definition = tools().get(name);
				if (definition != null) {
					Map<String, Object> tool = definition.toMap();
					if ("ListM365Mail".equals(name)) {
						tool.put("description", "Read live Outlook mail by folder or conversationId. "
								+ "A conversation includes Sent Items and Drafts. Page with limit and offset.");
					}
					if (tool.get("_meta") instanceof Map<?, ?> meta) {
						meta.remove(MCPUtility.SMSS_MCP_DEFERRED);
					}
					review.add(tool);
				}
			}
			return review;
		}
		CollaborationRunMode mode = CollaborationRunMode.of(room);
		boolean owner = rootRun && mode != null && user != null;
		boolean memory = false;
		if (owner) {
			try {
				memory = BrainMemoryUtils.assistantMemoryOn(user);
			} catch (RuntimeException e) {
				classLogger.warn("Could not read the memory setting; this run has no memory tools", e);
			}
		}
		List<Map<String, Object>> tools = definitions(memory, owner && mode.chatOnly(), owner);
		if (mode != CollaborationRunMode.ROUTINE) {
			tools.removeIf(tool -> ROUTINE_TOOLS.contains(String.valueOf(tool.get("name"))));
		} else {
			// unattended: nothing that would wait for an approval or work on the editor,
			// and memory is read only
			tools.removeIf(tool -> "SaveReplyDraft".equals(tool.get("name")) || isAsk(tool)
					|| EDITOR_TOOLS.contains(String.valueOf(tool.get("name")))
					|| MEMORY_WRITE_TOOLS.contains(String.valueOf(tool.get("name"))));
		}
		return tools;
	}

	private static List<Map<String, Object>> definitions(boolean memory, boolean chat, boolean owner) {
		boolean transcripts = transcriptsRequested();
		List<Map<String, Object>> tools = new ArrayList<>();
		for (Map.Entry<String, JSONObject> tool : tools().entrySet()) {
			if ((memory || !MEMORY_TOOLS.contains(tool.getKey())) && (chat || !CHAT_TOOLS.contains(tool.getKey()))
					&& (owner || !OWNER_TOOLS.contains(tool.getKey()))
					&& (transcripts || !TRANSCRIPT_TOOL.equals(tool.getKey()))
					&& !isTwinFileTool(tool.getKey())) {
				tools.add(tool.getValue().toMap());
			}
		}
		return tools;
	}

	/** The approved file tools for an owner's chat, bound to the twin that requested the changes. */
	public static List<Map<String, Object>> twinFileTools(String twinId) {
		List<Map<String, Object>> result = new ArrayList<>();
		for (String name : TWIN_FILE_TOOLS) {
			JSONObject tool = tools().get(name);
			if (tool == null) {
				return List.of();
			}
			Map<String, Object> definition = tool.toMap();
			Map<String, Object> meta = tool.getJSONObject("_meta").toMap();
			meta.put(TWIN_APPROVAL_PROJECT, twinId);
			definition.put("_meta", meta);
			result.add(definition);
		}
		return result;
	}

	/**
	 * Whether the deployment's Microsoft sign in asks for the scope a meeting
	 * transcript is read with.
	 */
	static boolean transcriptsRequested() {
		try {
			return ConnectorScopeAccess.requestsAnyScope(AuthProvider.MICROSOFT,
					List.of(MicrosoftCalendarHelper.TRANSCRIPT_SCOPE));
		} catch (RuntimeException e) {
			// no sign in settings to read, so nothing was asked for
			return false;
		}
	}

	@SuppressWarnings("unchecked")
	private static boolean isAsk(Map<String, Object> tool) {
		return tool.get("_meta") instanceof Map<?, ?> meta && MCPUtility.MCPExecution.ASK.getValue()
				.equalsIgnoreCase(String.valueOf(((Map<String, Object>) meta).get(MCPUtility.SMSS_MCP_EXECUTION)));
	}

	/** Whether the tool saves or drops a memory, which a routine never does. */
	public static boolean writesMemory(String toolName) {
		return toolName != null && MEMORY_WRITE_TOOLS.contains(toolName);
	}

	/** Whether the tool is a routine's alone, refused anywhere else. */
	public static boolean routineOnly(String toolName) {
		return toolName != null && ROUTINE_TOOLS.contains(toolName);
	}

	public static boolean isTool(String toolName) {
		return toolName != null && tools().containsKey(toolName);
	}

	/** Whether this tool changes shared files in a Digital Twin owner's own chat. */
	public static boolean isTwinFileTool(String toolName) {
		return toolName != null && TWIN_FILE_TOOLS.contains(toolName);
	}

	/** Whether a stored pending action's _meta came from one of these tools. */
	public static boolean isToolMeta(Map<String, Object> toolMeta) {
		return toolMeta != null && TOOL_KIND.equals(toolMeta.get("SMSS_TOOL_KIND"));
	}

	/** Runs the tool's reactor with the model's arguments as the room's user. */
	public static ToolExecutionResult execute(String toolName, Map<String, Object> params, Insight insight) {
		return execute(toolName, params, insight, null);
	}

	/**
	 * Resolves selected email references from this run's input, never earlier room
	 * history.
	 */
	public static ToolExecutionResult execute(String toolName, Map<String, Object> params, Insight insight,
			String input) {
		JSONObject tool = tools().get(toolName);
		if (tool == null) {
			return ToolExecutionResult.error(null, "Unknown " + CollaborationBrand.name() + " tool: " + toolName);
		}
		// models fill optional arguments with "" (ListTopics status "" failed,
		// accountId "" matched no topic),
		// so a blank argument is one left out
		if (params != null) {
			params = new LinkedHashMap<>(params);
			params.values().removeIf(value -> value instanceof String text && text.isBlank());
		}
		JSONObject meta = tool.getJSONObject("_meta");
		JSONObject inputSchema = tool.optJSONObject("inputSchema");
		JSONObject properties = inputSchema != null && inputSchema.has("properties")
				? inputSchema.getJSONObject("properties")
				: new JSONObject();
		// the pixel call drops names it does not know, so a wrong name (body for
		// message) would run with that value missing; refuse it so the model retries
		List<String> unknown = new ArrayList<>();
		if (params != null) {
			for (String name : params.keySet()) {
				if (!properties.has(name)) {
					unknown.add(name);
				}
			}
		}
		if (!unknown.isEmpty()) {
			String message = toolName + " has no argument " + String.join(", ", unknown) + ". Its arguments are: "
					+ String.join(", ", properties.keySet()) + ". Nothing was run; call it again with those names.";
			return ToolExecutionResult.error(message, message);
		}
		try {
			if ("ComposeEmail".equals(toolName) && params != null) {
				for (String key : List.of("replyTo", "forward")) {
					if (params.get(key) instanceof String value && "selected".equals(value.trim())) {
						params = new LinkedHashMap<>(params);
						params.put(key, selectedEmailId(input));
					}
				}
			}
			// calendar times come back in the owner's zone unless the model names another,
			// so it never converts
			if (ZONED_TOOLS.contains(toolName) && (params == null || params.get("timeZone") == null
					|| String.valueOf(params.get("timeZone")).isBlank())) {
				params = params == null ? new LinkedHashMap<>() : new LinkedHashMap<>(params);
				params.put("timeZone", BrainProfileUtils.timeZone(insight.getUser()).getId());
			}
			applyTopicFolderDefaults(toolName, params, insight.getUser(), insight);
			String output = MCPUtility.runPixelTool(null, insight, meta.getString(MCPUtility.SMSS_FUNCTION_NAME),
					properties, params);
			return ToolExecutionResult.success(CollaborationToolResults.forModel(toolName, output, insight.getUser(),
					CollaborationToolResults.seenMail(insight)));
		} catch (RuntimeException e) {
			String message = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
			return ToolExecutionResult.error(message, message);
		}
	}

	private static void applyTopicFolderDefaults(String toolName, Map<String, Object> params, User user,
			Insight insight) {
		if (params == null || user == null || insight == null) {
			return;
		}
		if (!("ListDriveFiles".equals(toolName) || "SearchFiles".equals(toolName)
				|| "ListChannelFiles".equals(toolName))) {
			return;
		}

		try {
			String roomId = insight.getRoomId();
			if (roomId == null || roomId.isBlank()) {
				return;
			}

			List<String> topicIds = BrainTopicBrief.chatTopics(user, roomId);
			if (topicIds.isEmpty()) {
				return;
			}

			if ("ListDriveFiles".equals(toolName) || "SearchFiles".equals(toolName)) {
				applyOneDriveFolderDefaults(params, user, topicIds);
			} else if ("ListChannelFiles".equals(toolName)) {
				applyTeamsFolderDefaults(params, user, topicIds);
			}
		} catch (RuntimeException e) {
			classLogger.debug("Could not apply topic folder defaults for tool {}: {}", toolName, e.getMessage());
		}
	}

	private static void applyOneDriveFolderDefaults(Map<String, Object> params, User user, List<String> topicIds) {
		if (params.containsKey("driveId") && !String.valueOf(params.get("driveId")).isBlank()) {
			return;
		}

		for (String topicId : topicIds) {
			List<Map<String, Object>> links = BrainTopicLinks.ofTopic(CollaborationDbUtils.ownerOf(user).getValue0(),
					CollaborationDbUtils.ownerOf(user).getValue1(), topicId);
			for (Map<String, Object> link : links) {
				String kind = String.valueOf(link.get("kind"));
				String state = String.valueOf(link.get("state"));
				if ("drive_folder".equals(kind) && "ok".equals(state)) {
					String driveId = String.valueOf(link.get("driveId"));
					String itemId = String.valueOf(link.get("itemId"));
					if (driveId != null && !driveId.isBlank() && itemId != null && !itemId.isBlank()) {
						params.putIfAbsent("driveId", driveId);
						params.putIfAbsent("itemId", itemId);
						return;
					}
				}
			}
		}
	}

	private static void applyTeamsFolderDefaults(Map<String, Object> params, User user, List<String> topicIds) {
		if ((params.containsKey("teamId") && !String.valueOf(params.get("teamId")).isBlank())
				&& (params.containsKey("channelId") && !String.valueOf(params.get("channelId")).isBlank())) {
			return;
		}

		for (String topicId : topicIds) {
			List<Map<String, Object>> links = BrainTopicLinks.ofTopic(CollaborationDbUtils.ownerOf(user).getValue0(),
					CollaborationDbUtils.ownerOf(user).getValue1(), topicId);
			for (Map<String, Object> link : links) {
				String kind = String.valueOf(link.get("kind"));
				String state = String.valueOf(link.get("state"));
				if ("channel_files".equals(kind) && "ok".equals(state)) {
					String teamId = String.valueOf(link.get("teamId"));
					String channelId = String.valueOf(link.get("channelId"));
					if (teamId != null && !teamId.isBlank() && channelId != null && !channelId.isBlank()) {
						params.putIfAbsent("teamId", teamId);
						params.putIfAbsent("channelId", channelId);
						return;
					}
				}
			}
		}
	}

	private static String selectedEmailId(String input) {
		String header = "[SEMOSS_WORK_CONTEXT_V1]\n";
		String error = "No selected email is available in the current request. Select an included email or pass its exact id. "
				+ "ComposeEmail did not open a draft; do not create a new email to bypass this error.";
		int end = input == null ? -1 : input.indexOf("\n[/SEMOSS_WORK_CONTEXT_V1]\n\n", header.length());
		if (input == null || !input.startsWith(header) || end < 0) {
			throw new IllegalArgumentException(error);
		}
		Object selected;
		try {
			selected = new JSONObject(input.substring(header.length(), end)).opt("selectedSourceMessageId");
		} catch (org.json.JSONException e) {
			throw new IllegalArgumentException(error);
		}
		if (!(selected instanceof String id) || id.isBlank()) {
			throw new IllegalArgumentException(error);
		}
		return id.trim();
	}

	private static Map<String, JSONObject> tools() {
		boolean brainEnabled = CollaborationUtils.brainEnabled();
		Map<String, JSONObject> loaded = brainEnabled ? legacyToolsByName : liveToolsByName;
		if (loaded == null) {
			synchronized (CollaborationAgentTools.class) {
				if (brainEnabled) {
					if (legacyToolsByName == null) {
						legacyToolsByName = load(true);
					}
					loaded = legacyToolsByName;
				} else {
					if (liveToolsByName == null) {
						liveToolsByName = load(false);
					}
					loaded = liveToolsByName;
				}
			}
		}
		return loaded;
	}

	private static Map<String, JSONObject> load(boolean brainEnabled) {
		// reactor descriptions name other reactors; the model knows them by tool name
		Map<String, String> toolNameOf = new LinkedHashMap<>();
		Map<String, JSONObject> built = new LinkedHashMap<>();
		Map<String, Class<? extends AbstractReactor>> registry = new LinkedHashMap<>(REACTORS);
		if (!brainEnabled) {
			LIVE_DROPPED.forEach(registry::remove);
			registerOptionalLiveReactor(registry, "WorkWhatNeedsMe",
					"prerna.reactor.collaboration.WorkWhatNeedsMeReactor");
		}
		registry.forEach((name, type) -> {
			try {
				JSONObject tool = type.getDeclaredConstructor().newInstance().asMcpTool();
				JSONObject meta = tool.optJSONObject("_meta");
				if (meta == null || meta.optString(MCPUtility.SMSS_FUNCTION_NAME).isBlank()) {
					classLogger.warn("Reactor {} has no MCP metadata; rooms do not get {}", type.getSimpleName(), name);
					return;
				}
				toolNameOf.put(meta.getString(MCPUtility.SMSS_FUNCTION_NAME), name);
				meta.put("SMSS_TOOL_KIND", TOOL_KIND);
				// hidden from the model until it finds and loads it (SearchTools, LoadTools)
				if (DEFERRED.contains(name)) {
					meta.put(MCPUtility.SMSS_MCP_DEFERRED, true);
				}
				tool.put("name", name);
				tool.put("title", TITLES.getOrDefault(name, words(name)));
				tool.getJSONObject("inputSchema").put("title", name + "_Arguments");
				built.put(name, tool);
			} catch (ReflectiveOperationException | RuntimeException e) {
				classLogger.warn("Could not build collaboration tool {} from {}", name, type.getSimpleName(), e);
			}
		});
		if (built.isEmpty()) {
			return built;
		}
		Pattern reactorName = Pattern.compile("\\b(" + String.join("|", toolNameOf.keySet()) + ")\\b");
		Map<String, String> notes = brainEnabled ? SOURCE_NOTES : LIVE_SOURCE_NOTES;
		for (JSONObject tool : built.values()) {
			String name = tool.getString("name");
			String note = notes.get(name);
			String baseDescription = !brainEnabled && LIVE_WORK_DESCRIPTIONS.containsKey(name)
					? LIVE_WORK_DESCRIPTIONS.get(name)
					: tool.getString("description");
			tool.put("description",
					(note == null ? "" : note + " ") + renamed(baseDescription, reactorName, toolNameOf));
			JSONObject properties = tool.getJSONObject("inputSchema").optJSONObject("properties");
			if (properties != null) {
				if (!brainEnabled && LIVE_WORK_DESCRIPTIONS.containsKey(name)) {
					LIVE_STRIPPED_WORK_PARAMS.forEach(properties::remove);
				}
				for (String key : properties.keySet()) {
					JSONObject property = properties.getJSONObject(key);
					property.put("description", renamed(property.optString("description"), reactorName, toolNameOf));
				}
			}
			JSONObject meta = tool.getJSONObject("_meta");
			JSONObject ui = meta.optJSONObject(MCPUtility.SMSS_MCP_UI);
			if (ui == null) {
				ui = new JSONObject();
				meta.put(MCPUtility.SMSS_MCP_UI, ui);
			}
			// Connector views keep their own URI; the other tools share Collaboration's
			// native view.
			if (ui.optString(MCPUtility.UI_RESOURCE_URI).isBlank()) {
				ui.put(MCPUtility.UI_RESOURCE_URI,
						MCPUtility.UI_COMPONENT_SCHEME + "collaboration/tool?tool=" + name);
			}
			// System tools have no MCP project to query for their approval fields.
			meta.put("SMSS_TOOL_INPUT_SCHEMA", new JSONObject(tool.getJSONObject("inputSchema").toString()));
		}
		return built;
	}

	private static void registerOptionalLiveReactor(Map<String, Class<? extends AbstractReactor>> registry,
			String toolName, String className) {
		try {
			Class<?> clazz = Class.forName(className);
			if (AbstractReactor.class.isAssignableFrom(clazz)) {
				registry.put(toolName, clazz.asSubclass(AbstractReactor.class));
			}
		} catch (ClassNotFoundException e) {
			classLogger.debug("Live collaboration tool {} ({}) is not available yet", toolName, className);
		}
	}

	private static String renamed(String text, Pattern reactorName, Map<String, String> toolNameOf) {
		Matcher m = reactorName.matcher(text);
		StringBuilder out = new StringBuilder();
		while (m.find()) {
			m.appendReplacement(out, Matcher.quoteReplacement(toolNameOf.get(m.group(1))));
		}
		m.appendTail(out);
		return out.toString();
	}

	// DownloadAttachment -> Download Attachment, so the card reads as words and not
	// a tool name
	static String words(String name) {
		return name.replaceAll("(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", " ");
	}
}
