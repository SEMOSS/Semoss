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
package prerna.io.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import prerna.reactor.AbstractReactor;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.agent.mcp.MCPUtility.MCPExecution;

/**
 * Checks that an agent asks the user before it runs a connector tool that
 * changes something. The reactors are found by scanning, so a new one has to
 * ask or be listed here as one that runs right away.
 */
class ConnectorReactorApprovalTest {

	/**
	 * The tools an agent runs without asking. They read, or what they change is the
	 * user's own and nobody else sees it: a file saved in the insight folder, a
	 * draft that is not sent, or an email marked as read.
	 */
	private static final Set<String> RUNS_RIGHT_AWAY = Set.of("GetJiraConnectionsReactor",
			"GetSalesforceConnectionsReactor", "GetServiceNowConnectionsReactor", "GetSurveyMonkeySurveysReactor",
			"GitHubCheckInstallationReactor", "GitHubListBranchesReactor", "GitHubReadIssuesReactor",
			"GitHubReadPullRequestsReactor", "GitHubRepoReactor", "GitHubUserReactor", "GitHubWebhookDeliveriesReactor",
			"GoogleCalendarGetEventReactor", "GoogleCalendarGetScheduleReactor", "GoogleCalendarListCalendarsReactor",
			"GoogleCalendarListEventsReactor", "GoogleCalendarListPermissionsReactor", "GoogleDocsListReactor",
			"GoogleDocsReadReactor", "GoogleDriveDownloadReactor", "GoogleDriveListReactor", "GoogleDriveReadReactor",
			"GoogleGmailDownloadAttachmentReactor", "GoogleGmailGetMailReactor", "GoogleGmailListMailFoldersReactor",
			"GoogleGmailListMailReactor", "GoogleGmailMarkMailReadReactor", "GoogleGmailProfileByIdReactor",
			"GoogleGmailSaveDraftReactor", "JiraGetAssignableUsersReactor", "JiraGetAttachmentsReactor",
			"JiraGetCommentsReactor", "JiraGetCreateFieldsReactor", "JiraGetIssueLinkTypesReactor",
			"JiraGetPriorityReactor", "JiraGetProjectsReactor", "JiraGetTransitionsReactor",
			"JiraGetUpdateFieldsReactor", "JiraGetWorklogsReactor", "JiraIssueTypeReactor", "JiraReadIssueReactor",
			"JiraSearchReactor", "MicrosoftCalendarGetEventReactor", "MicrosoftCalendarGetMeetingTranscriptReactor",
			"MicrosoftCalendarGetScheduleReactor", "MicrosoftCalendarListCalendarsReactor",
			"MicrosoftCalendarListEventsReactor", "MicrosoftCalendarListMeetingTranscriptsReactor",
			"MicrosoftCalendarListPermissionsReactor", "MicrosoftOneDriveDownloadFileReactor",
			"MicrosoftOneDriveGetFileReactor", "MicrosoftOneDriveListDrivesReactor",
			"MicrosoftOneDriveListFilesReactor", "MicrosoftOneDriveListRecentFilesReactor",
			"MicrosoftOneDriveListSharedFilesReactor", "MicrosoftOneDriveSearchFilesReactor",
			"MicrosoftOutlookDownloadAttachmentReactor", "MicrosoftOutlookGetMailReactor",
			"MicrosoftOutlookListMailFoldersReactor", "MicrosoftOutlookListMailReactor",
			"MicrosoftOutlookMarkMailReadReactor", "MicrosoftOutlookSaveDraftReactor",
			"MicrosoftOutlookSaveReplyDraftReactor", "MicrosoftTeamsDownloadFileReactor",
			"MicrosoftTeamsDownloadMessageAttachmentReactor", "MicrosoftTeamsGetChannelMessageReactor",
			"MicrosoftTeamsGetChatMessageReactor", "MicrosoftTeamsGetChatReactor",
			"MicrosoftTeamsListChannelMessagesReactor", "MicrosoftTeamsListChannelsReactor",
			"MicrosoftTeamsListChatMessagesReactor", "MicrosoftTeamsListChatsReactor", "MicrosoftTeamsListFilesReactor",
			"MicrosoftTeamsListTeamsReactor", "MicrosoftTeamsSearchMessagesReactor", "MicrosoftTodoListListsReactor",
			"SalesforceObjectSchemaReactor", "SalesforceRecordByIdReactor", "SalesforceSoqlQueryReactor",
			"SalesforceSoslSearchReactor", "ServiceNowListTablesReactor", "ServiceNowRetrieveRecordsReactor",
			"ServiceNowRetrieveSingleRecordReactor", "ServiceNowTableMetadataReactor",
			"SurveyMonkeyListSurveysReactor");

	private static List<Class<?>> reactors() {
		return ConnectorReactorRunner.reactors(AbstractReactor.class);
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("reactors")
	void aToolAsksTheUserFirstUnlessItIsListed(Class<?> type) throws Exception {
		MCPExecution expected = RUNS_RIGHT_AWAY.contains(type.getSimpleName()) ? MCPExecution.AUTO : MCPExecution.ASK;

		assertEquals(expected.getValue(), ConnectorReactorRunner.create(type).asMcpTool().getJSONObject("_meta")
				.getString(MCPUtility.SMSS_MCP_EXECUTION));
	}

	@Test
	void everyListedToolExists() {
		Set<String> unknown = new TreeSet<>(RUNS_RIGHT_AWAY);
		unknown.removeAll(reactors().stream().map(Class::getSimpleName).collect(Collectors.toSet()));

		assertTrue(unknown.isEmpty(), unknown::toString);
	}
}
