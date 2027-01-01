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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.javatuples.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.SecurityUserUtils;
import prerna.engine.impl.function.mail.engine.SMTPFunctionEngine;

class EmailUtilityUnitTests {

	private static final String[] TO = { "to@example.com" };
	private static final String[] CC = { "cc@example.com" };
	private static final String[] BCC = { "bcc@example.com" };
	private static final String[] ATTACHMENTS = { "report.txt" };
	private static final EmailUtility.EmailMetadata METADATA = new EmailUtility.EmailMetadata(TO, CC, BCC,
			"from@example.com", "subject", "body", true, ATTACHMENTS);

	@Test
	void providerDeliveryReturnsItsResult() throws Exception {
		String result = EmailUtility.sendEmail(() -> "provider-result", METADATA);

		assertEquals("provider-result", result);
	}

	@Test
	void anEmailSaysWhenAccessEndsInUtc() {
		assertEquals("March 31, 2027 at 3:59 AM UTC", EmailUtility.describeAccessEnd("2027-03-31T03:59:59Z"));
		assertEquals("January 1, 2099 at 12:00 AM UTC", EmailUtility.describeAccessEnd("2099-01-01T00:00Z"));
	}

	@Test
	void anEmailSaysThatAccessWithNoEndDateNeverEnds() {
		assertEquals("Never", EmailUtility.describeAccessEnd(null));
	}

	@Test
	void anApprovalIsSentToTheOwnersAndTheRequesterWhoHaveAnEmail(@TempDir Path templates) throws Exception {
		String jane = "jane@example.com";
		String owner = "owner@example.com";

		assertEquals(List.of(List.of(owner, jane)), approvalsSent(templates, List.of(owner), jane));
		// the requester is an owner too, and is written to once
		assertEquals(List.of(List.of(jane)), approvalsSent(templates, List.of(jane), jane));
		// no owner has an email
		assertEquals(List.of(List.of(jane)), approvalsSent(templates, List.of(), jane));
		// the requester has none
		assertEquals(List.of(List.of(owner)), approvalsSent(templates, List.of(owner), null));
		assertEquals(List.of(List.of(owner)), approvalsSent(templates, List.of(owner), " "));
		// nobody has one, so nothing is sent
		assertEquals(List.of(), approvalsSent(templates, List.of(), null));
	}

	/**
	 * Approves a request on a project and on an engine, which are told alike, with
	 * a mail server that only records who it is given.
	 *
	 * @param templates the folder of the email templates
	 * @param owners    the emails of the owners who have one
	 * @param requester the requester's email, or null for none
	 * @return the recipients of each email sent for one of the two approvals
	 */
	private static List<List<String>> approvalsSent(Path templates, List<String> owners, String requester)
			throws Exception {
		Files.writeString(templates.resolve("projectAccessApproval.html"), "Access was approved");
		Files.writeString(templates.resolve("engineAccessApproval.html"), "Access was approved");
		AccessToken token = new AccessToken();
		token.setId("admin");
		token.setProvider(AuthProvider.NATIVE);
		User approver = new User();
		approver.setAccessToken(token);
		Pair<String, String> person = Pair.with("jane", "NATIVE");

		List<List<String>> sent = new ArrayList<>();
		SMTPFunctionEngine mail = mock(SMTPFunctionEngine.class);
		when(mail.sendEmail(any(), any(), any(), any(), any(), any(), anyBoolean(), any())).thenAnswer(email -> {
			sent.add(Arrays.asList(email.<String[]>getArgument(0)));
			return true;
		});
		SocialPropertiesUtil settings = mock(SocialPropertiesUtil.class);
		when(settings.getSmtpEngine()).thenReturn(mail);
		when(settings.getEmailStaticProps()).thenAnswer(read -> new HashMap<>());

		try (MockedStatic<SocialPropertiesUtil> social = mockStatic(SocialPropertiesUtil.class);
				MockedStatic<Utility> utility = mockStatic(Utility.class);
				MockedStatic<SecurityUserUtils> users = mockStatic(SecurityUserUtils.class);
				MockedStatic<SecurityProjectUtils> projects = mockStatic(SecurityProjectUtils.class);
				MockedStatic<SecurityEngineUtils> engines = mockStatic(SecurityEngineUtils.class)) {
			social.when(SocialPropertiesUtil::getInstance).thenReturn(settings);
			utility.when(() -> Utility.getDIHelperProperty(Constants.EMAIL_TEMPLATES)).thenReturn(templates.toString());
			users.when(() -> SecurityUserUtils.getNamesAndEmails(List.of(person)))
					.thenReturn(Map.of(person, new String[] { null, requester }));
			projects.when(() -> SecurityProjectUtils.getProjectOwners("project-1")).thenReturn(new ArrayList<>(owners));
			projects.when(() -> SecurityProjectUtils.getProjectAliasForId("project-1")).thenReturn("Sales");
			engines.when(() -> SecurityEngineUtils.getEngineOwners("engine-1")).thenReturn(new ArrayList<>(owners));
			engines.when(() -> SecurityEngineUtils.getEngineAliasForId("engine-1")).thenReturn("Orders");

			EmailUtility.sendAccessRequestApprovalEmailNotification(approver, "jane", "NATIVE", "project-1", "EDIT",
					null, EmailUtility.RESOURCE_TYPE.PROJECT);
			List<List<String>> forTheProject = List.copyOf(sent);
			sent.clear();
			EmailUtility.sendAccessRequestApprovalEmailNotification(approver, "jane", "NATIVE", "engine-1", "EDIT",
					null, EmailUtility.RESOURCE_TYPE.ENGINE);
			assertEquals(forTheProject, sent);
		}
		return sent;
	}

	@Test
	void metadataDefensivelyCopiesArrays() {
		String original = METADATA.toRecipients()[0];
		TO[0] = "changed@example.com";

		assertEquals(original, METADATA.toRecipients()[0]);
		TO[0] = original;
	}

	@Test
	void providerDeliveryRethrowsProviderFailure() {
		Exception failure = new Exception("provider failed");
		Exception thrown = assertThrows(Exception.class, () -> EmailUtility.sendEmail(() -> {
			throw failure;
		}, METADATA));

		assertSame(failure, thrown);
	}
}
