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
package prerna.usertracking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTimeout;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.Test;

import prerna.security.SecretRedactor;

class AuditSanitizerUnitTests {

	private static final String REDACTED = AuditSanitizer.REDACTED;
	private static final String JWT = "eyJhbGciOiJub25lIn0.eyJzdWIiOiJ0ZXN0LXVzZXIifQ.c2lnbmF0dXJl";
	// a Bedrock refusal, with the example account id of the AWS documentation
	private static final String DENIED = "User: arn:aws:iam::111122223333:user/ExampleUser is not authorized to "
			+ "perform: bedrock:InvokeModel on resource: "
			+ "arn:aws:bedrock:us-east-1::foundation-model/amazon.titan-embed-text-v2:0 with an explicit deny in a "
			+ "service control policy: arn:aws:organizations::111122223333:policy/o-a1b2c3d4e5/"
			+ "service_control_policy/p-a1b2c3d4";

	@Test
	void auditTextWithASecretInNestedJsonIsLeftOutWhole() {
		String text = "failed: {\\\"token\\\":\\\"abc\\\",\\\"detail\\\":\\\"timeout\\\"}";

		assertEquals(REDACTED, AuditSanitizer.scrubText(text));
		assertEquals("failed: {\\\"token\\\":\\\"" + REDACTED + "\\\",\\\"detail\\\":\\\"timeout\\\"}",
				AuditSanitizer.scrubErrorText(text));
	}

	@Test
	void nestedJsonWithoutASecretStaysInTheAuditTrail() {
		String text = "failed: {\\\"code\\\":\\\"abc\\\",\\\"token\\\":null}";

		assertEquals(text, AuditSanitizer.scrubText(text));
	}

	@Test
	void aPrivateKeyIsRemovedEvenWhenItIsCutShort() {
		assertEquals("key " + REDACTED + " end", AuditSanitizer
				.scrubText("key -----BEGIN RSA PRIVATE KEY-----\nMIIE\nabc\n-----END RSA PRIVATE KEY----- end"));
		assertEquals("key " + REDACTED, AuditSanitizer.scrubText("key -----BEGIN PRIVATE KEY-----\nMIIE\nabc"));
	}

	@Test
	void aJsonWebTokenIsRemovedAndTheTextJoinedToItStays() {
		assertEquals("the " + REDACTED + " expired", AuditSanitizer.scrubText("the " + JWT + " expired"));
		assertEquals("the session-" + REDACTED + " expired",
				AuditSanitizer.scrubText("the session-" + JWT + " expired"));
	}

	@Test
	void theSignInInAUrlIsRemovedAndItsAddressStays() {
		assertEquals("could not reach https://" + REDACTED + "@api.example.com/v1",
				AuditSanitizer.scrubText("could not reach https://svc:hunter22@api.example.com/v1"));
		assertSame("https://api.example.com:8443/v1", AuditSanitizer.scrubText("https://api.example.com:8443/v1"));
	}

	@Test
	void aRecordedSecretIsRemovedFromEveryPartOfTheAuditTrail() {
		Properties settings = new Properties();
		settings.setProperty("API_KEY", "zq9xwv7kplm2");
		SecretRedactor.recordSecrets("audited-engine", settings);
		try {
			assertEquals("rejected " + REDACTED, AuditSanitizer.scrubText("rejected zq9xwv7kplm2"));
			assertEquals("rejected " + REDACTED, AuditSanitizer.sanitizeMessage("rejected zq9xwv7kplm2"));
			assertEquals("{\"note\":\"uses " + REDACTED + "\"}",
					AuditSanitizer.toSanitizedJson(Map.of("note", "uses zq9xwv7kplm2")));
		} finally {
			SecretRedactor.forgetSecrets("audited-engine");
		}
	}

	@Test
	void errorTextLeavesOutTheAwsUsersResourcesAndPolicies() {
		assertEquals(
				"User: " + REDACTED + " is not authorized to perform: bedrock:InvokeModel on resource: " + REDACTED
						+ " with an explicit deny in a service control policy: " + REDACTED,
				AuditSanitizer.scrubErrorText(DENIED));
	}

	@Test
	void theAuditTrailKeepsTheCloudIdentifiers() {
		assertEquals(DENIED, AuditSanitizer.scrubText(DENIED));
	}

	@Test
	void anAccountIdAndAnArnOfAnyPartitionAreLeftOutOfErrorText() {
		assertEquals("account " + REDACTED + " has no access",
				AuditSanitizer.scrubErrorText("account 111122223333 has no access"));
		assertEquals("assume " + REDACTED + ", then retry",
				AuditSanitizer.scrubErrorText("assume arn:aws-us-gov:iam::111122223333:role/Admin, then retry"));
	}

	@Test
	void anArnInEscapedJsonEndsAtTheEscapedQuote() {
		assertEquals("failed: {\\\"message\\\":\\\"denied for " + REDACTED + "\\\"}", AuditSanitizer
				.scrubErrorText("failed: {\\\"message\\\":\\\"denied for arn:aws:iam::111122223333:user/A\\\"}"));
	}

	@Test
	void numbersThatAreNotAccountIdsStayInErrorText() {
		String text = "request 0193f5d2-7c1a-7b3e-9f00-123456789012 took 1734567890123 ms for 11112222333 rows";

		assertEquals(text, AuditSanitizer.scrubErrorText(text));
	}

	@Test
	void aMessageStopsAtTheFirstStackFrame() {
		assertEquals("failed to open", AuditSanitizer
				.sanitizeMessage("failed\nto open\r\n\n\tat prerna.Engine.open(Engine.java:1)\n\tat prerna.Main"));
	}

	@Test
	void textOfAnySizeIsReadInFull() {
		int size = 1_000_000;
		List<String> repeated = List.of("a", "a-", "\\", "\n", "eyJ-", "eyJaaaaaaaa.", "a://b:",
				"-----BEGIN PRIVATE KEY-----", "bearer ", "jdbc:oracle:a:", "arn:aws:", "1");

		assertTimeout(Duration.ofSeconds(20), () -> {
			for (String part : repeated) {
				String text = part.repeat(size / part.length()) + " password=hunter22";
				assertFalse(AuditSanitizer.scrubErrorText(text).contains("hunter22"), part);
				AuditSanitizer.sanitizeMessage(text);
			}
		});
	}
}
