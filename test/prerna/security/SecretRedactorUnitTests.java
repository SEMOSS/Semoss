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
package prerna.security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonObject;

import prerna.security.SecretValueFinder.SecretValue;
import prerna.usertracking.AuditSanitizer;

class SecretRedactorUnitTests {

	private static final String OPENAI_KEY = "sk-live-9f8e7d6c5b4a3f2e1d0c";
	private static final String REDACTED = AuditSanitizer.REDACTED;

	private final List<String> owners = new ArrayList<>();

	@AfterEach
	void forgetRecordedSecrets() {
		this.owners.forEach(SecretRedactor::forgetSecrets);
	}

	@Test
	void theCloudIdentifiersAreRemovedFromErrorText() {
		assertEquals("User: " + REDACTED + " is not authorized in account " + REDACTED, SecretRedactor.redactError(
				"User: arn:aws:iam::111122223333:user/ExampleUser is not authorized in account 111122223333"));
	}

	@Test
	void aRecordedValueIsRemovedFromErrorText() {
		record("model-one", "OPEN_AI_KEY", OPENAI_KEY);

		assertEquals("upstream rejected " + REDACTED + " with 401",
				SecretRedactor.redactError("upstream rejected " + OPENAI_KEY + " with 401"));
	}

	@Test
	void aTracebackQuotingTheFilledInitScriptLosesTheKey() {
		record("model-four", "OPEN_AI_KEY", OPENAI_KEY);

		String redacted = SecretRedactor
				.redactError("SyntaxError: client = OpenAI(api_key='" + OPENAI_KEY + "', base_url='https://gw'");

		assertFalse(redacted.contains(OPENAI_KEY), redacted);
		assertTrue(redacted.contains("base_url='https://gw'"), redacted);
	}

	@Test
	void theValueIsFoundInWhateverWordsSurroundIt() {
		record("model-two", "API_KEY", OPENAI_KEY);

		assertFalse(SecretRedactor.redactError("upstream said: no access for " + OPENAI_KEY + " today")
				.contains(OPENAI_KEY));
	}

	@Test
	void jsonEscapedAndUrlEncodedFormsAreRemovedToo() {
		String password = "p@ss\"word/with spaces";
		record("database-one", "PASSWORD", password);

		String jsonEscaped = "{\"detail\":\"login failed for p@ss\\\"word/with spaces\"}";
		String urlEncoded = "GET /login?pw=" + URLEncoder.encode(password, StandardCharsets.UTF_8) + " failed";

		assertFalse(SecretRedactor.redactError(jsonEscaped).contains("word/with spaces"));
		assertFalse(
				SecretRedactor.redactError(urlEncoded).contains(URLEncoder.encode(password, StandardCharsets.UTF_8)));
	}

	@Test
	void theTokenInABearerValueIsRemovedOnItsOwn() {
		record("function-one", "AUTH_TOKEN", "Bearer abcdef0123456789");

		assertEquals("token " + REDACTED + " expired", SecretRedactor.redactError("token abcdef0123456789 expired"));
	}

	@Test
	void secretValuesInsideAJsonSettingAreRemoved() {
		record("rest-one", "HEADERS",
				"{\"Authorization\":\"Bearer zyxwvutsrq9876543210\",\"Content-Type\":\"application/json\"}");

		String redacted = SecretRedactor.redactError("401 for token zyxwvutsrq9876543210 sent as application/json");

		assertFalse(redacted.contains("zyxwvutsrq9876543210"));
		assertTrue(redacted.contains("application/json"), redacted);
	}

	@Test
	void valuesUnderKeysThatAreNotSecretAreNotRecorded() {
		record("database-two", "CONNECTION_URL", "jdbc-free-host.internal:5432/claims");

		assertEquals("could not reach jdbc-free-host.internal:5432/claims",
				SecretRedactor.redactError("could not reach jdbc-free-host.internal:5432/claims"));
	}

	@Test
	void shortValuesAreNotReplacedOnSight() {
		record("database-three", "PASSWORD", "admin");

		assertEquals("user admin was not found", SecretRedactor.redactError("user admin was not found"));
		assertEquals("login failed with password=" + REDACTED,
				SecretRedactor.redactError("login failed with password=admin"));
	}

	@Test
	void secretShapesAreRemovedWithoutBeingRecorded() {
		String redacted = SecretRedactor.redactError(
				"failed jdbc:postgresql://db:5432/app?password=x with Authorization: Bearer abc.def.ghi at "
						+ "https://svc:hunter22@api.example.com/v1");

		assertFalse(redacted.contains("jdbc:postgresql"));
		assertFalse(redacted.contains("abc.def.ghi"));
		assertFalse(redacted.contains("hunter22"));
	}

	@Test
	void textWithoutSecretsComesBackAsTheSameString() {
		String error = "Model engine 1234 does not exist";

		assertSame(error, SecretRedactor.redactError(error));
		assertNull(SecretRedactor.redactError(null));
		assertEquals("", SecretRedactor.redactError(""));
	}

	@Test
	void errorMapsAndListsAreCopiedWithTheirTextRedacted() {
		record("model-three", "OPEN_AI_KEY", OPENAI_KEY);
		Map<String, Object> details = new HashMap<>();
		details.put("errorMessage", "rejected " + OPENAI_KEY);
		details.put("code", 401);
		details.put("token", "anything");
		details.put("steps", List.of("first", "then " + OPENAI_KEY));

		Object redacted = SecretRedactor.redactErrorValue(details);

		Map<?, ?> map = (Map<?, ?>) redacted;
		assertEquals("rejected " + REDACTED, map.get("errorMessage"));
		assertEquals(401, map.get("code"));
		assertEquals(REDACTED, map.get("token"));
		assertEquals(List.of("first", "then " + REDACTED), map.get("steps"));
		assertEquals("rejected " + OPENAI_KEY, details.get("errorMessage"));
	}

	@Test
	void valuesWithoutSecretsComeBackAsTheSameObject() {
		Map<String, Object> details = Map.of("errorMessage", "plain failure", "code", 500);
		List<Object> list = List.of("plain", 1);

		assertSame(details, SecretRedactor.redactErrorValue(details));
		assertSame(list, SecretRedactor.redactErrorValue(list));
		assertEquals(42, SecretRedactor.redactErrorValue(42));
		assertNull(SecretRedactor.redactErrorValue(null));
	}

	@Test
	void forgettingAnOwnerKeepsAValueAnotherOwnerShares() {
		record("model-shared-a", "OPEN_AI_KEY", OPENAI_KEY);
		record("model-shared-b", "OPEN_AI_KEY", OPENAI_KEY);

		SecretRedactor.forgetSecrets("model-shared-a");
		assertFalse(SecretRedactor.redactError("key " + OPENAI_KEY).contains(OPENAI_KEY));

		SecretRedactor.forgetSecrets("model-shared-b");
		assertTrue(SecretRedactor.redactError("key " + OPENAI_KEY).contains(OPENAI_KEY));
	}

	@Test
	void recordingAgainAddsToWhatTheOwnerRecorded() {
		record("multi-connection", "1_PASSWORD", "firstConnectionSecret");
		record("multi-connection", "2_PASSWORD", "secondConnectionSecret");

		String redacted = SecretRedactor.redactError("firstConnectionSecret and secondConnectionSecret");

		assertEquals(REDACTED + " and " + REDACTED, redacted);
	}

	@Test
	void anEscapedSecretKeyInsideAnErrorMasksOnlyItsValue() {
		String error = "tool failed: {\\\"pass\\\":false,\\\"token\\\":\\\"abc123\\\",\\\"detail\\\":\\\"timeout\\\"}";

		String redacted = SecretRedactor.redactError(error);

		assertFalse(redacted.contains("abc123"), redacted);
		assertTrue(redacted.contains("\\\"detail\\\":\\\"timeout\\\""), redacted);
		assertTrue(redacted.startsWith("tool failed: "), redacted);
	}

	@Test
	void aSecretQuotedInTheErrorOfAProviderIsRedacted() {
		assertEquals("{\"detail\":\"login failed with password=" + REDACTED + "\",\"code\":401}",
				SecretRedactor.redactError("{\"detail\":\"login failed with password=abc123\",\"code\":401}"));
		assertEquals("ValueError: bad config {'api_key': '" + REDACTED + "', 'region': 'east'}",
				SecretRedactor.redactError("ValueError: bad config {'api_key': 'abc123', 'region': 'east'}"));
		assertEquals("{\"headers\":\"" + REDACTED + "\",\"status\":403}", SecretRedactor
				.redactError("{\"headers\":{\"X-Vendor\":\"abc123\",\"Accept\":\"json\"},\"status\":403}"));
	}

	@Test
	void aRecordedTokenInAHeaderLeavesOneMask() {
		record("rest-three", "AUTH_TOKEN", "opaque-token-value");

		assertEquals("sent Authorization: " + REDACTED + " and got 401",
				SecretRedactor.redactError("sent Authorization: Basic opaque-token-value and got 401"));
	}

	@Test
	void aTokenResponseOfAnySizeIsRedacted() {
		String response = "{\"access_token\":\"" + "A".repeat(100_000) + "\",\"token_type\":\"Bearer\"}";

		assertEquals("{\"access_token\":\"" + REDACTED + "\",\"token_type\":\"Bearer\"}",
				SecretRedactor.redactError(response));
	}

	@Test
	void valuesUnderHeaderNamesEndingInKeyAreRecorded() {
		record("rest-two", "HEADERS",
				"{\"Ocp-Apim-Subscription-Key\":\"abcd1234efgh\",\"Accept\":\"application/json\"}");

		String redacted = SecretRedactor.redactError("401 for subscription abcd1234efgh as application/json");

		assertFalse(redacted.contains("abcd1234efgh"), redacted);
		assertTrue(redacted.contains("application/json"), redacted);
	}

	@Test
	void aListUnderASecretLookingKeyIsRedactedItemByItem() {
		record("model-five", "OPEN_AI_KEY", OPENAI_KEY);
		Map<String, Object> details = new HashMap<>();
		details.put("headers", List.of("Name", "Amount", OPENAI_KEY));

		Map<?, ?> redacted = (Map<?, ?>) SecretRedactor.redactErrorValue(details);

		assertEquals(List.of("Name", "Amount", REDACTED), redacted.get("headers"));
	}

	@Test
	void arraysAndGsonJsonAreRedacted() {
		record("model-six", "OPEN_AI_KEY", OPENAI_KEY);
		JsonObject json = new JsonObject();
		json.addProperty("message", "rejected " + OPENAI_KEY);
		json.addProperty("token", "anything");
		json.addProperty("code", 401);

		List<?> array = (List<?>) SecretRedactor.redactErrorValue(new Object[] { "failed", "key " + OPENAI_KEY });
		JsonObject redactedJson = (JsonObject) SecretRedactor.redactErrorValue(json);

		assertEquals(List.of("failed", "key " + REDACTED), array);
		assertEquals("rejected " + REDACTED, redactedJson.get("message").getAsString());
		assertEquals(REDACTED, redactedJson.get("token").getAsString());
		assertEquals(401, redactedJson.get("code").getAsInt());
		assertEquals("rejected " + OPENAI_KEY, json.get("message").getAsString());
	}

	@Test
	void aSharePointDownloadUrlLosesItsSignatureAndKeepsItsAddress() {
		String error = "GET request to https://contoso.sharepoint.com/_layouts/15/download.aspx?UniqueId=abc"
				+ "&tempauth=v1.c2hhcmVwb2ludC1zaWduYXR1cmU&ApiVersion=2.0 returned HTTP 403";

		assertEquals("GET request to https://contoso.sharepoint.com/_layouts/15/download.aspx?UniqueId=abc"
				+ "&tempauth=" + REDACTED + "&ApiVersion=2.0 returned HTTP 403", SecretRedactor.redactError(error));
	}

	@Test
	void aSecretThatIsTheFirstParameterOfAUrlIsRedacted() {
		assertEquals("GET request to https://example.com/download?tempauth=" + REDACTED + "&chunk=1 failed",
				SecretRedactor.redactError(
						"GET request to https://example.com/download?tempauth=v1.abcdefgh&chunk=1 failed"));
		assertEquals("Failed to execute GET request to http://localhost:8080/x?access_token=" + REDACTED, SecretRedactor
				.redactError("Failed to execute GET request to http://localhost:8080/x?access_token=opaque123"));
	}

	@Test
	void aJsonWebTokenOnItsOwnIsRedacted() {
		String token = "eyJhbGciOiJub25lIn0.eyJzdWIiOiJ0ZXN0LXVzZXIifQ.c2lnbmF0dXJlLXZhbHVl";

		assertEquals("the session " + REDACTED + " expired",
				SecretRedactor.redactError("the session " + token + " expired"));
		assertEquals("https://outlook.office.com/api/v2.0/AttachmentSessions('1')?authtoken=" + REDACTED, SecretRedactor
				.redactError("https://outlook.office.com/api/v2.0/AttachmentSessions('1')?authtoken=" + token));
	}

	@Test
	void aPagingTokenThatIsTheFirstParameterIsRedactedToo() {
		assertEquals(
				"GET request to https://graph.microsoft.com/v1.0/me/messages?$skiptoken=" + REDACTED + "&$top=5 failed",
				SecretRedactor.redactError(
						"GET request to https://graph.microsoft.com/v1.0/me/messages?$skiptoken=abc123&$top=5 failed"));
	}

	@Test
	void aSecretInUrlInsideEscapedJsonKeepsTheEscapedQuote() {
		assertEquals("{\"url\":\"https://x/f?tempauth=" + REDACTED + "\\\"}",
				SecretRedactor.redactError("{\"url\":\"https://x/f?tempauth=abc\\\"}"));
	}

	@Test
	void aGraphErrorWithoutTokensIsLeftAlone() {
		String error = "GET request to https://graph.microsoft.com/v1.0/me/messages?$select=id,subject returned "
				+ "HTTP 404. Response body: {\"error\":{\"code\":\"ErrorItemNotFound\"}}";

		assertSame(error, SecretRedactor.redactError(error));
	}

	@Test
	void thePasswordInAUrlSettingIsRecordedAndItsAddressIsNot() {
		record("database-four", "CONNECTION_URL", "jdbc:mariadb://bob:pass-in-url@db.internal:3306/claims");

		assertEquals("Incorrect port value : " + REDACTED + "@db.internal",
				SecretRedactor.redactError("Incorrect port value : pass-in-url@db.internal"));
	}

	@Test
	void recordedValuesAreFoundWhereTheyStandInTheText() {
		record("model-seven", "OPEN_AI_KEY", OPENAI_KEY);

		assertEquals(List.of(new SecretValue(9, 9 + OPENAI_KEY.length())),
				SecretRedactor.findRecordedSecrets("rejected " + OPENAI_KEY));
	}

	@Test
	void aPasswordThatIsItselfAKeyWordHidesNoOtherSecret() {
		record("db-eight", "PASSWORD", "password");
		record("db-nine", "PASSWORD", "https://");

		String scrubbed = SecretRedactor.redactError("password=hunter22 at https://svc:hunter33@host");

		assertFalse(scrubbed.contains("hunter22"), scrubbed);
		assertFalse(scrubbed.contains("hunter33"), scrubbed);
	}

	private void record(String owner, String key, String value) {
		this.owners.add(owner);
		Properties properties = new Properties();
		properties.setProperty("ENGINE", owner);
		properties.setProperty(key, value);
		SecretRedactor.recordSecrets(owner, properties);
	}
}
