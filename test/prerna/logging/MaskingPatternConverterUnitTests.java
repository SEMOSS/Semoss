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
package prerna.logging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.impl.Log4jLogEvent;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.apache.logging.log4j.message.SimpleMessage;
import org.junit.jupiter.api.Test;

import prerna.security.SecretRedactor;
import prerna.util.Constants;

class MaskingPatternConverterUnitTests {

	private static final String MASK = Constants.SENSITIVE_INFO_MASK;

	@Test
	void masksAssignmentsWithASecretKey() {
		assertEquals("CreateEngine(OPEN_AI_KEY=" + MASK + ", MODEL=gpt)",
				MaskingPatternConverter.mask("CreateEngine(OPEN_AI_KEY=\"sk-abc\", MODEL=gpt)"));
		assertEquals("smtp SMTP_PASSWORD = " + MASK, MaskingPatternConverter.mask("smtp SMTP_PASSWORD = hunter2"));
	}

	@Test
	void masksJsonPropertiesWithASecretKey() {
		assertEquals("{\"clientSecret\":\"" + MASK + "\",\"clientId\":\"abc\"}",
				MaskingPatternConverter.mask("{\"clientSecret\":\"s3cr3t\",\"clientId\":\"abc\"}"));
	}

	@Test
	void masksTheTokensOfATokenResponse() {
		String masked = MaskingPatternConverter.mask("Request response = {\"access_token\":\"opaque-access\","
				+ "\"id_token\":\"opaque-id\",\"refresh_token\":\"opaque-refresh\",\"expires_in\":3600}");

		assertFalse(masked.contains("opaque-"), masked);
		assertTrue(masked.contains("\"access_token\":\"" + MASK + "\""), masked);
		assertTrue(masked.contains("\"expires_in\":3600"), masked);
	}

	@Test
	void masksQueryParametersWithASecretKeyAndKeepsTheRest() {
		assertEquals("GET /hook?api_key=" + MASK + "&user=bob",
				MaskingPatternConverter.mask("GET /hook?api_key=abc123&user=bob"));
		assertEquals("jdbc:sqlserver://db;user=a?password=" + MASK + "&ssl=true",
				MaskingPatternConverter.mask("jdbc:sqlserver://db;user=a?password=x&ssl=true"));
	}

	@Test
	void masksASecretInAListOfAssignments() {
		assertEquals("jdbc:athena://AwsRegion=us-east-1;User=AKIA;Password=" + MASK, MaskingPatternConverter
				.mask("jdbc:athena://AwsRegion=us-east-1;User=AKIA;Password=wJalr;XUt/nFE;Schema=default"));
		assertEquals("url=jdbc:sqlserver://db;encrypt=true;password=" + MASK + ", retries=2",
				MaskingPatternConverter.mask("url=jdbc:sqlserver://db;encrypt=true;password=x, retries=2"));
	}

	@Test
	void keepsTheCloudIdentifiersForWhoeverFixesTheAccess() {
		String denied = "User: arn:aws:iam::111122223333:user/ExampleUser is not authorized to perform: "
				+ "bedrock:InvokeModel in account 111122223333";

		assertEquals(denied, MaskingPatternConverter.mask(denied));
	}

	@Test
	void masksAPixelValueWithSpacesWhole() {
		assertEquals("Login(password=" + MASK + ", user=[\"a\"]);",
				MaskingPatternConverter.mask("Login(password=[\"two words\"], user=[\"a\"]);"));
		assertEquals("Login(password=" + MASK + ", user=\"a\");",
				MaskingPatternConverter.mask("Login(password=\"two words\", user=\"a\");"));
	}

	@Test
	void masksPythonNestedAndCutShortJson() {
		assertEquals("settings {'api_key': '" + MASK + "', 'region': 'east'}",
				MaskingPatternConverter.mask("settings {'api_key': 'abc', 'region': 'east'}"));
		assertEquals("{\"body\":\"{\\\"token\\\":\\\"" + MASK + "\\\",\\\"id\\\":1}\"}",
				MaskingPatternConverter.mask("{\"body\":\"{\\\"token\\\":\\\"abc\\\",\\\"id\\\":1}\"}"));
		assertEquals("reply {\"refresh_token\":\"" + MASK + "\"",
				MaskingPatternConverter.mask("reply {\"refresh_token\":\"abc"));
	}

	@Test
	void leavesSentencesAndFlagsReadable() {
		String message = "unexpected token: FROM, reset password: user asked, {\"hasMore\":true,\"token\":null}";

		assertEquals(message, MaskingPatternConverter.mask(message));
	}

	@Test
	void leavesValuesUnderOtherKeys() {
		String message = "Opened engine ENGINE=abc with MAX_TOKENS=1000 and \"model\":\"gpt\"";

		assertEquals(message, MaskingPatternConverter.mask(message));
	}

	@Test
	void masksTheValuesEnginesRecordedInAnyWording() {
		Properties settings = new Properties();
		settings.setProperty("API_KEY", "opaque-key-1234");
		SecretRedactor.recordSecrets("logged-engine", settings);
		try {
			assertEquals("upstream has no access for " + MASK + " today",
					MaskingPatternConverter.mask("upstream has no access for opaque-key-1234 today"));
		} finally {
			SecretRedactor.forgetSecrets("logged-engine");
		}
	}

	@Test
	void aRecordedValueThatIsAKeyWordHidesNoOtherSecret() {
		Properties settings = new Properties();
		settings.setProperty("PASSWORD", "password");
		settings.setProperty("SECRET_KEY", "https://");
		SecretRedactor.recordSecrets("logged-engine", settings);
		try {
			String masked = MaskingPatternConverter.mask("password=hunter22 at https://svc:hunter33@host");

			assertFalse(masked.contains("hunter22"), masked);
			assertFalse(masked.contains("hunter33"), masked);
		} finally {
			SecretRedactor.forgetSecrets("logged-engine");
		}
	}

	@Test
	void masksSecretsWithNoKeyNextToThem() {
		assertEquals("calling https://" + MASK + "@api.example.com/v1",
				MaskingPatternConverter.mask("calling https://svc:hunter22@api.example.com/v1"));
		assertEquals("sent Bearer " + MASK + " twice", MaskingPatternConverter.mask("sent Bearer abc.def-123 twice"));
		assertEquals("token " + MASK + " expired",
				MaskingPatternConverter.mask("token eyJhbGciOiJub25lIn0.eyJzdWIiOiJ0ZXN0In0.c2lnbmF0dXJl expired"));
	}

	@Test
	void masksTheStackTraceAndWritesItOnce() {
		IOException cause = new IOException("refused jdbc:sqlserver://db1;user=app;password=hunter22");
		RuntimeException error = new RuntimeException("could not open the engine", cause);
		error.addSuppressed(new IllegalStateException("close failed for https://svc:hunter22@host"));

		String logged = logged("failed", error);

		assertFalse(logged.contains("hunter22"), logged);
		assertTrue(
				logged.startsWith("failed" + System.lineSeparator()
						+ "java.lang.RuntimeException: could not open the engine" + System.lineSeparator() + "\tat "),
				logged);
		assertTrue(logged.contains("Suppressed: java.lang.IllegalStateException: close failed for https://" + MASK),
				logged);
		assertTrue(
				logged.contains(
						"Caused by: java.io.IOException: refused jdbc:sqlserver://db1;user=app;password=" + MASK),
				logged);
		assertEquals(logged.indexOf("java.lang.RuntimeException: "), logged.lastIndexOf("java.lang.RuntimeException: "),
				logged);
	}

	@Test
	void aSecretWithNoEndHidesNoLineOfTheStackTrace() {
		Exception error = new IOException("bad body {\"password\":\"hunter22");

		String logged = logged("failed", error);

		assertFalse(logged.contains("hunter22"), logged);
		for (StackTraceElement line : error.getStackTrace()) {
			assertTrue(logged.contains("\tat " + line), logged);
		}
	}

	@Test
	void writesAnExceptionWhoseCausesFormALoop() {
		RuntimeException first = new RuntimeException("first");
		RuntimeException second = new RuntimeException("second", first);
		first.initCause(second);

		String logged = logged("failed", first);

		assertTrue(logged.contains("Caused by: java.lang.RuntimeException: second"), logged);
	}

	@Test
	void masksOnlyDigitalTwinPicturesInBothOriginalAndParsedPixels() {
		String original = "Pixel >>> META | WorkGenerateTwinAvatar(variant=[2], stage=[\"body\"], "
				+ "reference=[\"a++B//==\"], mood=[\"warm\"]);";
		assertEquals(original.replace("a++B//==", MASK), MaskingPatternConverter.mask(original));
		String parsed = "Error executing pixel step 'WorkSaveTwinStudio ( headshot = [ \"aA==\" ] , "
				+ "body = [ \"/AA+7A=\" ] , mood = [ \"calm\" ] ) ; '";
		assertEquals(parsed.replace("aA==", MASK).replace("/AA+7A=", MASK), MaskingPatternConverter.mask(parsed));
	}

	@Test
	void aBatchLeavesOtherBodiesAloneEvenWithQuotedParenthesesAndCommas() {
		String batch = "SendMail(body=[\"hello\"]); WorkSaveMainTwin(name=[\"Robin (\\\"A\\\"), body=kept\"], "
				+ "image=[\"foo++/\"]); WorkGenerateTwinAvatar(reference='bar+/'); "
				+ "WorkSaveMainTwin(image=[\"\"]); Other(image='ok', body='fine'); password=remove";
		assertEquals(batch.replace("foo++/", MASK).replace("bar+/", MASK).replace("remove", MASK),
				MaskingPatternConverter.mask(batch));
		String unrelated = "OtherWorkSaveTwinStudio(body='kept'); WorkGetTwinStudio(); image=header";
		assertEquals(unrelated, MaskingPatternConverter.mask(unrelated));
	}

	@Test
	void masksBothPicturesAtTheirMaximumSizesWithoutBacktracking() {
		String message = "WorkSaveTwinStudio(headshot=[\"" + "A".repeat(1_400_000) + "\"], body=[\""
				+ "AA+/".repeat(800_000) + "\"]);";
		String masked = assertTimeout(Duration.ofSeconds(5), () -> MaskingPatternConverter.mask(message));
		assertEquals("WorkSaveTwinStudio(headshot=[\"" + MASK + "\"], body=[\"" + MASK + "\"]);", masked);
	}

	@Test
	void serverLogRowsMaskTheSamePicturesWithoutAPatternLayout() {
		ServerLogsJDBCAppender appender = ServerLogsJDBCAppender.createAppender("server-log-test", null, null, true, 10,
				1_000, 100, 1);
		String message = "Pixel >>> META | WorkGenerateTwinAvatar(reference=[\"Zg==\"]); SendMail(body='kept');";
		var event = Log4jLogEvent.newBuilder().setLoggerName("prerna.om.Insight").setLevel(Level.INFO)
				.setMessage(new SimpleMessage(message)).build();
		assertTrue(Arrays.asList(appender.columnValues(event)).contains(message.replace("Zg==", MASK)));
	}

	@Test
	void serverLogRowsMaskSecretsWithoutAPatternLayout() {
		ServerLogsJDBCAppender appender = ServerLogsJDBCAppender.createAppender("server-log-secret-test", null, null,
				true, 10, 1_000, 100, 1);
		var event = Log4jLogEvent.newBuilder().setLoggerName("prerna.om.Insight").setLevel(Level.INFO)
				.setMessage(new SimpleMessage("CreateEngine(OPEN_AI_KEY=\"sk-abc\", MODEL=gpt)")).build();

		assertTrue(Arrays.asList(appender.columnValues(event))
				.contains("CreateEngine(OPEN_AI_KEY=" + MASK + ", MODEL=gpt)"));
	}

	@Test
	void leavesEmptyMessages() {
		assertNull(MaskingPatternConverter.mask(null));
		assertEquals("", MaskingPatternConverter.mask(""));
	}

	/** What the {@code %maskMsg} pattern writes for a message and its exception */
	private static String logged(String message, Throwable thrown) {
		var event = Log4jLogEvent.newBuilder().setLoggerName("prerna.om.Insight").setLevel(Level.ERROR)
				.setMessage(new SimpleMessage(message)).setThrown(thrown).build();
		return PatternLayout.newBuilder().setPattern("%maskMsg%n").build().toSerializable(event);
	}
}
