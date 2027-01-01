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
package prerna.engine.impl.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityModelMetadataUtils;
import prerna.engine.api.ModelTypeEnum;
import prerna.engine.impl.model.desktop.DesktopClient;
import prerna.engine.impl.model.desktop.DesktopParsedAnswer;
import prerna.engine.impl.model.desktop.DesktopSession;
import prerna.engine.impl.model.desktop.DesktopStepAnswer;
import prerna.engine.impl.model.desktop.DesktopStepRegistry;
import prerna.engine.impl.model.message.TextMessagePart;
import prerna.engine.impl.model.message.ToolCallMessagePart;
import prerna.engine.impl.model.responses.AskModelEngineResponse;
import prerna.engine.impl.model.responses.AskToolModelEngineResponse;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.reactor.agent.exceptions.AgentCancelledException;
import prerna.sablecc2.comm.PixelJobManager;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * A model answered on the person's own computer: the settings it opens with,
 * what it asks and how the answer becomes the engine's response.
 */
@Timeout(value = 20, unit = TimeUnit.SECONDS)
class DesktopCliModelEngineUnitTests {

	private static final Map<String, Object> READ_TABLE = Map.of("name", "ReadTable", "description", "Reads a table",
			"inputSchema", Map.of("type", "object"));

	private final String sessionId = UUID.randomUUID().toString();
	private final String jobId = UUID.randomUUID().toString();
	private final User user = user();
	private final DesktopClient client = new DesktopClient(DesktopSession.of(this.sessionId, this.user), "client-1");
	private final CompletableFuture<AskModelEngineResponse<?>> call = new CompletableFuture<>();

	@Test
	void theAnswerBecomesTheResponseWithItsTokens() throws Exception {
		ask(open("claude", "sonnet"), Map.of("effort", "high", "thinking", true));
		Map<String, Object> step = startNextStep();
		assertEquals("claude", step.get("program"));
		assertEquals("sonnet", step.get("model"));
		assertEquals("high", step.get("effort"));

		answer(step, new DesktopStepAnswer("4", 100, 5, 80, 10, 2));

		AskModelEngineResponse<?> response = this.call.get();
		assertEquals("4", response.getStringResponse());
		assertEquals("4", assertInstanceOf(TextMessagePart.class, response.getParts().get(0)).getText());
		assertEquals(100, response.getNumberOfTokensInPrompt());
		assertEquals(5, response.getNumberOfTokensInResponse());
		assertEquals(80, response.getNumberOfCacheReadTokens());
		assertEquals(10, response.getNumberOfCacheCreationTokens());
		assertEquals(2, response.getNumberOfThinkingTokens());
	}

	@Test
	void aToolCallBecomesAToolResponseWithTheTextBeforeIt() throws Exception {
		ask(open("claude", "sonnet"), Map.of("tools", List.of(READ_TABLE)));

		answer(startNextStep(), answerText(
				"{\"message\":\"Looking it up.\",\"tool_calls\":[{\"name\":\"ReadTable\",\"arguments\":{\"table\":\"SALES\"}}]}"));

		AskModelEngineResponse<?> response = this.call.get();
		assertEquals(AskModelEngineResponse.TOOL, response.getMessageType());
		AskToolModelEngineResponse.ToolResponse tool = assertInstanceOf(AskToolModelEngineResponse.class, response)
				.getTools().get(0);
		assertEquals("ReadTable", tool.getName());
		assertEquals(Map.of("table", "SALES"), tool.getArguments());
		// some providers refuse a longer id when the room goes on with their model
		assertTrue(tool.getId().length() <= 40);
		assertEquals("Looking it up.", assertInstanceOf(TextMessagePart.class, response.getParts().get(0)).getText());
		assertEquals(tool.getId(),
				assertInstanceOf(ToolCallMessagePart.class, response.getParts().get(1)).getToolCall().get("id"));
	}

	@Test
	void theAnswerIsStreamedToTheJobAndEndsWithItsToolCallsAndTokens() throws Exception {
		ask(open("claude", "sonnet"), Map.of("tools", List.of(READ_TABLE)));
		Map<String, Object> step = startNextStep();
		String reply = "{\"message\":\"Looking it up.\",\"tool_calls\":[{\"name\":\"ReadTable\",\"arguments\":{}}]}";
		DesktopStepRegistry.get().progress(this.client, (String) step.get("stepId"), 0, reply.substring(0, 19));

		assertEquals(List.of(chunk("content", Map.of("content", "Looking"))), streamed());
		answer(step, answerText(reply));

		Object id = assertInstanceOf(AskToolModelEngineResponse.class, this.call.get()).getTools().get(0).getId();
		List<Map<String, Object>> rest = streamed();
		assertEquals(List.of(chunk("content", Map.of("content", " it up.")),
				chunk("tool", Map.of("index", 0, "id", id)), chunk("tool", Map.of("index", 0, "type", "function")),
				chunk("tool", Map.of("index", 0, "function", Map.of("name", "ReadTable"))),
				chunk("tool", Map.of("index", 0, "function", Map.of("arguments", "{}")))), rest.subList(0, 5));
		assertEquals("usage", rest.get(5).get("stream_type"));
		assertEquals(List.of(chunk("tool", Map.of("finish_reason", "tool_use"))), rest.subList(6, rest.size()));
	}

	@Test
	void theToolsOllamaCallsAreKeptAndItsTextIsStreamedAsItIs() throws Exception {
		ask(open("ollama", "gemma4:latest"), Map.of("tools", List.of(READ_TABLE)));
		Map<String, Object> step = startNextStep();
		assertEquals("gemma4:latest", ((Map<?, ?>) step.get("chat")).get("model"));
		DesktopStepRegistry.get().progress(this.client, (String) step.get("stepId"), 0, "Looking");
		assertEquals(List.of(chunk("content", Map.of("content", "Looking"))), streamed());

		answer(step, new DesktopStepAnswer("Looking it up.", 75, 15, 0, 0, 0,
				List.of(new DesktopParsedAnswer.ToolCall("ReadTable", Map.of("table", "SALES")))));

		AskToolModelEngineResponse.ToolResponse tool = assertInstanceOf(AskToolModelEngineResponse.class,
				this.call.get()).getTools().get(0);
		assertEquals("ReadTable", tool.getName());
		assertEquals(Map.of("table", "SALES"), tool.getArguments());
		assertEquals(chunk("content", Map.of("content", " it up.")), streamed().get(0));
	}

	@Test
	void anAnswerThatFollowsTheCallsSchemaIsTheWholeText() throws Exception {
		Map<String, Object> schema = Map.of("type", "object");
		ask(open("claude", "sonnet"), Map.of("schema", schema));
		Map<String, Object> step = startNextStep();
		assertEquals(schema, step.get("responseSchema"));
		// fields with the names a tool answer uses are part of the caller's own object
		String reply = "{\"message\":\"\",\"tool_calls\":[]}";
		DesktopStepRegistry.get().progress(this.client, (String) step.get("stepId"), 0, reply.substring(0, 10));
		assertEquals(List.of(chunk("content", Map.of("content", reply.substring(0, 10)))), streamed());

		answer(step, answerText(reply));

		assertEquals(reply, this.call.get().getStringResponse());
		assertEquals(chunk("content", Map.of("content", reply.substring(10))), streamed().get(0));
	}

	@Test
	void aCallThatTurnsStreamingOffStreamsNothing() throws Exception {
		ask(open("claude", "sonnet"), Map.of("stream", false));
		Map<String, Object> step = startNextStep();

		assertEquals(false, step.get("stream"));
		answer(step, answerText("4"));

		assertEquals("4", this.call.get().getStringResponse());
		assertEquals(List.of(), streamed());
	}

	@Test
	void anAnswerThatCannotBeReadIsAskedForOnceMoreAndBothAreCounted() throws Exception {
		ask(open("codex", "gpt-5"), Map.of("tools", List.of(READ_TABLE)));
		answer(startNextStep(),
				answerText("{\"message\":\"\",\"tool_calls\":[{\"name\":\"ReadTable\",\"arguments\":\"SALES\"}]}"));

		Map<String, Object> second = startNextStep();
		assertTrue(second.get("messages").toString()
				.contains("could not be read: the arguments of the tool call ReadTable are not a JSON object"));
		answer(second, answerText("{\"message\":\"There are 12 rows.\",\"tool_calls\":[]}"));

		assertEquals("There are 12 rows.", this.call.get().getStringResponse());
		assertEquals(200, this.call.get().getNumberOfTokensInPrompt());
	}

	@Test
	void anAnswerThatIgnoresTheCallsSchemaIsAskedForOnceMore() throws Exception {
		ask(open("claude", "sonnet"), Map.of("schema", Map.of("type", "object")));
		answer(startNextStep(), answerText("There are 12 rows."));

		Map<String, Object> second = startNextStep();
		assertTrue(second.get("messages").toString()
				.contains("could not be read: the final answer is not one JSON object that matches its schema"));
		answer(second, answerText("Sorry, here it is: {\"rows\":12}"));

		assertEquals("{\"rows\":12}", this.call.get().getStringResponse());
	}

	@Test
	void aSchemaIsForTheFinalAnswerAndNotForAToolCall() throws Exception {
		ask(open("ollama", "gemma4"), Map.of("tools", List.of(READ_TABLE), "schema", Map.of("type", "object")));

		answer(startNextStep(), new DesktopStepAnswer("Looking it up.", 75, 15, 0, 0, 0,
				List.of(new DesktopParsedAnswer.ToolCall("ReadTable", Map.of("table", "SALES")))));

		assertEquals(AskModelEngineResponse.TOOL, this.call.get().getMessageType());
	}

	@Test
	void aSecondAnswerThatIgnoresTheSchemaFailsTheCall() throws Exception {
		ask(open("ollama", "gemma4"), Map.of("tools", List.of(READ_TABLE), "schema", Map.of("type", "object")));
		answer(startNextStep(), answerText("There are 12 rows."));
		answer(startNextStep(), answerText("There are 12 rows."));

		assertEquals(
				"The answer of Ollama could not be read: the final answer is not one JSON object that matches its schema",
				failure().getMessage());
	}

	@Test
	void aSecondAnswerThatCannotBeReadFailsTheCall() throws Exception {
		ask(open("claude", "sonnet"), Map.of());
		answer(startNextStep(), answerText(" "));
		answer(startNextStep(), answerText(" "));

		assertEquals("The answer of the claude command could not be read: it is empty", failure().getMessage());
	}

	@Test
	void tokensThatAreNotReportedAreEstimated() throws Exception {
		ask(open("claude", "sonnet"), Map.of());

		answer(startNextStep(), new DesktopStepAnswer("Four", 0, 0, 0, 0, 0));

		assertTrue(this.call.get().getNumberOfTokensInPrompt() > 0);
		assertTrue(this.call.get().getNumberOfTokensInResponse() > 0);
	}

	@Test
	void workWithNoSessionIsRefusedAtOnce() throws Exception {
		DesktopCliModelEngine engine = open("claude", "sonnet");

		Exception refusal = assertThrows(IllegalStateException.class,
				() -> engine.askCall(null, insight(), "room", conversation(Map.of())));

		assertTrue(refusal.getMessage().contains("runs only work that person starts there"));
	}

	@Test
	void theServerAsksProgramsItselfOnlyWhenItsSettingSaysSo() {
		try (MockedStatic<Utility> utility = mockStatic(Utility.class)) {
			assertFalse(DesktopCliModelEngine.runsLocally());
			utility.when(() -> Utility.getDIHelperProperty(DesktopCliModelEngine.RUN_LOCALLY)).thenReturn("true");
			assertTrue(DesktopCliModelEngine.runsLocally());
		}
	}

	@Test
	void aStopEndsTheCallAsACancel() throws Exception {
		Thread caller = ask(open("claude", "sonnet"), Map.of());
		startNextStep();

		caller.interrupt();

		assertInstanceOf(AgentCancelledException.class, failure());
	}

	@Test
	void theConversationIsKeptUnlessTheSettingsTurnItOff() throws Exception {
		assertTrue(open("claude", "sonnet").keepsConversationHistory());
		assertTrue(open("CLAUDE", "claude-sonnet-5-6[1m]").keepsConversationHistory());

		Properties properties = properties("claude", "sonnet");
		properties.setProperty(Constants.KEEP_CONVERSATION_HISTORY, "false");
		assertFalse(open(properties).keepsConversationHistory());
	}

	@ParameterizedTest
	@CsvSource({ ", sonnet", "other, sonnet", "claude, ", "claude, --settings", "claude, son net" })
	void aModelWithoutAKnownProgramOrAModelNameDoesNotOpen(String program, String model) {
		assertThrows(Exception.class, () -> open(properties(program, model)));
	}

	@ParameterizedTest
	@CsvSource({ "claude,CLAUDE", "codex,OPEN_AI" })
	void theCatalogShowsTheBrandOfTheProgramUnlessTheSettingsNameOne(String program, String brand) {
		// the catalog asks a new engine that was not opened
		DesktopCliModelEngine engine = new DesktopCliModelEngine();
		Properties properties = properties(program, "sonnet");
		assertEquals(brand, engine.getCatalogSubType(properties));

		properties.setProperty(AbstractModelEngine.MODEL_BRAND, "BEDROCK");
		assertEquals("BEDROCK", engine.getCatalogSubType(properties));
	}

	@Test
	void itIsItsOwnModelTypeAndMakesNoEmbeddings() throws Exception {
		DesktopCliModelEngine engine = open("claude", "sonnet");

		assertEquals(ModelTypeEnum.DESKTOP_CLI, engine.getModelType());
		assertEquals(DesktopCliModelEngine.class.getName(),
				ModelTypeEnum.getEnumFromName("DESKTOP_CLI").getModelClass());
		assertThrows(UnsupportedOperationException.class,
				() -> engine.embeddingsCall(List.of("text"), insight(), Map.of()));
	}

	private static DesktopCliModelEngine open(String program, String model) throws Exception {
		return open(properties(program, model));
	}

	private static DesktopCliModelEngine open(Properties properties) throws Exception {
		try (MockedStatic<SecurityModelMetadataUtils> metadata = mockStatic(SecurityModelMetadataUtils.class)) {
			DesktopCliModelEngine engine = new DesktopCliModelEngine();
			engine.setBasic(true);
			engine.open(properties);
			return engine;
		}
	}

	private static Properties properties(String program, String model) {
		Properties properties = new Properties();
		properties.setProperty(Constants.ENGINE, "model-id");
		properties.setProperty(Constants.ENGINE_ALIAS, "test-model");
		if (program != null) {
			properties.setProperty(DesktopCliModelEngine.DESKTOP_CLI, program);
		}
		if (model != null) {
			properties.setProperty(Constants.MODEL, model);
		}
		return properties;
	}

	/**
	 * Makes the call on a thread of its own, with the session on it as a job has
	 */
	private Thread ask(DesktopCliModelEngine engine, Map<String, Object> parameters) {
		return Thread.ofVirtual().start(() -> {
			ThreadStore.setSessionId(this.sessionId);
			ThreadStore.setJobId(this.jobId);
			try {
				this.call.complete(engine.askCall(null, insight(), "room", conversation(parameters)));
			} catch (RuntimeException e) {
				this.call.completeExceptionally(e);
			}
		});
	}

	/** Reads what the job was sent since the last time */
	private List<Map<String, Object>> streamed() {
		return PixelJobManager.getManager().getStreamOut(this.jobId);
	}

	private static Map<String, Object> chunk(String type, Map<String, Object> data) {
		return Map.of("stream_type", type, "data", data);
	}

	private static Map<String, Object> conversation(Map<String, Object> parameters) {
		Map<String, Object> all = new HashMap<>(parameters);
		all.put("message_json",
				"[{\"io\":\"INPUT\",\"parts\":[{\"type\":\"TEXT\",\"text\":\"How many sales are there?\"}]}]");
		return all;
	}

	/** Polls until the client sees a step, and takes it */
	private Map<String, Object> startNextStep() throws Exception {
		while (true) {
			List<?> waiting = (List<?>) DesktopStepRegistry.get().poll(this.client).get("waiting");
			if (!waiting.isEmpty()) {
				return DesktopStepRegistry.get().start(this.client,
						(String) ((Map<?, ?>) waiting.get(0)).get("stepId"));
			}
			Thread.sleep(2);
		}
	}

	private void answer(Map<String, Object> step, DesktopStepAnswer answer) {
		DesktopStepRegistry.get().answer(this.client, (String) step.get("stepId"), answer);
	}

	private static DesktopStepAnswer answerText(String text) {
		return new DesktopStepAnswer(text, 100, 5, 0, 0, 0);
	}

	private Throwable failure() {
		return assertThrows(ExecutionException.class, this.call::get).getCause();
	}

	private Insight insight() {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(this.user);
		return insight;
	}

	private static User user() {
		AccessToken token = new AccessToken();
		token.setProvider(AuthProvider.NATIVE);
		token.setId("jdoe");
		User user = new User();
		user.setAccessToken(token);
		return user;
	}
}
