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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockStatic;

import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import com.google.gson.Gson;
import com.sun.net.httpserver.HttpServer;

import prerna.auth.utils.SecurityModelMetadataUtils;
import prerna.engine.impl.AbstractEngineSandboxLiveTests;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.MediaMessagePart;
import prerna.engine.impl.model.message.MessageInputMedia;
import prerna.engine.impl.model.message.MessageUtils;
import prerna.engine.impl.model.message.TextMessagePart;
import prerna.engine.impl.model.responses.AskModelEngineResponse;
import prerna.om.Insight;
import prerna.util.Constants;

/** Models with a real python process in a real jail: a service that is called, and a local model. */
class ModelSandboxLiveTests extends AbstractEngineSandboxLiveTests {

	/** One white pixel. */
	private static final String PNG = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

	/** A provider that keeps the last request and answers every one alike. */
	private static HttpServer provider(AtomicReference<String> request) throws Exception {
		HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		server.createContext("/", exchange -> {
			String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
			String choice = "\"index\":0,\"finish_reason\":\"stop\"";
			String start = "{\"id\":\"1\",\"created\":1,\"model\":\"stub\",";
			String usage = ",\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}";
			String message = "{\"role\":\"assistant\",\"content\":\"an answer\"}";
			boolean stream = body.contains("\"stream\":true") || body.contains("\"stream\": true");
			String answer = stream
					? "data: " + start + "\"object\":\"chat.completion.chunk\",\"choices\":[{" + choice + ",\"delta\":"
							+ message + "}]" + usage + "\n\ndata: [DONE]\n\n"
					: start + "\"object\":\"chat.completion\",\"choices\":[{" + choice + ",\"message\":" + message + "}]"
							+ usage;
			if (body.contains("messages")) {
				request.set(body);
			}
			exchange.getResponseHeaders().add("Content-Type", stream ? "text/event-stream" : "application/json");
			byte[] bytes = answer.getBytes(StandardCharsets.UTF_8);
			exchange.sendResponseHeaders(200, bytes.length);
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(bytes);
			}
		});
		server.start();
		return server;
	}

	/** Asks a model about a file in the room, and gives back the request its provider got. */
	private String requestWith(String fileName, String mimeType, byte[] content) throws Exception {
		AtomicReference<String> request = new AtomicReference<>();
		HttpServer provider = provider(request);
		try (MockedStatic<ModelInferenceLogsUtils> logs = mockStatic(ModelInferenceLogsUtils.class);
				MockedStatic<SecurityModelMetadataUtils> metadata = mockStatic(SecurityModelMetadataUtils.class)) {
			logs.when(() -> ModelInferenceLogsUtils.isRoomInActive(any(), any())).thenReturn(false);
			metadata.when(() -> SecurityModelMetadataUtils.getModelMetadata("openai-id"))
					.thenReturn(Map.of("inputModalities", List.of("TEXT", "IMAGE")));
			Properties smss = new Properties();
			smss.setProperty(Constants.MODEL, "stub");
			smss.setProperty("ENDPOINT", "http://127.0.0.1:" + provider.getAddress().getPort() + "/v1");
			smss.setProperty(Constants.INIT_MODEL_ENGINE, "import genai_client;${VAR_NAME} = genai_client.OpenAiClient("
					+ "model_name = '${MODEL}', api_key = 'none', endpoint = '${ENDPOINT}', chat_type = 'chat-completion')");
			OpenAiEngine engine = openEngine(new OpenAiEngine(), "openai-id", smss);

			Insight insight = new Insight();
			Path roomFolder = Path.of(insight.getInsightFolder());
			Files.write(roomFolder.resolve(fileName), content);
			Room room = new Room();
			room.setId("room");
			InputMessage message = InputMessage.builder(room).build();
			message.addPart(new TextMessagePart("What is this?"));
			MessageInputMedia media = new Gson().fromJson(new Gson().toJson(
					Map.of("fileLocation", fileName, "fileName", fileName, "mimeType", mimeType)), MessageInputMedia.class);
			media.setRoomFolder(roomFolder.toString());
			message.addPart(new MediaMessagePart(media));
			String messages = MessageUtils.toJsonArrayWithImageData(List.of(message));
			assertTrue(messages.contains("filePath"), messages);

			AskModelEngineResponse response = engine.askCall(message, insight, "room",
					new HashMap<>(Map.of("message_json", messages)));

			assertEquals("an answer", response.getStringResponse());
			assertJailed(expression -> engine.getEnginePyTranslator().runDirectPyNoCancelTrace(expression));
			// the copy does not outlive the call
			assertEquals(1, jails().length);
			try (var files = Files.walk(jails()[0].toPath())) {
				assertTrue(files.noneMatch(file -> file.endsWith(fileName)));
			}
			engine.close();
			assertEquals(0, jails().length);
			return request.get();
		} finally {
			provider.stop(0);
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "NONO", "FAKECHROOT" })
	void aModelGetsTheImageAMessageHolds(String mode) throws Exception {
		use(mode);
		String request = requestWith("pixel.png", "image/png", Base64.getDecoder().decode(PNG));
		assertTrue(request.contains(PNG), request);
	}

	@ParameterizedTest
	@ValueSource(strings = { "NONO", "FAKECHROOT" })
	void aModelGetsTheTextOfADocumentAMessageHolds(String mode) throws Exception {
		use(mode);
		String request = requestWith("hours.html", "text/html",
				"<html><body><h1>Harbor</h1><p>It opens at six.</p></body></html>".getBytes(StandardCharsets.UTF_8));
		assertTrue(request.contains("It opens at six."), request);
	}

	@ParameterizedTest
	@ValueSource(strings = { "NONO", "FAKECHROOT" })
	void aLocalModelRunsFromTheEnginesOwnCache(String mode) throws Exception {
		use(mode);
		needsHuggingFace();
		Properties smss = new Properties();
		smss.setProperty(Constants.MODEL, "sentence-transformers/all-MiniLM-L6-v2");
		smss.setProperty(Constants.INIT_MODEL_ENGINE,
				"import genai_client;${VAR_NAME} = genai_client.LocalEmbedder(model_name = '${MODEL}')");
		EmbeddedModelEngine engine;
		try (MockedStatic<SecurityModelMetadataUtils> metadata = mockStatic(SecurityModelMetadataUtils.class)) {
			engine = openEngine(new EmbeddedModelEngine(), "local-id", smss);
		}

		for (int start = 0; start < 2; start++) {
			List<List<Double>> vectors = engine
					.embeddingsCall(List.of("a cat", "a kitten", "a tax form"), new Insight(), new HashMap<>())
					.getResponse();
			assertEquals(384, vectors.get(0).size());
			assertTrue(dot(vectors.get(0), vectors.get(1)) > dot(vectors.get(0), vectors.get(2)));
			assertTrue(Files.isDirectory(home.resolve("engine-cache/local-id/huggingface")));
			engine.close();
		}
	}

	private static double dot(List<Double> a, List<Double> b) {
		double sum = 0;
		for (int i = 0; i < a.size(); i++) {
			sum += a.get(i) * b.get(i);
		}
		return sum;
	}
}
