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
package prerna.engine.impl.model.desktop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.google.gson.Gson;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import prerna.engine.impl.model.desktop.DesktopParsedAnswer.ToolCall;

/**
 * A step as Ollama is asked it, and its answer as it is read while the model
 * writes. A small server stands in for Ollama.
 */
@Timeout(value = 20, unit = TimeUnit.SECONDS)
class OllamaRunnerUnitTests {

	private static final String DONE = "{\"message\":{\"content\":\"\"},\"done\":true,\"prompt_eval_count\":105,\"eval_count\":12}";

	private final List<String> parts = new CopyOnWriteArrayList<>();
	private final CompletableFuture<String> asked = new CompletableFuture<>();
	private HttpServer ollama;

	/** Answers a chat call */
	private interface Answer {
		void write(HttpExchange exchange) throws Exception;
	}

	@BeforeEach
	void startTheServer() throws IOException {
		this.ollama = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		this.ollama.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
		this.ollama.start();
	}

	@AfterEach
	void stopTheServer() {
		this.ollama.stop(0);
	}

	@Test
	void theConversationAndTheToolsAreSentAsTheyAre() throws IOException {
		Map<String, Object> schema = Map.of("type", "object");
		DesktopStepRequest request = new DesktopStepRequest(DesktopProgram.OLLAMA, "gemma4", "high", "Answer in French",
				List.of(new DesktopMessage("What is in this chart?",
						List.of(new DesktopAttachment("a.png", "image/png", null, "AAAA"))),
						new DesktopMessage("assistant", "Looking.", List.of(new ToolCall("Count", Map.of("n", 5L))),
								null, List.of()),
						new DesktopMessage("tool", "12 rows", List.of(), "Count", List.of())),
				null, false, false, List.of(new DesktopTool("Count", "Counts rows", schema)));

		assertEquals(
				Map.of("model", "gemma4", "stream", true, "truncate", false, "think", "high", "messages", List.of(
						Map.of("role", "system", "content", "Answer in French"),
						Map.of("role", "user", "content", "What is in this chart?", "images", List.of("AAAA")),
						Map.of("role", "assistant", "content", "Looking.", "tool_calls",
								List.of(Map.of("function", Map.of("name", "Count", "arguments", Map.of("n", 5L))))),
						Map.of("role", "tool", "content", "12 rows", "tool_name", "Count")), "tools",
						List.of(Map.of("type", "function", "function",
								Map.of("name", "Count", "description", "Counts rows", "parameters", schema)))),
				OllamaRunner.writeBody(request));
	}

	@Test
	void whatACallDoesNotHaveIsLeftOut() throws IOException {
		Map<String, Object> body = OllamaRunner.writeBody(request(null));

		assertFalse(body.containsKey("think"));
		assertFalse(body.containsKey("tools"));
		assertFalse(body.containsKey("format"));
		assertEquals(List.of(Map.of("role", "user", "content", "the question")), body.get("messages"));
		assertEquals(false, OllamaRunner.writeBody(request("none")).get("think"));
		assertEquals("high", OllamaRunner.writeBody(request("max")).get("think"));
		assertFalse(OllamaRunner.writeBody(request("sideways")).containsKey("think"));
	}

	@Test
	void theSchemaOfTheAnswerIsItsFormat() throws IOException {
		Map<String, Object> schema = Map.of("type", "object");

		assertEquals(schema, OllamaRunner.writeBody(new DesktopStepRequest(DesktopProgram.OLLAMA, "gemma4", null, "",
				List.of(DesktopMessage.of("the question")), schema)).get("format"));
	}

	@Test
	void theAnswerIsReadWhileTheModelWritesIt() throws Exception {
		CountDownLatch read = new CountDownLatch(1);
		answer(exchange -> {
			exchange.sendResponseHeaders(200, 0);
			write(exchange, "{\"message\":{\"content\":\"We had\"},\"done\":false}");
			// The model goes on only once its first text was read
			read.await();
			write(exchange, "{\"message\":{\"content\":\" 12 rows.\"},\"done\":false}", DONE);
		});

		DesktopStepAnswer answer = new OllamaRunner().run(request(null), part -> {
			this.parts.add(part);
			read.countDown();
		}, url() + "/");

		assertEquals(new DesktopStepAnswer("We had 12 rows.", 105, 12, 0, 0, 0), answer);
		assertEquals(List.of("We had", " 12 rows."), this.parts);
		assertEquals("gemma4", new Gson().fromJson(this.asked.get(), Map.class).get("model"));
	}

	@Test
	void theToolsTheModelCallsAreInTheAnswer() throws Exception {
		answerLines(200,
				"{\"message\":{\"content\":\"\",\"tool_calls\":[{\"function\":{\"name\":\"Count\",\"arguments\":{\"n\":5}}}]},\"done\":false}",
				DONE);

		DesktopStepAnswer answer = new OllamaRunner().run(request(null), null, url());

		assertEquals("", answer.text());
		assertEquals(List.of(new ToolCall("Count", Map.of("n", 5L))), answer.calls());
	}

	@Test
	void whatWentWrongIsToldToThePerson() {
		answerLines(404, "{\"error\":\"model 'gemma4' not found\"}");
		assertEquals("Ollama on your computer could not answer: model 'gemma4' not found", failure());

		answerLines(200, "{\"message\":{\"content\":\"We\"},\"done\":false}", "{\"error\":\"out of memory\"}");
		assertEquals("Ollama on your computer could not answer: out of memory", failure());

		answerLines(200, "{\"message\":{\"content\":\"We\"},\"done\":false}");
		assertEquals("Ollama on your computer could not answer: it ended before its answer was complete", failure());

		answerLines(502, "<html>Bad gateway</html>");
		assertEquals("Ollama on your computer could not answer: it answered with the HTTP status 502", failure());

		String url = url();
		this.ollama.stop(0);
		assertTrue(assertThrows(IllegalStateException.class, () -> new OllamaRunner().run(request(null), null, url))
				.getMessage().contains("nothing answers at " + url));
	}

	@Test
	void aStopClosesTheConnection() throws Exception {
		CompletableFuture<Boolean> closed = new CompletableFuture<>();
		CountDownLatch started = new CountDownLatch(1);
		answer(exchange -> {
			exchange.sendResponseHeaders(200, 0);
			try {
				while (true) {
					write(exchange, "{\"message\":{\"content\":\"on \"},\"done\":false}");
					Thread.sleep(5);
				}
			} catch (IOException e) {
				closed.complete(true);
			}
		});
		CompletableFuture<Throwable> ended = new CompletableFuture<>();
		Thread call = Thread.ofVirtual().start(() -> {
			try {
				new OllamaRunner().run(request(null), part -> started.countDown(), url());
				ended.complete(null);
			} catch (Throwable e) {
				ended.complete(e);
			}
		});
		started.await();

		call.interrupt();

		assertInstanceOf(InterruptedException.class, ended.get());
		assertTrue(closed.get());
	}

	private static DesktopStepRequest request(String effort) {
		return new DesktopStepRequest(DesktopProgram.OLLAMA, "gemma4", effort, "",
				List.of(DesktopMessage.of("the question")), null);
	}

	private String url() {
		return "http://localhost:" + this.ollama.getAddress().getPort();
	}

	private String failure() {
		return assertThrows(IllegalStateException.class, () -> new OllamaRunner().run(request(null), null, url()))
				.getMessage();
	}

	private void answerLines(int status, String... lines) {
		answer(exchange -> {
			exchange.sendResponseHeaders(status, 0);
			write(exchange, lines);
		});
	}

	/** Has the server answer the chat calls from now on */
	private void answer(Answer answer) {
		try {
			this.ollama.removeContext("/api/chat");
		} catch (IllegalArgumentException e) {
			// The first answer of a test
		}
		this.ollama.createContext("/api/chat", exchange -> {
			this.asked.complete(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
			try (exchange) {
				answer.write(exchange);
			} catch (Exception e) {
				throw new IOException(e);
			}
		});
	}

	private static void write(HttpExchange exchange, String... lines) throws IOException {
		OutputStream out = exchange.getResponseBody();
		for (String line : lines) {
			out.write((line + "\n").getBytes(StandardCharsets.UTF_8));
		}
		out.flush();
	}
}
