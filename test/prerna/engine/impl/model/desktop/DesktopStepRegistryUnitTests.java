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

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * How a model call waits for the person's computer: which clients see its step,
 * which one answers it, and when the call gives up.
 */
@Timeout(value = 20, unit = TimeUnit.SECONDS)
class DesktopStepRegistryUnitTests {

	private static final DesktopSession SESSION = new DesktopSession("session-1", "jdoe", "NATIVE");
	private static final DesktopClient CLIENT = new DesktopClient(SESSION, "client-1");
	private static final DesktopClient SECOND_CLIENT = new DesktopClient(SESSION, "client-2");
	private static final DesktopStepAnswer ANSWER = new DesktopStepAnswer("4", 100, 5, 80, 10, 2);

	private final AtomicLong now = new AtomicLong();
	private final DesktopStepRegistry registry = new DesktopStepRegistry(this.now::get, Duration.ofMillis(5));
	private final CompletableFuture<DesktopStepAnswer> call = new CompletableFuture<>();
	/** The answer as the call reads it while it is written */
	private final List<String> parts = new CopyOnWriteArrayList<>();
	private Thread caller;

	@AfterEach
	void stopTheCall() throws InterruptedException {
		if (this.caller != null) {
			this.caller.interrupt();
			this.caller.join();
		}
	}

	@Test
	void aClientTakesAStepAndItsAnswerEndsTheCall() throws Exception {
		String stepId = startCall(request());

		Map<String, Object> started = this.registry.start(CLIENT, stepId);
		assertEquals("claude", started.get("program"));
		assertEquals("job-1", started.get("jobId"));
		assertEquals("rules", started.get("systemPrompt"));
		assertEquals(
				List.of(Map.of("text", "What is 2 + 2?", "files",
						List.of(Map.of("name", "a.png", "mimeType", "image/png", "data", "AAAA")))),
				started.get("messages"));
		assertEquals(Map.of("waiting", List.of(), "active", List.of(stepId)), this.registry.poll(CLIENT));

		this.registry.answer(CLIENT, stepId, ANSWER);

		assertEquals(ANSWER, this.call.get());
		assertEquals(Map.of("waiting", List.of(), "active", List.of()), pollWhenEmpty());
	}

	@Test
	void aStepForOllamaIsStartedWithItsChatCall() throws Exception {
		DesktopStepRequest request = new DesktopStepRequest(DesktopProgram.OLLAMA, "gemma4", null, "rules",
				List.of(DesktopMessage.of("What is 2 + 2?")), null);

		Map<String, Object> started = this.registry.start(CLIENT, startCall(request));

		assertEquals("ollama", started.get("program"));
		assertEquals(OllamaRunner.writeBody(request), started.get("chat"));
		assertFalse(started.containsKey("messages"));
		assertEquals(true, started.get("stream"));
	}

	@Test
	void theCallReadsTheAnswerWhileItIsWritten() throws Exception {
		String stepId = startCall(request());
		assertEquals(true, this.registry.start(CLIENT, stepId).get("stream"));

		this.registry.progress(CLIENT, stepId, 0, "It is");
		this.registry.progress(CLIENT, stepId, 5, " 4");
		// sent again with more, as after a request whose response was lost
		this.registry.progress(CLIENT, stepId, 5, " 4.");
		this.registry.progress(CLIENT, stepId, 0, "It is");
		assertThrows(IllegalArgumentException.class, () -> this.registry.progress(CLIENT, stepId, 20, "!"));
		assertThrows(IllegalArgumentException.class, () -> this.registry.progress(SECOND_CLIENT, stepId, 8, "!"));

		assertEquals(List.of("It is", " 4", "."), this.parts);
		this.registry.answer(CLIENT, stepId, ANSWER);
		assertEquals(ANSWER, this.call.get());
		this.caller.join();
		assertThrows(IllegalArgumentException.class, () -> this.registry.progress(CLIENT, stepId, 8, "!"));
	}

	@Test
	void aProgramThatStartsOverIsReadOnlyWhenItIsDone() throws Exception {
		String stepId = startCall(request());
		this.registry.start(CLIENT, stepId);
		this.registry.progress(CLIENT, stepId, 0, "It is");
		pass(Duration.ofSeconds(60));
		this.registry.poll(SECOND_CLIENT);
		pass(Duration.ofSeconds(31));

		assertEquals(false, this.registry.start(SECOND_CLIENT, stepId).get("stream"));
		this.registry.progress(SECOND_CLIENT, stepId, 0, "The answer is 4");

		assertEquals(List.of("It is"), this.parts);
	}

	@Test
	void onlyTheSessionThatStartedTheWorkSeesItsStep() throws InterruptedException {
		String stepId = startCall(request());

		for (DesktopSession other : List.of(new DesktopSession("session-2", "jdoe", "NATIVE"),
				new DesktopSession("session-1", "jdoe", "GOOGLE"), new DesktopSession("session-1", "ana", "NATIVE"))) {
			DesktopClient client = new DesktopClient(other, "client-1");
			assertEquals(List.of(), this.registry.poll(client).get("waiting"));
			assertThrows(IllegalArgumentException.class, () -> this.registry.start(client, stepId));
		}
	}

	@Test
	void aStepIsAnsweredByOneClient() throws Exception {
		String stepId = startCall(request());
		this.registry.start(CLIENT, stepId);

		assertEquals(List.of(), this.registry.poll(SECOND_CLIENT).get("waiting"));
		assertThrows(IllegalArgumentException.class, () -> this.registry.start(SECOND_CLIENT, stepId));
		assertThrows(IllegalArgumentException.class, () -> this.registry.answer(SECOND_CLIENT, stepId, ANSWER));
	}

	@Test
	void aStepOfAClosedClientIsOfferedToAnother() throws Exception {
		String stepId = startCall(request());
		this.registry.start(CLIENT, stepId);
		pass(Duration.ofSeconds(60));
		this.registry.poll(SECOND_CLIENT);

		pass(Duration.ofSeconds(31));

		assertEquals(1, ((List<?>) this.registry.poll(SECOND_CLIENT).get("waiting")).size());
		this.registry.start(SECOND_CLIENT, stepId);
		assertThrows(IllegalArgumentException.class, () -> this.registry.answer(CLIENT, stepId, ANSWER));
		this.registry.answer(SECOND_CLIENT, stepId, ANSWER);
		assertEquals(ANSWER, this.call.get());
	}

	@Test
	void aCallFailsWhenNoClientIsOpen() throws InterruptedException {
		// a client of another session does not count
		this.registry.poll(new DesktopClient(new DesktopSession("session-2", "jdoe", "NATIVE"), "client-1"));
		startCallWithoutPolling(request());

		// the call starts on its own thread, so time goes on until it has given up
		while (!this.call.isDone()) {
			pass(DesktopStepRegistry.FIRST_POLL_WAIT.plusSeconds(1));
			Thread.sleep(2);
		}

		assertTrue(failure().contains("no SEMOSS client is running there"));
	}

	@Test
	void aCallFailsWhenItsClientIsClosed() throws Exception {
		String stepId = startCall(request());
		this.registry.start(CLIENT, stepId);

		pass(DesktopStepRegistry.OPEN_AFTER_POLL.plusSeconds(1));

		assertTrue(failure().contains("no SEMOSS client is running there"));
		assertThrows(IllegalArgumentException.class, () -> this.registry.answer(CLIENT, stepId, ANSWER));
	}

	@Test
	void aCallFailsWhenTheProgramTakesTooLong() throws Exception {
		this.registry.start(CLIENT, startCall(request()));

		pass(DesktopStepRegistry.LONGEST_STEP.plusSeconds(1));

		assertTrue(failure().contains("did not answer within 15 minutes"));
	}

	@Test
	void thePersonSeesWhyTheProgramFailed() throws Exception {
		String stepId = startCall(request());
		this.registry.start(CLIENT, stepId);

		this.registry.fail(CLIENT, stepId, "not signed in");

		assertEquals("The claude command on your computer could not answer: not signed in", failure());
	}

	@Test
	void aStoppedCallTakesItsStepAway() throws Exception {
		String stepId = startCall(request());
		this.registry.start(CLIENT, stepId);

		this.caller.interrupt();

		assertInstanceOf(InterruptedException.class, assertThrows(ExecutionException.class, this.call::get).getCause());
		assertEquals(List.of(), pollWhenEmpty().get("active"));
		assertThrows(IllegalArgumentException.class, () -> this.registry.answer(CLIENT, stepId, ANSWER));
	}

	@Test
	void aFileThatCannotBeReadFailsTheStep() throws InterruptedException {
		DesktopAttachment missing = new DesktopAttachment("a.png", "image/png", Path.of("no-such-folder", "a.png"),
				null);
		String stepId = startCall(request(missing));

		assertThrows(IllegalStateException.class, () -> this.registry.start(CLIENT, stepId));

		assertEquals("The attached file a.png could not be read", failure());
	}

	private static DesktopStepRequest request() {
		return request(new DesktopAttachment("a.png", "image/png", null, "AAAA"));
	}

	private static DesktopStepRequest request(DesktopAttachment attachment) {
		return new DesktopStepRequest(DesktopProgram.CLAUDE, "sonnet", null, "rules",
				List.of(new DesktopMessage("What is 2 + 2?", List.of(attachment))), null);
	}

	private void startCallWithoutPolling(DesktopStepRequest request) {
		this.caller = Thread.ofVirtual().start(() -> {
			try {
				this.call.complete(this.registry.waitForAnswer(SESSION, "job-1", request, this.parts::add));
			} catch (InterruptedException | RuntimeException e) {
				this.call.completeExceptionally(e);
			}
		});
	}

	/** Starts a call and polls until the first client sees its step */
	private String startCall(DesktopStepRequest request) throws InterruptedException {
		startCallWithoutPolling(request);
		while (true) {
			List<?> waiting = (List<?>) this.registry.poll(CLIENT).get("waiting");
			if (!waiting.isEmpty()) {
				return (String) ((Map<?, ?>) waiting.get(0)).get("stepId");
			}
			Thread.sleep(2);
		}
	}

	/** Polls once the call has ended and taken its step away */
	private Map<String, Object> pollWhenEmpty() throws InterruptedException {
		this.caller.join();
		return this.registry.poll(CLIENT);
	}

	private void pass(Duration time) {
		this.now.addAndGet(time.toNanos());
	}

	private String failure() {
		return assertThrows(ExecutionException.class, this.call::get).getCause().getMessage();
	}
}
