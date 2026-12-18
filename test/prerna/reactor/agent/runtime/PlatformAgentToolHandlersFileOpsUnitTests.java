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
package prerna.reactor.agent.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.engine.impl.model.Room;
import prerna.om.Insight;
import prerna.reactor.agent.AgentRunContext;
import prerna.reactor.agent.config.AgentConfig;

class PlatformAgentToolHandlersFileOpsUnitTests {

	@TempDir
	Path tempDir;

	private AgentRunContext runContext() {
		AgentRunContext ctx = mock(AgentRunContext.class);
		AgentConfig config = AgentConfig.builder().workingDir(tempDir.toString()).build();
		Insight insight = mock(Insight.class);
		Room room = mock(Room.class);
		when(ctx.getAgentConfig()).thenReturn(config);
		when(ctx.getInsight()).thenReturn(insight);
		when(ctx.getRoom()).thenReturn(room);
		when(insight.getRoomId()).thenReturn(null);
		return ctx;
	}

	@Test
	void concurrentEditFileCallsOnSameFileNeverLoseUpdates() throws Exception {
		int workers = 8;
		StringBuilder initial = new StringBuilder();
		for (int i = 0; i < workers; i++) {
			initial.append("def fn_").append(i).append("():\n    return OLD_VAL_").append(i).append("\n\n");
		}
		Path file = tempDir.resolve("service.py");
		Files.writeString(file, initial.toString(), StandardCharsets.UTF_8);

		AgentRunContext ctx = runContext();
		ExecutorService pool = Executors.newFixedThreadPool(workers);
		CountDownLatch ready = new CountDownLatch(workers);
		CountDownLatch start = new CountDownLatch(1);
		List<Future<String>> futures = new ArrayList<>();
		try {
			for (int i = 0; i < workers; i++) {
				final int idx = i;
				futures.add(pool.submit(() -> {
					ready.countDown();
					start.await();
					return PlatformAgentTools.executeDefaultTool("EditFile", Map.of(
							"path", "service.py",
							"old_string", "return OLD_VAL_" + idx,
							"new_string", "return NEW_VAL_" + idx), ctx);
				}));
			}
			ready.await();
			start.countDown();
			for (Future<String> future : futures) {
				String res = future.get();
				assertTrue(res.startsWith("Replaced 1 occurrence(s)"), "Unexpected EditFile result: " + res);
			}
		} finally {
			pool.shutdownNow();
		}

		String finalContent = Files.readString(file, StandardCharsets.UTF_8);
		for (int i = 0; i < workers; i++) {
			assertFalse(finalContent.contains("OLD_VAL_" + i), "Lost update for index " + i);
			assertTrue(finalContent.contains("NEW_VAL_" + i), "Missing updated value for index " + i);
		}
	}

	@Test
	void editFileMatchesLfOldStringAgainstCrlfFileAndPreservesCrlf() throws Exception {
		Path file = tempDir.resolve("win_config.ini");
		Files.write(file, "[database]\r\nhost=old.local\r\nport=5432\r\npool=10\r\n".getBytes(StandardCharsets.UTF_8));

		String res = PlatformAgentTools.executeDefaultTool("EditFile", Map.of(
				"path", "win_config.ini",
				"old_string", "host=old.local\nport=5432",
				"new_string", "host=prod.internal\nport=5433"), runContext());

		assertTrue(res.startsWith("Replaced 1 occurrence(s)"), res);
		String after = Files.readString(file, StandardCharsets.UTF_8);
		assertEquals("[database]\r\nhost=prod.internal\r\nport=5433\r\npool=10\r\n", after);
	}

	@Test
	void multiEditMatchesLfOldStringAgainstCrlfFileAndPreservesCrlf() throws Exception {
		Path file = tempDir.resolve("settings.ini");
		Files.write(file, "[app]\r\nenv=dev\r\n[db]\r\nhost=old\r\nport=1\r\n".getBytes(StandardCharsets.UTF_8));

		String editsJson = "[{\"old_string\":\"env=dev\",\"new_string\":\"env=prod\"},"
				+ "{\"old_string\":\"host=old\\nport=1\",\"new_string\":\"host=new\\nport=2\"}]";
		String res = PlatformAgentTools.executeDefaultTool("MultiEdit", Map.of(
				"path", "settings.ini",
				"edits_json", editsJson), runContext());

		assertTrue(res.startsWith("Applied 2 edit(s)"), res);
		assertEquals("[app]\r\nenv=prod\r\n[db]\r\nhost=new\r\nport=2\r\n",
				Files.readString(file, StandardCharsets.UTF_8));
	}

	@Test
	void applyExactEditIncludesLineNumberHintWhenReadFilePrefixIsCopied() {
		PlatformAgentToolHandlers.EditOutcome outcome = PlatformAgentToolHandlers.applyExactEdit(
				"def f():\n    return 1\n",
				"     2\t    return 1",
				"    return 2",
				false, "old_string", " in file: app.py", " in app.py");
		assertNull(outcome.updated());
		assertNotNull(outcome.error());
		assertTrue(outcome.error().contains("ReadFile prepends line numbers"), outcome.error());
	}

	@Test
	void multiEditIsLoadedByDefaultNotDeferred() {
		List<Map<String, Object>> defs = PlatformAgentTools.getDefaultToolDefinitions();
		Map<String, Object> multiEdit = defs.stream()
				.filter(d -> "MultiEdit".equals(d.get("name")))
				.findFirst()
				.orElse(null);
		assertNotNull(multiEdit, "MultiEdit should be present in default tools");
		@SuppressWarnings("unchecked")
		Map<String, Object> meta = (Map<String, Object>) multiEdit.get("_meta");
		assertFalse(meta != null && Boolean.TRUE.equals(meta.get("SMSS_DEFERRED")),
				"MultiEdit should be loaded by default, not deferred");
	}
}
