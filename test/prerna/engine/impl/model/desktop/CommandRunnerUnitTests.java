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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

/**
 * How {@link AbstractCommandRunner} starts a command: what it returns, how it
 * fails and how a stop ends it. A small script stands in for {@code claude}.
 */
@Timeout(value = 20, unit = TimeUnit.SECONDS)
@DisabledOnOs(OS.WINDOWS)
class CommandRunnerUnitTests {

	@TempDir
	private Path folder;

	@Test
	void theProgramRunsInAnEmptyFolderThatIsDeletedAfterwards() throws Exception {
		Path seen = this.folder.resolve("seen.txt");
		Path program = program("""
				pwd > '%s'
				ls >> '%s'
				echo 'a line that is not JSON'
				cat > /dev/null
				echo '{"type":"result","subtype":"success","is_error":false,"result":"144","usage":{"input_tokens":5}}'
				""".formatted(seen, seen));

		assertEquals(new DesktopStepAnswer("144", 5, 0, 0, 0, 0), new ClaudeRunner().run(request(), null, program));

		List<String> lines = Files.readAllLines(seen);
		assertEquals(1, lines.size());
		assertFalse(Files.exists(Path.of(lines.get(0)).getParent()));
	}

	@Test
	void theTextIsReadWhileTheProgramStillWrites() throws Exception {
		Path read = this.folder.resolve("read.txt");
		// The program goes on only once its first text was read
		Path program = program("""
				echo '{"type":"stream_event","event":{"type":"content_block_start","content_block":{"type":"text"}}}'
				echo '{"type":"stream_event","event":{"type":"content_block_delta","delta":{"text":"14"}}}'
				while [ ! -e '%s' ]; do sleep 0.02; done
				echo '{"type":"stream_event","event":{"type":"content_block_delta","delta":{"text":"4"}}}'
				echo '{"type":"result","subtype":"success","is_error":false,"result":"144"}'
				""".formatted(read));
		List<String> parts = new CopyOnWriteArrayList<>();

		DesktopStepAnswer answer = new ClaudeRunner().run(request(), part -> {
			parts.add(part);
			if (parts.size() == 1) {
				assertTrue(read.toFile().mkdir());
			}
		}, program);

		assertEquals("144", answer.text());
		assertEquals(List.of("14", "4"), parts);
	}

	@Test
	void aProgramThatEndsWithNoAnswerFailsWithWhatItSaid() throws IOException {
		Path program = program("echo 'unknown option' >&2; exit 3");
		assertEquals("The claude command on your computer could not answer: unknown option", failure(program));

		Path silent = program("exit 3");
		assertEquals("The claude command on your computer could not answer: it ended with code 3 and no answer",
				failure(silent));
	}

	@Test
	void aStopEndsTheProgram() throws Exception {
		Path pid = this.folder.resolve("pid.txt");
		Path program = program("echo $$ > '%s.part'; mv '%s.part' '%s'; exec sleep 60".formatted(pid, pid, pid));
		CompletableFuture<Throwable> ended = new CompletableFuture<>();
		Thread call = Thread.ofVirtual().start(() -> {
			try {
				new ClaudeRunner().run(request(), null, program);
				ended.complete(null);
			} catch (Throwable e) {
				ended.complete(e);
			}
		});
		while (!Files.exists(pid)) {
			Thread.sleep(20);
		}

		call.interrupt();

		assertTrue(ended.get() instanceof InterruptedException);
		ProcessHandle.of(Long.parseLong(Files.readString(pid).trim()))
				.ifPresent(process -> process.onExit().orTimeout(10, TimeUnit.SECONDS).join());
	}

	private static String failure(Path program) {
		return assertThrows(IllegalStateException.class, () -> new ClaudeRunner().run(request(), null, program))
				.getMessage();
	}

	private Path program(String script) throws IOException {
		Path program = Files.createTempFile(this.folder, "claude", ".sh");
		Files.writeString(program, "#!/bin/sh\n" + script);
		assertTrue(program.toFile().setExecutable(true));
		return program;
	}

	private static DesktopStepRequest request() {
		return new DesktopStepRequest(DesktopProgram.CLAUDE, "sonnet", null, "the rules",
				List.of(DesktopMessage.of("the question")), null);
	}
}
