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

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.SystemUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonObject;

import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Asks a command line program: starts it for one step, gives it the step as its
 * input and reads its answer from what it writes. The way a process is started,
 * read and stopped is the same for every command and is here. What differs is
 * in its own class, such as {@link ClaudeRunner}: the options, the input, and
 * how the output is read.
 */
abstract class AbstractCommandRunner implements IDesktopRunner {

	private static final Logger classLogger = LogManager.getLogger(AbstractCommandRunner.class);

	/** How long the last of the output may take to read once the command ended */
	private static final int OUTPUT_END_SECONDS = 10;

	/** The setting that names where the command is */
	private final String pathSetting;

	/**
	 * Makes the runner of a command. The command is looked for when a step is run,
	 * not here.
	 *
	 * @param pathSetting the setting that names where the command is, for one that
	 *                    is not on the PATH or in a usual folder
	 */
	AbstractCommandRunner(String pathSetting) {
		this.pathSetting = pathSetting;
	}

	/**
	 * Writes the options the command is started with, and the files they name.
	 *
	 * @param request the step
	 * @param folder  the step's own folder, where the files go
	 * @param work    the empty folder the command works in
	 * @return the options, without the command itself
	 * @throws IOException when a file cannot be read or written
	 */
	protected abstract List<String> writeOptions(DesktopStepRequest request, Path folder, Path work) throws IOException;

	/**
	 * Writes what the command reads as its input.
	 *
	 * @param request the step
	 * @return the input
	 * @throws IOException when an attached file cannot be read
	 */
	protected abstract String writeInput(DesktopStepRequest request) throws IOException;

	/**
	 * Reads the part of the answer that an event brings while the command is still
	 * writing it. The parts in order are the text of the answer.
	 *
	 * @param request the step
	 * @param event   a JSON object the command wrote, each one once and in order
	 * @return the text, or null when the event has none
	 */
	protected abstract String readText(DesktopStepRequest request, JsonObject event);

	/**
	 * Reads the answer from what the command wrote.
	 *
	 * @param events the JSON objects the command wrote, one for each line, without
	 *               those that brought a part of the answer
	 * @param folder the step's own folder
	 * @return the answer, or null when the command ended without one
	 * @throws IOException           when a file the command wrote cannot be read
	 * @throws IllegalStateException when the command reported an error, with its
	 *                               message
	 */
	protected abstract DesktopStepAnswer readAnswer(List<JsonObject> events, Path folder) throws IOException;

	/**
	 * Finds the command on this computer and runs the step with it.
	 *
	 * @param request the step
	 * @param onText  takes the text of the answer part by part, on the thread that
	 *                reads the command's output, or null when nobody reads it
	 * @return the command's answer
	 * @throws InterruptedException  when the call is stopped, which ends the
	 *                               command
	 * @throws IllegalStateException when the command is not found or could not
	 *                               answer, with a message for the person
	 */
	@Override
	public DesktopStepAnswer run(DesktopStepRequest request, Consumer<String> onText) throws InterruptedException {
		return run(request, onText, findCommand(request.program().getProgramName()));
	}

	/**
	 * Writes the step for a client that starts the command itself: the
	 * {@code systemPrompt}, the {@code messages} of the conversation, the
	 * {@code responseSchema} of an answer that is JSON, and the {@code effort}.
	 *
	 * <pre>
	 * {"effort": "high", "systemPrompt": "...", "messages": [
	 *   {"text": "...", "files": [{"name": "chart.png", "mimeType": "image/png", "data": "iVBORw0..."}]}],
	 *  "responseSchema": {"type": "object", "properties": {...}}}
	 * </pre>
	 *
	 * @param request the step
	 * @return the fields for the client. The {@code effort} and the
	 *         {@code responseSchema} are null when the step has none
	 * @throws IOException when an attached file cannot be read
	 */
	@Override
	public Map<String, Object> describeForClient(DesktopStepRequest request) throws IOException {
		List<Map<String, Object>> messages = new ArrayList<>();
		for (DesktopMessage message : request.messages()) {
			List<Map<String, Object>> files = new ArrayList<>();
			// Each message carries its own files, so the client can put
			// them where they belong
			for (DesktopAttachment file : message.attachments()) {
				files.add(Map.of("name", file.name(), "mimeType", file.mimeType(), "data", file.readBase64()));
			}
			messages.add(Map.of("text", message.text(), "files", files));
		}
		// A map that takes null, as the effort and the schema are null when
		// the step has none
		Map<String, Object> described = new LinkedHashMap<>();
		described.put("effort", request.effort());
		described.put("systemPrompt", request.systemPrompt());
		described.put("messages", messages);
		described.put("responseSchema", request.responseSchema());
		return described;
	}

	/**
	 * Runs a step with the command at a path. The command reads its input from a
	 * file and writes its errors to one, in a folder that is deleted afterwards.
	 * Its output is read while it writes.
	 *
	 * @param request the step
	 * @param onText  takes the text of the answer part by part, or null when nobody
	 *                reads it
	 * @param command where the command is
	 * @return the command's answer
	 * @throws InterruptedException  when the call is stopped, which ends the
	 *                               command
	 * @throws IllegalStateException when the command could not be started, reported
	 *                               an error, took too long or ended without an
	 *                               answer, with a message for the person
	 */
	DesktopStepAnswer run(DesktopStepRequest request, Consumer<String> onText, Path command)
			throws InterruptedException {
		Path folder = null;
		try {
			folder = Files.createTempDirectory("semoss-step-");
			// The command works in a folder of its own, away from the files of the step
			Path work = Files.createDirectory(folder.resolve("work"));
			// With files for its input and its errors, the command never waits for this
			// side to write or read them
			Path input = Files.writeString(folder.resolve("input.txt"), writeInput(request));
			Path errors = folder.resolve("errors.txt");

			List<String> line = new ArrayList<>(List.of(command.toString()));
			line.addAll(writeOptions(request, folder, work));
			// The command is started directly and not through a shell, so no option is read
			// as a shell command
			ProcessBuilder builder = new ProcessBuilder(line).directory(work.toFile()).redirectInput(input.toFile())
					.redirectError(errors.toFile());
			addToPath(builder.environment(), command.getParent());

			Process process = builder.start();
			FutureTask<List<JsonObject>> reading = new FutureTask<>(() -> readEvents(process, request, onText));
			// Reading holds its thread for as long as the command is silent, and this
			// thread stays free to be stopped
			Thread.ofPlatform().daemon().name("desktop-command-output").start(reading);
			// Goes on when the command has ended. A stop or the time limit ends it early
			int exitCode = waitFor(process, request.program());
			DesktopStepAnswer answer = readAnswer(finish(reading), folder);
			// The command ended without an answer, and what it wrote to its errors says why
			if (answer == null) {
				throw new IllegalStateException(ValueUtils.defaultIfBlank(readFile(errors).trim(),
						"it ended with code " + exitCode + " and no answer"));
			}
			return answer;
		} catch (IOException e) {
			classLogger.error("Failed to run the {} command at {}", request.program().getProgramName(), command, e);
			throw new IllegalStateException(request.program().describeFailure("it could not be started or read"), e);
		} catch (IllegalStateException e) {
			// What the command reported, with the program named in front of it
			throw new IllegalStateException(request.program().describeFailure(e.getMessage()), e);
		} finally {
			// The folder holds the person's conversation, so it is deleted
			// however the step ended
			if (folder != null) {
				FileUtils.deleteQuietly(folder.toFile());
			}
		}
	}

	/**
	 * Waits for the command, and ends it when the wait is stopped or too long.
	 * Whatever the command started is ended with it.
	 *
	 * @param process the running command
	 * @param program the program it belongs to, which the log names
	 * @return the code the command ended with
	 * @throws InterruptedException  when the call is stopped
	 * @throws IllegalStateException when the command runs longer than
	 *                               {@link DesktopStepRegistry#LONGEST_STEP}
	 */
	private static int waitFor(Process process, DesktopProgram program) throws InterruptedException {
		try {
			if (!process.waitFor(DesktopStepRegistry.LONGEST_STEP.toMillis(), TimeUnit.MILLISECONDS)) {
				throw new IllegalStateException(
						"it did not finish within " + DesktopStepRegistry.LONGEST_STEP.toMinutes() + " minutes");
			}
			return process.exitValue();
		} finally {
			// Still running after a stop or the time limit. Whatever it started
			// is ended with it
			if (process.isAlive()) {
				classLogger.info("Ending the {} command before it answered", program.getProgramName());
				process.descendants().forEach(ProcessHandle::destroyForcibly);
				process.destroyForcibly();
			}
		}
	}

	/**
	 * Waits for the last of the output of a command that has ended.
	 *
	 * @param reading the task that reads the output
	 * @return what the task read, as {@link #readEvents} returns it
	 * @throws IOException          when the output could not be read, or did not
	 *                              end within {@value #OUTPUT_END_SECONDS} seconds
	 * @throws InterruptedException when the call is stopped
	 */
	private static List<JsonObject> finish(FutureTask<List<JsonObject>> reading)
			throws IOException, InterruptedException {
		try {
			return reading.get(OUTPUT_END_SECONDS, TimeUnit.SECONDS);
		} catch (ExecutionException e) {
			throw new IOException("The output could not be read", e.getCause());
		} catch (TimeoutException e) {
			throw new IOException("The output did not end with the command", e);
		}
	}

	/**
	 * Reads the output while the command writes it, one JSON object on each line,
	 * and passes over any other line. The text of the answer is given on at once.
	 *
	 * @param process the running command, whose output is read to its end
	 * @param request the step, which {@link #readText} needs to find the text
	 * @param onText  takes the text part by part, or null when nobody reads it
	 * @return the objects that brought no text
	 * @throws IOException when the output cannot be read
	 */
	private List<JsonObject> readEvents(Process process, DesktopStepRequest request, Consumer<String> onText)
			throws IOException {
		List<JsonObject> events = new ArrayList<>();
		// Closing the output on an error ends a command that still writes to it
		try (BufferedReader output = process.inputReader(StandardCharsets.UTF_8)) {
			String line;
			while ((line = output.readLine()) != null) {
				JsonObject event = DesktopJson.parseLine(line);
				String text = event == null ? null : readText(request, event);
				// Text of the answer is passed on at once. Every other event
				// is kept for readAnswer
				if (text != null && onText != null) {
					onText.accept(text);
				} else if (text == null && event != null) {
					events.add(event);
				}
			}
		}
		return events;
	}

	/**
	 * Reads a file whose text may hold bytes that are not UTF-8. Such bytes are
	 * replaced, so they do not fail the read.
	 *
	 * @param file the file
	 * @return its text
	 * @throws IOException when the file cannot be read
	 */
	private static String readFile(Path file) throws IOException {
		return new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
	}

	/**
	 * Finds a command: where its setting says, on the PATH, or in the folders its
	 * installers use. A server started from an editor or as a service often has a
	 * shorter PATH than the person's terminal.
	 *
	 * @param name the command's name, without the {@code .exe} it has on Windows
	 * @return where the command is. A path from the setting is returned without a
	 *         check that the command is there
	 * @throws IllegalStateException when the command is in none of these places,
	 *                               with what the person can do about it
	 */
	private Path findCommand(String name) {
		String configured = ValueUtils.trimToNull(Utility.getDIHelperProperty(this.pathSetting));
		// The setting decides, and nothing is searched
		if (configured != null) {
			return Path.of(configured);
		}
		String fileName = SystemUtils.IS_OS_WINDOWS ? name + ".exe" : name;
		Stream<String> onPath = Stream.of(ValueUtils.toStringOrEmpty(System.getenv("PATH")).split(File.pathSeparator));
		Stream<String> usual = Stream.of(SystemUtils.USER_HOME + "/.local/bin", "/opt/homebrew/bin", "/usr/local/bin");
		// The first folder that has the command, with the PATH before the usual folders
		return Stream.concat(onPath, usual).filter(folder -> !folder.isBlank())
				.map(folder -> new File(folder, fileName).toPath()).filter(Files::isRegularFile)
				.filter(Files::isExecutable).findFirst()
				.orElseThrow(() -> new IllegalStateException("The " + name
						+ " command was not found on the computer SEMOSS runs on. Install it and sign in to it, or set "
						+ this.pathSetting + " to where it is"));
	}

	/**
	 * Adds the command's folder, where a command that is a script has its runtime,
	 * to the end of the PATH the command is started with.
	 *
	 * @param environment the variables the command is started with, which are
	 *                    changed
	 * @param folder      the command's folder, or null when its path names none
	 */
	private static void addToPath(Map<String, String> environment, Path folder) {
		if (folder != null) {
			environment.merge("PATH", folder.toString(), (path, added) -> path + File.pathSeparator + added);
		}
	}
}
