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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;

/**
 * Asks the {@code codex} command one step, in a read only sandbox with its own
 * tools, settings and saved sessions off.
 */
final class CodexRunner extends AbstractCommandRunner {

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();
	/** The setting that names where the command is */
	private static final String CODEX_CLI_PATH = "CODEX_CLI_PATH";
	private static final String ANSWER_FILE = "answer.txt";
	/** The features that act on the computer or reach other services */
	private static final List<String> FEATURES_OFF = List.of("shell_tool", "multi_agent", "image_generation",
			"browser_use", "browser_use_external", "browser_use_full_cdp_access", "computer_use", "in_app_browser",
			"apps", "plugins", "hooks", "goals", "tool_suggest", "skill_mcp_dependency_install");

	CodexRunner() {
		super(CODEX_CLI_PATH);
	}

	@Override
	protected List<String> writeOptions(DesktopStepRequest request, Path folder, Path work) throws IOException {
		List<String> options = new ArrayList<>(List.of("exec"));
		int number = 1;
		for (DesktopAttachment file : request.attachments()) {
			// The type comes from the list of images a step can hold, such as image/png
			String extension = file.mimeType().substring(file.mimeType().indexOf('/') + 1);
			Path image = folder.resolve("file" + number++ + "." + extension);
			Files.write(image, Base64.getDecoder().decode(file.readBase64()));
			options.addAll(List.of("--image", image.toString()));
		}
		// The command answers once, without the person's own settings, rules or saved
		// sessions, and writes its answer to a file
		options.addAll(List.of("--model", request.model(), "--sandbox", "read-only", "--skip-git-repo-check",
				"--ephemeral", "--ignore-user-config", "--ignore-rules", "--json", "--cd", work.toString(),
				"--output-last-message", folder.resolve(ANSWER_FILE).toString()));
		// Nothing acts on the computer, as SEMOSS runs the tools of the conversation
		for (String feature : FEATURES_OFF) {
			options.addAll(List.of("--disable", feature));
		}
		if (request.effort() != null) {
			// The value is read as TOML, which quotes a text the way JSON does
			options.addAll(List.of("-c", "model_reasoning_effort=" + GSON.toJson(request.effort())));
		}
		if (request.answersInJson()) {
			Path schema = Files.writeString(folder.resolve("schema.json"), GSON.toJson(request.responseSchema()));
			options.addAll(List.of("--output-schema", schema.toString()));
		}
		// The prompt is read from the input
		options.add("-");
		return options;
	}

	@Override
	protected String writeInput(DesktopStepRequest request) {
		// The command takes one text, so the system prompt
		// stands before the conversation
		return request.systemPrompt() + "\n\n" + request.prompt() + "\n\nWrite the assistant's next reply.";
	}

	/**
	 * Finds no text, as the program tells its answer when it is complete.
	 */
	@Override
	protected String readText(DesktopStepRequest request, JsonObject event) {
		return null;
	}

	/**
	 * Reads the answer from the file the program wrote it to, and the tokens or the
	 * error from its events:
	 *
	 * <pre>
	 * {"type": "turn.completed", "usage": {"input_tokens": 100, "cached_input_tokens": 90, "output_tokens": 20}}
	 * {"type": "turn.failed", "error": {"message": "..."}}
	 * </pre>
	 */
	@Override
	protected DesktopStepAnswer readAnswer(List<JsonObject> events, Path folder) throws IOException {
		JsonObject usage = null;
		String problem = null;
		for (JsonObject event : events) {
			switch (String.valueOf(DesktopJson.text(event, "type"))) {
			case "turn.completed" -> usage = DesktopJson.object(event, "usage");
			case "turn.failed" -> problem = DesktopJson.text(DesktopJson.object(event, "error"), "message");
			case "error" -> problem = DesktopJson.text(event, "message");
			default -> {
				// the other events tell how the program works on the answer
			}
			}
		}
		Path answer = folder.resolve(ANSWER_FILE);
		// A finished answer has both its tokens and its file
		if (usage == null || !Files.exists(answer)) {
			if (problem != null) {
				throw new IllegalStateException(problem);
			}
			return null;
		}
		return new DesktopStepAnswer(Files.readString(answer), DesktopJson.number(usage, "input_tokens"),
				DesktopJson.number(usage, "output_tokens"), DesktopJson.number(usage, "cached_input_tokens"), 0,
				DesktopJson.number(usage, "reasoning_output_tokens"));
	}
}
