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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * What the program is asked in one step.
 * <p>
 * The messages are kept apart, and an earlier message reads the same in the
 * next step of a room, unless newer files took the space of an older one. A
 * program that is given them one by one can then find the part it has read
 * before in its prompt cache.
 * </p>
 *
 * @param program         the program that answers
 * @param model           the model it answers with, as the program names it
 * @param effort          how much it thinks, such as {@code high}, or null for
 *                        its default
 * @param systemPrompt    the rules of the step, the room's instructions and its
 *                        tools. A program that takes native messages gets the
 *                        instructions and the rules of the final answer, and an
 *                        empty text when there are none
 * @param messages        the conversation, oldest message first
 * @param responseSchema  the JSON schema the program holds the answer to, or
 *                        null when the answer is plain text
 * @param toolCallsInText whether the text of the answer is the JSON object that
 *                        holds the message and the tool calls. When it is not,
 *                        the whole text is the message, JSON or not
 * @param callHasSchema   whether the call has a schema for its answer, so the
 *                        final answer is one JSON object. The program holds it
 *                        to the schema, or the model reads the schema in the
 *                        prompt
 * @param tools           the tools the model may call, for a program that takes
 *                        them as they are
 */
public record DesktopStepRequest(DesktopProgram program, String model, String effort, String systemPrompt,
		List<DesktopMessage> messages, Map<String, Object> responseSchema, boolean toolCallsInText,
		boolean callHasSchema, List<DesktopTool> tools) {

	/**
	 * Makes the request of a call without tools.
	 *
	 * @param program        the program that answers
	 * @param model          the model it answers with
	 * @param effort         how much it thinks, or null for its default
	 * @param systemPrompt   the rules and the instructions
	 * @param messages       the conversation, oldest message first
	 * @param responseSchema the JSON schema of the answer, or null for plain text
	 */
	public DesktopStepRequest(DesktopProgram program, String model, String effort, String systemPrompt,
			List<DesktopMessage> messages, Map<String, Object> responseSchema) {
		this(program, model, effort, systemPrompt, messages, responseSchema, false, responseSchema != null, List.of());
	}

	/**
	 * Whether the answer is JSON that follows a schema: the one the call asks for,
	 * or the one that holds the message and the tool calls.
	 *
	 * @return whether the answer follows a schema
	 */
	public boolean answersInJson() {
		return this.responseSchema != null;
	}

	/**
	 * Writes the conversation as one text, for a program that takes a single
	 * prompt.
	 *
	 * @return the text of every message
	 */
	public String prompt() {
		return this.messages.stream().map(DesktopMessage::text).collect(Collectors.joining("\n"));
	}

	/**
	 * Lists the files of every message.
	 *
	 * @return the files, in the order of their numbers
	 */
	public List<DesktopAttachment> attachments() {
		return this.messages.stream().flatMap(message -> message.attachments().stream()).toList();
	}

	/**
	 * Asks the same thing again after an answer that could not be read.
	 *
	 * @param problem what was wrong with the answer
	 * @return the request with a last message that tells the problem
	 */
	public DesktopStepRequest askAgain(String problem) {
		// The problem goes after the conversation, so the program finds everything
		// before it in its prompt cache
		List<DesktopMessage> again = new ArrayList<>(this.messages);
		again.add(DesktopMessage
				.of("Your previous reply to this step could not be read: " + problem + ". Write the whole reply again"
						+ (answersInJson() ? ", as one JSON object that matches the schema and nothing else." : ".")));
		return new DesktopStepRequest(this.program, this.model, this.effort, this.systemPrompt, again,
				this.responseSchema, this.toolCallsInText, this.callHasSchema, this.tools);
	}
}
