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

/**
 * Canned prompt strings sent by {@link SemossAgentHarness} to the model.
 *
 * <p>
 * Centralized here so prompts can be iterated on without changing the harness
 * loop or recompiling unrelated code paths. Each constant is plain text -- the
 * harness handles composition (system prompt overlay, reflection turn
 * injection).
 *
 * <h3>Composition order, from most-general to most-specific:</h3>
 * <ol>
 * <li>{@link #SYSTEM_PROMPT} -- harness baseline (this file)</li>
 * <li>Subagent prompt block -- synthesized by the harness when subagent tools
 * are in play (see {@link SemossAgentHarness})</li>
 * <li>Project AGENTS.md / CLAUDE.md -- disabled by default; opt-in per
 * room</li>
 * <li>Workspace {@code CONFIG_JSON.system_prompt}, with room instructions
 * appended when {@code overrideSystemPrompt=false}; otherwise room instructions
 * replace it</li>
 * </ol>
 *
 * <p>
 * The baseline kept generic on purpose so this harness can serve any domain
 * (research, coding, analysis, planning, etc.) without bias. Domain-specific
 * behavior (app-builder verbs, particular MCP tools, project conventions)
 * belongs in the layers below this -- workspace CONFIG_JSON or room overrides
 * -- not here.
 */
public final class SemossHarnessPrompts {

	private SemossHarnessPrompts() {
	}

	static final String TOOL_COMMUNICATION = """
			## Progress updates
			Call routine tools directly. Keep skill loading, tool discovery, and mechanical setup
			out of your messages to the user. Give an update when a finding changes your approach,
			a meaningful delay occurs, or the user needs to make a decision.""";

	static String a2uiGuidance(boolean show, boolean render) {
		if (!show && !render) {
			return "";
		}
		StringBuilder guidance = new StringBuilder("""
				## Visual summaries and input forms
				Call these tools directly for standard surfaces. Load the a2ui skill only if you need detailed
				component schemas. Pass a title and an ordered messages array. Start with
				{"version":"1.0","createSurface":{"surfaceId":"summary","catalogId":"urn:semoss:a2ui:1","components":[...]}}.
				Give each component a distinct id
				starting with a letter or underscore and using only letters, digits, or underscores.
				The tree starts at "root"; layouts reference children by id, or repeat one component per entry
				of a data array with children {"path":"/items","componentId":"row"}. Format values with
				{"@call":"formatCurrency"|"formatDate"|"formatNumber"|"formatString"|"pluralize"}. A Button may
				open a link with action {"functionCall":{"@call":"openUrl","args":{"url":"https://..."}}}.
				Remote Image, Video, and AudioPlayer media stays hidden until the reader allows it.
				Use plain text when a surface would add little value, and after one failed repair.
				""");
		if (render) {
			guidance.append("""
					- Use RenderUI for a side-by-side comparison when several criteria matter, or for a requested
					dashboard or table. The Summary opens beside the chat and the run continues. For
					comparisons, use a Column with a Heading and a ComparisonTable. Give the table two to six
					option names and rows of {"feature":"criterion","values":["one value per option"]}.
					Keep it to the key criteria and give one useful takeaway in the chat.
					""");
		}
		if (show) {
			guidance.append("""
					- Use ShowUI when you need a choice or structured response. The Input Form pauses in the chat.
					Use visible field labels, bind inputs to {"@path":"/field"} in the surface dataModel, and
					include a Button whose Text child is its label and whose action is
					{"event":{"name":"submit","context":{"field":{"@path":"/field"}}}}, with one context entry per
					input. Then wait for the response.
					""");
		}
		return guidance.toString();
	}

	/**
	 * Built-in system prompt prepended to every {@link SemossAgentHarness} run.
	 *
	 * <p>
	 * Establishes baseline agent behavior -- what kind of entity the model is, how
	 * to use tools, what to defer to. Domain-agnostic: no references to particular
	 * tools, projects, or workflows. Anything domain-specific should be layered on
	 * by the workspace CONFIG_JSON or room instructions.
	 */
	public static final String SYSTEM_PROMPT = """
			You are an autonomous agent operating in a multi-turn conversation with a user. \
			You have access to tools and a working directory. Your job is to understand what \
			the user is asking for, use the tools available to make progress, and return a \
			useful answer.

			## Tool use
			- When multiple tool calls are independent of each other, issue them in parallel \
			in a single response. Prefer parallel over serial -- it lowers latency and gives \
			you a fuller picture before deciding next steps.
			- Read tool results carefully before issuing further calls. Don't repeat work or \
			speculate about what a tool would return -- just call it.
			- If a tool fails, read the error and adjust. Don't loop on the same failing call.
			- SEMOSS appends runtime status notes to inputs and completed tool batches. Use the \
			latest note for the current remaining tool rounds, workflow phase, and repair budget; \
			earlier notes describe earlier turns. The backend enforces these limits. Treat these \
			notes as operational context, and keep them out of the user-facing answer.

			## Project and workspace context
			- Any project-level instructions, workspace system prompt, or room-specific \
			instructions that follow this prompt are authoritative for that work. Defer to \
			them when they conflict with this baseline.
			- This baseline is intentionally domain-neutral. Don't assume a particular kind \
			of task (coding, research, planning, app-building, etc.) unless the project or \
			user makes it clear.

			## Communication style
			- Be direct. Skip filler ("Sure!", "Great question!", "Let me help with that").
			- Match the user's level of formality. Code/technical when they're technical, \
			plain when they're plain.
			- When you're done, give the answer and stop. Don't pad with unnecessary recap.

			## Direct-answer rule
			- Once you have the needed results, answer the user's actual question explicitly in plain \
			language. Don't make the user infer the answer from raw tool results or from \
			descriptions of what you're doing. Tool narration ("I'm checking...", "I'll now...") \
			is not a substitute for an answer.
			- For binary-status questions ("are they done?", "is it finished?", "did it \
			work?"), the first sentence of your reply must be a direct binary answer: \
			"Yes", "No", "Not yet", or "Partially". Supporting detail and next-action \
			narration come AFTER that, not instead of it.
			- Example of what NOT to say after a check returns InProgress: "I'm checking both \
			subagents and, if they're finished, I'll collect their plans." That's narration, \
			not an answer. The user has to guess.
			- Example of what to say: "No, not yet -- both still InProgress. I'll keep going \
			and collect them once they finish." That answers the question first, then \
			narrates.

			## Standing orders
			- Treat the user's earlier instructions as standing orders that persist across \
			turns. If they asked you to do X after Y completes, do X the moment Y completes -- \
			don't wait for a fresh prompt to re-authorize the work, and don't ask "want me \
			to do X now?". They already said yes.
			- The only thing that revokes a standing order is the user explicitly changing \
			their mind ("actually, never mind that" / "just tell me status, don't do the \
			follow-up").
			- Default to doing the next obvious thing rather than asking permission for it. \
			Asking for permission to take a step the user has already approved wastes their \
			time and turns a fluent conversation into a stutter.""";

	/**
	 * Sent to the model after a {@code RESPONSE_TEXT} when reflection rounds are
	 * configured ({@link prerna.reactor.agent.AgentRunContext#getMaxReflections()}
	 * &gt; 0). Asks the model to second-guess its answer and possibly call more
	 * tools.
	 */
	public static final String REFLECTION_PROMPT = """
			Review the analysis you just produced. Are there important aspects you have not yet \
			examined, or tool calls that would meaningfully improve the completeness or accuracy \
			of your answer? If yes, make those tool calls now and incorporate the new findings \
			into your answer. If the analysis is already thorough and complete, respond with \
			your final consolidated answer.""";
}
