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

import java.util.List;

import prerna.engine.impl.model.desktop.DesktopParsedAnswer.ToolCall;

/**
 * What the program answered, as it wrote it, with the tokens it reported.
 * {@link DesktopParsedAnswer} finds the message and the tool calls in it.
 *
 * @param text                what the program wrote
 * @param promptTokens        every token it read, cache reads and writes
 *                            included
 * @param responseTokens      every token it wrote, thinking included
 * @param cacheReadTokens     the prompt tokens read from its cache
 * @param cacheCreationTokens the prompt tokens written to its cache
 * @param thinkingTokens      the response tokens spent on thinking
 * @param calls               the tools it wants to call, from a program that
 *                            names them beside its text
 */
public record DesktopStepAnswer(String text, int promptTokens, int responseTokens, int cacheReadTokens,
		int cacheCreationTokens, int thinkingTokens, List<ToolCall> calls) {

	/**
	 * Makes the answer of a program whose tool calls, when it has any, are in its
	 * text.
	 *
	 * @param text                what the program wrote
	 * @param promptTokens        every token it read
	 * @param responseTokens      every token it wrote
	 * @param cacheReadTokens     the prompt tokens read from its cache
	 * @param cacheCreationTokens the prompt tokens written to its cache
	 * @param thinkingTokens      the response tokens spent on thinking
	 */
	public DesktopStepAnswer(String text, int promptTokens, int responseTokens, int cacheReadTokens,
			int cacheCreationTokens, int thinkingTokens) {
		this(text, promptTokens, responseTokens, cacheReadTokens, cacheCreationTokens, thinkingTokens, List.of());
	}

	/**
	 * Adds the tokens of an earlier answer that this one replaces, so that both are
	 * counted.
	 *
	 * @param earlier the answer this one replaces
	 * @return this answer's text and tool calls with the tokens of both
	 */
	public DesktopStepAnswer countingAlso(DesktopStepAnswer earlier) {
		return new DesktopStepAnswer(this.text, this.promptTokens + earlier.promptTokens,
				this.responseTokens + earlier.responseTokens, this.cacheReadTokens + earlier.cacheReadTokens,
				this.cacheCreationTokens + earlier.cacheCreationTokens, this.thinkingTokens + earlier.thinkingTokens,
				this.calls);
	}
}
