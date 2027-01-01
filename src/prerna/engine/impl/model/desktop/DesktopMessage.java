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
 * One message of the conversation a program is asked to go on with.
 *
 * @param role        who said it: {@value #USER}, {@value #ASSISTANT}, or
 *                    {@value #TOOL} for a tool's result. A program that takes
 *                    the conversation as one text is given every message as the
 *                    user's
 * @param text        the message, with its text files written into it
 * @param calls       the tools the assistant called in it
 * @param toolName    the tool whose result it is, or null
 * @param attachments the images and PDF files it refers to, in the order of
 *                    their numbers
 */
public record DesktopMessage(String role, String text, List<ToolCall> calls, String toolName,
		List<DesktopAttachment> attachments) {

	static final String USER = "user";
	static final String ASSISTANT = "assistant";
	static final String TOOL = "tool";

	/**
	 * Makes a message to the model.
	 *
	 * @param text        the message
	 * @param attachments the files it refers to
	 */
	public DesktopMessage(String text, List<DesktopAttachment> attachments) {
		this(USER, text, List.of(), null, attachments);
	}

	/**
	 * Makes a message that has no files.
	 *
	 * @param text the message
	 * @return the message
	 */
	public static DesktopMessage of(String text) {
		return new DesktopMessage(text, List.of());
	}
}
