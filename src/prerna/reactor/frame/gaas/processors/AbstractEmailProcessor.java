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
package prerna.reactor.frame.gaas.processors;

import org.jsoup.Jsoup;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;

/**
 * Reads an email as one page, with its headers, its text and a list of its
 * attachments.
 */
abstract class AbstractEmailProcessor extends AbstractFileProcessor {

	/**
	 * Creates a processor for one email.
	 *
	 * @param filePath the absolute path of the email file
	 * @param writer   the writer that receives the text, which the processor does
	 *                 not close
	 */
	AbstractEmailProcessor(String filePath, VectorDatabaseCSVWriter writer) {
		super(filePath, writer);
	}

	/**
	 * Adds a header on a line of its own, unless it has no value.
	 *
	 * @param content the text to add to
	 * @param name    the name of the header
	 * @param value   its value, or null
	 */
	protected static void appendHeader(StringBuilder content, String name, String value) {
		if (value != null && !value.isEmpty()) {
			content.append(name).append(": ").append(value).append("\n");
		}
	}

	/**
	 * Adds the text of the email under its own heading.
	 *
	 * @param content the text to add to
	 * @param body    the text of the email, or null
	 */
	protected static void appendBody(StringBuilder content, String body) {
		content.append("EMAIL BODY\n");
		content.append(body == null || body.isBlank() ? "No body content found" : body.trim());
		content.append("\n\n");
	}

	/**
	 * Adds an attachment on a line of its own.
	 *
	 * @param content  the text to add to
	 * @param number   the number of the attachment, where the first one is 1
	 * @param fileName the name of its file
	 * @param size     its size in bytes, or 0 or less when it is not known
	 */
	protected static void appendAttachment(StringBuilder content, int number, String fileName, int size) {
		content.append("Attachment ").append(number).append(": ").append(fileName);
		if (size > 0) {
			content.append(" (Size: ").append(size).append(" bytes)");
		}
		content.append("\n");
	}

	/**
	 * Gets the text that a reader of an HTML email sees, without its styles and
	 * scripts.
	 *
	 * @param html the HTML, or null
	 * @return the text on one line
	 */
	protected static String htmlToText(String html) {
		return html == null ? "" : Jsoup.parse(html).text().trim();
	}

}
