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

import java.io.FileInputStream;
import java.io.IOException;
import java.util.Calendar;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.poi.hsmf.MAPIMessage;
import org.apache.poi.hsmf.datatypes.AttachmentChunks;
import org.apache.poi.hsmf.datatypes.MAPIProperty;
import org.apache.poi.hsmf.datatypes.PropertyValue;
import org.apache.poi.hsmf.exceptions.ChunkNotFoundException;

import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.util.Utility;

/**
 * Reads an email that was saved from Outlook (.msg).
 */
public class MSGProcessor extends AbstractEmailProcessor {

	private static final Logger classLogger = LogManager.getLogger(MSGProcessor.class);

	/**
	 * Reads one field of an email.
	 *
	 * @param <T> the type of the field
	 */
	private interface FieldReader<T> {
		T read() throws ChunkNotFoundException;
	}

	/**
	 * Creates a processor for one email.
	 *
	 * @param filePath the absolute path of the email file
	 * @param writer   the writer that receives the text, which this class does not
	 *                 close
	 */
	public MSGProcessor(String filePath, VectorDatabaseCSVWriter writer) {
		super(filePath, writer);
	}

	@Override
	public void process() throws IOException {
		try (FileInputStream is = new FileInputStream(this.filePath); MAPIMessage message = new MAPIMessage(is)) {
			processMessage(message);
		} catch (IOException e) {
			classLogger.error("Failed to read email {}", Utility.cleanLogString(this.filePath), e);
			throw e;
		}
	}

	/**
	 * Writes the email as one row.
	 *
	 * @param message the email
	 */
	private void processMessage(MAPIMessage message) {
		StringBuilder content = new StringBuilder();

		content.append("EMAIL HEADER\n");
		appendHeader(content, "Subject", readField(message::getSubject));
		appendHeader(content, "From", readField(message::getDisplayFrom));
		appendHeader(content, "To", readField(message::getDisplayTo));
		appendHeader(content, "CC", readField(message::getDisplayCC));
		appendHeader(content, "BCC", readField(message::getDisplayBCC));
		Calendar date = readField(message::getMessageDate);
		appendHeader(content, "Date", date == null ? null : date.getTime().toString());
		appendHeader(content, "Importance", getImportance(message));
		content.append("\n");

		appendBody(content, getBody(message));

		AttachmentChunks[] attachments = message.getAttachmentFiles();
		if (attachments != null && attachments.length > 0) {
			content.append("EMAIL ATTACHMENTS\n");
			for (int i = 0; i < attachments.length; i++) {
				byte[] data = attachments[i].getAttachData() == null ? null : attachments[i].getAttachData().getValue();
				appendAttachment(content, i + 1, getFileName(attachments[i]), data == null ? 0 : data.length);
			}
			content.append("\n");
		}

		this.writer.writeRow(getSource(this.filePath), ONLY_PAGE, content.toString());
	}

	/**
	 * Reads a field that an email does not need to have.
	 *
	 * @param <T>    the type of the field
	 * @param reader reads the field
	 * @return the value, or null when the email does not have the field
	 */
	private static <T> T readField(FieldReader<T> reader) {
		try {
			return reader.read();
		} catch (ChunkNotFoundException e) {
			classLogger.debug("The email does not have a field", e);
			return null;
		}
	}

	/**
	 * Gets the name of an attachment.
	 *
	 * @param attachment the attachment
	 * @return the full name, or else the short one of old Windows versions
	 */
	private static String getFileName(AttachmentChunks attachment) {
		if (attachment.getAttachLongFileName() != null) {
			return attachment.getAttachLongFileName().getValue();
		}
		if (attachment.getAttachFileName() != null) {
			return attachment.getAttachFileName().getValue();
		}
		return "Unknown filename";
	}

	/**
	 * Gets the importance of an email.
	 *
	 * @param message the email
	 * @return High, Normal or Low
	 */
	private static String getImportance(MAPIMessage message) {
		List<PropertyValue> values = message.getMainChunks().getProperties().get(MAPIProperty.IMPORTANCE);
		if (values != null && !values.isEmpty() && values.get(0).getValue() instanceof Number importance) {
			return switch (importance.intValue()) {
			case 0 -> "Low";
			case 2 -> "High";
			default -> "Normal";
			};
		}
		return "Normal";
	}

	/**
	 * Gets the text of an email, from its plain text or else from its HTML.
	 *
	 * @param message the email
	 * @return the text, or null when it has none
	 */
	private static String getBody(MAPIMessage message) {
		String text = readField(message::getTextBody);
		if (text != null && !text.isBlank()) {
			return text;
		}
		String html = readField(message::getHtmlBody);
		return html == null ? null : htmlToText(html);
	}

}
