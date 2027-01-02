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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import jakarta.mail.Address;
import jakarta.mail.Message;
import jakarta.mail.MessagingException;
import jakarta.mail.Multipart;
import jakarta.mail.Part;
import jakarta.mail.Session;
import jakarta.mail.internet.InternetAddress;
import jakarta.mail.internet.MimeMessage;
import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.util.Utility;

/**
 * Reads an email in the standard format of mail servers (.eml).
 */
public class EMLProcessor extends AbstractEmailProcessor {

	private static final Logger classLogger = LogManager.getLogger(EMLProcessor.class);

	private static final String NORMAL_IMPORTANCE = "Normal";

	/**
	 * Creates a processor for one email.
	 *
	 * @param filePath the absolute path of the email file
	 * @param writer   the writer that receives the text, which this class does not
	 *                 close
	 */
	public EMLProcessor(String filePath, VectorDatabaseCSVWriter writer) {
		super(filePath, writer);
	}

	@Override
	public void process() throws IOException {
		try (FileInputStream is = new FileInputStream(this.filePath)) {
			// the email gets a session of its own, apart from the one that sends emails
			processMessage(new MimeMessage(Session.getInstance(new Properties()), is));
		} catch (MessagingException e) {
			classLogger.error("Failed to read email {}", Utility.cleanLogString(this.filePath), e);
			throw new IOException("Failed to parse EML file: " + getSource(this.filePath), e);
		}
	}

	/**
	 * Writes the email as one row.
	 *
	 * @param message the email
	 * @throws MessagingException if the email cannot be read
	 * @throws IOException        if the content of a part cannot be read
	 */
	private void processMessage(MimeMessage message) throws MessagingException, IOException {
		StringBuilder content = new StringBuilder();

		content.append("EMAIL HEADER\n");
		appendHeader(content, "Subject", message.getSubject());
		appendHeader(content, "From", addressesToString(message.getFrom()));
		appendHeader(content, "To", addressesToString(message.getRecipients(Message.RecipientType.TO)));
		appendHeader(content, "CC", addressesToString(message.getRecipients(Message.RecipientType.CC)));
		appendHeader(content, "BCC", addressesToString(message.getRecipients(Message.RecipientType.BCC)));
		Date sentDate = message.getSentDate();
		appendHeader(content, "Date", sentDate == null ? null : sentDate.toString());
		appendHeader(content, "Importance", getImportance(message));
		content.append("\n");

		StringBuilder body = new StringBuilder();
		appendText(message, body);
		appendBody(content, body.toString());

		List<Part> attachments = new ArrayList<>();
		collectAttachments(message, attachments);
		if (!attachments.isEmpty()) {
			content.append("EMAIL ATTACHMENTS\n");
			for (int i = 0; i < attachments.size(); i++) {
				appendAttachment(content, i + 1, attachments.get(i).getFileName(), attachments.get(i).getSize());
			}
			content.append("\n");
		}

		this.writer.writeRow(getSource(this.filePath), ONLY_PAGE, content.toString());
	}

	/**
	 * Writes email addresses with the names of their owners.
	 *
	 * @param addresses the addresses, or null
	 * @return the addresses with a comma between them, or null when there are none
	 */
	private static String addressesToString(Address[] addresses) {
		if (addresses == null || addresses.length == 0) {
			return null;
		}
		// a name with other letters than English ones is encoded in the email
		return Arrays.stream(addresses)
				.map(address -> address instanceof InternetAddress mail ? mail.toUnicodeString() : address.toString())
				.collect(Collectors.joining(", "));
	}

	/**
	 * Gets the importance from the first header that has one.
	 *
	 * @param message the email
	 * @return High, Normal or Low
	 * @throws MessagingException if the headers cannot be read
	 */
	private static String getImportance(MimeMessage message) throws MessagingException {
		for (String headerName : new String[] { "Importance", "Priority", "X-Priority", "X-MSMail-Priority" }) {
			String[] values = message.getHeader(headerName);
			if (values != null && values.length > 0) {
				return normalizeImportance(values[0]);
			}
		}
		return NORMAL_IMPORTANCE;
	}

	/**
	 * Gives the values of the different headers the same names.
	 *
	 * @param value the value of the header, which is a word, or a number from 1 for
	 *              the highest to 5 for the lowest. Text can come after the number,
	 *              such as {@code 1 (Highest)}.
	 * @return High, Normal or Low
	 */
	private static String normalizeImportance(String value) {
		String firstWord = value.trim().toLowerCase(Locale.ROOT).split("\\s", 2)[0];
		return switch (firstWord) {
		case "high", "urgent", "1", "2" -> "High";
		case "low", "non-urgent", "4", "5" -> "Low";
		default -> NORMAL_IMPORTANCE;
		};
	}

	/**
	 * Adds the text of a part of the email. Many emails have their text twice, as
	 * plain text and as HTML, and then the plain text is used.
	 *
	 * @param part the part, which can have other parts in it
	 * @param text the text to add to
	 * @throws MessagingException if the part cannot be read
	 * @throws IOException        if its content cannot be read
	 */
	private static void appendText(Part part, StringBuilder text) throws MessagingException, IOException {
		if (part.isMimeType("text/plain")) {
			text.append(part.getContent());
		} else if (part.isMimeType("text/html")) {
			if (text.isEmpty()) {
				text.append(htmlToText(String.valueOf(part.getContent())));
			}
		} else if (part.isMimeType("multipart/*")) {
			Multipart multipart = (Multipart) part.getContent();
			for (int i = 0; i < multipart.getCount(); i++) {
				Part bodyPart = multipart.getBodyPart(i);
				if (bodyPart.isMimeType("text/plain") && !isAttachment(bodyPart)) {
					appendText(bodyPart, text);
				}
			}
			// without plain text, the first other part that has text is used
			for (int i = 0; i < multipart.getCount() && text.isEmpty(); i++) {
				Part bodyPart = multipart.getBodyPart(i);
				if (!isAttachment(bodyPart)) {
					appendText(bodyPart, text);
				}
			}
		} else if (part.isMimeType("message/rfc822") && part.getContent() instanceof MimeMessage innerMessage) {
			appendText(innerMessage, text);
		}
	}

	/**
	 * Finds the attachments and the files that are shown in the text, such as
	 * pictures.
	 *
	 * @param part        the part to search, with the parts in it
	 * @param attachments the list to add them to
	 * @throws MessagingException if a part cannot be read
	 * @throws IOException        if the content of a part cannot be read
	 */
	private static void collectAttachments(Part part, List<Part> attachments) throws MessagingException, IOException {
		if (!part.isMimeType("multipart/*")) {
			return;
		}
		Multipart multipart = (Multipart) part.getContent();
		for (int i = 0; i < multipart.getCount(); i++) {
			Part bodyPart = multipart.getBodyPart(i);
			if ((isAttachment(bodyPart) || Part.INLINE.equalsIgnoreCase(bodyPart.getDisposition()))
					&& bodyPart.getFileName() != null) {
				attachments.add(bodyPart);
			}
			collectAttachments(bodyPart, attachments);
		}
	}

	/**
	 * Checks whether a part is an attachment and not text of the email.
	 *
	 * @param part the part
	 * @return true if it is
	 * @throws MessagingException if the part cannot be read
	 */
	private static boolean isAttachment(Part part) throws MessagingException {
		return Part.ATTACHMENT.equalsIgnoreCase(part.getDisposition());
	}

}
