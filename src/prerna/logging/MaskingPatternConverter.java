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
package prerna.logging;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.config.plugins.Plugin;
import org.apache.logging.log4j.core.config.plugins.PluginFactory;
import org.apache.logging.log4j.core.pattern.ConverterKeys;
import org.apache.logging.log4j.core.pattern.LogEventPatternConverter;
import org.apache.logging.log4j.core.pattern.PatternConverter;

import prerna.security.SecretRedactor;
import prerna.security.SecretShapes;
import prerna.security.SecretValueFinder;
import prerna.security.SecretValueFinder.SecretValue;
import prerna.util.Constants;

/**
 * The {@code %maskMsg} log pattern: the log message and the stack trace of its
 * exception, with every secret masked. A pattern that has it needs no pattern
 * for the exception, such as {@code %ex}, which would write the stack trace
 * again without the masks. The appenders that store a message without a pattern
 * layout call {@link #mask(String)} themselves.
 */
@Plugin(name = "MaskMsg", category = PatternConverter.CATEGORY)
@ConverterKeys({ "maskMsg" })
public class MaskingPatternConverter extends LogEventPatternConverter {

	private static final Pattern TWIN_CALL = Pattern
			.compile("\\bWork(?:GenerateTwinAvatar|SaveTwinStudio|SaveMainTwin)\\s*\\(");
	private static final Pattern TWIN_PICTURE = Pattern.compile(
			"[(,]\\s*(?:reference|headshot|body|image)\\s*=\\s*(?:\\[\\s*)?[\"']?([A-Za-z0-9+/]++={0,2})[\"']?");

	protected MaskingPatternConverter() {
		super("maskMsg", "maskMsg");
	}

	/**
	 * Tells Log4j that this writes the exception of a log event. Log4j adds the
	 * stack trace by itself, with the secrets in it, to a pattern where nothing
	 * does.
	 */
	@Override
	public boolean handlesThrowable() {
		return true;
	}

	@Override
	public void format(LogEvent event, StringBuilder toAppendTo) {
		toAppendTo.append(mask(event.getMessage().getFormattedMessage()));
		if (event.getThrown() != null) {
			StringWriter stackTrace = new StringWriter();
			MaskedThrowable.of(event.getThrown()).printStackTrace(new PrintWriter(stackTrace));
			toAppendTo.append(System.lineSeparator()).append(stackTrace.toString().stripTrailing());
		}
	}

	/**
	 * Masks the secrets in a log message: the values that engines and projects
	 * recorded ({@link SecretRedactor#recordSecrets}), the secrets that can be told
	 * by how they are written ({@link SecretShapes}), and the values of secret keys
	 * ({@link SecretValueFinder#findInLogMessage(String)}). Digital Twin picture
	 * arguments are masked only inside their avatar calls.
	 *
	 * @param message the formatted log message
	 * @return the message with each secret replaced by
	 *         {@link Constants#SENSITIVE_INFO_MASK}
	 */
	static String mask(String message) {
		if (message == null || message.isEmpty()) {
			return message;
		}
		String text = maskTwinPictures(message);
		List<SecretValue> secrets = SecretValueFinder.combine(List.of(SecretRedactor.findRecordedSecrets(text),
				SecretShapes.find(text), SecretValueFinder.findInLogMessage(text)));
		return SecretValueFinder.replace(text, secrets, Constants.SENSITIVE_INFO_MASK);
	}

	// META omits the statement from an insight's recipe, but the log
	// still gets the complete Pixel. Strip pictures first, so the
	// search for secrets never reads megabytes of base64. Quoted
	// names and descriptions can contain commas, parentheses and
	// escaped quotes. Stop at the end of each call, even in a batch.
	private static String maskTwinPictures(String message) {
		if (!message.contains("Work")) {
			return message;
		}
		Matcher call = TWIN_CALL.matcher(message);
		Matcher picture = TWIN_PICTURE.matcher(message);
		StringBuilder masked = null;
		int copied = 0;
		int i = 0;
		while (i < message.length() && call.find(i)) {
			char quote = 0;
			for (i = call.end() - 1; i < message.length(); i++) {
				char c = message.charAt(i);
				if (quote != 0) {
					if (c == '\\') {
						i++;
					} else if (c == quote) {
						quote = 0;
					}
				} else if (c == '"' || c == '\'') {
					quote = c;
				} else if (c == ')') {
					break;
				} else if ((c == '(' || c == ',') && picture.region(i, message.length()).lookingAt()) {
					if (masked == null) {
						masked = new StringBuilder();
					}
					masked.append(message, copied, picture.start(1)).append(Constants.SENSITIVE_INFO_MASK);
					copied = picture.end(1);
					i = picture.end() - 1;
				}
			}
		}
		return masked == null ? message : masked.append(message, copied, message.length()).toString();
	}

	@PluginFactory
	public static MaskingPatternConverter newInstance() {
		return new MaskingPatternConverter();
	}
}
