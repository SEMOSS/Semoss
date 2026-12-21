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

import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;

import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import com.google.gson.stream.JsonWriter;

import prerna.security.SensitiveKeys;
import prerna.util.Constants;

/**
 * Masks the secrets in the request or response of an engine call, which is
 * JSON. The value of a secret key is masked whole, and each text in the JSON is
 * masked on its own, the way {@link MaskingPatternConverter#mask(String)} masks
 * a log message, so the result is JSON with the same fields. A value with no
 * end, such as {@code pwd=[abc} in a question someone typed, is hidden to the
 * end of its own field, and the fields after it stay readable.
 */
final class JsonBodyMasker {

	private JsonBodyMasker() {

	}

	/**
	 * Masks the secrets in a request or response.
	 *
	 * @param body the request or response, or null for a call that has none
	 * @return the body with each secret replaced by
	 *         {@link Constants#SENSITIVE_INFO_MASK}; the same text when there are
	 *         none. Text that is not JSON is masked like a log message
	 */
	static String mask(String body) {
		if (body == null || !(body.startsWith("{") || body.startsWith("[") || body.startsWith("\""))) {
			return MaskingPatternConverter.mask(body);
		}
		try {
			return maskJson(body);
		} catch (IOException | IllegalStateException e) {
			// text that only starts like JSON
			return MaskingPatternConverter.mask(body);
		}
	}

	private static String maskJson(String json) throws IOException {
		StringWriter written = new StringWriter(json.length());
		boolean masked = false;
		try (JsonReader reader = new JsonReader(new StringReader(json)); JsonWriter writer = new JsonWriter(written)) {
			JsonToken token;
			while ((token = reader.peek()) != JsonToken.END_DOCUMENT) {
				switch (token) {
				case BEGIN_OBJECT -> {
					reader.beginObject();
					writer.beginObject();
				}
				case END_OBJECT -> {
					reader.endObject();
					writer.endObject();
				}
				case BEGIN_ARRAY -> {
					reader.beginArray();
					writer.beginArray();
				}
				case END_ARRAY -> {
					reader.endArray();
					writer.endArray();
				}
				case NAME -> {
					String name = reader.nextName();
					writer.name(name);
					if (SensitiveKeys.isSensitiveKey(name) && holdsAValue(reader.peek())) {
						reader.skipValue();
						writer.value(Constants.SENSITIVE_INFO_MASK);
						masked = true;
					}
				}
				case STRING -> {
					String text = reader.nextString();
					String maskedText = MaskingPatternConverter.mask(text);
					writer.value(maskedText);
					masked |= !maskedText.equals(text);
				}
				// a number is copied as it is written, so none loses digits
				case NUMBER -> writer.jsonValue(reader.nextString());
				case BOOLEAN -> writer.value(reader.nextBoolean());
				case NULL -> {
					reader.nextNull();
					writer.nullValue();
				}
				default -> throw new IllegalStateException("Unexpected " + token + " at " + reader.getPath());
				}
			}
		}
		return masked ? written.toString() : json;
	}

	/**
	 * Whether what is under a secret key can be the secret. {@code true},
	 * {@code false} and {@code null} only say whether there is one.
	 */
	private static boolean holdsAValue(JsonToken token) {
		return token != JsonToken.BOOLEAN && token != JsonToken.NULL;
	}
}
