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
package prerna.engine.impl.function;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.message.BasicNameValuePair;
import org.apache.hc.core5.util.Timeout;

import com.google.gson.JsonElement;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;

import prerna.engine.api.FunctionTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.om.Insight;
import prerna.security.HttpHelperUtility;
import prerna.util.Utility;

public class OpenAITranscribeFunctionEngine extends AbstractFunctionEngine {

	public static final String URL = "URL";
	public static final String API_KEY = "API_KEY";
	public static final String MODEL = "MODEL";

	private static final Timeout REQUEST_TIMEOUT = Timeout.ofMinutes(5);

	private String url;
	private String apiKey;
	private String model;

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);

		this.apiKey = smssProp.getProperty(API_KEY);
		this.url = smssProp.getProperty(URL);
		this.model = smssProp.getProperty(MODEL);

		if (this.apiKey == null || (this.apiKey.isEmpty())) {
			throw new RuntimeException("Must set API key. Use EMPTY if none.");
		}
		if (this.url == null || this.url.isEmpty()) {
			throw new RuntimeException("Must set URL");
		}
	}

	@Override
	public Object execute(Map<String, Object> parameterValues) {
		Insight insight = (Insight) parameterValues.getOrDefault("INSIGHT", null);

		String filePath = (String) parameterValues.getOrDefault("filePath", null);
		if (filePath == null || filePath.isEmpty()) {
			throw new IllegalArgumentException("Parameter 'filePath' is required.");
		}

		try {
			File audioFile = Utility.resolveContainedFile(insight.getInsightFolder(), filePath.replaceFirst("^/+", ""))
					.toFile();
			return transcribe(audioFile);
		} catch (NoSuchFileException e) {
			throw new IllegalArgumentException("No file exists in the insight folder at: " + filePath, e);
		} catch (IOException e) {
			throw new RuntimeException("Transcription failed: " + e.getMessage(), e);
		}
	}

	private String transcribe(File audioFile) throws IOException {
		String modelUrl = this.url.endsWith("/") ? this.url + "audio/transcriptions"
				: this.url + "/audio/transcriptions";

		String boundary = "----JavaBoundary" + UUID.randomUUID();
		byte[] body = buildMultipartBody(boundary, this.model, audioFile);
		ContentType contentType = ContentType.create("multipart/form-data",
				new BasicNameValuePair("boundary", boundary));

		String response = HttpHelperUtility.postRequestBytesBody(
				HttpHelperUtility.getSystemClient(null, null, null, null, REQUEST_TIMEOUT), modelUrl,
				Map.of("Authorization", "Bearer " + this.apiKey), body, contentType);
		return extractTextField(response);
	}

	private static byte[] buildMultipartBody(String boundary, String model, File audioFile) throws IOException {
		String lineBreak = "\r\n";
		ByteArrayOutputStream bos = new ByteArrayOutputStream();

		bos.write(("--" + boundary + lineBreak).getBytes(StandardCharsets.UTF_8));
		bos.write(("Content-Disposition: form-data; name=\"model\"" + lineBreak).getBytes(StandardCharsets.UTF_8));
		bos.write(("Content-Type: text/plain; charset=UTF-8" + lineBreak + lineBreak).getBytes(StandardCharsets.UTF_8));
		bos.write((model + lineBreak).getBytes(StandardCharsets.UTF_8));

		String fileName = audioFile.getName();
		String contentType = guessAudioContentType(fileName);

		bos.write(("--" + boundary + lineBreak).getBytes(StandardCharsets.UTF_8));
		bos.write(("Content-Disposition: form-data; name=\"file\"; filename=\"" + fileName + "\"" + lineBreak)
				.getBytes(StandardCharsets.UTF_8));
		bos.write(("Content-Type: " + contentType + lineBreak + lineBreak).getBytes(StandardCharsets.UTF_8));

		try (FileInputStream fis = new FileInputStream(audioFile)) {
			fis.transferTo(bos);
		}
		bos.write(lineBreak.getBytes(StandardCharsets.UTF_8));

		bos.write(("--" + boundary + "--" + lineBreak).getBytes(StandardCharsets.UTF_8));

		return bos.toByteArray();
	}

	private static String guessAudioContentType(String fileName) {
		String lower = fileName.toLowerCase();
		if (lower.endsWith(".wav")) {
			return "audio/wav";
		}
		if (lower.endsWith(".mp3")) {
			return "audio/mpeg";
		}
		if (lower.endsWith(".m4a")) {
			return "audio/mp4";
		}
		if (lower.endsWith(".flac")) {
			return "audio/flac";
		}
		if (lower.endsWith(".ogg")) {
			return "audio/ogg";
		}
		return "application/octet-stream";
	}

	/**
	 * Reads the transcript from the reply: the {@code text} field of a JSON object.
	 * A reply that is not JSON or has no {@code text} field is returned as it came.
	 *
	 * @param response the reply body, or null when it had none
	 * @return the transcript, or an empty string for an empty reply
	 */
	private static String extractTextField(String response) {
		if (response == null || response.isBlank()) {
			return "";
		}
		try {
			JsonElement parsed = JsonParser.parseString(response);
			if (parsed.isJsonObject()) {
				JsonElement text = parsed.getAsJsonObject().get("text");
				if (text != null && text.isJsonPrimitive()) {
					return text.getAsString();
				}
			}
		} catch (JsonParseException e) {
			return response;
		}
		return response;
	}

	@Override
	public void close() throws IOException {
		// TODO Auto-generated method stub
	}

	@Override
	public String getCatalogSubType(Properties smssProp) {
		return FunctionTypeEnum.OPENAI_TRANSCRIBE.name();
	}
}
