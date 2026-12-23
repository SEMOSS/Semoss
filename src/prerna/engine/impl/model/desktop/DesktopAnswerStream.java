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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import prerna.engine.impl.model.responses.AskModelEngineResponse;
import prerna.engine.impl.model.responses.AskToolModelEngineResponse;
import prerna.sablecc2.comm.PixelJobManager;

/**
 * Sends the answer of one model call to the job that makes the call while the
 * program is still writing it, in the chunks every model streams:
 *
 * <pre>
 * {"stream_type": "content", "data": {"content": "Looking it"}}
 * {"stream_type": "content", "data": {"content": " up."}}
 * {"stream_type": "tool", "data": {"index": 0, "id": "call_5f1c"}}
 * {"stream_type": "tool", "data": {"index": 0, "type": "function"}}
 * {"stream_type": "tool", "data": {"index": 0, "function": {"name": "ReadTable"}}}
 * {"stream_type": "tool", "data": {"index": 0, "function": {"arguments": "{\"table\":\"SALES\"}"}}}
 * {"stream_type": "usage", "data": {"input_tokens": 900, "output_tokens": 40}}
 * {"stream_type": "tool", "data": {"finish_reason": "tool_use"}}
 * </pre>
 * <p>
 * The text comes from the thread that reads the program or from a client's
 * request, and the rest from the thread that makes the call. Nothing is sent
 * once the call has ended.
 * </p>
 */
public final class DesktopAnswerStream implements AutoCloseable {

	private static final Logger classLogger = LogManager.getLogger(DesktopAnswerStream.class);

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();
	private static final String CONTENT = "content";
	private static final String TOOL = "tool";
	private static final String FINISH_REASON = "finish_reason";

	/** Takes the chunks, or null when nobody reads them */
	private final Consumer<Map<String, Object>> reader;
	/**
	 * Finds the message in an answer that can call tools, or null for plain text
	 */
	private final DesktopPartialMessageReader messageReader;
	/** The text of the message that was sent */
	private final StringBuilder sent = new StringBuilder();
	/** The first half of a character that takes two, until the second arrives */
	private String half = "";
	private boolean ended;

	/**
	 * @param reader takes the chunks, or null when nobody reads them
	 * @param inJson whether the answer is JSON that can hold tool calls
	 */
	DesktopAnswerStream(Consumer<Map<String, Object>> reader, boolean inJson) {
		this.reader = reader;
		this.messageReader = inJson ? new DesktopPartialMessageReader() : null;
	}

	/**
	 * Opens the stream of a call.
	 *
	 * @param jobId  the pixel job or agent run that makes the call, or null to send
	 *               nothing
	 * @param inJson whether the answer is JSON that can hold tool calls
	 * @return the stream
	 */
	public static DesktopAnswerStream toJob(String jobId, boolean inJson) {
		return new DesktopAnswerStream(
				jobId == null ? null : chunk -> PixelJobManager.getManager().addStreamOut(jobId, chunk), inJson);
	}

	/**
	 * Whether anyone reads the stream.
	 *
	 * @return whether the program's text is worth sending here
	 */
	public boolean isRead() {
		return this.reader != null;
	}

	/**
	 * Takes the next part of the answer as the program writes it.
	 *
	 * @param part the text the program wrote since the last part
	 */
	public synchronized void accept(String part) {
		// An answer that can call tools is JSON, and only its message is for the person
		String text = this.half + (this.messageReader == null ? part : this.messageReader.read(part));
		int end = text.length();
		// Some characters, such as emoji, are two chars in Java. When the part ends
		// between the two, the first waits for the second
		if (end > 0 && Character.isHighSurrogate(text.charAt(end - 1))) {
			end--;
		}
		this.half = text.substring(end);
		sendText(text.substring(0, end));
	}

	/**
	 * Sends what the finished answer adds to the text that was sent: the rest of
	 * the message, the tool calls, the tokens and why the model stopped. Readers
	 * take an answer that ends without its tool calls for one that has none.
	 *
	 * @param message  what the model says to the person
	 * @param calls    the tool calls as the response holds them
	 * @param response the response, for its tokens
	 */
	public synchronized void finish(String message, List<Map<String, Object>> calls,
			AskModelEngineResponse<?> response) {
		// A program that sends no parts, or sent only some, has the rest here
		if (message.startsWith(this.sent.toString())) {
			sendText(message.substring(this.sent.length()));
		}
		// Each call in the pieces a reader puts together: id, type, name and arguments
		for (int i = 0; i < calls.size(); i++) {
			Map<String, Object> call = calls.get(i);
			send(TOOL, Map.of("index", i, "id", call.get(AskToolModelEngineResponse.ID_KEY)));
			send(TOOL, Map.of("index", i, "type", call.get(AskToolModelEngineResponse.TYPE_KEY)));
			send(TOOL, Map.of("index", i, "function", Map.of("name", call.get(AskToolModelEngineResponse.NAME_KEY))));
			send(TOOL, Map.of("index", i, "function",
					Map.of("arguments", GSON.toJson(call.get(AskToolModelEngineResponse.ARGUMENTS_KEY)))));
		}
		Map<String, Object> usage = new LinkedHashMap<>();
		usage.put("input_tokens", response.getNumberOfTokensInPrompt());
		usage.put("output_tokens", response.getNumberOfTokensInResponse());
		usage.put("cache_read_input_tokens", response.getNumberOfCacheReadTokens());
		usage.put("cache_creation_input_tokens", response.getNumberOfCacheCreationTokens());
		usage.put("reasoning_tokens", response.getNumberOfThinkingTokens());
		send("usage", usage);
		// Tells the reader whether the model is done or waits for its tools
		if (calls.isEmpty()) {
			send(CONTENT, Map.of(FINISH_REASON, "stop"));
		} else {
			send(TOOL, Map.of(FINISH_REASON, "tool_use"));
		}
	}

	/**
	 * Ends the stream with the call, so text that arrives late is not sent.
	 */
	@Override
	public synchronized void close() {
		this.ended = true;
	}

	private void sendText(String text) {
		if (!text.isEmpty()) {
			this.sent.append(text);
			send(CONTENT, Map.of(CONTENT, text));
		}
	}

	/** Sends a chunk. A reader that fails ends the stream and not the call */
	private void send(String type, Map<String, Object> data) {
		// Nobody reads the stream, or the call is over
		if (this.reader == null || this.ended) {
			return;
		}
		Map<String, Object> chunk = new LinkedHashMap<>();
		chunk.put("stream_type", type);
		chunk.put("data", data);
		try {
			this.reader.accept(chunk);
		} catch (RuntimeException e) {
			this.ended = true;
			classLogger.warn("Stopped sending an answer while it is written", e);
		}
	}
}
