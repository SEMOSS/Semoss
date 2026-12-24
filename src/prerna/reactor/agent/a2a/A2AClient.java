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
package prerna.reactor.agent.a2a;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;

import javax.net.ssl.SSLException;

import org.apache.commons.lang3.StringUtils;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.classic.methods.HttpUriRequestBase;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.util.Timeout;
import org.json.JSONException;
import org.json.JSONObject;

import prerna.project.impl.ProjectExternalAgent;
import prerna.project.impl.ProjectExternalAgent.AuthType;
import prerna.project.impl.ProjectExternalAgent.Connection;
import prerna.security.HttpHelperUtility;
import prerna.util.ValueUtils;

/**
 * Calls one external agent over A2A 1.0, as JSON-RPC over HTTP: reads its card,
 * sends it messages, and reads and cancels its tasks.
 * <p>
 * The address comes from a person who need not be an admin, so the client only
 * connects to public addresses or ones an admin listed
 * ({@link HttpHelperUtility#getExternalAgentClient}), follows no redirect, reads
 * a limited amount, and sends the sign in only to the host the person entered.
 */
final class A2AClient implements Closeable {

	private static final String CARD_PATH = "/.well-known/agent-card.json";
	private static final String PROTOCOL_VERSION = "1.0";
	private static final String EVENT_STREAM = "text/event-stream";
	/** The most read of a card. */
	private static final int MAX_CARD_BYTES = 1024 * 1024;
	/** The most read of one answer, or of one event of a stream. */
	private static final int MAX_ANSWER_BYTES = 16 * 1024 * 1024;
	/** The most read of a whole stream. */
	private static final long MAX_STREAM_BYTES = 64L * 1024 * 1024;
	/** The most characters of an agent's own error text that are repeated. */
	private static final int MAX_ERROR_CHARS = 300;

	private final Connection connection;
	private final URI address;
	private final CloseableHttpClient http;

	/**
	 * A client for an agent.
	 *
	 * @param connection  where the agent is and how to sign in
	 * @param readTimeout how long to wait for each read of an answer
	 */
	A2AClient(Connection connection, Timeout readTimeout) {
		this.connection = connection;
		this.address = ProjectExternalAgent.requireUsableAddress(connection.address());
		this.http = HttpHelperUtility.getExternalAgentClient(readTimeout);
	}

	/**
	 * Reads the agent's card. The address can be the one the card is under, the
	 * card's own, or the one messages go to; for the last, the card found above it
	 * must name that address, so another agent on the host is never taken for it.
	 *
	 * @return the card
	 * @throws A2AException when there is no card, or not one that can be used
	 */
	A2AAgentCard readCard() {
		String base = StringUtils.stripEnd(address.toString(), "/");
		if (base.endsWith(".json")) {
			JSONObject card = readCardAt(address);
			if (card == null) {
				throw noCard();
			}
			return usable(A2AAgentCard.parse(card, address));
		}
		boolean first = true;
		for (URI candidate : cardAddresses(base)) {
			JSONObject json = readCardAt(candidate);
			if (json != null) {
				if (first) {
					return usable(A2AAgentCard.parse(json, candidate));
				}
				try {
					A2AAgentCard card = A2AAgentCard.parse(json, candidate);
					if (base.equals(StringUtils.stripEnd(card.url().toString(), "/"))) {
						return usable(card);
					}
				} catch (A2AException e) {
					// the card of another agent on the host
				}
			}
			first = false;
		}
		throw noCard();
	}

	/** Under the address itself, then above it, then at the host's top. */
	private Set<URI> cardAddresses(String base) {
		Set<URI> candidates = new LinkedHashSet<>();
		candidates.add(URI.create(base + CARD_PATH));
		String path = StringUtils.stripEnd(StringUtils.defaultString(address.getRawPath()), "/");
		String host = base.substring(0, base.length() - path.length());
		if (path.lastIndexOf('/') > 0) {
			candidates.add(URI.create(host + path.substring(0, path.lastIndexOf('/')) + CARD_PATH));
		}
		candidates.add(URI.create(host + CARD_PATH));
		return candidates;
	}

	private A2AException noCard() {
		return new A2AException("No agent card was found at " + connection.address()
				+ ". Enter the address the agent's card is under, or the address of the card itself");
	}

	/** The JSON at an address, or null when there is none there. */
	private JSONObject readCardAt(URI uri) {
		HttpGet request = new HttpGet(uri);
		request.setHeader("Accept", ContentType.APPLICATION_JSON.getMimeType());
		return call(request, response -> {
			int status = response.getCode();
			if (status == 404 || status == 405 || status == 410) {
				return null;
			}
			requireSuccess(response, null);
			try {
				return new JSONObject(readBody(response, MAX_CARD_BYTES));
			} catch (JSONException e) {
				// a page of a website, for one
				return null;
			}
		});
	}

	/** Refuses a card whose messages go somewhere the sign in may not be sent. */
	private A2AAgentCard usable(A2AAgentCard card) {
		URI url;
		try {
			url = ProjectExternalAgent.requireUsableAddress(card.url().toString());
		} catch (IllegalArgumentException e) {
			throw new A2AException("The agent's card sends messages to " + card.url() + ", which cannot be used: "
					+ e.getMessage(), e);
		}
		if (connection.authType() != AuthType.NONE && !isEnteredHost(url)) {
			throw new A2AException("The agent's card sends messages to " + url.getHost()
					+ ", another host than the one entered, so the sign in is not sent there. Enter an address on "
					+ url.getHost());
		}
		return card;
	}

	/**
	 * Sends a message and waits for the agent's answer.
	 *
	 * @param card   the agent's card
	 * @param params the message and its configuration
	 * @return the result, holding a task or a message
	 */
	JSONObject sendMessage(A2AAgentCard card, JSONObject params) {
		return rpc(card, "SendMessage", params);
	}

	/**
	 * Sends a message and gives each event of the agent's answer as it comes, until
	 * the stream ends or the reader has had enough.
	 *
	 * @param card   the agent's card
	 * @param params the message and its configuration
	 * @param reader takes each result, and returns false to stop reading
	 * @throws A2AException when the agent refuses the message or the stream breaks
	 */
	void streamMessage(A2AAgentCard card, JSONObject params, Predicate<JSONObject> reader) {
		HttpPost request = rpcRequest(card, "SendStreamingMessage", params);
		request.setHeader("Accept", EVENT_STREAM);
		call(request, response -> {
			String type = response.getEntity() == null ? null : response.getEntity().getContentType();
			if (response.getCode() / 100 != 2 || type == null || !StringUtils.startsWithIgnoreCase(type, EVENT_STREAM)) {
				// An agent can answer at once, or refuse, with plain JSON
				reader.test(readAnswer(response));
				return null;
			}
			try (EventReader events = new EventReader(response.getEntity().getContent())) {
				String event;
				while ((event = events.next()) != null) {
					if (!reader.test(result(parse(event)))) {
						// Aborted rather than read to its end, which may never come
						request.abort();
						return null;
					}
				}
			}
			return null;
		});
	}

	/**
	 * Reads a task as it stands.
	 *
	 * @param card   the agent's card
	 * @param taskId the task
	 * @return the task
	 */
	JSONObject getTask(A2AAgentCard card, String taskId) {
		return rpc(card, "GetTask", new JSONObject().put("id", taskId));
	}

	/**
	 * Asks the agent to cancel a task.
	 *
	 * @param card   the agent's card
	 * @param taskId the task
	 */
	void cancelTask(A2AAgentCard card, String taskId) {
		rpc(card, "CancelTask", new JSONObject().put("id", taskId));
	}

	private JSONObject rpc(A2AAgentCard card, String method, JSONObject params) {
		HttpPost request = rpcRequest(card, method, params);
		request.setHeader("Accept", ContentType.APPLICATION_JSON.getMimeType());
		return call(request, this::readAnswer);
	}

	private static HttpPost rpcRequest(A2AAgentCard card, String method, JSONObject params) {
		if (card.tenant() != null) {
			params.put("tenant", card.tenant());
		}
		JSONObject body = new JSONObject().put("jsonrpc", "2.0").put("id", UUID.randomUUID().toString())
				.put("method", method).put("params", params);
		HttpPost request = new HttpPost(card.url());
		request.setEntity(new StringEntity(body.toString(), ContentType.APPLICATION_JSON));
		return request;
	}

	/** What reads a response. */
	private interface ResponseReader<T> {
		T read(ClassicHttpResponse response) throws IOException;
	}

	/** Sends a request with the sign in, when it goes to the host entered. */
	private <T> T call(HttpUriRequestBase request, ResponseReader<T> reader) {
		String host = null;
		try {
			URI uri = request.getUri();
			host = uri.getHost();
			request.setHeader("A2A-Version", PROTOCOL_VERSION);
			if (connection.authToken() != null && isEnteredHost(uri)) {
				if (connection.authType() == AuthType.BEARER) {
					request.setHeader("Authorization", "Bearer " + connection.authToken());
				} else if (connection.authType() == AuthType.API_KEY) {
					request.setHeader(connection.authHeader(), connection.authToken());
				}
			}
			try (ClassicHttpResponse response = http.executeOpen(null, request, null)) {
				return reader.read(response);
			}
		} catch (URISyntaxException e) {
			throw new A2AException("The agent's address is not a valid url", e);
		} catch (UnknownHostException e) {
			throw new A2AException("The host " + host + " was not found", e);
		} catch (SSLException e) {
			throw new A2AException("A secure connection to " + host + " could not be made: " + e.getMessage(), e);
		} catch (IOException e) {
			throw new A2AException("The agent at " + host + " could not be reached: " + reason(e), e);
		}
	}

	private static String reason(IOException e) {
		return e.getMessage() == null ? e.getClass().getSimpleName()
				: StringUtils.abbreviate(e.getMessage(), MAX_ERROR_CHARS);
	}

	/** Whether an address is on the host, port and scheme the person entered. */
	private boolean isEnteredHost(URI uri) {
		return address.getScheme().equalsIgnoreCase(uri.getScheme()) && address.getHost().equalsIgnoreCase(uri.getHost())
				&& port(address) == port(uri);
	}

	private static int port(URI uri) {
		return uri.getPort() >= 0 ? uri.getPort() : "https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
	}

	/** The result of a JSON-RPC answer, also of one sent with an error status. */
	private JSONObject readAnswer(ClassicHttpResponse response) throws IOException {
		String body = readBody(response, MAX_ANSWER_BYTES);
		requireSuccess(response, body);
		return result(parse(body));
	}

	private static JSONObject parse(String body) {
		try {
			return new JSONObject(body);
		} catch (JSONException e) {
			throw new A2AException("The agent's answer is not valid JSON", e);
		}
	}

	private static JSONObject result(JSONObject answer) {
		JSONObject error = answer.optJSONObject("error");
		if (error != null) {
			throw agentError(error);
		}
		JSONObject result = answer.optJSONObject("result");
		if (result == null) {
			throw new A2AException("The agent's answer holds no result");
		}
		return result;
	}

	private static A2AException agentError(JSONObject error) {
		String message = ValueUtils.trimToNull(error.optString("message", null));
		int code = error.optInt("code");
		return new A2AException("The agent answered with an error: "
				+ (message == null ? "code " + code : StringUtils.abbreviate(message, MAX_ERROR_CHARS)), code, null);
	}

	/** Turns an answer that is not a success into an error a person can act on. */
	private void requireSuccess(ClassicHttpResponse response, String body) {
		int status = response.getCode();
		if (status / 100 == 2) {
			return;
		}
		if (status == 401 || status == 403) {
			throw new A2AException(connection.authToken() == null
					? "The agent needs a sign in (" + status + "). Add its token or API key"
					: "The agent refused the sign in (" + status + "). Check its token or API key");
		}
		if (status / 100 == 3) {
			throw new A2AException("The agent's address redirects somewhere else (" + status
					+ "). Check the address and the sign in, or enter the address it leads to");
		}
		if (body != null) {
			JSONObject error = null;
			try {
				error = new JSONObject(body).optJSONObject("error");
			} catch (JSONException e) {
				// not a JSON-RPC error
			}
			if (error != null) {
				throw agentError(error);
			}
		}
		throw new A2AException("The agent answered with the HTTP status " + status);
	}

	private static String readBody(ClassicHttpResponse response, int maxBytes) throws IOException {
		HttpEntity entity = response.getEntity();
		if (entity == null) {
			return "";
		}
		try (InputStream content = entity.getContent()) {
			byte[] bytes = content.readNBytes(maxBytes + 1);
			if (bytes.length > maxBytes) {
				throw new A2AException("The agent's answer is too long");
			}
			return new String(bytes, StandardCharsets.UTF_8);
		}
	}

	@Override
	public void close() throws IOException {
		http.close();
	}

	/** Reads the data of the events of a server sent event stream. */
	static final class EventReader implements Closeable {

		private static final List<String> DATA_FIELD = List.of("data:", "data");

		private final InputStream in;
		private final byte[] buffer = new byte[8192];
		private int position;
		private int length;
		private long total;
		/** Whether the last line ended with a carriage return, so a line feed is part of it. */
		private boolean afterReturn;

		EventReader(InputStream in) {
			this.in = in;
		}

		/**
		 * The data of the next event that has any, its lines joined, or null at the
		 * end. An event cut off by the end of the stream is given too, since agents
		 * leave out the last blank line.
		 */
		String next() throws IOException {
			StringBuilder data = new StringBuilder();
			boolean hasData = false;
			String line;
			while ((line = readLine()) != null) {
				if (line.isEmpty()) {
					if (hasData && !data.toString().isBlank()) {
						return data.toString();
					}
					data.setLength(0);
					hasData = false;
				} else if (line.startsWith(DATA_FIELD.get(0)) || line.equals(DATA_FIELD.get(1))) {
					String value = line.length() <= 5 ? "" : line.substring(line.charAt(5) == ' ' ? 6 : 5);
					data.append(hasData ? "\n" : "").append(value);
					hasData = true;
					if (data.length() > MAX_ANSWER_BYTES) {
						throw new A2AException("The agent's answer is too long");
					}
				}
			}
			return hasData && !data.toString().isBlank() ? data.toString() : null;
		}

		/** The next line without its end, which is any of the three SSE allows. */
		private String readLine() throws IOException {
			ByteArrayOutputStream line = new ByteArrayOutputStream();
			int b;
			while ((b = read()) >= 0) {
				if (b == '\n') {
					if (afterReturn) {
						afterReturn = false;
						continue;
					}
					return line.toString(StandardCharsets.UTF_8);
				}
				afterReturn = b == '\r';
				if (afterReturn) {
					return line.toString(StandardCharsets.UTF_8);
				}
				line.write(b);
				if (line.size() > MAX_ANSWER_BYTES) {
					throw new A2AException("The agent's answer is too long");
				}
			}
			return line.size() == 0 ? null : line.toString(StandardCharsets.UTF_8);
		}

		private int read() throws IOException {
			if (position >= length) {
				length = in.read(buffer);
				position = 0;
				if (length <= 0) {
					length = 0;
					return -1;
				}
				total += length;
				if (total > MAX_STREAM_BYTES) {
					throw new A2AException("The agent's answer is too long");
				}
			}
			return buffer[position++] & 0xFF;
		}

		@Override
		public void close() throws IOException {
			in.close();
		}
	}
}
