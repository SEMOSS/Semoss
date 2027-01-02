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

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import org.apache.commons.lang3.StringUtils;
import org.json.JSONArray;
import org.json.JSONObject;

import prerna.util.ValueUtils;

/**
 * An external agent's reply as it comes in: the task and conversation it is in,
 * the task's state, and the text so far. It takes each result the agent sends,
 * a whole task, a message, or a change to one, in either way of answering.
 * <p>
 * Outputs of a task are its artifacts. A message on its status is what the agent
 * says about it, such as a question it needs answered.
 */
final class A2AReply {

	/** Where a task stands. */
	enum State {
		/** Still going, or a state this version does not know. */
		WORKING,
		/** Ended with its result. */
		COMPLETED,
		/** Ended with an error. */
		FAILED,
		/** Ended because it was canceled. */
		CANCELED,
		/** The agent did not take the task. */
		REJECTED,
		/** Waits for an answer from the person. */
		INPUT_REQUIRED,
		/** Waits for the person to sign in somewhere. */
		AUTH_REQUIRED;

		/** Whether the task waits for the next message, which continues it. */
		boolean isWaiting() {
			return this == INPUT_REQUIRED || this == AUTH_REQUIRED;
		}

		/** The state a value on the wire names. */
		static State of(String value) {
			String name = value == null ? "" : value.trim().toUpperCase(Locale.ROOT).replace('-', '_');
			name = name.startsWith("TASK_STATE_") ? name.substring("TASK_STATE_".length()) : name;
			for (State state : values()) {
				if (state.name().equals(name)) {
					return state;
				}
			}
			return WORKING;
		}
	}

	/**
	 * What one result adds for the person watching.
	 *
	 * @param text     reply text, or null
	 * @param progress what the agent says it is doing, or null
	 */
	record Update(String text, String progress) {
		static final Update NONE = new Update(null, null);
	}

	/** The most characters of a reply that are kept. */
	static final int MAX_REPLY_CHARS = 500_000;
	/** What a longer reply ends with. */
	static final String CUT_NOTE = "\n\n[The rest of this reply was left out because it is too long.]";
	private static final String SEPARATOR = "\n\n";

	private String taskId;
	private String contextId;
	private State state = State.WORKING;
	/** The text of each artifact by its id, in the order they came. */
	private final Map<String, StringBuilder> artifacts = new LinkedHashMap<>();
	/** The id of the artifact that came last. */
	private String lastArtifactId;
	/** The message the task ended or stopped with, or that is the whole reply. */
	private String message;
	/** What the agent last said it was doing. */
	private String progress;
	private boolean hasDirectMessage;
	/** The text given out so far, to find what a result adds. */
	private final StringBuilder shown = new StringBuilder();
	/** False once the reply changed text already given out. */
	private boolean showing = true;
	private int artifactChars;
	private boolean cut;
	/** The status the task had before the message, or null for a new task. */
	private final JSONObject statusBefore;
	/** The text each artifact had before the message, by its id. */
	private final Map<String, String> artifactsBefore = new LinkedHashMap<>();
	/** Whether the task came back with the status it had before the message. */
	private boolean asBefore;

	/** A reply to a message that starts a task. */
	A2AReply() {
		this(null);
	}

	/**
	 * A reply to a message that goes on with a task. What the task held before the
	 * message is not part of the reply.
	 *
	 * @param taskBefore the task as it stood before the message, or null
	 */
	A2AReply(JSONObject taskBefore) {
		statusBefore = taskBefore == null ? null : taskBefore.optJSONObject("status");
		JSONArray before = taskBefore == null ? null : taskBefore.optJSONArray("artifacts");
		for (int i = 0; before != null && i < before.length(); i++) {
			JSONObject artifact = before.optJSONObject(i);
			if (artifact != null) {
				artifactsBefore.put(artifact.optString("artifactId", ""), partsText(artifact, false));
			}
		}
	}

	/**
	 * Takes one result.
	 *
	 * @param result a result of SendMessage or GetTask, or of a stream's event
	 * @return what it adds
	 */
	Update accept(JSONObject result) {
		if (result == null) {
			return Update.NONE;
		}
		if (result.optJSONObject("task") != null) {
			return acceptTask(result.getJSONObject("task"));
		}
		if (result.optJSONObject("message") != null) {
			JSONObject direct = result.getJSONObject("message");
			readIds(direct.optString("taskId", null), direct.optString("contextId", null));
			hasDirectMessage = true;
			message = limited(partsText(direct));
			return new Update(newText(message), null);
		}
		if (result.optJSONObject("statusUpdate") != null) {
			JSONObject update = result.getJSONObject("statusUpdate");
			readIds(update.optString("taskId", null), update.optString("contextId", null));
			return acceptStatus(update.optJSONObject("status"));
		}
		if (result.optJSONObject("artifactUpdate") != null) {
			JSONObject update = result.getJSONObject("artifactUpdate");
			readIds(update.optString("taskId", null), update.optString("contextId", null));
			return acceptArtifact(update.optJSONObject("artifact"), update.optBoolean("append", false));
		}
		// GetTask answers with the task itself
		return result.optJSONObject("status") != null ? acceptTask(result) : Update.NONE;
	}

	private Update acceptTask(JSONObject task) {
		readIds(task.optString("id", null), task.optString("contextId", null));
		JSONArray current = task.optJSONArray("artifacts");
		if (current != null && !current.isEmpty()) {
			// The task as it stands replaces what came in pieces
			artifacts.clear();
			artifactChars = 0;
			cut = false;
			for (int i = 0; i < current.length(); i++) {
				addArtifact(current.optJSONObject(i), false);
			}
		}
		JSONObject standing = task.optJSONObject("status");
		// An agent can hand the task back before it takes the message up. The
		// question the message answers is then still on it
		asBefore = statusBefore != null && statusBefore.similar(standing);
		Update status = asBefore ? Update.NONE : acceptStatus(standing);
		String added = newText(artifactText());
		return new Update(added, status.progress());
	}

	private Update acceptStatus(JSONObject status) {
		if (status == null) {
			return Update.NONE;
		}
		state = State.of(status.optString("state", null));
		String text = limited(partsText(status.optJSONObject("message")));
		// While the agent works, its message says what it is doing
		if (state == State.WORKING) {
			progress = text == null ? progress : text;
			return new Update(null, text);
		}
		message = text == null ? message : text;
		return Update.NONE;
	}

	private Update acceptArtifact(JSONObject artifact, boolean append) {
		if (artifact == null) {
			return Update.NONE;
		}
		String id = artifact.optString("artifactId", "");
		boolean continues = append && id.equals(lastArtifactId) && artifacts.containsKey(id);
		String added = addArtifact(artifact, append);
		// More of the artifact shown last goes straight on; anything else is
		// compared with what is shown
		if (continues && showing && artifactsBefore.isEmpty()) {
			shown.append(added);
			return new Update(added.isEmpty() ? null : added, null);
		}
		return new Update(newText(artifactText()), null);
	}

	/** Whether the task still stands as it did before the message. */
	boolean isAsBefore() {
		return asBefore;
	}

	/** Takes the status from before the message as the answer to it. */
	void acceptAsBefore() {
		asBefore = false;
		acceptStatus(statusBefore);
	}

	/** Adds an artifact's text, or more of it, and returns the text added. */
	private String addArtifact(JSONObject artifact, boolean append) {
		if (artifact == null) {
			return "";
		}
		String id = artifact.optString("artifactId", "");
		StringBuilder text = artifacts.computeIfAbsent(id, key -> new StringBuilder());
		if (!append) {
			artifactChars -= text.length();
			text.setLength(0);
		}
		lastArtifactId = id;
		String added = partsText(artifact, append);
		int room = MAX_REPLY_CHARS - artifactChars;
		if (added.length() > room) {
			added = added.substring(0, Math.max(0, room));
			cut = true;
		}
		text.append(added);
		artifactChars += added.length();
		return added;
	}

	/** What a text adds to the one given out, or null when it does not go on from it. */
	private String newText(String text) {
		if (!showing || text == null) {
			return null;
		}
		if (text.length() < shown.length() || !text.startsWith(shown.toString())) {
			showing = false;
			return null;
		}
		String added = text.substring(shown.length());
		shown.append(added);
		return added.isEmpty() ? null : added;
	}

	private void readIds(String task, String context) {
		taskId = ValueUtils.isBlank(task) ? taskId : task;
		contextId = ValueUtils.isBlank(context) ? contextId : context;
	}

	/** The task the reply is in, or null when the agent answered without one. */
	String taskId() {
		return taskId;
	}

	/** The agent's id for the conversation, or null when it gave none. */
	String contextId() {
		return contextId;
	}

	/** Where the task stands. A reply without a task is complete. */
	State state() {
		return hasDirectMessage && taskId == null ? State.COMPLETED : state;
	}

	/** Whether nothing more comes for this message. */
	boolean isDone() {
		return hasDirectMessage || state != State.WORKING;
	}

	/**
	 * The whole reply: the text of the artifacts, then the message the task ended
	 * with when it says something else. An agent that sends neither is taken at the
	 * last thing it said while it worked.
	 *
	 * @return the text, or null when the agent sent none
	 */
	String text() {
		String output = artifactText();
		String text = output;
		if (message != null && (output == null || !output.contains(message))) {
			text = output == null ? message : output + SEPARATOR + message;
		}
		text = text == null ? progress : text;
		return text == null ? null : cut ? text + CUT_NOTE : text;
	}

	/** The message the task ended or stopped with, or null. */
	String message() {
		return message;
	}

	private String artifactText() {
		StringBuilder text = new StringBuilder();
		for (Map.Entry<String, StringBuilder> artifact : artifacts.entrySet()) {
			String before = artifactsBefore.getOrDefault(artifact.getKey(), "");
			String added = artifact.getValue().toString();
			added = added.startsWith(before) ? added.substring(before.length()) : added;
			if (!added.isEmpty()) {
				text.append(text.isEmpty() ? "" : SEPARATOR).append(added);
			}
		}
		return text.toString().isBlank() ? null : text.toString();
	}

	private String limited(String text) {
		if (text == null || text.length() <= MAX_REPLY_CHARS) {
			return text;
		}
		cut = true;
		return text.substring(0, MAX_REPLY_CHARS);
	}

	/** The text of a message's parts, or null when it has none. */
	private static String partsText(JSONObject holder) {
		return holder == null ? null : ValueUtils.trimToNull(partsText(holder, false));
	}

	/**
	 * The text of the parts of a message or artifact. Data is shown as JSON, and a
	 * file as its name, since only text is taken for now.
	 *
	 * @param piece whether the parts are a piece of a longer text, which follows
	 *              without a break
	 */
	private static String partsText(JSONObject holder, boolean piece) {
		JSONArray parts = holder.optJSONArray("parts");
		StringBuilder text = new StringBuilder();
		for (int i = 0; parts != null && i < parts.length(); i++) {
			JSONObject part = parts.optJSONObject(i);
			String partText = part == null ? null : partText(part);
			if (partText != null && !partText.isEmpty()) {
				text.append(text.isEmpty() || piece ? "" : "\n").append(partText);
			}
		}
		return text.toString();
	}

	private static String partText(JSONObject part) {
		if (part.opt("text") instanceof String text) {
			return text;
		}
		Object data = part.opt("data");
		if (data != null && data != JSONObject.NULL) {
			String json = data instanceof JSONObject object ? object.toString(2)
					: data instanceof JSONArray array ? array.toString(2) : JSONObject.valueToString(data);
			return "```json\n" + json + "\n```";
		}
		if (part.has("raw") || part.has("url")) {
			String name = ValueUtils.trimToNull(part.optString("filename", null));
			return "[File" + (name == null ? "" : ": " + StringUtils.abbreviate(name, 200)) + "]";
		}
		return null;
	}
}
