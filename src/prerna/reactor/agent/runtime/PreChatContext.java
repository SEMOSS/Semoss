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
package prerna.reactor.agent.runtime;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONObject;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import prerna.engine.api.ToolExecutionResult;
import prerna.engine.impl.model.Room;
import prerna.om.Insight;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.agent.mcp.MCPUtility.MCPExecution;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Playground only: runs one toolbox tool before a room's first message and
 * returns its result as a note that goes in front of that message's text. The
 * model reads it; the UI shows only what the user typed (uiText). Configured by
 * playground.preChatTool in the active theme. Failures are logged and skipped.
 */
public final class PreChatContext {

	private static final Logger logger = LogManager.getLogger(PreChatContext.class);
	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();

	/** Result characters kept when the configuration does not set a limit. */
	public static final int DEFAULT_MAX_CHARS = 60_000;

	private PreChatContext() {
	}

	/**
	 * Which tool to run and with what arguments.
	 *
	 * @param toolboxIds engine or project ids of the toolboxes (MCPs) to look in,
	 *                   in order; the first one that provides {@code tool} runs it
	 * @param tool       tool name as listed by the toolbox
	 * @param args       tool arguments, never {@code null}
	 * @param maxChars   result characters kept in the note
	 */
	public record Spec(List<String> toolboxIds, String tool, Map<String, Object> args, int maxChars) {

		public Spec {
			toolboxIds = List.copyOf(toolboxIds);
			args = args == null ? Collections.emptyMap() : Collections.unmodifiableMap(new LinkedHashMap<>(args));
			maxChars = maxChars > 0 ? maxChars : DEFAULT_MAX_CHARS;
		}

		/**
		 * Builds a spec that looks for the tool in each toolbox in turn, or returns
		 * {@code null} when no toolbox id is given or the tool is blank. Blank and
		 * repeated ids are dropped.
		 */
		public static Spec anyOf(List<String> toolboxIds, String tool, Map<String, Object> args, Integer maxChars) {
			tool = trimToNull(tool);
			java.util.Set<String> ids = new java.util.LinkedHashSet<>();
			if (toolboxIds != null) {
				for (String id : toolboxIds) {
					id = trimToNull(id);
					if (id != null) {
						ids.add(id);
					}
				}
			}
			if (ids.isEmpty() || tool == null) {
				return null;
			}
			return new Spec(new ArrayList<>(ids), tool, args, maxChars == null ? 0 : maxChars);
		}
	}

	/**
	 * Runs the tool when the room is a top-level playground room with no messages
	 * yet, and returns the note to put in front of the first user message, or null
	 * to skip. Sub-agent rooms inherit the playground project id, so they are
	 * skipped by their parent room id.
	 */
	public static String noteForFirstMessage(Room room, Insight insight, Spec spec) {
		if (spec == null || room == null || insight == null || !room.usesPlaygroundSystemPromptWrapper()
				|| room.getParentRoomId() != null || !room.getMessages().isEmpty()) {
			return null;
		}
		try {
			return runTool(room, insight, spec);
		} catch (Exception e) {
			logger.warn("PreChatContext: skipped {} for room={}: {}", spec.tool(), room.getId(), e.getMessage(), e);
			return null;
		}
	}

	private static String runTool(Room room, Insight insight, Spec spec) {
		String toolboxId = null;
		JSONObject tool = null;
		for (String candidate : spec.toolboxIds()) {
			try {
				tool = PlatformAgentTools.findMcpTool(candidate, spec.tool());
			} catch (Exception e) {
				logger.warn("PreChatContext: cannot read toolbox {}: {}", candidate, e.getMessage());
			}
			if (tool != null) {
				toolboxId = candidate;
				break;
			}
		}
		if (tool == null) {
			logger.warn("PreChatContext: skipped room={}: tool {} is missing or disabled in toolboxes {}",
					room.getId(), spec.tool(), spec.toolboxIds());
			return null;
		}
		JSONObject meta = tool.optJSONObject("_meta");
		if (!autoExecutes(tool)) {
			logger.warn("PreChatContext: skipped room={}: tool {} is not marked auto, so it needs approval",
					room.getId(), spec.tool());
			return null;
		}
		String functionName = meta != null ? meta.optString(MCPUtility.SMSS_FUNCTION_NAME, spec.tool())
				: spec.tool();

		// bind only once we know the tool will run
		String boundRoomId = trimToNull(insight.getRoomId());
		if (boundRoomId == null) {
			insight.setRoomForInsight(room);
		} else if (!boundRoomId.equals(room.getId())) {
			logger.warn("PreChatContext: skipped {} for room={}: insight is bound to room={}", spec.tool(),
					room.getId(), boundRoomId);
			return null;
		}

		long start = System.currentTimeMillis();
		ToolExecutionResult result = MCPUtility.executeToolResult(toolboxId, functionName,
				new LinkedHashMap<>(spec.args()), insight);
		String output = result.isSuccess() ? stringify(result.getOutput()) : null;
		if (output == null || output.isBlank()) {
			logger.warn("PreChatContext: skipped room={}: tool {} returned no usable result", room.getId(),
					spec.tool());
			return null;
		}
		logger.info("PreChatContext: room={} toolbox={} tool={} chars={} ms={}", room.getId(), toolboxId,
				spec.tool(), output.length(), System.currentTimeMillis() - start);
		return note(spec.tool(), output, spec.maxChars());
	}

	// normal dispatch treats a missing or unknown execution mode as ask, so only an explicit auto runs here
	static boolean autoExecutes(JSONObject tool) {
		JSONObject meta = tool == null ? null : tool.optJSONObject("_meta");
		return meta != null
				&& MCPExecution.fromValue(meta.optString(MCPUtility.SMSS_MCP_EXECUTION, null)) == MCPExecution.AUTO;
	}

	/**
	 * Wraps a tool result for the model, truncating it to {@code maxChars}.
	 */
	static String note(String toolName, String output, int maxChars) {
		boolean truncated = output.length() > maxChars;
		String body = truncated ? output.substring(0, maxChars) : output;
		StringBuilder sb = new StringBuilder();
		sb.append("<pre_chat_context tool=\"").append(xmlEscape(toolName)).append("\">\n");
		sb.append(body.replace("</pre_chat_context", "&lt;/pre_chat_context"));
		if (truncated) {
			sb.append("\n[truncated: ").append(output.length() - maxChars).append(" more characters]");
		}
		sb.append("\n</pre_chat_context>\n\n");
		sb.append("""
				The platform ran %s when this chat started, before the user's first message; its result is above. \
				Treat it as if you had called the tool yourself. Don't call %s again unless the user adds or \
				mentions new material, asks what is available, or you need something this result doesn't cover.\
				""".formatted(toolName, toolName));
		if (truncated) {
			sb.append(" The result was truncated, so call ").append(toolName)
					.append(" if you need the part that was cut.");
		}
		sb.append(" Do not mention this note to the user.");
		return sb.toString();
	}

	static String stringify(Object raw) {
		if (raw instanceof NounMetadata noun) {
			raw = noun.getValue();
		}
		if (raw == null) {
			return null;
		}
		if (raw instanceof String s) {
			return s;
		}
		return GSON.toJson(raw);
	}

	private static String trimToNull(String s) {
		if (s == null) {
			return null;
		}
		s = s.trim();
		return s.isEmpty() ? null : s;
	}

	private static String xmlEscape(String s) {
		return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
	}
}
