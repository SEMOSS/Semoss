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

import java.io.File;
import java.io.RandomAccessFile;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Stream;

import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONArray;
import org.json.JSONObject;

import prerna.auth.User;
import prerna.cluster.util.ClusterUtil;
import prerna.collaboration.CollaborationSkillShelf;
import prerna.ds.node.NodeTranslator;
import prerna.ds.node.NodeUtils;
import prerna.ds.py.PyTranslator;
import prerna.ds.py.PyUtils;
import prerna.om.Insight;
import prerna.reactor.agent.AgentRunContext;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.agent.mcp.MCPUtility.MCPExecution;
import prerna.reactor.agent.skill.Skill;
import prerna.reactor.agent.skill.SkillScanner;
import prerna.reactor.agent.skill.SkillScanner.DiscoveredSkill;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.tcp.client.SocketClient;
import prerna.util.CmdExecUtil;
import prerna.util.Constants;
import prerna.util.FileSystemUtil;
import prerna.util.FileSystemUtil.SavedAsset;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.pptx.SemossPptxInspector;
import prerna.util.sandbox.SandboxPaths;
import prerna.util.sandbox.SandboxSettings;
import prerna.util.unoserver.UnoserverOfficeConverter;

final class PlatformAgentToolHandlers {

	private static final Logger logger = LogManager.getLogger(PlatformAgentToolHandlers.class);

	private static final String TOOL_KIND = "semoss_platform_default";
	private static final int DEFAULT_READ_MAX_LINES = 2000;
	// MB of file ReadFile extracts as a document
	// when RDF_Map sets no DOCUMENT_READ_MAX_FILE_MB
	private static final int DEFAULT_DOCUMENT_READ_MAX_FILE_MB = 100;
	private static final List<String> DOCLING_READ_EXTENSIONS = List.of("pdf", "docx", "pptx", "xlsx");
	// Files ReadFile extracts when UnoServer is set up, after converting them to a
	// format docling reads
	private static final List<String> UNOSERVER_READ_EXTENSIONS = List.of("doc", "ppt", "xls", "rtf");
	private static final int MAX_GLOB_RESULTS = 500;
	private static final int DEFAULT_GREP_HEAD_LIMIT = 200;
	private static final int MAX_MULTI_EDITS = 200;
	private static final String TODOS_FILE = "todos.json";
	private static final int MAX_SKILL_MATCHES = 10;
	private static final Set<String> VALID_TODO_STATUSES = Set.of("pending", "in_progress", "completed");
	private static final Set<String> VALID_TODO_PRIORITIES = Set.of("high", "medium", "low");
	private static final int MAX_TODO_CONTENT_LEN = 2000;
	private static final int MAX_TODO_ID_LEN = 64;
	private static final int MAX_TODO_ITEMS = 200;
	private static final int DEFAULT_SKILL_MAX_BYTES = 8 * 1024;
	private static final int HARD_SKILL_MAX_BYTES = 200 * 1024;
	private static final int MAX_COMMAND_LENGTH = 4000;
	private static final int MAX_BASH_OUTPUT_LENGTH = 40_000;
	private static final String PROP_ENABLE_BASH = "AGENT_DEFAULT_TOOLS_ENABLE_BASH";
	private static final int MAX_PYTHON_CODE_LENGTH = 200_000;
	private static final int MAX_PYTHON_OUTPUT_LENGTH = 40_000;
	private static final int FILE_LOCK_STRIPES = 256;
	private static final ReentrantLock[] FILE_LOCKS = new ReentrantLock[FILE_LOCK_STRIPES];
	static {
		for (int i = 0; i < FILE_LOCK_STRIPES; i++) {
			FILE_LOCKS[i] = new ReentrantLock();
		}
	}
	private static final Pattern READFILE_LINE_PREFIX = Pattern.compile("(?m)^\\s*\\d+\\t");
	private static final Pattern INLINE_IMG_TAG_BASE64 = Pattern.compile(
			"<img\\b[^>]*\\bsrc\\s*=\\s*(['\"])data:image/([a-zA-Z0-9.+-]+);base64,([A-Za-z0-9+/=\\s]{128,})\\1[^>]*>",
			Pattern.CASE_INSENSITIVE);
	private static final Pattern INLINE_DATA_URI_BASE64 = Pattern.compile(
			"data:image/([a-zA-Z0-9.+-]+);base64,([A-Za-z0-9+/=]{128,})", Pattern.CASE_INSENSITIVE);
	private static final int MAX_NODE_CODE_LENGTH = 200_000;
	private static final int MAX_NODE_OUTPUT_LENGTH = 40_000;
	private static final int DEFAULT_NODE_TIMEOUT_SECONDS = 60;
	private static final int MAX_NODE_TIMEOUT_SECONDS = 600;
	private static final String PARAM_PATH = "path";
	private static final String PARAM_NEW_PATH = "new_path";
	/**
	 * Starts the path of one of the agent's own files, such as agent:/guide.pdf.
	 */
	static final String AGENT_FILES_PREFIX = "agent:";

	private static final Set<String> ALLOWED_COMMANDS = new HashSet<>(Arrays.asList("pwd", "ls", "dir", "find", "cat",
			"head", "tail", "wc", "stat", "grep", "rg", "sed", "awk", "cut", "sort", "uniq", "tr", "diff", "python",
			"python3", "mkdir", "touch", "cp", "mv", "curl", "wget", "zip", "unzip", "jq", "which"));

	private PlatformAgentToolHandlers() {
	}

	static String describeAllowedCommands() {
		return String.join(", ", ALLOWED_COMMANDS.stream().sorted().toList());
	}

	interface ToolHandler {
		String getName();

		JSONObject asToolDefinition();

		String execute(Map<String, Object> params, AgentRunContext ctx) throws Exception;
	}

	static Map<String, ToolHandler> handlersByName() {
		Map<String, ToolHandler> tools = new LinkedHashMap<>();
		add(tools,
				handler("InspectPptx",
						"""
								Render a PowerPoint through UnoServer and inspect its slides with a vision model using your review instructions. \
								Returns structured issues, exact slide coverage, source hash and image/report paths. \
								A pass requires status=complete and verdict=pass. Does not edit the source deck.\
								""",
						SemossPptxInspector.inputSchema(),
						(params, tc) -> SemossPptxInspector.inspect(Path.of(tc.root), params, tc.ctx.getInsight(),
								tc.ctx.getRoom().getId(), tc.ctx.getAgentConfig().getModelId()).toString()));
		add(tools,
				handler("ReadFile", """
						Reads a file from the working directory. Returns content with line numbers \
						and a continuation marker when more lines remain. PDF, DOCX, PPTX and XLSX files, \
						and DOC, PPT, XLS and RTF files when UnoServer is set up, are returned as extracted \
						Markdown text; other binary files are rejected.\
						""",
						objectSchema(
								props(prop(PARAM_PATH, stringProp("Path to read, relative to the working directory.")),
										prop("offset", integerProp("1-based first line to read. Defaults to 1.")),
										prop("limit", integerProp("Maximum lines to return. Defaults to 2000."))),
								List.of(PARAM_PATH)),
						PlatformAgentToolHandlers::readFile));
		add(tools,
				handler("WriteFile",
						"Writes text to a file under the working directory, creating parent directories as needed.",
						objectSchema(
								props(prop(PARAM_PATH, stringProp("Path to write, relative to the working directory.")),
										prop("content", stringProp("Complete file content.")),
										prop(ReactorKeysEnum.OVERRIDE.getKey(),
												booleanProp(FileSystemUtil.OVERRIDE_SAVE_DESCRIPTION))),
								List.of(PARAM_PATH, "content")),
						PlatformAgentToolHandlers::writeFile));
		add(tools, handler("EditFile",
				"Performs one exact string replacement in a file. Fails if the old string is not unique unless replace_all=true.",
				objectSchema(
						props(prop(PARAM_PATH, stringProp("Path to edit, relative to the working directory.")),
								prop("old_string", stringProp("Exact text to replace.")),
								prop("new_string", stringProp("Replacement text.")),
								prop("replace_all",
										booleanProp("Replace every occurrence instead of requiring uniqueness."))),
						List.of(PARAM_PATH, "old_string", "new_string")),
				PlatformAgentToolHandlers::editFile));
		add(tools,
				handler("MultiEdit",
						"Applies multiple exact string replacements to one file in a single all-or-nothing operation.",
						objectSchema(
								props(prop(PARAM_PATH, stringProp("Path to edit, relative to the working directory.")),
										prop("edits_json",
												stringProp(
														"""
																JSON array of edits: [{"old_string":"...","new_string":"...","replace_all":false}].\
																"""))),
								List.of(PARAM_PATH, "edits_json")),
						PlatformAgentToolHandlers::multiEdit));
		add(tools,
				handler("MoveFile", "Moves or renames a path under the working directory.",
						objectSchema(
								props(prop(PARAM_PATH, stringProp("Existing path, relative to the working directory.")),
										prop(PARAM_NEW_PATH,
												stringProp("New path, relative to the working directory."))),
								List.of(PARAM_PATH, PARAM_NEW_PATH)),
						PlatformAgentToolHandlers::moveFile));
		add(tools,
				handler("DeleteFile", "Deletes a file or directory under the working directory.", objectSchema(
						props(prop(PARAM_PATH, stringProp("Path to delete, relative to the working directory."))),
						List.of(PARAM_PATH)), PlatformAgentToolHandlers::deleteFile));
		add(tools,
				handler("GlobFiles", "Finds files matching a glob pattern under the working directory.",
						objectSchema(
								props(prop("pattern", stringProp("Glob pattern such as **/*.java or src/**/*.ts.")),
										prop("path", stringProp(
												"Optional directory to search, relative to the working directory."))),
								List.of("pattern")),
						PlatformAgentToolHandlers::globFiles));
		add(tools,
				handler("GrepFiles", "Searches file contents with a regular expression.", objectSchema(
						props(prop("pattern", stringProp("Regex pattern to search for.")),
								prop("path", stringProp("Optional path to search, relative to the working directory.")),
								prop("glob", stringProp("Optional file glob filter, such as *.java.")),
								prop("output_mode", stringProp(
										"files_with_matches, content, or count. Defaults to files_with_matches.")),
								prop("after_context", integerProp("Lines after each match.")),
								prop("before_context", integerProp("Lines before each match.")),
								prop("context", integerProp("Lines before and after each match.")),
								prop("case_insensitive", booleanProp("Case-insensitive matching.")),
								prop("head_limit", integerProp("Maximum result lines. Defaults to 200."))),
						List.of("pattern")), PlatformAgentToolHandlers::grepFiles));
		add(tools,
				handler("ListDirectory", "Lists directory contents under the working directory.", objectSchema(
						props(prop("path", stringProp("Optional directory path. Defaults to working directory."))),
						Collections.emptyList()), PlatformAgentToolHandlers::listDirectory));
		add(tools, handler("CopyAgentFile", """
				Copies one of the agent's own files (an agent:/ path) into the working directory, where it can be \
				changed and used by every other tool. The agent's own file stays as it is.\
				""", objectSchema(
				props(prop(PARAM_PATH, stringProp("The agent file to copy, such as agent:/templates/report.docx.")),
						prop(PARAM_NEW_PATH, stringProp("""
								Where to put the copy, relative to the working directory. Defaults to the \
								file's own name at the top of the working directory.\
								""")),
						prop(ReactorKeysEnum.OVERRIDE.getKey(), booleanProp(FileSystemUtil.OVERRIDE_KEEP_DESCRIPTION))),
				List.of(PARAM_PATH)), PlatformAgentToolHandlers::copyAgentFile));
		if (isBashEnabled()) {
			if (SandboxSettings.nonoEnabled() || SandboxSettings.openShellEnabled()) {
				add(tools, handler("BashCommand", """
						Executes a bash command in the sandboxed working directory. Pipes, chaining (&&, ||, ;), \
						redirects (>, <, 2>&1), and standard Unix tools are allowed inside the sandbox. \
						Keep output concise (e.g. pipe through head/tail when inspecting large files).\
						""",
						objectSchema(
								props(prop("command", stringProp("Bash command to execute inside the sandbox.")),
										prop("description", stringProp("Short reason for running the command."))),
								List.of("command")),
						PlatformAgentToolHandlers::bashCommand));
			} else {
				add(tools, handler("BashCommand", """
						Executes one command in the working directory. Allowed commands: %s. \
						One command per call: no pipes, chaining, redirects (including 2>&1), $(), or backticks. \
						Use working-directory-relative paths; no absolute paths, ~ paths, or .. . \
						%s\
						Capture output via the tool result, not shell redirects.\
						""".formatted(describeAllowedCommands(),
						NodeUtils.isNodeToolEnabled()
								? "node, npm, npx are not available here; use ExecuteNodeCode for JavaScript. "
								: "node, npm, and npx are not available here. "), objectSchema(props(prop("command", stringProp(
						"Single command to execute. Shell chains, pipes, redirects, and command substitution are blocked.")),
						prop("description", stringProp("Short reason for running the command."))), List.of("command")),
						PlatformAgentToolHandlers::bashCommand));
			}
		}
		if (isPythonToolEnabled()) {
			add(tools, handler("ExecutePythonCode", """
					Executes inline Python in the platform's managed Python runtime. Python state persists \
					across calls in this room during the current login session while the managed worker \
					remains alive; use files under ROOT for durable state. The bare ROOT and \
					USER_ROOT variables are available with the same semantics as PyReactor: ROOT is the \
					agent working directory and USER_ROOT is the authenticated user's asset-app root. \
					APP_ROOT is additionally available when the insight has a current app context. \
					For file I/O, import Path from pathlib and smss_get_runtime_var from smssutil, then use \
					Path(smss_get_runtime_var("ROOT")) / "<filename>". Python's current directory may differ \
					from ROOT; a relative Python filename is not proof of a room file. Verify outputs through \
					working-directory file tools before claiming success. The value of the \
					last expression is returned.\
					""",
					objectSchema(props(prop("code", stringProp("Inline Python source to execute."))), List.of("code")),
					PlatformAgentToolHandlers::executePythonCode));
		}
		if (NodeUtils.isNodeToolEnabled()) {
			add(tools, handler("ExecuteNodeCode", """
					Executes JavaScript in the platform's isolated Node.js environment. State persists across \
					calls in this room during the current login session while the managed worker remains \
					alive. Put every require/const/let/class/function declaration \
					inside a single (async () => { ... })(); top-level declarations collide with earlier calls. \
					Use globalThis for durable state. Await all asynchronous work and return the result \
					from inside the function; console output is captured too. ROOT is the working directory; \
					APP_ROOT is the project's assets directory and USER_ROOT is the user's assets directory \
					when available. Relative paths resolve to the working directory. Use path.join(ROOT, \
					"<exact filename>") for output files. Bare require() resolves against curated packages: \
					%s. There is no npm install.\
					""".formatted(NodeUtils.describeCuratedPackages()), objectSchema(
					props(prop("code", stringProp("JavaScript source to execute.")),
							prop("timeout_seconds", integerProp(
									"Maximum execution seconds before the run is killed. Defaults to 60, max 600."))),
					List.of("code")), PlatformAgentToolHandlers::executeNodeCode));
		}
		add(tools, handler("TodoWrite", "Replaces the current todo list with a validated full-state JSON array.",
				objectSchema(props(prop("items_json", stringProp("""
						JSON array of todo items: [{"id":"...","content":"...",\
						"status":"pending|in_progress|completed","priority":"high|medium|low"}].\
						"""))), List.of("items_json")), PlatformAgentToolHandlers::todoWrite));
		add(tools, handler("TodoRead", "Reads the current todo list from todos.json in the working directory.",
				objectSchema(new LinkedHashMap<>(), Collections.emptyList()), PlatformAgentToolHandlers::todoRead));
		add(tools, handler("ListSkill", """
				Rescans the working directory for skills and returns each name, path, and description. \
				The available_skills block in the system prompt already lists the same set unless it \
				says there are more, so use this only to find those, with query, or to pick up a \
				skill created or attached partway through the run.\
				""", objectSchema(props(prop("query", stringProp("""
						Words for the kind of work, such as "vendor comparison"; lists only the skills that \
						match, best first. Lists all when omitted.\
						"""))), Collections.emptyList()),
				PlatformAgentToolHandlers::listSkill));
		add(tools,
				handler("LoadSkill", """
						Loads a named skill's instructions so you can follow them. Call this before starting work \
						the skill covers, rather than working from memory -- a skill exists because that \
						task is unreliable to get right by guessing. Returns up to max_bytes and reports \
						what remains; call again with offset to read the rest. A skill's other files are \
						listed at the end of its body and load the same way, by folder-relative path.\
						""",
						objectSchema(
								props(prop("skill_name", stringProp("""
										Skill folder name, such as "app-bootstrap", to load that skill's \
										instructions. To load one of its other files instead, append that \
										file's path as the skill's own docs write it, such as \
										"app-bootstrap/references/react-app.md".\
										""")), prop("offset", integerProp("Byte offset to start at. Defaults to 0.")),
										prop("max_bytes", integerProp("Maximum bytes to return. Defaults to 8192."))),
								List.of("skill_name")),
						PlatformAgentToolHandlers::loadSkill));
		return Collections.unmodifiableMap(tools);
	}

	private static void add(Map<String, ToolHandler> tools, ToolHandler handler) {
		tools.put(handler.getName(), handler);
	}

	private static ToolHandler handler(String name, String description, JSONObject inputSchema, ToolExecutor executor) {
		return new ToolHandler() {
			@Override
			public String getName() {
				return name;
			}

			@Override
			public JSONObject asToolDefinition() {
				JSONObject tool = new JSONObject();
				tool.put("name", name);
				tool.put("title", MCPUtility.formatToTitleCase(name));
				tool.put("description", description);
				tool.put("inputSchema", inputSchema);
				JSONObject meta = new JSONObject();
				meta.put("SMSS_TOOL_KIND", TOOL_KIND);
				meta.put(MCPUtility.SMSS_MCP_EXECUTION, MCPExecution.AUTO.getValue());
				tool.put("_meta", meta);
				return tool;
			}

			@Override
			public String execute(Map<String, Object> params, AgentRunContext ctx) throws Exception {
				return executor.execute(params != null ? params : Collections.emptyMap(), toolContext(ctx));
			}
		};
	}

	private static ToolContext toolContext(AgentRunContext ctx) {
		if (ctx == null) {
			throw new IllegalArgumentException("Agent run context is required");
		}
		String workingDir = ctx.getAgentConfig() != null ? ctx.getAgentConfig().getWorkingDir() : null;
		if ((workingDir == null || workingDir.trim().isEmpty()) && ctx.getInsight() != null) {
			workingDir = ctx.getInsight().getInsightFolder();
		}
		if (workingDir == null || workingDir.trim().isEmpty()) {
			throw new IllegalArgumentException("Agent working directory is not set");
		}
		String agentFilesDir = ctx.getAgentConfig() != null ? ctx.getAgentConfig().getAgentFilesDir() : null;
		return new ToolContext(ctx, normalizePath(workingDir),
				agentFilesDir == null ? null : normalizePath(agentFilesDir));
	}

	private static String readFile(Map<String, Object> params, ToolContext tc) throws Exception {
		String filePath = stringParam(params, PARAM_PATH);
		if (filePath == null || filePath.trim().isEmpty()) {
			return "Error: path is required";
		}
		int offset = parseIntOr(params.get("offset"), 1);
		int limit = parseIntOr(params.get("limit"), DEFAULT_READ_MAX_LINES);
		if (offset < 1) {
			offset = 1;
		}
		if (limit < 1) {
			limit = DEFAULT_READ_MAX_LINES;
		}
		File file = tc.resolveReadable(filePath);
		if (!file.exists()) {
			return "Error: file not found: " + filePath;
		}
		if (!file.isFile()) {
			return "Error: not a file: " + filePath;
		}
		String content;
		String extension = FilenameUtils.getExtension(file.getName()).toLowerCase(Locale.ROOT);
		List<String> documentExtensions = documentReadExtensions();
		if (documentExtensions.contains(extension)) {
			// office/pdf files are zips or binary; read them as markdown via docling,
			// after UnoServer converts doc, ppt, xls and rtf files
			try {
				content = UNOSERVER_READ_EXTENSIONS.contains(extension)
						? extractConvertedDocumentMarkdown(file, extension, tc)
						: extractDocumentMarkdown(file, tc);
			} catch (Exception e) {
				logger.warn("ReadFile document extraction failed for " + filePath, e);
				return "Error: could not extract text from " + filePath + ": " + lastLine(e.getMessage());
			}
		} else {
			byte[] bytes = withFileLock(file, () -> Files.readAllBytes(file.toPath()));
			content = decodeTextOrNull(bytes);
			if (content == null) {
				return "Error: " + filePath + " is a binary file (" + bytes.length
						+ " bytes); ReadFile only returns text. Supported documents: "
						+ String.join(", ", documentExtensions) + ".";
			}
		}
		List<String> lines = content.lines().toList();
		int start = offset - 1;
		if (start >= lines.size()) {
			return "";
		}
		int end = Math.min(start + limit, lines.size());
		StringBuilder sb = new StringBuilder();
		for (int i = start; i < end; i++) {
			sb.append(String.format("%6d\t%s%n", i + 1, lines.get(i)));
		}
		if (end < lines.size()) {
			sb.append(String.format("%n[--- file continues: showing lines %d-%d of %d; continue with offset=%d. ---]%n",
					start + 1, end, lines.size(), end + 1));
		}
		return sb.toString();
	}

	// strict utf-8 decode; null for binary (nul bytes or invalid utf-8)
	private static String decodeTextOrNull(byte[] bytes) {
		for (int i = 0, n = Math.min(bytes.length, 8192); i < n; i++) {
			if (bytes[i] == 0) {
				return null;
			}
		}
		try {
			return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
					.onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
		} catch (CharacterCodingException e) {
			return null;
		}
	}

	// converts a doc, ppt, xls or rtf file through UnoServer,
	// then reads the converted copy as markdown; the copy sits
	// in the working directory, where python can reach it
	private static String extractConvertedDocumentMarkdown(File file, String sourceFormat, ToolContext tc)
			throws Exception {
		if (file.length() > documentReadMaxFileBytes()) {
			throw new IllegalArgumentException("The file exceeds the document size limit.");
		}
		byte[] converted = UnoserverOfficeConverter.convert(Files.readAllBytes(file.toPath()), sourceFormat);
		Path copy = Path.of(tc.root,
				".converted-file-" + UUID.randomUUID() + "." + UnoserverOfficeConverter.getTargetFormat(sourceFormat));
		try {
			Files.write(copy, converted);
			return extractDocumentMarkdown(copy.toFile(), tc);
		} finally {
			Files.deleteIfExists(copy);
		}
	}

	// runs smssutil.get_document_markdown in the room's python process
	private static String extractDocumentMarkdown(File file, ToolContext tc) throws Exception {
		if (!isPythonToolEnabled()) {
			throw new IllegalStateException("Document extraction requires Python, which is disabled on this instance.");
		}
		if (tc.ctx.getInsight() == null || tc.ctx.getInsight().getUser() == null) {
			throw new IllegalStateException("no user is associated with this agent run");
		}
		if (tc.isAgentFile(file)) {
			// python can be confined to a chroot that holds the room but not the agent's
			// project, so it reads a short-lived copy in the working directory
			Path copy = Path.of(tc.root, ".agent-file-" + UUID.randomUUID() + "."
					+ FilenameUtils.getExtension(file.getName()).toLowerCase(Locale.ROOT));
			try {
				Files.copy(file.toPath(), copy);
				return extractDocumentMarkdown(copy.toFile(), tc);
			} finally {
				Files.deleteIfExists(copy);
			}
		}
		// a sandboxed worker cannot open the host path, so it gets the deposited one
		String workerPath = SandboxPaths.toWorkerPath(tc.ctx.getInsight().getUser(), file.getAbsolutePath(), true);
		// pass the path as base64 so no quoting/escaping can break the script
		String encodedPath = Base64.getEncoder().encodeToString(workerPath.getBytes(StandardCharsets.UTF_8));
		String script = "from smssutil import get_document_markdown as _smss_doc_md\n" + "import base64 as _smss_b64\n"
				+ "print(_smss_doc_md(_smss_b64.b64decode('" + encodedPath + "').decode('utf-8'), max_file_bytes="
				+ documentReadMaxFileBytes() + "), end='')";
		Insight executionInsight = tc.ctx.getInsight();
		User user = executionInsight.getUser();
		Object output = AgentCodeExecutionContext.executeForRoom(tc.ctx.getRoom(), executionInsight, tc.root,
				roomInsight -> {
					SocketClient sc = user.getPythonSocketClient(true);
					PyTranslator translator = new PyTranslator(sc, roomInsight);
					try {
						return translator.runScript(script);
					} catch (RuntimeException e) {
						interruptRoomExecutionIfCancelled(sc, roomInsight, tc.ctx);
						throw e;
					}
				});
		return output == null ? "" : output.toString();
	}

	/**
	 * Bytes of file ReadFile extracts as a document: RDF_Map's
	 * DOCUMENT_READ_MAX_FILE_MB, or 100 MB.
	 */
	static long documentReadMaxFileBytes() {
		String value = getTrimmedProperty(Constants.DOCUMENT_READ_MAX_FILE_MB);
		long mb = DEFAULT_DOCUMENT_READ_MAX_FILE_MB;
		if (value != null) {
			try {
				mb = Math.max(1, Long.parseLong(value));
			} catch (NumberFormatException e) {
				logger.warn("{} is not a whole number of MB; using {}", Constants.DOCUMENT_READ_MAX_FILE_MB,
						DEFAULT_DOCUMENT_READ_MAX_FILE_MB);
			}
		}
		return mb * 1024L * 1024L;
	}

	/**
	 * File extensions ReadFile extracts as documents: the ones docling reads, and
	 * when UnoServer is set up, the ones converted for docling first.
	 */
	private static List<String> documentReadExtensions() {
		if (!UnoserverOfficeConverter.isSetUp()) {
			return DOCLING_READ_EXTENSIONS;
		}
		List<String> extensions = new ArrayList<>(DOCLING_READ_EXTENSIONS);
		extensions.addAll(UNOSERVER_READ_EXTENSIONS);
		return extensions;
	}

	private static String lastLine(String message) {
		if (message == null || message.isBlank()) {
			return "extraction failed";
		}
		String[] lines = message.strip().split("\\R");
		return lines[lines.length - 1].strip();
	}

	private static String writeFile(Map<String, Object> params, ToolContext tc) throws Exception {
		String filePath = stringParam(params, PARAM_PATH);
		String content = stringParam(params, "content");
		if (filePath == null || filePath.trim().isEmpty()) {
			return "Error: path is required";
		}
		Object overrideParam = params.get(ReactorKeysEnum.OVERRIDE.getKey());
		boolean override = overrideParam == null || parseBoolean(overrideParam);
		File file = tc.resolve(filePath);
		tc.requireWritable(file);
		SavedAsset saved = withFileLock(file, () -> saveTextFile(file, content, override, tc));
		if (saved.renamed()) {
			return "Wrote file: " + saved.savedPath() + " (" + saved.requestedPath() + " already exists)";
		}
		return "Wrote file: " + saved.savedPath();
	}

	private static String editFile(Map<String, Object> params, ToolContext tc) throws Exception {
		String filePath = stringParam(params, PARAM_PATH);
		if (filePath == null || filePath.trim().isEmpty()) {
			return "Error: path is required";
		}
		String oldString = stringParam(params, "old_string");
		String rawNewString = stringParam(params, "new_string");
		boolean replaceAll = parseBoolean(params.get("replace_all"));
		if (oldString == null || oldString.isEmpty()) {
			return "Error: old_string must not be empty";
		}
		final String newString = rawNewString == null ? "" : rawNewString;
		if (oldString.equals(newString)) {
			return "Error: old_string and new_string are identical";
		}
		File file = tc.resolve(filePath);
		tc.requireWritable(file);
		return withFileLock(file, () -> {
			if (!file.exists() || !file.isFile()) {
				return "Error: file not found: " + filePath;
			}
			String content = new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_8);
			EditOutcome outcome = applyExactEdit(content, oldString, newString, replaceAll,
					"old_string", " in file: " + filePath, " in " + filePath);
			if (outcome.error() != null) {
				return outcome.error();
			}
			saveTextFile(file, outcome.updated(), true, tc);
			return "Replaced " + outcome.occurrences() + " occurrence(s) in: " + tc.toRelative(file.getAbsolutePath());
		});
	}

	private static String multiEdit(Map<String, Object> params, ToolContext tc) throws Exception {
		String filePath = stringParam(params, PARAM_PATH);
		if (filePath == null || filePath.trim().isEmpty()) {
			return "Error: path is required";
		}
		String editsJson = stringParam(params, "edits_json");
		if (editsJson == null || editsJson.trim().isEmpty()) {
			return "Error: edits_json is required";
		}
		JSONArray edits;
		try {
			edits = new JSONArray(editsJson.trim());
		} catch (Exception e) {
			return "Error: edits_json must be a valid JSON array - " + e.getMessage();
		}
		if (edits.length() == 0) {
			return "Error: edits_json must contain at least one edit";
		}
		if (edits.length() > MAX_MULTI_EDITS) {
			return "Error: too many edits (" + edits.length() + " > " + MAX_MULTI_EDITS + ")";
		}
		File file = tc.resolve(filePath);
		tc.requireWritable(file);
		return withFileLock(file, () -> {
			if (!file.exists() || !file.isFile()) {
				return "Error: file not found: " + filePath;
			}
			String working = new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_8);
			int totalReplacements = 0;
			for (int i = 0; i < edits.length(); i++) {
				JSONObject edit;
				try {
					edit = edits.getJSONObject(i);
				} catch (Exception e) {
					return "Error: edits[" + i + "] is not an object";
				}
				String oldString = optString(edit, "old_string");
				String newString = optString(edit, "new_string");
				boolean replaceAll = edit.optBoolean("replace_all", false);
				if (oldString == null || oldString.isEmpty()) {
					return "Error: edits[" + i + "].old_string is required and must not be empty";
				}
				if (newString == null) {
					newString = "";
				}
				if (oldString.equals(newString)) {
					return "Error: edits[" + i + "].old_string and new_string are identical";
				}
				String notFoundSuffix = i > 0
						? " (note: edits apply in order; an earlier edit may have changed this text)"
						: "";
				EditOutcome outcome = applyExactEdit(working, oldString, newString, replaceAll,
						"edits[" + i + "].old_string", notFoundSuffix, "");
				if (outcome.error() != null) {
					return outcome.error();
				}
				working = outcome.updated();
				totalReplacements += outcome.occurrences();
			}
			saveTextFile(file, working, true, tc);
			return "Applied " + edits.length() + " edit(s) (" + totalReplacements + " replacement(s)) to: "
					+ tc.toRelative(file.getAbsolutePath());
		});
	}

	record EditOutcome(String updated, int occurrences, String error) {
	}

	/**
	 * Applies one exact string replacement to {@code content}. When the exact
	 * {@code oldString} is not found in a CRLF ({@code \r\n}) file and
	 * {@code oldString} uses LF ({@code \n})—matching {@code ReadFile}'s line-based
	 * display—falls back to CRLF matching while preserving CRLF line endings in the
	 * replacement text.
	 */
	static EditOutcome applyExactEdit(String content, String oldString, String newString, boolean replaceAll,
			String label, String notFoundSuffix, String duplicateLocation) {
		String matchTarget = oldString;
		String replacement = newString;
		int occurrences = countOccurrences(content, matchTarget);
		if (occurrences == 0 && content.contains("\r\n") && oldString.contains("\n") && !oldString.contains("\r")) {
			String crlfOld = oldString.replace("\n", "\r\n");
			int crlfOccurrences = countOccurrences(content, crlfOld);
			if (crlfOccurrences > 0) {
				matchTarget = crlfOld;
				replacement = newString.replace("\r\n", "\n").replace("\n", "\r\n");
				occurrences = crlfOccurrences;
			}
		}
		if (occurrences == 0) {
			String hint = READFILE_LINE_PREFIX.matcher(oldString).find()
					? " (hint: ReadFile prepends line numbers like '   42\\t'; omit the line-number prefix from old_string)"
					: "";
			return new EditOutcome(null, 0, "Error: " + label + " not found" + notFoundSuffix + hint);
		}
		if (!replaceAll && occurrences > 1) {
			return new EditOutcome(null, 0,
					"Error: " + label + " appears " + occurrences + " times" + duplicateLocation
							+ ". Provide more surrounding context to make it unique, or use replace_all=true.");
		}
		String updated = replaceAll ? content.replace(matchTarget, replacement)
				: content.replaceFirst(Pattern.quote(matchTarget), Matcher.quoteReplacement(replacement));
		return new EditOutcome(updated, occurrences, null);
	}

	@FunctionalInterface
	private interface ThrowingSupplier<T> {
		T get() throws Exception;
	}

	private static int lockStripe(File file) {
		String key = file.toPath().toAbsolutePath().normalize().toString();
		return Math.floorMod(key.hashCode(), FILE_LOCK_STRIPES);
	}

	static <T> T withFileLock(File file, ThrowingSupplier<T> action) throws Exception {
		ReentrantLock lock = FILE_LOCKS[lockStripe(file)];
		lock.lock();
		try {
			return action.get();
		} finally {
			lock.unlock();
		}
	}

	private static <T> T withFileLocks(File first, File second, ThrowingSupplier<T> action) throws Exception {
		int s1 = lockStripe(first);
		int s2 = lockStripe(second);
		if (s1 == s2) {
			return withFileLock(first, action);
		}
		int low = Math.min(s1, s2);
		int high = Math.max(s1, s2);
		FILE_LOCKS[low].lock();
		try {
			FILE_LOCKS[high].lock();
			try {
				return action.get();
			} finally {
				FILE_LOCKS[high].unlock();
			}
		} finally {
			FILE_LOCKS[low].unlock();
		}
	}

	private static String moveFile(Map<String, Object> params, ToolContext tc) throws Exception {
		String filePath = stringParam(params, PARAM_PATH);
		String newValue = stringParam(params, PARAM_NEW_PATH);
		if (filePath == null || filePath.trim().isEmpty()) {
			return "Error: path is required";
		}
		if (newValue == null || newValue.trim().isEmpty()) {
			return "Error: new_path is required";
		}
		File source = tc.resolve(filePath);
		File target = tc.resolve(newValue);
		tc.requireWritable(source);
		tc.requireWritable(target);
		return withFileLocks(source, target, () -> {
			if (!source.exists()) {
				return "Error: file not found: " + filePath;
			}
			File parent = target.getParentFile();
			if (parent != null && !parent.exists()) {
				parent.mkdirs();
			}
			Files.move(source.toPath(), target.toPath(), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
			pushRoom(tc);
			return "Moved " + tc.toRelative(source.getAbsolutePath()) + " to "
					+ tc.toRelative(target.getAbsolutePath());
		});
	}

	private static String deleteFile(Map<String, Object> params, ToolContext tc) throws Exception {
		String filePath = stringParam(params, PARAM_PATH);
		if (filePath == null || filePath.trim().isEmpty()) {
			return "Error: path is required";
		}
		File target = tc.resolve(filePath);
		tc.requireWritable(target);
		return withFileLock(target, () -> {
			if (!target.exists()) {
				return "Error: path not found: " + filePath;
			}
			deleteTree(target.toPath());
			pushRoom(tc);
			return "Deleted: " + filePath;
		});
	}

	private static String globFiles(Map<String, Object> params, ToolContext tc) throws Exception {
		String pattern = stringParam(params, "pattern");
		String basePath = stringParam(params, "path");
		File baseDir = tc.resolveReadable(basePath);
		if (!baseDir.exists() || !baseDir.isDirectory()) {
			return "Error: directory not found: " + (basePath != null ? basePath : ".");
		}
		PathMatcher matcher = globMatcher(pattern);
		List<Path> matches = new ArrayList<>();
		try (Stream<Path> paths = Files.walk(baseDir.toPath())) {
			// a link can point outside the folder being searched
			paths.filter(p -> !Files.isDirectory(p) && !Files.isSymbolicLink(p)).filter(p -> {
				Path rel = baseDir.toPath().relativize(p);
				return matcher.matches(rel) || matcher.matches(p.getFileName());
			}).limit(MAX_GLOB_RESULTS).forEach(matches::add);
		}
		if (matches.isEmpty()) {
			return "No files matched pattern: " + pattern;
		}
		matches.sort(Comparator.comparingLong(p -> {
			try {
				return -Files.getLastModifiedTime(p).toMillis();
			} catch (Exception e) {
				return 0L;
			}
		}));
		List<String> results = new ArrayList<>();
		for (Path p : matches) {
			results.add(tc.toRelative(p.toAbsolutePath().toString()));
		}
		return String.join("\n", results);
	}

	/**
	 * A matcher for a glob in which a double-star directory also stands for no
	 * directory at all, as most glob dialects have it. Java's own needs at least
	 * one, so a pattern that starts with one would skip every file at the top of
	 * the folder searched.
	 */
	private static PathMatcher globMatcher(String pattern) {
		PathMatcher exact = FileSystems.getDefault().getPathMatcher("glob:" + pattern);
		if (!pattern.contains("**/")) {
			return exact;
		}
		PathMatcher flat = FileSystems.getDefault().getPathMatcher("glob:" + pattern.replace("**/", ""));
		return path -> exact.matches(path) || flat.matches(path);
	}

	private static String grepFiles(Map<String, Object> params, ToolContext tc) throws Exception {
		String patternStr = stringParam(params, "pattern");
		String basePath = stringParam(params, "path");
		String glob = stringParam(params, "glob");
		String outputMode = stringParam(params, "output_mode");
		if (outputMode == null || outputMode.trim().isEmpty()) {
			outputMode = "files_with_matches";
		}
		int after = parseIntOr(params.get("after_context"), 0);
		int before = parseIntOr(params.get("before_context"), 0);
		int context = parseIntOr(params.get("context"), 0);
		if (context > 0) {
			after = context;
			before = context;
		}
		int headLimit = parseIntOr(params.get("head_limit"), DEFAULT_GREP_HEAD_LIMIT);
		if (headLimit <= 0) {
			headLimit = DEFAULT_GREP_HEAD_LIMIT;
		}
		int flags = parseBoolean(params.get("case_insensitive")) ? Pattern.CASE_INSENSITIVE : 0;
		Pattern regex;
		try {
			regex = Pattern.compile(patternStr, flags);
		} catch (PatternSyntaxException e) {
			return "Error: invalid regex pattern: " + e.getMessage();
		}
		File baseDir = tc.resolveReadable(basePath);
		if (!baseDir.exists()) {
			return "Error: path not found: " + (basePath != null ? basePath : ".");
		}
		PathMatcher fileMatcher = (glob != null && !glob.trim().isEmpty()) ? globMatcher(glob.trim()) : null;
		boolean isFilesMode = "files_with_matches".equals(outputMode);
		boolean isCountMode = "count".equals(outputMode);
		List<String> results = new ArrayList<>();
		List<Path> paths = new ArrayList<>();
		try (Stream<Path> walk = Files.walk(baseDir.toPath())) {
			// a link can point outside the folder being
			// searched, and its target would be read
			walk.filter(p -> !Files.isDirectory(p) && !Files.isSymbolicLink(p)).filter(p -> fileMatcher == null
					|| fileMatcher.matches(p.getFileName()) || fileMatcher.matches(baseDir.toPath().relativize(p)))
					.sorted().forEach(paths::add);
		}
		for (Path p : paths) {
			if (results.size() >= headLimit) {
				break;
			}
			try {
				String content = new String(Files.readAllBytes(p), StandardCharsets.UTF_8);
				String[] lines = content.split("\n", -1);
				String relPath = tc.toRelative(p.toAbsolutePath().toString());
				if (isFilesMode) {
					for (String line : lines) {
						if (regex.matcher(line).find()) {
							results.add(relPath);
							break;
						}
					}
				} else if (isCountMode) {
					long count = 0;
					for (String line : lines) {
						if (regex.matcher(line).find()) {
							count++;
						}
					}
					if (count > 0) {
						results.add(relPath + ":" + count);
					}
				} else {
					addContentMatches(results, regex, lines, relPath, before, after, headLimit);
				}
			} catch (Exception ignored) {
				// skip unreadable files
			}
		}
		return results.isEmpty() ? "No matches found for: " + patternStr : String.join("\n", results);
	}

	private static String listDirectory(Map<String, Object> params, ToolContext tc) {
		String path = stringParam(params, "path");
		File dir = tc.resolveReadable(path);
		if (!dir.exists()) {
			return "Error: directory not found: " + (path != null ? path : ".");
		}
		if (!dir.isDirectory()) {
			return "Error: not a directory: " + path;
		}
		File[] files = dir.listFiles();
		if (files == null || files.length == 0) {
			return "(empty directory)";
		}
		Arrays.sort(files, (a, b) -> {
			if (a.isDirectory() != b.isDirectory()) {
				return a.isDirectory() ? -1 : 1;
			}
			return a.getName().compareToIgnoreCase(b.getName());
		});
		SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm");
		StringBuilder sb = new StringBuilder();
		for (File f : files) {
			String type = f.isDirectory() ? "DIR " : "FILE";
			String size = f.isDirectory() ? "         " : String.format("%9d", f.length());
			sb.append(String.format("%s  %s  %s  %s%n", type, sdf.format(new java.util.Date(f.lastModified())), size,
					f.getName()));
		}
		return sb.toString().trim();
	}

	private static String copyAgentFile(Map<String, Object> params, ToolContext tc) throws Exception {
		String filePath = stringParam(params, PARAM_PATH);
		if (filePath == null || filePath.trim().isEmpty()) {
			return "Error: path is required";
		}
		if (tc.agentRoot == null) {
			return "Error: this agent has no files of its own";
		}
		File source = ToolContext.asStored(filePath, tc::resolveAgentFile);
		String newPath = stringParam(params, PARAM_NEW_PATH);
		File target = tc.resolve(newPath == null || newPath.trim().isEmpty() ? source.getName() : newPath);
		tc.requireWritable(target);
		String requested = tc.toRelative(target.getAbsolutePath());
		// the copy is a new file in the working
		// directory, so the rules for writing one apply
		FileSystemUtil.validateAssetFiles(Collections.singletonList(requested),
				Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.STRICT_SCRIPT_SOURCE)));
		File written = withFileLock(target, () -> {
			File copiedFile = FileSystemUtil.copyResolvedFile(source.getAbsolutePath(), target.getAbsolutePath(),
					parseBoolean(params.get(ReactorKeysEnum.OVERRIDE.getKey())));
			pushRoom(tc);
			return copiedFile;
		});
		String saved = tc.toRelative(written.getAbsolutePath());
		String copied = "Copied " + tc.toRelative(source.getAbsolutePath()) + " to " + saved;
		return saved.equals(requested) ? copied : copied + " (" + requested + " already exists)";
	}

	private static String bashCommand(Map<String, Object> params, ToolContext tc) {
		if (!isBashEnabled()) {
			return "Error: BashCommand is disabled. Enable CHROOT_ENABLE or " + PROP_ENABLE_BASH + " to use it.";
		}
		String command = stringParam(params, "command");
		String description = stringParam(params, "description");
		if (command == null || command.trim().isEmpty()) {
			return "Error: command is required";
		}
		command = command.trim();
		if (command.length() > MAX_COMMAND_LENGTH) {
			return "Error: command exceeds maximum length of " + MAX_COMMAND_LENGTH;
		}
		boolean sandboxedBash = (SandboxSettings.nonoEnabled() || SandboxSettings.openShellEnabled())
				&& tc.ctx.getInsight() != null && tc.ctx.getInsight().getUser() != null
				&& tc.ctx.getInsight().getUser().getUserSymlinkHelper() != null;
		if (!sandboxedBash) {
			String validationError = validateCommand(command);
			if (validationError != null) {
				return "Error: " + validationError;
			}
		}
		if (description != null && !description.trim().isEmpty()) {
			logger.info("[BashCommand] [{}] executing: {}", description, command);
		} else {
			logger.info("[BashCommand] executing: {}", command);
		}
		CmdExecUtil cmdUtil = tc.ctx.getInsight().getCmdUtil();
		if (cmdUtil == null) {
			cmdUtil = new CmdExecUtil(tc.ctx.getInsight().getUser(), tc.ctx.getInsight().getInsightId(), tc.root);
		}
		if (!isWithinRoot(normalizePath(cmdUtil.getWorkingDir()), tc.root)) {
			cmdUtil.setWorkingDir(tc.root);
		}
		String[] commandResult = cmdUtil.executeCommandWithStatus(command);
		String output = commandResult[1];
		if (!Boolean.parseBoolean(commandResult[0])) {
			output = "Error: " + (output == null || output.isBlank() ? "Command failed" : output);
		}
		String updatedDir = normalizePath(cmdUtil.getWorkingDir());
		if (!isWithinRoot(updatedDir, tc.root)) {
			cmdUtil.setWorkingDir(tc.root);
			throw new IllegalArgumentException("Command attempted to navigate outside the working directory sandbox.");
		}
		if (output == null) {
			return "";
		}
		if (output.length() > MAX_BASH_OUTPUT_LENGTH) {
			String marker = "\n[output truncated at " + MAX_BASH_OUTPUT_LENGTH + " characters]";
			return output.substring(0, MAX_BASH_OUTPUT_LENGTH - marker.length()) + marker;
		}
		return output;
	}

	private static String executePythonCode(Map<String, Object> params, ToolContext tc) {
		if (!isPythonToolEnabled()) {
			return "Error: ExecutePythonCode is disabled on this instance.";
		}
		String code = stringParam(params, "code");
		if (code == null || code.trim().isEmpty()) {
			return "Error: code is required";
		}
		if (code.length() > MAX_PYTHON_CODE_LENGTH) {
			return "Error: code exceeds maximum length of " + MAX_PYTHON_CODE_LENGTH;
		}
		if (tc.ctx.getInsight() == null || tc.ctx.getInsight().getUser() == null) {
			return "Error: no user is associated with this agent run";
		}

		try {
			Insight executionInsight = tc.ctx.getInsight();
			User user = executionInsight.getUser();
			Object output = AgentCodeExecutionContext.executeForRoom(tc.ctx.getRoom(), executionInsight, tc.root,
					roomInsight -> {
						SocketClient sc = user.getPythonSocketClient(true);
						PyTranslator translator = new PyTranslator(sc, roomInsight);
						try {
							return translator.runScript(code);
						} catch (RuntimeException e) {
							interruptRoomExecutionIfCancelled(sc, roomInsight, tc.ctx);
							throw e;
						}
					});
			return formatPythonOutput(output);
		} catch (Exception e) {
			logger.warn("ExecutePythonCode failed", e);
			String message = e.getMessage() != null ? e.getMessage() : e.toString();
			return "Error: " + message;
		}
	}

	static String formatPythonOutput(Object output) {
		String formatted;
		if (output == null || "\"\"".equals(output)) {
			formatted = "(no output)";
		} else if (output instanceof String) {
			formatted = (String) output;
		} else {
			try {
				formatted = JSONObject.valueToString(output);
			} catch (Exception e) {
				formatted = output.toString();
			}
		}
		formatted = stripInlineBase64Images(formatted);
		if (formatted.length() > MAX_PYTHON_OUTPUT_LENGTH) {
			String marker = "\n[output truncated at " + MAX_PYTHON_OUTPUT_LENGTH + " characters]";
			return formatted.substring(0, MAX_PYTHON_OUTPUT_LENGTH - marker.length()) + marker;
		}
		return formatted;
	}

	/**
	 * Replaces oversized inline base64 image blobs (such as matplotlib HTML
	 * {@code <img src='data:image/png;base64,...'>} outputs) with compact
	 * placeholders so chart-rendering Python calls do not flood conversation
	 * context or crowd out stdout/stderr diagnostics.
	 */
	static String stripInlineBase64Images(String text) {
		if (text == null || !text.contains("data:image/")) {
			return text;
		}
		String stripped = replaceBase64Pattern(text, INLINE_IMG_TAG_BASE64, 2, 3);
		if (stripped.contains("data:image/")) {
			stripped = replaceBase64Pattern(stripped, INLINE_DATA_URI_BASE64, 1, 2);
		}
		return stripped;
	}

	private static String replaceBase64Pattern(String text, Pattern pattern, int subtypeGroup, int payloadGroup) {
		Matcher m = pattern.matcher(text);
		StringBuffer sb = new StringBuffer();
		while (m.find()) {
			String subtype = m.group(subtypeGroup);
			int payloadChars = m.group(payloadGroup).length();
			long approxKb = Math.max(1L, Math.round((payloadChars * 3.0 / 4.0) / 1024.0));
			String placeholder = "[inline image/" + subtype + " omitted: ~" + approxKb + " KB base64]";
			m.appendReplacement(sb, Matcher.quoteReplacement(placeholder));
		}
		m.appendTail(sb);
		return sb.toString();
	}

	private static String executeNodeCode(Map<String, Object> params, ToolContext tc) {
		if (!NodeUtils.isNodeToolEnabled()) {
			return "Error: ExecuteNodeCode is disabled on this instance.";
		}
		String code = stringParam(params, "code");
		if (code == null || code.trim().isEmpty()) {
			return "Error: code is required";
		}
		if (code.length() > MAX_NODE_CODE_LENGTH) {
			return "Error: code exceeds maximum length of " + MAX_NODE_CODE_LENGTH;
		}
		int timeoutSeconds = parseIntOr(params.get("timeout_seconds"), DEFAULT_NODE_TIMEOUT_SECONDS);
		if (timeoutSeconds < 1) {
			timeoutSeconds = DEFAULT_NODE_TIMEOUT_SECONDS;
		}
		if (timeoutSeconds > MAX_NODE_TIMEOUT_SECONDS) {
			timeoutSeconds = MAX_NODE_TIMEOUT_SECONDS;
		}
		User user = tc.ctx.getInsight().getUser();
		if (user == null) {
			return "Error: no user is associated with this agent run";
		}
		try {
			Insight executionInsight = tc.ctx.getInsight();
			long timeoutMs = timeoutSeconds * 1000L;
			Object output = AgentCodeExecutionContext.executeForRoom(tc.ctx.getRoom(), executionInsight, tc.root,
					roomInsight -> {
						SocketClient sc = user.getNodeSocketClient(true);
						NodeTranslator translator = new NodeTranslator(sc, roomInsight);
						try {
							return translator.runScript(executionInsight, code, timeoutMs, tc.root);
						} catch (RuntimeException e) {
							interruptRoomExecutionIfCancelled(sc, roomInsight, tc.ctx);
							throw e;
						}
					});
			return formatNodeOutput(output);
		} catch (Exception e) {
			logger.warn("ExecuteNodeCode failed", e);
			String message = e.getMessage() != null ? e.getMessage() : e.toString();
			return "Error: " + message;
		}
	}

	private static void interruptRoomExecutionIfCancelled(SocketClient socketClient, Insight roomInsight,
			AgentRunContext ctx) {
		if (!Thread.currentThread().isInterrupted()) {
			return;
		}
		try {
			socketClient.interruptInsightJob(roomInsight.getInsightId(), ctx.getRunId());
		} catch (RuntimeException e) {
			logger.warn("Failed to interrupt managed code execution for room '{}' and run '{}'", ctx.getRoom().getId(),
					ctx.getRunId(), e);
		}
	}

	private static String formatNodeOutput(Object output) {
		String stdout = null;
		Object result = output;
		if (output instanceof Map) {
			Map<?, ?> map = (Map<?, ?>) output;
			Object stdoutValue = map.get("stdout");
			stdout = stdoutValue != null ? stdoutValue.toString() : null;
			result = map.get("result");
		}
		StringBuilder sb = new StringBuilder();
		if (stdout != null && !stdout.isEmpty()) {
			sb.append(stdout);
		}
		if (result != null) {
			if (sb.length() > 0) {
				sb.append("\n\n=> ");
			} else {
				sb.append("=> ");
			}
			if (result instanceof String) {
				sb.append((String) result);
			} else {
				try {
					sb.append(JSONObject.valueToString(result));
				} catch (Exception e) {
					sb.append(result.toString());
				}
			}
		}
		if (sb.length() == 0) {
			return "(no output)";
		}
		if (sb.length() > MAX_NODE_OUTPUT_LENGTH) {
			return sb.substring(0, MAX_NODE_OUTPUT_LENGTH) + "\n[output truncated at " + MAX_NODE_OUTPUT_LENGTH
					+ " characters]";
		}
		return sb.toString();
	}

	private static String todoWrite(Map<String, Object> params, ToolContext tc) {
		String itemsJson = stringParam(params, "items_json");
		if (itemsJson == null || itemsJson.trim().isEmpty()) {
			return "Error: items_json is required";
		}
		JSONArray items;
		try {
			items = new JSONArray(itemsJson.trim());
		} catch (Exception e) {
			return "Error: items_json must be a valid JSON array - " + e.getMessage();
		}
		if (items.length() > MAX_TODO_ITEMS) {
			return "Error: too many items (" + items.length() + " > " + MAX_TODO_ITEMS + ")";
		}
		Set<String> seenIds = new HashSet<>();
		int pending = 0;
		int inProgress = 0;
		int completed = 0;
		JSONArray validated = new JSONArray();
		for (int i = 0; i < items.length(); i++) {
			JSONObject raw;
			try {
				raw = items.getJSONObject(i);
			} catch (Exception e) {
				return "Error: items[" + i + "] is not an object";
			}
			String id = optTrimmed(raw, "id");
			String content = optTrimmed(raw, "content");
			String status = optTrimmed(raw, "status");
			String priority = optTrimmed(raw, "priority");
			String error = validateTodoItem(i, id, content, status, priority, seenIds);
			if (error != null) {
				return error;
			}
			if ("pending".equals(status)) {
				pending++;
			} else if ("in_progress".equals(status)) {
				inProgress++;
			} else if ("completed".equals(status)) {
				completed++;
			}
			JSONObject clean = new JSONObject();
			clean.put("id", id);
			clean.put("content", content);
			clean.put("status", status);
			if (priority != null && !priority.isEmpty()) {
				clean.put("priority", priority);
			}
			validated.put(clean);
		}
		JSONObject doc = new JSONObject();
		doc.put("updated_at", Instant.now().toString());
		doc.put("items", validated);
		saveTextFile(tc.resolve(TODOS_FILE), doc.toString(2), true, tc);
		return String.format("Wrote %d todo(s): %d pending, %d in_progress, %d completed", validated.length(), pending,
				inProgress, completed);
	}

	private static String todoRead(Map<String, Object> params, ToolContext tc) throws Exception {
		File file = tc.resolve(TODOS_FILE);
		if (!file.exists() || !file.isFile()) {
			JSONObject empty = new JSONObject();
			empty.put("updated_at", JSONObject.NULL);
			empty.put("items", new JSONArray());
			return empty.toString(2);
		}
		String body = new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_8);
		try {
			new JSONObject(body);
		} catch (Exception e) {
			return "Warning: todos.json is corrupt - raw content follows.\n\n" + body;
		}
		return body;
	}

	private static String listSkill(Map<String, Object> params, ToolContext tc) {
		List<DiscoveredSkill> skills = SkillScanner.scan(tc.root);
		if (skills.isEmpty()) {
			return """
					No skills found.

					Checked:
					- %s\
					""".formatted(String.join("\n- ", SkillScanner.candidateHostPaths()));
		}
		String query = ValueUtils.trimToNull(params.get("query"));
		if (query != null) {
			skills = CollaborationSkillShelf.search(skills, query);
			if (skills.isEmpty()) {
				return "No skill matches \"" + query + "\". Try other words, or go on without one.";
			}
			skills = skills.subList(0, Math.min(skills.size(), MAX_SKILL_MATCHES));
		}
		StringBuilder out = new StringBuilder();
		out.append("Found ").append(skills.size()).append(" skill").append(skills.size() == 1 ? "" : "s")
				.append(":\n\n");
		for (DiscoveredSkill skill : skills) {
			out.append("- **").append(skill.getName()).append("** - `").append(skill.getPath()).append("`");
			if (skill.getDescription() != null && !skill.getDescription().isEmpty()) {
				out.append("\n  ").append(skill.getDescription());
			}
			out.append('\n');
		}
		out.append("\nLoad a skill's body with `LoadSkill(skill_name=\"<name>\")`.");
		return out.toString();
	}

	private static String loadSkill(Map<String, Object> params, ToolContext tc) throws Exception {
		String raw = stringParam(params, "skill_name");
		if (raw == null || raw.trim().isEmpty()) {
			return "Error: skill_name is required";
		}
		String requested = raw.trim().replace('\\', '/');
		if (requested.startsWith("/") || requested.contains("..")) {
			return "Error: invalid skill_name (no absolute paths and no '..'): " + requested;
		}
		// "<skill>" loads that skill's SKILL.md. "<skill>/<path>" loads one of the
		// skill's other files, addressed by the same skill-folder-relative path its
		// own docs use, so a cross-reference in a SKILL.md can be followed verbatim.
		int slash = requested.indexOf('/');
		String name = (slash < 0) ? requested : requested.substring(0, slash);
		String subPath = (slash < 0) ? "" : requested.substring(slash + 1).replaceAll("^/+", "");
		if (name.isEmpty()) {
			return "Error: invalid skill_name (no skill folder name): " + requested;
		}
		boolean isSkillBody = subPath.isEmpty();
		String relativeFile = isSkillBody ? Skill.SKILL_FILE : subPath;

		long offset = parseLongAtLeast(params.get("offset"), 0L, 0L);
		int maxBytes = parseIntAtLeast(params.get("max_bytes"), DEFAULT_SKILL_MAX_BYTES, 1);
		if (maxBytes > HARD_SKILL_MAX_BYTES) {
			maxBytes = HARD_SKILL_MAX_BYTES;
		}
		File skillDir = null;
		File skillFile = null;
		List<String> attempted = new ArrayList<>();
		for (String baseDir : SkillScanner.SKILL_BASE_DIRS) {
			for (String hostDir : SkillScanner.SKILL_HOST_DIRS) {
				String candidateDir = joinSkillPath(baseDir, hostDir, name);
				String candidatePath = candidateDir + "/" + relativeFile;
				attempted.add(candidatePath);
				File candidate = tc.resolve(candidatePath);
				if (candidate.isFile()) {
					skillDir = tc.resolve(candidateDir);
					skillFile = candidate;
					break;
				}
			}
			if (skillFile != null) {
				break;
			}
		}
		if (skillFile == null) {
			String what = isSkillBody ? "skill not found: " + name
					: "no file '" + subPath + "' in skill '" + name + "'";
			return "Error: " + what + " (checked: " + String.join(", ", attempted) + ")";
		}
		String chunk = readSkillChunk(skillFile, requested, offset, maxBytes);
		if (isSkillBody && offset == 0) {
			chunk += skillFileListing(skillDir, name, tc);
		}
		return chunk;
	}

	/**
	 * Footer listing a skill's other files, appended to the first chunk of its
	 * SKILL.md.
	 *
	 * A skill's docs cross-reference its files as they sit next to SKILL.md
	 * ({@code references/react-app.md}), but every read tool is relative to the
	 * working directory and the staging root varies across
	 * {@link SkillScanner#SKILL_BASE_DIRS}, so that path is not resolvable by a
	 * caller that only read the body. Listing both forms makes those references
	 * actionable and makes the files discoverable at all.
	 *
	 * @return the footer, or an empty string for a skill that is a lone SKILL.md
	 */
	private static String skillFileListing(File skillDir, String name, ToolContext tc) {
		List<String> rows = new ArrayList<>();
		Path skillRoot = skillDir.toPath();
		try (Stream<Path> walk = Files.walk(skillRoot)) {
			walk.sorted().forEach(p -> {
				String fileName = p.getFileName().toString();
				// dotfiles here are staging bookkeeping, such as .skill-meta
				if (Files.isDirectory(p) || fileName.startsWith(".")) {
					return;
				}
				// the top-level SKILL.md is the body this footer is attached to
				if (Skill.SKILL_FILE.equals(fileName) && skillRoot.equals(p.getParent())) {
					return;
				}
				rows.add("- " + skillRoot.relativize(p).toString().replace('\\', '/') + "  ->  "
						+ tc.toRelative(p.toFile().getAbsolutePath()));
			});
		} catch (Exception e) {
			logger.warn("LoadSkill: could not list the files of skill '{}': {}", name, e.getMessage());
			return "";
		}
		if (rows.isEmpty()) {
			return "";
		}
		StringBuilder out = new StringBuilder();
		out.append(
				"""


						[--- this skill ships %s other file%s, listed as <skill-folder path>  ->  <working-dir path>. \
						Read one with LoadSkill(skill_name="%s/<skill-folder path>") or ReadFile(path="<working-dir path>"). ---]
						"""
						.formatted(rows.size(), rows.size() == 1 ? "" : "s", name));
		for (String row : rows) {
			out.append(row).append('\n');
		}
		return out.toString();
	}

	/**
	 * Writes a text file under the working directory and pushes the room. When a
	 * file already exists at the path, {@code override} decides what happens: true
	 * replaces it, false keeps it and writes beside it under the next copy number.
	 *
	 * @param file     the file to write
	 * @param content  the text to write, null for an empty file
	 * @param override whether an existing file at the path is replaced
	 * @param tc       the tool context
	 * @return where the file was written
	 */
	private static SavedAsset saveTextFile(File file, String content, boolean override, ToolContext tc) {
		tc.requireWritable(file);
		if (content == null) {
			content = "";
		}
		String relativePath = tc.toRelative(file.getAbsolutePath());
		if (".".equals(relativePath) || relativePath.startsWith("/")) {
			throw new IllegalArgumentException("A file path is required");
		}
		List<String> filePaths = Collections.singletonList(relativePath);
		boolean strictScriptSource = Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.STRICT_SCRIPT_SOURCE));
		FileSystemUtil.validateAssetFiles(filePaths, strictScriptSource);
		String encodedContent = Base64.getEncoder().encodeToString(content.getBytes(StandardCharsets.UTF_8));
		List<SavedAsset> saved = FileSystemUtil.saveAssetFilesBase64(tc.root, filePaths,
				Collections.singletonList(encodedContent), true, override);
		pushRoom(tc);
		return saved.get(0);
	}

	private static void pushRoom(ToolContext tc) {
		if (tc.ctx.getInsight() != null && tc.ctx.getInsight().getRoomId() != null) {
			ClusterUtil.pushRoomAsync(tc.ctx.getInsight().getRoomId());
		}
	}

	private static void addContentMatches(List<String> results, Pattern regex, String[] lines, String relPath,
			int before, int after, int headLimit) {
		Set<Integer> printed = new HashSet<>();
		for (int i = 0; i < lines.length && results.size() < headLimit; i++) {
			if (!regex.matcher(lines[i]).find()) {
				continue;
			}
			int startLine = Math.max(0, i - before);
			int endLine = Math.min(lines.length - 1, i + after);
			if (!printed.isEmpty() && !printed.contains(startLine - 1)) {
				results.add("--");
			}
			for (int j = startLine; j <= endLine && results.size() < headLimit; j++) {
				if (!printed.contains(j)) {
					String sep = (j == i) ? ":" : "-";
					results.add(relPath + ":" + (j + 1) + sep + lines[j]);
					printed.add(j);
				}
			}
		}
	}

	private static String readSkillChunk(File skillFile, String name, long offset, int maxBytes) throws Exception {
		long size = Files.size(skillFile.toPath());
		if (offset >= size) {
			return "[empty: offset " + offset + " is at or past end-of-file (" + size + " bytes total)]";
		}
		long remaining = size - offset;
		int toRead = (int) Math.min(remaining, maxBytes);
		byte[] bytes = new byte[toRead];
		try (RandomAccessFile raf = new RandomAccessFile(skillFile, "r")) {
			raf.seek(offset);
			raf.readFully(bytes);
		}
		long endOffset = offset + toRead;
		if (endOffset < size) {
			int lastNewline = -1;
			for (int i = bytes.length - 1; i >= 0; i--) {
				if (bytes[i] == (byte) '\n') {
					lastNewline = i;
					break;
				}
			}
			if (lastNewline >= 0 && lastNewline >= bytes.length / 2) {
				int newLen = lastNewline + 1;
				byte[] trimmed = new byte[newLen];
				System.arraycopy(bytes, 0, trimmed, 0, newLen);
				bytes = trimmed;
				endOffset = offset + newLen;
			}
		}
		StringBuilder body = new StringBuilder(new String(bytes, StandardCharsets.UTF_8));
		long bytesRemaining = size - endOffset;
		if (bytesRemaining > 0) {
			body.append("""


					[--- skill continues: bytes %s-%s of %s; %s bytes remaining. \
					To read more call LoadSkill(skill_name="%s", offset=%s). ---]\
					""".formatted(offset, endOffset - 1, size, bytesRemaining, name, endOffset));
		} else if (offset > 0) {
			body.append("""


					[--- end of skill: bytes %s-%s of %s (final chunk). ---]\
					""".formatted(offset, endOffset - 1, size));
		}
		return body.toString();
	}

	private static String validateTodoItem(int index, String id, String content, String status, String priority,
			Set<String> seenIds) {
		if (id == null || id.isEmpty()) {
			return "Error: items[" + index + "].id is required";
		}
		if (id.length() > MAX_TODO_ID_LEN) {
			return "Error: items[" + index + "].id too long (max " + MAX_TODO_ID_LEN + ")";
		}
		if (!seenIds.add(id)) {
			return "Error: duplicate id '" + id + "' at items[" + index + "]";
		}
		if (content == null || content.isEmpty()) {
			return "Error: items[" + index + "].content is required";
		}
		if (content.length() > MAX_TODO_CONTENT_LEN) {
			return "Error: items[" + index + "].content too long (max " + MAX_TODO_CONTENT_LEN + ")";
		}
		if (status == null || !VALID_TODO_STATUSES.contains(status)) {
			return "Error: items[" + index + "].status must be one of " + VALID_TODO_STATUSES + " (got '" + status
					+ "')";
		}
		if (priority != null && !priority.isEmpty() && !VALID_TODO_PRIORITIES.contains(priority)) {
			return "Error: items[" + index + "].priority must be one of " + VALID_TODO_PRIORITIES + " or omitted (got '"
					+ priority + "')";
		}
		return null;
	}

	private static String validateCommand(String command) {
		if (containsUnquoted(command, '>') || containsUnquoted(command, '<')) {
			return "Redirects (>, <, >>, 2>&1) are not allowed. Capture output via the tool result, "
					+ "not > or 2>&1. Use WriteFile for text, curl -o or wget -O with working-directory-relative "
					+ "paths for downloads.";
		}
		if (containsUnquoted(command, '|') || containsUnquoted(command, ';') || containsUnquotedSequence(command, "&&")
				|| containsUnquotedSequence(command, "||")) {
			return "Command chaining and pipes are not allowed. Run one command per BashCommand call.";
		}
		if (command.contains("`")) {
			return "Backtick command substitution is not allowed.";
		}
		if (command.contains("$(")) {
			return "Command substitution $() is not allowed.";
		}
		for (String token : tokenize(command)) {
			String clean = stripQuotes(token);
			if (clean.startsWith("/") || clean.startsWith("~")) {
				return "Absolute paths and home-directory paths are not allowed: " + clean
						+ ". Use working-directory-relative paths (for example, deck.pptx or scripts/deck.js).";
			}
			if (clean.contains("..")) {
				return "Parent directory traversal (..) is not allowed: " + clean
						+ ". Use paths within the working directory.";
			}
		}
		String[] parts = command.trim().split("\\s+");
		if (parts.length > 0) {
			String cmd = stripQuotes(parts[0]);
			if (!cmd.isEmpty() && !ALLOWED_COMMANDS.contains(cmd)) {
				return "Command not allowed: " + cmd + ". Allowed commands: " + describeAllowedCommands() + "."
						+ (Set.of("node", "npm", "npx").contains(cmd) && NodeUtils.isNodeToolEnabled()
								? " Use ExecuteNodeCode for JavaScript."
								: "");
			}
		}
		return null;
	}

	private static boolean isBashEnabled() {
		if (isTrue(Constants.DISABLE_TERMINAL)) {
			return false;
		}
		String explicit = getTrimmedProperty(PROP_ENABLE_BASH);
		if (explicit != null) {
			return Boolean.parseBoolean(explicit);
		}
		return isTrue(Constants.CHROOT_ENABLE);
	}

	private static boolean isPythonToolEnabled() {
		return !isTrue(Constants.DISABLE_TERMINAL) && !isTrue(Constants.DISABLE_PY_TERMINAL) && PyUtils.pyEnabled();
	}

	private static boolean isTrue(String property) {
		String value = getTrimmedProperty(property);
		return value != null && Boolean.parseBoolean(value);
	}

	private static String getTrimmedProperty(String property) {
		String value = Utility.getDIHelperProperty(property);
		if (value == null || value.trim().isEmpty()) {
			return null;
		}
		return value.trim();
	}

	private static boolean containsUnquoted(String s, char ch) {
		boolean inSingle = false;
		boolean inDouble = false;
		for (int i = 0; i < s.length(); i++) {
			char c = s.charAt(i);
			if (c == '\'' && !inDouble) {
				inSingle = !inSingle;
			} else if (c == '"' && !inSingle) {
				inDouble = !inDouble;
			} else if (c == ch && !inSingle && !inDouble) {
				return true;
			}
		}
		return false;
	}

	private static boolean containsUnquotedSequence(String s, String sequence) {
		boolean inSingle = false;
		boolean inDouble = false;
		for (int i = 0; i < s.length(); i++) {
			char c = s.charAt(i);
			if (c == '\'' && !inDouble) {
				inSingle = !inSingle;
			} else if (c == '"' && !inSingle) {
				inDouble = !inDouble;
			} else if (!inSingle && !inDouble && s.startsWith(sequence, i)) {
				return true;
			}
		}
		return false;
	}

	private static List<String> tokenize(String command) {
		List<String> tokens = new ArrayList<>();
		StringBuilder current = new StringBuilder();
		boolean inSingle = false;
		boolean inDouble = false;
		for (int i = 0; i < command.length(); i++) {
			char c = command.charAt(i);
			if (c == '\'' && !inDouble) {
				inSingle = !inSingle;
				current.append(c);
			} else if (c == '"' && !inSingle) {
				inDouble = !inDouble;
				current.append(c);
			} else if (Character.isWhitespace(c) && !inSingle && !inDouble) {
				if (current.length() > 0) {
					tokens.add(current.toString());
					current.setLength(0);
				}
			} else {
				current.append(c);
			}
		}
		if (current.length() > 0) {
			tokens.add(current.toString());
		}
		return tokens;
	}

	private static String stripQuotes(String s) {
		if (s == null || s.length() < 2) {
			return s;
		}
		if ((s.startsWith("\"") && s.endsWith("\"")) || (s.startsWith("'") && s.endsWith("'"))) {
			return s.substring(1, s.length() - 1);
		}
		return s;
	}

	private static void deleteTree(Path root) throws Exception {
		if (Files.isDirectory(root)) {
			try (java.util.stream.Stream<Path> walk = Files.walk(root)) {
				List<Path> paths = walk.sorted(Comparator.reverseOrder()).toList();
				for (Path path : paths) {
					Files.deleteIfExists(path);
				}
			}
			return;
		}
		Files.deleteIfExists(root);
	}

	private static boolean isWithinRoot(String path, String root) {
		if (root == null || root.isEmpty()) {
			return true;
		}
		if (path.equals(root)) {
			return true;
		}
		String prefix = root.endsWith("/") ? root : root + "/";
		return path.startsWith(prefix);
	}

	private static int countOccurrences(String text, String target) {
		int count = 0;
		int idx = 0;
		while ((idx = text.indexOf(target, idx)) != -1) {
			count++;
			idx += target.length();
		}
		return count;
	}

	private static String stringParam(Map<String, Object> params, String key) {
		Object value = params.get(key);
		return value == null ? null : value.toString();
	}

	private static boolean parseBoolean(Object value) {
		return value != null && "true".equalsIgnoreCase(value.toString().trim());
	}

	private static int parseIntOr(Object value, int defaultValue) {
		Long parsed = parseIntegralLong(value);
		if (parsed == null || parsed < Integer.MIN_VALUE || parsed > Integer.MAX_VALUE) {
			return defaultValue;
		}
		return parsed.intValue();
	}

	private static long parseLongAtLeast(Object value, long defaultValue, long minInclusive) {
		Long parsed = parseIntegralLong(value);
		return parsed != null && parsed >= minInclusive ? parsed : defaultValue;
	}

	private static int parseIntAtLeast(Object value, int defaultValue, int minInclusive) {
		int parsed = parseIntOr(value, defaultValue);
		return parsed >= minInclusive ? parsed : defaultValue;
	}

	private static Long parseIntegralLong(Object value) {
		if (value == null) {
			return null;
		}
		String text = value.toString().trim();
		if (text.isEmpty()) {
			return null;
		}
		try {
			if (value instanceof Number) {
				return new BigDecimal(text).longValueExact();
			}
			return Long.parseLong(text);
		} catch (NumberFormatException | ArithmeticException ignored) {
			return null;
		}
	}

	private static String optString(JSONObject obj, String key) {
		if (!obj.has(key) || obj.isNull(key)) {
			return null;
		}
		Object value = obj.get(key);
		return value == null ? null : value.toString();
	}

	private static String optTrimmed(JSONObject obj, String key) {
		String value = optString(obj, key);
		return value == null ? null : value.trim();
	}

	/** Working-dir-relative path of one skill's folder under one host directory. */
	private static String joinSkillPath(String baseDir, String hostDir, String skillName) {
		String suffix = hostDir + "/" + skillName;
		if (baseDir == null || baseDir.isEmpty()) {
			return suffix;
		}
		return baseDir + "/" + suffix;
	}

	private static String normalizePath(String path) {
		if (path == null) {
			return "";
		}
		try {
			String normalized = new File(path).getCanonicalPath().replace("\\", "/");
			if (normalized.endsWith("/") && normalized.length() > 1) {
				normalized = normalized.substring(0, normalized.length() - 1);
			}
			return normalized;
		} catch (Exception e) {
			return path.replace("\\", "/");
		}
	}

	@SafeVarargs
	private static Map<String, JSONObject> props(Map.Entry<String, JSONObject>... entries) {
		Map<String, JSONObject> props = new LinkedHashMap<>();
		for (Map.Entry<String, JSONObject> entry : entries) {
			props.put(entry.getKey(), entry.getValue());
		}
		return props;
	}

	private static Map.Entry<String, JSONObject> prop(String name, JSONObject schema) {
		return Map.entry(name, schema);
	}

	private static JSONObject objectSchema(Map<String, JSONObject> properties, List<String> required) {
		JSONObject schema = new JSONObject();
		schema.put("type", "object");
		schema.put("properties", properties);
		schema.put("required", required);
		return schema;
	}

	private static JSONObject stringProp(String description) {
		JSONObject prop = new JSONObject();
		prop.put("type", "string");
		prop.put("description", description);
		return prop;
	}

	private static JSONObject integerProp(String description) {
		JSONObject prop = new JSONObject();
		prop.put("type", "integer");
		prop.put("description", description);
		return prop;
	}

	private static JSONObject booleanProp(String description) {
		JSONObject prop = new JSONObject();
		prop.put("type", "boolean");
		prop.put("description", description);
		return prop;
	}

	private interface ToolExecutor {
		String execute(Map<String, Object> params, ToolContext ctx) throws Exception;
	}

	private static final class ToolContext {
		private final AgentRunContext ctx;
		private final String root;
		/**
		 * The folder of the agent's own files, read in place and never written; null
		 * when it has none.
		 */
		private final String agentRoot;

		private ToolContext(AgentRunContext ctx, String root, String agentRoot) {
			this.ctx = ctx;
			this.root = root;
			this.agentRoot = agentRoot;
		}

		/**
		 * A path a tool only reads: one of the agent's own files when it starts with
		 * {@link #AGENT_FILES_PREFIX}, otherwise a path under the working directory.
		 */
		private File resolveReadable(String path) {
			if (agentRoot != null && path != null && path.trim().startsWith(AGENT_FILES_PREFIX)) {
				return asStored(path, this::resolveAgentFile);
			}
			return asStored(path, this::resolve);
		}

		/**
		 * Resolves a path and, when nothing is there, the same path under the name an
		 * upload stores a file by. An upload sanitizes the name, so "R&D.pptx" is on
		 * disk as "R&amp;D.pptx", while a model asks for the name as it is written.
		 */
		private static File asStored(String path, Function<String, File> resolver) {
			File file = resolver.apply(path);
			if (path == null || file.exists()) {
				return file;
			}
			String clean = path.trim();
			int nameStart = clean.lastIndexOf('/') + 1;
			try {
				File stored = resolver
						.apply(clean.substring(0, nameStart) + Utility.inputSanitizer(clean.substring(nameStart)));
				return stored.exists() ? stored : file;
			} catch (RuntimeException e) {
				// the sanitizer is not set up here, or the
				// stored name is not a path this run may read
				return file;
			}
		}

		/**
		 * One of the agent's own files or folders, named with or without
		 * {@link #AGENT_FILES_PREFIX}.
		 */
		private File resolveAgentFile(String path) {
			String clean = path.trim();
			if (clean.startsWith(AGENT_FILES_PREFIX)) {
				clean = clean.substring(AGENT_FILES_PREFIX.length());
			}
			clean = clean.replaceFirst("^/+", "");
			try {
				// canonical, so neither .. nor a link inside the folder leads out of it
				File resolved = new File(agentRoot, clean).getCanonicalFile();
				String normalized = resolved.getPath().replace("\\", "/");
				if (!normalized.equals(agentRoot) && !normalized.startsWith(agentRoot + "/")) {
					throw new IllegalArgumentException("Path is not one of the agent's files: " + path.trim());
				}
				return resolved;
			} catch (java.io.IOException e) {
				throw new IllegalArgumentException("Unable to resolve the agent file path: " + path.trim(), e);
			}
		}

		/**
		 * Whether a file is one of the agent's own that the working directory does not
		 * also hold.
		 */
		private boolean isAgentFile(File file) {
			String path = normalizePath(file.getAbsolutePath());
			return agentRoot != null && path.startsWith(agentRoot + "/") && !path.startsWith(root + "/");
		}

		private File resolve(String relativePath) {
			if (relativePath == null || relativePath.trim().isEmpty()) {
				return new File(root);
			}
			String clean = relativePath.trim();
			if (agentRoot != null && clean.startsWith(AGENT_FILES_PREFIX)) {
				throw new IllegalArgumentException("The agent's own files are read-only: " + clean
						+ ". Copy the file into the working directory with CopyAgentFile and work on the copy.");
			}
			if (new File(clean).isAbsolute()) {
				throw new IllegalArgumentException("Absolute paths are not allowed: " + clean
						+ ". Use a path relative to the working directory, such as " + relativeHint(clean) + ".");
			}
			File resolved = new File(root, clean);
			String normalizedResolved = normalizePath(resolved.getAbsolutePath());
			if (!normalizedResolved.equals(root) && !normalizedResolved.startsWith(root + "/")) {
				throw new IllegalArgumentException("Path escapes the working directory: " + clean);
			}
			return resolved;
		}

		private void requireWritable(File file) {
			ReadOnlyPathPolicy.requireWritable(Path.of(root), file.toPath(), ctx.getAgentConfig().getReadOnlyPaths());
		}

		/**
		 * The working-directory-relative form of a rejected absolute path, so the model
		 * can retry: the remainder after the root when the path is inside it, otherwise
		 * the path without its leading slashes (a workbench path such as
		 * /public/main.ipynb is project-relative).
		 */
		private String relativeHint(String absolutePath) {
			String relative = toRelative(absolutePath).replaceFirst("^/+", "");
			return relative.isEmpty() ? "." : relative;
		}

		private String toRelative(String absolutePath) {
			String normalized = normalizePath(absolutePath);
			if (normalized.startsWith(root + "/")) {
				return normalized.substring(root.length() + 1);
			}
			if (normalized.equals(root)) {
				return ".";
			}
			if (agentRoot != null && normalized.equals(agentRoot)) {
				return AGENT_FILES_PREFIX + "/";
			}
			if (agentRoot != null && normalized.startsWith(agentRoot + "/")) {
				return AGENT_FILES_PREFIX + normalized.substring(agentRoot.length());
			}
			return normalized;
		}
	}
}
