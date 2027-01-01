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
package prerna.reactor.playwright;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;

import prerna.util.Utility;
import prerna.util.ValueUtils;

/** Discovers, summarizes, and ranks Playwright recording JSON files. */
public class PlaywrightRecordingCatalogService {

	private static final Logger classLogger = LogManager.getLogger(PlaywrightRecordingCatalogService.class);

	static final int MAX_FILES_PER_SOURCE = 500;
	static final long MAX_RECORDING_BYTES = 5L * 1024L * 1024L;

	private static final Pattern SEARCH_PREFIX = Pattern.compile("^(?:https?://)?(?:www\\.)?",
			Pattern.CASE_INSENSITIVE);
	private static final Pattern JSON_SUFFIX = Pattern.compile("\\.json$", Pattern.CASE_INSENSITIVE);
	private static final Pattern NON_ALPHANUMERIC = Pattern.compile("[^a-z0-9]+");
	private static final Set<String> IGNORED_TOKENS = Set.of("com", "net", "org", "edu", "gov", "www", "http", "https",
			"html", "json");
	private static final List<String> META_SEARCH_FIELDS = List.of("title", "description", "intent", "id",
			"requestedStartUrl");
	private static final List<String> STEP_SEARCH_FIELDS = List.of("url", "text", "label", "description", "prompt",
			"selector", "role");
	private static final int DEFAULT_CANDIDATE_LIMIT = 20;
	private static final int MAX_CANDIDATE_LIMIT = 50;

	/**
	 * Finds the recording of a room or a project that fits best what the caller
	 * names. Only recordings that match in some way are returned, the best first.
	 *
	 * @param roomFolder              the folder of the room, or null for none
	 * @param projectRecordingsFolder the recordings folder of the project, or null
	 *                                for none
	 * @param projectId               the project of that folder
	 * @param recordingNameHint       what the caller is looking for, in words
	 * @param recordingFile           the file name the caller asks for
	 * @return the best match under {@code selected}, or null there when nothing
	 *         matches, the best matches under {@code candidates}, and how many
	 *         recordings of each source were searched
	 * @throws IllegalArgumentException when neither a hint nor a file is given
	 */
	public Map<String, Object> resolve(Path roomFolder, Path projectRecordingsFolder, String projectId,
			String recordingNameHint, String recordingFile) {
		String hint = ValueUtils.trimToEmpty(recordingNameHint);
		String requestedFile = ValueUtils.trimToEmpty(recordingFile);
		if (hint.isEmpty() && requestedFile.isEmpty()) {
			throw new IllegalArgumentException("recording_name_hint or recording_file is required");
		}

		Catalog catalog = catalog(roomFolder, projectRecordingsFolder, projectId, hint, requestedFile);
		List<Candidate> all = catalog.candidates;

		all.removeIf(candidate -> candidate.score <= 0);
		sortCandidates(all);

		List<Map<String, Object>> candidates = new ArrayList<>();
		for (int i = 0; i < Math.min(DEFAULT_CANDIDATE_LIMIT, all.size()); i++) {
			candidates.add(all.get(i).toMap());
		}

		Map<String, Object> result = new LinkedHashMap<>();
		result.put("selected", candidates.isEmpty() ? null : candidates.get(0));
		result.put("candidates", candidates);
		result.put("searchedProjectRecordings", catalog.projectCount);
		result.put("searchedRoomRecordings", catalog.roomCount);
		return result;
	}

	/**
	 * Lists room recordings for model-assisted discovery. Unlike {@link #resolve},
	 * this includes zero-score recordings so the model can compare their summaries
	 * when deterministic text matching is inconclusive.
	 *
	 * @param roomFolder    the folder of the room
	 * @param query         what the caller is looking for, in words, or null
	 * @param maxCandidates the most recordings to return; 0 or less for the default
	 * @return the recordings with their summaries, the best match first, and how
	 *         many the room has
	 */
	public Map<String, Object> findRoomRecordings(Path roomFolder, String query, int maxCandidates) {
		String hint = ValueUtils.trimToEmpty(query);
		Catalog catalog = catalog(roomFolder, null, "", hint, "");
		List<Candidate> all = catalog.candidates;
		sortCandidates(all);

		int limit = maxCandidates <= 0 ? DEFAULT_CANDIDATE_LIMIT : Math.min(maxCandidates, MAX_CANDIDATE_LIMIT);
		List<Map<String, Object>> recordings = new ArrayList<>();
		for (int i = 0; i < Math.min(limit, all.size()); i++) {
			recordings.add(all.get(i).toMap());
		}

		Map<String, Object> result = new LinkedHashMap<>();
		result.put("query", hint);
		result.put("recordingCount", catalog.roomCount);
		result.put("recordings", recordings);
		result.put("selectionGuidance",
				"Compare filenames, metadata, URLs, hosts, and stepPreview. If the user did not provide an exact filename, identify the closest candidate and ask for confirmation before calling replay_browser_recording with recording_file.");
		return result;
	}

	/**
	 * Reads and scores the recordings of a room and of a project.
	 *
	 * @param roomFolder              the folder of the room, or null for none
	 * @param projectRecordingsFolder the recordings folder of the project, or null
	 *                                for none
	 * @param projectId               the project of that folder
	 * @param hint                    what the caller is looking for, in words
	 * @param requestedFile           the file name the caller asks for, or empty
	 *                                for none
	 * @return the recordings, not sorted, with how many each source has
	 */
	private Catalog catalog(Path roomFolder, Path projectRecordingsFolder, String projectId, String hint,
			String requestedFile) {
		List<Candidate> candidates = new ArrayList<>();
		int roomCount = addCandidates(candidates, roomFolder == null ? null : roomFolder.resolve("playwright"), "room",
				"", hint, requestedFile);
		int projectCount = addCandidates(candidates, projectRecordingsFolder, "project",
				ValueUtils.trimToEmpty(projectId), hint, requestedFile);
		return new Catalog(candidates, roomCount, projectCount);
	}

	/**
	 * Sorts the recordings by score, the highest first. Between equal scores those
	 * of the room come first, then the file name decides.
	 *
	 * @param candidates the recordings, sorted in place
	 */
	private static void sortCandidates(List<Candidate> candidates) {
		candidates.sort(Comparator.comparingInt(Candidate::score).reversed()
				.thenComparing(candidate -> "room".equals(candidate.source) ? 0 : 1)
				.thenComparing(candidate -> candidate.fileName.toLowerCase(Locale.ROOT)));
	}

	/**
	 * Reads the recordings of one folder and adds each with its score. Only the
	 * first files by name are read, up to {@code MAX_FILES_PER_SOURCE}. A file that
	 * is no recording, or a link that leads out of the folder, is left out.
	 *
	 * @param output        the list to add to
	 * @param directory     the folder, or null for none
	 * @param source        where the folder is from, such as {@code room}
	 * @param projectId     the project of the folder
	 * @param hint          what the caller is looking for, in words
	 * @param requestedFile the file name the caller asks for, or empty for none
	 * @return how many recordings were read
	 */
	private int addCandidates(List<Candidate> output, Path directory, String source, String projectId, String hint,
			String requestedFile) {
		if (directory == null || !Files.isDirectory(directory)) {
			return 0;
		}

		Path normalizedDirectory = directory.toAbsolutePath().normalize();
		List<Path> files = new ArrayList<>();
		try (Stream<Path> paths = Files.list(normalizedDirectory)) {
			paths.filter(path -> !Utility.isLinkOutOfFolder(normalizedDirectory, path)).filter(Files::isRegularFile)
					.filter(path -> path.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".json")).sorted()
					.limit(MAX_FILES_PER_SOURCE).forEach(files::add);
		} catch (IOException e) {
			classLogger.warn("Unable to list recording files in directory '{}'; skipping source", normalizedDirectory,
					e);
			return 0;
		}

		int parsedCount = 0;
		for (Path file : files) {
			JsonElement recording = readRecording(file);
			if (recording == null) {
				continue;
			}
			parsedCount++;
			output.add(toCandidate(source, projectId, file.getFileName().toString(), recording, hint, requestedFile));
		}
		return parsedCount;
	}

	/**
	 * Reads a recording file. A file that cannot be read or parsed is logged.
	 *
	 * @param file the file
	 * @return the recording, or null when the file is empty, larger than
	 *         {@code MAX_RECORDING_BYTES} or not a JSON object
	 */
	private JsonElement readRecording(Path file) {
		try {
			long size = Files.size(file);
			if (size <= 0 || size > MAX_RECORDING_BYTES) {
				return null;
			}
			String json = Files.readString(file, StandardCharsets.UTF_8);
			JsonElement recording = JsonParser.parseString(json);
			return recording != null && recording.isJsonObject() ? recording : null;
		} catch (IOException | RuntimeException e) {
			classLogger.warn("Unable to read/parse recording file '{}'; skipping it", file, e);
			return null;
		}
	}

	/**
	 * Scores a recording by how well it fits what the caller asks for. The exact
	 * file name gives 100 points, and a recording that only contains that name
	 * gives 70. The whole hint gives 60 points, each word of it 15, and each word
	 * in the host of the first page 30 more. A recording of the room gets 5 points
	 * on top of any other, so it comes before an equal one of a project.
	 *
	 * @param source        where the recording is from, such as {@code room}
	 * @param projectId     the project of the recording
	 * @param fileName      the file of the recording
	 * @param recording     the recording
	 * @param hint          what the caller is looking for, in words
	 * @param requestedFile the file name the caller asks for, or empty for none
	 * @return the recording with its score, the reasons for it, and a summary
	 */
	private Candidate toCandidate(String source, String projectId, String fileName, JsonElement recording, String hint,
			String requestedFile) {
		List<JsonElement> steps = flattenSteps(recording);
		String searchText = buildSearchText(fileName, recording, steps);
		String normalizedSearch = normalizeSearch(searchText);
		String normalizedFile = normalizeSearch(requestedFile);
		String normalizedHint = normalizeSearch(hint);
		int score = 0;
		Set<String> reasons = new LinkedHashSet<>();

		// a file the caller names counts the most
		if (!requestedFile.isEmpty()) {
			if (fileName.equalsIgnoreCase(requestedFile)) {
				score += 100;
				reasons.add("exact filename");
			} else if (!normalizedFile.isEmpty() && normalizedSearch.contains(normalizedFile)) {
				score += 70;
				reasons.add("filename/content contains requested file");
			}
		}

		// then the hint as a whole, and each of its words
		if (!normalizedHint.isEmpty() && normalizedSearch.contains(normalizedHint)) {
			score += 60;
			reasons.add("contains normalized hint");
		}

		List<String> hintTokens = tokens(hint);
		for (String token : hintTokens) {
			if (searchText.contains(token) || normalizedSearch.contains(token)) {
				score += 15;
				reasons.add("matches " + token);
			}
		}

		// a word that is in the host of the first page says more than one in the text
		// of a step
		String firstUrl = firstUrl(steps);
		if (firstUrl.isEmpty()) {
			firstUrl = text(path(recording, "meta"), "requestedStartUrl");
		}
		String host = host(firstUrl);
		for (String token : hintTokens) {
			if (!host.isEmpty() && host.contains(token)) {
				score += 30;
				reasons.add("host " + host);
			}
		}

		// between equal matches, the one of the room comes first
		if (score > 0 && "room".equals(source)) {
			score += 5;
		}

		Map<String, Object> summary = summarize(fileName, recording, steps);
		String reason = reasons.isEmpty() ? "no match"
				: String.join(", ", new ArrayList<>(reasons).subList(0, Math.min(4, reasons.size())));
		return new Candidate(source, projectId, fileName, "room".equals(source) ? "/playwright/" + fileName : "", score,
				reason, firstUrl, summary);
	}

	/** The steps of every tab and page of a recording, in one list. */
	private static List<JsonElement> flattenSteps(JsonElement recording) {
		List<JsonElement> output = new ArrayList<>();
		JsonElement steps = path(recording, "steps");
		if (steps.isJsonObject()) {
			steps.getAsJsonObject().entrySet().forEach(entry -> collectStepNodes(entry.getValue(), output));
		}
		return output;
	}

	/**
	 * Adds the steps in a part of a recording to a list. An array is searched
	 * through all its levels, and every object found is a step.
	 *
	 * @param node   the part to search, or null for none
	 * @param output the list to add to
	 */
	private static void collectStepNodes(JsonElement node, List<JsonElement> output) {
		if (node == null || node.isJsonNull()) {
			return;
		}
		if (node.isJsonArray()) {
			node.getAsJsonArray().forEach(child -> collectStepNodes(child, output));
		} else if (node.isJsonObject()) {
			output.add(node);
		}
	}

	/**
	 * Joins the texts of a recording that a search looks at: the file name, the
	 * metadata and the texts of the steps. The text of a password step is left out.
	 *
	 * @param fileName  the file of the recording
	 * @param recording the recording
	 * @param steps     the steps of the recording
	 * @return the texts in lower case, with spaces between them
	 */
	private static String buildSearchText(String fileName, JsonElement recording, List<JsonElement> steps) {
		StringBuilder text = new StringBuilder(fileName);
		JsonElement meta = path(recording, "meta");
		for (String field : META_SEARCH_FIELDS) {
			appendText(text, path(meta, field));
		}
		JsonElement searchTerms = path(meta, "searchTerms");
		if (searchTerms.isJsonArray()) {
			searchTerms.getAsJsonArray().forEach(term -> appendText(text, term));
		}
		for (JsonElement step : steps) {
			for (String field : STEP_SEARCH_FIELDS) {
				if ("text".equals(field) && asBoolean(step, "isPassword")) {
					continue;
				}
				appendText(text, path(step, field));
			}
		}
		return text.toString().toLowerCase(Locale.ROOT);
	}

	/** Adds a space and the value when it is a text that is not blank. */
	private static void appendText(StringBuilder output, JsonElement node) {
		if (isString(node) && !node.getAsString().isBlank()) {
			output.append(' ').append(node.getAsString());
		}
	}

	/**
	 * Describes a recording in short: its pages and hosts, the start of the text
	 * that is typed, and its first steps. The text of a password step is left out.
	 *
	 * @param fileName  the file of the recording
	 * @param recording the recording
	 * @param steps     the steps of the recording
	 * @return the parts of the summary by name
	 */
	private static Map<String, Object> summarize(String fileName, JsonElement recording, List<JsonElement> steps) {
		List<String> urls = new ArrayList<>();
		List<String> typedValues = new ArrayList<>();
		List<String> stepPreview = new ArrayList<>();
		Set<String> hosts = new LinkedHashSet<>();
		// the lists are kept short, since a recording can have hundreds of steps
		for (JsonElement step : steps) {
			String url = text(step, "url");
			if (!url.isEmpty()) {
				urls.add(url);
				String host = host(url);
				if (!host.isEmpty() && hosts.size() < 10) {
					hosts.add(host);
				}
			}
			if ("TYPE".equalsIgnoreCase(text(step, "type")) && !asBoolean(step, "isPassword")) {
				String typed = text(step, "text");
				if (!typed.isEmpty()) {
					typedValues.add(typed);
				}
			}
			if (stepPreview.size() < 12) {
				stepPreview.add(summarizeStep(step));
			}
		}

		// a recording without a page of its own is described by the address it was
		// started with
		JsonElement meta = path(recording, "meta");
		Map<String, Object> summary = new LinkedHashMap<>();
		summary.put("fileName", fileName);
		summary.put("stepCount", steps.size());
		String requestedStartUrl = text(meta, "requestedStartUrl");
		String firstUrl = urls.isEmpty() ? requestedStartUrl : urls.get(0);
		summary.put("firstUrl", firstUrl);
		summary.put("requestedStartUrl", requestedStartUrl);
		summary.put("urls", urls.stream().distinct().limit(10).toList());
		summary.put("hosts", new ArrayList<>(hosts));
		String typedPreview = String.join(" ", typedValues);
		summary.put("typedTextPreview", typedPreview.substring(0, Math.min(240, typedPreview.length())));
		summary.put("title", text(meta, "title"));
		summary.put("description", text(meta, "description"));
		summary.put("intent", text(meta, "intent"));
		summary.put("stepPreview", stepPreview);
		return summary;
	}

	/**
	 * Describes a step in one line of at most 240 characters: its type and the
	 * first of its description, label, prompt, address and text that is set. The
	 * text of a password step is left out.
	 *
	 * @param step the step
	 * @return the line
	 */
	private static String summarizeStep(JsonElement step) {
		String type = text(step, "type");
		String detail = firstNonBlank(text(step, "description"), text(step, "label"), text(step, "prompt"),
				text(step, "url"));
		if (detail.isEmpty() && !asBoolean(step, "isPassword")) {
			detail = text(step, "text");
		}
		String summary = type.isEmpty() ? "STEP" : type.toUpperCase(Locale.ROOT);
		if (!detail.isEmpty()) {
			summary += ": " + detail;
		}
		return summary.substring(0, Math.min(240, summary.length()));
	}

	/** The first value that is not blank, or empty text when all are. */
	private static String firstNonBlank(String... values) {
		for (String value : values) {
			if (value != null && !value.isBlank()) {
				return value;
			}
		}
		return "";
	}

	/** The address of the first step that has one, or empty text. */
	private static String firstUrl(List<JsonElement> steps) {
		for (JsonElement step : steps) {
			String value = text(step, "url");
			if (!value.isEmpty()) {
				return value;
			}
		}
		return "";
	}

	/**
	 * Returns the host of an address in lower case, without a leading www.
	 *
	 * @param url the address, or null
	 * @return the host, or empty text when the address has none or is not valid
	 */
	private static String host(String url) {
		if (url == null || url.isBlank()) {
			return "";
		}
		try {
			String host = URI.create(url).getHost();
			return host == null ? "" : host.toLowerCase(Locale.ROOT).replaceFirst("^www\\.", "");
		} catch (IllegalArgumentException e) {
			classLogger.debug("Unable to parse host from URL '{}'", Utility.cleanLogString(url), e);
			return "";
		}
	}

	/**
	 * Reduces a text to its lower case letters and digits, without the start of an
	 * address (https://www.) and the .json at its end, so two spellings of one name
	 * compare as equal.
	 *
	 * @param value the text, or null
	 * @return the reduced text, never null
	 */
	private static String normalizeSearch(String value) {
		String normalized = ValueUtils.trimToEmpty(value).toLowerCase(Locale.ROOT);
		normalized = SEARCH_PREFIX.matcher(normalized).replaceFirst("");
		normalized = JSON_SUFFIX.matcher(normalized).replaceFirst("");
		return NON_ALPHANUMERIC.matcher(normalized).replaceAll("");
	}

	/**
	 * Splits a text into its different words in lower case. Words of fewer than
	 * three characters and those of {@code IGNORED_TOKENS} are left out.
	 *
	 * @param value the text, or null
	 * @return the words in the order they appear
	 */
	private static List<String> tokens(String value) {
		String normalized = ValueUtils.trimToEmpty(value).toLowerCase(Locale.ROOT);
		normalized = SEARCH_PREFIX.matcher(normalized).replaceFirst("");
		normalized = JSON_SUFFIX.matcher(normalized).replaceFirst("");
		Set<String> seen = new HashSet<>();
		List<String> output = new ArrayList<>();
		for (String token : NON_ALPHANUMERIC.split(normalized)) {
			if (token.length() >= 3 && !IGNORED_TOKENS.contains(token) && seen.add(token)) {
				output.add(token);
			}
		}
		return output;
	}

	/** The trimmed text of a field, or empty text when it has none. */
	private static String text(JsonElement parent, String field) {
		JsonElement value = path(parent, field);
		return isString(value) ? value.getAsString().trim() : "";
	}

	/** The value of a field, or JSON null when there is no such field. */
	private static JsonElement path(JsonElement parent, String field) {
		if (parent == null || !parent.isJsonObject()) {
			return JsonNull.INSTANCE;
		}
		JsonElement value = parent.getAsJsonObject().get(field);
		return value == null ? JsonNull.INSTANCE : value;
	}

	/** Whether the value is a JSON string. */
	private static boolean isString(JsonElement node) {
		return node != null && node.isJsonPrimitive() && node.getAsJsonPrimitive().isString();
	}

	/**
	 * Reads a boolean field, tolerating recordings that store the flag as the
	 * strings "true"/"false". Anything else is treated as false.
	 */
	private static boolean asBoolean(JsonElement parent, String field) {
		JsonElement value = path(parent, field);
		if (!value.isJsonPrimitive()) {
			return false;
		}
		JsonPrimitive primitive = value.getAsJsonPrimitive();
		if (primitive.isBoolean()) {
			return primitive.getAsBoolean();
		}
		return primitive.isString() && Boolean.parseBoolean(primitive.getAsString().trim());
	}

	/** The recordings that were read, with how many are from each source. */
	private static final class Catalog {
		private final List<Candidate> candidates;
		private final int roomCount;
		private final int projectCount;

		/**
		 * Creates the result of reading both sources.
		 *
		 * @param candidates   the recordings with their scores
		 * @param roomCount    how many are from the room
		 * @param projectCount how many are from the project
		 */
		private Catalog(List<Candidate> candidates, int roomCount, int projectCount) {
			this.candidates = candidates;
			this.roomCount = roomCount;
			this.projectCount = projectCount;
		}
	}

	/** A recording with its score and summary. */
	private static final class Candidate {
		private final String source;
		private final String projectId;
		private final String fileName;
		private final String roomPath;
		private final int score;
		private final String reason;
		private final String startUrl;
		private final Map<String, Object> summary;

		/**
		 * Creates a scored recording.
		 *
		 * @param source    where the recording is from, {@code room} or {@code project}
		 * @param projectId the project of the recording, empty for one of a room
		 * @param fileName  the file of the recording
		 * @param roomPath  the path of the file in the room folder, empty for a
		 *                  recording of a project
		 * @param score     how well it fits what the caller asks for
		 * @param reason    why it has that score, in words
		 * @param startUrl  the address of its first page, or empty text
		 * @param summary   the parts of its summary by name
		 */
		private Candidate(String source, String projectId, String fileName, String roomPath, int score, String reason,
				String startUrl, Map<String, Object> summary) {
			this.source = source;
			this.projectId = projectId;
			this.fileName = fileName;
			this.roomPath = roomPath;
			this.score = score;
			this.reason = reason;
			this.startUrl = startUrl;
			this.summary = summary;
		}

		/** How well the recording fits what the caller asks for. */
		private int score() {
			return score;
		}

		/** The values of the recording by name, for the response. */
		private Map<String, Object> toMap() {
			Map<String, Object> result = new LinkedHashMap<>();
			result.put("source", source);
			result.put("projectId", projectId);
			result.put("fileName", fileName);
			result.put("roomPath", roomPath);
			result.put("score", score);
			result.put("reason", reason);
			result.put("startUrl", startUrl);
			result.put("summary", summary);
			return result;
		}
	}
}
