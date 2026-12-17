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
package prerna.collaboration;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.io.connector.mail.MailRecipientRules;
import prerna.util.RuntimeTimeContext;
import prerna.util.Utility;

// Brain "you": BRAIN_PROFILE, BRAIN_SETTINGS, and the overview counts
public final class BrainProfileUtils {

	private static final Logger classLogger = LogManager.getLogger(BrainProfileUtils.class);

	public static final int DEFAULT_FILE_AT = 85;
	public static final int DEFAULT_ASK_AT = 40;
	// how often BrainSync's schedule syncs the owner's mail while the app is closed, in minutes; 0 is off, and these
	// are the choices Connections offers
	static final int DEFAULT_SYNC_EVERY_MINUTES = 15;
	static final List<Integer> SYNC_EVERY_MINUTES = List.of(0, 15, 30, 60, 240);
	// how often new topics may be proposed from incoming mail: never, daily, every three days, weekly
	static final List<Integer> NEW_TOPICS_EVERY_HOURS = List.of(0, 24, 72, 168);
	// how often the owner's Digital Twins are checked against what they were copied from (WorkTwinUpdates): never,
	// hourly, every four hours, daily
	static final List<Integer> TWIN_CHECK_EVERY_HOURS = List.of(0, 1, 4, 24);

	// ROLE_STATE and STYLE_STATE values
	public static final String LEARNED = "learned";
	public static final String CONFIRMED = "confirmed";
	public static final String YOU = "you";

	private BrainProfileUtils() {

	}

	// ---- profile ----

	/** Read only the owner's timezone without creating a profile or loading its other fields. */
	public static ZoneId timeZone(User user) {
		ZoneId userZone = user == null ? null : user.getZoneId();
		String profileZone = null;
		if (user != null) {
			try {
				Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
				profileZone = CollaborationDbUtils.queryOne("SELECT TIMEZONE FROM BRAIN_PROFILE WHERE OWNER_ID = ? "
						+ "AND OWNER_TYPE = ?", rs -> rs.getString(1), owner.getValue0(), owner.getValue1());
			} catch (RuntimeException e) {
				classLogger.warn("Could not read the Collaboration timezone; using the authenticated user's timezone");
			}
		}
		return RuntimeTimeContext.resolveZone(profileZone, userZone);
	}

	// creates the row on first read, seeded from the login's name and email
	public static Map<String, Object> getProfile(User user) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		ensureProfile(owner.getValue0(), owner.getValue1(), user);
		return getProfile(owner.getValue0(), owner.getValue1());
	}

	public static Map<String, Object> getProfile(String ownerId, String ownerType) {
		Map<String, Object> profile = CollaborationDbUtils
				.queryOne(
						"SELECT DISPLAY_NAME, EMAIL, ORG, ROLE, ROLE_STATE, ROLE_NOTE, TIMEZONE, WORKING_HOURS_JSON, "
								+ "STYLE_SUMMARY, STYLE_STATE, STYLE_EXAMPLES_JSON, STYLE_VARIANTS_JSON, STYLE_PENDING_JSON, "
								+ "STYLE_LEARNED_AT, WORK_CONTEXT FROM BRAIN_PROFILE "
								+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ?",
						BrainProfileUtils::mapProfile, ownerId, ownerType);
		if (profile != null) {
			profile.put("vips", getVipIds(ownerId, ownerType));
		}
		return profile;
	}

	// Owner identity stays in the general prompt; writing style is retrieved only when drafting.
	@SuppressWarnings("unchecked")
	public static String promptBlock(User user) {
		Map<String, Object> profile;
		try {
			profile = user == null ? null : getProfile(user);
		} catch (RuntimeException e) {
			classLogger.warn("Could not read the Collaboration profile for the assistant prompt", e);
			return null;
		}
		if (profile == null) {
			return null;
		}
		StringBuilder out = new StringBuilder(
				"## Owner\nThe owner you work for. Write and sign as them when drafting on their behalf.");
		appendField(out, "Name", profile.get("name"));
		appendField(out, "Email", profile.get("email"));
		appendField(out, "Organization", profile.get("org"));
		appendField(out, "Timezone", profile.get("timezone"));
		Map<String, Object> role = (Map<String, Object>) profile.get("role");
		if (role != null && YOU.equals(role.get("source"))) {
			appendField(out, "Role", role.get("value"));
		}
		return out.toString();
	}

	/** Current, confirmed writing guidance; unknown recipients use only the general style. */
	public static Map<String, Object> getWritingStyle(User user, List<String> recipients) {
		List<String> addresses = MailRecipientRules.validate(recipients);
		Map<String, Object> profile = getProfile(user);
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("confirmed", false);
		out.put("audience", "unknown");
		out.put("summary", "");
		out.put("examples", List.of());
		if (profile == null || !(profile.get("style") instanceof Map<?, ?> style)
				|| !Boolean.TRUE.equals(style.get("confirmed"))) {
			return out;
		}
		out.put("confirmed", true);
		String summary = style.get("summary") instanceof String text ? text.strip() : "";
		out.put("summary", summary.substring(0, Math.min(summary.length(), MAX_SUMMARY_CHARS)));
		out.put("examples", cleanExamples(style.get("examples")));
		if (addresses.isEmpty()) {
			return out;
		}
		try {
			Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
			String email = CollaborationDbUtils.asString(profile.get("email"));
			BrainOrgDomains.Org org = BrainOrgDomains.load(owner.getValue0(), owner.getValue1(),
					email == null || !email.contains("@") ? null : email.substring(email.lastIndexOf('@') + 1));
			if (!org.domains().isEmpty()) {
				String audience = addresses.stream()
						.allMatch(address -> org.isMine(address.substring(address.lastIndexOf('@') + 1)))
						? "internal" : "external";
				out.put("audience", audience);
				Object variant = cleanVariants(style.get("variants")).get(audience);
				if (variant != null) {
					out.put("variant", variant);
				}
			}
		} catch (RuntimeException e) {
			classLogger.warn("Could not resolve the writing style audience; using the general style", e);
		}
		return out;
	}

	private static void appendField(StringBuilder out, String label, Object value) {
		if (value instanceof String text && !text.isBlank()) {
			out.append("\n- ").append(label).append(": ").append(text.strip());
		}
	}

	// partial Profile: only keys present are written; a field the owner types
	// becomes source "you"
	@SuppressWarnings("unchecked")
	public static Map<String, Object> saveProfile(User user, Map<String, Object> changes) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		ensureProfile(ownerId, ownerType, user);

		List<String> sets = new ArrayList<>();
		List<Object> params = new ArrayList<>();
		CollaborationDbUtils.setIfPresent(changes, "name", "DISPLAY_NAME", sets, params);
		CollaborationDbUtils.setIfPresent(changes, "email", "EMAIL", sets, params);
		CollaborationDbUtils.setIfPresent(changes, "org", "ORG", sets, params);
		CollaborationDbUtils.setIfPresent(changes, "timezone", "TIMEZONE", sets, params);
		CollaborationDbUtils.setIfPresent(changes, "workingHours", "WORKING_HOURS_JSON", sets, params);
		if (changes.get("role") instanceof Map) {
			Map<String, Object> role = (Map<String, Object>) changes.get("role");
			if (role.containsKey("value")) {
				CollaborationDbUtils.addSet(sets, params, "ROLE", CollaborationDbUtils.asString(role.get("value")));
				CollaborationDbUtils.addSet(sets, params, "ROLE_STATE", YOU);
			}
			CollaborationDbUtils.setIfPresent(role, "note", "ROLE_NOTE", sets, params);
		}
		if (changes.get("style") instanceof Map) {
			Map<String, Object> style = (Map<String, Object>) changes.get("style");
			if (style.containsKey("summary")) {
				CollaborationDbUtils.addSet(sets, params, "STYLE_SUMMARY",
						CollaborationDbUtils.asString(style.get("summary")));
				// an accepted proposal stays "learned and confirmed"; what the owner typed is "you"; a reset
				// style says confirmed false and goes back to unconfirmed whatever the summary is
				boolean accepted = Boolean.TRUE.equals(style.get("confirmed")) && LEARNED.equals(style.get("source"));
				String state = Boolean.FALSE.equals(style.get("confirmed")) ? LEARNED : accepted ? CONFIRMED : YOU;
				CollaborationDbUtils.addSet(sets, params, "STYLE_STATE", state);
			} else if (style.containsKey("confirmed")) {
				CollaborationDbUtils.addSet(sets, params, "STYLE_STATE",
						Boolean.TRUE.equals(style.get("confirmed")) ? CONFIRMED : LEARNED);
			}
			if (style.containsKey("examples")) {
				CollaborationDbUtils.addSet(sets, params, "STYLE_EXAMPLES_JSON",
						CollaborationDbUtils.toJson(cleanExamples(style.get("examples"))));
			}
			if (style.containsKey("variants")) {
				CollaborationDbUtils.addSet(sets, params, "STYLE_VARIANTS_JSON",
						CollaborationDbUtils.toJson(cleanVariants(style.get("variants"))));
			}
			// only the proposal's review clears it; a proposal is written by the style learning, never by a client
			if (style.containsKey("pending") && isEmpty(style.get("pending"))) {
				CollaborationDbUtils.addSet(sets, params, "STYLE_PENDING_JSON", null);
			}
		}
		if (changes.containsKey("workContext")) {
			CollaborationDbUtils.addSet(sets, params, "WORK_CONTEXT", cleanWorkContext(changes.get("workContext")));
		}
		List<String> vips = changes.get("vips") instanceof List
				? CollaborationDbUtils.toStringList((List<Object>) changes.get("vips"))
				: null;

		CollaborationDbUtils.inTransaction(conn -> {
			if (!sets.isEmpty()) {
				CollaborationDbUtils.addSet(sets, params, "UPDATED_AT", CollaborationDbUtils.now());
				params.add(ownerId);
				params.add(ownerType);
				CollaborationDbUtils.update(conn, "UPDATE BRAIN_PROFILE SET " + String.join(", ", sets)
						+ " WHERE OWNER_ID = ? AND OWNER_TYPE = ?", params.toArray());
			}
			if (vips != null) {
				CollaborationDbUtils.update(conn,
						"UPDATE BRAIN_PERSON SET IS_VIP = ? WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND IS_VIP = ?",
						false, ownerId, ownerType, true);
				for (String personId : vips) {
					CollaborationDbUtils.update(conn,
							"UPDATE BRAIN_PERSON SET IS_VIP = ? WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND PERSON_ID = ?",
							true, ownerId, ownerType, personId);
				}
			}
		});
		return getProfile(ownerId, ownerType);
	}

	static final int MAX_WORK_CONTEXT_CHARS = 6000;

	// trimmed lines, blank ones dropped; empty means the owner left it to the assistant
	private static String cleanWorkContext(Object value) {
		String text = value == null ? "" : value.toString().lines().map(String::strip).filter(line -> !line.isEmpty())
				.collect(Collectors.joining("\n"));
		if (text.length() > MAX_WORK_CONTEXT_CHARS) {
			throw new IllegalArgumentException("Keep what you write about your work under " + MAX_WORK_CONTEXT_CHARS + " characters");
		}
		return text.isEmpty() ? null : text;
	}

	/** What the owner wrote about their work, or empty. */
	static String workContext(String ownerId, String ownerType) {
		String text = CollaborationDbUtils.queryOne("SELECT WORK_CONTEXT FROM BRAIN_PROFILE WHERE OWNER_ID = ? AND OWNER_TYPE = ?",
				rs -> CollaborationDbUtils.getString(rs, "WORK_CONTEXT"), ownerId, ownerType);
		return text == null ? "" : text.strip();
	}

	private static void ensureProfile(String ownerId, String ownerType, User user) {
		if (CollaborationDbUtils.exists("SELECT 1 FROM BRAIN_PROFILE WHERE OWNER_ID = ? AND OWNER_TYPE = ?", ownerId,
				ownerType)) {
			return;
		}
		AccessToken token = user.getAccessToken(user.getPrimaryLogin());
		// time zone comes from the browser (runPixel tz), so no MailboxSettings.Read is
		// needed
		CollaborationDbUtils.update(
				"INSERT INTO BRAIN_PROFILE (OWNER_ID, OWNER_TYPE, DISPLAY_NAME, EMAIL, TIMEZONE, ROLE_STATE, "
						+ "STYLE_STATE, UPDATED_AT) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
				ownerId, ownerType, token == null ? null : token.getName(), token == null ? null : token.getEmail(),
				user.getZoneId() == null ? null : user.getZoneId().getId(), LEARNED, LEARNED,
				CollaborationDbUtils.now());
	}

	private static Map<String, Object> mapProfile(ResultSet rs) throws SQLException {
		String roleState = CollaborationDbUtils.getString(rs, "ROLE_STATE");
		Map<String, Object> role = new LinkedHashMap<>();
		role.put("value", CollaborationDbUtils.getString(rs, "ROLE"));
		role.put("source", YOU.equals(roleState) ? YOU : LEARNED);
		String roleNote = CollaborationDbUtils.getString(rs, "ROLE_NOTE");
		if (roleNote != null) {
			role.put("note", roleNote);
		}

		// learned = suggested, confirmed = learned and accepted, you = typed by the
		// owner
		String styleState = CollaborationDbUtils.getString(rs, "STYLE_STATE");
		Map<String, Object> style = new LinkedHashMap<>();
		style.put("summary", CollaborationDbUtils.getString(rs, "STYLE_SUMMARY"));
		style.put("source", YOU.equals(styleState) ? YOU : LEARNED);
		style.put("confirmed", YOU.equals(styleState) || CONFIRMED.equals(styleState));
		style.put("examples",
				CollaborationDbUtils.parseList(CollaborationDbUtils.getString(rs, "STYLE_EXAMPLES_JSON")));
		style.put("variants", cleanVariants(
				CollaborationDbUtils.parseMap(CollaborationDbUtils.getString(rs, "STYLE_VARIANTS_JSON"))));
		String pending = CollaborationDbUtils.getString(rs, "STYLE_PENDING_JSON");
		if (pending != null && !pending.isBlank()) {
			style.put("pending", CollaborationDbUtils.parseMap(pending));
		}
		java.sql.Timestamp learnedAt = rs.getTimestamp("STYLE_LEARNED_AT");
		if (learnedAt != null) {
			style.put("learnedAt", learnedAt.toInstant().toString());
		}

		Map<String, Object> profile = new LinkedHashMap<>();
		profile.put("id", "me");
		profile.put("name", CollaborationDbUtils.getString(rs, "DISPLAY_NAME"));
		profile.put("email", CollaborationDbUtils.getString(rs, "EMAIL"));
		profile.put("org", CollaborationDbUtils.getString(rs, "ORG"));
		profile.put("role", role);
		profile.put("timezone", CollaborationDbUtils.getString(rs, "TIMEZONE"));
		profile.put("workingHours", CollaborationDbUtils.getString(rs, "WORKING_HOURS_JSON"));
		profile.put("style", style);
		profile.put("workContext", Objects.toString(CollaborationDbUtils.getString(rs, "WORK_CONTEXT"), ""));
		return profile;
	}

	/** The audiences a style variant can be written for. */
	static final List<String> AUDIENCES = List.of("internal", "external");
	static final int MAX_EXAMPLES = 5;
	static final int MAX_EXAMPLE_CHARS = 600;
	static final int MAX_SUMMARY_CHARS = 1500;

	private static boolean isEmpty(Object value) {
		return value == null || (value instanceof String text && text.isBlank())
				|| (value instanceof Map<?, ?> map && map.isEmpty());
	}

	// only short, non-blank strings, so a style can never smuggle in a large block
	static List<String> cleanExamples(Object value) {
		List<String> out = new ArrayList<>();
		if (value instanceof List<?> list) {
			for (Object item : list) {
				if (item instanceof String text && !text.isBlank() && out.size() < MAX_EXAMPLES) {
					String trimmed = text.strip();
					out.add(trimmed.length() > MAX_EXAMPLE_CHARS ? trimmed.substring(0, MAX_EXAMPLE_CHARS) : trimmed);
				}
			}
		}
		return out;
	}

	// {internal, external}, each {summary, examples}; a variant with no summary is dropped
	static Map<String, Object> cleanVariants(Object value) {
		Map<String, Object> out = new LinkedHashMap<>();
		if (!(value instanceof Map<?, ?> map)) {
			return out;
		}
		for (String audience : AUDIENCES) {
			if (!(map.get(audience) instanceof Map<?, ?> variant)) {
				continue;
			}
			String summary = variant.get("summary") instanceof String text ? text.strip() : "";
			if (summary.isEmpty()) {
				continue;
			}
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("summary",
					summary.length() > MAX_SUMMARY_CHARS ? summary.substring(0, MAX_SUMMARY_CHARS) : summary);
			entry.put("examples", cleanExamples(variant.get("examples")));
			out.put(audience, entry);
		}
		return out;
	}

	private static List<String> getVipIds(String ownerId, String ownerType) {
		return CollaborationDbUtils
				.query("SELECT PERSON_ID FROM BRAIN_PERSON WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND IS_VIP = ? "
						+ "ORDER BY PERSON_ID", rs -> rs.getString("PERSON_ID"), ownerId, ownerType, true);
	}

	// ---- settings ----

	public static Map<String, Object> getSettings(User user) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		Map<String, Object> settings = getSettings(owner.getValue0(), owner.getValue1());
		// read-only: the platform agent behind each thread's assistant, when this user
		// can use it
		settings.put("assistantAgent", CollaborationUtils.threadAgent(user));
		// read-only: whether an admin turned Digital Twin avatars on and set their image model
		settings.put("avatarGeneration", WorkTwinAvatar.available());
		settings.put("personaMaxActive", PersonaLimits.maxActive());
		// Existing characters remain available even when new generation is turned off.
		settings.put("twinStudio", true);
		// read-only: whether this deployment's Microsoft sign in asks for the scope a
		// meeting transcript is read with, so a page offers one only where it can be read
		settings.put("meetingTranscripts", CollaborationAgentTools.transcriptsRequested());
		settings.put("webSearchEnabled", Utility.isWebSearchEnabled());
		settings.put("digitalTwinMcpApps", CollaborationUtils.mainTwinMcpApps(user));
		// read-only here (WorkSaveMainTwin changes it): the user's own Digital Twin, which is that agent under
		// the name and picture they chose. The web reads these settings in its first load, where one failed
		// statement fails all of it, so a twin that cannot be read is left out
		try {
			settings.put("mainTwin", WorkMainTwin.get(user));
		} catch (RuntimeException e) {
			classLogger.warn("Could not read the user's own Digital Twin for their settings", e);
		}
		return settings;
	}

	// creates the row with FILE_AT 85 / ASK_AT 40 on first read
	public static Map<String, Object> getSettings(String ownerId, String ownerType) {
		ensureSettings(ownerId, ownerType);
		Map<String, Object> settings = CollaborationDbUtils.queryOne(
				"SELECT FILE_AT, ASK_AT, VERSION, MEMORY_USE, MEMORY_LEARN, DRAFT_FOLDER_ID, DRAFT_FOLDER_NAME, "
						+ "DRAFT_FONT, DRAFT_FONT_SIZE, DRAFT_SIGNATURE_HTML, DRAFT_SIGNATURE_ON, "
						+ "ASSISTANT_SKILLS_JSON, SYNC_EVERY_MINUTES, TOPIC_WATCH_HOURS, WORK_CLOSE_ACROSS, "
						+ "TWIN_CHECK_HOURS FROM BRAIN_SETTINGS WHERE OWNER_ID = ? AND OWNER_TYPE = ?",
				rs -> {
					Map<String, Object> row = new LinkedHashMap<>();
					// blank when drafts stay in the mailbox's Drafts
					String folderId = CollaborationDbUtils.getString(rs, "DRAFT_FOLDER_ID");
					row.put("draftFolderId", folderId == null ? "" : folderId);
					String folderName = CollaborationDbUtils.getString(rs, "DRAFT_FOLDER_NAME");
					row.put("draftFolderName", folderName == null ? "" : folderName);
					String font = CollaborationDbUtils.getString(rs, "DRAFT_FONT");
					row.put("draftFont", font == null || font.isEmpty() ? BrainDraftFormat.DEFAULT_FONT : font);
					Integer fontSize = CollaborationDbUtils.getInteger(rs, "DRAFT_FONT_SIZE");
					row.put("draftFontSize", fontSize == null ? BrainDraftFormat.DEFAULT_SIZE : fontSize);
					String signature = CollaborationDbUtils.getString(rs, "DRAFT_SIGNATURE_HTML");
					row.put("draftSignatureHtml", signature == null ? "" : signature);
					row.put("draftSignatureOn",
							!Boolean.FALSE.equals(CollaborationDbUtils.getBoolean(rs, "DRAFT_SIGNATURE_ON")));
					// read-only: one platform classifier (RDF_Map)
					row.put("classifierEngineId", BrainThreadClassifier.platformEngine());
					row.put("fileAt", CollaborationDbUtils.getInteger(rs, "FILE_AT"));
					row.put("askAt", CollaborationDbUtils.getInteger(rs, "ASK_AT"));
					row.put("version", CollaborationDbUtils.getInteger(rs, "VERSION"));
					Map<String, Object> memory = new LinkedHashMap<>();
					memory.put("use", !Boolean.FALSE.equals(CollaborationDbUtils.getBoolean(rs, "MEMORY_USE")));
					memory.put("learn", !Boolean.FALSE.equals(CollaborationDbUtils.getBoolean(rs, "MEMORY_LEARN")));
					row.put("memory", memory);
					row.put("assistantSkills", skillIds(CollaborationDbUtils.getString(rs, "ASSISTANT_SKILLS_JSON")));
					Integer syncEvery = CollaborationDbUtils.getInteger(rs, "SYNC_EVERY_MINUTES");
					row.put("syncEveryMinutes", syncEvery == null ? DEFAULT_SYNC_EVERY_MINUTES : syncEvery);
					// what applies now: the owner's choice, or the instance's until they make one
					Integer watch = CollaborationDbUtils.getInteger(rs, "TOPIC_WATCH_HOURS");
					row.put("newTopicsEveryHours", watch == null ? (int) BrainTopicSuggest.instanceEveryHours() : watch.intValue());
					Boolean across = CollaborationDbUtils.getBoolean(rs, "WORK_CLOSE_ACROSS");
					row.put("closeAcrossThreads", across == null ? WorkReconcile.instanceClosesAcross() : across);
					Integer twinCheck = CollaborationDbUtils.getInteger(rs, "TWIN_CHECK_HOURS");
					row.put("twinCheckEveryHours",
							twinCheck == null ? WorkTwinUpdates.DEFAULT_EVERY_HOURS : twinCheck.intValue());
					return row;
				}, ownerId, ownerType);
		settings.put("sourcesJson", CollaborationSourceUtils.getSourcesEnabled(ownerId, ownerType));
		settings.put("brainEnabled", CollaborationUtils.brainEnabled());
		return settings;
	}

	/** Minutes between the owner's scheduled syncs, 0 when they turned it off; the default before they choose. */
	static int syncEveryMinutes(String ownerId, String ownerType) {
		Integer minutes = CollaborationDbUtils.queryOne("SELECT SYNC_EVERY_MINUTES FROM BRAIN_SETTINGS WHERE OWNER_ID = ? "
				+ "AND OWNER_TYPE = ?", rs -> CollaborationDbUtils.getInteger(rs, "SYNC_EVERY_MINUTES"), ownerId, ownerType);
		return minutes == null ? DEFAULT_SYNC_EVERY_MINUTES : minutes;
	}

	// partial Settings; a version, when sent, must match or the save is refused
	@SuppressWarnings("unchecked")
	public static Map<String, Object> saveSettings(User user, Map<String, Object> changes) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		Map<String, Object> current = getSettings(ownerId, ownerType);
		int currentVersion = (Integer) current.get("version");
		if (changes.containsKey("version")
				&& CollaborationDbUtils.toInt(changes.get("version"), "version") != currentVersion) {
			throw new IllegalArgumentException("Settings were changed elsewhere; reload and try again");
		}

		int fileAt = changes.containsKey("fileAt") ? CollaborationDbUtils.toInt(changes.get("fileAt"), "fileAt")
				: (Integer) current.get("fileAt");
		int askAt = changes.containsKey("askAt") ? CollaborationDbUtils.toInt(changes.get("askAt"), "askAt")
				: (Integer) current.get("askAt");
		if (askAt < 0 || fileAt > 100 || askAt >= fileAt) {
			throw new IllegalArgumentException("Bands must satisfy 0 <= askAt < fileAt <= 100");
		}
		Map<String, Object> sources = changes.get("sourcesJson") instanceof Map
				? (Map<String, Object>) changes.get("sourcesJson")
				: Collections.emptyMap();
		for (String source : sources.keySet()) {
			if (!CollaborationSourceUtils.isKnownSource(source)) {
				throw new IllegalArgumentException("Unknown source: " + source);
			}
		}

		List<String> sets = new ArrayList<>();
		List<Object> params = new ArrayList<>();
		CollaborationDbUtils.addSet(sets, params, "FILE_AT", fileAt);
		CollaborationDbUtils.addSet(sets, params, "ASK_AT", askAt);
		if (changes.get("memory") instanceof Map) {
			Map<String, Object> memory = (Map<String, Object>) changes.get("memory");
			if (memory.containsKey("use")) {
				CollaborationDbUtils.addSet(sets, params, "MEMORY_USE", isTrue(memory.get("use")));
			}
			if (memory.containsKey("learn")) {
				CollaborationDbUtils.addSet(sets, params, "MEMORY_LEARN", isTrue(memory.get("learn")));
			}
		}
		if (changes.containsKey("draftFolderId") || changes.containsKey("draftFolderName")) {
			// the id picks the folder; a blank id puts drafts back in Drafts
			String folderId = trimToNull(changes.get("draftFolderId"));
			String folderName = trimToNull(changes.get("draftFolderName"));
			if (folderId != null && (folderId.length() > 255 || (folderName != null && folderName.length() > 255))) {
				throw new IllegalArgumentException("The folder id or name is too long");
			}
			CollaborationDbUtils.addSet(sets, params, "DRAFT_FOLDER_ID", folderId);
			CollaborationDbUtils.addSet(sets, params, "DRAFT_FOLDER_NAME", folderId == null ? null : folderName);
		}
		if (changes.containsKey("draftFont")) {
			String font = trimToNull(changes.get("draftFont"));
			if (font != null && !BrainDraftFormat.validFont(font)) {
				throw new IllegalArgumentException("Choose a font name of letters, digits and spaces");
			}
			// a clear is "", not NULL, which Learn my style would fill again
			CollaborationDbUtils.addSet(sets, params, "DRAFT_FONT", font == null ? "" : font);
		}
		if (changes.containsKey("draftFontSize")) {
			int size = CollaborationDbUtils.toInt(changes.get("draftFontSize"), "draftFontSize");
			if (size < BrainDraftFormat.MIN_SIZE || size > BrainDraftFormat.MAX_SIZE) {
				throw new IllegalArgumentException("draftFontSize must be " + BrainDraftFormat.MIN_SIZE + " to "
						+ BrainDraftFormat.MAX_SIZE);
			}
			CollaborationDbUtils.addSet(sets, params, "DRAFT_FONT_SIZE", size);
		}
		if (changes.containsKey("draftSignatureOn")) {
			CollaborationDbUtils.addSet(sets, params, "DRAFT_SIGNATURE_ON", isTrue(changes.get("draftSignatureOn")));
		}
		if (changes.containsKey("draftSignatureHtml")) {
			// cleaned like a learned one; blank removes it, as "" for the same reason as the font
			String signature = BrainDraftFormat.clean(trimToNull(changes.get("draftSignatureHtml")));
			CollaborationDbUtils.addSet(sets, params, "DRAFT_SIGNATURE_HTML", signature == null ? "" : signature);
		}
		if (changes.containsKey("syncEveryMinutes")) {
			int minutes = CollaborationDbUtils.toInt(changes.get("syncEveryMinutes"), "syncEveryMinutes");
			if (!SYNC_EVERY_MINUTES.contains(minutes)) {
				throw new IllegalArgumentException("syncEveryMinutes must be one of " + SYNC_EVERY_MINUTES);
			}
			CollaborationDbUtils.addSet(sets, params, "SYNC_EVERY_MINUTES", minutes);
		}
		if (changes.containsKey("newTopicsEveryHours")) {
			int hours = CollaborationDbUtils.toInt(changes.get("newTopicsEveryHours"), "newTopicsEveryHours");
			if (!NEW_TOPICS_EVERY_HOURS.contains(hours)) {
				throw new IllegalArgumentException("newTopicsEveryHours must be one of " + NEW_TOPICS_EVERY_HOURS);
			}
			CollaborationDbUtils.addSet(sets, params, "TOPIC_WATCH_HOURS", hours);
		}
		if (changes.containsKey("twinCheckEveryHours")) {
			int hours = CollaborationDbUtils.toInt(changes.get("twinCheckEveryHours"), "twinCheckEveryHours");
			if (!TWIN_CHECK_EVERY_HOURS.contains(hours)) {
				throw new IllegalArgumentException("twinCheckEveryHours must be one of " + TWIN_CHECK_EVERY_HOURS);
			}
			CollaborationDbUtils.addSet(sets, params, "TWIN_CHECK_HOURS", hours);
		}
		if (changes.containsKey("closeAcrossThreads")) {
			if (!(changes.get("closeAcrossThreads") instanceof Boolean across)) {
				throw new IllegalArgumentException("closeAcrossThreads must be true or false");
			}
			CollaborationDbUtils.addSet(sets, params, "WORK_CLOSE_ACROSS", across);
		}
		if (changes.containsKey("assistantSkills")) {
			if (!(changes.get("assistantSkills") instanceof List<?> skills)) {
				throw new IllegalArgumentException("assistantSkills must be a list of skill ids");
			}
			CollaborationDbUtils.addSet(sets, params, "ASSISTANT_SKILLS_JSON",
					CollaborationDbUtils.toJson(CollaborationSkills.requireMine(user, skills)));
		}
		CollaborationDbUtils.addSet(sets, params, "VERSION", currentVersion + 1);
		CollaborationDbUtils.addSet(sets, params, "UPDATED_AT", CollaborationDbUtils.now());
		params.add(ownerId);
		params.add(ownerType);
		params.add(currentVersion);
		int updated = CollaborationDbUtils.update("UPDATE BRAIN_SETTINGS SET " + String.join(", ", sets)
				+ " WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND VERSION = ?", params.toArray());
		if (updated == 0) {
			throw new IllegalArgumentException("Settings were changed elsewhere; reload and try again");
		}
		Map<String, Boolean> wasEnabled = CollaborationSourceUtils.getSourcesEnabled(ownerId, ownerType);
		boolean turnedOn = false;
		for (Map.Entry<String, Object> source : sources.entrySet()) {
			boolean on = Boolean.TRUE.equals(source.getValue());
			CollaborationSourceUtils.setSourceEnabled(ownerId, ownerType, source.getKey(), on);
			// calendar is read live; only mail and Teams are pulled in by the sync
			turnedOn |= on && !Boolean.TRUE.equals(wasEnabled.get(source.getKey()))
					&& !"calendar".equals(source.getKey());
		}
		if (CollaborationUtils.brainEnabled() && turnedOn && BrainSync.lastRun(ownerId, ownerType) != null) {
			// pull in what was missed (or Teams' first window) now instead of at the next check
			try {
				BrainSync.start(user);
			} catch (RuntimeException e) {
				classLogger.warn("Sync after turning a source on did not start: {}", e.getMessage());
			}
		}
		return getSettings(ownerId, ownerType);
	}

	/**
	 * The Outlook folder id the user keeps drafts in, or null for their own Drafts. Read only: it
	 * creates nothing and answers null when Collaboration is off or the user has no settings yet.
	 */
	public static String draftFolderId(User user) {
		try {
			if (user == null || !Utility.isCollaborationDatabaseEnabled() || !CollaborationDbUtils.isInitalized()) {
				return null;
			}
			Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
			return CollaborationDbUtils.queryOne(
					"SELECT DRAFT_FOLDER_ID FROM BRAIN_SETTINGS WHERE OWNER_ID = ? AND OWNER_TYPE = ?",
					rs -> trimToNull(CollaborationDbUtils.getString(rs, "DRAFT_FOLDER_ID")), owner.getValue0(),
					owner.getValue1());
		} catch (Exception e) {
			// a draft still gets saved, in Drafts, when the setting cannot be read
			classLogger.warn("Could not read the draft folder setting: {}", e.getMessage());
			return null;
		}
	}

	/** Skill ids the owner turned on for their assistant; empty when Collaboration is off or nothing is set. */
	public static List<String> assistantSkills(User user) {
		try {
			if (user == null || !Utility.isCollaborationDatabaseEnabled() || !CollaborationDbUtils.isInitalized()) {
				return List.of();
			}
			Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
			List<String> ids = CollaborationDbUtils.queryOne(
					"SELECT ASSISTANT_SKILLS_JSON FROM BRAIN_SETTINGS WHERE OWNER_ID = ? AND OWNER_TYPE = ?",
					rs -> skillIds(CollaborationDbUtils.getString(rs, "ASSISTANT_SKILLS_JSON")), owner.getValue0(),
					owner.getValue1());
			return ids == null ? List.of() : ids;
		} catch (Exception e) {
			// the chat still runs, without the owner's skills, when the setting cannot be read
			classLogger.warn("Could not read the assistant skills setting: {}", e.getMessage());
			return List.of();
		}
	}

	private static List<String> skillIds(String json) {
		List<String> ids = new ArrayList<>();
		if (json != null && !json.isBlank()) {
			for (Object id : CollaborationDbUtils.parseList(json)) {
				ids.add(String.valueOf(id));
			}
		}
		return ids;
	}

	private static String trimToNull(Object value) {
		if (value == null) {
			return null;
		}
		String text = String.valueOf(value).trim();
		return text.isEmpty() ? null : text;
	}

	/** Memories are recalled and the assistant gets its memory tools; on unless the owner turned it off. */
	static boolean usesMemory(String ownerId, String ownerType) {
		return !Boolean.FALSE.equals(memorySetting(ownerId, ownerType, "MEMORY_USE"));
	}

	/** Chats are reviewed in the background for memories to save; also needs memory itself to be on. */
	static boolean learnsMemory(String ownerId, String ownerType) {
		return usesMemory(ownerId, ownerType)
				&& !Boolean.FALSE.equals(memorySetting(ownerId, ownerType, "MEMORY_LEARN"));
	}

	private static Boolean memorySetting(String ownerId, String ownerType, String column) {
		return CollaborationDbUtils.queryOne("SELECT " + column + " FROM BRAIN_SETTINGS WHERE OWNER_ID = ? "
				+ "AND OWNER_TYPE = ?", rs -> CollaborationDbUtils.getBoolean(rs, column), ownerId, ownerType);
	}

	// pixel booleans arrive as Boolean or text
	private static boolean isTrue(Object value) {
		return value instanceof Boolean b ? b : Boolean.parseBoolean(String.valueOf(value).trim());
	}

	private static void ensureSettings(String ownerId, String ownerType) {
		if (CollaborationDbUtils.exists("SELECT 1 FROM BRAIN_SETTINGS WHERE OWNER_ID = ? AND OWNER_TYPE = ?", ownerId,
				ownerType)) {
			return;
		}
		CollaborationDbUtils.update(
				"INSERT INTO BRAIN_SETTINGS (OWNER_ID, OWNER_TYPE, FILE_AT, ASK_AT, VERSION, UPDATED_AT) "
						+ "VALUES (?, ?, ?, ?, ?, ?)",
				ownerId, ownerType, DEFAULT_FILE_AT, DEFAULT_ASK_AT, 1, CollaborationDbUtils.now());
	}
}
