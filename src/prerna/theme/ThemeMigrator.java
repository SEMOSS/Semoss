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
package prerna.theme;

import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;

import prerna.collaboration.CollaborationBrand;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

/**
 * Rewrites every saved admin theme ({@code ADMIN_THEME.THEME_MAP}) to version 3,
 * {@code {"version":3,"client":{},"playground":{},"collaboration":{}}}, which is the only
 * shape the UI and the theme readers understand. It runs once per start, before
 * {@link ThemeSeeder}, so the UI keeps no code for older themes.
 * <p>
 * The shapes it meets:
 * <ul>
 * <li>No {@code version}: the original theme, with the client's keys at the root beside
 * BI's, a {@code playground} block and a {@code collaboration} block. Each key moves to
 * its version 3 place; the keys version 3 has no place for are dropped and logged.</li>
 * <li>{@code version} 1 or 2: drafts of version 3 from December 2026, saved in the
 * version 3 shape, so they are only stamped 3.</li>
 * <li>{@code version} 3: left alone, which makes the pass idempotent.</li>
 * </ul>
 * Before a row is rewritten, its stored text is copied to
 * {@code <baseFolder>/theme-backups/<id>-v<version>.json}. The name and {@code IS_ACTIVE}
 * are never changed. A row that fails is logged and left as it was, and the next start
 * tries it again.
 */
public final class ThemeMigrator {

	private static final Logger classLogger = LogManager.getLogger(ThemeMigrator.class);

	/** The version every theme is written with. */
	static final int VERSION = 3;

	static final String BACKUP_FOLDER = "theme-backups";

	// BI's keys at the root of an original theme; BI (webapps/bi) has no version 3 reader
	private static final List<String> BI_KEYS = List.of("homeIntroObj", "helpDropdown", "materialTheme",
			"homeLeftNavItems", "loginImage", "homeIntroImage", "backgroundImage", "backgroundImageOpacity",
			"visualizationColorPalette", "visualizationBackgroundColor", "cookiePolicyMessageReact", "loginCenterHTML",
			"loginAndSignupTextCustomHtml");
	private static final Pattern BI_PREFIXED = Pattern.compile("(backgroundImage|visualization).*|is[A-Z]\\w*Url");

	// the client's bundled logos (packages/client/src/assets/logo.svg and logo-light.svg),
	// which Vite inlined as data URIs or served as hashed assets; saving them meant "no logo"
	private static final List<String> BUNDLED_LOGO_PATHS = List.of("M3.97336 10.9854V15.5672H6.53422",
			"M2.70069 6.95113V10.0654H4.44131");
	private static final Pattern BUNDLED_LOGO_ASSET = Pattern.compile("(^|.*/)assets/logo(-light)?-[\\w-]+\\.svg");

	// the playground's original top-level booleans, which an explicit featureFlags value overrides
	private static final List<String> LEGACY_PLAYGROUND_FLAGS = List.of("hideToolsInIframe", "enableKnowledgeMCP",
			"allowEmbeddingOptions", "showPlatformLinks");
	private static final List<String> AGENT_MODE_FLAGS = List.of("agentModeOnly", "modeFollowsAgent",
			"enableAgentHarness");

	private static final List<String> EMAIL_KEYS = List.of("header", "headerAccent", "preparedBy", "font",
			"headerBackground", "headerText", "headerMuted", "accent", "text", "muted", "line", "fill", "link");

	private static final Pattern UNSAFE_FILE_CHARS = Pattern.compile("[^A-Za-z0-9._-]");

	private ThemeMigrator() {

	}

	/** A theme rewritten to version 3, with every original key it had no place for. */
	record Migration(JsonObject theme, int fromVersion, List<String> dropped) {
	}

	/**
	 * Migrates every saved theme that is not version 3. A failure is logged and never
	 * stops startup.
	 */
	public static void migrateAll() {
		IRDBMSEngine themeDb = SystemEngineRegistry.getThemesDb();
		if (themeDb == null) {
			return;
		}
		String baseFolder = Utility.getBaseFolder();
		if (StringUtils.isBlank(baseFolder)) {
			classLogger.warn("No base folder is set, so no theme was migrated: a theme is never rewritten without a backup");
			return;
		}
		try {
			if (migrateAll(themeDb, Path.of(baseFolder, BACKUP_FOLDER)) > 0) {
				// a migrated theme may be the active one
				PlaygroundThemeUtils.refreshCacheFromActiveTheme();
				CollaborationBrand.refresh();
			}
		} catch (Exception e) {
			classLogger.error("Failed to migrate the saved themes to version " + VERSION, e);
		}
	}

	/**
	 * Migrates every row of {@code ADMIN_THEME} that is not version 3, each in its own
	 * write after its backup is saved.
	 *
	 * @param themeDb      the theme database
	 * @param backupFolder where each original is copied first
	 * @return the number of rows rewritten
	 * @throws Exception when the rows cannot be read; a row that fails is logged and skipped
	 */
	static int migrateAll(IRDBMSEngine themeDb, Path backupFolder) throws Exception {
		List<String[]> rows = QueryExecutionUtility.queryList(themeDb, "SELECT ID, THEME_MAP FROM ADMIN_THEME",
				QueryExecutionUtility.NO_PARAMETERS, result -> new String[] { result.getString(1), result.getString(2) });
		int migrated = 0;
		for (String[] row : rows) {
			String id = row[0];
			try {
				Migration migration = migrate(row[1]);
				if (migration == null) {
					continue;
				}
				backup(backupFolder, id, migration.fromVersion(), row[1]);
				String map = migration.theme().toString();
				QueryExecutionUtility.executeUpdate(themeDb, "UPDATE ADMIN_THEME SET THEME_MAP=? WHERE ID=?", ps -> {
					themeDb.getQueryUtil().setNullableLargeText(ps, 1, map);
					ps.setString(2, id);
				});
				migrated++;
				classLogger.info("Migrated theme {} from version {} to version {}", Utility.cleanLogString(id),
						migration.fromVersion(), VERSION);
				if (!migration.dropped().isEmpty()) {
					classLogger.warn("Theme {} dropped keys version {} has no place for: {}", Utility.cleanLogString(id),
							VERSION, Utility.cleanLogString(String.join(", ", migration.dropped())));
				}
			} catch (Exception e) {
				classLogger.error("Failed to migrate theme " + Utility.cleanLogString(id) + "; it is left as it was", e);
			}
		}
		return migrated;
	}

	/**
	 * Builds the version 3 theme for a stored {@code THEME_MAP}.
	 *
	 * @param themeMap the stored text, which some servers encoded twice
	 * @return the migration; null when the text is blank or already version 3
	 * @throws IllegalArgumentException when the text is not a theme object, or has a
	 *                                  version this class does not know
	 */
	static Migration migrate(String themeMap) {
		JsonObject theme = parse(themeMap);
		if (theme == null) {
			return null;
		}
		JsonElement version = theme.get("version");
		if (version == null || version.isJsonNull()) {
			List<String> dropped = new ArrayList<>();
			return new Migration(fromOriginal(theme, dropped), 1, dropped);
		}
		int number = version.isJsonPrimitive() && version.getAsJsonPrimitive().isNumber() ? version.getAsInt() : -1;
		if (number == VERSION) {
			return null;
		}
		if (number == 1 || number == 2) {
			// a draft of version 3, saved in its shape
			JsonObject stamped = new JsonObject();
			stamped.addProperty("version", VERSION);
			theme.entrySet().stream().filter(entry -> !entry.getKey().equals("version"))
					.forEach(entry -> stamped.add(entry.getKey(), entry.getValue()));
			return new Migration(stamped, number, List.of());
		}
		throw new IllegalArgumentException("Unknown theme version " + version);
	}

	/**
	 * Reads a stored {@code THEME_MAP}, decoding it a second time when it was saved as a
	 * JSON string of JSON.
	 *
	 * @return the theme; null when the text is blank or JSON null
	 */
	static JsonObject parse(String themeMap) {
		if (StringUtils.isBlank(themeMap)) {
			return null;
		}
		JsonElement theme = JsonParser.parseString(themeMap);
		if (theme.isJsonPrimitive() && theme.getAsJsonPrimitive().isString()) {
			theme = JsonParser.parseString(theme.getAsString());
		}
		if (theme.isJsonNull()) {
			return null;
		}
		if (!theme.isJsonObject()) {
			throw new IllegalArgumentException("The theme is not a JSON object");
		}
		return theme.getAsJsonObject();
	}

	private static void backup(Path folder, String id, int fromVersion, String themeMap) throws IOException {
		Files.createDirectories(folder);
		String name = UNSAFE_FILE_CHARS.matcher(StringUtils.defaultString(id)).replaceAll("_") + "-v" + fromVersion;
		byte[] content = themeMap.getBytes(StandardCharsets.UTF_8);
		Path file = folder.resolve(name + ".json");
		try {
			Files.write(file, content, StandardOpenOption.CREATE_NEW);
		} catch (FileAlreadyExistsException e) {
			// an earlier start saved this backup but failed to write the row; keep both
			// unless they are the same
			if (!Arrays.equals(Files.readAllBytes(file), content)) {
				Files.write(folder.resolve(name + "-" + System.currentTimeMillis() + ".json"), content,
						StandardOpenOption.CREATE_NEW);
			}
		}
	}

	/** Moves an original theme (no {@code version}) to version 3. */
	static JsonObject fromOriginal(JsonObject original, List<String> dropped) {
		Source root = new Source(original, "", dropped);
		JsonObject theme = new JsonObject();
		theme.addProperty("version", VERSION);
		for (String key : original.keySet()) {
			if (BI_KEYS.contains(key) || BI_PREFIXED.matcher(key).matches()) {
				root.drop(key);
			}
		}
		JsonObject client = client(root);
		JsonObject playground = playground(root.child("playground"));
		JsonObject collaboration = collaboration(root.child("collaboration"));
		addIfNotEmpty(theme, "client", client);
		addIfNotEmpty(theme, "playground", playground);
		addIfNotEmpty(theme, "collaboration", collaboration);
		root.finish();
		return theme;
	}

	private static JsonObject client(Source root) {
		JsonObject client = new JsonObject();
		String name = root.text("name");
		put(client, "brand.name", name);
		String navName = root.text("landingPageName");
		if (navName != null && !navName.equals(name)) {
			put(client, "brand.navName", navName);
		}
		put(client, "brand.logo", customLogo(root, "logo"));
		put(client, "brand.logoDark", customLogo(root, "logoLight"));
		put(client, "featureFlags.showNameWithLogo", root.bool("includeNameWithLogo"));
		Source flags = root.child("featureFlags");
		put(client, "featureFlags.enableDarkMode", flags.bool("enableDarkMode"));
		put(client, "html.cookieBanner", root.text("cookiePolicyBannerReact"));
		put(client, "html.cookieModalHeader", root.text("cookiePolicyModalHeaderReact"));
		put(client, "html.cookieModalBody", root.text("cookiePolicyModalBodyReact"));
		put(client, "html.cookieNoticePage", root.text("cookiePolicyNoticePage"));
		put(client, "html.privacyNoticePage", root.text("privacyNoticePage"));
		put(client, "html.termsHeader", root.text("termsHeaderReact"));
		put(client, "html.terms", root.text("termsReact"));
		put(client, "cookies.policies", cookiePolicies(root));
		put(client, "help.links", helpLinks(root));
		root.drop("loginHeroImage");
		root.drop("loginHeroImageDark");
		return client;
	}

	/** A client logo, unless it is the client's own bundled logo, which version 3 leaves empty. */
	private static String customLogo(Source root, String key) {
		String logo = root.text(key);
		if (logo == null || isBundledLogo(logo)) {
			return null;
		}
		return logo;
	}

	static boolean isBundledLogo(String logo) {
		if (BUNDLED_LOGO_ASSET.matcher(logo).matches()) {
			return true;
		}
		if (!logo.startsWith("data:image/svg+xml")) {
			return false;
		}
		String data = logo.substring(logo.indexOf(',') + 1);
		String svg;
		try {
			svg = logo.substring(0, logo.indexOf(',')).endsWith(";base64")
					? new String(Base64.getDecoder().decode(data), StandardCharsets.UTF_8)
					: URLDecoder.decode(data, StandardCharsets.UTF_8);
		} catch (IllegalArgumentException e) {
			return false;
		}
		return BUNDLED_LOGO_PATHS.stream().anyMatch(svg::contains);
	}

	/** The cookie policies in {@code cookiePolicyOrderReact}'s order, the only ones the client showed. */
	private static JsonArray cookiePolicies(Source root) {
		JsonElement orderElem = root.take("cookiePolicyOrderReact");
		Source policies = root.child("cookiePoliciesReact");
		List<String> order = new ArrayList<>();
		if (orderElem != null && orderElem.isJsonArray()) {
			orderElem.getAsJsonArray().forEach(name -> order.add(textOf(name)));
		} else if (orderElem != null && orderElem.isJsonObject()) {
			// saved as an index-keyed record, which JavaScript read in index order
			JsonObject byKey = orderElem.getAsJsonObject();
			List<String> keys = new ArrayList<>(byKey.keySet());
			if (keys.stream().allMatch(StringUtils::isNumeric)) {
				keys.sort((a, b) -> new java.math.BigInteger(a).compareTo(new java.math.BigInteger(b)));
			}
			keys.forEach(key -> order.add(textOf(byKey.get(key))));
		} else if (orderElem != null) {
			root.dropped.add("cookiePolicyOrderReact");
		}
		JsonArray list = new JsonArray();
		for (String name : order) {
			String html = name == null ? null : policies.text(name);
			if (html == null) {
				continue;
			}
			JsonObject policy = new JsonObject();
			policy.addProperty("name", name);
			policy.addProperty("html", html);
			list.add(policy);
		}
		return list.isEmpty() ? null : list;
	}

	/** The help menu's links in {@code helpBannerOrder}'s order. */
	private static JsonArray helpLinks(Source root) {
		JsonElement orderElem = root.take("helpBannerOrder");
		Source values = root.child("helpBannerValues");
		JsonArray links = new JsonArray();
		if (orderElem != null && orderElem.isJsonArray()) {
			for (JsonElement keyElem : orderElem.getAsJsonArray()) {
				String key = textOf(keyElem);
				// the client never showed the tutorials entry
				if (key == null || key.equals("tutorials")) {
					continue;
				}
				Source value = values.child(key);
				String label = value.text("label");
				String url = value.text("src");
				Boolean disabled = value.bool("disabled");
				if (label == null && url == null) {
					continue;
				}
				JsonObject link = new JsonObject();
				link.addProperty("label", StringUtils.defaultString(label));
				link.addProperty("url", StringUtils.defaultString(url));
				link.addProperty("disabled", Boolean.TRUE.equals(disabled));
				links.add(link);
			}
		} else if (orderElem != null) {
			root.dropped.add("helpBannerOrder");
		}
		return links.isEmpty() ? null : links;
	}

	private static JsonObject playground(Source pg) {
		JsonObject out = new JsonObject();
		put(out, "brand.name", pg.text("name"));
		Source images = pg.child("images");
		put(out, "brand.logo", preferred(images, "app", "logo"));
		put(out, "brand.logoDark", preferred(images, "appDark", "logoDark"));
		put(out, "brand.favicon", images.text("tabIcon"));
		put(out, "background.image", images.text("login"));
		put(out, "background.imageDark", images.text("loginDark"));
		for (String key : List.of("landing", "landingDark", "workspace", "workspaceDark", "error", "errorDark")) {
			put(out, "background.illustrations." + key, images.text(key));
		}
		Source variables = pg.child("variables");
		Map<String, String> tokens = new LinkedHashMap<>();
		tokens.put("background", variables.text("backgroundColor"));
		tokens.put("primary", variables.text("primaryColor"));
		tokens.put("secondary", variables.text("secondaryColor"));
		// the original applied these colours in light and dark mode alike
		tokens.forEach((token, value) -> {
			put(out, "tokens.light." + token, value);
			put(out, "tokens.dark." + token, value);
		});
		for (String key : List.of("banner", "description", "fileDragDisclaimer", "footer", "landing", "altLanding")) {
			put(out, "html." + key, pg.text(key));
		}
		put(out, "home.altLandingKey", pg.text("altLandingKey"));
		Source sidebar = pg.child("sidebar");
		put(out, "navigation.expandedByDefault", sidebar.bool("expandedByDefault"));
		put(out, "navigation.chatHistoryDate", sidebar.bool("chatHistoryDate"));
		put(out, "navigation.headerItems", sidebar.array("headerItems"));
		put(out, "navigation.footerItems", sidebar.array("footerItems"));
		put(out, "navigation.tour", pg.object("tour"));
		put(out, "announcement", pg.object("dialog"));
		put(out, "chat.defaults", pg.object("defaultRoomSettings"));
		put(out, "chat.toolAutoExecutionLimit", pg.number("toolAutoExecutionLimit"));
		put(out, "chat.allowedFileTypes", pg.array("allowedFileTypes"));
		put(out, "chat.allowedUrlPrefixes", pg.array("allowedUrlPrefixes"));
		put(out, "chat.defaultTools", pg.array("defaultTools"));
		put(out, "chat.gracefulErrors", pg.array("gracefulErrors"));
		put(out, "chat.compactionStrategy", pg.text("defaultCompactionStrategy"));
		put(out, "chat.globalSystemPrompt", pg.text("globalSystemPrompt"));
		put(out, "chat.systemPromptVars", pg.object("systemPromptVars"));
		// the server read hide_system_messages first
		Boolean hideSnake = pg.bool("hide_system_messages");
		Boolean hideCamel = pg.bool("hideSystemMessages");
		put(out, "chat.hideSystemMessages", hideSnake != null ? hideSnake : hideCamel);
		put(out, "chat.preChatTool", pg.object("preChatTool"));
		put(out, "knowledge.defaultEmbedderId", pg.text("defaultEmbedderId"));
		put(out, "connectors", pg.object("connectors"));

		JsonObject flags = new JsonObject();
		for (String key : LEGACY_PLAYGROUND_FLAGS) {
			Boolean value = pg.bool(key);
			if (value != null) {
				flags.addProperty(key, value);
			}
		}
		Source featureFlags = pg.child("featureFlags");
		put(out, "chat.agentMode", agentMode(featureFlags));
		for (String key : featureFlags.obj.keySet()) {
			if (AGENT_MODE_FLAGS.contains(key)) {
				continue;
			}
			Boolean value = featureFlags.bool(key);
			if (value != null) {
				flags.addProperty(key, value);
			}
		}
		addIfNotEmpty(out, "featureFlags", flags);

		// looks version 3 has no place for
		pg.drop("bannerBackgroundColor");
		pg.drop("bannerTextColor");
		pg.drop("overrides");
		return out;
	}

	/** The one agent mode the original's three flags meant; the strongest flag wins. */
	private static String agentMode(Source flags) {
		if (AGENT_MODE_FLAGS.stream().noneMatch(flags.obj::has)) {
			return null;
		}
		if (Boolean.TRUE.equals(flags.bool("agentModeOnly"))) {
			flags.bool("modeFollowsAgent");
			flags.bool("enableAgentHarness");
			return "agentOnly";
		}
		if (Boolean.TRUE.equals(flags.bool("modeFollowsAgent"))) {
			flags.bool("enableAgentHarness");
			return "followsAgent";
		}
		return Boolean.TRUE.equals(flags.bool("enableAgentHarness")) ? "choice" : "off";
	}

	private static JsonObject collaboration(Source collab) {
		JsonObject out = new JsonObject();
		put(out, "brand.name", collab.text("name"));
		put(out, "brand.nameAccent", collab.text("nameAccent"));
		Source images = collab.child("images");
		put(out, "brand.logo", preferred(images, "logo", "mark"));
		put(out, "brand.logoDark", preferred(images, "logoDark", "markDark"));
		put(out, "brand.favicon", images.text("favicon"));
		images.drop("hero");
		Source colors = collab.child("colors");
		colors.drop("brand");
		for (String mode : List.of("light", "dark")) {
			Source tokens = colors.child(mode);
			tokens.drop("ring-offset");
			for (String token : tokens.obj.keySet()) {
				if (token.equals("ring-offset")) {
					continue;
				}
				put(out, "tokens." + mode + "." + token, tokens.text(token));
			}
		}
		put(out, "email.draftFolderName", collab.text("draftFolderName"));
		Source email = collab.child("email");
		for (String key : EMAIL_KEYS) {
			put(out, "email." + key, email.text(key));
		}
		put(out, "digitalTwinMcpAppIds", collab.array("digitalTwinMcpAppIds"));
		collab.drop("typeface");
		return out;
	}

	/** The first key with text; a later key that also has text is dropped. */
	private static String preferred(Source source, String first, String fallback) {
		String value = source.text(first);
		if (value == null) {
			return source.text(fallback);
		}
		source.drop(fallback);
		return value;
	}

	private static void put(JsonObject target, String path, Object value) {
		if (value == null) {
			return;
		}
		String[] parts = path.split("\\.");
		JsonObject node = target;
		for (int i = 0; i < parts.length - 1; i++) {
			if (!node.has(parts[i])) {
				node.add(parts[i], new JsonObject());
			}
			node = node.getAsJsonObject(parts[i]);
		}
		String key = parts[parts.length - 1];
		if (value instanceof JsonElement element) {
			node.add(key, element);
		} else if (value instanceof Boolean bool) {
			node.addProperty(key, bool);
		} else if (value instanceof Number number) {
			node.addProperty(key, number);
		} else {
			node.addProperty(key, value.toString());
		}
	}

	private static void addIfNotEmpty(JsonObject target, String key, JsonObject value) {
		if (!value.isEmpty()) {
			target.add(key, value);
		}
	}

	/** Whether a value says nothing (null, blank text, or an empty list or object), so dropping it loses nothing. */
	private static boolean isEmpty(JsonElement value) {
		if (value == null || value.isJsonNull()) {
			return true;
		}
		if (value.isJsonPrimitive()) {
			return value.getAsJsonPrimitive().isString() && StringUtils.isBlank(value.getAsString());
		}
		if (value.isJsonArray()) {
			return value.getAsJsonArray().isEmpty();
		}
		return value.getAsJsonObject().entrySet().stream().allMatch(entry -> isEmpty(entry.getValue()));
	}

	private static String textOf(JsonElement element) {
		return element != null && element.isJsonPrimitive() && element.getAsJsonPrimitive().isString()
				? element.getAsString()
				: null;
	}

	/**
	 * One object of an original theme being read. It remembers each key read, so that
	 * {@link #finish()} can report every key nothing moved, by its dotted path.
	 */
	private static final class Source {

		private final JsonObject obj;
		private final String path;
		private final List<String> dropped;
		private final Set<String> read = new HashSet<>();
		private final List<Source> children = new ArrayList<>();

		Source(JsonObject obj, String path, List<String> dropped) {
			this.obj = obj;
			this.path = path;
			this.dropped = dropped;
		}

		/** The object under {@code key}; an empty one when it is missing or not an object. */
		Source child(String key) {
			JsonElement value = take(key);
			JsonObject child = new JsonObject();
			if (value != null && value.isJsonObject()) {
				child = value.getAsJsonObject();
			} else if (value != null && !value.isJsonNull()) {
				dropped.add(path + key);
			}
			Source source = new Source(child, path + key + ".", dropped);
			children.add(source);
			return source;
		}

		JsonElement take(String key) {
			read.add(key);
			return obj.get(key);
		}

		/** Non-blank text; anything else is dropped, and blank text is the version 3 default. */
		String text(String key) {
			JsonElement value = take(key);
			if (value == null || value.isJsonNull()) {
				return null;
			}
			if (!value.isJsonPrimitive() || !value.getAsJsonPrimitive().isString()) {
				dropped.add(path + key);
				return null;
			}
			return StringUtils.isBlank(value.getAsString()) ? null : value.getAsString();
		}

		/** A boolean, or the text "true" or "false", which older servers wrote. */
		Boolean bool(String key) {
			JsonElement value = take(key);
			if (value == null || value.isJsonNull()) {
				return null;
			}
			if (value.isJsonPrimitive()) {
				JsonPrimitive primitive = value.getAsJsonPrimitive();
				if (primitive.isBoolean()) {
					return primitive.getAsBoolean();
				}
				if (primitive.isString() && (primitive.getAsString().equalsIgnoreCase("true")
						|| primitive.getAsString().equalsIgnoreCase("false"))) {
					return Boolean.parseBoolean(primitive.getAsString());
				}
			}
			dropped.add(path + key);
			return null;
		}

		Number number(String key) {
			JsonElement value = take(key);
			if (value == null || value.isJsonNull()) {
				return null;
			}
			if (value.isJsonPrimitive() && value.getAsJsonPrimitive().isNumber()) {
				return value.getAsNumber();
			}
			dropped.add(path + key);
			return null;
		}

		JsonObject object(String key) {
			JsonElement value = take(key);
			if (value == null || value.isJsonNull()) {
				return null;
			}
			if (value.isJsonObject()) {
				return value.getAsJsonObject();
			}
			dropped.add(path + key);
			return null;
		}

		JsonArray array(String key) {
			JsonElement value = take(key);
			if (value == null || value.isJsonNull()) {
				return null;
			}
			if (value.isJsonArray()) {
				return value.getAsJsonArray();
			}
			dropped.add(path + key);
			return null;
		}

		/** Reads {@code key} only to drop it, when it is present. */
		void drop(String key) {
			if (obj.has(key) && read.add(key) && !isEmpty(obj.get(key))) {
				dropped.add(path + key);
			}
		}

		/** Reports every key nothing read, here and in each child. */
		void finish() {
			for (String key : obj.keySet()) {
				if (!read.contains(key) && !isEmpty(obj.get(key))) {
					dropped.add(path + key);
				}
			}
			children.forEach(Source::finish);
		}
	}
}
