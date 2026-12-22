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
package prerna.reactor.agent.screenshot;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.util.Utility;

/**
 * Every setting of the {@code ScreenshotApp} agent tool, read from
 * {@code RDF_Map.prop}.
 *
 * <p>
 * All keys are optional. A missing, blank or invalid value gives the default,
 * and a number outside its range is clamped to it; a bad value is logged once
 * per key. Values are read on every call, so nothing here is cached, except the
 * keys that size the browser pool, which {@link AppScreenshotBrowser} reads
 * when it first starts.
 *
 * <p>
 * {@link #isEnabled()} is the master switch: when it is false the tool is not
 * offered, is refused by name, and no browser is ever started.
 */
public final class AppScreenshotSettings {

	private static final Logger classLogger = LogManager.getLogger(AppScreenshotSettings.class);

	// Master switch and availability
	public static final String ENABLED = "APP_SCREENSHOT_ENABLED";
	public static final String BASE_URL = "APP_SCREENSHOT_BASE_URL";
	public static final String AUTH_MODE = "APP_SCREENSHOT_AUTH_MODE";
	public static final String SESSION_COOKIE_NAME = "APP_SCREENSHOT_SESSION_COOKIE_NAME";
	public static final String DISABLED_MODEL_IDS = "APP_SCREENSHOT_DISABLED_MODEL_IDS";
	// Capture
	public static final String VIEWPORT_WIDTH = "APP_SCREENSHOT_VIEWPORT_WIDTH";
	public static final String VIEWPORT_HEIGHT = "APP_SCREENSHOT_VIEWPORT_HEIGHT";
	public static final String MOBILE_WIDTH = "APP_SCREENSHOT_MOBILE_WIDTH";
	public static final String MOBILE_HEIGHT = "APP_SCREENSHOT_MOBILE_HEIGHT";
	public static final String FORMAT = "APP_SCREENSHOT_FORMAT";
	public static final String JPEG_QUALITY = "APP_SCREENSHOT_JPEG_QUALITY";
	public static final String MAX_LONG_EDGE_PX = "APP_SCREENSHOT_MAX_LONG_EDGE_PX";
	public static final String MAX_FULLPAGE_HEIGHT_PX = "APP_SCREENSHOT_MAX_FULLPAGE_HEIGHT_PX";
	public static final String NAV_TIMEOUT_MS = "APP_SCREENSHOT_NAV_TIMEOUT_MS";
	public static final String NETWORK_IDLE_MS = "APP_SCREENSHOT_NETWORK_IDLE_MS";
	public static final String SETTLE_MS = "APP_SCREENSHOT_SETTLE_MS";
	public static final String TOTAL_TIMEOUT_MS = "APP_SCREENSHOT_TOTAL_TIMEOUT_MS";
	public static final String IGNORE_HTTPS_ERRORS = "APP_SCREENSHOT_IGNORE_HTTPS_ERRORS";
	// Diagnostics
	public static final String MAX_CONSOLE_ENTRIES = "APP_SCREENSHOT_MAX_CONSOLE_ENTRIES";
	public static final String MAX_FAILED_REQUESTS = "APP_SCREENSHOT_MAX_FAILED_REQUESTS";
	public static final String MAX_VISIBLE_TEXT_CHARS = "APP_SCREENSHOT_MAX_VISIBLE_TEXT_CHARS";
	public static final String MAX_DIAGNOSTIC_CHARS = "APP_SCREENSHOT_MAX_DIAGNOSTIC_CHARS";
	// Capacity and browser lifecycle
	public static final String MAX_CONCURRENT = "APP_SCREENSHOT_MAX_CONCURRENT";
	public static final String MAX_CONCURRENT_PER_USER = "APP_SCREENSHOT_MAX_CONCURRENT_PER_USER";
	public static final String QUEUE_WAIT_MS = "APP_SCREENSHOT_QUEUE_WAIT_MS";
	public static final String MAX_PER_RUN = "APP_SCREENSHOT_MAX_PER_RUN";
	public static final String BROWSER_IDLE_MINUTES = "APP_SCREENSHOT_BROWSER_IDLE_MINUTES";
	public static final String BROWSER_RECYCLE_AFTER = "APP_SCREENSHOT_BROWSER_RECYCLE_AFTER";
	public static final String BREAKER_MINUTES = "APP_SCREENSHOT_BREAKER_MINUTES";
	public static final String CHROMIUM_PATH = "APP_SCREENSHOT_CHROMIUM_PATH";
	public static final String ALLOW_BROWSER_DOWNLOAD = "APP_SCREENSHOT_ALLOW_BROWSER_DOWNLOAD";
	public static final String BROWSER_ARGS = "APP_SCREENSHOT_BROWSER_ARGS";
	// Verification before the run ends
	public static final String VERIFY_BEFORE_FINISH = "APP_SCREENSHOT_VERIFY_BEFORE_FINISH";
	public static final String VERIFY_MAX_ROUNDS = "APP_SCREENSHOT_VERIFY_MAX_ROUNDS";
	// Storage
	public static final String DIR_NAME = "APP_SCREENSHOT_DIR_NAME";
	public static final String MAX_FILES_PER_ROOM = "APP_SCREENSHOT_MAX_FILES_PER_ROOM";
	public static final String MAX_MB_PER_ROOM = "APP_SCREENSHOT_MAX_MB_PER_ROOM";
	// Context policy
	public static final String CONTEXT_KEEP = "APP_SCREENSHOT_CONTEXT_KEEP";
	public static final String CONTEXT_PRUNE_BATCH = "APP_SCREENSHOT_CONTEXT_PRUNE_BATCH";
	public static final String CONTEXT_KEEP_PREVIOUS = "APP_SCREENSHOT_CONTEXT_KEEP_PREVIOUS";
	public static final String CONTEXT_MAX_BYTES = "APP_SCREENSHOT_CONTEXT_MAX_BYTES";
	public static final String TOKEN_ESTIMATE = "APP_SCREENSHOT_TOKEN_ESTIMATE";
	// Network safety
	public static final String ALLOWED_HOSTS = "APP_SCREENSHOT_ALLOWED_HOSTS";
	public static final String ALLOW_PRIVATE_NETWORK = "APP_SCREENSHOT_ALLOW_PRIVATE_NETWORK";

	/** How the browser authenticates to the app. */
	public enum AuthMode {
		/** The run's HTTP session cookie is injected. */
		SESSION,
		/** No cookie: only projects with a login page of their own, or public ones. */
		NONE
	}

	private static final String DEFAULT_DIR_NAME = "screenshots";
	private static final String DEFAULT_COOKIE_NAME = "monolith";

	/** Where values come from; replaced by tests. */
	private static volatile Function<String, String> source = Utility::getDIHelperProperty;

	/** Keys already reported as invalid, so each is logged once. */
	private static final Set<String> WARNED = ConcurrentHashMap.newKeySet();

	private AppScreenshotSettings() {
	}

	/** Replaces the value source, for tests; null restores RDF_Map. */
	static void setSourceForTests(Function<String, String> testSource) {
		source = testSource == null ? Utility::getDIHelperProperty : testSource;
		WARNED.clear();
	}

	// Master switch and availability

	/** The master switch. False when the key is absent or not true. */
	public static boolean isEnabled() {
		return bool(ENABLED, false);
	}

	/** The app's server address up to the context path; blank derives it from the run's thread. */
	public static String baseUrl() {
		return text(BASE_URL, "");
	}

	public static AuthMode authMode() {
		String value = text(AUTH_MODE, "session").toLowerCase(Locale.ROOT);
		if ("none".equals(value)) {
			return AuthMode.NONE;
		}
		if (!"session".equals(value)) {
			warnOnce(AUTH_MODE, value, "using session");
		}
		return AuthMode.SESSION;
	}

	public static String sessionCookieName() {
		return text(SESSION_COOKIE_NAME, DEFAULT_COOKIE_NAME);
	}

	/** Model engine ids that never get the tool. */
	public static List<String> disabledModelIds() {
		return list(DISABLED_MODEL_IDS);
	}

	// Capture

	public static int viewportWidth() {
		return number(VIEWPORT_WIDTH, 1280, 320, 3840);
	}

	public static int viewportHeight() {
		return number(VIEWPORT_HEIGHT, 800, 240, 2400);
	}

	public static int mobileWidth() {
		return number(MOBILE_WIDTH, 390, 320, 3840);
	}

	public static int mobileHeight() {
		return number(MOBILE_HEIGHT, 844, 240, 2400);
	}

	/** True for PNG, false for JPEG (the default). */
	public static boolean pngFormat() {
		String value = text(FORMAT, "jpeg").toLowerCase(Locale.ROOT);
		if ("png".equals(value)) {
			return true;
		}
		if (!"jpeg".equals(value) && !"jpg".equals(value)) {
			warnOnce(FORMAT, value, "using jpeg");
		}
		return false;
	}

	public static int jpegQuality() {
		return number(JPEG_QUALITY, 75, 40, 95);
	}

	public static int maxLongEdgePx() {
		return number(MAX_LONG_EDGE_PX, 1568, 512, 2000);
	}

	public static int maxFullPageHeightPx() {
		return number(MAX_FULLPAGE_HEIGHT_PX, 2400, 800, 8000);
	}

	public static int navTimeoutMs() {
		return number(NAV_TIMEOUT_MS, 30_000, 5_000, 120_000);
	}

	public static int networkIdleMs() {
		return number(NETWORK_IDLE_MS, 5_000, 0, 30_000);
	}

	public static int settleMs() {
		return number(SETTLE_MS, 500, 0, 5_000);
	}

	public static int totalTimeoutMs() {
		return number(TOTAL_TIMEOUT_MS, 60_000, 10_000, 180_000);
	}

	public static boolean ignoreHttpsErrors() {
		return bool(IGNORE_HTTPS_ERRORS, false);
	}

	// Diagnostics

	public static int maxConsoleEntries() {
		return number(MAX_CONSOLE_ENTRIES, 30, 0, 200);
	}

	public static int maxFailedRequests() {
		return number(MAX_FAILED_REQUESTS, 20, 0, 100);
	}

	public static int maxVisibleTextChars() {
		return number(MAX_VISIBLE_TEXT_CHARS, 1_500, 0, 10_000);
	}

	public static int maxDiagnosticChars() {
		return number(MAX_DIAGNOSTIC_CHARS, 6_000, 1_000, 20_000);
	}

	// Capacity and browser lifecycle

	public static int maxConcurrent() {
		return number(MAX_CONCURRENT, 2, 1, 8);
	}

	public static int maxConcurrentPerUser() {
		return number(MAX_CONCURRENT_PER_USER, 1, 1, 4);
	}

	public static int queueWaitMs() {
		return number(QUEUE_WAIT_MS, 15_000, 0, 60_000);
	}

	public static int maxPerRun() {
		return number(MAX_PER_RUN, 12, 1, 100);
	}

	/** Whether a run that changed the UI is asked to take a screenshot before it ends. */
	public static boolean verifyBeforeFinish() {
		return bool(VERIFY_BEFORE_FINISH, true);
	}

	/** How many times one run is asked to verify; 0 turns the request off. */
	public static int verifyMaxRounds() {
		return number(VERIFY_MAX_ROUNDS, 1, 0, 3);
	}

	public static int browserIdleMinutes() {
		return number(BROWSER_IDLE_MINUTES, 10, 1, 240);
	}

	public static int browserRecycleAfter() {
		return number(BROWSER_RECYCLE_AFTER, 200, 10, 5_000);
	}

	public static int breakerMinutes() {
		return number(BREAKER_MINUTES, 5, 1, 60);
	}

	/** A Chromium executable to use instead of Playwright's own; blank when none. */
	public static String chromiumPath() {
		return text(CHROMIUM_PATH, "");
	}

	/**
	 * Whether Playwright may download its Chromium when it is missing. Off by
	 * default: a server should not fetch a browser by itself, and a download that
	 * is blocked can stall for minutes. When off, a missing browser fails at once.
	 */
	public static boolean allowBrowserDownload() {
		return bool(ALLOW_BROWSER_DOWNLOAD, false);
	}

	/** Extra Chromium command-line arguments. */
	public static List<String> browserArgs() {
		return list(BROWSER_ARGS);
	}

	// Storage

	/** The room sub-folder screenshots go in; also the prefix that marks a file as prunable. */
	public static String dirName() {
		String value = text(DIR_NAME, DEFAULT_DIR_NAME).toLowerCase(Locale.ROOT);
		if (!value.matches("[a-z0-9_-]{1,40}")) {
			warnOnce(DIR_NAME, value, "using " + DEFAULT_DIR_NAME);
			return DEFAULT_DIR_NAME;
		}
		return value;
	}

	public static int maxFilesPerRoom() {
		return number(MAX_FILES_PER_ROOM, 40, 5, 500);
	}

	public static long maxBytesPerRoom() {
		return number(MAX_MB_PER_ROOM, 40, 5, 1_000) * 1024L * 1024L;
	}

	// Context policy

	public static int contextKeep() {
		return number(CONTEXT_KEEP, 2, 0, 10);
	}

	public static int contextPruneBatch() {
		return number(CONTEXT_PRUNE_BATCH, 3, 1, 20);
	}

	public static int contextKeepPrevious() {
		return number(CONTEXT_KEEP_PREVIOUS, 1, 0, 5);
	}

	public static long contextMaxBytes() {
		return number(CONTEXT_MAX_BYTES, 4_194_304, 262_144, 33_554_432);
	}

	/** Tokens assumed for a screenshot the provider has not yet measured. */
	public static int tokenEstimate() {
		return number(TOKEN_ESTIMATE, 1_500, 100, 8_000);
	}

	// Network safety

	public static List<String> allowedHosts() {
		List<String> hosts = new ArrayList<>();
		for (String host : list(ALLOWED_HOSTS)) {
			hosts.add(host.toLowerCase(Locale.ROOT));
		}
		return hosts;
	}

	public static boolean allowPrivateNetwork() {
		return bool(ALLOW_PRIVATE_NETWORK, false);
	}

	// Parsing

	private static String raw(String key) {
		String value = source.apply(key);
		return value == null ? "" : value.trim();
	}

	private static String text(String key, String fallback) {
		String value = raw(key);
		return value.isEmpty() ? fallback : value;
	}

	private static boolean bool(String key, boolean fallback) {
		String value = raw(key);
		if (value.isEmpty()) {
			return fallback;
		}
		if ("true".equalsIgnoreCase(value)) {
			return true;
		}
		if ("false".equalsIgnoreCase(value)) {
			return false;
		}
		warnOnce(key, value, "using " + fallback);
		return fallback;
	}

	private static int number(String key, int fallback, int min, int max) {
		String value = raw(key);
		if (value.isEmpty()) {
			return fallback;
		}
		long parsed;
		try {
			parsed = Long.parseLong(value);
		} catch (NumberFormatException e) {
			warnOnce(key, value, "using " + fallback);
			return fallback;
		}
		if (parsed < min || parsed > max) {
			warnOnce(key, value, "clamping to " + min + ".." + max);
			return (int) Math.max(min, Math.min(max, parsed));
		}
		return (int) parsed;
	}

	private static List<String> list(String key) {
		List<String> values = new ArrayList<>();
		for (String part : raw(key).split(",")) {
			String trimmed = part.trim();
			if (!trimmed.isEmpty()) {
				values.add(trimmed);
			}
		}
		return values;
	}

	private static void warnOnce(String key, String value, String used) {
		if (WARNED.add(key)) {
			classLogger.warn("RDF_Map {}='{}' is not valid; {}", key, Utility.cleanLogString(value), used);
		}
	}
}
