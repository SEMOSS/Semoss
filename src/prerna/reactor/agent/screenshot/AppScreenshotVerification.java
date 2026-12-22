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

import java.io.IOException;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** A run owns one preview and its two viewport checks. */
public final class AppScreenshotVerification implements AutoCloseable {

	public static final String PROMPT = """
			Before publishing UI changes, call ScreenshotApp for desktop and mobile. It builds a private preview \
			automatically. Review both images and diagnostics, fix problems and repeat both checks after edits. \
			Only then call BuildAndPublishApp for client source or PublishProject(release=true) for plain HTML \
			in a separate turn. Check the publish result. If images are unavailable, report that and do not publish.""";

	private static final Set<String> EDIT_TOOLS = Set.of("WriteFile", "EditFile", "MultiEdit");
	private static final Set<String> UI_EXTENSIONS = Set.of("html", "htm", "css", "scss", "sass", "less", "js", "jsx",
			"ts", "tsx", "vue", "svelte", "svg");

	private final AppScreenshotPreview preview = new AppScreenshotPreview();
	private boolean desktop;
	private boolean mobile;
	private boolean uiChangePending;
	private int rounds;

	/**
	 * Notes one finished tool call.
	 *
	 * @param toolName the tool's name as the model called it, possibly prefixed
	 * @param params   the call's arguments, or null
	 * @param success  whether the tool succeeded
	 */
	public synchronized void observe(String toolName, Map<String, Object> params, boolean success) {
		if (success && EDIT_TOOLS.contains(baseName(toolName)) && params != null
				&& params.get("path") instanceof String path && isUiPath(path)) {
			invalidate();
		}
	}

	private void invalidate() {
		uiChangePending = true;
		desktop = mobile = false;
		preview.close();
	}

	synchronized Path prepare(Path assets, String projectId) throws IOException {
		Path previous = preview.root();
		Path prepared = preview.prepare(assets, projectId);
		if (!prepared.equals(previous)) {
			desktop = mobile = false;
		}
		return prepared;
	}

	synchronized boolean current() throws IOException {
		if (preview.current()) {
			return true;
		}
		invalidate();
		return false;
	}

	synchronized void captured(AppScreenshotCapture capture, boolean saved) {
		boolean usable = saved && !capture.blank && !capture.waitForTimedOut && capture.httpStatus == 200;
		if ("desktop".equals(capture.viewportLabel)) {
			desktop = usable;
		} else if ("mobile".equals(capture.viewportLabel)) {
			mobile = usable;
		}
		if (desktop && mobile) {
			uiChangePending = false;
		}
	}

	public static boolean publishes(String toolName) {
		String name = baseName(toolName);
		return "BuildAndPublishApp".equals(name) || "PublishProject".equals(name);
	}

	public synchronized boolean readyToPublish(String toolName) {
		if (!desktop || !mobile) {
			uiChangePending = true;
			return false;
		}
		try {
			if (preview.current()) {
				return preview.requiresBuild() == "BuildAndPublishApp".equals(baseName(toolName));
			}
		} catch (IOException ignored) {
			// The next capture reports the source error to the model.
		}
		invalidate();
		return false;
	}

	@Override
	public synchronized void close() {
		preview.close();
	}

	/**
	 * Whether the run should be asked to take a screenshot now.
	 *
	 * @param maxRounds how many times a run may be asked; 0 never asks
	 */
	public synchronized boolean shouldAsk(int maxRounds) {
		return uiChangePending && rounds < maxRounds;
	}

	/** Counts one request to the model. */
	public synchronized void asked() {
		rounds++;
	}

	/** How many requests were made so far. */
	public synchronized int rounds() {
		return rounds;
	}

	/** The tool's own name: MCP tools arrive as {@code <engine id>_<name>}. */
	static String baseName(String toolName) {
		if (toolName == null) {
			return "";
		}
		int underscore = toolName.lastIndexOf('_');
		return underscore >= 0 ? toolName.substring(underscore + 1) : toolName;
	}

	/** Whether a file path is app UI: a markup, style or script file outside dependencies and tests. */
	static boolean isUiPath(String path) {
		String normalized = path.trim().replace('\\', '/').toLowerCase(Locale.ROOT);
		if (normalized.contains("node_modules/") || normalized.contains(".test.") || normalized.contains(".spec.")) {
			return false;
		}
		int dot = normalized.lastIndexOf('.');
		int slash = normalized.lastIndexOf('/');
		return dot > slash && UI_EXTENSIONS.contains(normalized.substring(dot + 1));
	}
}
