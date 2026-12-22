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

import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Tracks, for one agent run, whether the app's UI was changed after the last
 * look at it, so the harness can ask the model to take a screenshot before the
 * run ends.
 *
 * <p>
 * A successful write to a UI file or a successful {@code BuildAndPublishApp}
 * marks the UI as changed; any {@code ScreenshotApp} call marks it as seen.
 * Calls arrive from the tool pool's threads, so every method is synchronized.
 */
public final class AppScreenshotVerification {

	/** What the model is told when it is asked to look at its work. */
	public static final String PROMPT = """
			You changed the app's UI and have not looked at the result yet. Call ScreenshotApp now, once for the \
			desktop viewport and once with viewport=mobile, to check the published page. If a result says the \
			source is newer than the build, run BuildAndPublishApp first and call ScreenshotApp again. Fix any \
			console errors, failed requests, blank page or layout problems you see, then give your final answer. \
			If ScreenshotApp cannot run, say so in your answer.""";

	private static final Set<String> EDIT_TOOLS = Set.of("WriteFile", "EditFile", "MultiEdit");
	private static final Set<String> UI_EXTENSIONS = Set.of("html", "htm", "css", "scss", "sass", "less", "js", "jsx",
			"ts", "tsx", "vue", "svelte", "svg");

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
		String name = baseName(toolName);
		if (AppScreenshotTool.NAME.equals(name)) {
			uiChangePending = false;
			return;
		}
		if (!success) {
			return;
		}
		if ("BuildAndPublishApp".equals(name)) {
			uiChangePending = true;
		} else if (EDIT_TOOLS.contains(name) && params != null && params.get("path") instanceof String path
				&& isUiPath(path)) {
			uiChangePending = true;
		}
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
