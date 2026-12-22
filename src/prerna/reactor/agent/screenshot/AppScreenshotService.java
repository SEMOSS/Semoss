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

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.microsoft.playwright.Browser;
import com.microsoft.playwright.BrowserContext;
import com.microsoft.playwright.Locator;
import com.microsoft.playwright.Page;
import com.microsoft.playwright.PlaywrightException;
import com.microsoft.playwright.Response;
import com.microsoft.playwright.options.Cookie;
import com.microsoft.playwright.options.LoadState;
import com.microsoft.playwright.options.ScreenshotAnimations;
import com.microsoft.playwright.options.ScreenshotType;
import com.microsoft.playwright.options.ServiceWorkerPolicy;
import com.microsoft.playwright.options.WaitUntilState;

import prerna.reactor.agent.screenshot.AppScreenshotBrowser.Deadline;
import prerna.reactor.agent.screenshot.AppScreenshotException.Code;

/**
 * One capture of an app: opens it in a fresh browser context, waits for
 * it to settle, collects what went wrong in the page, and takes the screenshot.
 *
 * <p>
 * It must run on a slot's thread (see {@link AppScreenshotBrowser}). The
 * context is always closed, and the page can reach only the app's own origin and
 * the allow-listed hosts.
 */
public final class AppScreenshotService {

	private static final Logger classLogger = LogManager.getLogger(AppScreenshotService.class);

	/** Longest console or error text kept. */
	private static final int MAX_ENTRY_CHARS = 300;

	/** What to capture and how; built by the tool from the settings and the call's arguments. */
	public record Request(String baseUrl, String url, String projectId, int viewportWidth, int viewportHeight,
			String viewportLabel, boolean fullPage, String selector, String waitFor, int waitMs, String sessionId,
			AppScreenshotSettings.AuthMode authMode, String cookieName, AppScreenshotRouteGuard guard,
			boolean png, int jpegQuality, int maxLongEdge, int maxFullPageHeight, int navTimeoutMs,
			int networkIdleMs, int settleMs, int maxConsole, int maxFailed, int maxText, boolean ignoreHttpsErrors) {
	}

	private AppScreenshotService() {
	}

	/**
	 * Takes the screenshot.
	 *
	 * @throws AppScreenshotException AUTH_REQUIRED, NOT_PUBLISHED, TIMEOUT,
	 *                                BAD_ARGUMENT or CAPTURE_FAILED
	 */
	public static AppScreenshotCapture capture(Browser browser, Request request, Deadline deadline)
			throws AppScreenshotException {
		return capture(browser, request, deadline, null);
	}

	static AppScreenshotCapture capture(Browser browser, Request request, Deadline deadline, Path preview)
			throws AppScreenshotException {
		long started = System.currentTimeMillis();
		AppScreenshotCapture result = new AppScreenshotCapture();
		result.viewportLabel = request.viewportLabel();
		result.viewportWidth = request.viewportWidth();
		result.viewportHeight = request.viewportHeight();
		result.png = request.png();

		Diagnostics diagnostics = new Diagnostics(request);
		BrowserContext context = null;
		try {
			context = browser.newContext(new Browser.NewContextOptions()
					.setViewportSize(request.viewportWidth(), request.viewportHeight()).setDeviceScaleFactor(1.0)
					.setAcceptDownloads(false).setServiceWorkers(ServiceWorkerPolicy.BLOCK)
					.setIgnoreHTTPSErrors(request.ignoreHttpsErrors()).setLocale("en-US"));
			context.setDefaultTimeout(deadline.limit(request.navTimeoutMs()));
			installGuard(context, request, diagnostics, preview);
			if (request.authMode() == AppScreenshotSettings.AuthMode.SESSION && request.sessionId() != null
					&& !request.sessionId().isBlank()) {
				context.addCookies(List.of(new Cookie(request.cookieName(), request.sessionId())
						.setUrl(request.baseUrl())));
			}

			Page page = context.newPage();
			// A popup opened by the app is closed; only the first page is captured
			context.onPage(opened -> {
				if (opened != page) {
					opened.close();
				}
			});
			page.onDialog(dialog -> dialog.dismiss());
			attachListeners(page, diagnostics);

			Response response = navigate(page, request, deadline);
			result.httpStatus = response == null ? 0 : response.status();
			checkAccess(page, request, result.httpStatus);

			settle(page, request, result, deadline);
			inspect(page, request, result);
			image(page, request, result, deadline);

			result.url = safeUrl(page.url());
			diagnostics.copyTo(result);
		} catch (AppScreenshotException e) {
			throw e;
		} catch (PlaywrightException e) {
			throw translate(e, deadline);
		} finally {
			if (context != null) {
				try {
					context.close();
				} catch (RuntimeException e) {
					classLogger.debug("ScreenshotApp: closing the context failed: {}", e.getMessage());
				}
			}
			result.durationMs = System.currentTimeMillis() - started;
			result.capturedAtMs = System.currentTimeMillis();
		}
		return result;
	}

	private static void installGuard(BrowserContext context, Request request, Diagnostics diagnostics, Path preview) {
		URI portal = URI.create(AppScreenshotUrls.portalUrl(request.baseUrl(), request.projectId(), null));
		context.route("**/*", route -> {
			String url = route.request().url();
			AppScreenshotRouteGuard.Verdict verdict = request.guard().decide(url);
			if (verdict == AppScreenshotRouteGuard.Verdict.ALLOW) {
				if (preview == null || !AppScreenshotPreview.serve(route, portal, preview)) {
					route.resume();
				}
				return;
			}
			diagnostics.blocked(url, verdict);
			route.abort("blockedbyclient");
		});
		context.routeWebSocket("**/*", socket -> {
			if (request.guard().decide(socket.url()) == AppScreenshotRouteGuard.Verdict.ALLOW) {
				socket.connectToServer();
			} else {
				diagnostics.blocked(socket.url(), AppScreenshotRouteGuard.Verdict.BLOCK_HOST);
				socket.close();
			}
		});
	}

	private static void attachListeners(Page page, Diagnostics diagnostics) {
		page.onConsoleMessage(message -> {
			String type = message.type();
			if ("error".equals(type) || "warning".equals(type)) {
				diagnostics.console(type, message.text(), message.location());
			}
		});
		page.onPageError(error -> diagnostics.console("error", error, null));
		page.onRequestFailed(failed -> diagnostics.failed(failed.method(), failed.url(), failed.failure()));
		page.onResponse(response -> {
			if (response.status() >= 400) {
				diagnostics.failed(response.request().method(), response.url(), String.valueOf(response.status()));
			}
		});
	}

	private static Response navigate(Page page, Request request, Deadline deadline) throws AppScreenshotException {
		try {
			return page.navigate(request.url(), new Page.NavigateOptions()
					.setTimeout(deadline.limit(request.navTimeoutMs())).setWaitUntil(WaitUntilState.LOAD));
		} catch (PlaywrightException e) {
			String message = e.getMessage() == null ? "" : e.getMessage();
			if (message.contains("ERR_CONNECTION_REFUSED") || message.contains("ERR_NAME_NOT_RESOLVED")) {
				throw new AppScreenshotException(Code.CAPTURE_FAILED,
						"The server did not accept the browser's connection at " + safeUrl(request.baseUrl())
								+ ". Set APP_SCREENSHOT_BASE_URL in RDF_Map to an address the server can reach "
								+ "itself on.", e);
			}
			throw translate(e, deadline);
		}
	}

	/** An error page or a login redirect means the browser did not get the app. */
	private static void checkAccess(Page page, Request request, int status) throws AppScreenshotException {
		String finalUrl = page.url();
		String portal = "/public_home/" + request.projectId() + "/";
		if (status == 401 || status == 403 || !finalUrl.contains(portal)) {
			throw new AppScreenshotException(Code.AUTH_REQUIRED,
					"The app asked for a login (HTTP " + status + "). The browser could not use this run's "
							+ "session. Ask the user to reload the page, or an administrator to check "
							+ "APP_SCREENSHOT_AUTH_MODE and APP_SCREENSHOT_SESSION_COOKIE_NAME.");
		}
		if (status == 404) {
			throw new AppScreenshotException(Code.NOT_PUBLISHED,
					"The requested route does not exist in the app. Check the route and preview files.");
		}
	}

	private static void settle(Page page, Request request, AppScreenshotCapture result, Deadline deadline)
			throws AppScreenshotException {
		if (request.networkIdleMs() > 0) {
			try {
				page.waitForLoadState(LoadState.NETWORKIDLE, new Page.WaitForLoadStateOptions()
						.setTimeout(deadline.limit(request.networkIdleMs())));
			} catch (PlaywrightException e) {
				// An app that polls never goes idle; that is not a failure
			}
		}
		if (request.waitFor() != null && !request.waitFor().isBlank()) {
			try {
				page.locator(request.waitFor()).first().waitFor(
						new Locator.WaitForOptions().setTimeout(deadline.limit(request.navTimeoutMs())));
			} catch (PlaywrightException e) {
				result.waitForTimedOut = true;
			}
		}
		long pause = (long) request.settleMs() + request.waitMs();
		if (pause > 0) {
			page.waitForTimeout(Math.min(pause, Math.max(0, deadline.remainingMs())));
		}
	}

	private static void inspect(Page page, Request request, AppScreenshotCapture result) {
		Object raw = page.evaluate("""
				maxChars => {
				  const body = document.body;
				  const text = ((body && body.innerText) || '').trim();
				  const shown = body ? body.querySelectorAll('img,canvas,svg,video,iframe,input,button,select,textarea,table').length : 0;
				  const height = Math.max(document.documentElement ? document.documentElement.scrollHeight : 0,
				                          body ? body.scrollHeight : 0);
				  return { title: document.title || '', text: text.slice(0, maxChars), textLength: text.length,
				           shown: shown, height: height };
				}""", request.maxText());
		if (raw instanceof Map<?, ?> map) {
			result.title = String.valueOf(map.get("title"));
			result.visibleText = String.valueOf(map.get("text"));
			result.pageHeight = number(map.get("height"));
			result.blank = number(map.get("textLength")) == 0 && number(map.get("shown")) == 0;
		}
	}

	private static void image(Page page, Request request, AppScreenshotCapture result, Deadline deadline)
			throws AppScreenshotException {
		byte[] raw;
		double timeout = deadline.limit(request.navTimeoutMs());
		ScreenshotType type = request.png() ? ScreenshotType.PNG : ScreenshotType.JPEG;
		if (request.selector() != null && !request.selector().isBlank()) {
			Locator target = page.locator(request.selector());
			int matches = target.count();
			if (matches != 1) {
				throw new AppScreenshotException(Code.BAD_ARGUMENT, "selector matched " + matches
						+ " elements; it must match exactly one.");
			}
			Locator.ScreenshotOptions options = new Locator.ScreenshotOptions().setType(type).setTimeout(timeout)
					.setAnimations(ScreenshotAnimations.DISABLED);
			if (!request.png()) {
				options.setQuality(request.jpegQuality());
			}
			raw = target.screenshot(options);
		} else {
			Page.ScreenshotOptions options = new Page.ScreenshotOptions().setType(type).setTimeout(timeout)
					.setAnimations(ScreenshotAnimations.DISABLED);
			if (!request.png()) {
				options.setQuality(request.jpegQuality());
			}
			if (request.fullPage()) {
				options.setFullPage(true);
				if (result.pageHeight > request.maxFullPageHeight()) {
					options.setClip(0, 0, request.viewportWidth(), request.maxFullPageHeight());
					result.truncated = true;
				}
			}
			raw = page.screenshot(options);
		}
		try {
			AppScreenshotImages.Image fitted = AppScreenshotImages.fit(raw, request.png(), request.jpegQuality(),
					request.maxLongEdge());
			result.imageBytes = fitted.bytes();
			result.imageWidth = fitted.width();
			result.imageHeight = fitted.height();
		} catch (java.io.IOException e) {
			throw new AppScreenshotException(Code.CAPTURE_FAILED, "The screenshot could not be processed: "
					+ e.getMessage(), e);
		}
	}

	private static AppScreenshotException translate(PlaywrightException e, Deadline deadline) {
		String message = e.getMessage() == null ? "" : e.getMessage();
		if (message.contains("Timeout") || deadline.remainingMs() <= 0) {
			return new AppScreenshotException(Code.TIMEOUT, "The page did not finish loading in time.", e);
		}
		int end = message.indexOf('\n');
		String line = end < 0 ? message : message.substring(0, end);
		return new AppScreenshotException(Code.CAPTURE_FAILED,
				"The browser failed: " + (line.length() > 300 ? line.substring(0, 300) : line), e);
	}

	/** An address without its query, which can hold tokens; a short hash route is kept for the model. */
	static String safeUrl(String url) {
		if (url == null) {
			return "";
		}
		int hash = url.indexOf('#');
		String beforeHash = hash < 0 ? url : url.substring(0, hash);
		int query = beforeHash.indexOf('?');
		String base = query < 0 ? beforeHash : beforeHash.substring(0, query);
		String route = hash < 0 ? "" : url.substring(hash);
		int routeQuery = route.indexOf('?');
		if (routeQuery >= 0) {
			route = route.substring(0, routeQuery);
		}
		if (route.length() > 80) {
			route = route.substring(0, 80);
		}
		String joined = base + route;
		return joined.length() > 200 ? joined.substring(0, 200) : joined;
	}

	private static int number(Object value) {
		return value instanceof Number n ? n.intValue() : 0;
	}

	/** What the page did wrong while it was captured, kept within the limits. */
	private static final class Diagnostics {
		private final Request request;
		private final List<String> console = new ArrayList<>();
		private final List<String> failed = new ArrayList<>();
		private final List<String> blocked = new ArrayList<>();
		private int errors;
		private int warnings;
		private int failedTotal;
		private int blockedTotal;

		private Diagnostics(Request request) {
			this.request = request;
		}

		private synchronized void console(String type, String text, String location) {
			if ("error".equals(type)) {
				errors++;
			} else {
				warnings++;
			}
			if (console.size() < request.maxConsole()) {
				String where = location == null || location.isBlank() ? "" : " (" + safeUrl(location) + ")";
				console.add("[" + type + "] " + clip(text) + where);
			}
		}

		private synchronized void failed(String method, String url, String reason) {
			failedTotal++;
			if (failed.size() < request.maxFailed()) {
				failed.add(reason + " " + method + " " + safeUrl(url));
			}
		}

		private synchronized void blocked(String url, AppScreenshotRouteGuard.Verdict verdict) {
			blockedTotal++;
			if (blocked.size() < request.maxFailed()) {
				blocked.add(verdict.name().toLowerCase(Locale.ROOT) + " " + safeUrl(url));
			}
		}

		private synchronized void copyTo(AppScreenshotCapture result) {
			result.console.addAll(console);
			result.consoleErrors = errors;
			result.consoleWarnings = warnings;
			result.failedRequests.addAll(failed);
			result.failedRequestTotal = failedTotal;
			result.blocked.addAll(blocked);
			result.blockedTotal = blockedTotal;
		}

		private static String clip(String text) {
			String line = text == null ? "" : text.replace('\n', ' ').replace('\r', ' ');
			return line.length() > MAX_ENTRY_CHARS ? line.substring(0, MAX_ENTRY_CHARS) + "..." : line;
		}
	}
}
