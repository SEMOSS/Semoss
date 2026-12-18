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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import javax.imageio.ImageIO;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import prerna.reactor.agent.screenshot.AppScreenshotException.Code;

/**
 * Real captures with a real headless Chromium against a local HTTP server that
 * stands in for the Monolith portal. The tests are skipped, not failed, when no
 * browser can be started on the machine.
 */
class AppScreenshotServiceIntegrationTest {

	private static final String SESSION = "sess-123";
	private static HttpServer server;
	private static String baseUrl;
	private static boolean browserWorks;

	private static final String APP = """
			<!doctype html><html><head><title>Fixture App</title></head><body style="margin:0">
			<h1>Hello fixture</h1><div id="box" style="width:200px;height:100px;background:#09f"></div>
			<script src="https://cdn.example.com/x.js"></script>
			<script>
			  console.error('boom from the app');
			  console.warn('careful');
			  fetch('/Monolith/api/missing').catch(() => {});
			  fetch('/Monolith/api/ok').catch(() => {});
			</script></body></html>""";

	@BeforeAll
	static void startServerAndProbeTheBrowser() throws Exception {
		// Use a browser that is already on this machine; the tool never downloads one by default
		String chromium = findChromium();
		AppScreenshotSettings.setSourceForTests(
				key -> AppScreenshotSettings.CHROMIUM_PATH.equals(key) ? chromium : null);

		server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("localhost"), 0), 0);
		baseUrl = "http://localhost:" + server.getAddress().getPort() + "/Monolith";
		server.createContext("/Monolith/public_home/p1/portals/", exchange -> respond(exchange, 200, APP));
		server.createContext("/Monolith/public_home/p-blank/portals/",
				exchange -> respond(exchange, 200, "<html><head><title>Blank</title></head><body></body></html>"));
		server.createContext("/Monolith/public_home/p-tall/portals/", exchange -> respond(exchange, 200,
				"<html><body style=\"margin:0\"><div style=\"height:6000px;background:#eee\">tall</div></body></html>"));
		server.createContext("/Monolith/public_home/p-auth/portals/", exchange -> {
			String cookie = exchange.getRequestHeaders().getFirst("Cookie");
			if (cookie != null && cookie.contains("monolith=" + SESSION)) {
				respond(exchange, 200, "<html><head><title>Private</title></head><body>secret page</body></html>");
			} else {
				respond(exchange, 403, "You must be logged in to access this project.");
			}
		});
		server.createContext("/Monolith/public_home/p-slow/portals/", exchange -> {
			try {
				Thread.sleep(4_000);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
			respond(exchange, 200, "<html><body>slow</body></html>");
		});
		server.createContext("/Monolith/api/ok", exchange -> respond(exchange, 200, "{}"));
		server.start();

		try {
			capture("p1", defaults());
			browserWorks = true;
		} catch (AppScreenshotException e) {
			System.err.println("ScreenshotApp integration tests skipped, no browser: " + e.getMessage());
			browserWorks = false;
		}
	}

	@AfterAll
	static void stop() {
		AppScreenshotBrowser.get().shutdown();
		AppScreenshotSettings.setSourceForTests(null);
		if (server != null) {
			server.stop(0);
		}
	}

	/** APP_SCREENSHOT_TEST_CHROMIUM, else a Playwright-managed Chromium, else Google Chrome; null when none. */
	private static String findChromium() throws IOException {
		String fromEnv = System.getenv("APP_SCREENSHOT_TEST_CHROMIUM");
		if (fromEnv != null && Files.isExecutable(Path.of(fromEnv))) {
			return fromEnv;
		}
		String home = System.getProperty("user.home");
		for (String cache : new String[] { home + "/Library/Caches/ms-playwright", home + "/.cache/ms-playwright" }) {
			Path root = Path.of(cache);
			if (!Files.isDirectory(root)) {
				continue;
			}
			try (Stream<Path> versions = Files.list(root)) {
				List<Path> found = versions.filter(p -> p.getFileName().toString().startsWith("chromium-"))
						.sorted(Comparator.comparing((Path p) -> p.getFileName().toString()).reversed()).toList();
				for (Path version : found) {
					for (String relative : new String[] {
							"chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing",
							"chrome-mac-x64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing",
							"chrome-mac-arm64/Chromium.app/Contents/MacOS/Chromium",
							"chrome-mac/Chromium.app/Contents/MacOS/Chromium", "chrome-linux/chrome" }) {
						Path candidate = version.resolve(relative);
						if (Files.isExecutable(candidate)) {
							return candidate.toString();
						}
					}
				}
			}
		}
		Path chrome = Path.of("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		return Files.isExecutable(chrome) ? chrome.toString() : null;
	}

	private static void respond(HttpExchange exchange, int status, String body) throws IOException {
		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", "text/html; charset=utf-8");
		exchange.sendResponseHeaders(status, bytes.length);
		try (OutputStream out = exchange.getResponseBody()) {
			out.write(bytes);
		}
		exchange.close();
	}

	/** The settings a deployment gets with nothing in RDF_Map. */
	private record Options(boolean fullPage, String selector, String sessionId, int navTimeoutMs, int width,
			int height) {
	}

	private static Options defaults() {
		return new Options(false, null, null, 15_000, 1280, 800);
	}

	private static AppScreenshotCapture capture(String projectId, Options options) throws AppScreenshotException {
		try {
			String url = AppScreenshotUrls.portalUrl(baseUrl, projectId, "");
			AppScreenshotService.Request request = new AppScreenshotService.Request(baseUrl, url, projectId,
					options.width(), options.height(), "desktop", options.fullPage(), options.selector(), null, 0,
					options.sessionId(), AppScreenshotSettings.AuthMode.SESSION, "monolith",
					new AppScreenshotRouteGuard(baseUrl, List.of(), false), false, 75, 1568, 2400,
					options.navTimeoutMs(), 2_000, 200, 30, 20, 1_500, false);
			return AppScreenshotBrowser.get().run("test-user",
					(browser, deadline) -> AppScreenshotService.capture(browser, request, deadline));
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new AssertionError(e);
		}
	}

	@Test
	void aPageIsCapturedWithItsErrorsAndBlockedRequests() throws Exception {
		assumeTrue(browserWorks, "no browser on this machine");
		AppScreenshotCapture result = capture("p1", defaults());

		assertEquals(200, result.httpStatus);
		assertEquals("Fixture App", result.title);
		assertFalse(result.blank);
		assertTrue(result.visibleText.contains("Hello fixture"));
		assertTrue(result.consoleErrors >= 1, "console errors: " + result.console);
		assertTrue(result.console.stream().anyMatch(line -> line.contains("boom from the app")));
		assertTrue(result.consoleWarnings >= 1);
		assertTrue(result.failedRequests.stream().anyMatch(line -> line.startsWith("404 GET") && line.contains("/api/missing")),
				"failed requests: " + result.failedRequests);
		assertFalse(result.failedRequests.stream().anyMatch(line -> line.contains("/api/ok")),
				"the app's own origin is allowed: " + result.failedRequests);
		assertTrue(result.blocked.stream().anyMatch(line -> line.contains("cdn.example.com")),
				"blocked: " + result.blocked);
		assertFalse(result.url.contains("?"));

		var image = ImageIO.read(new ByteArrayInputStream(result.imageBytes));
		assertNotNull(image);
		assertEquals(1280, image.getWidth());
		assertEquals(800, image.getHeight());
		assertEquals(1280, result.imageWidth);
		assertTrue(result.imageBytes.length > 1_000);
	}

	@Test
	void anEmptyPageIsFlaggedBlank() throws Exception {
		assumeTrue(browserWorks, "no browser on this machine");
		AppScreenshotCapture result = capture("p-blank", defaults());
		assertTrue(result.blank);
		assertEquals("Blank", result.title);
	}

	@Test
	void aTallPageIsCutAndShrunk() throws Exception {
		assumeTrue(browserWorks, "no browser on this machine");
		AppScreenshotCapture result = capture("p-tall", new Options(true, null, null, 15_000, 1280, 800));
		assertTrue(result.truncated);
		assertTrue(result.pageHeight >= 6000, "page height " + result.pageHeight);
		// the 1280x2400 capture is shrunk so its longest side is the 1568 px limit
		assertEquals(1568, result.imageHeight);
		assertTrue(Math.abs(result.imageWidth - 836) <= 2, "width " + result.imageWidth);
	}

	@Test
	void anElementCanBeCapturedAlone() throws Exception {
		assumeTrue(browserWorks, "no browser on this machine");
		AppScreenshotCapture result = capture("p1", new Options(false, "#box", null, 15_000, 1280, 800));
		assertTrue(Math.abs(result.imageWidth - 200) <= 2, "width " + result.imageWidth);
		assertTrue(Math.abs(result.imageHeight - 100) <= 2, "height " + result.imageHeight);
	}

	@Test
	void aSelectorThatMatchesNothingIsABadArgument() throws Exception {
		assumeTrue(browserWorks, "no browser on this machine");
		AppScreenshotException error = assertThrows(AppScreenshotException.class,
				() -> capture("p1", new Options(false, "#nothing", null, 15_000, 1280, 800)));
		assertEquals(Code.BAD_ARGUMENT, error.getCode());
	}

	@Test
	void aPageBehindALoginNeedsTheSessionCookie() throws Exception {
		assumeTrue(browserWorks, "no browser on this machine");
		AppScreenshotException denied = assertThrows(AppScreenshotException.class,
				() -> capture("p-auth", defaults()));
		assertEquals(Code.AUTH_REQUIRED, denied.getCode());

		AppScreenshotCapture allowed = capture("p-auth", new Options(false, null, SESSION, 15_000, 1280, 800));
		assertEquals(200, allowed.httpStatus);
		assertEquals("Private", allowed.title);
	}

	@Test
	void anAppThatWasNeverPublishedIsReported() throws Exception {
		assumeTrue(browserWorks, "no browser on this machine");
		AppScreenshotException error = assertThrows(AppScreenshotException.class,
				() -> capture("p-missing", defaults()));
		assertEquals(Code.NOT_PUBLISHED, error.getCode());
	}

	@Test
	void aSlowPageTimesOutAndTheBrowserStillWorksAfterwards() throws Exception {
		assumeTrue(browserWorks, "no browser on this machine");
		AppScreenshotException error = assertThrows(AppScreenshotException.class,
				() -> capture("p-slow", new Options(false, null, null, 1_000, 1280, 800)));
		assertEquals(Code.TIMEOUT, error.getCode());
		// the slot's own thread ends the slow request first; the next call then runs normally
		AppScreenshotCapture again = capture("p1", defaults());
		assertEquals(200, again.httpStatus);
	}
}
