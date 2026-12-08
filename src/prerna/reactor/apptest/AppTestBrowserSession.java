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
package prerna.reactor.apptest;

import java.io.IOException;
import java.net.URI;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.sun.net.httpserver.HttpServer;
import com.google.gson.JsonParser;
import com.microsoft.playwright.Browser;
import com.microsoft.playwright.BrowserContext;
import com.microsoft.playwright.BrowserType;
import com.microsoft.playwright.Page;
import com.microsoft.playwright.Playwright;
import com.microsoft.playwright.PlaywrightException;
import com.microsoft.playwright.Route;
import com.microsoft.playwright.options.ColorScheme;
import com.microsoft.playwright.options.ReducedMotion;
import com.microsoft.playwright.options.ServiceWorkerPolicy;
import com.microsoft.playwright.options.WaitUntilState;

import prerna.util.Utility;

/** Owns a browser and, for TinyBrowser, its private native daemon and profile. */
final class AppTestBrowserSession implements AutoCloseable {
    static final String BINARY_PROPERTY = "APP_TEST_TINYBROWSER_PATH";
    private static final Logger LOGGER = LogManager.getLogger(AppTestBrowserSession.class);
    private final boolean tinyBrowser;
    private Browser browser;
    private Process process;
    private Path directory;
    private Thread shutdownHook;
    private Thread watchdog;

    static final class Failure extends RuntimeException {
        private static final long serialVersionUID = 1L;
        final String code;

        Failure(String code, String message, Throwable cause) {
            super(message, cause);
            this.code = code;
        }
    }

    private AppTestBrowserSession(boolean tinyBrowser) {
        this.tinyBrowser = tinyBrowser;
    }

    static AppTestBrowserSession open(Playwright playwright, AppTestBrowserOptions options,
            boolean tinyBrowser, long deadline) {
        var session = new AppTestBrowserSession(tinyBrowser);
        try {
            if (tinyBrowser) {
                if (!options.headless() || options.keepOpen()) {
                    throw new Failure("TEST_BROWSER_HEADLESS_REQUIRED",
                            "TinyBrowser supports headless playback only; use headless=true and keepOpen=false.", null);
                }
                URI endpoint = session.start(deadline);
                try {
                    session.browser = playwright.chromium().connectOverCDP(endpoint.toString(),
                            new BrowserType.ConnectOverCDPOptions().setTimeout(remaining(deadline, 15_000)));
                } catch (RuntimeException failure) {
                    throw new Failure("TEST_BROWSER_CDP_FAILED",
                            "Could not attach Playwright to TinyBrowser over CDP. Check the installed TinyBrowser version and backend process logs.", failure);
                }
                session.verifyInterception(deadline);
            } else {
                session.browser = playwright.chromium().launch(new BrowserType.LaunchOptions()
                        .setHeadless(options.headless()).setTimeout(remaining(deadline, 30_000)));
            }
            return session;
        } catch (RuntimeException | Error failure) {
            if (tinyBrowser) LOGGER.warn("TinyBrowser app-test startup/compatibility check failed: {}", failure.getMessage(), failure);
            session.close();
            throw failure;
        }
    }

    boolean isTinyBrowser() {
        return tinyBrowser;
    }

    BrowserContext newContext() {
        var options = new Browser.NewContextOptions().setViewportSize(1280, 900)
                .setLocale("en-US").setTimezoneId("UTC")
                .setColorScheme(ColorScheme.LIGHT).setServiceWorkers(ServiceWorkerPolicy.BLOCK);
        // TinyBrowser 0.0.19 rejects non-default reduced-motion emulation. The runner's
        // animation-disabling stylesheet still applies; this is not equivalent media emulation.
        if (tinyBrowser) {
            // CDP page initialization otherwise asks for an OS window, which TinyBrowser
            // does not have. Apply the fixed viewport immediately after page creation.
            options.setViewportSize(null);
        } else {
            options.setReducedMotion(ReducedMotion.REDUCE).setDeviceScaleFactor(1.0);
        }
        try {
            return browser.newContext(options);
        } catch (RuntimeException failure) {
            Failure unsupported = providerFailure(failure, tinyBrowser);
            if (unsupported != null) throw unsupported;
            throw failure;
        }
    }

    Page newPage(BrowserContext context) {
        Page page = context.newPage();
        if (tinyBrowser) page.setViewportSize(1280, 900);
        return page;
    }

    void describe(Map<String, Object> metadata) {
        metadata.put("browserEngine", tinyBrowser ? "TINYBROWSER" : "CHROMIUM");
        String version = browser.version();
        if (version != null && version.matches("[A-Za-z0-9._+/-]{1,80}")) metadata.put("browserVersion", version);
        if (tinyBrowser) metadata.put("browserWarning",
                "Experimental TinyBrowser/CDP playback. Reduced-motion media emulation is unavailable; results do not establish Chromium compatibility.");
    }

    private URI start(long deadline) {
        String configured = Utility.getDIHelperProperty(BINARY_PROPERTY);
        String binary = configured == null || configured.isBlank()
                ? (System.getProperty("os.name", "").startsWith("Windows") ? "tinybrowser.exe" : "tinybrowser")
                : configured.trim();
        String stage = "creating the temporary browser directory";
        try {
            directory = Files.createTempDirectory("semoss-app-test-browser-");
            Path stdout = directory.resolve("ready.json");
            var builder = new ProcessBuilder(binary, "daemon", "serve", "--profile", "semoss-" + UUID.randomUUID(),
                    "--port", "0", "--log-file", directory.resolve("browser.log").toString());
            builder.environment().put("XDG_DATA_HOME", directory.toString());
            builder.environment().put("XDG_RUNTIME_DIR", directory.toString());
            builder.redirectOutput(stdout.toFile());
            builder.redirectError(directory.resolve("startup.log").toFile());
            stage = "launching the native executable";
            process = builder.start();
            shutdownHook = new Thread(this::stopProcess, "app-test-tinybrowser-cleanup");
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            watchdog = Thread.ofVirtual().name("app-test-tinybrowser-deadline").start(() -> {
                try {
                    TimeUnit.NANOSECONDS.sleep(Math.max(1, deadline - System.nanoTime()));
                    stopProcess();
                } catch (InterruptedException ignored) { /* The owning run closed first. */ }
            });
            stage = "reading daemon readiness";
            long until = System.nanoTime() + (long) remaining(deadline, 30_000) * 1_000_000;
            while (System.nanoTime() < until) {
                if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
                if (!process.isAlive()) throw new Failure("TEST_BROWSER_START_FAILED",
                        "TinyBrowser exited before becoming ready (exit code " + process.exitValue()
                        + "). Check binary/platform compatibility and OS sandbox availability.", null);
                if (Files.exists(stdout)) {
                    if (Files.size(stdout) > 16_384) throw new IOException("Readiness output exceeded its bound");
                    String text = Files.readString(stdout, StandardCharsets.UTF_8);
                    int newline = text.indexOf('\n');
                    if (newline >= 0) return endpoint(text.substring(0, newline), process.pid());
                }
                Thread.sleep(25);
            }
            throw new Failure("TEST_BROWSER_START_TIMEOUT", "TinyBrowser did not become ready before its startup deadline.", null);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new Failure("TEST_BROWSER_CANCELLED", "TinyBrowser startup was interrupted; no app was tested.", failure);
        } catch (IOException failure) {
            String detail = String.valueOf(failure.getMessage()).replaceAll("[\\p{Cntrl}]", " ");
            if (detail.length() > 600) detail = detail.substring(0, 600) + "...";
            throw new Failure("TEST_BROWSER_START_FAILED",
                    "Could not start TinyBrowser while " + stage + ": " + detail
                    + ". Backend platform: " + System.getProperty("os.name", "unknown") + "/"
                    + System.getProperty("os.arch", "unknown") + ". "
                    + (stage.equals("launching the native executable")
                            ? "Install a compatible native binary on the backend PATH or set " + BINARY_PROPERTY
                                + " in RDF_Map.prop to its executable path; verify it runs under the backend account. "
                            : "Check the backend account's temporary-directory permissions and available disk space. ")
                    + "No browser was downloaded or substituted.", failure);
        }
    }

    /** Never attach to an unrelated/reused profile or a non-loopback endpoint. */
    static URI endpoint(String json, long expectedPid) {
        try {
            var ready = JsonParser.parseString(json).getAsJsonObject();
            URI endpoint = URI.create(ready.get("url").getAsString());
            if (ready.get("pid").getAsLong() != expectedPid || !"http".equals(endpoint.getScheme())
                    || !"127.0.0.1".equals(endpoint.getHost()) || endpoint.getPort() < 1 || endpoint.getPort() > 65535
                    || endpoint.getUserInfo() != null || endpoint.getQuery() != null || endpoint.getFragment() != null
                    || !(endpoint.getPath().isEmpty() || endpoint.getPath().equals("/"))) {
                throw new IllegalArgumentException("Invalid readiness endpoint");
            }
            return endpoint;
        } catch (RuntimeException failure) {
            throw new Failure("TEST_BROWSER_INVALID_ENDPOINT", "TinyBrowser returned an invalid or unowned CDP readiness endpoint.", failure);
        }
    }

    /** Exercise required routing with synthetic data before supplying any app or session. */
    private void verifyInterception(long deadline) {
        String phase = "context creation";
        HttpServer sentinel;
        try {
            sentinel = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (IOException failure) {
            throw new Failure("TEST_BROWSER_PROBE_FAILED", "Could not bind the local browser interception check.", failure);
        }
        AtomicInteger forwarded = new AtomicInteger();
        sentinel.createContext("/", exchange -> {
            forwarded.incrementAndGet();
            exchange.sendResponseHeaders(500, -1);
            exchange.close();
        });
        sentinel.start();
        String origin = "http://127.0.0.1:" + sentinel.getAddress().getPort();
        try (BrowserContext context = newContext()) {
            AtomicInteger supplied = new AtomicInteger();
            AtomicInteger blocked = new AtomicInteger();
            context.route("**/*", route -> {
                String url = route.request().url();
                if (url.equals(origin + "/probe")) {
                    route.fulfill(new Route.FulfillOptions().setContentType("text/html").setBody(
                            "<!doctype html><button data-testid='probe'>Ready</button>"));
                } else if (url.equals(origin + "/fixture")) {
                    supplied.incrementAndGet();
                    route.fulfill(new Route.FulfillOptions().setContentType("text/plain").setBody("isolated"));
                } else {
                    if (url.equals(origin + "/blocked")) blocked.incrementAndGet();
                    route.abort();
                }
            });
            phase = "page creation";
            Page page = newPage(context);
            page.setDefaultTimeout(remaining(deadline, 10_000));
            phase = "document fulfillment";
            page.navigate(origin + "/probe", new Page.NavigateOptions()
                    .setWaitUntil(WaitUntilState.DOMCONTENTLOADED).setTimeout(remaining(deadline, 10_000)));
            phase = "fetch fulfillment/blocking";
            Object result = page.evaluate("async () => { const value = await fetch('/fixture').then(r=>r.text());"
                    + " let blocked = false; try { await fetch('/blocked'); } catch { blocked = true; }"
                    + " return value === 'isolated' && blocked; }");
            boolean visible = page.locator("[data-testid='probe']").isVisible();
            if (!Boolean.TRUE.equals(result) || supplied.get() != 1 || blocked.get() != 1 || forwarded.get() != 0 || !visible) {
                throw new IllegalStateException("Required browser checks failed: fulfilled=" + supplied.get()
                        + ", blocked=" + blocked.get() + ", forwarded=" + forwarded.get() + ", visible=" + visible);
            }
        } catch (RuntimeException | AssertionError failure) {
            throw new Failure("TEST_BROWSER_UNSUPPORTED",
                    "TinyBrowser failed the required Playwright check during " + phase + operation(failure)
                    + ". No app or source database was accessed. "
                    + "Use a compatible TinyBrowser build or disable APP_TEST_USE_TINYBROWSER; isolation was not bypassed.", failure);
        } finally {
            sentinel.stop(0);
        }
    }

    static Failure providerFailure(Throwable failure, boolean tinyBrowser) {
        if (failure instanceof Failure known) return known;
        if (tinyBrowser && failure instanceof PlaywrightException) {
            String message = String.valueOf(failure.getMessage());
            if (message.contains("Protocol error") || message.contains("wasn't found")) {
                return new Failure("TEST_BROWSER_UNSUPPORTED",
                        "TinyBrowser does not support a Playwright operation required by this run" + operation(failure)
                        + ". No alternate browser or database connection was used.", failure);
            }
        }
        return null;
    }

    /** Only a protocol method name is safe to expose; never return the exception's URL or page content. */
    private static String operation(Throwable failure) {
        var match = java.util.regex.Pattern.compile("Protocol error \\(([A-Za-z0-9_.]+)\\)")
                .matcher(String.valueOf(failure.getMessage()));
        return match.find() ? " (" + match.group(1) + ")" : "";
    }

    private static double remaining(long deadline, long maximumMs) {
        double value = Math.min(maximumMs, (deadline - System.nanoTime()) / 1_000_000.0);
        if (value <= 0 || Thread.currentThread().isInterrupted()) {
            throw new Failure("TEST_BROWSER_CANCELLED", "The browser run deadline expired or execution was interrupted.", null);
        }
        return value;
    }

    @Override
    public void close() {
        try {
            // End the native process first so a broken CDP transport cannot delay its cleanup.
            if (tinyBrowser) stopProcess();
            if (browser != null) browser.close();
        } catch (RuntimeException failure) {
            LOGGER.warn("App test browser connection did not close cleanly");
        } finally {
            stopProcess();
            if (shutdownHook != null) {
                try { Runtime.getRuntime().removeShutdownHook(shutdownHook); }
                catch (IllegalStateException ignored) { /* Shutdown hook owns final cleanup. */ }
            }
        }
    }

    private synchronized void stopProcess() {
        boolean interrupted = Thread.interrupted();
        try {
            if (watchdog != null && watchdog != Thread.currentThread()) watchdog.interrupt();
            if (process != null) {
                List<ProcessHandle> descendants = process.descendants().toList();
                process.destroy();
                try { process.waitFor(2, TimeUnit.SECONDS); }
                catch (InterruptedException failure) { interrupted = true; }
                descendants.stream().filter(ProcessHandle::isAlive).forEach(ProcessHandle::destroyForcibly);
                process.descendants().filter(ProcessHandle::isAlive).forEach(ProcessHandle::destroyForcibly);
                if (process.isAlive()) process.destroyForcibly();
                try { process.waitFor(1, TimeUnit.SECONDS); }
                catch (InterruptedException failure) { interrupted = true; }
            }
            if (directory != null) {
                try (var paths = Files.walk(directory)) {
                    for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
                } catch (IOException failure) {
                    LOGGER.warn("Could not remove temporary app test browser profile");
                }
                directory = null;
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
