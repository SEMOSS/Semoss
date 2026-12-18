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

import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.microsoft.playwright.Browser;
import com.microsoft.playwright.BrowserType;
import com.microsoft.playwright.Playwright;

import prerna.reactor.agent.screenshot.AppScreenshotException.Code;

/**
 * The headless Chromium that {@code ScreenshotApp} uses, apart from the browser
 * the other Playwright features share.
 *
 * <p>
 * Playwright for Java is not thread-safe: a {@code Playwright} and everything it
 * creates must be used from the thread that created it. The pool is therefore a
 * set of slots, each with one thread of its own, its own {@code Playwright} and
 * its own {@code Browser}. A capture runs entirely on one slot's thread. A slot
 * starts its browser on first use, closes it after it has been idle, and
 * restarts it after a number of captures.
 *
 * <p>
 * Capacity is bounded twice: per user, and across the server. When the browser
 * cannot be started, a circuit breaker answers UNAVAILABLE at once for a while,
 * instead of trying a launch on every call.
 */
public final class AppScreenshotBrowser {

	private static final Logger classLogger = LogManager.getLogger(AppScreenshotBrowser.class);

	private static final AppScreenshotBrowser INSTANCE = new AppScreenshotBrowser();

	/** Extra time the caller waits beyond the capture's own deadline. */
	private static final long GRACE_MS = 5_000;
	/** Browser flags always set: no GPU, and no use of the small /dev/shm of a container. */
	private static final List<String> BASE_ARGS = List.of("--disable-gpu", "--disable-dev-shm-usage");

	/** One capture, run on a slot's thread. */
	@FunctionalInterface
	public interface Task<T> {
		T run(Browser browser, Deadline deadline) throws Exception;
	}

	/** The time a capture has left. */
	public static final class Deadline {
		private final long endNanos;

		public Deadline(long totalMs) {
			this.endNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(totalMs);
		}

		public long remainingMs() {
			return TimeUnit.NANOSECONDS.toMillis(endNanos - System.nanoTime());
		}

		/** The smaller of a step's own limit and the time left; throws when none is left. */
		public double limit(long stepMs) throws AppScreenshotException {
			long left = remainingMs();
			if (left <= 0) {
				throw new AppScreenshotException(Code.TIMEOUT, "The capture ran out of time.");
			}
			return Math.min(stepMs, left);
		}
	}

	/** One thread with its own Playwright and Chromium. */
	private static final class Slot {
		private final int number;
		private final ExecutorService executor;
		private final AtomicBoolean busy = new AtomicBoolean();
		// The fields below belong to the slot's thread
		private Playwright playwright;
		private Browser browser;
		private int captures;
		private volatile long lastUsedMs = System.currentTimeMillis();

		private Slot(int number) {
			this.number = number;
			this.executor = Executors.newSingleThreadExecutor(runnable -> {
				Thread thread = new Thread(runnable, "app-screenshot-slot-" + number);
				thread.setDaemon(true);
				return thread;
			});
		}

		/** Starts the browser when there is none or it has gone; runs on the slot's thread. */
		private Browser browser() {
			if (browser != null && !browser.isConnected()) {
				closeQuietly();
			}
			if (browser == null) {
				Playwright.CreateOptions create = new Playwright.CreateOptions();
				if (!AppScreenshotSettings.allowBrowserDownload()) {
					// Without this, Playwright downloads a missing browser on its first start
					create.setEnv(Map.of("PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD", "1"));
				}
				playwright = Playwright.create(create);
				BrowserType.LaunchOptions options = new BrowserType.LaunchOptions().setHeadless(true);
				List<String> args = new ArrayList<>(BASE_ARGS);
				args.addAll(AppScreenshotSettings.browserArgs());
				options.setArgs(args);
				String executable = AppScreenshotSettings.chromiumPath();
				if (!executable.isEmpty()) {
					options.setExecutablePath(Paths.get(executable));
				}
				browser = playwright.chromium().launch(options);
				captures = 0;
				classLogger.info("ScreenshotApp slot {}: browser started", number);
			}
			return browser;
		}

		/** Closes the browser and Playwright; runs on the slot's thread. */
		private void closeQuietly() {
			try {
				if (browser != null) {
					browser.close();
				}
			} catch (RuntimeException e) {
				classLogger.debug("ScreenshotApp slot {}: closing the browser failed: {}", number, e.getMessage());
			}
			try {
				if (playwright != null) {
					playwright.close();
				}
			} catch (RuntimeException e) {
				classLogger.debug("ScreenshotApp slot {}: closing Playwright failed: {}", number, e.getMessage());
			}
			browser = null;
			playwright = null;
		}
	}

	private final Object poolLock = new Object();
	private BlockingQueue<Slot> freeSlots;
	private List<Slot> slots;
	private Semaphore global;
	private ScheduledExecutorService sweeper;
	private final ConcurrentHashMap<String, Semaphore> perUser = new ConcurrentHashMap<>();
	private volatile long breakerOpenUntilMs;

	private AppScreenshotBrowser() {
	}

	public static AppScreenshotBrowser get() {
		return INSTANCE;
	}

	/**
	 * Runs a capture on a free slot's thread and waits for its result.
	 *
	 * @param userKey who is asking, for the per-user limit
	 * @param task    the capture
	 * @return what the capture returned
	 * @throws AppScreenshotException BUSY when no slot frees within the queue wait,
	 *                                UNAVAILABLE when the browser cannot start,
	 *                                TIMEOUT when the capture overruns, or whatever
	 *                                the capture itself threw
	 * @throws InterruptedException   when the caller is stopped; the capture is
	 *                                then left to end at its own deadline
	 */
	public <T> T run(String userKey, Task<T> task) throws AppScreenshotException, InterruptedException {
		long now = System.currentTimeMillis();
		if (now < breakerOpenUntilMs) {
			throw new AppScreenshotException(Code.UNAVAILABLE,
					"The screenshot browser could not be started a moment ago; it will be tried again in "
							+ Math.max(1, (breakerOpenUntilMs - now) / 1000) + " s. Ask an administrator to check "
							+ "that Playwright's Chromium is installed.");
		}
		ensurePool();

		long queueWaitMs = AppScreenshotSettings.queueWaitMs();
		Semaphore user = perUser.computeIfAbsent(userKey == null ? "anonymous" : userKey,
				key -> new Semaphore(AppScreenshotSettings.maxConcurrentPerUser(), true));
		if (!user.tryAcquire(queueWaitMs, TimeUnit.MILLISECONDS)) {
			throw busy();
		}
		boolean globalHeld = false;
		Slot slot = null;
		try {
			if (!global.tryAcquire(queueWaitMs, TimeUnit.MILLISECONDS)) {
				throw busy();
			}
			globalHeld = true;
			slot = freeSlots.poll();
			if (slot == null) {
				throw busy();
			}
		} finally {
			if (slot == null) {
				if (globalHeld) {
					global.release();
				}
				user.release();
			}
		}

		long totalMs = AppScreenshotSettings.totalTimeoutMs();
		Deadline deadline = new Deadline(totalMs);
		Slot chosen = slot;
		Callable<T> job = () -> {
			chosen.busy.set(true);
			try {
				Browser browser;
				try {
					browser = chosen.browser();
				} catch (RuntimeException e) {
					chosen.closeQuietly();
					openBreaker(e);
					throw new AppScreenshotException(Code.UNAVAILABLE,
							"The screenshot browser could not be started: " + firstLine(e.getMessage())
									+ ". An administrator must install Playwright's Chromium on the server, or set "
									+ "APP_SCREENSHOT_CHROMIUM_PATH (or APP_SCREENSHOT_ALLOW_BROWSER_DOWNLOAD=true).",
							e);
				}
				try {
					return task.run(browser, deadline);
				} finally {
					chosen.captures++;
					chosen.lastUsedMs = System.currentTimeMillis();
					if (chosen.captures >= AppScreenshotSettings.browserRecycleAfter()) {
						chosen.closeQuietly();
					}
				}
			} finally {
				chosen.busy.set(false);
				freeSlots.add(chosen);
				global.release();
				user.release();
			}
		};

		java.util.concurrent.Future<T> future;
		try {
			future = chosen.executor.submit(job);
		} catch (RejectedExecutionException e) {
			freeSlots.add(chosen);
			global.release();
			user.release();
			throw new AppScreenshotException(Code.UNAVAILABLE, "The screenshot browser is shutting down.", e);
		}
		try {
			return future.get(totalMs + GRACE_MS, TimeUnit.MILLISECONDS);
		} catch (TimeoutException e) {
			throw new AppScreenshotException(Code.TIMEOUT,
					"The screenshot did not finish within " + (totalMs / 1000) + " s.");
		} catch (ExecutionException e) {
			Throwable cause = e.getCause();
			if (cause instanceof AppScreenshotException known) {
				throw known;
			}
			throw new AppScreenshotException(Code.CAPTURE_FAILED,
					"The screenshot failed: " + firstLine(cause == null ? e.getMessage() : cause.getMessage()), cause);
		}
	}

	/** Whether the browser start failed recently and calls are being refused. */
	public boolean isBreakerOpen() {
		return System.currentTimeMillis() < breakerOpenUntilMs;
	}

	/** Closes every slot's browser now; for tests and shutdown. */
	public void shutdown() {
		synchronized (poolLock) {
			if (slots == null) {
				return;
			}
			for (Slot slot : slots) {
				try {
					slot.executor.submit(slot::closeQuietly).get(10, TimeUnit.SECONDS);
				} catch (Exception e) {
					classLogger.debug("ScreenshotApp slot {}: shutdown did not finish: {}", slot.number,
							e.getMessage());
				}
				slot.executor.shutdown();
			}
			if (sweeper != null) {
				sweeper.shutdownNow();
			}
			slots = null;
			freeSlots = null;
			global = null;
			sweeper = null;
			perUser.clear();
		}
	}

	private void ensurePool() {
		synchronized (poolLock) {
			if (slots != null) {
				return;
			}
			int size = AppScreenshotSettings.maxConcurrent();
			List<Slot> created = new ArrayList<>();
			BlockingQueue<Slot> free = new LinkedBlockingQueue<>();
			for (int i = 0; i < size; i++) {
				Slot slot = new Slot(i + 1);
				created.add(slot);
				free.add(slot);
			}
			slots = created;
			freeSlots = free;
			global = new Semaphore(size, true);
			sweeper = Executors.newSingleThreadScheduledExecutor(runnable -> {
				Thread thread = new Thread(runnable, "app-screenshot-idle-sweeper");
				thread.setDaemon(true);
				return thread;
			});
			sweeper.scheduleWithFixedDelay(this::closeIdleBrowsers, 1, 1, TimeUnit.MINUTES);
		}
	}

	/** Asks each idle slot to close its browser. The slot's own thread does the closing. */
	private void closeIdleBrowsers() {
		long idleMs = TimeUnit.MINUTES.toMillis(AppScreenshotSettings.browserIdleMinutes());
		List<Slot> current = slots;
		if (current == null) {
			return;
		}
		for (Slot slot : current) {
			if (!slot.busy.get() && System.currentTimeMillis() - slot.lastUsedMs >= idleMs) {
				try {
					slot.executor.execute(() -> {
						if (slot.browser != null && System.currentTimeMillis() - slot.lastUsedMs >= idleMs) {
							slot.closeQuietly();
							classLogger.info("ScreenshotApp slot {}: idle browser closed", slot.number);
						}
					});
				} catch (RejectedExecutionException e) {
					// The pool is shutting down
				}
			}
		}
	}

	private void openBreaker(Exception cause) {
		breakerOpenUntilMs = System.currentTimeMillis()
				+ TimeUnit.MINUTES.toMillis(AppScreenshotSettings.breakerMinutes());
		classLogger.error("ScreenshotApp: the browser could not be started; refusing calls for {} min",
				AppScreenshotSettings.breakerMinutes(), cause);
	}

	private static AppScreenshotException busy() {
		return new AppScreenshotException(Code.BUSY,
				"Other screenshots are being taken right now. Try again in a moment.");
	}

	private static String firstLine(String message) {
		if (message == null) {
			return "unknown error";
		}
		int end = message.indexOf('\n');
		String line = end < 0 ? message : message.substring(0, end);
		return line.length() > 300 ? line.substring(0, 300) : line;
	}
}
