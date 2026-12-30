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

package prerna.logging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.List;
import java.util.Properties;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.util.Constants;
import prerna.util.InternalUtility;

class AppLogManagerTest {

	@TempDir
	File tempDir;

	@Test
	void applicationLoggingIsOptIn() {
		Properties properties = InternalUtility.getCoreProp();
		String previous = properties.getProperty(Constants.APP_LOGGING_ENABLED);
		try {
			properties.remove(Constants.APP_LOGGING_ENABLED);
			assertFalse(AppLogManager.isEnabled());
			assertFalse(AppLogManager.shouldCaptureEvent(
					"project-1", "project-1", "reactors.GenerateReport"));

			properties.setProperty(Constants.APP_LOGGING_ENABLED, "false");
			assertFalse(AppLogManager.isEnabled());
			assertFalse(AppLogManager.shouldCaptureEvent(
					"project-1", "project-1", "reactors.GenerateReport"));

			properties.setProperty(Constants.APP_LOGGING_ENABLED, "true");
			assertTrue(AppLogManager.isEnabled());
			assertTrue(AppLogManager.shouldCaptureEvent(
					"project-1", "project-1", "reactors.GenerateReport"));
			assertFalse(AppLogManager.shouldCaptureEvent(
					"project-1", "project-2", "reactors.GenerateReport"));
		} finally {
			if (previous == null) {
				properties.remove(Constants.APP_LOGGING_ENABLED);
			} else {
				properties.setProperty(Constants.APP_LOGGING_ENABLED, previous);
			}
		}
	}

	@Test
	void capturesFrameworkWarningsAndErrorsButNotInfo() {
		Properties properties = InternalUtility.getCoreProp();
		String previous = properties.getProperty(Constants.APP_LOGGING_ENABLED);
		try {
			properties.setProperty(Constants.APP_LOGGING_ENABLED, "true");
			assertTrue(AppLogManager.shouldCaptureEvent("p1", "p1", "prerna.sablecc2.PixelRunner", Level.ERROR));
			assertTrue(AppLogManager.shouldCaptureEvent("p1", "p1", "prerna.om.Insight", Level.WARN));
			assertFalse(AppLogManager.shouldCaptureEvent("p1", "p1", "prerna.om.Insight", Level.INFO));
			assertFalse(AppLogManager.shouldCaptureEvent("p1", "p2", "prerna.om.Insight", Level.ERROR));
		} finally {
			if (previous == null) {
				properties.remove(Constants.APP_LOGGING_ENABLED);
			} else {
				properties.setProperty(Constants.APP_LOGGING_ENABLED, previous);
			}
		}
	}

	@Test
	void writesAppInfoAndFrameworkErrorsToProjectFile() throws Exception {
		Properties properties = InternalUtility.getCoreProp();
		String prevEnabled = properties.getProperty(Constants.APP_LOGGING_ENABLED);
		String prevDir = properties.getProperty("APP_LOG_DIRECTORY");
		try {
			properties.setProperty(Constants.APP_LOGGING_ENABLED, "true");
			properties.setProperty("APP_LOG_DIRECTORY", tempDir.getAbsolutePath());
			AppLogManager.ensureAppender("e2e-proj", "E2E");

			try (var ctx = org.apache.logging.log4j.CloseableThreadContext.put("projectId", "e2e-proj")) {
				org.apache.logging.log4j.LogManager.getLogger("someapp.Reactor").info("app-info-line");
				org.apache.logging.log4j.LogManager.getLogger("prerna.sablecc2.PixelRunner").error("framework-error-line");
				org.apache.logging.log4j.LogManager.getLogger("prerna.om.Insight").info("framework-info-line");
			}

			String content = java.nio.file.Files.readString(
					tempDir.toPath().resolve("e2e-proj").resolve("app.log"));
			assertTrue(content.contains("app-info-line"), content);
			assertTrue(content.contains("framework-error-line"), content);
			assertFalse(content.contains("framework-info-line"), content);
		} finally {
			restore(properties, Constants.APP_LOGGING_ENABLED, prevEnabled);
			restore(properties, "APP_LOG_DIRECTORY", prevDir);
		}
	}

	private static void restore(Properties properties, String key, String previous) {
		if (previous == null) {
			properties.remove(key);
		} else {
			properties.setProperty(key, previous);
		}
	}

	@Test
	void defaultsToProjectVersionAssetsLogsAndGitIgnoresIt() throws Exception {
		Properties properties = InternalUtility.getCoreProp();
		String prevDir = properties.getProperty("APP_LOG_DIRECTORY");
		String prevBase = prop(Constants.BASE_FOLDER);
		try {
			properties.remove("APP_LOG_DIRECTORY");
			prop(Constants.BASE_FOLDER, tempDir.getAbsolutePath());
			Files.createDirectories(tempDir.toPath().resolve("project").resolve("Project One__project-1")
					.resolve("app_root").resolve("version").resolve("assets"));

			String logPath = AppLogManager.getLogFilePath("project-1", "Project One");
			String normalized = logPath.replace('\\', '/');
			assertTrue(normalized.endsWith("/version/assets/logs/app.log"), normalized);

			prerna.util.git.GitRepoUtils.ensureGitIgnoreEntry(
					new java.io.File(logPath).getParentFile().getParentFile().getParent(), "assets/logs/");
			prerna.util.git.GitRepoUtils.ensureGitIgnoreEntry(
					new java.io.File(logPath).getParentFile().getParentFile().getParent(), "assets/logs/");
			java.util.List<String> lines = java.nio.file.Files.readAllLines(new java.io.File(
					new java.io.File(logPath).getParentFile().getParentFile().getParent(), ".gitignore").toPath());
			assertEquals(1, lines.stream().filter("assets/logs/"::equals).count());
		} finally {
			restore(properties, "APP_LOG_DIRECTORY", prevDir);
			prop(Constants.BASE_FOLDER, prevBase);
		}
	}

	private static String prop(String key) {
		return InternalUtility.getCoreProp().getProperty(key);
	}

	private static void prop(String key, String value) {
		restore(InternalUtility.getCoreProp(), key, value);
	}

	@Test
	void capturesProjectLoggersAndExplicitLogMessagesOnly() {
		assertTrue(AppLogManager.isApplicationLogger("com.example.semoss.reactors.CustomReactor"));
		assertTrue(AppLogManager.isApplicationLogger("reactors.GenerateReport"));
		assertTrue(AppLogManager.isApplicationLogger("prerna.reactor.LogMessage"));

		assertFalse(AppLogManager.isApplicationLogger("prerna.om.Insight"));
		assertFalse(AppLogManager.isApplicationLogger("prerna.logging.SearchAppLogsReactor"));
		assertFalse(AppLogManager.isApplicationLogger("EngineLogger"));
	}

	@Test
	void returnsDatedAndLegacyArchivesNewestFirst() throws Exception {
		String previousDir = prop("APP_LOG_DIRECTORY");
		try {
			prop("APP_LOG_DIRECTORY", tempDir.getAbsolutePath());
			File active = writeLog("app.log", "active", Instant.parse("2026-09-24T12:03:00Z"));
			File newest = writeLog("app.log.2026-09-24.1", "newest", Instant.parse("2026-09-24T12:02:00Z"));
			File older = writeLog("app.log.2026-09-23.2", "older", Instant.parse("2026-09-23T12:00:00Z"));
			File legacy = writeLog("app.log.1", "legacy", Instant.parse("2026-09-22T12:00:00Z"));
			writeLog("app.log.pre-filter", "ignored", Instant.parse("2026-09-25T12:00:00Z"));

			assertEquals(List.of(active, newest, older, legacy),
					AppLogManager.getLogFiles("project-1", "Project One"));
		} finally {
			prop("APP_LOG_DIRECTORY", previousDir);
		}
	}

	private File writeLog(String name, String content, Instant modified) throws Exception {
		File directory = tempDir.toPath().resolve("project-1").toFile();
		assertTrue(directory.mkdirs() || directory.isDirectory());
		File file = new File(directory, name);
		Files.writeString(file.toPath(), content);
		Files.setLastModifiedTime(file.toPath(), FileTime.from(modified));
		return file;
	}
}
