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
package prerna.engine.impl;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import prerna.engine.api.IEngine;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.Settings;

/**
 * A SEMOSS home for tests of engines with a real python process in a real jail. Skipped where the
 * sandbox's programs or the python environment are missing.
 */
@EnabledOnOs(OS.LINUX)
public abstract class AbstractEngineSandboxLiveTests {

	/** Python for a test's own engine: runs {@code f} and keeps what it returned, or "refused". */
	protected static final String ATTEMPT = """
			import os
			import json
			def attempt(out, name, f):
			    try:
			        out[name] = str(f())
			    except Exception as e:
			        out[name] = "refused"
			def write(path, text):
			    with open(path, "w") as f:
			        f.write(text)
			    return "ok"
			""";

	private final List<IEngine> engines = new ArrayList<>();
	private Properties serverSettings;
	protected Path home;
	/** A file of another engine. */
	protected Path outside;

	@BeforeEach
	protected void aServerWithAPythonEnvironment() throws Exception {
		String python = System.getenv(Settings.PYTHONHOME) == null ? "/usr/lib/python/semossvenv"
				: System.getenv(Settings.PYTHONHOME);
		Assumptions.assumeTrue(Files.exists(Path.of(python, "bin/python3")), "no python environment at " + python);
		serverSettings = InternalUtility.getCoreProp();
		// not in /tmp, which nono itself opens up for a process's own temporary files
		home = Files.createTempDirectory(Path.of(System.getProperty("user.home")), ".eng-jail-").toRealPath();
		Files.createSymbolicLink(home.resolve("py"), Path.of("py").toRealPath());
		outside = Files.writeString(Files.createDirectories(home.resolve("function/other/assets")).resolve("secret.txt"),
				"secret");
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, home.toString());
		settings.setProperty(Constants.INSIGHT_CACHE_DIR, Files.createDirectory(home.resolve("InsightCache")).toString());
		settings.setProperty(Constants.CHROOT_DIR, Files.createDirectory(home.resolve("c")).toString());
		// a socket's path is limited to about 108 bytes, and this folder's is long
		settings.setProperty("NONO_IO_DIR", home.resolve("io").toString());
		settings.setProperty(Constants.CHROOT_ENABLE, "true");
		settings.setProperty("CHROOT_SYMLINK_PATHS", "/usr/lib/python,/usr/bin,/etc/ssl");
		settings.setProperty("SANDBOX_ENGINES", "true");
		settings.setProperty(Settings.PYTHONHOME, python);
		InternalUtility.setCoreProp(settings);
	}

	@AfterEach
	protected void stop() throws Exception {
		for (IEngine engine : engines) {
			engine.close();
		}
		InternalUtility.setCoreProp(serverSettings);
		if (home != null) {
			FileUtils.deleteQuietly(home.toFile());
		}
	}

	protected void use(String mode) {
		String[] program = mode.equals("NONO") ? new String[] { "nono", "--version" }
				: new String[] { "fakechroot", "--version" };
		Assumptions.assumeTrue(runs(program), program[0] + " is not installed");
		InternalUtility.getCoreProp().setProperty(Constants.SANDBOX_MODE, mode);
	}

	private static boolean runs(String... command) {
		try {
			Process p = new ProcessBuilder(command).redirectErrorStream(true).start();
			p.getInputStream().readAllBytes();
			return p.waitFor(10, TimeUnit.SECONDS) && p.exitValue() == 0;
		} catch (Exception e) {
			return false;
		}
	}

	/** The jails there are. */
	protected File[] jails() {
		return home.resolve("c").toFile().listFiles((dir, name) -> name.startsWith("eng-"));
	}

	/** Opens an engine that has its folder and its settings, and closes it when the test is over. */
	protected <T extends IEngine> T openEngine(T engine, String id, Properties smss) throws Exception {
		smss.setProperty(Constants.ENGINE, id);
		smss.setProperty(Constants.ENGINE_ALIAS, "Probe");
		closeAtTheEnd(engine);
		engine.open(smss);
		return engine;
	}

	/**
	 * Fails when the process reaches another engine's file or the server's environment. Opens the file,
	 * since asking for access is no test: nono refuses only the open. Also asks for a home folder, which
	 * libraries that read documents need.
	 */
	protected void assertJailed(Function<String, Object> python) {
		assertDoesNotThrow(() -> python.apply("str(__import__('pathlib').Path.home())"));
		for (String expression : List.of("open('" + outside + "').read()", "__import__('os').environ['JAVA_HOME']")) {
			assertThrows(RuntimeException.class, () -> python.apply(expression), expression);
		}
	}

	/** Skips the test on a machine that cannot download models. */
	protected static void needsHuggingFace() {
		Assumptions.assumeTrue(runs("curl", "-sfIL", "--max-time", "8", "-o", "/dev/null", "https://huggingface.co"),
				"huggingface.co cannot be reached");
	}

	/** Closes an engine when the test is over. */
	protected void closeAtTheEnd(IEngine engine) {
		engines.add(engine);
	}
}
