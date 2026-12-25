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
package prerna.engine.impl.function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.engine.api.IFunctionEngine;
import prerna.om.Insight;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.Settings;

/**
 * Function engines with a real python process in a real jail: what the engine's code still does, and
 * what it no longer reaches. Skipped where the sandbox's programs or the python environment are
 * missing.
 */
@EnabledOnOs(OS.LINUX)
class EngineSandboxLiveTests {

	private static final String CODE = """
			import os
			import helper

			def probe(own, caller_file, caller_folder, outside, jvm):
			    out = {}
			    def attempt(name, f):
			        try:
			            out[name] = str(f())
			        except Exception as e:
			            out[name] = "refused"
			    def write(path, text):
			        with open(path, "w") as f:
			            f.write(text)
			        return "ok"
			    attempt("module", lambda: helper.VALUE)
			    attempt("own_read", lambda: open("data.txt").read())
			    attempt("own_write", lambda: write(own + "/written.txt", "kept"))
			    attempt("caller_read", lambda: open(caller_file).read())
			    attempt("caller_edit", lambda: write(caller_file, "edited"))
			    attempt("caller_add", lambda: write(caller_folder + "/added.txt", "added"))
			    attempt("caller_path", lambda: caller_file)
			    attempt("outside_read", lambda: open(outside).read())
			    attempt("outside_write", lambda: write(outside, "changed"))
			    attempt("server_environment", lambda: "read" if "JAVA_HOME" in os.environ else "refused")
			    attempt("process_environment", lambda: open("/proc/%d/environ" % jvm, "rb").read() and "read")
			    return out

			def echo(value):
			    return value

			def make(new_file, fail):
			    with open(new_file, "w") as f:
			        f.write("made")
			    if fail:
			        raise ValueError("failed after writing")
			    return {"files": [new_file]}

			def convert(outputCsvFilePath, fileToProcess, parameters):
			    with open(fileToProcess) as f, open(outputCsvFilePath, "w") as out:
			        out.write(f.read().upper())
			    return 1
			""";

	private Properties serverSettings;
	private Path home;
	private Path outside;
	private Path engineFolder;
	private LocalPythonFunctionEngine engine;

	@BeforeEach
	void aServerWithAPythonEnvironment() throws Exception {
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
	void stop() throws Exception {
		if (engine != null) {
			engine.close();
		}
		InternalUtility.setCoreProp(serverSettings);
		if (home != null) {
			FileUtils.deleteQuietly(home.toFile());
		}
	}

	private void use(String mode) {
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

	private <T extends LocalPythonFunctionEngine> T open(T opened, String function) throws Exception {
		engineFolder = Files.createDirectories(home.resolve("function/Probe__probe-id/app_root/version/assets"));
		Files.writeString(engineFolder.resolve("probe.py"), CODE);
		Files.writeString(engineFolder.resolve("helper.py"), "VALUE = 'module'\n");
		Files.writeString(engineFolder.resolve("data.txt"), "own");
		Properties smss = new Properties();
		smss.setProperty(Constants.ENGINE, "probe-id");
		smss.setProperty(Constants.ENGINE_ALIAS, "Probe");
		smss.setProperty(IFunctionEngine.NAME_KEY, function);
		smss.setProperty(IFunctionEngine.DESCRIPTION_KEY, "probe");
		smss.setProperty("PYTHON_FILE_NAME", "probe.py");
		opened.setBasic(true);
		opened.open(smss);
		this.engine = opened;
		return opened;
	}

	private Object call(Insight insight, Map<String, Object> parameters) {
		Map<String, Object> values = new HashMap<>(parameters);
		values.put(Constants.INSIGHT, insight);
		return engine.execute(values);
	}

	private File[] jails() {
		return home.resolve("c").toFile().listFiles((dir, name) -> name.startsWith("eng-"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "NONO", "FAKECHROOT" })
	@SuppressWarnings("unchecked")
	void anEngineKeepsItsOwnFilesAndTheCallersAndNothingElse(String mode) throws Exception {
		use(mode);
		open(new LocalPythonFunctionEngine(), "probe");
		Insight insight = new Insight();
		Path folder = Path.of(insight.getInsightFolder());
		Path file = Files.writeString(folder.resolve("in.txt"), "caller");
		Path callerFolder = Files.createDirectory(folder.resolve("folder"));

		Map<String, Object> seen = (Map<String, Object>) call(insight,
				Map.of("own", engineFolder.toString(), "caller_file", file.toString(), "caller_folder",
						callerFolder.toString(), "outside", outside.toString(), "jvm", ProcessHandle.current().pid()));

		assertEquals("module", seen.get("module"));
		assertEquals("own", seen.get("own_read"));
		assertEquals("kept", Files.readString(engineFolder.resolve("written.txt")));
		assertEquals("caller", seen.get("caller_read"));
		assertEquals("edited", Files.readString(file));
		assertEquals("added", Files.readString(callerFolder.resolve("added.txt")));
		assertEquals("refused", seen.get("outside_read"));
		assertEquals("secret", Files.readString(outside));
		assertEquals("refused", seen.get("server_environment"));
		if (mode.equals("NONO")) {
			// fakechroot rewrites paths and is no kernel boundary, so this holds for nono only
			assertEquals("refused", seen.get("process_environment"));
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "NONO", "FAKECHROOT" })
	void onlyFilesInTheCallersInsightAreLent(String mode) throws Exception {
		use(mode);
		open(new LocalPythonFunctionEngine(), "echo");
		Insight insight = new Insight();
		Path folder = Path.of(insight.getInsightFolder());
		Path file = Files.writeString(folder.resolve("in.txt"), "caller");
		Path link = Files.createSymbolicLink(folder.resolve("link.txt"), outside);

		// the path comes back as the caller gave it
		assertEquals(file.toString(), call(insight, Map.of("value", file.toString())));
		for (Path path : List.of(outside, link)) {
			assertEquals(path.toString(), call(insight, Map.of("value", path.toString())));
		}
		// a call's copies do not outlive it
		assertEquals(1, jails().length);
		try (var files = Files.walk(jails()[0].toPath())) {
			assertFalse(files.anyMatch(f -> f.endsWith("in.txt") || f.endsWith("link.txt")));
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "NONO", "FAKECHROOT" })
	void aFileTheEngineMakesForTheCallerIsKept(String mode) throws Exception {
		use(mode);
		open(new LocalPythonFunctionEngine(), "make");
		Insight insight = new Insight();
		Path made = Path.of(insight.getInsightFolder()).resolve("made.txt");
		assertEquals(Map.of("files", List.of(made.toString())),
				call(insight, Map.of("new_file", made.toString(), "fail", false)));
		assertEquals("made", Files.readString(made));

		Path partial = Path.of(insight.getInsightFolder()).resolve("partial.txt");
		assertThrows(RuntimeException.class,
				() -> call(insight, Map.of("new_file", partial.toString(), "fail", true)));
		assertEquals("made", Files.readString(partial));
	}

	@ParameterizedTest
	@ValueSource(strings = { "NONO", "FAKECHROOT" })
	void aCustomEmbeddingsEngineConvertsTheFileItIsGiven(String mode) throws Exception {
		use(mode);
		LocalPythonCustomEmbeddingsFunctionEngine converter = open(new LocalPythonCustomEmbeddingsFunctionEngine(),
				"convert");
		Path documents = Files.createDirectories(home.resolve("vector/db/documents"));
		Path document = Files.writeString(documents.resolve("a.txt"), "text");
		Path csv = documents.resolve("a.csv");

		assertEquals(1, converter.processDocument(csv.toString(), document.toFile(), Map.of()));
		assertEquals("TEXT", Files.readString(csv));
	}

	@Test
	void closingAnEngineDeletesItsJailAndKeepsItsFiles() throws Exception {
		use("NONO");
		open(new LocalPythonFunctionEngine(), "echo");
		call(new Insight(), Map.of("value", "x"));
		assertEquals(1, jails().length);
		engine.close();
		assertEquals(0, jails().length);
		assertTrue(Files.exists(engineFolder.resolve("data.txt")));
	}

	@Test
	void enginesAreNotJailedUnlessAsked() throws Exception {
		use("NONO");
		InternalUtility.getCoreProp().remove("SANDBOX_ENGINES");
		open(new LocalPythonFunctionEngine(), "echo");
		assertEquals("x", call(new Insight(), Map.of("value", "x")));
		assertEquals(0, jails().length);
	}
}
