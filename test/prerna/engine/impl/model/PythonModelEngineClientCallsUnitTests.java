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
package prerna.engine.impl.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

/**
 * A Python model engine reads what its client returns only through
 * {@link AbstractPythonModelEngine#runClientCall(String)}, which throws the
 * usage limit refusal or provider error a client gives in place of a result. A
 * client call that runs the Python bridge itself fails this test, since it
 * would read such an error as a result.
 */
class PythonModelEngineClientCallsUnitTests {

	private static final String ENGINE_BASE = "AbstractPythonModelEngine";

	// the methods that read the bridge's output themselves, and why
	private static final Map<String, String> READ_THEIR_OWN_OUTPUT = Map.of("AbstractPythonModelEngine.runClientCall",
			"the check itself", "AbstractPythonModelEngine.askCall",
			"returns the error response, which AbstractModelEngine.askRoom throws after it restores the room",
			"EmbeddedModelEngine.keywordExtractionCall",
			"runs a local model, which raises when it fails and returns a list");

	// a class and the class it extends, generic or not
	private static final Pattern EXTENDS = Pattern.compile("\\bclass\\s+(\\w+)\\b[^{;]*?\\bextends\\s+([\\w.]+)");

	// a call that runs Python and gives back the value of what it ran
	private static final Pattern BRIDGE_CALL = Pattern
			.compile("(?:\\bpyTranslator|getEnginePyTranslator\\(\\))\\s*\\.\\s*(?:runDirectPy|runScript"
					+ "|runPyAndReturnOutput|runSingle|runFunctionFromLoadedModule|runSmssWrapperEval)\\w*\\s*\\(");

	// a method declaration, to name the method a call is in
	private static final Pattern METHOD = Pattern
			.compile("(?m)^[ \\t]*(?:public|protected|private)(?:[ \\t]+(?:static|final|synchronized|abstract))*"
					+ "[ \\t]+(?:<[^>]*>[ \\t]+)?[\\w<>\\[\\],.? ]+?[ \\t]+(\\w+)[ \\t]*\\(");

	/** A class declared in the source, the class it extends and its file */
	private record Declared(String name, String parent, Path file) {
	}

	@Test
	void everyClientCallOfAPythonModelEngineChecksItsResult() throws IOException {
		Path source = Path.of("src");
		assertTrue(Files.isDirectory(source), "run from the Semoss folder");

		List<Declared> declared = new ArrayList<>();
		try (Stream<Path> files = Files.walk(source)) {
			for (Path file : files.filter(file -> file.toString().endsWith(".java")).toList()) {
				Matcher declaration = EXTENDS.matcher(codeOf(file));
				while (declaration.find()) {
					String parent = declaration.group(2);
					declared.add(
							new Declared(declaration.group(1), parent.substring(parent.lastIndexOf('.') + 1), file));
				}
			}
		}

		// the Python model engines: the base class and every class below it
		Set<String> engines = new HashSet<>(Set.of(ENGINE_BASE));
		boolean grew = true;
		while (grew) {
			grew = false;
			for (Declared type : declared) {
				if (engines.contains(type.parent()) && engines.add(type.name())) {
					grew = true;
				}
			}
		}
		Set<Path> engineFiles = new HashSet<>();
		for (Declared type : declared) {
			if (engines.contains(type.name())) {
				engineFiles.add(type.file());
			}
		}

		Set<String> found = new TreeSet<>();
		Set<String> unchecked = new TreeSet<>();
		for (Path file : engineFiles) {
			String code = codeOf(file);
			String fileClass = file.getFileName().toString().replaceFirst("\\.java$", "");
			Matcher call = BRIDGE_CALL.matcher(code);
			while (call.find()) {
				String method = fileClass + "." + methodAt(code, call.start());
				found.add(method);
				if (!READ_THEIR_OWN_OUTPUT.containsKey(method)) {
					unchecked.add(method);
				}
			}
		}

		assertEquals(Set.of(), unchecked, "these read a Python client's output without "
				+ "AbstractPythonModelEngine.runClientCall, so they read a provider error as a result");
		// each method allowed above is still found, so the scan still reads the calls
		// as they are written
		assertEquals(new TreeSet<>(READ_THEIR_OWN_OUTPUT.keySet()), found);
	}

	/**
	 * The code of a source file without its comments, so code that is commented out
	 * is not read. String and character literals and text blocks are kept whole, so
	 * a {@code //} or {@code /*} in them starts no comment.
	 */
	private static String codeOf(Path file) throws IOException {
		String text = Files.readString(file, StandardCharsets.ISO_8859_1);
		StringBuilder code = new StringBuilder(text.length());
		int i = 0;
		while (i < text.length()) {
			char c = text.charAt(i);
			int end;
			if (text.startsWith("//", i)) {
				end = text.indexOf('\n', i);
				i = end < 0 ? text.length() : end;
				continue;
			}
			if (text.startsWith("/*", i)) {
				end = text.indexOf("*/", i + 2);
				i = end < 0 ? text.length() : end + 2;
				continue;
			}
			if (text.startsWith("\"\"\"", i)) {
				end = text.indexOf("\"\"\"", i + 3);
				end = end < 0 ? text.length() : end + 3;
			} else if (c == '"' || c == '\'') {
				end = i + 1;
				while (end < text.length() && text.charAt(end) != c) {
					end += text.charAt(end) == '\\' ? 2 : 1;
				}
				end = Math.min(end + 1, text.length());
			} else {
				end = i + 1;
			}
			code.append(text, i, end);
			i = end;
		}
		return code.toString();
	}

	/** The name of the method declared last before an offset in the code */
	private static String methodAt(String code, int offset) {
		String method = "(outside a method)";
		Matcher declaration = METHOD.matcher(code);
		while (declaration.find() && declaration.start() < offset) {
			method = declaration.group(1);
		}
		return method;
	}
}
