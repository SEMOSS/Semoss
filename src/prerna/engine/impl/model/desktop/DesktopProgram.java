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
package prerna.engine.impl.model.desktop;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.commons.lang3.StringUtils;

import prerna.util.ValueUtils;

/**
 * The programs a person can answer model calls with on their own computer, and
 * the class that asks each one:
 * <ul>
 * <li>{@link ClaudeRunner} starts the {@code claude} command;</li>
 * <li>{@link CodexRunner} starts the {@code codex} command;</li>
 * <li>{@link OllamaRunner} sends an HTTP request to Ollama, which is already
 * running.</li>
 * </ul>
 * <p>
 * A model's settings name its program, and {@link #newRunner} is the one place
 * that goes from the program to its class. To add a program, add it here with
 * an {@link IDesktopRunner} of its own.
 * </p>
 */
public enum DesktopProgram {

	// The name in the smss, what a message calls it, its brand in the catalog, the
	// class that asks it, and what it can do that others cannot
	CLAUDE("claude", "the claude command", "CLAUDE", ClaudeRunner::new, Feature.PDF_FILES, Feature.OBJECT_ARGUMENTS),
	CODEX("codex", "the codex command", "OPEN_AI", CodexRunner::new),
	OLLAMA("ollama", "Ollama", "OLLAMA", OllamaRunner::new, Feature.NATIVE_MESSAGES);

	private static final int MAX_REASON_LENGTH = 1_000;

	private final String programName;
	private final String label;
	private final String brand;
	private final Supplier<IDesktopRunner> runner;
	private final Set<Feature> features;

	/** What only some of the programs can do */
	private enum Feature {
		/** Reads PDF files besides images */
		PDF_FILES,
		/** Writes the arguments of a tool call as an object, and not as text */
		OBJECT_ARGUMENTS,
		/** Takes the messages, the tools and the tool calls as they are */
		NATIVE_MESSAGES
	}

	/**
	 * @param programName the program's name, as the smss names it
	 * @param label       what a message to the person calls it
	 * @param brand       the model brand the catalog shows its models with
	 * @param runner      makes the class that asks it
	 * @param features    what it can do that others cannot
	 */
	DesktopProgram(String programName, String label, String brand, Supplier<IDesktopRunner> runner,
			Feature... features) {
		this.programName = programName;
		this.label = label;
		this.brand = brand;
		this.runner = runner;
		this.features = Set.of(features);
	}

	/**
	 * Finds the program a model's settings name.
	 *
	 * @param name the program's name, in any case
	 * @return the program
	 * @throws IllegalArgumentException when no name is given or no program has it
	 */
	public static DesktopProgram fromName(String name) {
		String wanted = ValueUtils.trimToNull(name);
		for (DesktopProgram program : values()) {
			if (program.programName.equalsIgnoreCase(wanted)) {
				return program;
			}
		}
		List<String> names = Arrays.stream(values()).map(DesktopProgram::getProgramName).toList();
		throw new IllegalArgumentException("The model must name the program that answers it, one of " + names
				+ (wanted == null ? "" : ", not '" + wanted + "'"));
	}

	/**
	 * Makes the runner that asks this program one step. Each step has a runner of
	 * its own, as a runner remembers what it has read of the answer.
	 *
	 * @return a new runner
	 */
	public IDesktopRunner newRunner() {
		return this.runner.get();
	}

	/**
	 * Returns the program's name. For a command line program it is also the command
	 * that starts it.
	 *
	 * @return the name, such as {@code claude}
	 */
	public String getProgramName() {
		return this.programName;
	}

	/**
	 * Returns what a message to the person calls the program.
	 *
	 * @return the words, such as {@code the claude command}, to use inside a
	 *         sentence
	 */
	public String getLabel() {
		return this.label;
	}

	/**
	 * Tells the person that the program could not answer.
	 *
	 * @param reason what went wrong, or null when it is not known
	 * @return the message, with a long reason cut short
	 */
	String describeFailure(String reason) {
		String given = ValueUtils.defaultIfBlank(ValueUtils.trimToNull(reason), "it gave no reason");
		return StringUtils.capitalize(this.label) + " on your computer could not answer: "
				+ given.substring(0, Math.min(given.length(), MAX_REASON_LENGTH));
	}

	/**
	 * Returns the brand of the models the program answers with, which gives them
	 * their logo in the catalog.
	 *
	 * @return the brand, as a model's {@code MODEL_BRAND} names it
	 */
	public String getBrand() {
		return this.brand;
	}

	/**
	 * Whether the program takes PDF files besides images.
	 *
	 * @return whether a PDF can be attached to a step
	 */
	public boolean readsPdf() {
		return this.features.contains(Feature.PDF_FILES);
	}

	/**
	 * Whether the program can write the arguments of a tool call as a JSON object.
	 * One that cannot, as its answer's schema has to list every field, writes them
	 * as a text that holds the object.
	 *
	 * @return whether tool arguments can be asked for as an object
	 */
	public boolean takesObjectArguments() {
		return this.features.contains(Feature.OBJECT_ARGUMENTS);
	}

	/**
	 * Whether the program takes the conversation as it is: each message with who
	 * said it, its tool calls and their results, and the tools beside them. Its
	 * answer names the tools to call in the same way. A program that does not is
	 * given one text that describes all of it.
	 *
	 * @return whether the messages and the tools are given as they are
	 */
	public boolean takesNativeMessages() {
		return this.features.contains(Feature.NATIVE_MESSAGES);
	}
}
