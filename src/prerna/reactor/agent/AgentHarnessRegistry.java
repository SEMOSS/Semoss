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
package prerna.reactor.agent;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.reactor.agent.a2a.A2AAgentHarness;
import prerna.reactor.agent.runtime.SemossAgentHarness;
import prerna.collaboration.InboxBriefHarness;

/**
 * Static registry for {@link IAgentHarness} implementations.
 *
 * <p>
 * Built-in harnesses registered at class-load time:
 * <ul>
 * <li>{@code "semoss"} -> {@link SemossAgentHarness} - SEMOSS-native canonical
 * harness
 * <li>{@code "claude_code"} -> {@link ClaudeCodeAgentHarness}
 * <li>{@code "github_copilot_py"} -> {@link GitHubCopilotPyAgentHarness}
 * <li>{@code "inbox_brief"} -> {@link InboxBriefHarness}
 * <li>{@code "a2a"} -> {@link A2AAgentHarness} - an agent that runs elsewhere;
 * {@link prerna.reactor.agent.a2a.ExternalAgents} picks it from the agent
 * </ul>
 *
 * <p>
 * Custom harnesses can be registered at application startup via
 * {@link #register}. The default harness (used when no name is requested) is
 * {@code "semoss"}.
 */
public final class AgentHarnessRegistry {

	/** The logger for this class. */
	private static final Logger logger = LogManager.getLogger(AgentHarnessRegistry.class);

	/** The name of the harness a run uses when it names none. */
	public static final String DEFAULT_HARNESS = "semoss";

	/** The harnesses by name, in a synchronized map. */
	private static final Map<String, IAgentHarness> REGISTRY;

	static {
		// The built-in harnesses under their names: the default platform harness,
		// the CLI harness, the Python sidecar harness, the inbox brief harness and
		// the one for agents that run elsewhere
		Map<String, IAgentHarness> m = new HashMap<>();
		IAgentHarness semoss = new SemossAgentHarness();
		IAgentHarness claudeCode = new ClaudeCodeAgentHarness();
		IAgentHarness githubCopilotPy = new GitHubCopilotPyAgentHarness();
		m.put(InboxBriefHarness.NAME, new InboxBriefHarness());
		m.put(A2AAgentHarness.NAME, new A2AAgentHarness());
		m.put(semoss.getName(), semoss);
		m.put(claudeCode.getName(), claudeCode);
		m.put(githubCopilotPy.getName(), githubCopilotPy);
		// Synchronized, as registering and lookups may run on different threads
		REGISTRY = Collections.synchronizedMap(m);
	}

	/** Not instantiated: every method is static. */
	private AgentHarnessRegistry() {

	}

	// Public API
	/**
	 * Register a custom harness. Overwrites any existing harness with the same
	 * name.
	 *
	 * @param harness implementation to register; must not be null
	 */
	public static void register(IAgentHarness harness) {
		// A null harness is refused
		if (harness == null) {
			throw new IllegalArgumentException("harness must not be null");
		}
		// The harness replaces any registered under the same name
		REGISTRY.put(harness.getName(), harness);
		logger.info("AgentHarnessRegistry: registered harness '{}'", harness.getName());
	}

	/**
	 * Returns the harness registered under {@code name}, or {@code null} if not
	 * found.
	 *
	 * @param name registry key (case-sensitive)
	 */
	public static IAgentHarness get(String name) {
		return REGISTRY.get(name);
	}

	/**
	 * Returns the harness registered under {@code name}. Falls back to the
	 * {@value #DEFAULT_HARNESS} harness if {@code name} is null or blank. Explicit,
	 * unrecognised names are rejected.
	 *
	 * @param name registry key; may be null or empty
	 * @throws IllegalArgumentException if a nonblank name is not registered
	 */
	public static IAgentHarness getOrDefault(String name) {
		// The name is trimmed; none, or a blank one, picks the default harness
		String normalizedName = name == null ? null : name.trim();
		if (normalizedName == null || normalizedName.isEmpty()) {
			return REGISTRY.get(DEFAULT_HARNESS);
		}

		// Any other name must be registered, so a typo never runs the default
		IAgentHarness harness = REGISTRY.get(normalizedName);
		if (harness == null) {
			throw new IllegalArgumentException("Unknown harnessType: " + normalizedName);
		}
		return harness;
	}
}
