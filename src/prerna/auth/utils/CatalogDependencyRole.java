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
package prerna.auth.utils;

import java.util.Locale;

import prerna.util.ValueUtils;

/**
 * Why a catalog item depends on another, kept in CATALOGDEPENDENCIES.ROLE.
 * Every role but {@link #MANUAL} is written by a save reactor from the item's
 * own configuration, and only that reactor changes it; {@link #MANUAL} is a
 * manual dependency, one a user sets.
 *
 * <p>
 * A role whose links all read the same holds the words for them
 * ({@link #fixedDescription()}), kept in CATALOGDEPENDENCIES.DESCRIPTION. The
 * words of a {@link #GUARDRAIL}, a {@link #ROUTE_MODEL} and an
 * {@link #AUTOMATION_NODE} link say where the dependency is used, so
 * {@link CatalogDependencyDerivation} writes them for each link, and a user
 * writes the words of a {@link #MANUAL} one.
 * </p>
 */
public enum CatalogDependencyRole {

	/** Set by a user with SetCatalogDependencies */
	MANUAL(null),

	/** The model an agent runs on */
	AGENT_MODEL("Model this agent runs on"),
	/** An agent another agent can delegate to */
	SUBAGENT("Subagent this agent can delegate to"),
	/** A skill attached to an agent */
	SKILL("Skill attached to this agent"),
	/** An engine or MCP project an agent can call as a tool */
	TOOLBOX("Tool this agent can call"),
	/** A vector database an agent searches */
	KNOWLEDGE("Knowledge base this agent searches"),

	/** A guardrail that checks calls to an engine */
	GUARDRAIL(null),
	/** The model a guardrail asks to evaluate the text */
	JUDGE_MODEL("Model that evaluates text for this guardrail"),
	/** The vector database an On Topic guardrail compares the text with */
	TOPIC_VECTOR("Vector database this guardrail compares text with to stay on topic"),
	/** The model a vector database embeds with */
	EMBEDDER("Model that creates this vector database's embeddings"),
	/** The storage engine a function reads its bucket from */
	FUNCTION_STORAGE("Storage engine this function reads its bucket from"),
	/** The model a vector database generates keywords with */
	KEYWORD_ENGINE("Model that generates keywords for this vector database's documents"),
	/** The function a vector database processes its documents with */
	DOCUMENT_PROCESSOR("Function that processes this vector database's documents"),
	/** The vector database a proxy vector database sends its calls to */
	PROXY_TARGET("Vector database this proxy sends its calls to"),
	/** The model a function describes images with */
	IMAGE_MODEL("Model that describes the images this function finds in documents"),

	/** A model a router sends a route to */
	ROUTE_MODEL(null),
	/** The model a router classifies requests with */
	ROUTER_CLASSIFIER("Model this router classifies requests with"),
	/** The model a router embeds requests with */
	ROUTER_EMBEDDINGS("Model this router embeds requests with"),
	/** A model a router falls back to */
	ROUTER_FALLBACK("Model this router falls back to when a route fails"),

	/** An engine, app or agent a node of an automation uses */
	AUTOMATION_NODE(null),
	/** An engine a block of a blocks app uses */
	BLOCK_ENGINE("Engine a block of this app uses"),
	/** An engine id or project id found in an app's files */
	CODE_REFERENCE("Engine referenced in this app's files");

	private final String fixedDescription;

	CatalogDependencyRole(String fixedDescription) {
		this.fixedDescription = fixedDescription;
	}

	/**
	 * The words kept with every link of this role, saying what the dependency is
	 * for.
	 *
	 * @return the description; null for {@link #MANUAL}, whose words a user writes,
	 *         and for {@link #GUARDRAIL}, {@link #ROUTE_MODEL} and
	 *         {@link #AUTOMATION_NODE}, whose words say where each link is used
	 */
	public String fixedDescription() {
		return fixedDescription;
	}

	/** Whether a save reactor writes this role, rather than a user */
	public boolean isAutomatic() {
		return this != MANUAL;
	}

	/**
	 * Whether a delegated permission, one the dependency gives the item, counts for
	 * a link of this role. It does when the item itself makes the link's calls: an
	 * agent's run, an engine's own code, or an app's custom reactors. The
	 * permission then covers those calls for people who hold none on the dependency
	 * themselves, as the engine access check reads it. A block of a blocks app and
	 * a node of an automation run as the signed in user, so they need that user's
	 * own permission whatever the dependency gives the item.
	 *
	 * @return false for {@link #BLOCK_ENGINE} and {@link #AUTOMATION_NODE}
	 */
	public boolean itemCanHaveDelegatedPermissions() {
		return this != BLOCK_ENGINE && this != AUTOMATION_NODE;
	}

	/**
	 * The role of a stored value
	 *
	 * @param value the stored ROLE, which may be null for a row from before roles
	 * @return the role, or {@link #MANUAL} when there is none or it is not known
	 */
	public static CatalogDependencyRole fromStored(String value) {
		if (ValueUtils.isBlank(value)) {
			return MANUAL;
		}
		try {
			return valueOf(value.trim().toUpperCase(Locale.ROOT));
		} catch (IllegalArgumentException e) {
			return MANUAL;
		}
	}
}
