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
package prerna.io.connector.github;

import java.util.List;
import java.util.Locale;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Reads from GitHub one page at a time. It changes nothing, so an agent runs it
 * without asking the user first.
 */
public abstract class AbstractGitHubReadReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AbstractGitHubReadReactor.class);

	protected static final String ACTION = "action";
	protected static final String OWNER = "owner";
	protected static final String REPO = "repo";
	protected static final String STATE = "state";
	protected static final String QUERY = "query";
	protected static final String PAGE = "page";
	protected static final String PER_PAGE = "perPage";

	/** The states an issue or a pull request can be listed by. */
	protected static final List<String> STATES = List.of("open", "closed", "all");

	private static final int DEFAULT_PER_PAGE = 30;
	private static final int MAX_PER_PAGE = 100;

	/**
	 * Read what the caller asked for.
	 *
	 * @param accessToken the user's GitHub access token
	 * @param page        the page to read
	 * @param perPage     how many results are on a page
	 * @return what GitHub holds
	 */
	protected abstract Object read(String accessToken, int page, int perPage);

	@Override
	public final NounMetadata execute() {
		this.organizeKeys();
		try {
			String accessToken = GitHubUtils.getGitHubToken(this.insight.getUser());
			int page = readCount(PAGE, 1, Integer.MAX_VALUE);
			int perPage = readCount(PER_PAGE, DEFAULT_PER_PAGE, MAX_PER_PAGE);
			return new NounMetadata(read(accessToken, page, perPage), PixelDataType.CUSTOM_DATA_STRUCTURE,
					PixelOperationType.OPERATION);
		} catch (SemossPixelException e) {
			classLogger.error("Error while reading from GitHub", e);
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to read from GitHub", e);
			throw new SemossPixelException(
					"An error occurred while reading from GitHub. Error message: " + e.getMessage(), e);
		}
	}

	/**
	 * @return the owner of the repository to read
	 */
	protected String requireOwner() {
		return requireString(OWNER, OWNER + " is required.");
	}

	/**
	 * @return the repository to read
	 */
	protected String requireRepo() {
		return requireString(REPO, REPO + " is required.");
	}

	/**
	 * Read the number of the issue or pull request the caller names.
	 *
	 * @param key the key to read
	 * @return the number
	 */
	protected int requireNumber(String key) {
		Integer number = readOptionalInt(key);
		if (number == null) {
			throw new SemossPixelException(key + " is required.");
		}
		if (number <= 0) {
			throw new SemossPixelException(key + " must be a positive number.");
		}
		return number;
	}

	/**
	 * Read a key that takes one of a fixed set of words, in upper or lower case.
	 *
	 * @param key     the key to read
	 * @param choices the words it takes
	 * @return the word in lower case, or null when the caller left it out
	 */
	protected String readChoice(String key, List<String> choices) {
		String value = readString(key);
		if (value == null) {
			return null;
		}
		String choice = value.toLowerCase(Locale.ROOT);
		if (!choices.contains(choice)) {
			throw new SemossPixelException(
					"Invalid " + key + " '" + value + "'. Valid values are: " + String.join(", ", choices) + ".");
		}
		return choice;
	}

	/**
	 * @param actions the actions the reactor takes
	 * @return the action the caller asked for
	 */
	protected String requireAction(List<String> actions) {
		String action = readChoice(ACTION, actions);
		if (action == null) {
			throw new SemossPixelException(ACTION + " is required.");
		}
		return action;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.key(PAGE, key -> key.type(Integer.class).minimum(1).description("Page to read. Defaults to 1."))
				.key(PER_PAGE,
						key -> key.type(Integer.class).minimum(1)
								.description("Results on a page. Defaults to " + DEFAULT_PER_PAGE
										+ ", and a number over " + MAX_PER_PAGE + " is read as " + MAX_PER_PAGE + "."));
	}
}
