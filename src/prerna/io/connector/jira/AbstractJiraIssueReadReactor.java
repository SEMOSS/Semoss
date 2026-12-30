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
package prerna.io.connector.jira;

import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Reads one kind of entry on a Jira issue, such as its comments. It changes
 * nothing, so an agent runs it without asking the user first.
 */
public abstract class AbstractJiraIssueReadReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AbstractJiraIssueReadReactor.class);

	private static final String JIRAID = "jiraid";

	protected AbstractJiraIssueReadReactor() {
		this.keysToGet = new String[] { JIRAID };
		this.keyRequired = new int[] { 1 };
	}

	/**
	 * Read the entries from Jira.
	 *
	 * @param accessToken the user's Jira access token
	 * @param baseUrl     the url of the user's Jira site
	 * @param issueKey    the issue to read them from
	 * @return the entries
	 */
	protected abstract List<Map<String, Object>> read(String accessToken, String baseUrl, String issueKey);

	@Override
	public final NounMetadata execute() {
		this.organizeKeys();
		try {
			String issueKey = JiraUtils.validateIssueKey(this.keyValue.get(JIRAID));
			Pair<String, String> credentials = JiraUtils.getJiraCredentials(this.insight.getUser());
			return new NounMetadata(read(credentials.getValue0(), credentials.getValue1(), issueKey),
					PixelDataType.CUSTOM_DATA_STRUCTURE, PixelOperationType.OPERATION);
		} catch (SemossPixelException e) {
			classLogger.error("Error while reading from a Jira issue", e);
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to read from a Jira issue", e);
			throw new SemossPixelException(
					"An error occurred while reading from the Jira issue. Error message: " + e.getMessage(), e);
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().key(JIRAID, "Jira issue key in KEY-NUMBER format (for example, RTJ-123).");
	}
}
