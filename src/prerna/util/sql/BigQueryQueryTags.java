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
package prerna.util.sql;

import java.util.regex.Pattern;

import prerna.util.Utility;

/**
 * Labels a BigQuery statement with the id of its query-tracking row, so the two records can be
 * matched later: SEMOSS keeps the row, and BigQuery keeps the statement text, with this label, in
 * its job history for 180 days.
 *
 * <p>
 * The BigQuery JDBC driver's {@code Labels} property is fixed for a connection, so it cannot carry
 * an id that differs for every query. The label is therefore a leading SQL block comment carrying
 * {@code semoss:<random id>}, placed before a {@code SELECT} or {@code WITH}. Nothing else is
 * added: no user and no query text. The cost add-on cuts the id out of the stored statement inside
 * BigQuery, so the statement text itself is never copied out. Statements that are not queries are
 * left alone, because only queries are billed by the byte. It is off unless the
 * {@value #ENABLED_PROPERTY} property is {@code true}.
 */
public final class BigQueryQueryTags {

	public static final String ENABLED_PROPERTY = "BIGQUERY_QUERY_TAGS";
	public static final String TAG_PREFIX = "semoss:";

	private static final Pattern UUID_TEXT = Pattern
			.compile("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");
	private static final Pattern IS_QUERY = Pattern.compile("^\\s*(SELECT|WITH)\\b",
			Pattern.CASE_INSENSITIVE);

	private BigQueryQueryTags() {
	}

	/** Whether the operator turned tagging on. */
	public static boolean isEnabled() {
		return Boolean.parseBoolean(Utility.getDIHelperProperty(ENABLED_PROPERTY));
	}

	/** The comment that carries the tag, or {@code null} when the id is not a UUID. */
	static String comment(String trackingId) {
		if (trackingId == null || !UUID_TEXT.matcher(trackingId).matches()) {
			return null;
		}
		// the id is a validated UUID, so it cannot close the comment early
		return "/* " + TAG_PREFIX + trackingId + " */ ";
	}

	/**
	 * The statement to submit: the query with the tag in front when tagging applies, otherwise
	 * the query unchanged.
	 *
	 * @param dbType     the engine's database type
	 * @param trackingId the id of the tracking row, or {@code null}
	 * @param query      the statement about to be submitted
	 */
	public static String tag(RdbmsTypeEnum dbType, String trackingId, String query) {
		return tag(dbType, trackingId, query, isEnabled());
	}

	static String tag(RdbmsTypeEnum dbType, String trackingId, String query, boolean enabled) {
		if (!enabled || dbType != RdbmsTypeEnum.BIG_QUERY || query == null || !IS_QUERY.matcher(query).find()) {
			return query;
		}
		String comment = comment(trackingId);
		return comment == null ? query : comment + query;
	}

}
