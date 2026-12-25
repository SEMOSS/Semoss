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

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.util.Utility;

/**
 * Labels a Snowflake statement with the id of its query-tracking row, so the two records can be
 * matched later: SEMOSS keeps the row, and Snowflake keeps the tag in the {@code QUERY_TAG} column
 * of {@code SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY}.
 *
 * <p>
 * The label is a session-level {@code ALTER SESSION SET QUERY_TAG}, so it is set only while the
 * statement is being submitted and removed right after, and only on a pooled connection that one
 * thread owns. Removing it also clears any tag the session had before, which is why it is off
 * unless the {@value #ENABLED_PROPERTY} property is {@code true}. The tag is
 * {@code semoss:<random id>} and nothing else: no user, no query text. Every failure is logged
 * and swallowed, because a missing label must never fail a query.
 */
public final class SnowflakeQueryTags {

	private static final Logger classLogger = LogManager.getLogger(SnowflakeQueryTags.class);

	public static final String ENABLED_PROPERTY = "SNOWFLAKE_QUERY_TAGS";
	public static final String TAG_PREFIX = "semoss:";

	private static final Pattern UUID_TEXT = Pattern
			.compile("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");

	private SnowflakeQueryTags() {
	}

	/** Whether the operator turned tagging on. */
	public static boolean isEnabled() {
		return Boolean.parseBoolean(Utility.getDIHelperProperty(ENABLED_PROPERTY));
	}

	/** The statement that sets the tag, or {@code null} when the id is not a UUID. */
	static String setStatement(String trackingId) {
		if (trackingId == null || !UUID_TEXT.matcher(trackingId).matches()) {
			return null;
		}
		// the id is a validated UUID, so it cannot carry a quote
		return "ALTER SESSION SET QUERY_TAG = '" + TAG_PREFIX + trackingId + "'";
	}

	/** The statement that removes the tag. */
	static String unsetStatement() {
		return "ALTER SESSION UNSET QUERY_TAG";
	}

	/**
	 * Sets the tag on the connection when tagging applies.
	 *
	 * @param dbType     the engine's database type
	 * @param pooled     whether the connection comes from a pool, so one thread owns it now
	 * @param conn       the connection the statement will run on
	 * @param trackingId the id of the tracking row, or {@code null}
	 * @return whether a tag was set, so the caller knows to remove it
	 */
	public static boolean tag(RdbmsTypeEnum dbType, boolean pooled, Connection conn, String trackingId) {
		return tag(dbType, pooled, conn, trackingId, isEnabled());
	}

	static boolean tag(RdbmsTypeEnum dbType, boolean pooled, Connection conn, String trackingId, boolean enabled) {
		if (!enabled || dbType != RdbmsTypeEnum.SNOWFLAKE || !pooled || conn == null) {
			return false;
		}
		String sql = setStatement(trackingId);
		if (sql == null) {
			return false;
		}
		return run(conn, sql);
	}

	/** Removes the tag after the statement was submitted. */
	public static void untag(Connection conn) {
		if (conn != null) {
			run(conn, unsetStatement());
		}
	}

	private static boolean run(Connection conn, String sql) {
		try (Statement stmt = conn.createStatement()) {
			stmt.execute(sql);
			return true;
		} catch (SQLException | RuntimeException e) {
			classLogger.warn("Could not run a Snowflake query-tag statement; continuing without it: {}",
					e.getMessage());
			return false;
		}
	}

}
