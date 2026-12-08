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
package prerna.usertracking;

import java.sql.Date;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.util.QueryExecutionUtility;
import prerna.util.QueryExecutionUtility.JdbcStage;

/**
 * The start up stages that ready a user tracking database for the
 * ENGINE_VIEWS_ENGINE_DATE_UNIQUE key {@link UserTrackingOwlCreator} declares,
 * added on 2026-12-08 with that key. A database started on an earlier release
 * can hold ENGINE_VIEWS rows the key refuses, and a unique index is not created
 * over them. Both stages run after the plain indexes and before the unique key:
 * <ul>
 * <li>{@link #removeKeylessRows()} deletes the rows with no ENGINEID or DATE.
 * Such a row counts the views of no engine or no day. SQL Server, and Oracle
 * for a key of several columns, refuse a second row with the same null key, so
 * two such rows would keep the key from being created.</li>
 * <li>{@link #mergeDuplicateDays()} replaces the rows of one engine and day
 * with one row of their summed VIEWS, so no view is lost.</li>
 * </ul>
 * Each deletion and merge is logged.
 *
 * @deprecated Added 2026-12-08. Release from before this unique key commit may
 *             hold duplicate rows.
 */
@Deprecated
final class EngineViewsUniqueKeyMigration {

	private static final Logger classLogger = LogManager.getLogger(EngineViewsUniqueKeyMigration.class);

	/**
	 * An engine and day with more than one ENGINE_VIEWS row, and the views of all
	 * its rows.
	 *
	 * @param engineId ENGINEID
	 * @param date     DATE
	 * @param views    the sum of its rows' VIEWS
	 */
	private record DuplicateDay(String engineId, Date date, int views) {
	}

	private EngineViewsUniqueKeyMigration() {
	}

	/**
	 * The stage that deletes the ENGINE_VIEWS rows with no ENGINEID or DATE, as the
	 * class describes.
	 *
	 * @return the stage, to run before the unique key is created
	 */
	@Deprecated
	static JdbcStage removeKeylessRows() {
		return new JdbcStage("keyless engine views", "Deleting the ENGINE_VIEWS rows with no ENGINEID or DATE",
				conn -> {
					int removed = QueryExecutionUtility.executeUpdate(conn,
							"DELETE FROM ENGINE_VIEWS WHERE ENGINEID IS NULL OR DATE IS NULL",
							QueryExecutionUtility.NO_PARAMETERS);
					if (removed > 0) {
						classLogger.info("Deleted {} ENGINE_VIEWS rows with no ENGINEID or DATE", removed);
					}
				});
	}

	/**
	 * The stage that merges the duplicate ENGINE_VIEWS days, as the class
	 * describes.
	 *
	 * @return the stage, to run before the unique key is created
	 */
	@Deprecated
	static JdbcStage mergeDuplicateDays() {
		return new JdbcStage("duplicate engine view days", "Merging the ENGINE_VIEWS rows of one engine and day",
				conn -> {
					List<DuplicateDay> duplicateDays = QueryExecutionUtility.queryList(conn,
							"SELECT ENGINEID, DATE, SUM(VIEWS) FROM ENGINE_VIEWS WHERE ENGINEID IS NOT NULL AND DATE IS NOT NULL GROUP BY ENGINEID, DATE HAVING COUNT(*) > 1",
							QueryExecutionUtility.NO_PARAMETERS,
							rs -> new DuplicateDay(rs.getString(1), rs.getDate(2), rs.getInt(3)));
					if (duplicateDays.isEmpty()) {
						return;
					}
					QueryExecutionUtility.executeBatch(conn, "DELETE FROM ENGINE_VIEWS WHERE ENGINEID = ? AND DATE = ?",
							duplicateDays, (ps, day) -> {
								ps.setString(1, day.engineId());
								ps.setDate(2, day.date());
							});
					QueryExecutionUtility.executeBatch(conn,
							"INSERT INTO ENGINE_VIEWS (ENGINEID, DATE, VIEWS) VALUES (?, ?, ?)", duplicateDays,
							(ps, day) -> {
								ps.setString(1, day.engineId());
								ps.setDate(2, day.date());
								ps.setInt(3, day.views());
							});
					for (DuplicateDay day : duplicateDays) {
						classLogger.info("Merged the ENGINE_VIEWS rows of engine {} on {} into one with {} views",
								day.engineId(), day.date(), day.views());
					}
				});
	}
}
