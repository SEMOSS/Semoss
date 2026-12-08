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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.time.LocalDate;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import prerna.util.JdbcTestDatabase;
import prerna.util.QueryExecutionUtility;

class EngineViewsUtilsUnitTests {

	@Test
	void firstViewOfTheDayInsertsAndLaterViewsAddToIt() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute("CREATE TABLE ENGINE_VIEWS (ENGINEID VARCHAR, DATE DATE, VIEWS INT)");
			EngineViewsUtils.add("engine");
			EngineViewsUtils.add("engine");
			EngineViewsUtils.add("other");
			assertEquals(2, db.count("ENGINE_VIEWS"));
			assertEquals(2, db.value("SELECT VIEWS FROM ENGINE_VIEWS WHERE ENGINEID = 'engine'"));
			assertEquals(1, db.value("SELECT VIEWS FROM ENGINE_VIEWS WHERE ENGINEID = 'other'"));
			verify(db.engine, never()).getPreparedStatement(anyString());
		}
	}

	@Test
	void failedViewWriteRollsBackAndRemainsBestEffort() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			// the table refuses the first view of the day, after the update found no row
			db.execute(
					"CREATE TABLE ENGINE_VIEWS (ENGINEID VARCHAR CHECK (ENGINEID <> 'engine'), DATE DATE, VIEWS INT)");
			db.manual();
			assertDoesNotThrow(() -> EngineViewsUtils.add("engine"));
			assertEquals(0, db.count("ENGINE_VIEWS"));
			verify(db.connection).rollback();
			verify(db.connection, never()).commit();
		}
	}

	@Test
	void aFirstViewThatAnotherViewSavesFirstAddsToThatRow() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute("CREATE TABLE ENGINE_VIEWS (ENGINEID VARCHAR, DATE DATE, VIEWS INT)",
					"CREATE UNIQUE INDEX ENGINE_VIEWS_ENGINE_DATE_UNIQUE ON ENGINE_VIEWS (ENGINEID, DATE)");
			String url = db.connection.getMetaData().getURL();
			AtomicBoolean raced = new AtomicBoolean();
			// another view saves the day's first row between this view's update and its
			// insert
			doAnswer(invocation -> {
				if (raced.compareAndSet(false, true)) {
					try (Connection other = DriverManager.getConnection(url);
							PreparedStatement statement = other.prepareStatement(
									"INSERT INTO ENGINE_VIEWS (ENGINEID, DATE, VIEWS) VALUES ('engine', ?, 1)")) {
						statement.setDate(1, Date.valueOf(LocalDate.now()));
						statement.executeUpdate();
					}
				}
				return invocation.callRealMethod();
			}).when(db.connection).prepareStatement(startsWith("INSERT INTO ENGINE_VIEWS"));

			EngineViewsUtils.add("engine");
			assertTrue(raced.get());
			assertEquals(1, db.count("ENGINE_VIEWS"));
			assertEquals(2, db.value("SELECT VIEWS FROM ENGINE_VIEWS WHERE ENGINEID = 'engine'"));
		}
	}

	@Test
	@SuppressWarnings("deprecation")
	void startingDeletesTheKeylessRowsAndMergesTheViewsOfOneEngineAndDaySoTheUniqueKeyCanBeCreated() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute("CREATE TABLE ENGINE_VIEWS (ENGINEID VARCHAR, DATE DATE, VIEWS INT)",
					"INSERT INTO ENGINE_VIEWS VALUES ('engine', DATE '2026-12-01', 2), ('engine', DATE '2026-12-01', 3), ('engine', DATE '2026-12-02', 1), ('other', DATE '2026-12-01', 4), (NULL, DATE '2026-12-01', 1), (NULL, DATE '2026-12-01', 1), ('engine', NULL, 1)");
			QueryExecutionUtility.writeInStages(db.engine, EngineViewsUniqueKeyMigration.removeKeylessRows(),
					EngineViewsUniqueKeyMigration.mergeDuplicateDays());

			// the rows with no engine or no day are gone
			assertEquals(3, db.count("ENGINE_VIEWS"));
			assertEquals(5,
					db.value("SELECT VIEWS FROM ENGINE_VIEWS WHERE ENGINEID = 'engine' AND DATE = DATE '2026-12-01'"));
			assertEquals(1,
					db.value("SELECT VIEWS FROM ENGINE_VIEWS WHERE ENGINEID = 'engine' AND DATE = DATE '2026-12-02'"));
			assertEquals(4, db.value("SELECT VIEWS FROM ENGINE_VIEWS WHERE ENGINEID = 'other'"));
			assertDoesNotThrow(() -> db
					.execute("CREATE UNIQUE INDEX ENGINE_VIEWS_ENGINE_DATE_UNIQUE ON ENGINE_VIEWS (ENGINEID, DATE)"));

			// a later start finds nothing to delete or merge
			QueryExecutionUtility.writeInStages(db.engine, EngineViewsUniqueKeyMigration.removeKeylessRows(),
					EngineViewsUniqueKeyMigration.mergeDuplicateDays());
			assertEquals(3, db.count("ENGINE_VIEWS"));
		}
	}
}
