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
package prerna.reactor.scheduler;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.impl.owl.AbstractOWLEngine;
import prerna.util.JdbcTestDatabase;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * Brings a scheduler database from an earlier release to the tables the
 * scheduler declares: runs kept with no result or job name take one, and
 * SMSS_JOB_RECIPES drops UI_STATE.
 */
class SchedulerRunColumnsAndUiStateMigrationUnitTests {

	@Test
	void runsKeptWithNoResultTakeOneFromWhatTheyKeep() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(SchedulerDatabaseUtilityUnitTests.AUDIT_TRAIL_TABLE,
					"INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID, SUCCESS, FAILED_STEP_COUNT, EXECUTION_RESULT) VALUES ('ok',TRUE,NULL,NULL),('step',FALSE,2,NULL),('endpoint',FALSE,NULL,NULL),('no failed step',FALSE,0,NULL),('kept',NULL,NULL,'SKIPPED')");
			SchedulerRunColumnsAndUiStateMigration.fillRunResults(db.connection);
			String result = "SELECT EXECUTION_RESULT FROM SMSS_AUDIT_TRAIL WHERE JOB_ID = ";
			assertEquals("SUCCESS", db.value(result + "'ok'"));
			assertEquals("FAILED", db.value(result + "'step'"));
			// a run that did not succeed and had no failed step never ran its pixel
			assertEquals("ENDPOINT_ERROR", db.value(result + "'endpoint'"));
			assertEquals("ENDPOINT_ERROR", db.value(result + "'no failed step'"));
			assertEquals("SKIPPED", db.value(result + "'kept'"));
		}
	}

	@Test
	void theUiStateColumnIsDroppedFromATableThatHasIt() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute("CREATE TABLE SMSS_JOB_RECIPES (JOB_ID VARCHAR, UI_STATE VARCHAR)");
			doAnswer(call -> {
				db.execute((String) call.getArgument(0));
				return null;
			}).when(db.engine).insertData(anyString());

			SchedulerRunColumnsAndUiStateMigration.dropUiStateColumn(db.engine, db.engine.getQueryUtil(),
					List.of("JOB_ID", "UI_STATE"));
			try (var columns = db.connection.getMetaData().getColumns(null, null, "SMSS_JOB_RECIPES", "UI_STATE")) {
				assertFalse(columns.next());
			}

			// a table without it is left as it is
			SchedulerRunColumnsAndUiStateMigration.dropUiStateColumn(db.engine, db.engine.getQueryUtil(),
					List.of("JOB_ID"));
			verify(db.engine, times(1)).insertData(anyString());
		}
	}

	@Test
	void anOwlThatStillDescribesTheUiStateColumnIsMadeAgain() {
		SchedulerOwlCreator creator = new SchedulerOwlCreator(SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB));
		IDatabaseEngine engine = owlWithBothJobJoins();
		assertFalse(creator.additionalRemakeChecks(engine));

		when(engine.getPropertyUris4PhysicalUri(AbstractOWLEngine.BASE_NODE_URI + "/SMSS_JOB_RECIPES"))
				.thenReturn(List.of(AbstractOWLEngine.BASE_PROPERTY_URI + "/UI_STATE/SMSS_JOB_RECIPES"));
		assertTrue(creator.additionalRemakeChecks(engine));
	}

	@Test
	void runsKeptWithNoJobNameTakeTheNameOfTheirJobWhenItExists() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(SchedulerDatabaseUtilityUnitTests.AUDIT_TRAIL_TABLE,
					SchedulerDatabaseUtilityUnitTests.JOB_NAMES_TABLE,
					"INSERT INTO SMSS_JOB_RECIPES VALUES ('job','Name','g'),('other','Other','g')",
					"INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID, JOB_GROUP, JOB_NAME) VALUES ('job','g',NULL),('job','g',NULL),('job','g','Kept'),('other','g','Other'),('gone','g',NULL)");
			db.manual();

			assertEquals(2, SchedulerRunColumnsAndUiStateMigration.fillRunJobNames(db.engine));
			String names = "SELECT COUNT(*) FROM SMSS_AUDIT_TRAIL WHERE JOB_NAME = ";
			assertEquals(2L, db.value(names + "'Name'"));
			// a name a row keeps stays, and a deleted job's rows keep none
			assertEquals(1L, db.value(names + "'Kept'"));
			assertNull(db.value("SELECT JOB_NAME FROM SMSS_AUDIT_TRAIL WHERE JOB_ID = 'gone'"));
			// the job's row is locked before its runs are named, as recording a run does
			var order = inOrder(db.connection);
			order.verify(db.connection)
					.prepareStatement("UPDATE SMSS_JOB_RECIPES SET JOB_NAME = JOB_NAME WHERE JOB_ID = ?");
			order.verify(db.connection)
					.prepareStatement("UPDATE SMSS_AUDIT_TRAIL SET JOB_NAME = ? WHERE JOB_ID = ? AND JOB_NAME IS NULL");
			order.verify(db.connection).commit();
			// the job whose runs all keep a name is left alone
			verify(db.connection, times(1))
					.prepareStatement("UPDATE SMSS_JOB_RECIPES SET JOB_NAME = JOB_NAME WHERE JOB_ID = ?");

			assertEquals(0, SchedulerRunColumnsAndUiStateMigration.fillRunJobNames(db.engine));
		}
	}

	@Test
	void aJobWhoseRunsCannotBeNamedLeavesTheOtherJobsNamed() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(SchedulerDatabaseUtilityUnitTests.AUDIT_TRAIL_TABLE,
					SchedulerDatabaseUtilityUnitTests.JOB_NAMES_TABLE,
					"ALTER TABLE SMSS_AUDIT_TRAIL ADD CHECK (JOB_NAME IS NULL OR JOB_NAME <> 'Refused')",
					"INSERT INTO SMSS_JOB_RECIPES VALUES ('bad','Refused','g'),('job','Name','g')",
					"INSERT INTO SMSS_AUDIT_TRAIL (JOB_ID, JOB_GROUP) VALUES ('bad','g'),('job','g')");

			assertEquals(1,
					assertDoesNotThrow(() -> SchedulerRunColumnsAndUiStateMigration.fillRunJobNames(db.engine)));
			assertEquals("Name", db.value("SELECT JOB_NAME FROM SMSS_AUDIT_TRAIL WHERE JOB_ID = 'job'"));
			assertNull(db.value("SELECT JOB_NAME FROM SMSS_AUDIT_TRAIL WHERE JOB_ID = 'bad'"));
		}
	}

	@Test
	void aDatabaseWhoseRunsCannotBeReadNamesNothing() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			assertEquals(0,
					assertDoesNotThrow(() -> SchedulerRunColumnsAndUiStateMigration.fillRunJobNames(db.engine)));
		}
	}

	private static IDatabaseEngine owlWithBothJobJoins() {
		IDatabaseEngine engine = mock(IDatabaseEngine.class);
		List<String[]> relations = new ArrayList<>();
		for (String relation : List.of("QRTZ_TRIGGERS.JOB_NAME.QRTZ_JOB_DETAILS.JOB_NAME",
				"QRTZ_TRIGGERS.JOB_GROUP.QRTZ_JOB_DETAILS.JOB_GROUP")) {
			relations.add(new String[] { AbstractOWLEngine.BASE_NODE_URI + "/QRTZ_TRIGGERS",
					AbstractOWLEngine.BASE_NODE_URI + "/QRTZ_JOB_DETAILS",
					AbstractOWLEngine.BASE_RELATION_URI + "/" + relation });
		}
		when(engine.getPhysicalRelationships()).thenReturn(relations);
		return engine;
	}
}
