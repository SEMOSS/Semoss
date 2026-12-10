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
package prerna.engine.impl.model.inferencetracking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.SemossUnitTest;
import prerna.auth.utils.RowsWithNoLoginTypeMigration;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsIdColumnsAndLoginTypeMigration.MissingIdColumns;
import prerna.util.sql.AbstractSqlQueryUtil;

public class ModelInferenceLogsIdColumnsAndLoginTypeMigrationUnitTests extends SemossUnitTest {

	private static final String FILL_ROOM_IDS = "UPDATE ROOM SET ROOM_ID = INSIGHT_ID WHERE ROOM_ID IS NULL OR ROOM_ID = ''";
	private static final String FILL_MESSAGE_ROOM_IDS = "UPDATE MESSAGE SET ROOM_ID = INSIGHT_ID WHERE ROOM_ID IS NULL OR ROOM_ID = ''";
	private static final String FILL_ROOM_MODEL_IDS = "UPDATE ROOM SET MODEL_ID = AGENT_ID WHERE MODEL_ID IS NULL OR MODEL_ID = ''";
	private static final String FILL_MESSAGE_MODEL_IDS = "UPDATE MESSAGE SET MODEL_ID = AGENT_ID WHERE MODEL_ID IS NULL OR MODEL_ID = ''";

	IRDBMSEngine engine;
	Connection conn;
	Statement stmt;
	AbstractSqlQueryUtil queryUtil;

	@BeforeEach
	void setup() throws Exception {
		engine = mock(IRDBMSEngine.class);
		conn = mock(Connection.class);
		stmt = mock(Statement.class);
		queryUtil = mock(AbstractSqlQueryUtil.class);
		when(engine.getConnection()).thenReturn(conn);
		when(engine.getQueryUtil()).thenReturn(queryUtil);
		when(conn.createStatement()).thenReturn(stmt);
	}

	@Test
	void findsOnlyTheIdColumnsAnExistingTableLacks() throws Exception {
		// ROOM has MODEL_ID but not ROOM_ID; MESSAGE does not exist yet
		when(queryUtil.tableExists(eq(conn), eq("ROOM"), any(), any())).thenReturn(true);
		when(queryUtil.getTableColumns(eq(conn), eq("ROOM"), any(), any()))
				.thenReturn(List.of("INSIGHT_ID", "AGENT_ID", "MODEL_ID"));
		when(queryUtil.tableExists(eq(conn), eq("MESSAGE"), any(), any())).thenReturn(false);
		assertEquals(new MissingIdColumns(true, false),
				ModelInferenceLogsIdColumnsAndLoginTypeMigration.findMissingIdColumns(engine));

		// a table whose columns cannot be read has none listed, so lacks no column
		when(queryUtil.getTableColumns(eq(conn), eq("ROOM"), any(), any())).thenReturn(List.of());
		assertEquals(new MissingIdColumns(false, false),
				ModelInferenceLogsIdColumnsAndLoginTypeMigration.findMissingIdColumns(engine));
	}

	@Test
	void dropsTheInsightIdConstraintsOnlyWhenTheSyncAddsRoomId() throws Exception {
		ModelInferenceLogsIdColumnsAndLoginTypeMigration.moveToIdColumns(conn, new MissingIdColumns(false, true));
		verify(stmt, never()).execute(anyString());

		ModelInferenceLogsIdColumnsAndLoginTypeMigration.moveToIdColumns(conn, new MissingIdColumns(true, false));
		verify(stmt).execute("ALTER TABLE MESSAGE DROP CONSTRAINT MESSAGE_INSIGHT_ID_ROOM_INSIGHT_ID_KEY");
		verify(stmt).execute("ALTER TABLE ROOM DROP CONSTRAINT ROOM_KEY");
	}

	@Test
	void fillsOnlyTheIdColumnsTheSyncAdds() throws Exception {
		ModelInferenceLogsIdColumnsAndLoginTypeMigration.moveToIdColumns(conn, new MissingIdColumns(true, false));
		verify(stmt).executeUpdate(FILL_ROOM_IDS);
		verify(stmt).executeUpdate(FILL_MESSAGE_ROOM_IDS);
		verify(stmt, never()).executeUpdate(FILL_ROOM_MODEL_IDS);
		verify(stmt, never()).executeUpdate(FILL_MESSAGE_MODEL_IDS);

		Mockito.clearInvocations(stmt);
		ModelInferenceLogsIdColumnsAndLoginTypeMigration.moveToIdColumns(conn, new MissingIdColumns(false, true));
		verify(stmt).executeUpdate(FILL_ROOM_MODEL_IDS);
		verify(stmt).executeUpdate(FILL_MESSAGE_MODEL_IDS);
		verify(stmt, never()).executeUpdate(FILL_ROOM_IDS);

		Mockito.clearInvocations(stmt);
		ModelInferenceLogsIdColumnsAndLoginTypeMigration.moveToIdColumns(conn, new MissingIdColumns(false, false));
		verify(stmt, never()).executeUpdate(anyString());
	}

	@Test
	void aFailedFillGoesToTheStageThatAddsTheColumns() throws Exception {
		when(stmt.executeUpdate(anyString())).thenReturn(2).thenThrow(new SQLException("message fill failed"));

		// the stage commits the added columns with their values, so it gets the
		// failure and rolls the columns back with the fill
		assertThrows(SQLException.class, () -> ModelInferenceLogsIdColumnsAndLoginTypeMigration.moveToIdColumns(conn,
				new MissingIdColumns(true, false)));
		verify(stmt).executeUpdate(FILL_ROOM_IDS);
		verify(stmt).executeUpdate(FILL_MESSAGE_ROOM_IDS);
		verify(stmt, never()).executeUpdate(FILL_ROOM_MODEL_IDS);
		// the fill runs on the stage's connection, whose transaction the stage owns
		verify(engine, never()).getConnection();
		verify(conn, never()).commit();
		verify(conn, never()).rollback();
		verify(conn, never()).close();
	}

	@Test
	void typesEachTableOneUserAtATimeAndMarksTheMessages() throws Exception {
		try (MockedStatic<RowsWithNoLoginTypeMigration> fill = Mockito.mockStatic(RowsWithNoLoginTypeMigration.class)) {
			ModelInferenceLogsIdColumnsAndLoginTypeMigration.fillLoginTypes(engine);

			// rooms and actions take the login type of their own rows first, in one write
			verify(stmt, times(3)).executeUpdate(anyString());
			verify(conn).commit();
			// then the rest of each table takes its ids' oldest login, one user at a time
			fill.verify(() -> RowsWithNoLoginTypeMigration.fillWhileServing(engine, "ROOM", "USER_ID", "USER_TYPE",
					"ROOM_ID", null));
			fill.verify(() -> RowsWithNoLoginTypeMigration.fillWhileServing(engine, "AGENT_RUN", "USER_ID", "USER_TYPE",
					"RUN_ID", null));
			fill.verify(() -> RowsWithNoLoginTypeMigration.fillWhileServing(engine, "AGENT_RUN_ACTION", "USER_ID",
					"USER_TYPE", "ACTION_ID", null));
			fill.verify(() -> RowsWithNoLoginTypeMigration.fillWhileServing(engine, "WORKSPACE", "OWNER", "OWNER_TYPE",
					"WORKSPACE_ID", null));
			fill.verify(() -> RowsWithNoLoginTypeMigration.fillWhileServing(engine, "AGENT", "AUTHOR", "AUTHOR_TYPE",
					"AGENT_ID", null));
			fill.verify(() -> RowsWithNoLoginTypeMigration.fillWhileServing(engine, "MESSAGE", "USER_ID", "USER_TYPE",
					"MESSAGE_ID", "LOGGED_BEFORE_COST"));
			fill.verify(
					() -> RowsWithNoLoginTypeMigration.fillBeforeServing(any(), anyString(), anyString(), anyString()),
					never());
		}
	}
}
