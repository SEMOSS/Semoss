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
import prerna.auth.utils.RowsWithNoLoginTypeBackfill;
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
		try (MockedStatic<RowsWithNoLoginTypeBackfill> fill = Mockito.mockStatic(RowsWithNoLoginTypeBackfill.class)) {
			ModelInferenceLogsIdColumnsAndLoginTypeMigration.fillLoginTypes(engine);

			// rooms and actions take the login type of their own rows first, in one write
			verify(stmt, times(3)).executeUpdate(anyString());
			verify(conn).commit();
			// then the rest of each table takes its ids' oldest login, one user at a time
			fill.verify(() -> RowsWithNoLoginTypeBackfill.fillWhileServing(engine, "ROOM", "USER_ID", "USER_TYPE",
					"ROOM_ID", null));
			fill.verify(() -> RowsWithNoLoginTypeBackfill.fillWhileServing(engine, "AGENT_RUN", "USER_ID", "USER_TYPE",
					"RUN_ID", null));
			fill.verify(() -> RowsWithNoLoginTypeBackfill.fillWhileServing(engine, "AGENT_RUN_ACTION", "USER_ID",
					"USER_TYPE", "ACTION_ID", null));
			fill.verify(() -> RowsWithNoLoginTypeBackfill.fillWhileServing(engine, "WORKSPACE", "OWNER", "OWNER_TYPE",
					"WORKSPACE_ID", null));
			fill.verify(() -> RowsWithNoLoginTypeBackfill.fillWhileServing(engine, "AGENT", "AUTHOR", "AUTHOR_TYPE",
					"AGENT_ID", null));
			fill.verify(() -> RowsWithNoLoginTypeBackfill.fillWhileServing(engine, "MESSAGE", "USER_ID", "USER_TYPE",
					"MESSAGE_ID", "LOGGED_BEFORE_COST"));
			fill.verify(
					() -> RowsWithNoLoginTypeBackfill.fillBeforeServing(any(), anyString(), anyString(), anyString()),
					never());
		}
	}
}
