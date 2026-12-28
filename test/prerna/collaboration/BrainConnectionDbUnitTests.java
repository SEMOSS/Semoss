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
package prerna.collaboration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.api.IRDBMSEngine;
import prerna.reactor.collaboration.BrainFinishSetupReactor;
import prerna.util.SystemEngineRegistry;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * Whether the owner finished or skipped setup, as the connection state reports it, against an in-memory H2
 * Collaboration schema.
 */
@ExtendWith(BrainOnExtension.class)
class BrainConnectionDbUnitTests {

	private Connection connection;
	private MockedStatic<SystemEngineRegistry> registry;
	private User user;
	private String ownerId;
	private String ownerType;

	@BeforeEach
	void setUp() throws Exception {
		connection = DriverManager.getConnection("jdbc:h2:mem:collab_connection_" + UUID.randomUUID());
		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB);
		IRDBMSEngine engine = mock(IRDBMSEngine.class);
		when(engine.getConnection()).thenReturn(connection);
		when(engine.getQueryUtil()).thenReturn(queryUtil);
		when(engine.getPreparedStatement(anyString()))
				.thenAnswer(call -> connection.prepareStatement(call.getArgument(0)));
		registry = mockStatic(SystemEngineRegistry.class);
		registry.when(SystemEngineRegistry::getCollaborationDb).thenReturn(engine);
		try (Statement statement = connection.createStatement()) {
			for (Pair<String, List<Pair<String, String>>> table : new CollaborationOwlCreator(queryUtil)
					.getDBSchema()) {
				List<String> columns = new ArrayList<>();
				for (Pair<String, String> column : table.getValue1()) {
					// quoted as the server quotes them: H2 2.x reserves words such as VALUE
					String name = column.getValue0();
					columns.add((queryUtil.isSelectorKeyword(name) ? queryUtil.getEscapeKeyword(name) : name) + " "
							+ column.getValue1());
				}
				statement.execute("CREATE TABLE " + table.getValue0() + " (" + String.join(", ", columns) + ")");
			}
		}
		AccessToken token = new AccessToken();
		token.setId("owner-" + UUID.randomUUID());
		token.setName("Owner");
		token.setProvider(AuthProvider.NATIVE);
		user = new User();
		user.setAccessToken(token);
		Pair<String, String> owner = User.getPrimaryUserIdAndTypePair(user);
		ownerId = owner.getValue0();
		ownerType = owner.getValue1();
		// the import finished, on a server that records the end of setup; the owner then closed the tab on People
		Timestamp started = Timestamp.valueOf("2026-11-20 09:00:00");
		sql("INSERT INTO COLLAB_JOB (OWNER_ID, OWNER_TYPE, JOB_ID, KIND, STATUS, STARTED_AT, FINISHED_AT) "
				+ "VALUES (?, ?, ?, 'import', 'done', ?, ?)", ownerId, ownerType, "job-import", started, started);
	}

	@AfterEach
	void tearDown() throws Exception {
		registry.close();
		connection.close();
	}

	@Test
	void anOwnerWhoLeftAfterTheImportHasNotFinishedSetup() {
		Map<String, Object> status = BrainConnection.status(user);
		assertEquals(true, status.get("imported"));
		assertEquals(false, status.get("setupDone"));
	}

	@Test
	void anImportFromBeforeTheEndOfSetupWasRecordedIsAFinishedSetup() throws Exception {
		// onboarded before SETUP_DONE_AT existed, so nothing recorded that their setup ended
		Timestamp before = Timestamp.valueOf("2026-11-05 09:00:00");
		sql("INSERT INTO COLLAB_JOB (OWNER_ID, OWNER_TYPE, JOB_ID, KIND, STATUS, STARTED_AT, FINISHED_AT) "
				+ "VALUES (?, ?, ?, 'import', 'failed', ?, ?)", ownerId, ownerType, "job-failed", before, before);
		assertEquals(false, BrainConnection.status(user).get("setupDone"));
		sql("INSERT INTO COLLAB_JOB (OWNER_ID, OWNER_TYPE, JOB_ID, KIND, STATUS, STARTED_AT, FINISHED_AT) "
				+ "VALUES (?, ?, ?, 'import', 'done', ?, ?)", ownerId, ownerType, "job-before", before, before);
		assertEquals(true, BrainConnection.status(user).get("setupDone"));
	}

	@Test
	void openWorkOrSkipFinishesSetupWithoutTouchingTheSettings() throws Exception {
		Map<?, ?> finished = (Map<?, ?>) new BrainFinishSetupReactor() {
			@Override
			protected User getUser() {
				return user;
			}
		}.execute().getValue();
		assertEquals(true, finished.get("setupDone"));
		assertEquals(true, BrainConnection.status(user).get("setupDone"));
		// an open Settings page still saves: its version did not move
		assertEquals(1, BrainProfileUtils.getSettings(ownerId, ownerType).get("version"));
	}

	@Test
	void resetStartsSetupOver() throws Exception {
		BrainConnection.finishSetup(user);
		// Reset deletes the owner's settings row with the rest of their data
		sql("DELETE FROM BRAIN_SETTINGS WHERE OWNER_ID = ? AND OWNER_TYPE = ?", ownerId, ownerType);
		assertEquals(false, BrainConnection.status(user).get("setupDone"));
	}

	private void sql(String sql, Object... params) throws Exception {
		try (PreparedStatement statement = connection.prepareStatement(sql)) {
			for (int i = 0; i < params.length; i++) {
				statement.setObject(i + 1, params[i]);
			}
			statement.executeUpdate();
		}
	}
}
