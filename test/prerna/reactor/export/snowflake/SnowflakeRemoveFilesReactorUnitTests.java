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
package prerna.reactor.export.snowflake;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IRDBMSEngine;
import prerna.om.Insight;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.QueryExecutionUtility;
import prerna.util.Utility;
import prerna.util.sql.RdbmsTypeEnum;

/**
 * Tests that SnowflakeRemoveFilesReactor deletes files from a stage only for a
 * user who can edit the database.
 */
class SnowflakeRemoveFilesReactorUnitTests {

	private static final String DATABASE_ID = "snowflake-db";
	private static final List<Map<String, Object>> REMOVE_RESULT = List.of(Map.of("result", "removed"));

	private SnowflakeRemoveFilesReactor reactor;
	private IRDBMSEngine engine;

	@BeforeEach
	void setUp() {
		engine = mock(IRDBMSEngine.class);
		when(engine.getDbType()).thenReturn(RdbmsTypeEnum.SNOWFLAKE);

		NounStore store = new NounStore("all");
		store.makeGenRowStruct(ReactorKeysEnum.DATABASE.getKey()).addLiteral(DATABASE_ID);
		store.makeGenRowStruct("userStage").addLiteral("/uploads/orders.csv.gz");
		reactor = new SnowflakeRemoveFilesReactor();
		reactor.setInsight(mock(Insight.class));
		reactor.setNounStore(store);
	}

	@Test
	void userWithEditAccessRemovesTheFiles() {
		try (MockedStatic<SecurityEngineUtils> security = mockStatic(SecurityEngineUtils.class);
				MockedStatic<Utility> utility = mockStatic(Utility.class);
				MockedStatic<QueryExecutionUtility> queries = mockStatic(QueryExecutionUtility.class)) {
			security.when(() -> SecurityEngineUtils.userCanEditEngine(any(), anyString())).thenReturn(true);
			utility.when(() -> Utility.getDatabase(DATABASE_ID)).thenReturn(engine);
			ArgumentCaptor<HardSelectQueryStruct> query = ArgumentCaptor.forClass(HardSelectQueryStruct.class);
			queries.when(() -> QueryExecutionUtility.flushRsToMap(any(IRDBMSEngine.class), query.capture()))
					.thenReturn(REMOVE_RESULT);

			assertEquals(REMOVE_RESULT, reactor.execute().getValue());
			assertEquals("remove  @~/uploads/orders.csv.gz", query.getValue().getQuery());
		}
	}

	@Test
	void userWithOnlyViewAccessIsRefused() {
		try (MockedStatic<SecurityEngineUtils> security = mockStatic(SecurityEngineUtils.class);
				MockedStatic<Utility> utility = mockStatic(Utility.class)) {
			security.when(() -> SecurityEngineUtils.userCanViewEngine(any(), anyString())).thenReturn(true);
			security.when(() -> SecurityEngineUtils.userCanEditEngine(any(), anyString())).thenReturn(false);

			assertThrows(IllegalArgumentException.class, reactor::execute);
			utility.verify(() -> Utility.getDatabase(anyString()), never());
		}
	}
}
