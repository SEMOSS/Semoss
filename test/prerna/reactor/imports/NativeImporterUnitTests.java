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
package prerna.reactor.imports;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.ds.nativeframe.NativeFrame;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.AbstractQueryStruct.QUERY_STRUCT_TYPE;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.transform.QSAliasToPhysicalConverter;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.execptions.SemossPixelException;

class NativeImporterUnitTests {

	private NativeFrame frame;

	@BeforeEach
	void setUp() {
		frame = mock(NativeFrame.class);
		when(frame.getName()).thenReturn("myFrame");
		when(frame.getEngineId()).thenReturn("database-1");
	}

	@Test
	void aQueryWhoseColumnsCannotBeReadGivesAnErrorThatSaysSo() throws Exception {
		SQLException cause = new SQLException("Table MOVIE not found");
		IRDBMSEngine database = mock(IRDBMSEngine.class);
		when(database.getPreparedStatement(any())).thenThrow(cause);
		HardSelectQueryStruct qs = spy(new HardSelectQueryStruct());
		qs.setQsType(QUERY_STRUCT_TYPE.RAW_ENGINE_QUERY);
		qs.setQuery("SELECT * FROM MOVIE");
		when(qs.retrieveQueryStructEngine()).thenReturn(database);

		IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
				() -> new NativeImporter(frame, qs).insertData());

		assertEquals("Unable to read the columns of the query: Table MOVIE not found", error.getMessage());
		assertSame(cause, error.getCause());
	}

	@Test
	void rowsOverTheSizeLimitAreClosedAndNotMerged() throws Exception {
		IRawSelectWrapper frameRows = mock(IRawSelectWrapper.class);
		when(frame.getQueryStruct()).thenReturn(new SelectQueryStruct());
		when(frame.query(any(SelectQueryStruct.class))).thenReturn(frameRows);
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.setQsType(QUERY_STRUCT_TYPE.ENGINE);
		qs.setEngineId("database-2");

		try (MockedStatic<FrameSizeRetrictions> limits = mockStatic(FrameSizeRetrictions.class);
				MockedStatic<QSAliasToPhysicalConverter> converter = mockStatic(QSAliasToPhysicalConverter.class)) {
			limits.when(() -> FrameSizeRetrictions.sizeWithinLimit(anyLong())).thenReturn(false);
			converter.when(() -> QSAliasToPhysicalConverter.getPhysicalQs(any(SelectQueryStruct.class), any()))
					.thenReturn(qs);

			SemossPixelException error = assertThrows(SemossPixelException.class,
					() -> new NativeImporter(frame, qs).mergeData(List.of()));

			assertEquals(PixelOperationType.FRAME_SIZE_LIMIT_EXCEEDED, error.getNoun().getOpType().get(0));
		}

		verify(frameRows).close();
	}
}
