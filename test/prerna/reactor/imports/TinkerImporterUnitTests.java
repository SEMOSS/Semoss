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

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.ds.OwlTemporalEngineMeta;
import prerna.ds.TinkerFrame;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.SelectQueryStruct;

class TinkerImporterUnitTests {

	private TinkerFrame frame;
	private IRawSelectWrapper rows;
	private SelectQueryStruct qs;

	@BeforeEach
	void setUp() {
		frame = mock(TinkerFrame.class);
		when(frame.getName()).thenReturn("myFrame");

		IHeadersDataRow row = mock(IHeadersDataRow.class);
		when(row.getHeaders()).thenReturn(new String[] { "Title", "Genre" });
		when(row.getValues()).thenReturn(new Object[] { "Alien", "Horror" });
		rows = mock(IRawSelectWrapper.class);
		when(rows.hasNext()).thenReturn(true, false);
		when(rows.next()).thenReturn(row);

		qs = new SelectQueryStruct();
		qs.addSelector("MOVIE", "Title");
		qs.addSelector("MOVIE", "Genre");
	}

	@Test
	void anImportClosesItsRows() throws Exception {
		new TinkerImporter(frame, qs, rows).insertData(mock(OwlTemporalEngineMeta.class));

		verify(frame).addRelationship(any(String[].class), any(Object[].class), any());
		verify(rows).close();
	}

	@Test
	void anImportThatFailsClosesItsRows() throws Exception {
		doThrow(new IllegalStateException("The graph is closed")).when(frame).addRelationship(any(String[].class),
				any(Object[].class), any());

		assertThrows(IllegalStateException.class,
				() -> new TinkerImporter(frame, qs, rows).insertData(mock(OwlTemporalEngineMeta.class)));

		verify(rows).close();
	}
}
