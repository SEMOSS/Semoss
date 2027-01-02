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
package prerna.util.gson;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.io.ObjectInputStream;
import java.io.Serializable;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import org.junit.jupiter.api.Test;

import prerna.date.SemossDate;
import prerna.util.gson.IHeadersDataRowAdapter.SerializedValuesAndTypes;

class IHeadersDataRowAdapterUnitTests {

	private static boolean made;

	@Test
	void valuesAreTheSameAfterTheyAreReadBack() {
		Object[] values = { "north", null, 1, 2.5, 3L, true, new BigDecimal("10.25"), new Date(0), new Timestamp(5),
				new SemossDate("2020-01-01", "yyyy-MM-dd"), LocalDate.of(2020, 1, 1),
				ZonedDateTime.of(2020, 1, 1, 10, 0, 0, 0, ZoneId.of("America/New_York")),
				new ArrayList<>(List.of("a", new Date(0))), new Object[] { "b", 1 } };

		assertArrayEquals(values, readBack(values));
	}

	@Test
	void aValueOfAnotherClassIsNotMade() {
		made = false;

		assertArrayEquals(new Object[] { null, null },
				readBack(new Object[] { new Other(), new ArrayList<>(List.of(new Other())) }));
		assertFalse(made);
	}

	private static Object[] readBack(Object[] values) {
		SerializedValuesAndTypes stored = IHeadersDataRowAdapter.serializeValues(values);
		return IHeadersDataRowAdapter.deserializeValues(stored.getSerializedValues(), stored.getSerializedValueTypes());
	}

	private static class Other implements Serializable {

		private static final long serialVersionUID = 1L;

		private void readObject(ObjectInputStream in) {
			made = true;
		}
	}
}
