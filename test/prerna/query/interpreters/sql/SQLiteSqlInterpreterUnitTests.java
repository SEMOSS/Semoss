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
package prerna.query.interpreters.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.LocalDateTime;
import java.time.ZoneId;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.algorithm.api.SemossDataType;
import prerna.date.SemossDate;
import prerna.util.Utility;

class SQLiteSqlInterpreterUnitTests {

	private static final LocalDateTime SHOWN = LocalDateTime.of(2026, 3, 4, 5, 6, 7);

	/**
	 * SQLite holds a time as the milliseconds of its clock time in the
	 * application's zone, so a filter on one is written the same way.
	 */
	@ParameterizedTest
	@ValueSource(strings = { "UTC", "Asia/Tokyo", "America/New_York" })
	void aDateIsWrittenAsItsClockTimeInTheApplicationsZone(String zone) {
		assertEquals(millisInApplicationZone(SHOWN), write(new SemossDate(SHOWN.atZone(ZoneId.of(zone)))));
	}

	@Test
	void aDateWhosePatternHasNoTimeIsWrittenAsTheStartOfItsDay() {
		SemossDate day = new SemossDate(SHOWN.atZone(ZoneId.of("Asia/Tokyo")), "yyyy-MM-dd");

		assertEquals(millisInApplicationZone(SHOWN.toLocalDate().atStartOfDay()), write(day));
	}

	@Test
	void aDateGivenAsTextIsWrittenTheSameWay() {
		assertEquals(millisInApplicationZone(SHOWN.toLocalDate().atStartOfDay()), write("2026-03-04"));
	}

	private static String write(Object date) {
		return new SQLiteSqlInterpreter().formatDate(date, SemossDataType.TIMESTAMP);
	}

	private static String millisInApplicationZone(LocalDateTime time) {
		return String.valueOf(time.atZone(Utility.getApplicationZoneIdObj()).toInstant().toEpochMilli());
	}
}
