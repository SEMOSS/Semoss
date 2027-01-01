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
package prerna.date;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.time.Year;
import java.time.ZoneId;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DateTextReaderUnitTests {

	private static final ZoneId NEW_YORK = ZoneId.of("America/New_York");

	@ParameterizedTest
	@CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
			2024-03-15              | yyyy-MM-dd                | 2024-03-15T00:00
			3/5/2024                | M/d/yyyy                  | 2024-03-05T00:00
			03/05/2024              | M/d/yyyy                  | 2024-03-05T00:00
			MAR 15, 2024            | MMM d, yyyy               | 2024-03-15T00:00
			march 15, 2024          | MMMM d, yyyy              | 2024-03-15T00:00
			3/15/2024 2:30 pm       | M/d/yyyy h:mm a           | 2024-03-15T14:30
			3/15/2024 12:05 AM      | M/d/yyyy h:mm a           | 2024-03-15T00:05
			20240315103045          | yyyyMMddHHmmss            | 2024-03-15T10:30:45
			2024-03-15 24:00:00     | yyyy-MM-dd HH:mm:ss       | 2024-03-16T00:00
			2024-03-15T10:30:00Z    | yyyy-MM-dd'T'HH:mm:ss'Z'  | 2024-03-15T10:30
			15 of yy 2024 03        | d 'of yy' yyyy MM         | 2024-03-15T00:00
			""")
	void read_withItsPattern(String text, String pattern, LocalDateTime expected) {
		assertEquals(expected, read(text, pattern));
	}

	@ParameterizedTest
	@CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
			2024-03-15 10:30:45.1         | 2024-03-15T10:30:45.1
			2024-03-15 10:30:45.123456789 | 2024-03-15T10:30:45.123456789
			2024-03-15 10:30:45           | 2024-03-15T10:30:45
			2024-03-15 10:30              | 2024-03-15T10:30
			2024-03-15                    | 2024-03-15T00:00
			""")
	void read_theTextCanLeaveOutTheEndOfTheTime(String text, LocalDateTime expected) {
		assertEquals(expected, read(text, "yyyy-MM-dd HH:mm:ss.SSS"));
	}

	@ParameterizedTest
	@CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
			02/30/2024              | MM/dd/yyyy
			02/29/2023              | MM/dd/yyyy
			04/31/2024              | MM/dd/yyyy
			3/15/2024               | MM/dd/yyyy
			2024-03-15 10:30:00     | yyyy-MM-dd
			2024-03-15 10:30:45.123 | yyyy-MM-dd HH:mm:ss
			not a date              | yyyy-MM-dd
			""")
	void read_textThatIsNotInThePattern_isNull(String text, String pattern) {
		assertNull(DateTextReader.read(text, pattern, NEW_YORK));
	}

	@Test
	void read_twoDigitYears_areWithinTheLast80YearsOrTheNext19() {
		int thisYear = Year.now().getValue();
		for (int year = thisYear - 80; year <= thisYear + 19; year++) {
			String text = "%02d-07-04".formatted(year % 100);
			assertEquals(LocalDateTime.of(year, 7, 4, 0, 0), read(text, "yy-MM-dd"), text);
			assertEquals(year, DateTextReader.fullYear(year % 100));
		}
	}

	@Test
	void read_anOffset_isTheSameMomentInTheZone() {
		String pattern = "yyyy-MM-dd'T'HH:mm:ssXXX";
		assertEquals(LocalDateTime.of(2024, 3, 15, 6, 30), read("2024-03-15T10:30:00Z", pattern));
		assertEquals(LocalDateTime.of(2024, 3, 15, 1, 0), read("2024-03-15T10:30:00+05:30", pattern));
		assertEquals(NEW_YORK, DateTextReader.read("2024-03-15T10:30:00Z", pattern, NEW_YORK).getZone());
	}

	@Test
	void read_refusesWhatIsOutOfRangeAndPatternsThatAreNotDates() {
		assertThrows(DateTimeException.class, () -> read("2024-13-01", "yyyy-MM-dd"));
		assertThrows(IllegalArgumentException.class, () -> read("2024-03-15", "not a pattern"));
	}

	private static LocalDateTime read(String text, String pattern) {
		return DateTextReader.read(text, pattern, NEW_YORK).toLocalDateTime();
	}
}
