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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.time.ZoneId;

import org.junit.jupiter.api.Test;

class DateColumnFormatUnitTests {

	@Test
	void oneValueThatFitsOnlyOneOrder_decidesTheColumn() {
		assertPattern("dd/MM/yyyy", "03/04/2024", "05/04/2024", "08/04/2024", "11/04/2024", "25/04/2024");
		assertPattern("dd/MM/yyyy", "25/04/2024", "03/04/2024");
		assertPattern("MM/dd/yyyy", "03/04/2024", "04/25/2024");
	}

	@Test
	void aColumnThatFitsBothOrders_hasTheMonthFirst() {
		assertPattern("MM/dd/yyyy", "03/04/2024", "05/06/2024");
	}

	@Test
	void numbersWithAndWithoutALeadingZero_shareAPattern() {
		assertPattern("M/d/yyyy", "10/15/2024", "3/4/2024");
		assertPattern("yyyy-MM-dd H:mm", "2024-03-15 10:30", "2024-03-15 9:05");
	}

	@Test
	void aNameThatIsShortAndFull_followsTheOthers() {
		assertPattern("MMMM d, yyyy", "May 5, 2024", "June 6, 2024");
		assertPattern("MMM d, yyyy", "May 5, 2024", "Jun 6, 2024");
	}

	@Test
	void aValueCanLeaveOutTheEndOfTheTime() {
		assertPattern("yyyy-MM-dd HH:mm:ss", "2024-03-15", "2024-03-15 10:30:00", "2024-03-16");
		assertPattern("yyyy-MM-dd HH:mm:ss.SSS", "2024-03-15 10:30:45.1", "2024-03-15 10:30:45.123",
				"2024-03-15 10:30:45", "2024-03-15 10:30");
	}

	@Test
	void aMistypedDay_doesNotMoveTheYearToTheFront() {
		assertNull(find("15/02/24", "31/02/24"));
		assertNull(find("04/15/10", "04/31/10"));
		// No month has 98 days, so these have the year first
		assertPattern("yy/MM/dd", "98/02/15", "98/02/28");
		// These are days in either order, and the year last is chosen first
		assertPattern("dd/MM/yy", "24/02/15", "24/02/29");
	}

	@Test
	void valuesThatNoOneFormatFits_haveNoPattern() {
		assertNull(find("2024-03-15", "3/15/2024"));
		assertNull(find("03/25/2024", "25/03/2024"));
		assertNull(find("2024-03-15 10:30", "2024-03-15 2:30 PM"));
		assertNull(find("2024-03-15T10:30:00Z", "2024-03-15T10:30:00"));
		assertNull(find("2024-03-15", "not a date", "2024-03-16"));
		assertNull(find());
	}

	/** Checks the column's pattern, and that it reads every value of the column */
	private static void assertPattern(String expected, String... values) {
		assertEquals(expected, find(values));
		for (String value : values) {
			assertNotNull(DateTextReader.read(value, expected, ZoneId.of("UTC")), value);
		}
	}

	private static String find(String... values) {
		DateColumnFormat format = new DateColumnFormat();
		for (String value : values) {
			format.add(value);
		}
		return format.getPattern();
	}
}
