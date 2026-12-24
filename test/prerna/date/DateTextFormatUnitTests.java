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

import java.time.ZoneId;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class DateTextFormatUnitTests {

	@ParameterizedTest
	@CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
			2024-03-15                    | yyyy-MM-dd
			2024/3/5                      | yyyy/M/d
			2024-13-01                    | yyyy-dd-MM
			3/4/2024                      | M/d/yyyy
			03/04/2024                    | MM/dd/yyyy
			13/12/1991                    | dd/MM/yyyy
			5/15/91                       | M/dd/yy
			91-05-15                      | yy-MM-dd
			Mar 15, 2024                  | MMM dd, yyyy
			MAR 5 2024                    | MMM d yyyy
			March 15, 2024                | MMMM dd, yyyy
			May 5, 2024                   | MMM d, yyyy
			15-Mar-2024                   | dd-MMM-yyyy
			15 Mar, 2024                  | dd MMM, yyyy
			2024 Mar 15                   | yyyy MMM dd
			2024-03-15 10:30:00           | yyyy-MM-dd HH:mm:ss
			2024-03-15 9:05               | yyyy-MM-dd H:mm
			2024-03-15 10:30:45.0         | yyyy-MM-dd HH:mm:ss.S
			2024-03-15 10:30:45.123456    | yyyy-MM-dd HH:mm:ss.SSSSSS
			2024-03-15T10:30:00Z          | yyyy-MM-dd'T'HH:mm:ssXXX
			2024-03-15T10:30:00.123-04:00 | yyyy-MM-dd'T'HH:mm:ss.SSSXXX
			2024-03-15 10:30:00 +0530     | yyyy-MM-dd HH:mm:ss XX
			2024-03-15 10:30:00+05        | yyyy-MM-dd HH:mm:ssX
			3/15/2024 2:30 PM             | M/dd/yyyy h:mm a
			03/15/2024 02:30:00pm         | MM/dd/yyyy hh:mm:ssa
			""")
	void findAll_firstFormat_readsTheText(String text, String expected) {
		assertEquals(expected, DateTextFormat.findAll(text).get(0).pattern());

		// Every format found reads the text it was found in
		for (DateTextFormat format : DateTextFormat.findAll(text)) {
			assertNotNull(DateTextReader.read(text, format.pattern(), ZoneId.of("UTC")), format.pattern());
		}
	}

	@Test
	void findAll_givesEveryFormatThatFits_monthFirst() {
		assertEquals(List.of("M/d/yyyy", "d/M/yyyy"), patterns("3/4/2024"));
		assertEquals(List.of("dd/MM/yyyy"), patterns("25/04/2024"));
		assertEquals(List.of("MMM d, yyyy", "MMMM d, yyyy"), patterns("May 5, 2024"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "", "hello", "N/A", "42", "3.14", "20240315", "1/2", "3/2024", "Mar 2024", "Mar-12",
			"555-1234", "123-45-6789", "192.168.10.24", "3 4 2024", "3/4-2024", "02/31/2024", "02/29/2023", "31/02/24",
			"04-31-10", "31 Feb 24", "00/10/2024", "0000-01-01", "13/13/2024", "Foo 15, 2024", "2024-03-15 25:00",
			"2024-03-15 10:60", "2024-03-15 10:30:60", "3/15/2024 14:30 PM", "3/15/2024 0:30 AM",
			"2024-03-15T10:30:00+99:00", "2024-03-15 10", "2024-03-15 " })
	void findAll_textThatIsNotADate_isEmpty(String text) {
		assertEquals(List.of(), DateTextFormat.findAll(text));
	}

	private static List<String> patterns(String text) {
		return DateTextFormat.findAll(text).stream().map(DateTextFormat::pattern).toList();
	}
}
