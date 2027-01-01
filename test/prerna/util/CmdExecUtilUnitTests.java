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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Checks that a value on a command line stays one argument of it.
 */
class CmdExecUtilUnitTests {

	@ParameterizedTest
	@ValueSource(strings = { "main", "feature/new-page_2.0", "https://example.com/team/app.git",
			"git@example.com:team/app.git" })
	void aPlainArgumentIsWrittenAsItIs(String value) {
		assertEquals(value, CmdExecUtil.quoteArgument(value));
	}

	@ParameterizedTest
	@ValueSource(strings = { "", "Jane Doe", "main; id", "$(id)", "`id`", "a|b", "a&b", "a>b", "a\nb", "a\\b", "~",
			"*" })
	void anArgumentTheShellWouldReadIsQuoted(String value) {
		assertEquals("'" + value + "'", CmdExecUtil.quoteArgument(value));
	}

	@Test
	void aQuoteInAnArgumentDoesNotEndIt() {
		assertEquals("'a'\\''; id; '\\''b'", CmdExecUtil.quoteArgument("a'; id; 'b"));
	}
}
