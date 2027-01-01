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
package prerna.auth.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The end dates access can have: one that has passed is refused, and an
 * Author's access never ends.
 */
class AccessEndDateRulesUnitTests extends AbstractAccessEditUnitTestsSetup {

	/** An end date that has passed, as a request sends it */
	private static final String PASSED_END_DATE = "2021-01-01T00:00:00Z";

	///
	/// end dates that have passed
	///

	@ParameterizedTest
	@MethodSource("edits")
	void anEditWithAnEndDateThatHasPassedSavesNothing(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, CURRENT_END_DATE);

		for (String level : new String[] { null, "EDIT" }) {
			assertPassedEndDateRefused(way, level);
		}

		assertEquals(List.of(new Access(READ_ONLY, CURRENT_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("adds")
	void accessIsNotGivenWithAnEndDateThatHasPassed(AccessWay way) throws Exception {
		deleteAccess(way.row());

		assertPassedEndDateRefused(way, "EDIT");

		assertEquals(List.of(), read(way.row()));
	}

	private void assertPassedEndDateRefused(AccessWay way, String level) {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> make(way, level, PASSED_END_DATE));

		assertTrue(refusal.getMessage().contains("The end date " + PASSED_END_DATE), refusal.getMessage());
		assertTrue(refusal.getMessage().endsWith("has already passed. Choose a later one."), refusal.getMessage());
	}

	///
	/// an Author's access never ends
	///

	@ParameterizedTest
	@MethodSource("editsOfPeopleAndTeams")
	void anEditThatMakesAnAuthorRemovesTheEndDate(AccessWay way) throws Exception {
		for (String endDate : new String[] { null, "" }) {
			setAccess(way.row(), READ_ONLY, CURRENT_END_DATE);

			make(way, "OWNER", endDate);

			assertEquals(List.of(new Access(OWNER, null)), read(way.row()));
		}
	}

	@ParameterizedTest
	@MethodSource("editsOfPeopleAndTeams")
	void anEditDoesNotGiveAnAuthorAnEndDate(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, CURRENT_END_DATE);
		assertAuthorEndDateRefused(way, "OWNER");
		assertEquals(List.of(new Access(READ_ONLY, CURRENT_END_DATE)), read(way.row()));

		// an Author already, whether or not the edit says so
		setAccess(way.row(), OWNER, null);
		assertAuthorEndDateRefused(way, "OWNER");
		assertAuthorEndDateRefused(way, null);
		assertEquals(List.of(new Access(OWNER, null)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("editsOfPeopleAndTeams")
	void anAuthorWithAnEndDateKeepsItUntilABlankOneRemovesIt(AccessWay way) throws Exception {
		setAccess(way.row(), OWNER, CURRENT_END_DATE);

		assertAuthorEndDateRefused(way, null);
		assertEquals(List.of(new Access(OWNER, CURRENT_END_DATE)), read(way.row()));

		make(way, null, "");
		assertEquals(List.of(new Access(OWNER, null)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("editsOfPeopleAndTeams")
	void anAuthorCanBeGivenALowerLevelWithAnEndDate(AccessWay way) throws Exception {
		setAccess(way.row(), OWNER, null);

		make(way, "EDIT", END_DATE);

		assertEquals(List.of(new Access(EDIT, STORED_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("adds")
	void authorAccessIsGivenOnlyWithNoEndDate(AccessWay way) throws Exception {
		deleteAccess(way.row());

		assertAuthorEndDateRefused(way, "OWNER");
		assertEquals(List.of(), read(way.row()));

		make(way, "OWNER", null);
		assertEquals(List.of(new Access(OWNER, null)), read(way.row()));
	}

	private void assertAuthorEndDateRefused(AccessWay way, String level) {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> make(way, level, END_DATE));

		assertTrue(refusal.getMessage().contains("An Author's access never ends"), refusal.getMessage());
	}
}
