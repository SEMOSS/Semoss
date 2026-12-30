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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * What an edit of access changes and what it leaves as it is.
 *
 * <p>
 * An edit sends a level, an end date or both, and keeps what it does not send:
 * a null end date keeps the one there is and a blank one removes it. What an
 * end date may be is in {@link AccessEndDateRulesUnitTests}, and access that
 * has ended in {@link EndedAccessUnitTests}.
 * </p>
 */
class AccessEditUnitTests extends AbstractAccessEditUnitTestsSetup {

	@ParameterizedTest
	@MethodSource("edits")
	void anEditChangesWhatItSendsAndKeepsTheRest(AccessWay way) throws Exception {
		for (EditCase edit : EDITS) {
			setAccess(way.row(), READ_ONLY, edit.current());

			assertDoesNotThrow(() -> make(way, edit.level(), edit.endDate()), edit.name());

			assertEquals(List.of(edit.after()), read(way.row()), edit.name());
		}
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditLeavesEveryOtherRowAsItIs(AccessWay way) throws Exception {
		giveNeighborsAccess();
		List<String> others = readOtherRows(way.row());
		assertTrue(others.size() > 1, "no other rows to compare");

		for (EditCase edit : EDITS) {
			setAccess(way.row(), READ_ONLY, edit.current());

			make(way, edit.level(), edit.endDate());

			assertEquals(others, readOtherRows(way.row()), edit.name());
		}
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditThatSendsNothingIsRefused(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, CURRENT_END_DATE);

		for (String noLevel : new String[] { null, "", " " }) {
			IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
					() -> make(way, noLevel, null));

			assertTrue(
					refusal.getMessage()
							.contains("does not say what to change. Send a permission, an end date or both."),
					refusal.getMessage());
		}
		assertEquals(List.of(new Access(READ_ONLY, CURRENT_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditWithAnEndDateThatCannotBeReadSavesNothing(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, CURRENT_END_DATE);

		for (String level : new String[] { null, "EDIT" }) {
			// a date with no time and no zone does not say when the access ends
			for (String endDate : List.of("soon", "2099-01-01")) {
				IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
						() -> make(way, level, endDate));

				// a list of people on an engine names the person after the date
				assertTrue(refusal.getMessage().contains("The end date " + endDate), refusal.getMessage());
				assertTrue(refusal.getMessage().endsWith("is not a valid date"), refusal.getMessage());
			}
		}
		assertEquals(List.of(new Access(READ_ONLY, CURRENT_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditOfAnEndDateKeepsTheLevelAnotherSaveGivesMeanwhile(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, CURRENT_END_DATE);

		makeWhile(() -> make(way, null, END_DATE), () -> setAccess(way.row(), EDIT, CURRENT_END_DATE));

		assertEquals(List.of(new Access(EDIT, STORED_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditOfALevelKeepsTheEndDateAnotherSaveGivesMeanwhile(AccessWay way) throws Exception {
		setAccess(way.row(), READ_ONLY, null);

		makeWhile(() -> make(way, "EDIT", null), () -> setAccess(way.row(), READ_ONLY, CURRENT_END_DATE));

		assertEquals(List.of(new Access(EDIT, CURRENT_END_DATE)), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("edits")
	void anEditDoesNotBringBackAccessTakenAwayMeanwhile(AccessWay way) throws Exception {
		for (EditCase edit : EDITS) {
			restoreAccess(way.row());
			setAccess(way.row(), READ_ONLY, edit.current());

			makeWhile(() -> make(way, edit.level(), edit.endDate()), () -> deleteAccess(way.row()));

			assertEquals(List.of(), read(way.row()), edit.name());
		}
	}

	///
	/// editing access that is not there
	///

	@ParameterizedTest
	@MethodSource("editsOfPeopleAndTeams")
	void anEditOfAPersonOrTeamWithNoAccessIsRefused(AccessWay way) throws Exception {
		deleteAccess(way.row());

		for (EditCase edit : EDITS) {
			assertRefused(way, edit.level(), edit.endDate());
		}

		assertEquals(List.of(), read(way.row()));
	}

	@ParameterizedTest
	@MethodSource("editsOfAppsAndEngines")
	void anAppOrEngineWithNoAccessIsGivenItOnlyWithALevel(AccessWay way) throws Exception {
		deleteAccess(way.row());

		assertRefused(way, null, END_DATE);
		assertRefused(way, null, "");
		assertEquals(List.of(), read(way.row()));

		make(way, "EDIT", END_DATE);
		assertEquals(List.of(new Access(EDIT, STORED_END_DATE)), read(way.row()));
	}
}
