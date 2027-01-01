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

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import prerna.auth.AccessPermissionEnum;
import prerna.date.SemossDate;

/**
 * What the rows of a permission table say of someone's access: the level they
 * hold, whether it still gives access, and when it ends.
 */
class StoredAccessUnitTests {

	private static final Integer OWNER = AccessPermissionEnum.OWNER.getId();
	private static final Integer EDIT = AccessPermissionEnum.EDIT.getId();
	private static final Integer READ_ONLY = AccessPermissionEnum.READ_ONLY.getId();

	private static final OffsetDateTime SOONER = OffsetDateTime.parse("2098-01-01T00:00:00Z");
	private static final OffsetDateTime LATER = OffsetDateTime.parse("2099-01-01T00:00:00Z");

	/** Yesterday and tomorrow, as each way to read a table returns an end date */
	static Stream<Object[]> pastAndFutureEndDates() {
		LocalDateTime now = LocalDateTime.now(ZoneOffset.UTC);
		LocalDateTime past = now.minusDays(1);
		LocalDateTime future = now.plusDays(1);
		return Stream.of(new Object[] { Timestamp.valueOf(past), Timestamp.valueOf(future) },
				new Object[] { new SemossDate(past, ZoneOffset.UTC), new SemossDate(future, ZoneOffset.UTC) },
				new Object[] { past, future });
	}

	@ParameterizedTest
	@MethodSource("pastAndFutureEndDates")
	void aRowGivesAccessUntilItsEndDate(Object past, Object future) {
		assertEquals(new StoredAccess(EDIT, true, AbstractSecurityUtils.toEndDateInUtc(future)),
				StoredAccess.ofRow(EDIT, future));
		assertEquals(new StoredAccess(EDIT, false, AbstractSecurityUtils.toEndDateInUtc(past)),
				StoredAccess.ofRow(EDIT, past));
	}

	@Test
	void anEndDateIsReadAsTheMomentItIsStoredAsInUtc() {
		Timestamp stored = Timestamp.valueOf("2099-01-01 00:00:00");

		assertEquals(OffsetDateTime.parse("2099-01-01T00:00:00Z"), StoredAccess.ofRow(EDIT, stored).endDate());
	}

	@Test
	void aRowWithNoEndDateGivesAccess() {
		assertEquals(new StoredAccess(EDIT, true, null), StoredAccess.ofRow(EDIT, null));
	}

	@Test
	void aRowWithNoLevelGivesNone() {
		assertEquals(new StoredAccess(null, false, null), StoredAccess.ofRow(null, null));
		// nor does it say when access ends
		assertEquals(new StoredAccess(null, false, null),
				StoredAccess.ofRow(null, Timestamp.valueOf(LocalDateTime.now(ZoneOffset.UTC).plusDays(1))));
	}

	@Test
	void aLevelIsReadFromAnyNumber() {
		assertEquals(new StoredAccess(EDIT, true, null), StoredAccess.ofRow(2L, null));
		assertEquals(new StoredAccess(EDIT, true, null), StoredAccess.ofRow(2.0, null));
	}

	@Test
	void severalRowsGiveTheHighestLevelAmongThem() {
		assertTogether(new StoredAccess(OWNER, true, null), new StoredAccess(READ_ONLY, true, null),
				new StoredAccess(OWNER, true, null));
		assertTogether(new StoredAccess(EDIT, true, null), new StoredAccess(EDIT, true, null),
				new StoredAccess(READ_ONLY, true, null));
	}

	@Test
	void severalRowsGiveAccessWhileOneOfThemDoes() {
		assertTogether(new StoredAccess(EDIT, true, LATER), new StoredAccess(EDIT, false, SOONER),
				new StoredAccess(READ_ONLY, true, LATER));
		assertTogether(new StoredAccess(EDIT, false, LATER), new StoredAccess(EDIT, false, SOONER),
				new StoredAccess(READ_ONLY, false, LATER));
	}

	@Test
	void severalRowsEndWithTheLastOfThem() {
		assertTogether(new StoredAccess(EDIT, true, LATER), new StoredAccess(EDIT, true, SOONER),
				new StoredAccess(EDIT, true, LATER));
		assertTogether(new StoredAccess(EDIT, true, null), new StoredAccess(EDIT, true, null),
				new StoredAccess(EDIT, true, LATER));
	}

	@Test
	void aRowWithNoLevelSaysNothingBesideOneThatHasOne() {
		StoredAccess ending = new StoredAccess(READ_ONLY, true, SOONER);

		assertTogether(ending, ending, StoredAccess.ofRow(null, null));
		assertTogether(new StoredAccess(null, false, null), StoredAccess.ofRow(null, null),
				StoredAccess.ofRow(null, null));
	}

	/** Checks what two rows say together, whichever is read first. */
	private static void assertTogether(StoredAccess expected, StoredAccess one, StoredAccess other) {
		assertEquals(expected, one.with(other));
		assertEquals(expected, other.with(one));
	}
}
