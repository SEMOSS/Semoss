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
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.access.UserAccess;
import prerna.auth.utils.CurrentPermissionLevel.LevelAndTeam;

/**
 * Where the level a person has now comes from: their own access, a team, or the
 * resource being public.
 */
class CurrentPermissionLevelUnitTests {

	@Test
	void aPersonsOwnLevelGivesDirectAccess() {
		assertEquals(UserAccess.direct(AccessPermissionEnum.EDIT),
				CurrentPermissionLevel.toUserAccess(new LevelAndTeam(2, null, null), () -> false));
	}

	@Test
	void aTeamLevelGivesTeamAccessWithTheTeamThatGivesIt() {
		assertEquals(UserAccess.team(AccessPermissionEnum.OWNER, "team", "CUSTOM"),
				CurrentPermissionLevel.toUserAccess(new LevelAndTeam(1, "team", "CUSTOM"), () -> false));
	}

	@Test
	void aGrantIsReportedOverTheResourceBeingPublic() {
		assertEquals(UserAccess.direct(AccessPermissionEnum.READ_ONLY),
				CurrentPermissionLevel.toUserAccess(new LevelAndTeam(3, null, null), () -> true));
	}

	@Test
	void noLevelGivesReadOnlyOnAPublicResourceAndNothingOtherwise() {
		assertEquals(UserAccess.publicRead(), CurrentPermissionLevel.toUserAccess(null, () -> true));
		assertNull(CurrentPermissionLevel.toUserAccess(null, () -> false));
	}

	@ParameterizedTest
	@ValueSource(ints = { 0, 4, 7, -1 })
	void aLevelThatIsNotOneTwoOrThreeCountsAsNoGrant(int levelId) {
		LevelAndTeam level = new LevelAndTeam(levelId, null, null);
		assertEquals(UserAccess.publicRead(), CurrentPermissionLevel.toUserAccess(level, () -> true));
		assertNull(CurrentPermissionLevel.toUserAccess(level, () -> false));
	}
}
