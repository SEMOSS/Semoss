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
package prerna.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class AccessPermissionEnumUnitTests {

	private static Map<String, Object> row(String user, Object permission) {
		Map<String, Object> row = new HashMap<>();
		row.put("userid", user);
		row.put("permission", permission);
		return row;
	}

	@ParameterizedTest
	@CsvSource({ "OWNER,OWNER", "edit,EDIT", "' Read_Only ',READ_ONLY" })
	void requireValidLevelNameReturnsTheNameOfALevelInAnyCase(String sent, String name) {
		assertEquals(name, AccessPermissionEnum.requireValidLevelName(sent));
	}

	@ParameterizedTest
	@NullAndEmptySource
	@ValueSource(strings = { " ", "OWNR", "1", "ADMIN" })
	void requireValidLevelNameRefusesAMissingOrUnknownLevel(String sent) {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AccessPermissionEnum.requireValidLevelName(sent));
		assertEquals("The permission must be OWNER, EDIT or READ_ONLY. Received value = " + sent, e.getMessage());
	}

	@ParameterizedTest
	@CsvSource({ "OWNER,1", "edit,2", "Read_Only,3" })
	void theOrReadOnlyLookupsFindALevelByItsNameOrId(String name, int id) {
		AccessPermissionEnum level = AccessPermissionEnum.getLevelByIdOrNull(id);

		assertEquals(level, AccessPermissionEnum.getLevelByNameOrReadOnly(name));
		assertEquals(id, AccessPermissionEnum.getLevelIdByNameOrReadOnly(name));
		assertEquals(level.getLevelName(), AccessPermissionEnum.getLevelNameByIdOrReadOnly(id));
		assertEquals(level.getLevelName(), AccessPermissionEnum.getLevelNameByIdOrReadOnly(String.valueOf(id)));
	}

	@ParameterizedTest
	@NullAndEmptySource
	@ValueSource(strings = { "OWNR", "7", " OWNER " })
	void theOrReadOnlyLookupsReadAnUnknownNameOrIdAsReadOnly(String unknown) {
		assertEquals(AccessPermissionEnum.READ_ONLY, AccessPermissionEnum.getLevelByNameOrReadOnly(unknown));
		assertEquals(3, AccessPermissionEnum.getLevelIdByNameOrReadOnly(unknown));
		assertEquals("READ_ONLY", AccessPermissionEnum.getLevelNameByIdOrReadOnly(unknown));
		assertEquals("READ_ONLY", AccessPermissionEnum.getLevelNameByIdOrReadOnly(7));
	}

	@ParameterizedTest
	@CsvSource({ "1,true,true", "2,true,false", "3,false,false", "0,false,false", "7,false,false" })
	void ownersAndEditorsCanEditAndOnlyOwnersAreOwners(int id, boolean canEdit, boolean isOwner) {
		assertEquals(canEdit, AccessPermissionEnum.canEdit(id));
		assertEquals(isOwner, AccessPermissionEnum.isOwner(id));
	}

	@Test
	void theMapsPairEveryLevelsIdWithItsName() {
		assertEquals(Map.of(1, "OWNER", 2, "EDIT", 3, "READ_ONLY"), AccessPermissionEnum.mapLevelIdsToNames());
		assertEquals(Map.of("OWNER", 1, "EDIT", 2, "READ_ONLY", 3), AccessPermissionEnum.mapLevelNamesToIds());
	}

	@ParameterizedTest
	@CsvSource({ "OWNER,1", "EDIT,2", "READ_ONLY,3", "OWNR,7" })
	void theDeprecatedNamesAnswerAsTheOnesThatReplaceThem(String name, int id) {
		AccessPermissionEnum level = AccessPermissionEnum.getLevelByNameOrReadOnly(name);

		assertEquals(level.getLevelName(), level.getPermission());
		assertEquals(level, AccessPermissionEnum.getPermissionByValue(name));
		assertEquals(level.getId(), AccessPermissionEnum.getIdByPermission(name));
		assertEquals(level.getLevelName(), AccessPermissionEnum.getPermissionValueById(id));
		assertEquals(level.getLevelName(), AccessPermissionEnum.getPermissionValueById(String.valueOf(id)));
		assertEquals(AccessPermissionEnum.canEdit(id), AccessPermissionEnum.isEditor(id));
	}

	@Test
	void requireValidLevelNameOnEachRowWritesTheNameOfEachRowsLevelBack() {
		List<Map<String, Object>> rows = new ArrayList<>(List.of(row("u1", "owner"), row("u2", " edit ")));

		assertEquals(rows, AccessPermissionEnum.requireValidLevelNameOnEachRow(rows));
		assertEquals("OWNER", rows.get(0).get("permission"));
		assertEquals("EDIT", rows.get(1).get("permission"));
	}

	@Test
	void requireValidLevelNameOnEachRowRefusesARowWithoutAValidLevel() {
		List<Map<String, Object>> rows = new ArrayList<>(List.of(row("u1", "EDIT"), row("u2", 7.0)));

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AccessPermissionEnum.requireValidLevelNameOnEachRow(rows));
		assertEquals("The permission must be OWNER, EDIT or READ_ONLY. Received value = 7.0", e.getMessage());
	}

	@Test
	void requireValidLevelNameOnEachRowRefusesAMissingRowAndLeavesNoRowsAlone() {
		List<Map<String, Object>> rows = new ArrayList<>();
		rows.add(null);

		assertThrows(IllegalArgumentException.class, () -> AccessPermissionEnum.requireValidLevelNameOnEachRow(rows));
		assertNull(AccessPermissionEnum.requireValidLevelNameOnEachRow(null));
	}

	@ParameterizedTest
	@CsvSource({ "OWNER,OWNER", "edit,EDIT", "' Read_Only ',READ_ONLY" })
	void requireValidLevelNameIfPresentReturnsTheNameOfALevelInAnyCase(String sent, String name) {
		assertEquals(name, AccessPermissionEnum.requireValidLevelNameIfPresent(sent));
	}

	@ParameterizedTest
	@NullAndEmptySource
	@ValueSource(strings = " ")
	void requireValidLevelNameIfPresentReturnsNullWhenNoLevelIsSent(String sent) {
		assertNull(AccessPermissionEnum.requireValidLevelNameIfPresent(sent));
	}

	@ParameterizedTest
	@ValueSource(strings = { "OWNR", "1", "ADMIN", "null" })
	void requireValidLevelNameIfPresentRefusesAnUnknownLevel(String sent) {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AccessPermissionEnum.requireValidLevelNameIfPresent(sent));
		assertEquals("The permission must be OWNER, EDIT or READ_ONLY. Received value = " + sent, e.getMessage());
	}

	@Test
	void requireValidLevelNameOnEachRowIfPresentWritesBackTheLevelsSentAndLeavesTheOtherRowsAsTheyAre() {
		Map<String, Object> noLevel = new HashMap<>(Map.of("userid", "u2"));
		List<Map<String, Object>> rows = new ArrayList<>(
				List.of(row("u1", " edit "), noLevel, row("u3", null), row("u4", " ")));

		assertEquals(rows, AccessPermissionEnum.requireValidLevelNameOnEachRowIfPresent(rows));

		assertEquals("EDIT", rows.get(0).get("permission"));
		assertEquals(Map.of("userid", "u2"), noLevel);
		assertEquals(row("u3", null), rows.get(2));
		assertEquals(row("u4", " "), rows.get(3));
	}

	@Test
	void requireValidLevelNameOnEachRowIfPresentRefusesARowWithAnUnknownLevelAndAMissingRow() {
		List<Map<String, Object>> rows = new ArrayList<>(List.of(row("u1", null), row("u2", 7.0)));

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AccessPermissionEnum.requireValidLevelNameOnEachRowIfPresent(rows));
		assertEquals("The permission must be OWNER, EDIT or READ_ONLY. Received value = 7.0", e.getMessage());

		rows.set(1, null);
		assertThrows(IllegalArgumentException.class,
				() -> AccessPermissionEnum.requireValidLevelNameOnEachRowIfPresent(rows));
		assertNull(AccessPermissionEnum.requireValidLevelNameOnEachRowIfPresent(null));
	}

	@ParameterizedTest
	@ValueSource(ints = { 1, 2, 3 })
	void requireValidLevelIdReturnsTheIdOfALevel(int id) {
		assertEquals(id, AccessPermissionEnum.requireValidLevelId(id));
	}

	@ParameterizedTest
	@CsvSource({ "OWNER,OWNER", "edit,EDIT", "' Read_Only ',READ_ONLY", "1,OWNER", "2,EDIT", "' 3 ',READ_ONLY" })
	void requireValidLevelByNameOrIdReturnsTheLevel(String sent, AccessPermissionEnum level) {
		assertEquals(level, AccessPermissionEnum.requireValidLevelByNameOrId(sent));
	}

	@ParameterizedTest
	@NullAndEmptySource
	@ValueSource(strings = { " ", "OWNR", "0", "4", "7", "-1", "2.5", "null" })
	void requireValidLevelByNameOrIdRefusesAMissingOrUnknownLevel(String sent) {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AccessPermissionEnum.requireValidLevelByNameOrId(sent));
		assertEquals("The permission must be OWNER, EDIT or READ_ONLY, or its id: 1, 2 or 3. Received value = " + sent,
				e.getMessage());
	}

	@Test
	void getLevelByIdOrNullReturnsTheLevelWithTheId() {
		assertEquals(AccessPermissionEnum.OWNER, AccessPermissionEnum.getLevelByIdOrNull(1));
		assertEquals(AccessPermissionEnum.EDIT, AccessPermissionEnum.getLevelByIdOrNull(2));
		assertEquals(AccessPermissionEnum.READ_ONLY, AccessPermissionEnum.getLevelByIdOrNull(3));
	}

	@ParameterizedTest
	@ValueSource(ints = { 0, 4, 7, -1 })
	void getLevelByIdOrNullReturnsNullForAnIdThatIsNotALevel(int id) {
		assertNull(AccessPermissionEnum.getLevelByIdOrNull(id));
	}

	@ParameterizedTest
	@ValueSource(ints = { 0, 4, 7, -1 })
	void requireValidLevelIdRefusesAnIdThatIsNotALevel(int id) {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AccessPermissionEnum.requireValidLevelId(id));
		assertEquals("The permission must be 1 (OWNER), 2 (EDIT) or 3 (READ_ONLY). Received value = " + id,
				e.getMessage());
	}
}
