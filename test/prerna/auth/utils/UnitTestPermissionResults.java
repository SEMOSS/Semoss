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

import java.util.List;
import java.util.Map;

import prerna.util.ValueUtils;

/**
 * Reads what the permission batch and effective permission calls return: maps
 * and lists of maps, as the endpoints send them out.
 */
final class UnitTestPermissionResults {

	private UnitTestPermissionResults() {

	}

	/**
	 * Reads a value of a result that is itself a map.
	 *
	 * @param value the value
	 * @return its entries
	 */
	static Map<String, Object> map(Object value) {
		return ValueUtils.toStringKeyMap(value);
	}

	/**
	 * Reads a value of a result that is a list of maps.
	 *
	 * @param value the value
	 * @return the maps, in order
	 */
	static List<Map<String, Object>> list(Object value) {
		return ValueUtils.toStringKeyMaps(value);
	}

	/**
	 * Reads what a permission batch says about each of its changes.
	 *
	 * @param result the result of the batch
	 * @return a row for each change, in the order of the batch
	 */
	static List<Map<String, Object>> changes(Map<String, Object> result) {
		return list(result.get("changes"));
	}

	/**
	 * Finds the row of one person or team.
	 *
	 * @param rows      the rows, each with a {@code subject}
	 * @param subjectId the id of the person or team
	 * @return the row; the test fails when there is none
	 */
	static Map<String, Object> rowFor(List<Map<String, Object>> rows, String subjectId) {
		return rows.stream().filter(row -> subjectId.equals(map(row.get("subject")).get("id"))).findFirst()
				.orElseThrow(() -> new AssertionError("No row for " + subjectId));
	}

	/**
	 * Checks that a change can be saved.
	 *
	 * @param change the row of the change
	 */
	static void assertAllowed(Map<String, Object> change) {
		assertEquals(true, change.get("allowed"), String.valueOf(change.get("reason")));
	}

	/**
	 * Checks that a change cannot be saved, and why.
	 *
	 * @param change the row of the change
	 * @param reason the reason it gives
	 */
	static void assertBlocked(Map<String, Object> change, String reason) {
		assertEquals(false, change.get("allowed"));
		assertEquals(reason, change.get("reason"));
	}
}
