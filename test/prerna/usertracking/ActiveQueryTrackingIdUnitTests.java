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
package prerna.usertracking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ActiveQueryTrackingIdUnitTests {

	@AfterEach
	void clean() {
		ActiveQueryTrackingId.clear();
	}

	@Test
	void anIdIsTakenOnceAndThenGone() {
		ActiveQueryTrackingId.begin("id-1");
		assertEquals("id-1", ActiveQueryTrackingId.take());
		assertNull(ActiveQueryTrackingId.take());
	}

	@Test
	void clearingForgetsTheId() {
		ActiveQueryTrackingId.begin("id-1");
		ActiveQueryTrackingId.clear();
		assertNull(ActiveQueryTrackingId.take());
	}

	@Test
	void anIdThatWasNeverUsedGoesStale() {
		long start = 1_000_000L;
		ActiveQueryTrackingId.begin("id-1", start);
		assertNull(ActiveQueryTrackingId.take(start + ActiveQueryTrackingId.MAX_AGE_MILLIS + 1));
		ActiveQueryTrackingId.begin("id-2", start);
		assertEquals("id-2", ActiveQueryTrackingId.take(start + ActiveQueryTrackingId.MAX_AGE_MILLIS));
	}

	@Test
	void anotherThreadNeverSeesTheId() throws Exception {
		ActiveQueryTrackingId.begin("id-1");
		String[] seen = new String[1];
		Thread other = new Thread(() -> seen[0] = ActiveQueryTrackingId.take());
		other.start();
		other.join();
		assertNull(seen[0]);
		assertEquals("id-1", ActiveQueryTrackingId.take());
	}

}
