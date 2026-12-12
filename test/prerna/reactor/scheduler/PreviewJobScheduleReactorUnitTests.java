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
package prerna.reactor.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.util.Utility;

/**
 * Previewing a schedule: the next run times of a cron expression in the time
 * zone the call names, or the platform's default, as many as the limit asks for
 * up to fifty.
 */
class PreviewJobScheduleReactorUnitTests {

	private static final String EVERY_DAY_AT_EIGHT = "0 0 8 ? * *";

	@Test
	void theNextRunsComeSoonestFirstInTheTimeZoneNamed() {
		Map<?, ?> preview = preview(EVERY_DAY_AT_EIGHT, "UTC", "3");
		assertEquals(EVERY_DAY_AT_EIGHT, preview.get(ReactorKeysEnum.CRON_EXPRESSION.getKey()));
		assertEquals("UTC", preview.get(ReactorKeysEnum.CRON_TZ.getKey()));
		List<?> nextRuns = nextRuns(preview);
		assertEquals(3, nextRuns.size());
		Instant previous = Instant.now();
		for (Object run : nextRuns) {
			assertTrue(run.toString().endsWith("T08:00:00Z"), run.toString());
			Instant at = Instant.parse(run.toString());
			assertTrue(at.isAfter(previous), run.toString());
			previous = at;
		}
	}

	@Test
	void theLimitIsFiveWhenLeftOutAndFiftyAtMost() {
		assertEquals(5, nextRuns(preview(EVERY_DAY_AT_EIGHT, "UTC", null)).size());
		assertEquals(50, nextRuns(preview(EVERY_DAY_AT_EIGHT, "UTC", "100")).size());
		assertEquals(0, nextRuns(preview(EVERY_DAY_AT_EIGHT, "UTC", "0")).size());
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> preview(EVERY_DAY_AT_EIGHT, "UTC", "-1"));
		assertEquals("The limit cannot be negative", refused.getMessage());
	}

	@Test
	void aScheduleWithNoTimeZoneIsReadInThePlatformsDefault() {
		try (MockedStatic<Utility> utility = mockStatic(Utility.class)) {
			utility.when(Utility::getApplicationTimeZoneId).thenReturn("Asia/Tokyo");
			Map<?, ?> preview = preview(EVERY_DAY_AT_EIGHT, null, "1");
			assertEquals("Asia/Tokyo", preview.get(ReactorKeysEnum.CRON_TZ.getKey()));
			// eight in the morning in Tokyo is eleven at night UTC
			assertTrue(nextRuns(preview).get(0).toString().endsWith("T23:00:00Z"));
		}
	}

	@Test
	void aScheduleThatCannotBeReadIsRefused() {
		IllegalArgumentException unknownZone = assertThrows(IllegalArgumentException.class,
				() -> preview(EVERY_DAY_AT_EIGHT, "Not/AZone", null));
		assertEquals("Unknown time zone 'Not/AZone'", unknownZone.getMessage());

		IllegalArgumentException invalidCron = assertThrows(IllegalArgumentException.class,
				() -> preview("not a cron", "UTC", null));
		assertTrue(invalidCron.getMessage().startsWith("Must provide a valid cron expression"),
				invalidCron.getMessage());

		IllegalArgumentException missingCron = assertThrows(IllegalArgumentException.class,
				() -> preview(null, "UTC", null));
		assertEquals("Must provide a cron expression", missingCron.getMessage());
	}

	@Test
	void aScheduleWithNoRunsLeftGivesNone() {
		assertEquals(List.of(), nextRuns(preview("0 0 8 1 1 ? 2000", "UTC", null)));
	}

	/**
	 * Previews a cron expression, with a time zone and a limit or without them, and
	 * gives what the reactor returns.
	 */
	private static Map<?, ?> preview(String cronExpression, String cronTz, String limit) {
		NounStore store = new NounStore("all");
		if (cronExpression != null) {
			store.makeGenRowStruct(ReactorKeysEnum.CRON_EXPRESSION.getKey()).addLiteral(cronExpression);
		}
		if (cronTz != null) {
			store.makeGenRowStruct(ReactorKeysEnum.CRON_TZ.getKey()).addLiteral(cronTz);
		}
		if (limit != null) {
			store.makeGenRowStruct(ReactorKeysEnum.LIMIT.getKey()).addLiteral(limit);
		}
		PreviewJobScheduleReactor reactor = new PreviewJobScheduleReactor();
		reactor.setNounStore(store);
		return (Map<?, ?>) reactor.execute().getValue();
	}

	private static List<?> nextRuns(Map<?, ?> preview) {
		return (List<?>) preview.get("nextRuns");
	}
}
