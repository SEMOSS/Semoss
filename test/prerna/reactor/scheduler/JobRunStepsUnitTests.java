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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class JobRunStepsUnitTests {

	@Test
	void aPixelWithNoFailedStepSucceeds() {
		JobRunSteps steps = JobRunSteps.read("""
				{"insightID": "i", "pixelReturn": [
				{"pixelExpression": "1 + 1;", "output": 2, "operationType": ["OPERATION"]},
				{"pixelExpression": "2 + 2;", "output": 4, "operationType": ["OPERATION"]}]}""");
		assertEquals(new JobRunSteps(2, 0, null), steps);
		assertTrue(steps.succeeded());
	}

	@Test
	void aFailedStepFailsTheRunAndGivesTheFirstError() {
		JobRunSteps steps = JobRunSteps.read("""
				{"pixelReturn": [
				{"output": 2, "operationType": ["OPERATION"]},
				{"output": "  No such database  ", "operationType": ["ERROR"]},
				{"output": "Second error", "operationType": ["WARNING", "INVALID_SYNTAX"]},
				{"output": ["a;", "b;"], "operationType": ["UNEXECUTED_PIXELS"]}]}""");
		assertEquals(new JobRunSteps(4, 2, "No such database"), steps);
		assertFalse(steps.succeeded());
	}

	@Test
	void anErrorThatIsNotTextIsGivenAsItsJsonAndCutToTheLimit() {
		assertEquals("{\"reason\":\"denied\"}",
				JobRunSteps.read(
						"{\"pixelReturn\": [{\"output\": {\"reason\": \"denied\"}, \"operationType\": [\"ERROR\"]}]}")
						.errorMessage());
		String longError = "x".repeat(JobRunSteps.MAX_ERROR_MESSAGE_LENGTH + 50);
		assertEquals(JobRunSteps.MAX_ERROR_MESSAGE_LENGTH, JobRunSteps
				.read("{\"pixelReturn\": [{\"output\": \"" + longError + "\", \"operationType\": [\"ERROR\"]}]}")
				.errorMessage().length());
	}

	@Test
	void anErrorOfTheEndpointItselfGivesItsMessageAndNoSteps() {
		assertEquals(new JobRunSteps(null, null, "User session is invalid"),
				JobRunSteps.read("{\"errorMessage\": \"User session is invalid\"}"));
		assertEquals(new JobRunSteps(null, null, "Pixel runner stopped"),
				JobRunSteps.read("{\"errorType\": \"unknown\", \"message\": \"Pixel runner stopped\"}"));
	}

	@Test
	void aResponseThatListsNoStepsHasNoneThatFailed() {
		for (String response : new String[] { null, "  ", "not json", "[1, 2]", "{\"insightID\": \"i\"}" }) {
			JobRunSteps steps = JobRunSteps.read(response);
			assertEquals(new JobRunSteps(null, null, null), steps);
			assertTrue(steps.succeeded());
		}
	}

	@Test
	void aRunWithNoErrorOfItsOwnTakesTheOneItIsGiven() {
		assertEquals("The scheduler endpoint could not be reached",
				JobRunSteps.read(null).withErrorWhenNone("The scheduler endpoint could not be reached").errorMessage());
		assertEquals("No such database",
				new JobRunSteps(1, 1, "No such database").withErrorWhenNone("other").errorMessage());
		assertNull(JobRunSteps.read(null).errorMessage());
	}
}
