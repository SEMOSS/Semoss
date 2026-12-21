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

import java.util.Set;

import org.apache.commons.lang3.StringUtils;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;

import prerna.sablecc2.om.PixelOperationType;
import prerna.util.ValueUtils;

/**
 * What the pixel of a scheduled run did, read from the scheduler endpoint's
 * response: the steps it ran, the steps that failed, and why the run failed.
 * The endpoint answers with success once the pixel has run, whatever its steps
 * returned, so the steps are what tell a run that worked from one that did not.
 *
 * @param stepCount       the steps the pixel ran, or null when the response
 *                        lists no steps
 * @param failedStepCount the steps that ended in an error, or null when the
 *                        response lists no steps
 * @param errorMessage    the error of the first failed step, or the endpoint's
 *                        own error, cut to {@link #MAX_ERROR_MESSAGE_LENGTH}
 *                        characters; null when there is none
 */
public record JobRunSteps(Integer stepCount, Integer failedStepCount, String errorMessage) {

	/** The most characters of an error that are kept. */
	public static final int MAX_ERROR_MESSAGE_LENGTH = 500;

	private static final String PIXEL_RETURN = "pixelReturn";
	private static final String OPERATION_TYPE = "operationType";
	private static final String OUTPUT = "output";
	private static final String[] ENDPOINT_ERROR_KEYS = { "errorMessage", "message" };
	private static final Set<String> FAILED_OPERATION_TYPES = Set.of(PixelOperationType.ERROR.name(),
			PixelOperationType.INVALID_SYNTAX.name(), PixelOperationType.LOGGIN_REQUIRED_ERROR.name());
	private static final JobRunSteps UNKNOWN = new JobRunSteps(null, null, null);

	/**
	 * Reads what a run's pixel did from the scheduler endpoint's response.
	 *
	 * <pre>
	 * {"insightID": "...", "pixelReturn": [
	 *   {"pixelExpression": "1 + 1;", "output": 2, "operationType": ["OPERATION"]},
	 *   {"pixelExpression": "Database(\"x\");", "output": "No such database", "operationType": ["ERROR"]}]}
	 * </pre>
	 *
	 * A response that is an error of the endpoint itself, such as
	 * {@code {"errorMessage": "User session is invalid"}}, gives that error and no
	 * step counts.
	 *
	 * @param schedulerOutput the endpoint's response, or null when it gave none
	 * @return the steps and the error; all null when the response is not JSON
	 */
	public static JobRunSteps read(String schedulerOutput) {
		JsonObject response = parseObject(schedulerOutput);
		if (response == null) {
			return UNKNOWN;
		}
		JsonElement steps = response.get(PIXEL_RETURN);
		if (steps == null || !steps.isJsonArray()) {
			for (String key : ENDPOINT_ERROR_KEYS) {
				String error = text(response.get(key));
				if (error != null) {
					return new JobRunSteps(null, null, error);
				}
			}
			return UNKNOWN;
		}
		int failed = 0;
		String error = null;
		for (JsonElement step : steps.getAsJsonArray()) {
			if (!failed(step)) {
				continue;
			}
			failed++;
			if (error == null) {
				error = text(step.getAsJsonObject().get(OUTPUT));
			}
		}
		return new JobRunSteps(steps.getAsJsonArray().size(), failed, error);
	}

	/**
	 * Says whether the run's pixel ran with no failed step. A response that lists
	 * no steps has none that failed.
	 *
	 * @return false when a step failed
	 */
	public boolean succeeded() {
		return failedStepCount == null || failedStepCount == 0;
	}

	/**
	 * Gives these steps with an error for a run that has none.
	 *
	 * @param fallback the error to give a run with no error of its own
	 * @return these steps, with the fallback as the error when there is none
	 */
	public JobRunSteps withErrorWhenNone(String fallback) {
		return errorMessage != null ? this : new JobRunSteps(stepCount, failedStepCount, fallback);
	}

	private static JsonObject parseObject(String json) {
		if (ValueUtils.isBlank(json)) {
			return null;
		}
		try {
			JsonElement parsed = JsonParser.parseString(json);
			return parsed.isJsonObject() ? parsed.getAsJsonObject() : null;
		} catch (JsonParseException e) {
			return null;
		}
	}

	private static boolean failed(JsonElement step) {
		if (!step.isJsonObject()) {
			return false;
		}
		JsonElement types = step.getAsJsonObject().get(OPERATION_TYPE);
		if (types == null || !types.isJsonArray()) {
			return false;
		}
		for (JsonElement type : types.getAsJsonArray()) {
			if (type.isJsonPrimitive() && FAILED_OPERATION_TYPES.contains(type.getAsString())) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Gives a JSON value as text: a string as it is, anything else as its JSON.
	 */
	private static String text(JsonElement value) {
		if (value == null || value.isJsonNull()) {
			return null;
		}
		String text = value.isJsonPrimitive() ? value.getAsString() : value.toString();
		return StringUtils.truncate(ValueUtils.trimToNull(text), MAX_ERROR_MESSAGE_LENGTH);
	}
}
