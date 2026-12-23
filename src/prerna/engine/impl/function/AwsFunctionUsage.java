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
package prerna.engine.impl.function;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Timestamp;

import org.json.JSONArray;
import org.json.JSONObject;

import prerna.auth.User;
import prerna.usertracking.UserTrackingUtils;

/**
 * What the AWS function engines (Textract and Transcribe) record about each call so its cost can be
 * worked out: the pages Textract processed and the length of the audio Transcribe processed, which
 * is what AWS bills by. Neither CloudWatch nor the job's own record reports them. The rows go to
 * FUNCTION_TRACKING in the user tracking database, and carry no file name and no text.
 */
public final class AwsFunctionUsage {

	public static final String TEXTRACT = "TEXTRACT";
	public static final String TRANSCRIBE = "TRANSCRIBE";

	// no single call is longer than this, so a larger value in a transcript is not read as audio
	private static final BigDecimal MAX_AUDIO_SECONDS = BigDecimal.valueOf(100L * 3600L);

	private AwsFunctionUsage() {
	}

	/**
	 * The milliseconds of audio in a Transcribe result, from the latest end time of its items (a
	 * transcript has no field for the length of the audio itself).
	 *
	 * @param results the {@code results} object of a Transcribe output file
	 * @return the length rounded up to a whole millisecond, or {@code null} when the transcript
	 *         has no timed item (silence or no speech), which is "not known" and never zero
	 */
	public static Long audioMillis(JSONObject results) {
		if (results == null) {
			return null;
		}
		JSONArray items = results.optJSONArray("items");
		if (items == null) {
			return null;
		}
		BigDecimal latest = null;
		for (int i = 0; i < items.length(); i++) {
			JSONObject item = items.optJSONObject(i);
			if (item == null) {
				continue;
			}
			String end = item.optString("end_time", "");
			if (end.isEmpty()) {
				continue;
			}
			try {
				BigDecimal seconds = new BigDecimal(end);
				if (seconds.signum() >= 0 && seconds.compareTo(MAX_AUDIO_SECONDS) <= 0
						&& (latest == null || seconds.compareTo(latest) > 0)) {
					latest = seconds;
				}
			} catch (NumberFormatException e) {
				// a value that is not a number is skipped, not guessed at
			}
		}
		if (latest == null) {
			return null;
		}
		return latest.movePointRight(3).setScale(0, RoundingMode.CEILING).longValueExact();
	}

	/**
	 * Records one Textract call.
	 *
	 * @param pages the pages Textract reported for the document; {@code null} when it did not
	 */
	public static void trackTextract(User user, String engineId, String operation, String region,
			Timestamp start, boolean failed, Integer pages) {
		UserTrackingUtils.trackFunctionExecution(user, engineId, TEXTRACT, operation, region, start,
				new Timestamp(System.currentTimeMillis()), failed, pages == null ? null : pages.longValue(), null);
	}

	/**
	 * Records one Transcribe job.
	 *
	 * @param audioMillis the length of the audio; {@code null} when not known
	 */
	public static void trackTranscribe(User user, String engineId, String region, Timestamp start,
			boolean failed, Long audioMillis) {
		UserTrackingUtils.trackFunctionExecution(user, engineId, TRANSCRIBE, "batch", region, start,
				new Timestamp(System.currentTimeMillis()), failed, null, audioMillis);
	}
}
