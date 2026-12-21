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
package prerna.collaboration;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.util.Constants;
import prerna.util.Utility;

/** Deployment limits for shareable personas. Each limit can be disabled independently. */
public final class PersonaLimits {

	private static final Logger classLogger = LogManager.getLogger(PersonaLimits.class);
	public static final int UNLIMITED = -1;

	private PersonaLimits() {
	}

	/** Active personas per creator, or -1 for unlimited. */
	public static int maxActive() {
		return limit(Constants.COLLAB_PERSONA_MAX_ACTIVE, 5);
	}

	/** Combined file size per persona in bytes, or -1 for unlimited. */
	static long maxStorageBytes() {
		int mb = limit(Constants.COLLAB_PERSONA_MAX_STORAGE_MB, 100);
		return mb == UNLIMITED ? UNLIMITED : mb * FileUtils.ONE_MB;
	}

	private static int limit(String key, int fallback) {
		String raw = Utility.getDIHelperProperty(key);
		if (raw == null || raw.isBlank()) {
			raw = System.getenv(key);
		}
		if (raw == null || raw.isBlank()) {
			return fallback;
		}
		try {
			int value = Integer.parseInt(raw.trim());
			if (value == UNLIMITED || value > 0) {
				return value;
			}
		} catch (NumberFormatException ignored) {
			// Invalid settings must never disable a limit.
		}
		classLogger.warn("{} must be a positive integer or -1. Using {}.", key, fallback);
		return fallback;
	}
}
