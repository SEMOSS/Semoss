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

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

/**
 * The recipients of the email the agent last put in the owner's editor, by room. The agent sends it
 * with only openEmailId, so the server learns who it goes to from the ComposeEmail calls that built
 * it. Edits the owner makes in the editor are not seen here.
 */
public final class ComposedEmail {

	private static final String COMPOSE_EMAIL = "ComposeEmail";
	private static final List<String> KEYS = List.of("to", "cc", "bcc", "replyTo");

	private static final Cache<String, Map<String, Object>> BY_ROOM = Caffeine.newBuilder()
			.expireAfterAccess(Duration.ofHours(2)).maximumSize(5_000).build();

	private ComposedEmail() {
	}

	/** Notes a ComposeEmail call; a call that opens a new email starts over, an edit changes only what it passes. */
	public static void record(String roomId, String toolName, Map<String, Object> params) {
		if (roomId == null || !COMPOSE_EMAIL.equals(toolName) || params == null) {
			return;
		}
		boolean edit = params.get("openEmailId") != null && !String.valueOf(params.get("openEmailId")).isBlank();
		Map<String, Object> email = new LinkedHashMap<>();
		Map<String, Object> before = BY_ROOM.getIfPresent(roomId);
		if (edit && before != null) {
			email.putAll(before);
		}
		for (String key : KEYS) {
			if (params.get(key) != null) {
				email.put(key, String.valueOf(params.get(key)));
			}
		}
		if (params.get("forward") != null) {
			email.remove("replyTo");
		}
		BY_ROOM.put(roomId, email);
	}

	/** to, cc, bcc and replyTo of the room's current email, or null when none is known here. */
	public static Map<String, Object> recipients(String roomId) {
		Map<String, Object> email = roomId == null ? null : BY_ROOM.getIfPresent(roomId);
		return email == null ? null : new LinkedHashMap<>(email);
	}
}
