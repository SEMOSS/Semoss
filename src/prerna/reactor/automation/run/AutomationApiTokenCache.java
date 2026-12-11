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
package prerna.reactor.automation.run;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Keeps the tokens an API Request node's token engine returns, in memory only,
 * until they are about to expire.
 *
 * <p>
 * Callers that need the same token at the same moment share one login: each key
 * has its own lock, so a slow login for one API never holds up another.
 */
final class AutomationApiTokenCache {

	/** A token and whether this lookup had to log in to get it. */
	record Lookup(String token, boolean fresh) {
	}

	private static final class Entry {
		private String token;
		private long expiresAtMillis;
	}

	static final AutomationApiTokenCache INSTANCE = new AutomationApiTokenCache(System::currentTimeMillis);

	private final Map<String, Entry> entries = new ConcurrentHashMap<>();
	private final LongSupplier clock;

	AutomationApiTokenCache(LongSupplier clock) {
		this.clock = clock;
	}

	/**
	 * Returns the cached token, or logs in with {@code login} and caches the result
	 * for {@code ttlMillis} when there is none or it has expired.
	 */
	Lookup get(String key, long ttlMillis, Supplier<String> login) {
		Entry entry = this.entries.computeIfAbsent(key, k -> new Entry());
		synchronized (entry) {
			if (entry.token != null && this.clock.getAsLong() < entry.expiresAtMillis) {
				return new Lookup(entry.token, false);
			}
			String token = login.get();
			entry.token = token;
			entry.expiresAtMillis = this.clock.getAsLong() + ttlMillis;
			return new Lookup(token, true);
		}
	}

	/** Forgets a token the API rejected, unless another caller has already replaced it. */
	void invalidate(String key, String rejectedToken) {
		Entry entry = this.entries.get(key);
		if (entry != null) {
			synchronized (entry) {
				if (rejectedToken.equals(entry.token)) {
					entry.token = null;
				}
			}
		}
	}

	/**
	 * A key that separates tokens by login engine, token location and login
	 * values, without keeping those values (which may hold a password) in the key.
	 */
	static String key(String tokenEngineId, String tokenPath, Map<String, Object> tokenArguments) {
		try {
			MessageDigest digest = MessageDigest.getInstance("SHA-256");
			String text = tokenEngineId + "\n" + tokenPath + "\n" + new java.util.TreeMap<>(tokenArguments);
			return tokenEngineId + ":" + HexFormat.of().formatHex(digest.digest(text.getBytes(StandardCharsets.UTF_8)));
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException(e);
		}
	}
}
