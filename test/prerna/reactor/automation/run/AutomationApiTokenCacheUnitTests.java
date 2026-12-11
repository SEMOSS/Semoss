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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class AutomationApiTokenCacheUnitTests {

	private static final long TTL = 1_000L;

	private AtomicLong now;
	private AtomicInteger logins;
	private AutomationApiTokenCache cache;

	@BeforeEach
	public void setUp() {
		this.now = new AtomicLong(10_000L);
		this.logins = new AtomicInteger();
		this.cache = new AutomationApiTokenCache(this.now::get);
	}

	private AutomationApiTokenCache.Lookup get(String key) {
		return this.cache.get(key, TTL, () -> "token-" + this.logins.incrementAndGet());
	}

	@Test
	public void firstLookupLogsInAndSecondReusesTheToken() {
		AutomationApiTokenCache.Lookup first = get("k");
		AutomationApiTokenCache.Lookup second = get("k");

		assertEquals("token-1", first.token());
		assertTrue(first.fresh());
		assertEquals("token-1", second.token());
		assertFalse(second.fresh());
		assertEquals(1, this.logins.get());
	}

	@Test
	public void tokenIsReusedUntilItsTtlPasses() {
		get("k");

		this.now.addAndGet(TTL - 1);
		assertFalse(get("k").fresh());

		this.now.addAndGet(1);
		AutomationApiTokenCache.Lookup expired = get("k");
		assertTrue(expired.fresh());
		assertEquals("token-2", expired.token());
	}

	@Test
	public void eachKeyHasItsOwnToken() {
		assertEquals("token-1", get("a").token());
		assertEquals("token-2", get("b").token());
		assertEquals("token-1", get("a").token());
		assertEquals(2, this.logins.get());
	}

	@Test
	public void invalidatingTheRejectedTokenForcesANewLogin() {
		String rejected = get("k").token();

		this.cache.invalidate("k", rejected);

		AutomationApiTokenCache.Lookup next = get("k");
		assertTrue(next.fresh());
		assertEquals("token-2", next.token());
	}

	@Test
	public void invalidatingAReplacedTokenKeepsTheNewOne() {
		String stale = get("k").token();
		this.now.addAndGet(TTL);
		String replacement = get("k").token();

		this.cache.invalidate("k", stale);

		AutomationApiTokenCache.Lookup next = get("k");
		assertFalse(next.fresh());
		assertEquals(replacement, next.token());
	}

	@Test
	public void invalidatingAnUnknownKeyDoesNothing() {
		this.cache.invalidate("missing", "token");
		assertEquals("token-1", get("missing").token());
	}

	@Test
	public void failedLoginIsNotCached() {
		assertThrows(IllegalStateException.class, () -> this.cache.get("k", TTL, () -> {
			throw new IllegalStateException("login failed");
		}));

		AutomationApiTokenCache.Lookup next = get("k");
		assertTrue(next.fresh());
		assertEquals("token-1", next.token());
	}

	@Test
	public void concurrentCallersShareOneLogin() throws Exception {
		int callers = 8;
		ExecutorService pool = Executors.newFixedThreadPool(callers);
		CountDownLatch start = new CountDownLatch(1);
		try {
			java.util.List<Future<AutomationApiTokenCache.Lookup>> results = new java.util.ArrayList<>();
			for (int i = 0; i < callers; i++) {
				results.add(pool.submit(() -> {
					start.await();
					return this.cache.get("k", TTL, () -> {
						try {
							Thread.sleep(50);
						} catch (InterruptedException e) {
							Thread.currentThread().interrupt();
						}
						return "token-" + this.logins.incrementAndGet();
					});
				}));
			}
			start.countDown();

			int fresh = 0;
			for (Future<AutomationApiTokenCache.Lookup> result : results) {
				AutomationApiTokenCache.Lookup lookup = result.get(10, TimeUnit.SECONDS);
				assertEquals("token-1", lookup.token());
				if (lookup.fresh()) {
					fresh++;
				}
			}
			assertEquals(1, fresh);
			assertEquals(1, this.logins.get());
		} finally {
			pool.shutdownNow();
		}
	}

	@Test
	public void keySeparatesEnginePathAndArguments() {
		Map<String, Object> args = Map.of("user", "jdoe");

		String base = AutomationApiTokenCache.key("engine", "$.token", args);

		assertEquals(base, AutomationApiTokenCache.key("engine", "$.token", args));
		assertNotEquals(base, AutomationApiTokenCache.key("other", "$.token", args));
		assertNotEquals(base, AutomationApiTokenCache.key("engine", "$.access", args));
		assertNotEquals(base, AutomationApiTokenCache.key("engine", "$.token", Map.of("user", "asmith")));
	}

	@Test
	public void keyIgnoresArgumentOrderAndHidesTheirValues() {
		Map<String, Object> first = new LinkedHashMap<>();
		first.put("user", "jdoe");
		first.put("password", "s3cret-value");
		Map<String, Object> second = new LinkedHashMap<>();
		second.put("password", "s3cret-value");
		second.put("user", "jdoe");

		String key = AutomationApiTokenCache.key("engine", "$.token", first);

		assertEquals(key, AutomationApiTokenCache.key("engine", "$.token", second));
		assertTrue(key.startsWith("engine:"));
		assertFalse(key.contains("s3cret-value"));
		assertFalse(key.contains("jdoe"));
	}
}
