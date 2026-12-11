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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.Map;

import org.junit.jupiter.api.Test;

public class AutomationApiRequestExecutorUnitTests {

	@Test
	public void interpolatesEmbeddedReferences() {
		Map<String, Object> scope = Map.of("token", "abc", "item", Map.of("id", 7));
		assertEquals("Bearer abc", AutomationApiRequestExecutor.interpolate("Bearer ${token}", scope, "header"));
		assertEquals("/items/7", AutomationApiRequestExecutor.interpolate("/items/${item.id}", scope, "path"));
	}

	@Test
	public void unresolvedReferenceIsAnError() {
		assertThrows(IllegalArgumentException.class,
				() -> AutomationApiRequestExecutor.interpolate("/items/${missing}", Map.of(), "path"));
	}

	@Test
	public void listReferenceCannotBeEmbeddedInText() {
		assertThrows(IllegalArgumentException.class, () -> AutomationApiRequestExecutor
				.interpolate("/items/${ids}", Map.of("ids", Arrays.asList(1, 2)), "path"));
	}

	@Test
	public void exactReferenceKeepsItsType() {
		assertEquals(Map.of("a", 1),
				AutomationApiRequestExecutor.resolve("${payload}", Map.of("payload", Map.of("a", 1)), "body"));
		assertEquals(7, AutomationApiRequestExecutor.resolve("${item.id}", Map.of("item", Map.of("id", 7)), "id"));
	}

	@Test
	public void argumentsResolveEachValue() {
		Map<String, Object> scope = Map.of("repo", Map.of("owner", "SEMOSS", "count", 3));
		Map<String, Object> arguments = AutomationApiRequestExecutor.resolveArguments(
				Map.of("owner", "${repo.owner}", "n", "${repo.count}", "note", "by ${repo.owner}"), scope, "param");
		assertEquals("SEMOSS", arguments.get("owner"));
		assertEquals(3, arguments.get("n"));
		assertEquals("by SEMOSS", arguments.get("note"));
	}

	@Test
	public void onlyATrueFlagSkipsTheCall() {
		assertTrue(AutomationApiRequestExecutor.isSkipped(Map.of("skipRequest", true)));
		assertFalse(AutomationApiRequestExecutor.isSkipped(Map.of("skipRequest", false)));
		assertFalse(AutomationApiRequestExecutor.isSkipped(Map.of()));
	}

	@Test
	public void aSkippedNodeReturnsAnEmptyMarkedResponse() {
		Map<String, Object> config = Map.of("engineId", "e1", "arguments", Map.of(), "skipRequest", true);
		Map<String, Object> response = AutomationApiRequestExecutor.skippedResponse(config, "call");
		assertEquals(200, response.get("status"));
		assertEquals(Map.of(), response.get("headers"));
		assertEquals("", response.get("body"));
		assertEquals(false, response.get("truncated"));
		assertEquals(true, response.get("skipped"));
	}

	@Test
	public void aSkippedNodeIsStillValidated() {
		assertThrows(IllegalArgumentException.class, () -> AutomationApiRequestExecutor
				.skippedResponse(Map.of("arguments", Map.of(), "skipRequest", true), "call"));
	}

	@Test
	public void noArgumentsMeansNoValues() {
		assertEquals(Map.of(), AutomationApiRequestExecutor.resolveArguments(null, Map.of(), "param"));
	}

	// ---- token login ---------------------------------------------------------

	private static Map<String, Object> status(int code) {
		return Map.of("status", code, "body", "");
	}

	@Test
	public void aCachedTokenIsReusedUntilItExpires() {
		long[] now = { 0 };
		AutomationApiTokenCache cache = new AutomationApiTokenCache(() -> now[0]);
		int[] logins = { 0 };
		java.util.function.Supplier<String> login = () -> "t" + (++logins[0]);
		java.util.List<String> sent = new java.util.ArrayList<>();
		java.util.function.Function<Map<String, String>, Map<String, Object>> send = headers -> {
			sent.add(headers.get("x-access-token"));
			return status(200);
		};

		AutomationApiRequestExecutor.callWithToken(send, login, cache, "k", 1000, "x-access-token", "");
		AutomationApiRequestExecutor.callWithToken(send, login, cache, "k", 1000, "x-access-token", "");
		now[0] = 1000;
		AutomationApiRequestExecutor.callWithToken(send, login, cache, "k", 1000, "x-access-token", "");

		assertEquals(java.util.List.of("t1", "t1", "t2"), sent);
	}

	@Test
	public void aRejectedCachedTokenIsReplacedAndTheCallRetriedOnce() {
		AutomationApiTokenCache cache = new AutomationApiTokenCache(() -> 0L);
		int[] logins = { 0 };
		java.util.function.Supplier<String> login = () -> "t" + (++logins[0]);
		cache.get("k", 1000, login);
		java.util.List<String> sent = new java.util.ArrayList<>();
		Map<String, Object> response = AutomationApiRequestExecutor.callWithToken(headers -> {
			sent.add(headers.get("Authorization"));
			return status(sent.size() == 1 ? 403 : 200);
		}, login, cache, "k", 1000, "Authorization", "Bearer ");

		assertEquals(200, response.get("status"));
		assertEquals(java.util.List.of("Bearer t1", "Bearer t2"), sent);
	}

	@Test
	public void aFreshTokenThatIsRejectedIsNotRetried() {
		AutomationApiTokenCache cache = new AutomationApiTokenCache(() -> 0L);
		int[] calls = { 0 };
		Map<String, Object> response = AutomationApiRequestExecutor.callWithToken(headers -> {
			calls[0]++;
			return status(401);
		}, () -> "t", cache, "k", 1000, "x-access-token", "");

		assertEquals(401, response.get("status"));
		assertEquals(1, calls[0]);
	}

	@Test
	public void aRetryThatIsRejectedAgainIsReturned() {
		AutomationApiTokenCache cache = new AutomationApiTokenCache(() -> 0L);
		int[] logins = { 0 };
		java.util.function.Supplier<String> login = () -> "t" + (++logins[0]);
		cache.get("k", 1000, login);
		int[] calls = { 0 };
		Map<String, Object> response = AutomationApiRequestExecutor.callWithToken(headers -> {
			calls[0]++;
			return status(401);
		}, login, cache, "k", 1000, "x-access-token", "");

		assertEquals(401, response.get("status"));
		assertEquals(2, calls[0]);
	}

	@Test
	public void tokensAreKeptApartByLoginValues() {
		assertFalse(AutomationApiTokenCache.key("e", "token", Map.of("user", "a"))
				.equals(AutomationApiTokenCache.key("e", "token", Map.of("user", "b"))));
		assertFalse(AutomationApiTokenCache.key("e", "token", Map.of("password", "hunter2")).contains("hunter2"));
	}

	@Test
	public void readsATokenFromAJsonBodyOrAJsonString() {
		assertEquals("abc", AutomationApiRequestExecutor.readToken(
				Map.of("status", 200, "body", Map.of("data", Map.of("token", "abc"))), "data.token", "login"));
		assertEquals("abc", AutomationApiRequestExecutor
				.readToken(Map.of("status", 200, "body", "{\"token\":\"abc\"}"), "token", "login"));
	}

	@Test
	public void aFailedLoginOrMissingTokenIsAnErrorThatHidesTheResponse() {
		assertThrows(IllegalStateException.class, () -> AutomationApiRequestExecutor
				.readToken(Map.of("status", 401, "body", Map.of("token", "secret")), "token", "login"));
		IllegalStateException missing = assertThrows(IllegalStateException.class, () -> AutomationApiRequestExecutor
				.readToken(Map.of("status", 200, "body", Map.of("other", "secret")), "token", "login"));
		assertFalse(missing.getMessage().contains("secret"));
		assertThrows(IllegalStateException.class, () -> AutomationApiRequestExecutor
				.readToken(Map.of("status", 200, "body", "not json"), "token", "login"));
	}
}
