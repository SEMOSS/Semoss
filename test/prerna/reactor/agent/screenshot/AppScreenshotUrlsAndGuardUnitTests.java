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
package prerna.reactor.agent.screenshot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;

import org.junit.jupiter.api.Test;

import prerna.reactor.agent.screenshot.AppScreenshotRouteGuard.Verdict;

class AppScreenshotUrlsAndGuardUnitTests {

	private static final String BASE = "http://localhost:8080/Monolith";
	private static final String PORTAL = BASE + "/public_home/proj-1/portals/";

	@Test
	void theRootAndRoutesAreAppendedToThePortalAddress() {
		assertEquals(PORTAL, AppScreenshotUrls.portalUrl(BASE, "proj-1", null));
		assertEquals(PORTAL, AppScreenshotUrls.portalUrl(BASE + "/", "proj-1", "  "));
		assertEquals(PORTAL + "#/orders", AppScreenshotUrls.portalUrl(BASE, "proj-1", "#/orders"));
		assertEquals(PORTAL + "about.html?tab=2", AppScreenshotUrls.portalUrl(BASE, "proj-1", "/about.html?tab=2"));
	}

	@Test
	void aRouteCannotLeaveThePortalOrNameAHost() {
		for (String route : new String[] { "http://evil.example/", "//evil.example", "../secret", "a/../../b",
				"%2e%2e/x", "a%2Fb", "a\\b", "has space", "tab\t", "x".repeat(201) }) {
			assertThrows(IllegalArgumentException.class, () -> AppScreenshotUrls.portalUrl(BASE, "proj-1", route),
					route);
		}
	}

	@Test
	void aHashRouteMayHoldDotsBecauseTheServerNeverSeesIt() {
		assertEquals(PORTAL + "#/files/..%20", AppScreenshotUrls.portalUrl(BASE, "proj-1", "#/files/..%20"));
	}

	@Test
	void theProjectIdMustBeASafeToken() {
		assertThrows(IllegalArgumentException.class, () -> AppScreenshotUrls.portalUrl(BASE, "a/b", null));
		assertThrows(IllegalArgumentException.class, () -> AppScreenshotUrls.portalUrl(BASE, "", null));
		assertThrows(IllegalArgumentException.class, () -> AppScreenshotUrls.portalUrl("", "proj-1", null));
	}

	@Test
	void onlyTheAppsOwnOriginAndLocalSchemesPass() {
		AppScreenshotRouteGuard guard = new AppScreenshotRouteGuard(BASE, List.of(), false);
		assertEquals(Verdict.ALLOW, guard.decide(PORTAL + "assets/app.js"));
		assertEquals(Verdict.ALLOW, guard.decide("http://localhost:8080/Monolith/api/engine/runPixel"));
		assertEquals(Verdict.ALLOW, guard.decide("ws://localhost:8080/Monolith/ws"));
		assertEquals(Verdict.ALLOW, guard.decide("data:image/png;base64,AAAA"));
		assertEquals(Verdict.ALLOW, guard.decide("blob:http://localhost:8080/abc"));
		// another port, host, scheme or protocol is another origin
		assertEquals(Verdict.BLOCK_HOST, guard.decide("http://localhost:9090/x"));
		assertEquals(Verdict.BLOCK_HOST, guard.decide("http://127.0.0.1:8080/x"));
		assertEquals(Verdict.BLOCK_HOST, guard.decide("https://localhost:8080/x"));
		assertEquals(Verdict.BLOCK_HOST, guard.decide("https://cdn.example.com/x.js"));
		assertEquals(Verdict.BLOCK_SCHEME, guard.decide("file:///etc/passwd"));
		assertEquals(Verdict.BLOCK_SCHEME, guard.decide("ftp://example.com/x"));
	}

	@Test
	void anAllowListedHostPassesButNeverAPrivateAddress() {
		AppScreenshotRouteGuard guard = new AppScreenshotRouteGuard(BASE,
				List.of("93.184.216.34", "10.0.0.5", "169.254.169.254", "127.0.0.2", "localhost"), false);
		assertEquals(Verdict.ALLOW, guard.decide("https://93.184.216.34/font.woff2"));
		assertEquals(Verdict.BLOCK_PRIVATE, guard.decide("http://10.0.0.5/admin"));
		assertEquals(Verdict.BLOCK_PRIVATE, guard.decide("http://169.254.169.254/latest/meta-data"));
		assertEquals(Verdict.BLOCK_PRIVATE, guard.decide("http://127.0.0.2/x"));
		assertEquals(Verdict.BLOCK_PRIVATE, guard.decide("http://localhost:1234/x"));
	}

	@Test
	void privateAddressesCanBeAllowedExplicitly() {
		AppScreenshotRouteGuard guard = new AppScreenshotRouteGuard(BASE, List.of("10.0.0.5"), true);
		assertEquals(Verdict.ALLOW, guard.decide("http://10.0.0.5/admin"));
	}
}
