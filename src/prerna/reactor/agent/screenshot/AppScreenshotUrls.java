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

import java.util.regex.Pattern;

/**
 * Builds the one address {@code ScreenshotApp} may open: the published portal
 * of the run's own project. The model supplies only a route inside the portal,
 * never a scheme or host.
 */
public final class AppScreenshotUrls {

	/** Longest route accepted. */
	static final int MAX_ROUTE_LENGTH = 200;

	private static final Pattern PROJECT_ID = Pattern.compile("[A-Za-z0-9_-]{1,100}");

	private AppScreenshotUrls() {
	}

	/**
	 * The portal address for a project and an optional route.
	 *
	 * @param baseUrl   server address up to the context path, such as
	 *                  {@code http://localhost:8080/Monolith}
	 * @param projectId the project's id
	 * @param route     blank, a hash route such as {@code #/orders}, a query such
	 *                  as {@code ?tab=1}, or a path inside the portal
	 * @return the address to open
	 * @throws IllegalArgumentException when the route could reach anything but the
	 *                                  project's portal
	 */
	public static String portalUrl(String baseUrl, String projectId, String route) {
		if (baseUrl == null || baseUrl.isBlank()) {
			throw new IllegalArgumentException("The server address is not known");
		}
		if (projectId == null || !PROJECT_ID.matcher(projectId).matches()) {
			throw new IllegalArgumentException("The project id is not valid");
		}
		String base = baseUrl.trim();
		while (base.endsWith("/")) {
			base = base.substring(0, base.length() - 1);
		}
		return base + "/public_home/" + projectId + "/portals/" + cleanRoute(route);
	}

	/** The route as it is appended to the portal address; blank gives the portal's root. */
	static String cleanRoute(String route) {
		if (route == null || route.isBlank()) {
			return "";
		}
		// Control characters are checked before trimming, so a trailing tab is not trimmed away
		for (int i = 0; i < route.length(); i++) {
			char c = route.charAt(i);
			if (c < 0x20 || c == 0x7f) {
				throw new IllegalArgumentException("route has a character that is not allowed");
			}
		}
		String value = route.trim();
		if (value.length() > MAX_ROUTE_LENGTH) {
			throw new IllegalArgumentException("route is longer than " + MAX_ROUTE_LENGTH + " characters");
		}
		for (int i = 0; i < value.length(); i++) {
			char c = value.charAt(i);
			if (c == '\\' || c == ' ') {
				throw new IllegalArgumentException("route has a character that is not allowed");
			}
		}
		if (value.contains("://") || value.startsWith("//")) {
			throw new IllegalArgumentException("route must not name a host; give a path or a #hash route");
		}
		// An encoded dot or slash could undo the checks below once the server decodes it
		String lower = value.toLowerCase(java.util.Locale.ROOT);
		if (lower.contains("%2e") || lower.contains("%2f") || lower.contains("%5c")) {
			throw new IllegalArgumentException("route must not contain encoded path characters");
		}
		// ".." is refused in the path part; a hash route is client side and may hold anything else
		int hash = value.indexOf('#');
		String serverPart = hash < 0 ? value : value.substring(0, hash);
		for (String segment : serverPart.split("[/?]")) {
			if ("..".equals(segment) || ".".equals(segment)) {
				throw new IllegalArgumentException("route must not contain . or .. segments");
			}
		}
		return value.startsWith("/") ? value.substring(1) : value;
	}
}
