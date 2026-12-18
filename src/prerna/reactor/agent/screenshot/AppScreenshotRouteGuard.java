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

import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Decides which requests the page may make while it is captured.
 *
 * <p>
 * The app's own origin is allowed. {@code data:}, {@code blob:} and
 * {@code about:} are allowed. Any other host is refused unless it is on the
 * allow-list, and even an allow-listed host is refused when it is a loopback,
 * private, link-local or metadata address, so app code cannot use the browser to
 * reach the server's network.
 */
public final class AppScreenshotRouteGuard {

	/** What to do with one request. */
	public enum Verdict {
		ALLOW, BLOCK_HOST, BLOCK_PRIVATE, BLOCK_SCHEME
	}

	private static final Set<String> LOCAL_SCHEMES = Set.of("data", "blob", "about");
	private static final Set<String> NETWORK_SCHEMES = Set.of("http", "https", "ws", "wss");

	private final String ownScheme;
	private final String ownHost;
	private final int ownPort;
	private final List<String> allowedHosts;
	private final boolean allowPrivate;

	/**
	 * @param baseUrl      the app's server address; its origin is always allowed
	 * @param allowedHosts extra host names the page may request
	 * @param allowPrivate whether allow-listed hosts may be private addresses
	 */
	public AppScreenshotRouteGuard(String baseUrl, List<String> allowedHosts, boolean allowPrivate) {
		URI base = URI.create(baseUrl.trim());
		this.ownScheme = lower(base.getScheme());
		this.ownHost = lower(base.getHost());
		this.ownPort = effectivePort(this.ownScheme, base.getPort());
		this.allowedHosts = allowedHosts == null ? List.of() : allowedHosts;
		this.allowPrivate = allowPrivate;
	}

	/** The verdict for a request address. */
	public Verdict decide(String url) {
		URI uri;
		try {
			uri = URI.create(url);
		} catch (IllegalArgumentException e) {
			return Verdict.BLOCK_SCHEME;
		}
		String scheme = lower(uri.getScheme());
		if (LOCAL_SCHEMES.contains(scheme)) {
			return Verdict.ALLOW;
		}
		if (!NETWORK_SCHEMES.contains(scheme)) {
			return Verdict.BLOCK_SCHEME;
		}
		String host = lower(uri.getHost());
		if (host.isEmpty()) {
			return Verdict.BLOCK_HOST;
		}
		// ws/wss share the http origin of the app
		String httpScheme = scheme.startsWith("ws") ? scheme.replace("ws", "http") : scheme;
		if (host.equals(ownHost) && httpScheme.equals(ownScheme)
				&& effectivePort(httpScheme, uri.getPort()) == ownPort) {
			return Verdict.ALLOW;
		}
		if (!allowedHosts.contains(host)) {
			return Verdict.BLOCK_HOST;
		}
		if (!allowPrivate && isPrivate(host)) {
			return Verdict.BLOCK_PRIVATE;
		}
		return Verdict.ALLOW;
	}

	/** Whether the host is, or resolves to, an address on a private or reserved network. */
	static boolean isPrivate(String host) {
		String bare = host.startsWith("[") && host.endsWith("]") ? host.substring(1, host.length() - 1) : host;
		if ("localhost".equals(bare) || bare.endsWith(".localhost") || bare.endsWith(".internal")
				|| bare.endsWith(".local")) {
			return true;
		}
		try {
			for (InetAddress address : InetAddress.getAllByName(bare)) {
				if (address.isLoopbackAddress() || address.isAnyLocalAddress() || address.isSiteLocalAddress()
						|| address.isLinkLocalAddress() || address.isMulticastAddress() || isUniqueLocalV6(address)
						|| isCarrierGradeNat(address)) {
					return true;
				}
			}
			return false;
		} catch (UnknownHostException e) {
			// A host that does not resolve cannot be vouched for
			return true;
		}
	}

	private static boolean isUniqueLocalV6(InetAddress address) {
		byte[] bytes = address.getAddress();
		return bytes.length == 16 && (bytes[0] & 0xfe) == 0xfc;
	}

	private static boolean isCarrierGradeNat(InetAddress address) {
		byte[] bytes = address.getAddress();
		return bytes.length == 4 && (bytes[0] & 0xff) == 100 && (bytes[1] & 0xc0) == 0x40;
	}

	private static int effectivePort(String scheme, int port) {
		if (port >= 0) {
			return port;
		}
		return "https".equals(scheme) ? 443 : 80;
	}

	private static String lower(String value) {
		return value == null ? "" : value.toLowerCase(Locale.ROOT);
	}
}
