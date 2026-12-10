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
package prerna.engine.impl.function.http;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;

import prerna.engine.impl.function.http.HttpRequestTemplate.RenderedRequest;
import prerna.security.UrlAccessRules;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Sends one rendered HTTP call safely and describes the response.
 *
 * <p>
 * Every HTTP status code is returned as an ordinary response; only a call that
 * never receives one (blocked destination, timeout, unreachable host) throws.
 * Redirects are never followed, internal addresses are never called, and the
 * response body is capped. Messages are short and never contain a secret,
 * because an agent sees only an exception's message.
 */
public final class HttpCallRunner {

	/** Response cap when an automation node makes the call. */
	public static final int NODE_MAX_RESPONSE_BYTES = 1_048_576;
	/** Response cap when an agent or function node makes the call. */
	public static final int AGENT_MAX_RESPONSE_BYTES = 102_400;

	private static final Set<String> HIDDEN_RESPONSE_HEADERS = Set.of("set-cookie", "set-cookie2", "authorization",
			"proxy-authorization");
	private static final Logger classLogger = LogManager.getLogger(HttpCallRunner.class);
	// Whole numbers stay whole (58, not 58.0) so Python and Pixel see the real value.
	private static final Gson GSON = HttpRequestTemplate.GSON;
	private static final HttpClient CLIENT = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER)
			.connectTimeout(Duration.ofSeconds(HttpRequestTemplate.MAX_TIMEOUT_SECONDS)).build();

	private HttpCallRunner() {
	}

	/** A call after the destination is built and checked. */
	record PreparedRequest(String method, URI uri, Map<String, String> headers, byte[] body, Duration timeout) {
	}

	/**
	 * Sends a rendered call to the engine's host.
	 *
	 * @param baseUrl          the engine's base URL; the call cannot leave this host
	 * @param authHeaders      the engine's credential headers, which win over any other header
	 * @param maxResponseBytes how much of the response body to keep
	 * @return {@code status}, {@code headers}, {@code body}, {@code truncated}, {@code durationMs}
	 */
	public static Map<String, Object> run(String baseUrl, Map<String, String> authHeaders, RenderedRequest request,
			int maxResponseBytes) {
		return run(baseUrl, authHeaders, request, maxResponseBytes, HttpCallRunner::resolveHost);
	}

	static Map<String, Object> run(String baseUrl, Map<String, String> authHeaders, RenderedRequest request,
			int maxResponseBytes, Function<String, InetAddress[]> hostResolver) {
		return send(prepare(baseUrl, authHeaders, request, hostResolver), maxResponseBytes);
	}

	static PreparedRequest prepare(String baseUrl, Map<String, String> authHeaders, RenderedRequest request,
			Function<String, InetAddress[]> hostResolver) {
		URI uri = destination(baseUrl, request.path(), request.query());
		UrlAccessRules.checkUrl(uri.toString());
		checkAddresses(uri.getHost(), hostResolver);

		Map<String, String> headers = new LinkedHashMap<>(request.headers());
		authHeaders.forEach((name, value) -> {
			headers.keySet().removeIf(existing -> existing.equalsIgnoreCase(name));
			headers.put(name, value);
		});
		return new PreparedRequest(request.method(), uri, headers, request.body(),
				Duration.ofSeconds(request.timeoutSeconds()));
	}

	static Map<String, Object> send(PreparedRequest prepared, int maxResponseBytes) {
		HttpRequest.Builder builder = HttpRequest.newBuilder(prepared.uri()).timeout(prepared.timeout());
		try {
			for (Map.Entry<String, String> header : prepared.headers().entrySet()) {
				builder.header(header.getKey(), header.getValue());
			}
		} catch (IllegalArgumentException e) {
			classLogger.warn("A request header was rejected for {} {}: {}", prepared.method(), prepared.uri().getHost(),
					e.getMessage());
			throw new IllegalArgumentException("A header is not allowed: " + e.getMessage());
		}
		HttpRequest.BodyPublisher publisher = prepared.body() == null ? HttpRequest.BodyPublishers.noBody()
				: HttpRequest.BodyPublishers.ofByteArray(prepared.body());
		builder.method(prepared.method(), publisher);

		long started = System.currentTimeMillis();
		HttpResponse<InputStream> response;
		try {
			response = CLIENT.send(builder.build(), HttpResponse.BodyHandlers.ofInputStream());
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			classLogger.warn("The {} request to {} was interrupted", prepared.method(), prepared.uri().getHost());
			throw new IllegalStateException("The request was interrupted.");
		} catch (IOException e) {
			classLogger.warn("The {} request to {} received no response", prepared.method(), prepared.uri().getHost(),
					e);
			throw new IllegalStateException("The request received no response: " + e.getMessage());
		}
		try (InputStream stream = response.body()) {
			Map<String, String> responseHeaders = visibleHeaders(response.headers().map());
			boolean headOnly = "HEAD".equals(prepared.method());
			byte[] bytes = new byte[0];
			boolean truncated = false;
			if (!headOnly) {
				boolean gzip = "gzip".equalsIgnoreCase(responseHeaders.get("content-encoding"));
				// The gzip stream holds a native inflater, so it must be closed even when the body is cut short.
				try (InputStream decoded = gzip ? new GZIPInputStream(stream) : stream) {
					ByteArrayOutputStream buffer = new ByteArrayOutputStream();
					byte[] chunk = new byte[8192];
					int read;
					while ((read = decoded.read(chunk)) != -1) {
						int room = maxResponseBytes - buffer.size();
						if (read > room) {
							buffer.write(chunk, 0, room);
							truncated = true;
							break;
						}
						buffer.write(chunk, 0, read);
					}
					bytes = buffer.toByteArray();
				}
			}
			Map<String, Object> output = new LinkedHashMap<>();
			output.put("status", response.statusCode());
			output.put("headers", responseHeaders);
			output.put("body", headOnly ? null : parseBody(bytes, responseHeaders.get("content-type"), truncated));
			output.put("truncated", truncated);
			output.put("durationMs", System.currentTimeMillis() - started);
			return output;
		} catch (IOException e) {
			classLogger.warn("The response from {} could not be read", prepared.uri().getHost(), e);
			throw new IllegalStateException("The response could not be read: " + e.getMessage());
		}
	}

	// ---- destination ---------------------------------------------------------

	/**
	 * Joins the engine's base URL and the call's path and query. The host cannot
	 * change: the path is encoded and starts with a slash, and the result is
	 * checked against the base URL.
	 */
	static URI destination(String baseUrl, String path, List<Map.Entry<String, String>> query) {
		try {
			URI base = new URI(baseUrl);
			StringBuilder text = new StringBuilder(baseUrl.replaceAll("/+$", "")).append(path);
			if (!query.isEmpty()) {
				StringBuilder extra = new StringBuilder();
				for (Map.Entry<String, String> entry : query) {
					if (extra.length() > 0) {
						extra.append('&');
					}
					extra.append(URLEncoder.encode(entry.getKey(), StandardCharsets.UTF_8)).append('=')
							.append(URLEncoder.encode(entry.getValue(), StandardCharsets.UTF_8));
				}
				text.append('?').append(extra);
			}
			URI uri = new URI(text.toString());
			if (!sameOrigin(base, uri) || uri.getUserInfo() != null) {
				classLogger.warn("A request was refused because it would leave the engine's host {}", base.getHost());
				throw new IllegalArgumentException("The request must stay on the engine's host.");
			}
			return uri;
		} catch (URISyntaxException e) {
			classLogger.warn("The request URL could not be built for the engine's host: {}", e.getReason());
			throw new IllegalArgumentException("The request URL is not valid.");
		}
	}

	private static boolean sameOrigin(URI base, URI other) {
		return base.getScheme() != null && base.getScheme().equalsIgnoreCase(other.getScheme())
				&& base.getHost() != null && base.getHost().equalsIgnoreCase(other.getHost())
				&& base.getPort() == other.getPort();
	}

	private static InetAddress[] resolveHost(String host) {
		try {
			return InetAddress.getAllByName(host);
		} catch (UnknownHostException e) {
			classLogger.warn("The host {} could not be resolved", host);
			throw new IllegalStateException("The host could not be resolved: " + host);
		}
	}

	/** Rejects any destination that resolves to a non-public address. */
	static void checkAddresses(String host, Function<String, InetAddress[]> hostResolver) {
		InetAddress[] addresses = hostResolver.apply(host);
		// The administrator's blacklist of address ranges always applies.
		UrlAccessRules.checkAddresses(host, addresses, false);
		if (isAllowedInternalHost(host)) {
			return;
		}
		for (InetAddress address : addresses) {
			if (!isPublic(address)) {
				classLogger.warn("A request to {} was refused because it resolves to a private or internal address", host);
				throw new IllegalArgumentException("This request is not allowed to call a private or internal address.");
			}
		}
	}

	/**
	 * Whether an administrator has listed this host as allowed to be internal
	 * ({@link Constants#ALLOWED_INTERNAL_HOSTS}, a comma-separated list of host
	 * names). Nothing is allowed unless it is listed.
	 */
	static boolean isAllowedInternalHost(String host) {
		String listed = Utility.getDIHelperProperty(Constants.ALLOWED_INTERNAL_HOSTS);
		if (listed == null || host == null) {
			return false;
		}
		for (String entry : listed.split(",")) {
			if (entry.trim().equalsIgnoreCase(host)) {
				return true;
			}
		}
		return false;
	}

	static boolean isPublic(InetAddress address) {
		if (address.isAnyLocalAddress() || address.isLoopbackAddress() || address.isLinkLocalAddress()
				|| address.isSiteLocalAddress() || address.isMulticastAddress()) {
			return false;
		}
		byte[] bytes = address.getAddress();
		if (bytes.length == 4) {
			int first = bytes[0] & 0xff;
			int second = bytes[1] & 0xff;
			// 0.0.0.0/8 and carrier-grade NAT 100.64.0.0/10
			return first != 0 && !(first == 100 && second >= 64 && second <= 127);
		}
		// IPv6 unique-local fc00::/7
		return (bytes[0] & 0xfe) != 0xfc;
	}

	// ---- response ----------------------------------------------------------

	/**
	 * Lower-cases header names, joins repeated values, and drops secrets and
	 * HTTP/2 pseudo-headers (such as {@code :status}).
	 */
	static Map<String, String> visibleHeaders(Map<String, List<String>> raw) {
		Map<String, String> headers = new LinkedHashMap<>();
		raw.forEach((name, values) -> {
			String lower = name.toLowerCase(Locale.ROOT);
			if (!lower.startsWith(":") && !HIDDEN_RESPONSE_HEADERS.contains(lower)) {
				headers.put(lower, String.join(", ", values));
			}
		});
		return headers;
	}

	static Object parseBody(byte[] bytes, String contentType, boolean truncated) {
		Charset charset = StandardCharsets.UTF_8;
		String type = contentType == null ? "" : contentType.toLowerCase(Locale.ROOT);
		Matcher charsetMatch = Pattern.compile("charset=([\\w-]+)").matcher(type);
		if (charsetMatch.find()) {
			try {
				charset = Charset.forName(charsetMatch.group(1));
			} catch (RuntimeException e) {
				classLogger.debug("Unknown response charset {}; using UTF-8", charsetMatch.group(1));
			}
		}
		String text = new String(bytes, charset);
		if (type.contains("json") && !truncated && !text.isBlank()) {
			try {
				return GSON.fromJson(text, Object.class);
			} catch (RuntimeException e) {
				// Malformed JSON is still a response: return it as text.
				classLogger.debug("The response said it was JSON but did not parse; returning it as text");
			}
		}
		return text;
	}
}
